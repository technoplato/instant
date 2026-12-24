//! The device's one copy of every entity it was shown or wrote.
//!
//! A query's result is kept under that query ([`super::cache`]): the rows of
//! one are not found by another, and a host that asks what the device holds
//! with no query open finds nothing. Here each entity is kept once, whoever
//! brought it:
//!
//! ```text
//!   a query's result changed ──┐
//!   the server took a write ───┼─▶ device_entities   one row an entity
//!   an older store's rows ─────┘   device_scopes     namespace -> entity
//!                                  device_values     attribute, id -> entity
//! ```
//!
//! An attribute is kept by what it is called (`todos/title`), never by its
//! id: the rows read the same under the server's catalog, under the one a
//! host declared before any session, and under an older store's.
//!
//! What is kept is what the server said and what it took. A write it has not
//! answered is not in these rows: a read lays it over them ([`Tx::lay_over`])
//! from the list the client holds, so a refused write leaves nothing to undo.
//!
//! When an entity goes:
//!
//! - this device deleted it, and the server took the write;
//! - a query that held it stopped holding it, no other open query holds it,
//!   and the device holds nothing of it that the query did not state. An
//!   entity this device changed since a query last stated it stays (a row
//!   moved to another list has left the first list's result, not the device).
//!
//! A read may carry a page ([`super::page`]): the part of its filter, order
//! and bound the store answers itself, from an index, so that a host is
//! handed a page of a namespace and not the namespace.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{step_writes_one_entity, CompactDiff, CompactStore, Eid, SVal};
use instant_core::value::Value;
use rusqlite::params;

use super::codec::{
    decode_eid, encode_eid, put_sval, put_varint, read_sval, skip_sval, unzigzag, zigzag, Reader,
};
use super::page::Page;
use super::{Result, Tx};

/// The first byte of an entity's stored facts.
const FORMAT: u8 = 1;

/// The key of [`Tx::device_note`] that says whether an older store's rows
/// are still being brought over.
pub(crate) const IMPORTING: &str = "importing";

// ---------------------------------------------------------------------------
// What is kept
// ---------------------------------------------------------------------------

/// One thing held of an entity: an attribute by what it is called, a value,
/// and when the server (or the write) made it.
#[derive(Clone, Debug, PartialEq)]
pub struct Fact {
    /// `namespace/label`, the forward name of the attribute.
    pub attr: Arc<str>,
    pub value: SVal,
    pub time: i64,
}

/// An entity as the device keeps it.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Entity {
    /// Sorted by attribute, then by value.
    pub facts: Vec<Fact>,
    /// This device changed it since a query last stated it.
    pub local: bool,
}

/// What a read gives back.
#[derive(Clone, Debug, Default)]
pub struct Rows {
    pub entities: Vec<(Eid, Vec<Fact>)>,
    /// Of the ids a read by ids named: those the device holds nothing of.
    pub gone: Vec<Eid>,
}

/// Which entities a read wants: those of a namespace, perhaps only those
/// with one value of one attribute, and what they link to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scope {
    pub ns: String,
    /// `(namespace/label, value)`: only the entities that hold it.
    pub filter: Option<(String, Value)>,
    pub follow: Vec<Follow>,
    /// Which of those entities to hand over, when not all.
    pub page: Option<Page>,
    /// Optional column projection (`namespace/label` names) for root entities.
    /// `None` hands over every fact held of each entity.
    pub fields: Option<Vec<String>>,
    /// Hand over which entities the read reaches, and nothing they hold:
    /// for a host that holds the rows and asks which are in the scope now.
    pub only_ids: bool,
}

/// A link to read across, from the entities one level up.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Follow {
    /// `namespace/label`, the forward name of the link.
    pub attr: String,
    /// The entities one level up are the link's values, not its holders.
    pub reverse: bool,
    pub follow: Vec<Follow>,
    /// Which of the entities across the link to hand over for each entity
    /// one level up, when not all.
    pub page: Option<Page>,
    /// Optional column projection (`namespace/label` names) for entities
    /// reached across this link. `None` hands over every fact held.
    pub fields: Option<Vec<String>>,
}

fn parse_fields(json: Option<&serde_json::Value>) -> Option<Vec<String>> {
    let arr = json?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for v in arr {
        out.push(v.as_str()?.to_string());
    }
    Some(out)
}

impl Scope {
    pub fn of(ns: &str) -> Scope {
        Scope { ns: ns.to_string(), ..Scope::default() }
    }

    /// Only the entities whose `attr` (`namespace/label`) is `value`.
    pub fn with(mut self, attr: &str, value: serde_json::Value) -> Scope {
        self.filter = Some((attr.to_string(), Value::from_json(&value)));
        self
    }

    pub fn following(mut self, follow: Follow) -> Scope {
        self.follow.push(follow);
        self
    }

    /// Hand over only what `page` keeps of them.
    pub fn paged(mut self, page: Page) -> Scope {
        self.page = Some(page);
        self
    }

    /// Hand over only the facts named in `fields` (`namespace/label`).
    pub fn selecting(mut self, fields: Vec<String>) -> Scope {
        self.fields = Some(fields);
        self
    }

    /// Whether a page is carried, here or on a link.
    pub(crate) fn is_paged(&self) -> bool {
        self.page.is_some() || self.follow.iter().any(Follow::is_paged)
    }

    /// The attributes the pages are read by an index of.
    pub(crate) fn indexes(&self) -> Vec<String> {
        let mut attrs = Vec::new();
        if let Some(page) = &self.page {
            page.indexes(&mut attrs);
        }
        attrs.sort();
        attrs.dedup();
        attrs
    }

    /// From a host's text: `{"ns": "todos", "where": ["todos/status",
    /// "done"], "follow": [{"attr": "todos/owner", "reverse": false,
    /// "follow": []}]}`. The scope, and each link, may carry a `"page"`
    /// ([`Page::from_json`]); with `"only": "ids"` the read hands over
    /// which entities, and no fact of them.
    pub fn from_json(json: &serde_json::Value) -> Option<Scope> {
        let filter = match json.get("where") {
            None | Some(serde_json::Value::Null) => None,
            Some(pair) => {
                let pair = pair.as_array()?;
                Some((pair.first()?.as_str()?.to_string(), Value::from_json(pair.get(1)?)))
            }
        };
        Some(Scope {
            ns: json.get("ns")?.as_str()?.to_string(),
            filter,
            follow: Follow::list(json.get("follow"))?,
            page: json.get("page").and_then(Page::from_json),
            fields: parse_fields(json.get("fields")),
            only_ids: json.get("only").and_then(|only| only.as_str()) == Some("ids"),
        })
    }
}

impl Follow {
    pub fn forward(attr: &str) -> Follow {
        Follow { attr: attr.to_string(), ..Follow::default() }
    }

    pub fn reverse(attr: &str) -> Follow {
        Follow { attr: attr.to_string(), reverse: true, ..Follow::default() }
    }

    pub fn then(mut self, follow: Follow) -> Follow {
        self.follow.push(follow);
        self
    }

    /// Hand over, for each entity one level up, only what `page` keeps of
    /// the entities across the link.
    pub fn paged(mut self, page: Page) -> Follow {
        self.page = Some(page);
        self
    }

    /// Hand over only the facts named in `fields` (`namespace/label`).
    pub fn selecting(mut self, fields: Vec<String>) -> Follow {
        self.fields = Some(fields);
        self
    }

    fn is_paged(&self) -> bool {
        self.page.is_some() || self.follow.iter().any(Follow::is_paged)
    }

    fn list(json: Option<&serde_json::Value>) -> Option<Vec<Follow>> {
        let Some(items) = json.filter(|v| !v.is_null()) else { return Some(Vec::new()) };
        items
            .as_array()?
            .iter()
            .map(|item| {
                Some(Follow {
                    attr: item.get("attr")?.as_str()?.to_string(),
                    reverse: item.get("reverse").and_then(|r| r.as_bool()).unwrap_or(false),
                    follow: Follow::list(item.get("follow"))?,
                    page: item.get("page").and_then(Page::from_json),
                    fields: parse_fields(item.get("fields")),
                })
            })
            .collect()
    }
}

/// The namespace of an attribute's name: what is before the first `/`.
pub fn namespace_of(name: &str) -> &str {
    name.split_once('/').map_or(name, |(ns, _)| ns)
}

fn sort(facts: &mut Vec<Fact>) {
    facts.sort_by(|x, y| x.attr.cmp(&y.attr).then_with(|| x.value.cmp(&y.value)));
    facts.dedup_by(|later, earlier| later.attr == earlier.attr && later.value == earlier.value);
}

// ---------------------------------------------------------------------------
// What a query's change brings
// ---------------------------------------------------------------------------

/// An attribute of a query's result, as the catalog had it when the result
/// came.
#[derive(Clone, Debug)]
pub struct Kept {
    /// `namespace/label`.
    pub name: Arc<str>,
    pub link: bool,
    pub many: bool,
}

/// What a query's result says about the entities in it beyond their facts.
#[derive(Clone, Debug, Default)]
pub struct Coverage {
    /// The query names no fields: a plain attribute an entity came without
    /// is one the server does not hold for it.
    pub whole: bool,
    /// The query cuts a page somewhere (a limit, a cursor, an offset): the
    /// links it follows are stated in part.
    pub bounded: bool,
    /// The links the query follows, by name.
    pub traversed: HashSet<Arc<str>>,
    /// Every link of the query's namespaces, by name, followed or not.
    pub links: HashSet<Arc<str>>,
}

impl Coverage {
    /// What an InstaQL query covers, read by `attrs`.
    pub fn of(query: &serde_json::Value, attrs: &AttrsStore) -> Coverage {
        fn name(attr: &instant_core::attrs::InstantDBAttr) -> Arc<str> {
            Arc::from(format!("{}/{}", attr.fwd_etype(), attr.fwd_label()))
        }
        fn walk(
            etype: &str,
            node: &serde_json::Value,
            attrs: &AttrsStore,
            covered: &mut Coverage,
            spaces: &mut HashSet<String>,
        ) {
            spaces.insert(etype.to_string());
            let Some(node) = node.as_object() else { return };
            for (key, child) in node {
                if key == "$" {
                    let Some(options) = child.as_object() else { continue };
                    if options.contains_key("fields") {
                        covered.whole = false;
                    }
                    const PAGES: [&str; 8] =
                        ["limit", "first", "last", "offset", "after", "before", "afterInclusive", "beforeInclusive"];
                    if PAGES.iter().any(|page| options.get(*page).is_some_and(|v| !v.is_null())) {
                        covered.bounded = true;
                    }
                    continue;
                }
                if let Some(attr) = attrs.fwd_ident(etype, key) {
                    covered.traversed.insert(name(attr));
                    let next = attr.rev_etype().unwrap_or_default().to_string();
                    walk(&next, child, attrs, covered, spaces);
                } else if let Some(attr) = attrs.rev_ident(etype, key) {
                    covered.traversed.insert(name(attr));
                    let next = attr.fwd_etype().to_string();
                    walk(&next, child, attrs, covered, spaces);
                }
            }
        }
        let mut covered = Coverage { whole: true, ..Coverage::default() };
        let mut spaces = HashSet::new();
        if let Some(roots) = query.as_object() {
            for (etype, node) in roots {
                walk(etype, node, attrs, &mut covered, &mut spaces);
            }
        }
        for attr in attrs.attrs.values() {
            if attr.is_ref() && spaces.contains(attr.fwd_etype()) {
                covered.links.insert(name(attr));
            }
        }
        covered
    }
}

/// One change of a query's result, as the device is to take it.
pub struct Brought<'a> {
    pub diff: &'a CompactDiff,
    /// Each attribute of the diff, by the number its triples carry.
    pub kept: &'a [Option<Kept>],
    pub coverage: &'a Coverage,
    /// The entities that left the result which no other open query holds
    /// and no unanswered write touches.
    pub removable: &'a [Eid],
}

fn merged(old: Option<&Entity>, mut new: Vec<Fact>, brought: &Brought<'_>, many_links: &HashSet<&str>) -> Entity {
    sort(&mut new);
    let Some(old) = old else { return Entity { facts: new, local: false } };
    let coverage = brought.coverage;
    let stated: HashSet<&str> = new.iter().map(|fact| &*fact.attr).collect();
    let spaces: HashSet<&str> = new.iter().map(|fact| namespace_of(&fact.attr)).collect();
    let mut kept: Vec<Fact> = Vec::new();
    for fact in &old.facts {
        let name = &*fact.attr;
        let keep = if stated.contains(name) {
            // Stated again: what was held is replaced, but a link stated in
            // part (a page of it) is added to.
            coverage.bounded && many_links.contains(name)
        } else if coverage.traversed.contains(name) {
            // A link the query follows and found nothing across.
            coverage.bounded
        } else if coverage.links.contains(name) {
            // A link the query does not follow says nothing of it.
            true
        } else {
            // A plain attribute the entity came without.
            !(coverage.whole && spaces.contains(namespace_of(name)))
        };
        let restated = new
            .binary_search_by(|held| held.attr.cmp(&fact.attr).then_with(|| held.value.cmp(&fact.value)))
            .is_ok();
        if keep && !restated {
            kept.push(fact.clone());
        }
    }
    if !kept.is_empty() {
        new.extend(kept);
        sort(&mut new);
    }
    Entity { facts: new, local: false }
}

// ---------------------------------------------------------------------------
// Names
// ---------------------------------------------------------------------------

/// The names the rows use, each under a small number, read once and kept
/// with the connection. Forgotten when a transaction that may have added
/// one is undone.
#[derive(Default)]
pub(crate) struct Names {
    loaded: bool,
    by_name: HashMap<Arc<str>, i64>,
    by_id: HashMap<i64, Arc<str>>,
    /// Whether an entity that goes is written down ([`IMPORTING`]).
    gone_kept: Option<bool>,
    /// The attributes that have an index ([`super::page`]), each with the
    /// number it is kept under; `None` until they are read.
    pub(super) indexed: Option<Arc<Vec<(i64, Arc<str>)>>>,
    /// The rows unanswered writes touch, with those writes laid over them,
    /// as the last read left them ([`Laid`]). Let go when a row of the
    /// device changes, and with the rest when a transaction is undone.
    laid: Option<Box<Laid>>,
}

impl Names {
    pub(crate) fn forget(&mut self) {
        *self = Names::default();
    }
}

/// O(1) bit-lookup table for projected SQLite entity decoding:
/// skips unprojected values without heap allocation while still tracking
/// whether any fact belongs to the required namespace.
pub(super) struct DecodeMask {
    keep: Vec<bool>,
    keep_names: HashSet<String>,
    ns_match: Option<Vec<bool>>,
    ns_name: Option<String>,
}

fn decode_projected(data: &[u8], local: bool, names: &Names, mask: &DecodeMask) -> Option<(Entity, bool)> {
    let mut r = Reader::new(data);
    if r.byte()? != FORMAT {
        return None;
    }
    let n = r.count()?;
    let mut facts = Vec::with_capacity(n.min(mask.keep_names.len().max(4)));
    let mut matched_ns = mask.ns_match.is_none();
    for _ in 0..n {
        let id = r.varint()? as usize;
        if let Some(ns_bits) = &mask.ns_match {
            if id < ns_bits.len() && ns_bits[id] {
                matched_ns = true;
            }
        }
        if id < mask.keep.len() && mask.keep[id] {
            let attr = names.by_id.get(&(id as i64))?.clone();
            let value = read_sval(&mut r)?;
            let time = unzigzag(r.varint()?);
            facts.push(Fact { attr, value, time });
        } else {
            skip_sval(&mut r)?;
            r.varint()?;
        }
    }
    r.is_empty().then_some((Entity { facts, local }, matched_ns))
}

fn decode(data: &[u8], local: bool, names: &Names) -> Option<Entity> {
    let mut r = Reader::new(data);
    if r.byte()? != FORMAT {
        return None;
    }
    let n = r.count()?;
    let mut facts = Vec::with_capacity(n);
    for _ in 0..n {
        let attr = names.by_id.get(&(r.varint()? as i64))?.clone();
        let value = read_sval(&mut r)?;
        let time = unzigzag(r.varint()?);
        facts.push(Fact { attr, value, time });
    }
    r.is_empty().then_some(Entity { facts, local })
}

/// What an entity is found by: its namespaces, and each id it holds as a
/// value (a link, or an id kept in a plain attribute) with the attribute.
fn found_by<'a>(id: &Eid, entity: &'a Entity) -> (BTreeSet<&'a str>, BTreeSet<(&'a str, [u8; 16])>) {
    let own = match id {
        Eid::Uuid(uuid) => Some(uuid.0),
        _ => None,
    };
    let mut spaces = BTreeSet::new();
    let mut values = BTreeSet::new();
    for fact in &entity.facts {
        spaces.insert(namespace_of(&fact.attr));
        if let SVal::Uuid(uuid) = &fact.value {
            if own != Some(uuid.0) {
                values.insert((&*fact.attr, uuid.0));
            }
        }
    }
    (spaces, values)
}

pub(super) fn key_of(id: &Eid) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    encode_eid(id, &mut key);
    key
}

impl Tx<'_> {
    fn load_names(&mut self) -> Result<()> {
        if self.names.loaded {
            return Ok(());
        }
        let mut read = self.tx.prepare_cached("SELECT id, name FROM device_names")?;
        let mut rows = read.query(())?;
        while let Some(row) = rows.next()? {
            let (id, name): (i64, String) = (row.get(0)?, row.get(1)?);
            let name: Arc<str> = Arc::from(name);
            self.names.by_name.insert(name.clone(), id);
            self.names.by_id.insert(id, name);
        }
        self.names.loaded = true;
        Ok(())
    }

    /// The number a name is kept under, given one if it is new.
    pub(super) fn name_id(&mut self, name: &str) -> Result<i64> {
        self.load_names()?;
        if let Some(id) = self.names.by_name.get(name) {
            return Ok(*id);
        }
        self.exec("INSERT INTO device_names (name) VALUES (?1)", params![name])?;
        let id = self.tx.last_insert_rowid();
        let name: Arc<str> = Arc::from(name);
        self.names.by_name.insert(name.clone(), id);
        self.names.by_id.insert(id, name);
        Ok(id)
    }

    /// The number a name is kept under, if any row uses it.
    pub(super) fn known_name(&mut self, name: &str) -> Result<Option<i64>> {
        self.load_names()?;
        Ok(self.names.by_name.get(name).copied())
    }

    // -----------------------------------------------------------------------
    // One entity
    // -----------------------------------------------------------------------

    /// The entity under `key` ([`encode_eid`]), if the device holds it. A
    /// row this build cannot read is taken as not held: the next statement
    /// of the entity writes it again.
    pub(crate) fn device_entity(&mut self, key: &[u8]) -> Result<Option<Entity>> {
        self.load_names()?;
        let found = self.row("SELECT local, data FROM device_entities WHERE e = ?1", params![key], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        Ok(found.and_then(|(local, data)| decode(&data, local != 0, self.names)))
    }

    /// Write `new` under `key`, in place of `old` (what the device held, as
    /// just read), and bring what it is found by in step.
    fn device_put(&mut self, key: &[u8], id: &Eid, old: Option<&Entity>, new: &Entity) -> Result<()> {
        // The waiting writes were laid over the row as it was.
        self.names.laid = None;
        let mut data = Vec::with_capacity(8 + new.facts.len() * 24);
        data.push(FORMAT);
        put_varint(&mut data, new.facts.len() as u64);
        for fact in &new.facts {
            let name = self.name_id(&fact.attr)?;
            put_varint(&mut data, name as u64);
            put_sval(&mut data, &fact.value);
            put_varint(&mut data, zigzag(fact.time));
        }
        self.exec(
            "INSERT INTO device_entities (e, local, data) VALUES (?1, ?2, ?3)
             ON CONFLICT (e) DO UPDATE SET local = excluded.local, data = excluded.data",
            params![key, new.local as i64, data],
        )?;

        let (spaces, values) = found_by(id, new);
        let (old_spaces, old_values) = match old {
            Some(old) => found_by(id, old),
            None => Default::default(),
        };
        for space in spaces.difference(&old_spaces) {
            let ns = self.name_id(space)?;
            self.exec("INSERT OR IGNORE INTO device_scopes (ns, e) VALUES (?1, ?2)", params![ns, key])?;
        }
        for space in old_spaces.difference(&spaces) {
            let ns = self.name_id(space)?;
            self.exec("DELETE FROM device_scopes WHERE ns = ?1 AND e = ?2", params![ns, key])?;
        }
        for (attr, value) in values.difference(&old_values) {
            let attr = self.name_id(attr)?;
            self.exec(
                "INSERT OR IGNORE INTO device_values (attr, v, e) VALUES (?1, ?2, ?3)",
                params![attr, &value[..], key],
            )?;
        }
        for (attr, value) in old_values.difference(&values) {
            let attr = self.name_id(attr)?;
            self.exec(
                "DELETE FROM device_values WHERE attr = ?1 AND v = ?2 AND e = ?3",
                params![attr, &value[..], key],
            )?;
        }
        self.index_put(key, old, Some(new))
    }

    /// Whether an entity that goes is written down, so that an older
    /// store's rows, still being brought over, do not bring it back.
    fn gone_is_kept(&mut self) -> Result<bool> {
        if let Some(kept) = self.names.gone_kept {
            return Ok(kept);
        }
        let kept = self.device_note(IMPORTING)?.is_some();
        self.names.gone_kept = Some(kept);
        Ok(kept)
    }

    /// Let go of the entity under `key`, which the device holds as `old`.
    fn device_drop(&mut self, key: &[u8], id: &Eid, old: Option<&Entity>) -> Result<()> {
        // The waiting writes were laid over the row as it was.
        self.names.laid = None;
        if let Some(old) = old {
            self.exec("DELETE FROM device_entities WHERE e = ?1", params![key])?;
            let (spaces, values) = found_by(id, old);
            for space in spaces {
                let ns = self.name_id(space)?;
                self.exec("DELETE FROM device_scopes WHERE ns = ?1 AND e = ?2", params![ns, key])?;
            }
            for (attr, value) in values {
                let attr = self.name_id(attr)?;
                self.exec(
                    "DELETE FROM device_values WHERE attr = ?1 AND v = ?2 AND e = ?3",
                    params![attr, &value[..], key],
                )?;
            }
            self.index_put(key, Some(old), None)?;
        }
        if self.gone_is_kept()? {
            self.exec("INSERT OR IGNORE INTO device_gone (e) VALUES (?1)", params![key])?;
        }
        Ok(())
    }

    /// The entity under `key` is held again: it is not one that went.
    fn device_back(&mut self, key: &[u8]) -> Result<()> {
        if self.gone_is_kept()? {
            self.exec("DELETE FROM device_gone WHERE e = ?1", params![key])?;
        }
        Ok(())
    }

    /// A note the device keeps beside its rows, by key.
    pub(crate) fn device_note(&mut self, key: &str) -> Result<Option<String>> {
        self.row("SELECT value FROM device_notes WHERE key = ?1", params![key], |r| r.get(0))
    }

    /// Write a note, or with `None` remove it.
    pub(crate) fn set_device_note(&mut self, key: &str, value: Option<&str>) -> Result<()> {
        match value {
            Some(value) => self.exec(
                "INSERT INTO device_notes (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![key, value],
            )?,
            None => self.exec("DELETE FROM device_notes WHERE key = ?1", params![key])?,
        };
        if key == IMPORTING {
            self.names.gone_kept = Some(value.is_some());
            if value.is_none() {
                // Nothing is left to bring back what went.
                self.exec("DELETE FROM device_gone", ())?;
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // What changes the rows
    // -----------------------------------------------------------------------

    /// Take one change of a query's result. Returns the entities whose rows
    /// changed.
    pub(crate) fn device_merge(&mut self, brought: &Brought<'_>) -> Result<Vec<Eid>> {
        let many_links: HashSet<&str> = brought
            .kept
            .iter()
            .flatten()
            .filter(|kept| kept.link && kept.many)
            .map(|kept| &*kept.name)
            .collect();
        let mut changed = Vec::new();
        let mut covered = false;
        let mut key = Vec::with_capacity(17);
        for (id, datoms) in &brought.diff.upserted {
            let new: Vec<Fact> = datoms
                .iter()
                .filter_map(|datom| {
                    let kept = brought.kept.get(datom.a as usize)?.as_ref()?;
                    Some(Fact {
                        attr: kept.name.clone(),
                        value: datom.v.clone(),
                        time: datom.time().unwrap_or(0),
                    })
                })
                .collect();
            if new.is_empty() {
                continue;
            }
            // The server states these now: a refused write that said the
            // same lost nothing.
            covered |= self.cover_what_the_server_states(id, &new)?;
            key.clear();
            encode_eid(id, &mut key);
            let old = self.device_entity(&key)?;
            let entity = merged(old.as_ref(), new, brought, &many_links);
            if old.as_ref() == Some(&entity) {
                continue;
            }
            self.device_put(&key, id, old.as_ref(), &entity)?;
            self.device_back(&key)?;
            changed.push(id.clone());
        }
        if !brought.removable.is_empty() {
            let stated: HashSet<&str> = brought.kept.iter().flatten().map(|kept| &*kept.name).collect();
            for id in brought.removable {
                key.clear();
                encode_eid(id, &mut key);
                let Some(old) = self.device_entity(&key)? else { continue };
                // Held beyond what the query stated, or changed here since:
                // it left the query's result, not the device.
                if old.local || old.facts.iter().any(|fact| !stated.contains(&*fact.attr)) {
                    continue;
                }
                self.device_drop(&key, id, Some(&old))?;
                changed.push(id.clone());
            }
        }
        if covered {
            self.covered_by_the_server()?;
        }
        Ok(changed)
    }

    /// Take writes the server accepted, oldest first, each its steps by the
    /// catalog `attrs`. Returns the entities whose rows changed.
    pub(crate) fn device_apply(&mut self, attrs: &mut AttrsStore, writes: &[Vec<Vec<Value>>]) -> Result<Vec<Eid>> {
        let over = self.lay_over(attrs, writes, &[])?;
        let mut changed = Vec::new();
        for (id, state) in &over.states {
            let key = key_of(id);
            let old = self.device_entity(&key)?;
            match state {
                Some(facts) => {
                    let entity = Entity { facts: facts.clone(), local: true };
                    if old.as_ref() != Some(&entity) {
                        self.device_put(&key, id, old.as_ref(), &entity)?;
                        changed.push(id.clone());
                    }
                    self.device_back(&key)?;
                }
                None => {
                    self.device_drop(&key, id, old.as_ref())?;
                    if old.is_some() {
                        changed.push(id.clone());
                    }
                }
            }
        }
        Ok(changed)
    }

    /// Take entities an older store held: each is written only if the
    /// device holds nothing of it and it is not one that went since. Returns
    /// how many were written.
    pub(crate) fn device_import(&mut self, entities: Vec<(Eid, Vec<Fact>)>) -> Result<u64> {
        let mut written = 0;
        for (id, mut facts) in entities {
            if facts.is_empty() {
                continue;
            }
            let key = key_of(&id);
            let held = self.row("SELECT 1 FROM device_entities WHERE e = ?1", params![key], |_| Ok(()))?.is_some()
                || self.row("SELECT 1 FROM device_gone WHERE e = ?1", params![key], |_| Ok(()))?.is_some();
            if held {
                continue;
            }
            sort(&mut facts);
            self.device_put(&key, &id, None, &Entity { facts, local: false })?;
            written += 1;
        }
        Ok(written)
    }

    // -----------------------------------------------------------------------
    // Unanswered writes
    // -----------------------------------------------------------------------

    /// What the entities `writes` touch, and those of `also`, are with the
    /// writes applied in order to what the device holds of them.
    ///
    /// The writes' own rule applies them ([`CompactStore::transact_in_place`]),
    /// over a store that holds only those entities: the cost follows what
    /// the writes touch, never what the device holds.
    ///
    /// A delete touches more than the entity it names: every link that
    /// points at it goes, and so does what the catalog says it takes with
    /// it. Those entities are named by no write, so they are found in the
    /// device's rows first ([`Tx::reached_by_deletes`]) and read with the
    /// rest: the delete's own rule then finds them.
    pub(crate) fn lay_over(
        &mut self,
        attrs: &mut AttrsStore,
        writes: &[Vec<Vec<Value>>],
        also: &[Eid],
    ) -> Result<Over> {
        let mut touched: Vec<Eid> = Vec::new();
        let mut seen: HashSet<Eid> = HashSet::new();
        let mut deleted: HashSet<Eid> = HashSet::new();
        for step in writes.iter().flatten() {
            let Some(Value::String(id)) = step.get(1) else { continue };
            let id = Eid::of(id);
            if step.first().and_then(Value::as_str) == Some("delete-entity") {
                deleted.insert(id.clone());
            }
            if seen.insert(id.clone()) {
                touched.push(id);
            }
        }
        for id in also {
            if seen.insert(id.clone()) {
                touched.push(id.clone());
            }
        }
        if !deleted.is_empty() {
            let reached = self.reached_by_deletes(attrs, writes)?;
            for id in reached.read {
                if seen.insert(id.clone()) {
                    touched.push(id);
                }
            }
            deleted.extend(reached.taken);
        }

        // What the device holds of each, into a store the writes can read.
        let mut store = CompactStore::new();
        let mut beside: HashMap<Eid, Vec<Fact>> = HashMap::new();
        let mut held: Vec<(Eid, Entity)> = Vec::new();
        for id in &touched {
            if let Some(entity) = self.device_entity(&key_of(id))? {
                held.push((id.clone(), entity));
            }
        }
        load_held(&mut store, &mut beside, attrs, held);
        for steps in writes {
            store.transact_in_place(attrs, steps);
        }

        let mut names: HashMap<u32, Option<Arc<str>>> = HashMap::new();
        let mut states = Vec::with_capacity(touched.len());
        for id in touched {
            let mut facts = facts_of(&store, &mut names, attrs, &id);
            if !deleted.contains(&id) || !facts.is_empty() {
                facts.extend(beside.remove(&id).unwrap_or_default());
            }
            sort(&mut facts);
            states.push((id, (!facts.is_empty()).then_some(facts)));
        }
        let at = states.iter().enumerate().map(|(at, (id, _))| (id.clone(), at)).collect();
        Ok(Over { states, at })
    }

    /// [`Tx::lay_over`] for a read, which is asked again after every write.
    /// `writes` is every write that waits, oldest first, and `picked` says
    /// of each whether this read asked for it: all of them for a page, and
    /// for a read by ids those that name one of the ids, delete, or find
    /// their entity by a value. Nothing picked: nothing is laid.
    ///
    /// What a read laid is kept ([`Laid`]), and a read that comes with the
    /// same writes and some more lays only those: its cost follows the
    /// writes made since the last read, not every write that waits.
    ///
    /// Kept only while every waiting write changes just the entities it
    /// names by their ids ([`Laying::is_plain`]). Then what the writes
    /// leave of an entity depends on no other entity, so:
    ///
    /// - an entity a later write is the first to name is still as the
    ///   device holds it, and is read from its row when that write comes;
    /// - the entities a read by ids asks for read the same under every
    ///   waiting write as under the ones it picked, which are those that
    ///   name them: one kept answer serves a page and a read by ids.
    ///
    /// With any other write waiting (a delete, a lookup by value, a step
    /// with a mode, a change to the catalog) nothing is kept and the picked
    /// writes are laid whole, as before.
    pub(crate) fn lay_over_kept(
        &mut self,
        attrs: &mut AttrsStore,
        writes: &[Arc<Laying>],
        picked: &[bool],
        also: &[Eid],
    ) -> Result<Arc<Over>> {
        if writes.is_empty() {
            self.names.laid = None;
        }
        if !picked.contains(&true) {
            return Ok(nothing_laid());
        }
        if !writes.iter().all(|write| write.plain) {
            self.names.laid = None;
            let picked: Vec<Vec<Vec<Value>>> = writes
                .iter()
                .zip(picked)
                .filter(|(_, picked)| **picked)
                .map(|(write, _)| write.steps.clone())
                .collect();
            return Ok(Arc::new(self.lay_over(attrs, &picked, also)?));
        }

        // Out of the transaction while the rows are read: an error on the
        // way leaves nothing kept.
        let mut laid = match self.names.laid.take() {
            Some(laid) if laid.is_under(attrs, writes) => laid,
            _ => Box::new(Laid::new(attrs)),
        };
        let new = &writes[laid.writes.len()..];
        if !new.is_empty() {
            let mut named: Vec<Eid> = Vec::new();
            let mut seen: HashSet<Eid> = HashSet::new();
            for step in new.iter().flat_map(|write| &write.steps) {
                let Some(Value::String(id)) = step.get(1) else { continue };
                let id = Eid::of(id);
                if seen.insert(id.clone()) {
                    named.push(id);
                }
            }
            // One that no earlier write named is as the device holds it.
            let mut held: Vec<(Eid, Entity)> = Vec::new();
            for id in &named {
                if laid.over.at.contains_key(id) {
                    continue;
                }
                if let Some(entity) = self.device_entity(&key_of(id))? {
                    held.push((id.clone(), entity));
                }
            }
            load_held(&mut laid.store, &mut laid.beside, attrs, held);
            for write in new {
                laid.store.transact_in_place(attrs, &write.steps);
                laid.writes.push(write.clone());
            }
            // No read holds the last answer by now, so this changes it in
            // place; were one to, it would change a copy.
            let over = Arc::make_mut(&mut laid.over);
            for id in named {
                let mut facts = facts_of(&laid.store, &mut laid.names, attrs, &id);
                facts.extend(laid.beside.get(&id).cloned().unwrap_or_default());
                sort(&mut facts);
                let state = (!facts.is_empty()).then_some(facts);
                match over.at.get(&id) {
                    Some(at) => over.states[*at].1 = state,
                    None => {
                        over.at.insert(id.clone(), over.states.len());
                        over.states.push((id, state));
                    }
                }
            }
        }
        let over = laid.over.clone();
        self.names.laid = Some(laid);
        Ok(over)
    }

    /// What the deletes among `writes` reach in the device's rows beyond the
    /// entities they name, as [`CompactStore::delete_entity`] walks them:
    ///
    /// ```text
    ///   the deleted entity ──▶ what it owns (on-delete-reverse) ── taken, and walked on from
    ///          ▲
    ///          └── a link points at it ── its holder is read: the link goes
    ///                                     and, with on-delete, the holder is taken and walked on from
    /// ```
    ///
    /// A link a write of this device made and the server has not answered is
    /// not in the rows; its holder is one the writes name, and is read anyway.
    fn reached_by_deletes(&mut self, attrs: &AttrsStore, writes: &[Vec<Vec<Value>>]) -> Result<Reached> {
        struct Link {
            name: String,
            holder: String,
            target: Option<String>,
            /// The holder goes when what it points at does.
            cascades: bool,
            /// What it points at goes when the holder does.
            owns: bool,
        }
        let links: Vec<Link> = attrs
            .attrs
            .values()
            .filter(|attr| attr.is_ref())
            .map(|attr| Link {
                name: format!("{}/{}", attr.fwd_etype(), attr.fwd_label()),
                holder: attr.fwd_etype().to_string(),
                target: attr.rev_etype().map(str::to_string),
                cascades: attr.on_delete.as_deref() == Some("cascade"),
                owns: attr.on_delete_reverse.as_deref() == Some("cascade"),
            })
            .collect();
        let mut walk: Vec<(Eid, Option<String>)> = Vec::new();
        for step in writes.iter().flatten() {
            if step.first().and_then(Value::as_str) != Some("delete-entity") {
                continue;
            }
            if let Some(Value::String(id)) = step.get(1) {
                walk.push((Eid::of(id), step.get(2).and_then(Value::as_str).map(str::to_string)));
            }
        }
        let mut reached = Reached::default();
        let mut walked: HashSet<Eid> = HashSet::new();
        while let Some((id, etype)) = walk.pop() {
            if !walked.insert(id.clone()) {
                continue;
            }
            if links.iter().any(|link| link.owns) {
                if let Some(entity) = self.device_entity(&key_of(&id))? {
                    for fact in &entity.facts {
                        for link in links.iter().filter(|link| link.owns && link.name == *fact.attr) {
                            let owned = fact.value.to_eid();
                            reached.read.push(owned.clone());
                            reached.taken.push(owned.clone());
                            walk.push((owned, link.target.clone()));
                        }
                    }
                }
            }
            let Eid::Uuid(uuid) = &id else { continue };
            for link in &links {
                // A delete that names its entity's type leaves the links
                // that point at another type's entity of the same id.
                if let (Some(etype), Some(target)) = (&etype, &link.target) {
                    if etype != target {
                        continue;
                    }
                }
                let Some(attr) = self.known_name(&link.name)? else { continue };
                let holders =
                    self.ids("SELECT e FROM device_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?;
                for holder in holders {
                    reached.read.push(holder.clone());
                    if link.cascades && link.target.is_some() && link.target == etype {
                        reached.taken.push(holder.clone());
                        walk.push((holder, Some(link.holder.clone())));
                    }
                }
            }
        }
        Ok(reached)
    }

    // -----------------------------------------------------------------------
    // Reading
    // -----------------------------------------------------------------------

    /// Build a `DecodeMask` from required attribute names and an optional
    /// namespace check.
    pub(super) fn build_decode_mask(&mut self, attrs: &[String], ns: Option<&str>) -> Result<DecodeMask> {
        self.load_names()?;
        let max_id = self
            .names
            .by_id
            .keys()
            .copied()
            .filter(|&id| id >= 0)
            .max()
            .unwrap_or(0) as usize;
        let mut keep = vec![false; max_id + 1];
        let mut keep_names = HashSet::with_capacity(attrs.len());
        for attr in attrs {
            keep_names.insert(attr.clone());
            if let Some(&id) = self.names.by_name.get(attr.as_str()) {
                if id >= 0 {
                    keep[id as usize] = true;
                }
            }
        }
        let ns_match = ns.map(|ns| {
            let mut bits = vec![false; max_id + 1];
            for (&id, name) in &self.names.by_id {
                if id >= 0 && namespace_of(name) == ns {
                    bits[id as usize] = true;
                }
            }
            bits
        });
        Ok(DecodeMask {
            keep,
            keep_names,
            ns_match,
            ns_name: ns.map(str::to_string),
        })
    }

    /// Decode mask for root entities of `scope`, or `None` when all facts must be decoded.
    pub(super) fn root_decode_mask(&mut self, scope: &Scope) -> Result<Option<DecodeMask>> {
        let base: &[String] = if scope.only_ids {
            &[]
        } else if let Some(fields) = &scope.fields {
            fields.as_slice()
        } else {
            return Ok(None);
        };
        let mut needed: Vec<String> = base.to_vec();
        if let Some((attr, _)) = &scope.filter {
            needed.push(attr.clone());
        }
        if let Some(page) = &scope.page {
            page.referenced_attrs(&mut needed);
        }
        for follow in &scope.follow {
            if !follow.reverse {
                needed.push(follow.attr.clone());
            }
        }
        Ok(Some(self.build_decode_mask(&needed, Some(&scope.ns))?))
    }

    /// Decode mask for child entities reached via `follow`, or `None` when all facts must be decoded.
    pub(super) fn follow_decode_mask(&mut self, follow: &Follow, only_ids: bool) -> Result<Option<DecodeMask>> {
        let base: &[String] = if only_ids {
            &[]
        } else if let Some(fields) = &follow.fields {
            fields.as_slice()
        } else {
            return Ok(None);
        };
        let mut needed: Vec<String> = base.to_vec();
        if follow.reverse {
            needed.push(follow.attr.clone());
        }
        if let Some(page) = &follow.page {
            page.referenced_attrs(&mut needed);
        }
        for sub in &follow.follow {
            if !sub.reverse {
                needed.push(sub.attr.clone());
            }
        }
        Ok(Some(self.build_decode_mask(&needed, None)?))
    }

    /// Like [`Tx::device_entity`], skipping unprojected attributes when `mask` is `Some`.
    /// Returns `(facts, matched_ns)`.
    pub(super) fn device_entity_projected(
        &mut self,
        key: &[u8],
        mask: Option<&DecodeMask>,
    ) -> Result<Option<(Vec<Fact>, bool)>> {
        let Some(mask) = mask else {
            return Ok(self.device_entity(key)?.map(|e| (e.facts, false)));
        };
        self.load_names()?;
        let found = self.row("SELECT local, data FROM device_entities WHERE e = ?1", params![key], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        Ok(found.and_then(|(local, data)| {
            decode_projected(&data, local != 0, self.names, mask).map(|(e, matched_ns)| (e.facts, matched_ns))
        }))
    }

    pub(super) fn state(&mut self, id: &Eid, over: &Over) -> Result<Option<Vec<Fact>>> {
        if let Some(state) = over.state(id) {
            return Ok(state.clone());
        }
        Ok(self.device_entity(&key_of(id))?.map(|entity| entity.facts))
    }

    /// Like [`Tx::state`], applying `mask` during SQLite decode (or filtering `over`)
    /// and returning `(facts, matched_ns)`.
    pub(super) fn state_projected(
        &mut self,
        id: &Eid,
        over: &Over,
        mask: Option<&DecodeMask>,
    ) -> Result<Option<(Vec<Fact>, bool)>> {
        if let Some(state) = over.state(id) {
            let Some(facts) = state else { return Ok(None) };
            let Some(mask) = mask else { return Ok(Some((facts.clone(), false))) };
            let matched_ns = mask
                .ns_name
                .as_deref()
                .is_none_or(|ns| facts.iter().any(|f| namespace_of(&f.attr) == ns));
            let projected = facts
                .iter()
                .filter(|f| mask.keep_names.contains(&*f.attr))
                .cloned()
                .collect();
            return Ok(Some((projected, matched_ns)));
        }
        self.device_entity_projected(&key_of(id), mask)
    }

    /// Record `(id, facts)` in `reading` with output projection `out_fields`.
    /// If `id` was already visited by another branch with a narrower projection,
    /// upgrades its held facts to cover the union (or whole entity if either is `None`).
    pub(super) fn put_reading(
        &mut self,
        reading: &mut Reading,
        id: Eid,
        facts: Vec<Fact>,
        out_fields: Option<&[String]>,
        over: &Over,
    ) -> Result<usize> {
        if let Some(&at) = reading.at.get(&id) {
            match (&mut reading.output_fields[at], out_fields) {
                (None, _) => {
                    // Already holds all facts of this entity.
                }
                (existing @ Some(_), None) => {
                    // Upgrade from projected to whole.
                    if let Some(whole) = self.state(&id, over)? {
                        reading.entities[at].1 = whole;
                    }
                    *existing = None;
                }
                (Some(existing), Some(more)) => {
                    for f in more {
                        existing.insert(f.clone());
                    }
                    // Merge any newly decoded facts (including forward sub-follow link attrs)
                    // into `reading.entities[at].1`; `reading.finish` trims to `output_fields`.
                    if !facts.is_empty() {
                        let held = &mut reading.entities[at].1;
                        held.extend(facts);
                        sort(held);
                    }
                }
            }
            return Ok(at);
        }
        Ok(reading.take_projected(id, facts, out_fields))
    }

    pub(super) fn ids(&mut self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<Eid>> {
        let mut read = self.tx.prepare_cached(sql)?;
        let mut rows = read.query(params)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next()? {
            if let Some(id) = decode_eid(row.get_ref(0)?.as_blob().unwrap_or_default()) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    /// The entities `ids` name, as the device holds them under `over`.
    pub(crate) fn device_entities(&mut self, ids: &[Eid], over: &Over) -> Result<Rows> {
        self.device_entities_projected(ids, None, over)
    }

    /// The entities `ids` name, projected to `fields` (`namespace/label`) when `Some`.
    pub(crate) fn device_entities_projected(
        &mut self,
        ids: &[Eid],
        fields: Option<&[String]>,
        over: &Over,
    ) -> Result<Rows> {
        let mask = match fields {
            Some(fields) => Some(self.build_decode_mask(fields, None)?),
            None => None,
        };
        let mut rows = Rows::default();
        let mut seen: HashSet<&Eid> = HashSet::new();
        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            match self.state_projected(id, over, mask.as_ref())? {
                Some((facts, _)) => rows.entities.push((id.clone(), facts)),
                None => rows.gone.push(id.clone()),
            }
        }
        Ok(rows)
    }

    /// The entities of `scope`, and those its links lead to, as the device
    /// holds them under `over`.
    pub(crate) fn device_read(&mut self, scope: &Scope, over: &Over) -> Result<Rows> {
        if scope.is_paged() {
            self.device_read_paged(scope, over)
        } else {
            self.device_read_whole(scope, over)
        }
    }

    /// [`Tx::device_read`] of a scope with no page: every entity of it.
    fn device_read_whole(&mut self, scope: &Scope, over: &Over) -> Result<Rows> {
        let mut reading = Reading::default();
        let root_mask = self.root_decode_mask(scope)?;
        let root_out = if scope.only_ids {
            Some(&[][..])
        } else {
            scope.fields.as_deref()
        };
        // What the rows say is in the namespace, by the shortest way to it.
        let by_value = scope.filter.as_ref().and_then(|(attr, value)| match SVal::from_value(value) {
            SVal::Uuid(uuid) => Some((attr.as_str(), uuid)),
            _ => None,
        });
        let mut candidates = match by_value {
            Some((attr, uuid)) => {
                let mut found = match self.known_name(attr)? {
                    Some(attr) => {
                        self.ids("SELECT e FROM device_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?
                    }
                    None => Vec::new(),
                };
                // An entity's own id is not kept among the values that find
                // it: the entity of that id is asked for itself.
                found.push(Eid::Uuid(uuid));
                found
            }
            None => match self.known_name(&scope.ns)? {
                Some(ns) => self.ids("SELECT e FROM device_scopes WHERE ns = ?1", params![ns])?,
                None => Vec::new(),
            },
        };
        // And what an unanswered write may have put in it.
        candidates.extend(over.states.iter().map(|(id, _)| id.clone()));
        let mut roots = Vec::new();
        for id in candidates {
            if reading.at.contains_key(&id) {
                continue;
            }
            let Some((facts, matched_ns)) = self.state_projected(&id, over, root_mask.as_ref())? else { continue };
            if !matched_ns && !facts.iter().any(|fact| namespace_of(&fact.attr) == scope.ns) {
                continue;
            }
            if let Some((attr, value)) = &scope.filter {
                if !facts.iter().any(|fact| &*fact.attr == attr && fact.value.eq_value(value)) {
                    continue;
                }
            }
            roots.push(self.put_reading(&mut reading, id, facts, root_out, over)?);
        }
        self.follow(&roots, &scope.follow, scope.only_ids, over, &mut reading)?;
        reading.finish(scope.only_ids);
        Ok(Rows { entities: reading.entities, gone: Vec::new() })
    }

    fn follow(
        &mut self,
        parents: &[usize],
        follows: &[Follow],
        only_ids: bool,
        over: &Over,
        reading: &mut Reading,
    ) -> Result<()> {
        for follow in follows {
            let children = self.across(parents, follow, only_ids, over, reading)?;
            self.follow(&children, &follow.follow, only_ids, over, reading)?;
        }
        Ok(())
    }

    /// Every entity across one link from `parents`, as the device holds it
    /// under `over`: where each is in `reading`.
    pub(super) fn across(
        &mut self,
        parents: &[usize],
        follow: &Follow,
        only_ids: bool,
        over: &Over,
        reading: &mut Reading,
    ) -> Result<Vec<usize>> {
        let child_mask = self.follow_decode_mask(follow, only_ids)?;
        let child_out = if only_ids {
            Some(&[][..])
        } else {
            follow.fields.as_deref()
        };
        let mut next: Vec<Eid> = Vec::new();
        let mut parent_ids: HashSet<Eid> = HashSet::new();
        if follow.reverse {
            let attr = self.known_name(&follow.attr)?;
            for parent in parents {
                let id = reading.entities[*parent].0.clone();
                if let (Some(attr), Eid::Uuid(uuid)) = (attr, &id) {
                    next.extend(
                        self.ids("SELECT e FROM device_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?,
                    );
                }
                parent_ids.insert(id);
            }
            // An unanswered write may have made the link.
            for (id, state) in &over.states {
                let links = state.as_ref().is_some_and(|facts| {
                    facts.iter().any(|fact| *fact.attr == *follow.attr && parent_ids.contains(&fact.value.to_eid()))
                });
                if links {
                    next.push(id.clone());
                }
            }
        } else {
            for parent in parents {
                for fact in &reading.entities[*parent].1 {
                    if *fact.attr == *follow.attr {
                        next.push(fact.value.to_eid());
                    }
                }
            }
        }
        let has_forward_subfollow = follow.follow.iter().any(|sub| !sub.reverse);
        let mut children = Vec::new();
        let mut seen: HashSet<Eid> = HashSet::new();
        for id in next {
            if !seen.insert(id.clone()) {
                continue;
            }
            if let Some(&at) = reading.at.get(&id) {
                // Already visited; upgrade if this branch needs more output fields or forward sub-follows.
                let needs_upgrade = match (&reading.output_fields[at], child_out) {
                    (None, _) => false,
                    (Some(_), None) => true,
                    (Some(existing), Some(more)) => {
                        has_forward_subfollow || more.iter().any(|f| !existing.contains(f))
                    }
                };
                if !needs_upgrade {
                    children.push(at);
                    continue;
                }
            }
            let Some((facts, _)) = self.state_projected(&id, over, child_mask.as_ref())? else { continue };
            // Under the writes, the entity may no longer link here.
            if follow.reverse
                && !facts.iter().any(|fact| *fact.attr == *follow.attr && parent_ids.contains(&fact.value.to_eid()))
            {
                continue;
            }
            children.push(self.put_reading(reading, id, facts, child_out, over)?);
        }
        Ok(children)
    }
}

/// The entities unanswered writes touch, as they are with the writes
/// applied: `None` for one the writes leave nothing of.
#[derive(Default, Clone)]
pub(crate) struct Over {
    states: Vec<(Eid, Option<Vec<Fact>>)>,
    /// Where each entity's state is in `states`.
    at: HashMap<Eid, usize>,
}

/// One unanswered write as a read lays it over the device's rows: its steps,
/// by the catalog the read uses, and whether each of them changes only the
/// entity it names ([`step_writes_one_entity`]). Made once for a write and
/// shared, so that a read knows a write it has laid before by where this is.
#[derive(Debug)]
pub(crate) struct Laying {
    pub(crate) steps: Vec<Vec<Value>>,
    /// Every step changes the entity it names by its id and nothing else.
    plain: bool,
}

impl Laying {
    pub(crate) fn of(steps: Vec<Vec<Value>>) -> Laying {
        let plain = steps.iter().all(|step| step_writes_one_entity(step));
        Laying { steps, plain }
    }

    /// Whether the write changes only the entities its steps name.
    pub(crate) fn is_plain(&self) -> bool {
        self.plain
    }
}

/// The entities the unanswered writes touch, with those writes laid over
/// what the device holds of them, as the last read left them: the next read
/// lays only the writes made since ([`Tx::lay_over_kept`]).
///
/// ```text
///   read   writes [w1]        the row is read, w1 laid over it       kept
///   read   writes [w1, w2]    w1 is the one laid before: w2 alone    kept
///   read   writes [w2]        not what was laid and more             laid again from the rows
///   a row of the device changes, or the catalog is another           let go
/// ```
///
/// It holds each write it laid and the catalog it read them by, so that
/// "the same one" is told by where they are: neither can be let go, and
/// another put where it was, while this is kept.
pub(crate) struct Laid {
    catalog: Arc<HashMap<String, InstantDBAttr>>,
    /// The writes laid, oldest first.
    writes: Vec<Arc<Laying>>,
    /// The entities they name, with the writes applied.
    store: CompactStore,
    /// Their facts of attributes the catalog does not have.
    beside: HashMap<Eid, Vec<Fact>>,
    /// What each attribute is called, by the store's number for it.
    names: HashMap<u32, Option<Arc<str>>>,
    /// The same entities as facts: what a read is given.
    over: Arc<Over>,
}

impl Laid {
    fn new(attrs: &AttrsStore) -> Laid {
        Laid {
            catalog: attrs.attrs.clone(),
            writes: Vec::new(),
            store: CompactStore::new(),
            beside: HashMap::new(),
            names: HashMap::new(),
            over: Arc::new(Over::nothing()),
        }
    }

    /// Whether `writes`, read by `attrs`, are the writes laid here and
    /// then, perhaps, some more.
    fn is_under(&self, attrs: &AttrsStore, writes: &[Arc<Laying>]) -> bool {
        Arc::ptr_eq(&self.catalog, &attrs.attrs)
            && self.writes.len() <= writes.len()
            && self.writes.iter().zip(writes).all(|(laid, write)| Arc::ptr_eq(laid, write))
    }
}

/// No write is laid: one answer for every read that finds none.
fn nothing_laid() -> Arc<Over> {
    static NOTHING: OnceLock<Arc<Over>> = OnceLock::new();
    NOTHING.get_or_init(|| Arc::new(Over::nothing())).clone()
}

/// Put what the device holds of some entities into `store`, where the
/// writes' own rule can read it. A fact of an attribute the catalog does
/// not have can be named by no write: it is carried in `beside`.
fn load_held(
    store: &mut CompactStore,
    beside: &mut HashMap<Eid, Vec<Fact>>,
    attrs: &AttrsStore,
    held: Vec<(Eid, Entity)>,
) {
    let mut loader = store.load_entities(attrs);
    for (id, entity) in held {
        for fact in entity.facts {
            let known = fact
                .attr
                .split_once('/')
                .and_then(|(ns, label)| attrs.fwd_ident(ns, label))
                .map(|attr| attr.id.clone())
                .and_then(|attr| loader.attr(&attr));
            match known {
                Some(sym) => loader.triple(sym, fact.value, SVal::Int(fact.time)),
                None => beside.entry(id.clone()).or_default().push(fact),
            }
        }
        loader.entity(id);
    }
}

/// What `store` holds of `id`, as facts under what the attributes are
/// called (`names` keeps that, by the store's number for each).
fn facts_of(
    store: &CompactStore,
    names: &mut HashMap<u32, Option<Arc<str>>>,
    attrs: &AttrsStore,
    id: &Eid,
) -> Vec<Fact> {
    let mut facts: Vec<Fact> = Vec::new();
    if let Some(datoms) = store.entity(id) {
        for datom in datoms.iter() {
            let name = names
                .entry(datom.a)
                .or_insert_with(|| {
                    attrs
                        .get_attr(store.attr_id(datom.a))
                        .map(|attr| Arc::from(format!("{}/{}", attr.fwd_etype(), attr.fwd_label())))
                })
                .clone();
            if let Some(attr) = name {
                facts.push(Fact { attr, value: datom.v.clone(), time: datom.time().unwrap_or(0) });
            }
        }
    }
    facts
}

/// What deletes reach in the device's rows ([`Tx::reached_by_deletes`]).
#[derive(Default)]
struct Reached {
    /// Entities to read with the ones the writes name.
    read: Vec<Eid>,
    /// Of those, the ones a delete takes whole.
    taken: Vec<Eid>,
}

impl Over {
    /// No write is unanswered.
    pub(crate) fn nothing() -> Over {
        Over::default()
    }

    fn state(&self, id: &Eid) -> Option<&Option<Vec<Fact>>> {
        self.at.get(id).map(|at| &self.states[*at].1)
    }

    /// The entities the unanswered writes touch.
    pub(super) fn touched(&self) -> impl Iterator<Item = &Eid> {
        self.states.iter().map(|(id, _)| id)
    }

    pub(super) fn touches(&self, id: &Eid) -> bool {
        self.at.contains_key(id)
    }
}

#[derive(Default)]
pub(super) struct Reading {
    pub(super) entities: Vec<(Eid, Vec<Fact>)>,
    pub(super) at: HashMap<Eid, usize>,
    pub(super) output_fields: Vec<Option<HashSet<String>>>,
}

impl Reading {
    pub(super) fn take_projected(&mut self, id: Eid, facts: Vec<Fact>, out_fields: Option<&[String]>) -> usize {
        let at = self.entities.len();
        self.at.insert(id.clone(), at);
        self.entities.push((id, facts));
        self.output_fields
            .push(out_fields.map(|fields| fields.iter().cloned().collect()));
        at
    }

    /// Apply final per-entity output projection (or clear all facts for `only_ids`).
    pub(super) fn finish(&mut self, only_ids: bool) {
        if only_ids {
            for (_, facts) in &mut self.entities {
                facts.clear();
            }
            return;
        }
        for ((_, facts), allow) in self.entities.iter_mut().zip(&self.output_fields) {
            if let Some(allow) = allow {
                facts.retain(|f| allow.contains(&*f.attr));
            }
        }
    }
}

impl super::Store {
    /// Import entities directly into the device's copy (each written only if
    /// not already held).
    pub fn device_import(&mut self, entities: Vec<(Eid, Vec<Fact>)>) -> Result<u64> {
        self.write(|tx| tx.device_import(entities))
    }

    /// What the device holds of the entities `scope` names, as its rows
    /// say: no write is laid over them. A client's read
    /// ([`crate::Reactor::device_read`]) lays its unanswered writes over.
    pub fn device_read(&mut self, scope: &Scope) -> Result<Rows> {
        // A page's indexes are made the first time one is read by them.
        let wanted = scope.indexes();
        if !wanted.is_empty() && !self.read(|tx| tx.device_unindexed(&wanted))?.is_empty() {
            self.write(|tx| tx.device_index(&wanted))?;
        }
        self.read(|tx| tx.device_read(scope, &Over::nothing()))
    }
}

/// The id a host names by text.
pub fn eid(text: &str) -> Eid {
    Eid::of(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::Store;

    fn fact(attr: &str, value: serde_json::Value) -> Fact {
        Fact { attr: Arc::from(attr), value: SVal::from_value(&Value::from_json(&value)), time: 7 }
    }

    const REC: &str = "11111111-1111-4111-8111-111111111111";
    const SEG_A: &str = "22222222-2222-4222-8222-222222222222";
    const SEG_B: &str = "33333333-3333-4333-8333-333333333333";
    const OTHER: &str = "44444444-4444-4444-8444-444444444444";

    fn seeded() -> Store {
        let mut store = Store::open_in_memory().expect("open");
        store
            .write(|tx| {
                tx.device_import(vec![
                    (
                        eid(REC),
                        vec![
                            fact("recordings/id", serde_json::json!(REC)),
                            fact("recordings/title", serde_json::json!("a talk")),
                        ],
                    ),
                    (
                        eid(SEG_A),
                        vec![
                            fact("segments/id", serde_json::json!(SEG_A)),
                            fact("segments/text", serde_json::json!("hello")),
                            fact("segments/recording", serde_json::json!(REC)),
                        ],
                    ),
                    (
                        eid(SEG_B),
                        vec![
                            fact("segments/id", serde_json::json!(SEG_B)),
                            fact("segments/text", serde_json::json!("there")),
                            fact("segments/recording", serde_json::json!(OTHER)),
                        ],
                    ),
                ])
            })
            .expect("import");
        store
    }

    fn ids(rows: &Rows) -> Vec<String> {
        let mut ids: Vec<String> = rows.entities.iter().filter_map(|(id, _)| id.to_text()).collect();
        ids.sort();
        ids
    }

    #[test]
    fn a_namespace_is_read_whole_and_by_an_id_it_holds() {
        let mut store = seeded();
        let all = store.read(|tx| tx.device_read(&Scope::of("segments"), &Over::nothing())).unwrap();
        assert_eq!(ids(&all), [SEG_A, SEG_B]);
        let of_one = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("segments").with("segments/recording", serde_json::json!(REC)),
                    &Over::nothing(),
                )
            })
            .unwrap();
        assert_eq!(ids(&of_one), [SEG_A]);
        // A value that is no id is found by reading the namespace.
        let by_text = store
            .read(|tx| {
                tx.device_read(&Scope::of("segments").with("segments/text", serde_json::json!("there")), &Over::nothing())
            })
            .unwrap();
        assert_eq!(ids(&by_text), [SEG_B]);
    }

    #[test]
    fn a_link_is_read_across_from_either_end() {
        let mut store = seeded();
        let down = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("recordings").following(Follow::reverse("segments/recording")),
                    &Over::nothing(),
                )
            })
            .unwrap();
        assert_eq!(ids(&down), [REC, SEG_A]);
        let up = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("segments")
                        .with("segments/text", serde_json::json!("hello"))
                        .following(Follow::forward("segments/recording")),
                    &Over::nothing(),
                )
            })
            .unwrap();
        assert_eq!(ids(&up), [REC, SEG_A]);
    }

    /// The catalog of the seeded rows: a segment links to its recording, and
    /// with `cascade` goes when the recording does.
    fn catalog(cascade: bool) -> AttrsStore {
        let mut link = serde_json::json!({
            "id": "a-seg-rec", "value-type": "ref", "cardinality": "one",
            "forward-identity": ["f5", "segments", "recording"],
            "reverse-identity": ["r5", "recordings", "segments"],
        });
        if cascade {
            link["on-delete"] = serde_json::json!("cascade");
        }
        let attrs: Vec<instant_core::attrs::InstantDBAttr> = serde_json::from_value(serde_json::json!([
            {"id": "a-rec-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f1", "recordings", "id"]},
            {"id": "a-rec-title", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f2", "recordings", "title"]},
            {"id": "a-seg-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f3", "segments", "id"]},
            {"id": "a-seg-text", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f4", "segments", "text"]},
            link,
        ]))
        .unwrap();
        AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None)
    }

    /// One write: the recording deleted.
    fn the_recording_deleted() -> Vec<Vec<Vec<Value>>> {
        let step = ["delete-entity", REC, "recordings"];
        vec![vec![step.iter().map(|part| Value::from_json(&serde_json::json!(part))).collect()]]
    }

    fn links(rows: &Rows, id: &str) -> Vec<serde_json::Value> {
        rows.entities
            .iter()
            .filter(|(held, _)| held.to_text().as_deref() == Some(id))
            .flat_map(|(_, facts)| facts.iter())
            .filter(|fact| &*fact.attr == "segments/recording")
            .map(|fact| fact.value.to_json())
            .collect()
    }

    #[test]
    fn an_unanswered_delete_takes_the_links_to_what_it_deleted_from_rows_no_write_names() {
        let mut store = seeded();
        let mut attrs = catalog(false);
        let writes = the_recording_deleted();
        // The segments are named by no write: only the device's rows hold
        // their links to the recording.
        let rows = store
            .read(|tx| {
                let over = tx.lay_over(&mut attrs, &writes, &[])?;
                tx.device_read(&Scope::of("segments"), &over)
            })
            .unwrap();
        assert_eq!(ids(&rows), [SEG_A, SEG_B], "no segment goes with the recording");
        assert!(links(&rows, SEG_A).is_empty(), "its link to the deleted recording is gone");
        assert_eq!(links(&rows, SEG_B), [serde_json::json!(OTHER)], "a link elsewhere stays");
        let one = store
            .read(|tx| {
                let over = tx.lay_over(&mut attrs, &writes, &[eid(SEG_A)])?;
                tx.device_entities(&[eid(SEG_A), eid(REC)], &over)
            })
            .unwrap();
        assert_eq!(ids(&one), [SEG_A]);
        assert!(links(&one, SEG_A).is_empty());
        assert_eq!(one.gone, [eid(REC)]);
        // And nothing was written: with no write the rows read as before.
        let before = store.read(|tx| tx.device_read(&Scope::of("segments"), &Over::nothing())).unwrap();
        assert_eq!(links(&before, SEG_A), [serde_json::json!(REC)]);
    }

    #[test]
    fn a_delete_takes_what_it_cascades_to_unanswered_and_once_the_server_took_it() {
        let mut store = seeded();
        let mut attrs = catalog(true);
        let writes = the_recording_deleted();
        let rows = store
            .read(|tx| {
                let over = tx.lay_over(&mut attrs, &writes, &[])?;
                tx.device_read(&Scope::of("segments"), &over)
            })
            .unwrap();
        assert_eq!(ids(&rows), [SEG_B], "the recording's segment goes with it");

        // The server took the delete: the device's rows lose both, and say so.
        let mut changed: Vec<String> = store
            .write(|tx| tx.device_apply(&mut attrs, &writes))
            .unwrap()
            .iter()
            .filter_map(|id| id.to_text())
            .collect();
        changed.sort();
        assert_eq!(changed, [REC, SEG_A]);
        let left = store.read(|tx| tx.device_read(&Scope::of("segments"), &Over::nothing())).unwrap();
        assert_eq!(ids(&left), [SEG_B]);
        let recordings = store.read(|tx| tx.device_read(&Scope::of("recordings"), &Over::nothing())).unwrap();
        assert!(recordings.entities.is_empty());
    }

    #[test]
    fn an_older_stores_rows_never_replace_what_is_held_or_bring_back_what_went() {
        let mut store = seeded();
        store
            .write(|tx| {
                tx.set_device_note(IMPORTING, Some("0"))?;
                let key = key_of(&eid(SEG_B));
                let old = tx.device_entity(&key)?;
                tx.device_drop(&key, &eid(SEG_B), old.as_ref())
            })
            .unwrap();
        let written = store
            .write(|tx| {
                tx.device_import(vec![
                    (eid(SEG_A), vec![fact("segments/text", serde_json::json!("older"))]),
                    (eid(SEG_B), vec![fact("segments/text", serde_json::json!("older"))]),
                    (eid(OTHER), vec![fact("recordings/id", serde_json::json!(OTHER))]),
                ])
            })
            .unwrap();
        assert_eq!(written, 1, "only the entity the device held nothing of");
        let all = store.read(|tx| tx.device_read(&Scope::of("segments"), &Over::nothing())).unwrap();
        assert_eq!(ids(&all), [SEG_A]);
        let text = all.entities[0].1.iter().find(|f| &*f.attr == "segments/text").unwrap();
        assert_eq!(text.value.to_json(), serde_json::json!("hello"));
        // Once the older store is all brought over, nothing is written down
        // of what goes.
        store.write(|tx| tx.set_device_note(IMPORTING, None)).unwrap();
        let gone: i64 = store
            .read(|tx| Ok(tx.row("SELECT COUNT(*) FROM device_gone", (), |r| r.get(0))?.unwrap_or(0)))
            .unwrap();
        assert_eq!(gone, 0);
    }
}

#[cfg(test)]
#[path = "device_page_tests.rs"]
mod page_tests;

#[cfg(test)]
#[path = "device_laid_tests.rs"]
mod laid_tests;
