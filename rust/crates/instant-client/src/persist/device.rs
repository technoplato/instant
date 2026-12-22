//! The device's one copy of every entity it was shown or wrote.
//!
//! A query's result is kept under that query ([`super::cache`]): the rows of
//! one are not found by another, and a host that asks what the device holds
//! with no query open finds nothing. Here each entity is kept once, whoever
//! brought it:
//!
//! ```text
//!   a query's result changed ──┐
//!   the server took a write ───┼─▶ device_entities   one row an entity, by its number
//!   an older store's rows ─────┘   device_ids        id            -> number
//!                                  device_scopes     namespace     -> number
//!                                  device_values     attribute, id -> number
//! ```
//!
//! A number says only when the device came to hold the entity: what comes
//! together lies together, whatever its ids, and is written and read back
//! so. An id is what everything outside this module names an entity by.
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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::{CompactDiff, CompactStore, Eid, SVal};
use instant_core::value::Value;
use rusqlite::params;

use super::codec::{
    decode_eid, encode_eid, put_sval, put_varint, read_sval, unzigzag, zigzag, Reader, SortedKeys,
};
use super::found;
use super::page::Page;
use super::{Result, Tx};

/// The first byte of an entity's stored facts.
const FORMAT: u8 = 1;

/// The key of [`Tx::device_note`] that says whether an older store's rows
/// are still being brought over.
pub(crate) const IMPORTING: &str = "importing";

/// What `device_entities.local` says of a row, a bit each: this device
/// changed the entity since a query last stated it ([`Entity::local`]),
const CHANGED_HERE: i64 = 1;
/// and the row is not as an older store held it ([`super::hand_back`]).
const SINCE_THE_COPY: i64 = 2;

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
                })
            })
            .collect()
    }
}

/// The namespace of an attribute's name: what is before the first `/`.
pub fn namespace_of(name: &str) -> &str {
    name.split_once('/').map_or(name, |(ns, _)| ns)
}

pub(super) fn sort(facts: &mut Vec<Fact>) {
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
    /// What is known of the run and of the entities' numbers.
    pub(super) gathering: found::Gathering,
}

impl Names {
    pub(crate) fn forget(&mut self) {
        *self = Names::default();
    }

    /// Whether an older store's rows are being brought, as far as is known.
    pub(super) fn copying(&self) -> bool {
        self.gone_kept != Some(false)
    }
}

fn decode(data: &[u8], local: i64, names: &Names) -> Option<Entity> {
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
    r.is_empty().then_some(Entity { facts, local: local & CHANGED_HERE != 0 })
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

    /// The name kept under a number.
    pub(super) fn name_of(&mut self, id: i64) -> Result<Option<Arc<str>>> {
        self.load_names()?;
        Ok(self.names.by_id.get(&id).cloned())
    }

    /// The number a name is kept under, if any row uses it.
    pub(super) fn known_name(&mut self, name: &str) -> Result<Option<i64>> {
        self.load_names()?;
        Ok(self.names.by_name.get(name).copied())
    }

    // -----------------------------------------------------------------------
    // One entity
    // -----------------------------------------------------------------------

    /// The entity under `key` ([`encode_eid`]), if the device holds it, with
    /// its number. A row this build cannot read holds nothing it can say:
    /// the next statement of the entity writes it again, in its place.
    pub(crate) fn device_held(&mut self, key: &[u8]) -> Result<Option<Held>> {
        self.load_names()?;
        let found = self.row(
            "SELECT n, local, data FROM device_entities WHERE n = (SELECT n FROM found_ids WHERE e = ?1)",
            params![key],
            |r| Ok((r.get(0)?, r.get::<_, i64>(1)?, r.get::<_, Vec<u8>>(2)?)),
        )?;
        Ok(found.map(|(n, local, data)| Held { n, entity: decode(&data, local, self.names) }))
    }

    /// What the device holds of `id`, wherever it is: in its rows, or still
    /// in an older store whose rows have not all come.
    pub(crate) fn device_entity(&mut self, id: &Eid) -> Result<Option<Entity>> {
        let key = key_of(id);
        match self.device_held(&key)? {
            Some(held) => Ok(held.entity),
            None => self.still_behind(&key, id),
        }
    }

    /// The entity numbered `n`, with its id.
    pub(super) fn device_row(&mut self, n: i64) -> Result<Option<(Eid, Entity)>> {
        self.load_names()?;
        let names = &*self.names;
        let found = self.tx.prepare_cached("SELECT e, local, data FROM device_entities WHERE n = ?1")?.query_row(
            params![n],
            |r| {
                let id = decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default());
                let entity = decode(r.get_ref(2)?.as_blob().unwrap_or_default(), r.get(1)?, names);
                Ok(id.zip(entity))
            },
        );
        Ok(super::optional(found)?.flatten())
    }

    /// Write an entity's row: over the one numbered `held`, or a new one
    /// under the number `new` gives. `since` is [`SINCE_THE_COPY`], or 0 for
    /// a row an older store held. Returns its number. What finds it is not
    /// written.
    fn write_entity(
        &mut self,
        held: Option<i64>,
        new: fn(&mut Self) -> Result<i64>,
        key: &[u8],
        entity: &Entity,
        since: i64,
    ) -> Result<i64> {
        let mut data = Vec::with_capacity(8 + entity.facts.len() * 24);
        data.push(FORMAT);
        put_varint(&mut data, entity.facts.len() as u64);
        for fact in &entity.facts {
            let name = self.name_id(&fact.attr)?;
            put_varint(&mut data, name as u64);
            put_sval(&mut data, &fact.value);
            put_varint(&mut data, zigzag(fact.time));
        }
        let local = since | if entity.local { CHANGED_HERE } else { 0 };
        match held {
            Some(n) => {
                // A row that keeps its marks is written without them: an
                // index finds an older row by its marks, and would be
                // written with them.
                let marks_kept = self.exec(
                    "UPDATE device_entities SET data = ?3 WHERE n = ?1 AND local = ?2",
                    params![n, local, data],
                )?;
                if marks_kept == 0 {
                    self.exec(
                        "UPDATE device_entities SET local = ?2, data = ?3 WHERE n = ?1",
                        params![n, local, data],
                    )?;
                }
                Ok(n)
            }
            None => {
                let n = new(self)?;
                self.exec(
                    "INSERT INTO device_entities (n, e, local, data) VALUES (?1, ?2, ?3, ?4)",
                    params![n, key, local, data],
                )?;
                Ok(n)
            }
        }
    }

    /// Write `new` under `key`, in place of `old` (what the device held, as
    /// just read), and leave in `rows` how what it is found by changed.
    fn device_put(
        &mut self,
        key: &[u8],
        id: &Eid,
        old: Option<&Held>,
        new: &Entity,
        rows: &mut found::Rows,
    ) -> Result<()> {
        let n = self.write_entity(old.map(|old| old.n), Tx::next_own, key, new, SINCE_THE_COPY)?;
        let was = match old.and_then(|old| old.entity.as_ref()) {
            Some(old) => self.finds(id, old)?,
            None => Default::default(),
        };
        let is = self.finds(id, new)?;
        rows.moved(n, was, is);
        Ok(())
    }

    /// Whether any entity that goes is written down, so that an older
    /// store's rows, still being brought over, do not bring it back.
    pub(super) fn gone_is_kept(&mut self) -> Result<bool> {
        if let Some(kept) = self.names.gone_kept {
            return Ok(kept);
        }
        let kept = self.device_note(IMPORTING)?.is_some();
        self.names.gone_kept = Some(kept);
        Ok(kept)
    }

    /// Whether the entity under `key` is one that went.
    pub(super) fn is_gone(&self, key: &[u8]) -> Result<bool> {
        Ok(self.row("SELECT 1 FROM device_gone WHERE e = ?1", params![key], |_| Ok(()))?.is_some())
    }

    /// Let go of the entity under `key`, which the device holds as `old`,
    /// and leave in `rows` what found it.
    ///
    /// One an older store held is written down for good: that store holds it
    /// still, and is told should it be used again ([`super::hand_back`]).
    fn device_drop(&mut self, key: &[u8], id: &Eid, old: Option<&Held>, rows: &mut found::Rows) -> Result<()> {
        if let Some(Held { n, entity }) = old {
            self.exec("DELETE FROM device_entities WHERE n = ?1", params![n])?;
            let was = self.finds(id, entity.as_ref().unwrap_or(&Entity::default()))?;
            rows.moved(*n, was, Default::default());
        }
        if old.is_some_and(|old| old.n < found::OWN) || self.gone_is_kept()? {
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
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // What is not as an older store held it
    // -----------------------------------------------------------------------

    /// The entities that came, or changed, since the copy of an older store,
    /// or with `all` every one: the newest first, from below the number
    /// `before` on, until `facts` facts are read. With them, the number the
    /// next such read goes on from, when there may be more.
    pub(super) fn device_since_the_copy(
        &mut self,
        all: bool,
        before: Option<i64>,
        facts: usize,
    ) -> Result<(Rows, Option<i64>)> {
        self.load_names()?;
        let names = &*self.names;
        // The ones that came since are numbered past every older one; an
        // older one that changed is in an index of its own.
        let came = format!(
            "SELECT n, e, local, data FROM device_entities WHERE n >= {OWN} AND n < ?1 ORDER BY n DESC",
            OWN = found::OWN
        );
        let changed = format!(
            "SELECT n, e, local, data FROM device_entities INDEXED BY device_changed
              WHERE local >= {SINCE_THE_COPY} AND n < {OWN} AND n < ?1 ORDER BY n DESC",
            OWN = found::OWN
        );
        let every = "SELECT n, e, local, data FROM device_entities WHERE n < ?1 ORDER BY n DESC".to_string();
        let mut rows = Rows::default();
        let mut taken = 0;
        for sql in if all { vec![every] } else { vec![came, changed] } {
            let mut read = self.tx.prepare_cached(&sql)?;
            let mut found = read.query(params![before.unwrap_or(i64::MAX)])?;
            while let Some(row) = found.next()? {
                let id = decode_eid(row.get_ref(1)?.as_blob().unwrap_or_default());
                let entity = decode(row.get_ref(3)?.as_blob().unwrap_or_default(), row.get(2)?, names);
                let Some((id, entity)) = id.zip(entity) else { continue };
                taken += entity.facts.len().max(1);
                rows.entities.push((id, entity.facts));
                if taken >= facts {
                    return Ok((rows, Some(row.get(0)?)));
                }
            }
        }
        Ok((rows, None))
    }

    /// The entities `ids` name, each as the server left it: no waiting write
    /// is laid over it. One an older store still has to bring is read there.
    pub(super) fn device_bare(&mut self, ids: &[Eid]) -> Result<Rows> {
        let mut rows = Rows::default();
        for id in ids {
            match self.device_entity(id)?.filter(|entity| !entity.facts.is_empty()) {
                Some(entity) => rows.entities.push((id.clone(), entity.facts)),
                None => rows.gone.push(id.clone()),
            }
        }
        Ok(rows)
    }

    /// The entities an older store held that the device let go of since.
    pub(super) fn device_gone_since_the_copy(&mut self) -> Result<Vec<Eid>> {
        let mut read = self.tx.prepare_cached(
            "SELECT e FROM device_gone WHERE NOT EXISTS (SELECT 1 FROM found_ids i WHERE i.e = device_gone.e)",
        )?;
        let ids = read
            .query_map((), |r| Ok(decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default())))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(ids.into_iter().flatten().collect())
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
        let mut rows = found::Rows::default();
        // In the order the rows lie in, not the order a hash map gave: an
        // answer of thousands then writes each page of them once.
        let upserted = &brought.diff.upserted;
        let keys = SortedKeys::of(upserted.iter().map(|(id, _)| id));
        for (at, key) in keys.iter() {
            let (id, datoms) = &upserted[at];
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
            let old = self.device_held(key)?;
            // One an older store still holds is stated over all that store
            // holds of it, as if it had come.
            let behind = match &old {
                Some(_) => None,
                None => self.still_behind(key, id)?,
            };
            let held = old.as_ref().and_then(|old| old.entity.as_ref()).or(behind.as_ref());
            let entity = merged(held, new, brought, &many_links);
            if held == Some(&entity) {
                if behind.is_some() {
                    // It comes now, as it is: whoever reads the rows finds
                    // what the server just stated.
                    let n = self.write_entity(None, Tx::next_older, key, &entity, 0)?;
                    rows.put_all(n, self.finds(id, &entity)?);
                    changed.push(id.clone());
                }
                continue;
            }
            self.device_put(key, id, old.as_ref(), &entity, &mut rows)?;
            self.device_back(key)?;
            changed.push(id.clone());
        }
        if !brought.removable.is_empty() {
            let stated: HashSet<&str> = brought.kept.iter().flatten().map(|kept| &*kept.name).collect();
            let keys = SortedKeys::of(brought.removable.iter());
            for (at, key) in keys.iter() {
                let Some(old) = self.device_held(key)? else { continue };
                // Held beyond what the query stated, or changed here since:
                // it left the query's result, not the device.
                let stays = old
                    .entity
                    .as_ref()
                    .is_none_or(|held| held.local || held.facts.iter().any(|fact| !stated.contains(&*fact.attr)));
                if stays {
                    continue;
                }
                let id = &brought.removable[at];
                self.device_drop(key, id, Some(&old), &mut rows)?;
                changed.push(id.clone());
            }
        }
        self.write_rows(&mut rows)?;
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
        let mut rows = found::Rows::default();
        for (id, state) in &over.states {
            let key = key_of(id);
            let old = self.device_held(&key)?;
            match state {
                Some(facts) => {
                    let entity = Entity { facts: facts.clone(), local: true };
                    if old.as_ref().and_then(|old| old.entity.as_ref()) != Some(&entity) {
                        self.device_put(&key, id, old.as_ref(), &entity, &mut rows)?;
                        changed.push(id.clone());
                    }
                    self.device_back(&key)?;
                }
                None => {
                    self.device_drop(&key, id, old.as_ref(), &mut rows)?;
                    if old.is_some() {
                        changed.push(id.clone());
                    }
                }
            }
        }
        self.write_rows(&mut rows)?;
        if self.gone_is_kept()? {
            self.remember_deletes(writes)?;
        }
        Ok(changed)
    }

    /// Take entities an older store held: each is written only if the
    /// device holds nothing of it and it is not one that went since. Returns
    /// how many were written.
    pub(crate) fn device_import(&mut self, entities: Vec<(Eid, Vec<Fact>)>) -> Result<u64> {
        let mut rows = found::Rows::default();
        let mut written = 0;
        for (id, facts) in entities {
            let key = key_of(&id);
            if self.device_held(&key)?.is_some() {
                continue;
            }
            if let Some(Held { n, entity: Some(entity) }) = self.import(None, &key, facts)? {
                rows.put_all(n, self.finds(&id, &entity)?);
                written += 1;
            }
            if rows.are_many() {
                self.write_rows(&mut rows)?;
            }
        }
        self.write_rows(&mut rows)?;
        Ok(written)
    }

    /// [`Tx::device_import`] for one part of many: what finds the entities
    /// waits in the run ([`super::found`]), to be written with the rest.
    /// Their numbers do not wait, for without them the entity could not be
    /// told from one that never came. They cost nothing: the entities come
    /// in the order of their ids.
    ///
    /// What finds an entity the device already held goes into the run too: a
    /// process that ended lost its run, and the copy goes over the entities
    /// of that run again ([`super::older_rows`]).
    pub(super) fn device_import_a_part(&mut self, entities: Vec<(Eid, Vec<Fact>)>) -> Result<u64> {
        let mut written = 0;
        for (id, facts) in entities {
            let key = key_of(&id);
            let held = match self.device_held(&key)? {
                Some(held) if held.entity.is_some() => Some(held),
                unread => {
                    let brought = self.import(unread.map(|held| held.n), &key, facts)?;
                    if let Some(brought) = &brought {
                        self.put_in_table(brought.n, &(found::Table::Id, 0, key))?;
                        written += 1;
                    }
                    brought
                }
            };
            if let Some(Held { n, entity: Some(entity) }) = held {
                let mut places = self.finds(&id, &entity)?;
                places.retain(|(table, ..)| *table != found::Table::Id);
                self.put_in_run(n, &places)?;
            }
        }
        Ok(written)
    }

    /// Write the row of an entity the device holds nothing of (`unread`: but
    /// a row it cannot read), and not what finds it. `None` for one that
    /// says nothing, or that went meanwhile.
    fn import(&mut self, unread: Option<i64>, key: &[u8], mut facts: Vec<Fact>) -> Result<Option<Held>> {
        if facts.is_empty() || self.is_gone(key)? {
            return Ok(None);
        }
        sort(&mut facts);
        let entity = Entity { facts, local: false };
        let n = self.write_entity(unread, Tx::next_older, key, &entity, 0)?;
        Ok(Some(Held { n, entity: Some(entity) }))
    }

    // -----------------------------------------------------------------------
    // Unanswered writes
    // -----------------------------------------------------------------------

    /// What the entities `writes` touch, and those of `also`, are with the
    /// writes applied in order to what the device holds of them.
    ///
    /// The writes' own rule applies them ([`CompactStore::transact_in_place`]),
    /// over a store that holds only those entities ([`Tx::touched_by`]): the
    /// cost follows what the writes touch, never what the device holds.
    pub(crate) fn lay_over(
        &mut self,
        attrs: &mut AttrsStore,
        writes: &[Vec<Vec<Value>>],
        also: &[Eid],
    ) -> Result<Over> {
        let (touched, deleted) = self.touched_by(attrs, writes, also)?;

        // What the device holds of each, into a store the writes can read.
        let mut store = CompactStore::new();
        let mut beside: HashMap<Eid, Vec<Fact>> = HashMap::new();
        let mut held: Vec<(Eid, Entity)> = Vec::new();
        for id in &touched {
            if let Some(entity) = self.device_entity(id)? {
                held.push((id.clone(), entity));
            }
        }
        {
            let mut loader = store.load_entities(&*attrs);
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
                        // The catalog does not have it: no write can name
                        // it, and it is carried beside the store.
                        None => beside.entry(id.clone()).or_default().push(fact),
                    }
                }
                loader.entity(id);
            }
        }
        for steps in writes {
            store.transact_in_place(attrs, steps);
        }

        let mut names: HashMap<u32, Option<Arc<str>>> = HashMap::new();
        let mut states = Vec::with_capacity(touched.len());
        for id in touched {
            let mut facts: Vec<Fact> = Vec::new();
            if let Some(datoms) = store.entity(&id) {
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
            if !deleted.contains(&id) || !facts.is_empty() {
                facts.extend(beside.remove(&id).unwrap_or_default());
            }
            sort(&mut facts);
            states.push((id, (!facts.is_empty()).then_some(facts)));
        }
        let at = states.iter().enumerate().map(|(at, (id, _))| (id.clone(), at)).collect();
        Ok(Over { states, at })
    }

    /// The entities `writes` touch, and those of `also`; with them, the ones
    /// a delete takes.
    ///
    /// A delete touches more than the entity it names: every link that
    /// points at it goes, and so does what the catalog says it takes with
    /// it. Those entities are named by no write, so they are found in the
    /// device's rows ([`Tx::reached_by_deletes`]), and the delete's own rule
    /// finds them where it is applied.
    pub(super) fn touched_by(
        &mut self,
        attrs: &AttrsStore,
        writes: &[Vec<Vec<Value>>],
        also: &[Eid],
    ) -> Result<(Vec<Eid>, HashSet<Eid>)> {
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
        Ok((touched, deleted))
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
                if let Some(entity) = self.device_entity(&id)? {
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
                    self.numbers("SELECT n FROM found_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?;
                for holder in self.ids_of(&holders)? {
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

    fn state(&mut self, id: &Eid, over: &Over) -> Result<Option<Vec<Fact>>> {
        if let Some(state) = over.state(id) {
            return Ok(state.clone());
        }
        Ok(self.device_entity(id)?.map(|entity| entity.facts))
    }

    /// The entity a read met, as the device holds it under `over`.
    pub(super) fn met(&mut self, met: &Met, over: &Over) -> Result<Option<(Eid, Vec<Fact>)>> {
        match met {
            Met::Id(id) => Ok(self.state(id, over)?.map(|facts| (id.clone(), facts))),
            Met::Row(n) => {
                let Some((id, entity)) = self.device_row(*n)? else { return Ok(None) };
                match over.state(&id) {
                    Some(state) => Ok(state.clone().map(|facts| (id, facts))),
                    None => Ok(Some((id, entity.facts))),
                }
            }
        }
    }

    /// The numbers `sql` finds: its first column.
    pub(super) fn numbers(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<i64>> {
        let mut read = self.tx.prepare_cached(sql)?;
        let numbers = read.query_map(params, |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(numbers)
    }

    /// [`Tx::numbers`], as entities met.
    pub(super) fn rows_met(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<Met>> {
        Ok(self.numbers(sql, params)?.into_iter().map(Met::Row).collect())
    }

    /// The entities `ids` name, as the device holds them under `over`.
    pub(crate) fn device_entities(&mut self, ids: &[Eid], over: &Over) -> Result<Rows> {
        let mut rows = Rows::default();
        let mut seen: HashSet<&Eid> = HashSet::new();
        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            match self.state(id, over)? {
                Some(facts) => rows.entities.push((id.clone(), facts)),
                None => rows.gone.push(id.clone()),
            }
        }
        Ok(rows)
    }

    /// The entities of `scope`, and those its links lead to, as the device
    /// holds them under `over`.
    pub(crate) fn device_read(&mut self, scope: &Scope, over: &Over) -> Result<Rows> {
        let mut rows = if scope.is_paged() {
            self.device_read_paged(scope, over)?
        } else {
            self.device_read_whole(scope, over)?
        };
        if scope.only_ids {
            for (_, facts) in &mut rows.entities {
                *facts = Vec::new();
            }
        }
        Ok(rows)
    }

    /// [`Tx::device_read`] of a scope with no page: every entity of it.
    fn device_read_whole(&mut self, scope: &Scope, over: &Over) -> Result<Rows> {
        let mut reading = Reading::default();
        // What the rows say is in the namespace, by the shortest way to it.
        let by_value = scope.filter.as_ref().and_then(|(attr, value)| match SVal::from_value(value) {
            SVal::Uuid(uuid) => Some((attr.as_str(), uuid)),
            _ => None,
        });
        let mut candidates = match by_value {
            Some((attr, uuid)) => {
                let mut found = match self.known_name(attr)? {
                    Some(attr) => self
                        .rows_met("SELECT n FROM found_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?,
                    None => Vec::new(),
                };
                // An entity's own id is not kept among the values that find
                // it: the entity of that id is asked for itself.
                found.push(Met::Id(Eid::Uuid(uuid)));
                found
            }
            None => match self.known_name(&scope.ns)? {
                Some(ns) => self.rows_met("SELECT n FROM found_scopes WHERE ns = ?1", params![ns])?,
                None => Vec::new(),
            },
        };
        // And what an unanswered write may have put in it.
        candidates.extend(over.touched().cloned().map(Met::Id));
        let mut roots = Vec::new();
        for met in candidates {
            if matches!(&met, Met::Id(id) if reading.at.contains_key(id)) {
                continue;
            }
            let Some((id, facts)) = self.met(&met, over)? else { continue };
            if reading.at.contains_key(&id) {
                continue;
            }
            if !facts.iter().any(|fact| namespace_of(&fact.attr) == scope.ns) {
                continue;
            }
            if let Some((attr, value)) = &scope.filter {
                if !facts.iter().any(|fact| &*fact.attr == attr && fact.value.eq_value(value)) {
                    continue;
                }
            }
            roots.push(reading.take(id, facts));
        }
        self.follow(&roots, &scope.follow, over, &mut reading)?;
        Ok(Rows { entities: reading.entities, gone: Vec::new() })
    }

    fn follow(&mut self, parents: &[usize], follows: &[Follow], over: &Over, reading: &mut Reading) -> Result<()> {
        for follow in follows {
            let children = self.across(parents, follow, over, reading)?;
            self.follow(&children, &follow.follow, over, reading)?;
        }
        Ok(())
    }

    /// Every entity across one link from `parents`, as the device holds it
    /// under `over`: where each is in `reading`.
    pub(super) fn across(
        &mut self,
        parents: &[usize],
        follow: &Follow,
        over: &Over,
        reading: &mut Reading,
    ) -> Result<Vec<usize>> {
        let mut next: Vec<Met> = Vec::new();
        let mut parent_ids: HashSet<Eid> = HashSet::new();
        if follow.reverse {
            let attr = self.known_name(&follow.attr)?;
            for parent in parents {
                let id = reading.entities[*parent].0.clone();
                if let (Some(attr), Eid::Uuid(uuid)) = (attr, &id) {
                    next.extend(self.rows_met(
                        "SELECT n FROM found_values WHERE attr = ?1 AND v = ?2",
                        params![attr, &uuid.0[..]],
                    )?);
                }
                parent_ids.insert(id);
            }
            // An unanswered write may have made the link.
            for (id, state) in &over.states {
                let links = state.as_ref().is_some_and(|facts| {
                    facts.iter().any(|fact| *fact.attr == *follow.attr && parent_ids.contains(&fact.value.to_eid()))
                });
                if links {
                    next.push(Met::Id(id.clone()));
                }
            }
        } else {
            for parent in parents {
                for fact in &reading.entities[*parent].1 {
                    if *fact.attr == *follow.attr {
                        next.push(Met::Id(fact.value.to_eid()));
                    }
                }
            }
        }
        let mut children = Vec::new();
        let mut seen = Seen::default();
        for met in next {
            if !seen.new(&met) {
                continue;
            }
            if let Met::Id(id) = &met {
                if let Some(at) = reading.at.get(id) {
                    children.push(*at);
                    continue;
                }
            }
            let Some((id, facts)) = self.met(&met, over)? else { continue };
            if !seen.read(&met, &id) {
                continue;
            }
            if let Some(at) = reading.at.get(&id) {
                children.push(*at);
                continue;
            }
            // Under the writes, the entity may no longer link here.
            if follow.reverse
                && !facts.iter().any(|fact| *fact.attr == *follow.attr && parent_ids.contains(&fact.value.to_eid()))
            {
                continue;
            }
            children.push(reading.take(id, facts));
        }
        Ok(children)
    }
}

/// An entity as the device holds it, and the number of its row.
pub(crate) struct Held {
    pub(super) n: i64,
    /// `None` when this build cannot read the row.
    pub(super) entity: Option<Entity>,
}

/// An entity a read came to: by the number of its row, from what finds one,
/// or by its id, from a link or a write.
#[derive(Clone, Debug)]
pub(super) enum Met {
    Row(i64),
    Id(Eid),
}

/// Which entities a read has come to. The same one may be met by its number
/// and by its id.
#[derive(Default)]
pub(super) struct Seen {
    rows: HashSet<i64>,
    ids: HashSet<Eid>,
}

impl Seen {
    /// Whether `met` is new, as far as can be told without reading it.
    pub(super) fn new(&mut self, met: &Met) -> bool {
        match met {
            Met::Row(n) => self.rows.insert(*n),
            Met::Id(id) => self.ids.insert(id.clone()),
        }
    }

    /// Whether `met` is new, now that it is read and its id is `id`.
    pub(super) fn read(&mut self, met: &Met, id: &Eid) -> bool {
        matches!(met, Met::Id(_)) || self.ids.insert(id.clone())
    }
}

/// The entities unanswered writes touch, as they are with the writes
/// applied: `None` for one the writes leave nothing of.
#[derive(Default)]
pub(crate) struct Over {
    states: Vec<(Eid, Option<Vec<Fact>>)>,
    /// Where each entity's state is in `states`.
    at: HashMap<Eid, usize>,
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
}

impl Reading {
    pub(super) fn take(&mut self, id: Eid, facts: Vec<Fact>) -> usize {
        let at = self.entities.len();
        self.at.insert(id.clone(), at);
        self.entities.push((id, facts));
        at
    }
}

impl super::Store {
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
    fn a_step_that_fails_takes_the_names_it_gave_with_it() {
        let mut store = Store::open_in_memory().expect("open");
        let segment = |id: &str, text: &str| vec![(eid(id), vec![fact("segments/text", serde_json::json!(text))])];
        store
            .write(|tx| {
                let undone = tx.nested(|tx| {
                    tx.device_import(segment(SEG_A, "undone"))?;
                    Err::<(), _>(super::super::Error::Invariant("undone".into()))
                });
                assert!(undone.is_err());
                tx.device_import(segment(SEG_B, "kept"))
            })
            .expect("the rest of the transaction stands");
        // As a client that opens the file later has them: from the file.
        store.names.forget();
        let rows = store.device_read(&Scope::of("segments")).expect("read");
        assert_eq!(ids(&rows), [SEG_B], "a row is under names the file holds");
    }

    #[test]
    fn an_older_stores_rows_never_replace_what_is_held_or_bring_back_what_went() {
        let mut store = seeded();
        store
            .write(|tx| {
                tx.set_device_note(IMPORTING, Some("0"))?;
                let key = key_of(&eid(SEG_B));
                let old = tx.device_held(&key)?;
                let mut rows = found::Rows::default();
                tx.device_drop(&key, &eid(SEG_B), old.as_ref(), &mut rows)?;
                tx.write_rows(&mut rows)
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
        // What went stays written down once the older store is all brought
        // over: that store still holds it, and is told when it is used again.
        store.write(|tx| tx.set_device_note(IMPORTING, None)).unwrap();
        let gone: i64 = store
            .read(|tx| Ok(tx.row("SELECT COUNT(*) FROM device_gone", (), |r| r.get(0))?.unwrap_or(0)))
            .unwrap();
        assert_eq!(gone, 1);
    }
}

#[cfg(test)]
#[path = "device_page_tests.rs"]
mod page_tests;
