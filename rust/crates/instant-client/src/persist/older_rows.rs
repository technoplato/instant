//! The rows the Swift client held of the server's answers, brought into the
//! device's one copy of every entity ([`super::device`]).
//!
//! ```text
//!   the Swift file (opened read-only, never written)
//!     ├─ instant_attributes ─▶ swift_attributes   every row, at the first launch
//!     ├─ instant_triples ────▶ device_entities    up to 50,000 facts: at the first launch
//!     │                                           more: a turn at a time, behind the client,
//!     │                                           what the Swift client's lists held first
//!     ├─ instant_outbox ─────▶ older_back         what its unanswered writes did to those rows
//!     └─ instant_files ──────▶ files              up to 2,000 records: at the first launch
//!                                                 more: a turn at a time, before the facts
//! ```
//!
//! The Swift client kept one fact a row, under its own id for the attribute
//! and its own coding of the value. Here an entity is one row, an attribute
//! is kept by what the catalog calls it (`notes/title`), and a value is what
//! that client would have sent the server for it: the rows read the same as
//! the ones a query brings.
//!
//! A store of gigabytes is not read at a launch. Its rows are brought behind
//! the client, whole entities in the order of their ids, a turn at a time.
//! A turn writes its entities; what finds them is gathered over many turns
//! and written in the order of its own tables ([`super::found`]). Once that
//! is in, how far the copy came is written down, and a launch goes on from
//! there. What a killed one had brought past it is gone over again: the
//! entities are held, and only what finds them is worked out once more.
//!
//! An entity is written only when the device holds nothing of it, and not
//! when it went while the rows were being brought ([`Tx::device_import`]):
//! what the server said since stands. One that is asked for by its id, or
//! that an answer or a write changes, before the copy has come to it is read
//! from the Swift file then ([`Tx::still_behind`]), so that a change is laid
//! over all that is held of it.
//!
//! An entity comes with how new it is, as far as the answers tell that the
//! Swift client kept ([`super::older_answers`]).
//!
//! The Swift client puts what a write says into its rows when the write is
//! made, and keeps beside the write how to take it out again. The rows here
//! are what the server said and what it took, and a read lays an unanswered
//! write over them. So what such a write put into the Swift file's rows is
//! taken out as they come ([`Back`]): a server that refuses it leaves
//! nothing of it to be seen.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::{Eid, SVal};
use instant_core::value::Value;
use rusqlite::{params, Connection, OpenFlags};

use super::codec::{decode_eid, put_sval, put_varint, read_sval, unzigzag, zigzag, Reader};
use super::device::{key_of, namespace_of, sort, Entity, Fact, IMPORTING};
use super::files::{FileKey, FileRecord, FilesTurn};
use super::laid::{Wait, Waiting};
use super::older_answers::what_comes_first;
use super::swift_body::{case_of, held, member, text_of, value_text, Json, Why};
use super::{Result, Store, Tx};

/// How many facts a first launch brings in its own transaction.
pub(crate) const AT_ONCE: u64 = 50_000;

/// How many facts it brings of a store that holds more than that: of what
/// the Swift client showed at a launch, for the first screen.
pub(super) const SHOWN_AT_ONCE: u64 = 10_000;

/// A file past this size is not counted: it holds more than a launch brings.
const COUNTED_UNDER: u64 = 256 << 20;

/// The note that says where the Swift file is.
const SOURCE: &str = "older/source";
/// The note that holds the id of the last entity that is wholly in: its row,
/// and every row that finds it.
const CURSOR: &str = "older/cursor";
/// The start of the notes that say what was deleted while the rows were
/// coming: the entity's id follows, and the note is its type.
const DELETED: &str = "older/deleted/";

/// How many rows that find an entity are gathered before they are written.
/// Written in their order, they cost each page of their tables once; fewer at
/// a time cost those pages that many times more often. They are about 60
/// bytes each in memory: 30 MB of them, while a store of gigabytes is being
/// brought and not after.
pub(crate) const GATHERED: u64 = 500_000;

/// What a turn did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OlderRows {
    /// Entities written this turn. One the device already held is not among them.
    pub entities: u64,
    /// Whether rows are still to be brought.
    pub waiting: bool,
}

/// The Swift file, open to be read.
pub(crate) struct Source {
    conn: Connection,
}

/// An entity as the Swift file holds it.
pub(crate) struct OlderRow {
    pub(crate) id: Eid,
    pub(crate) facts: Vec<Fact>,
    /// How new it is ([`Tx::device_number`]); 0 when nothing there says.
    pub(crate) number: i64,
}

impl From<(Eid, Vec<Fact>)> for OlderRow {
    fn from((id, facts): (Eid, Vec<Fact>)) -> OlderRow {
        OlderRow { id, facts, number: 0 }
    }
}

/// What a turn read: whole entities, and where it stopped.
pub(crate) struct Turn {
    pub(crate) entities: Vec<OlderRow>,
    /// The id every entity up to which was read; `None` when the turn did
    /// not come further in the order of the ids.
    pub(crate) last: Option<String>,
    /// Nothing is left after it.
    pub(crate) done: bool,
}

/// What each attribute id of the Swift catalog is called, `namespace/name`,
/// and whether an entity may hold many values of it.
#[derive(Default)]
pub(crate) struct Names(HashMap<String, (Arc<str>, bool)>);

impl Names {
    /// By the rows of the Swift catalog, as stored.
    pub(crate) fn of_catalog(rows: &[(String, String)]) -> Names {
        let mut names = Names::default();
        for (id, json) in rows {
            names.add(id.clone(), json);
        }
        names
    }

    fn add(&mut self, id: String, json: &str) {
        // An attribute this build cannot read names nothing.
        let Ok(attr) = serde_json::from_str::<serde_json::Value>(json) else { return };
        let (Some(ns), Some(name)) =
            (attr.get("namespace").and_then(|n| n.as_str()), attr.get("name").and_then(|n| n.as_str()))
        else {
            return;
        };
        let many = attr.get("cardinality").and_then(|c| c.as_str()) == Some("many");
        self.0.insert(id, (Arc::from(format!("{ns}/{name}")), many));
    }

    /// The name a fact under `id` is kept by. An id the catalog does not
    /// hold is its own name when it is shaped as one (the Swift client's
    /// own ids are), and names nothing otherwise.
    fn of(&mut self, id: &str) -> Option<Arc<str>> {
        if let Some((name, _)) = self.0.get(id) {
            return Some(name.clone());
        }
        let (ns, label) = id.split_once('/')?;
        if ns.is_empty() || label.is_empty() {
            return None;
        }
        let name: Arc<str> = Arc::from(id);
        self.0.insert(id.to_string(), (name.clone(), false));
        Some(name)
    }

    fn holds_many(&self, id: &str) -> bool {
        self.0.get(id).is_some_and(|(_, many)| *many)
    }

    /// The fact a row of the Swift file says. One with no name to keep it
    /// under, or of a kind this build does not know, is left where it is.
    fn fact(&mut self, attribute: &str, coded: &str, time: i64) -> Option<Fact> {
        let value = value_of(&Json::parse(coded).ok()?)?;
        Some(Fact { attr: self.of(attribute)?, value, time })
    }
}

/// A value as the Swift client coded it, as the device keeps one.
fn value_of(coded: &Json<'_>) -> Option<SVal> {
    let mut sent = String::new();
    value_text(coded, &mut sent).ok()?;
    let value = Json::parse(&sent).ok()?.to_value()?;
    Some(SVal::from_value(&Value::from_json(&value)))
}

// ---------------------------------------------------------------------------
// What an unanswered write did to the rows
// ---------------------------------------------------------------------------

/// One step of taking an unanswered write back out of an entity's rows.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Back {
    /// The write made the entity: nothing of it was there.
    Made,
    /// The write put this in.
    Put { attr: Arc<str>, value: SVal, many: bool },
    /// The write took this out.
    Took { fact: Fact, many: bool },
}

/// How a write is taken back out of the rows, by entity, as the Swift client
/// keeps it in the write's body. Nothing for a write that did nothing to
/// them; an error for one this build cannot read in full.
pub(crate) fn way_back(
    body: &Json<'_>,
    names: &mut Names,
) -> std::result::Result<BTreeMap<String, Vec<Back>>, Why> {
    let mut back: BTreeMap<String, Vec<Back>> = BTreeMap::new();
    let operations = body.get("rollbackTransaction").and_then(|rollback| rollback.get("operations"));
    let Some(operations) = operations.filter(|_| {
        body.get("optimisticOverlayState").and_then(Json::str) == Some("applied")
    }) else {
        return Ok(back);
    };
    for operation in operations.array().ok_or("the operations are not a list")? {
        let (kind, of) = case_of(operation, "an operation")?;
        let of = held(of, "an operation")?;
        if kind == "deleteEntity" {
            let id = of.str().ok_or("a deleted entity's id is not text")?;
            back.entry(id.to_string()).or_default().push(Back::Made);
            continue;
        }
        let (entity, said) = triple_of(of, names)?;
        // A fact with no name is in no row here.
        let Some((fact, many)) = said else { continue };
        let step = match kind {
            "retract" => Back::Put { attr: fact.attr, value: fact.value, many },
            "insert" => Back::Took { fact, many },
            other => return Err(format!("an operation of a kind this build does not know: {other}")),
        };
        back.entry(entity.to_string()).or_default().push(step);
    }
    Ok(back)
}

/// A triple as the Swift client codes one: the entity, what it says of it,
/// and whether an entity may hold many values there. It says nothing here
/// under an attribute that has no name.
fn triple_of<'a>(
    of: &'a Json<'_>,
    names: &mut Names,
) -> std::result::Result<(&'a str, Option<(Fact, bool)>), Why> {
    let entity = text_of(of, "entityID", "a triple")?;
    let attribute = text_of(of, "attributeID", "a triple")?;
    let value = value_of(member(of, "value", "a triple")?).ok_or("a value of a kind this build does not know")?;
    let made = of.get("txTime").and_then(|time| time.get("milliseconds")).and_then(Json::number);
    let time = made.and_then(|digits| digits.parse().ok()).unwrap_or(0);
    let said = names.of(attribute).map(|attr| (Fact { attr, value, time }, names.holds_many(attribute)));
    Ok((entity, said))
}

/// The rows that `operations` state, coded as the Swift client codes a
/// write's ([`super::swift_operations_steps`]): by inserts and nothing else,
/// each of them a fact and its moment.
pub fn swift_operations_rows(operations: &str) -> std::result::Result<Vec<(Eid, Vec<Fact>)>, String> {
    let read = Json::parse(operations)?;
    let mut names = Names::default();
    let mut rows: BTreeMap<&str, Vec<Fact>> = BTreeMap::new();
    for operation in read.array().ok_or("the operations are not a list")? {
        let (kind, of) = case_of(operation, "an operation")?;
        if kind != "insert" {
            return Err(format!("a row is stated by inserts, and one operation is another: {kind}"));
        }
        let (entity, said) = triple_of(held(of, "an operation")?, &mut names)?;
        let (fact, _) = said.ok_or("an attribute is not named by its namespace")?;
        rows.entry(entity).or_default().push(fact);
    }
    Ok(rows.into_iter().map(|(entity, facts)| (Eid::of(entity), facts)).collect())
}

/// `facts` as they were before the write that `back` takes out.
///
/// A write the server took since may have said another value: that one
/// stays. So of an attribute that holds one value, what the write took out
/// comes back only where what it put in was still there, or, had it put
/// nothing in, where nothing is.
fn take_back(facts: &mut Vec<Fact>, back: &[Back]) {
    let mut said_since: Vec<&str> = Vec::new();
    for step in back {
        match step {
            Back::Made => facts.clear(),
            Back::Put { attr, value, many } => {
                let held = facts.len();
                facts.retain(|fact| fact.attr != *attr || fact.value != *value);
                if !many && facts.len() == held {
                    said_since.push(attr);
                }
            }
            Back::Took { fact, many: true } => {
                if !facts.iter().any(|held| held.attr == fact.attr && held.value == fact.value) {
                    facts.push(fact.clone());
                }
            }
            Back::Took { fact, many: false } => {
                if !said_since.contains(&&*fact.attr) && !facts.iter().any(|held| held.attr == fact.attr) {
                    facts.push(fact.clone());
                }
            }
        }
    }
}

/// The bytes a step is kept as: which it is, and whether its attribute holds
/// many values.
const MADE: u8 = 0;
const PUT: u8 = 1;
const TOOK: u8 = 2;
const OF_MANY: u8 = 4;

/// A file's record as the Swift client coded it: one JSON object, a time
/// as `{"milliseconds": n}`. `None` for one this build cannot read.
fn file_record(app_id: String, id: String, json: &str) -> Option<FileRecord> {
    let coded: serde_json::Value = serde_json::from_str(json).ok()?;
    let text = |key: &str| coded.get(key).and_then(|v| v.as_str()).map(str::to_string);
    let time = |key: &str| {
        let at = coded.get(key)?;
        at.get("milliseconds").unwrap_or(at).as_i64()
    };
    Some(FileRecord {
        app_id,
        id,
        name: text("name")?,
        content_type: text("contentType"),
        byte_count: coded.get("byteCount")?.as_i64()?,
        local_path: text("localPath")?,
        owner_user_id: text("ownerUserID")?,
        created_at_ms: time("createdAt")?,
        updated_at_ms: time("updatedAt")?,
        remote_url: text("remoteURL"),
    })
}

impl Source {
    pub(crate) fn open(path: &Path) -> Result<Source> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
        conn.busy_timeout(super::BUSY_TIMEOUT)?;
        conn.pragma_update(None, "query_only", "ON")?;
        Ok(Source { conn })
    }

    pub(crate) fn over(conn: &Connection) -> SourceRef<'_> {
        SourceRef { conn }
    }

    pub(crate) fn by_ref(&self) -> SourceRef<'_> {
        SourceRef { conn: &self.conn }
    }
}

/// The Swift file through a connection someone else holds.
pub(crate) struct SourceRef<'a> {
    pub(super) conn: &'a Connection,
}

impl SourceRef<'_> {
    fn has(&self, table: &str) -> Result<bool> {
        Ok(self.conn.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1")?.exists([table])?)
    }

    /// Every row of the Swift catalog, as stored.
    pub(crate) fn attributes(&self) -> Result<Vec<(String, String)>> {
        if !self.has("instant_attributes")? {
            return Ok(Vec::new());
        }
        let rows = self
            .conn
            .prepare("SELECT id, json FROM instant_attributes ORDER BY id")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    /// Whether the file holds more facts than `at_once`, without counting a
    /// file of gigabytes.
    pub(crate) fn holds_more_than(&self, at_once: u64) -> Result<bool> {
        if !self.has("instant_triples")? {
            return Ok(false);
        }
        let pages: u64 = self.conn.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64;
        let page: u64 = self.conn.query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))? as u64;
        if at_once >= AT_ONCE && pages * page > COUNTED_UNDER {
            return Ok(true);
        }
        Ok(self.conn.prepare("SELECT 1 FROM instant_triples LIMIT 1 OFFSET ?1")?.exists([at_once as i64])?)
    }

    /// Whether the file holds more file records than `at_once`.
    pub(crate) fn holds_more_files_than(&self, at_once: u64) -> Result<bool> {
        if !self.has("instant_files")? {
            return Ok(false);
        }
        Ok(self.conn.prepare("SELECT 1 FROM instant_files LIMIT 1 OFFSET ?1")?.exists([at_once as i64])?)
    }

    /// The file records after the one under `after`, in the order of their
    /// keys, `records` of them at the most. A record this build cannot read
    /// is passed over: it stays where it is.
    pub(crate) fn files_turn(&self, after: Option<&FileKey>, records: usize) -> Result<FilesTurn> {
        let mut turn = FilesTurn { records: Vec::new(), last: None, done: true };
        if !self.has("instant_files")? {
            return Ok(turn);
        }
        let records = records.max(1);
        let mut select = self.conn.prepare_cached(
            "SELECT app_id, file_id, json FROM instant_files WHERE (app_id, file_id) > (?1, ?2)
             ORDER BY app_id, file_id LIMIT ?3",
        )?;
        let (app_id, id) = after.map_or(("", ""), |(app_id, id)| (app_id, id));
        let mut rows = select.query(params![app_id, id, records as i64])?;
        let mut read = 0usize;
        while let Some(row) = rows.next()? {
            read += 1;
            let (app_id, id, json): (String, String, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
            turn.last = Some((app_id.clone(), id.clone()));
            if let Some(record) = file_record(app_id, id, &json) {
                turn.records.push(record);
            }
        }
        turn.done = read < records;
        Ok(turn)
    }

    /// Every fact the file holds of one entity.
    fn entity(&self, names: &mut Names, id: &str) -> Result<Vec<Fact>> {
        if !self.has("instant_triples")? {
            return Ok(Vec::new());
        }
        let mut select = self.conn.prepare_cached(
            "SELECT attribute_id, value_json, tx_time_ms FROM instant_triples
             WHERE entity_id = ?1 ORDER BY attribute_id, value_json",
        )?;
        let mut rows = select.query([id])?;
        let mut facts = Vec::new();
        while let Some(row) = rows.next()? {
            let (attribute, coded, time): (String, String, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
            facts.extend(names.fact(&attribute, &coded, time));
        }
        Ok(facts)
    }

    /// The entities after `after`, in the order of their ids, until about
    /// `facts` facts are read: whole entities only, and at least one when
    /// any is left.
    pub(crate) fn turn(&self, names: &mut Names, after: Option<&str>, facts: usize) -> Result<Turn> {
        let mut turn = Turn { entities: Vec::new(), last: None, done: true };
        if !self.has("instant_triples")? {
            return Ok(turn);
        }
        let facts = facts.max(1);
        let mut select = self.conn.prepare_cached(
            "SELECT entity_id, attribute_id, value_json, tx_time_ms FROM instant_triples
             WHERE entity_id > ?1 ORDER BY entity_id, attribute_id, value_json LIMIT ?2",
        )?;
        let mut rows = select.query(params![after.unwrap_or(""), facts as i64])?;
        let mut read = 0usize;
        let mut open: Option<(String, Vec<Fact>)> = None;
        let close = |open: &mut Option<(String, Vec<Fact>)>, turn: &mut Turn| {
            if let Some((id, facts)) = open.take() {
                turn.entities.push((Eid::of(&id), facts).into());
                turn.last = Some(id);
            }
        };
        while let Some(row) = rows.next()? {
            read += 1;
            let id: String = row.get(0)?;
            if open.as_ref().is_none_or(|(held, _)| *held != id) {
                close(&mut open, &mut turn);
                open = Some((id, Vec::new()));
            }
            let (attribute, coded, time): (String, String, i64) = (row.get(1)?, row.get(2)?, row.get(3)?);
            if let Some((_, facts)) = open.as_mut() {
                facts.extend(names.fact(&attribute, &coded, time));
            }
        }
        drop(rows);
        if read < facts {
            // The table ended: the entity being read is whole.
            close(&mut open, &mut turn);
            return Ok(turn);
        }
        turn.done = false;
        let Some((id, _)) = open.take() else { return Ok(turn) };
        if turn.last.is_some() {
            // The last entity may go on past what was read: the next turn
            // reads it from its first fact.
            return Ok(turn);
        }
        // One entity filled the turn. It is read whole, however wide.
        turn.entities.push((Eid::of(&id), self.entity(names, &id)?).into());
        turn.last = Some(id);
        Ok(turn)
    }
}

/// A walk of the Swift file's rows: what comes first, then every entity in
/// the order of its id.
pub(crate) struct Walk {
    names: Names,
    /// What comes first, each with its number, and how much of it was read.
    first: Vec<(String, i64)>,
    read: usize,
    /// Every entity up to this one was read. `None` until what comes first
    /// is; then the empty text, which is before every id.
    after: Option<String>,
}

impl Walk {
    /// Go on from `after`. With none the walk is at its start, and first come
    /// the entities `touched` names (what the unanswered writes changed),
    /// those the server had `taken` writes of, and those the kept answers
    /// held ([`what_comes_first`]).
    pub(crate) fn begin(
        source: &SourceRef<'_>,
        names: Names,
        after: Option<String>,
        touched: Vec<String>,
        taken: Vec<(String, i64)>,
    ) -> Result<Walk> {
        let first = match after {
            None => what_comes_first(touched, taken, &source.answers()?),
            Some(_) => Vec::new(),
        };
        Ok(Walk { names, first, read: 0, after })
    }

    /// The next whole entities, until about `facts` facts are read.
    pub(crate) fn turn(&mut self, source: &SourceRef<'_>, facts: usize) -> Result<Turn> {
        if self.after.is_none() {
            let mut entities = Vec::new();
            let mut read = 0;
            while let Some((id, number)) = self.first.get(self.read).filter(|_| read < facts.max(1)) {
                let held = source.entity(&mut self.names, id)?;
                read += held.len().max(1);
                entities.push(OlderRow { id: Eid::of(id), facts: held, number: *number });
                self.read += 1;
            }
            if self.read == self.first.len() {
                self.after = Some(String::new());
            }
            if !entities.is_empty() {
                return Ok(Turn { entities, last: self.after.clone(), done: false });
            }
        }
        let turn = source.turn(&mut self.names, self.after.as_deref(), facts)?;
        self.after = turn.last.clone().or(self.after.take());
        Ok(turn)
    }
}

/// The older store as this store's own connection reads it: for an entity
/// the copy has not come to.
#[derive(Default)]
pub(crate) enum Behind {
    /// None was asked for.
    #[default]
    Unasked,
    Open(Source, Names),
    /// Everything has come, or the older store is not there to be read.
    Nothing,
}

impl Behind {
    /// A transaction was undone, perhaps the one that brought the last rows.
    pub(crate) fn undone(&mut self) {
        if matches!(self, Behind::Nothing) {
            *self = Behind::Unasked;
        }
    }
}

/// Where a store is in bringing an older store's rows.
pub(crate) struct Place {
    pub(crate) source: PathBuf,
    pub(crate) after: Option<String>,
}

impl Tx<'_> {
    /// Keep the Swift catalog's rows as they were stored. Returns how many.
    pub(crate) fn keep_swift_attributes(&mut self, rows: &[(String, String)]) -> Result<u64> {
        for (id, json) in rows {
            self.exec(
                "INSERT INTO swift_attributes (id, json) VALUES (?1, ?2)
                 ON CONFLICT (id) DO UPDATE SET json = excluded.json",
                params![id, json],
            )?;
        }
        Ok(rows.len() as u64)
    }

    /// What the kept Swift catalog calls each of its attributes.
    pub(crate) fn swift_names(&mut self) -> Result<Names> {
        let mut names = Names::default();
        let mut select = self.tx.prepare_cached("SELECT id, json FROM swift_attributes")?;
        let mut rows = select.query([])?;
        while let Some(row) = rows.next()? {
            let (id, json): (String, String) = (row.get(0)?, row.get(1)?);
            names.add(id, &json);
        }
        Ok(names)
    }

    /// From now on the rows of the Swift file at `source` are being
    /// brought: an entity that goes meanwhile is remembered as gone.
    pub(crate) fn older_rows_begin(&mut self, source: &Path) -> Result<()> {
        self.set_device_note(SOURCE, Some(&source.to_string_lossy()))?;
        self.set_device_note(IMPORTING, Some("1"))
    }

    /// Keep how a write is taken back out of the Swift file's rows. `at` is
    /// its place among that client's writes.
    pub(crate) fn keep_way_back(&mut self, at: i64, back: &BTreeMap<String, Vec<Back>>) -> Result<()> {
        for (id, steps) in back {
            let mut data = Vec::new();
            for step in steps {
                let (kind, fact) = match step {
                    Back::Made => (MADE, None),
                    Back::Put { attr, value, many } => (PUT | if *many { OF_MANY } else { 0 }, Some((attr, value, 0))),
                    Back::Took { fact, many } => {
                        (TOOK | if *many { OF_MANY } else { 0 }, Some((&fact.attr, &fact.value, fact.time)))
                    }
                };
                data.push(kind);
                if let Some((attr, value, time)) = fact {
                    put_varint(&mut data, self.name_id(attr)? as u64);
                    put_sval(&mut data, value);
                    put_varint(&mut data, zigzag(time));
                }
            }
            self.exec(
                "INSERT INTO older_back (e, at, back) VALUES (?1, ?2, ?3)",
                params![key_of(&Eid::of(id)), at, data],
            )?;
        }
        Ok(())
    }

    /// The steps kept under `data`, up to one this build does not read.
    fn read_way_back(&mut self, data: &[u8]) -> Result<Vec<Back>> {
        let mut reader = Reader::new(data);
        let mut steps = Vec::new();
        while let Some(kind) = reader.byte() {
            if kind == MADE {
                steps.push(Back::Made);
                continue;
            }
            let Some(((name, value), time)) = reader.varint().zip(read_sval(&mut reader)).zip(reader.varint()) else {
                break;
            };
            let Some(attr) = self.name_of(name as i64)? else { break };
            let many = kind & OF_MANY != 0;
            steps.push(match kind & !OF_MANY {
                PUT => Back::Put { attr, value, many },
                TOOK => Back::Took { fact: Fact { attr, value, time: unzigzag(time) }, many },
                _ => break,
            });
        }
        Ok(steps)
    }

    /// The entities the older store's unanswered writes changed, by id.
    pub(crate) fn unanswered_touched(&self) -> Result<Vec<String>> {
        let mut read = self.tx.prepare_cached("SELECT DISTINCT e FROM older_back")?;
        let ids = read
            .query_map((), |r| Ok(decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default())))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(ids.into_iter().flatten().filter_map(|id| id.to_text()).collect())
    }

    /// `facts`, all the older store holds under `key`, as they were before
    /// the writes no server has answered: the newest of them taken out first.
    fn before_unanswered(&mut self, key: &[u8], facts: &mut Vec<Fact>) -> Result<()> {
        let kept = self
            .tx
            .prepare_cached("SELECT back FROM older_back WHERE e = ?1 ORDER BY at DESC")?
            .query_map(params![key], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<Vec<u8>>>>()?;
        for data in kept {
            let steps = self.read_way_back(&data)?;
            take_back(facts, &steps);
        }
        Ok(())
    }

    /// [`Tx::before_unanswered`], for what a turn read.
    pub(crate) fn all_before_unanswered(&mut self, mut entities: Vec<OlderRow>) -> Result<Vec<OlderRow>> {
        if self.row("SELECT 1 FROM older_back LIMIT 1", (), |_| Ok(()))?.is_some() {
            for OlderRow { id, facts, .. } in &mut entities {
                self.before_unanswered(&key_of(id), facts)?;
            }
        }
        Ok(entities)
    }

    /// Bring at once the entities `first` names, each with its number, until
    /// about `most` facts are read. Returns how many were written.
    pub(crate) fn older_rows_first(
        &mut self,
        source: &SourceRef<'_>,
        names: &mut Names,
        first: &[(String, i64)],
        most: u64,
    ) -> Result<u64> {
        let mut entities = Vec::new();
        let mut read = 0;
        for (id, number) in first {
            if read >= most {
                break;
            }
            let facts = source.entity(names, id)?;
            read += facts.len().max(1) as u64;
            entities.push(OlderRow { id: Eid::of(id), facts, number: *number });
        }
        let entities = self.all_before_unanswered(entities)?;
        self.device_import(entities)
    }

    /// The entity under `key` as the older store holds it, when its rows are
    /// still coming and this one has not come, nor gone since. `None` when
    /// that store holds nothing of it.
    ///
    /// The caller knows the device's own rows do not hold it.
    pub(super) fn still_behind(&mut self, key: &[u8], id: &Eid) -> Result<Option<Entity>> {
        if !self.gone_is_kept()? || self.is_gone(key)? {
            return Ok(None);
        }
        let Some(text) = id.to_text() else { return Ok(None) };
        if matches!(self.behind, Behind::Unasked) {
            *self.behind = match self.older_rows_place()? {
                None => Behind::Nothing,
                Some(place) => match Source::open(&place.source) {
                    Ok(source) => Behind::Open(source, self.swift_names()?),
                    Err(why) => {
                        tracing::warn!("instant-client: the older store was not opened to read one entity: {why}");
                        Behind::Nothing
                    }
                },
            };
        }
        let Behind::Open(source, names) = &mut *self.behind else { return Ok(None) };
        let mut facts = source.by_ref().entity(names, &text)?;
        self.before_unanswered(key, &mut facts)?;
        sort(&mut facts);
        Ok((!facts.is_empty()).then_some(Entity { facts, local: false }))
    }

    /// Where the rows are being brought from and up to where they were;
    /// `None` when none are waiting.
    pub(crate) fn older_rows_place(&mut self) -> Result<Option<Place>> {
        if self.device_note(IMPORTING)?.is_none() {
            return Ok(None);
        }
        let Some(source) = self.device_note(SOURCE)? else { return Ok(None) };
        Ok(Some(Place { source: self.older_store_now(&source), after: self.device_note(CURSOR)? }))
    }

    /// Where the older store that was at `kept` is now. It lies beside this
    /// one, and on a phone the folder both are in moves when the app is
    /// updated: the file of its name beside this store is the one, wherever
    /// it was when its rows began to come.
    pub(super) fn older_store_now(&self, kept: &str) -> PathBuf {
        let kept = PathBuf::from(kept);
        let here = self.tx.path().map(Path::new).and_then(Path::parent);
        match here.zip(kept.file_name()).map(|(here, name)| here.join(name)) {
            Some(beside) if beside.exists() => beside,
            _ => kept,
        }
    }

    /// Write the entities a turn read. What finds them waits in the run, to
    /// be put into its tables ([`Tx::settle_run`]) before how far the copy
    /// came is written down ([`Tx::older_rows_reached`]). Returns how many
    /// were written, and how many rows the run holds.
    pub(crate) fn older_rows_take<R: Into<OlderRow>>(&mut self, entities: Vec<R>) -> Result<(u64, u64)> {
        let entities = self.all_before_unanswered(entities.into_iter().map(Into::into).collect())?;
        let written = self.device_import_a_part(entities)?;
        Ok((written, self.run_rows()?))
    }

    /// Every entity up to `last` is in, and so is what finds it. With `done`
    /// there are no more, and the Swift file is not asked again.
    pub(crate) fn older_rows_reached(&mut self, last: Option<&str>, done: bool) -> Result<()> {
        if done {
            self.set_device_note(CURSOR, None)?;
            self.set_device_note(SOURCE, None)?;
            self.set_device_note(IMPORTING, None)?;
            self.forget_way_back()?;
            *self.behind = Behind::Nothing;
        } else if last.is_some() {
            self.set_device_note(CURSOR, last)?;
        }
        Ok(())
    }

    /// Keep the deletes among `steps`, which the server took: an entity that
    /// has not come yet may link to what they deleted.
    pub(super) fn remember_deletes<'s>(&mut self, steps: impl Iterator<Item = &'s [Value]>) -> Result<()> {
        for step in steps {
            let text = |at: usize| step.get(at).and_then(Value::as_str);
            if let (Some("delete-entity"), Some(id)) = (text(0), text(1)) {
                self.set_device_note(&format!("{DELETED}{id}"), Some(text(2).unwrap_or_default()))?;
            }
        }
        Ok(())
    }

    /// With every row in, do again the deletes the server took while they
    /// were coming: a link to what was deleted goes, and so does what the
    /// catalog `attrs` says the delete takes with it. One that is back is not
    /// deleted again. Returns the entities whose rows changed.
    pub(crate) fn delete_again(&mut self, attrs: &AttrsStore) -> Result<Vec<Eid>> {
        let kept = self
            .tx
            .prepare_cached("SELECT key, value FROM device_notes WHERE key >= ?1 AND key < ?2")?
            .query_map(params![DELETED, "older/deleted0"], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        let mut steps = Vec::new();
        for (key, etype) in kept {
            self.set_device_note(&key, None)?;
            let id = &key[DELETED.len()..];
            let held = self.device_held(&key_of(&Eid::of(id)))?.and_then(|held| held.entity);
            let is_of_it = |fact: &Fact| etype.is_empty() || namespace_of(&fact.attr) == etype;
            if held.is_some_and(|held| held.facts.iter().any(is_of_it)) {
                continue;
            }
            let mut step = vec!["delete-entity".into(), id.into()];
            if !etype.is_empty() {
                step.push(etype.as_str().into());
            }
            steps.push(step);
        }
        if steps.is_empty() {
            return Ok(Vec::new());
        }
        self.device_apply(&Arc::new(Waiting { attrs: attrs.clone(), writes: vec![Wait::of(steps, self.now)] }), 0)
    }

    /// Every row the older store's unanswered writes changed is in.
    pub(crate) fn forget_way_back(&mut self) -> Result<()> {
        self.exec("DELETE FROM older_back", ())?;
        Ok(())
    }
}

/// Bring the next rows an older store held into `store`, about `facts`
/// facts of them: one turn. With none waiting it reads nothing.
///
/// A client brings them itself, behind its own work
/// ([`crate::Reactor::bring_older_rows`]); this is for a store with no
/// client on it.
pub fn bring_older_rows(store: &mut Store, facts: usize) -> Result<OlderRows> {
    bring_a_turn(store, facts, None)
}

/// [`bring_older_rows`]: the entities, what finds them and how far the copy
/// came are one change. The last turn does the deletes of meanwhile again,
/// by the catalog `attrs` ([`Tx::delete_again`]).
pub(crate) fn bring_a_turn(store: &mut Store, facts: usize, attrs: Option<AttrsStore>) -> Result<OlderRows> {
    let Some((place, names, touched, taken)) = store.read(|tx| match tx.older_rows_place()? {
        Some(place) => Ok(Some((place, tx.swift_names()?, tx.unanswered_touched()?, tx.taken_touched()?))),
        None => Ok(None),
    })?
    else {
        return Ok(OlderRows::default());
    };
    let source = Source::open(&place.source)?;
    let mut walk = Walk::begin(&source.by_ref(), names, place.after, touched, taken)?;
    // Nothing is kept of a turn but what it wrote, so what came first and is
    // in is passed over here.
    walk.first = store.read(|tx| {
        let mut left = Vec::new();
        for (id, number) in std::mem::take(&mut walk.first) {
            let key = key_of(&Eid::of(&id));
            let is_in = tx.row("SELECT 1 FROM found_ids WHERE e = ?1", [&key], |_| Ok(()))?.is_some();
            if !is_in && !tx.is_gone(&key)? {
                left.push((id, number));
            }
        }
        Ok(left)
    })?;
    let Turn { entities, last, done } = walk.turn(&source.by_ref(), facts)?;
    store.write(|tx| {
        // Another client may have brought the last of them since, and what
        // went after that is not written down as gone.
        if tx.older_rows_place()?.is_none() {
            return Ok(OlderRows::default());
        }
        let (entities, _) = tx.older_rows_take(entities)?;
        tx.settle_whole_run()?;
        tx.older_rows_reached(last.as_deref(), done)?;
        if let Some(attrs) = attrs.filter(|_| done) {
            tx.delete_again(&attrs)?;
        }
        Ok(OlderRows { entities, waiting: !done })
    })
}
