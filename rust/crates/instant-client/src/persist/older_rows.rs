//! The rows the Swift client held of the server's answers, brought into the
//! device's one copy of every entity ([`super::device`]).
//!
//! ```text
//!   the Swift file (opened read-only, never written)
//!     ├─ instant_attributes ─▶ swift_attributes   every row, at the first launch
//!     ├─ instant_triples ────▶ device_entities    up to 50,000 facts: at the first launch
//!     │                                           more: a turn at a time, behind the client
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
//! what the server said since stands.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use instant_core::compact::{Eid, SVal};
use instant_core::value::Value;
use rusqlite::{params, Connection, OpenFlags};

use super::device::{Fact, IMPORTING};
use super::files::{FileKey, FileRecord, FilesTurn};
use super::swift_body::{value_text, Json};
use super::{Result, Store, Tx};

/// How many facts a first launch brings in its own transaction.
pub(crate) const AT_ONCE: u64 = 50_000;

/// A file past this size is not counted: it holds more than a launch brings.
const COUNTED_UNDER: u64 = 256 << 20;

/// The note that says where the Swift file is.
const SOURCE: &str = "older/source";
/// The note that holds the id of the last entity that is wholly in: its row,
/// and every row that finds it.
const CURSOR: &str = "older/cursor";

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

/// What a turn read: whole entities, and where it stopped.
pub(crate) struct Turn {
    pub(crate) entities: Vec<(Eid, Vec<Fact>)>,
    /// The id of the last entity read; `None` when the turn read none.
    pub(crate) last: Option<String>,
    /// Nothing is left after it.
    pub(crate) done: bool,
}

/// What each attribute id of the Swift catalog is called, `namespace/name`.
#[derive(Default)]
pub(crate) struct Names(HashMap<String, Arc<str>>);

impl Names {
    fn add(&mut self, id: String, json: &str) {
        // An attribute this build cannot read names nothing.
        let Ok(attr) = serde_json::from_str::<serde_json::Value>(json) else { return };
        let (Some(ns), Some(name)) =
            (attr.get("namespace").and_then(|n| n.as_str()), attr.get("name").and_then(|n| n.as_str()))
        else {
            return;
        };
        self.0.insert(id, Arc::from(format!("{ns}/{name}")));
    }

    /// The name a fact under `id` is kept by. An id the catalog does not
    /// hold is its own name when it is shaped as one (the Swift client's
    /// own ids are), and names nothing otherwise.
    fn of(&mut self, id: &str) -> Option<Arc<str>> {
        if let Some(name) = self.0.get(id) {
            return Some(name.clone());
        }
        let (ns, label) = id.split_once('/')?;
        if ns.is_empty() || label.is_empty() {
            return None;
        }
        let name: Arc<str> = Arc::from(id);
        self.0.insert(id.to_string(), name.clone());
        Some(name)
    }
}

/// A value as the Swift client coded it, as the device keeps one.
fn value_of(coded: &str) -> Option<SVal> {
    let json = Json::parse(coded).ok()?;
    let mut sent = String::new();
    value_text(&json, &mut sent).ok()?;
    let value = Json::parse(&sent).ok()?.to_value()?;
    Some(SVal::from_value(&Value::from_json(&value)))
}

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
    conn: &'a Connection,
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
                turn.entities.push((Eid::of(&id), facts));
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
            // A fact with no name to keep it under, or of a kind this build
            // does not know, is left where it is.
            if let (Some(attr), Some(value)) = (names.of(&attribute), value_of(&coded)) {
                if let Some((_, facts)) = open.as_mut() {
                    facts.push(Fact { attr, value, time });
                }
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
        let mut select = self.conn.prepare_cached(
            "SELECT attribute_id, value_json, tx_time_ms FROM instant_triples
             WHERE entity_id = ?1 ORDER BY attribute_id, value_json",
        )?;
        let mut rows = select.query([&id])?;
        let mut whole = Vec::new();
        while let Some(row) = rows.next()? {
            let (attribute, coded, time): (String, String, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
            if let (Some(attr), Some(value)) = (names.of(&attribute), value_of(&coded)) {
                whole.push(Fact { attr, value, time });
            }
        }
        turn.entities.push((Eid::of(&id), whole));
        turn.last = Some(id);
        Ok(turn)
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
    pub(crate) fn older_rows_take(&mut self, entities: Vec<(Eid, Vec<Fact>)>) -> Result<(u64, u64)> {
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
        } else if last.is_some() {
            self.set_device_note(CURSOR, last)?;
        }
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
    let Some((place, mut names)) = store.read(|tx| match tx.older_rows_place()? {
        Some(place) => Ok(Some((place, tx.swift_names()?))),
        None => Ok(None),
    })?
    else {
        return Ok(OlderRows::default());
    };
    let source = Source::open(&place.source)?;
    let Turn { entities, last, done } = source.by_ref().turn(&mut names, place.after.as_deref(), facts)?;
    store.write(|tx| {
        let (entities, _) = tx.older_rows_take(entities)?;
        tx.settle_whole_run()?;
        tx.older_rows_reached(last.as_deref(), done)?;
        Ok(OlderRows { entities, waiting: !done })
    })
}
