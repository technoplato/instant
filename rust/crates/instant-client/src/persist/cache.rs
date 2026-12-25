//! What lets a client show data and carry on with no network: the attribute
//! catalog, each query's last result, the device's local ids, the signed-in
//! user and the write streams still being sent.
//!
//! A query's result is kept one row per entity (`query_entities`, an
//! ordinary table keyed by query and entity: a row of a few kilobytes lies
//! whole in its page). The rows here are bytes: an id and that entity's
//! triples, as [`super::codec`] writes them, in the order of their keys.
//! This file knows which rows to write; the codec knows what is in them.

use super::codec::{decode_eid, read_datoms, triples_in, AttrId};
use super::older_answers::IS_WHOLE;
use super::{EntityRows, Error, KeptResults, Result, Tx};
use instant_core::attrs::InstantDBAttr;
use instant_core::compact::{Eid, SVal, Uuid};
use rusqlite::params;
use std::collections::{HashMap, HashSet};

/// What the server said about a query's result, beside its entities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryMeta {
    /// The query, as the text the client subscribed with.
    pub query: String,
    /// The version the server gave this result. A refresh delta names the
    /// version it applies to, so a result without one takes no delta.
    pub version: Option<i64>,
    /// It has the entities that the server's result had as of this
    /// transaction.
    pub processed_tx_id: Option<i64>,
    /// The server last said all of it as of this. `None` when that is
    /// `processed_tx_id` too, and no host counted the entities since.
    pub whole_tx_id: Option<i64>,
    pub page_info: Option<String>,
    pub aggregate: Option<String>,
}

/// A write stream the client is still sending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamWriter {
    /// The id the client chose for the stream.
    pub client_id: String,
    /// What proves to the server that a later connection is the same writer.
    pub reconnect_token: String,
    /// The id the server gave it, once it has.
    pub stream_id: Option<String>,
    pub done: bool,
    pub abort_reason: Option<String>,
}

/// How much more a stored result holds after a change of its rows than
/// before it.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Grown {
    pub rows: i64,
    pub triples: i64,
}

impl std::ops::AddAssign for Grown {
    fn add_assign(&mut self, more: Grown) {
        self.rows += more.rows;
        self.triples += more.triples;
    }
}

/// The key of the host's own note `name`: beside the store's keys, and never
/// one of them.
fn host_key(name: &str) -> String {
    format!("host/{name}")
}

/// The key of a fence in `meta`. No other key there starts with `fence/`, so a
/// fence of any name is never one of them.
fn fence_key(name: &str) -> String {
    format!("fence/{name}")
}

/// A column's bytes where SQLite holds them.
fn blob<'r>(row: &'r rusqlite::Row<'_>, column: usize) -> rusqlite::Result<&'r [u8]> {
    row.get_ref(column)?.as_blob().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Blob, Box::new(e))
    })
}

impl Tx<'_> {
    // ----- the attribute catalog -------------------------------------------

    /// Replace the catalog with these attributes, each `(id, json)`. It has
    /// no name until it is given one ([`Self::name_attrs`]).
    pub fn save_attrs(&mut self, attrs: &[(&str, &str)]) -> Result<()> {
        self.name_attrs(None)?;
        self.exec("DELETE FROM attrs", ())?;
        let mut insert = self
            .tx
            .prepare_cached("INSERT OR REPLACE INTO attrs (id, json) VALUES (?1, ?2)")?;
        for (id, json) in attrs {
            insert.execute(params![id, json])?;
        }
        Ok(())
    }

    /// Every attribute's JSON.
    pub fn load_attrs(&self) -> Result<Vec<String>> {
        let mut select = self.tx.prepare_cached("SELECT json FROM attrs")?;
        let rows = select
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Keep the server's name for the catalog as it is stored, or that it
    /// has none.
    pub fn name_attrs(&mut self, name: Option<&str>) -> Result<()> {
        match name {
            Some(name) => self.exec(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('attrs-hash', ?1)",
                [format!("{} {name}", InstantDBAttr::READ_AS)],
            )?,
            None => self.exec("DELETE FROM meta WHERE key = 'attrs-hash'", ())?,
        };
        Ok(())
    }

    /// The server's name for the stored catalog. A build that reads more of
    /// an attribute than the one that stored it lacks that part, and is told
    /// all of it again.
    pub fn attrs_name(&self) -> Result<Option<String>> {
        let kept: Option<String> =
            self.row("SELECT value FROM meta WHERE key = 'attrs-hash'", (), |r| r.get(0))?;
        let read_alike = format!("{} ", InstantDBAttr::READ_AS);
        Ok(kept.and_then(|kept| kept.strip_prefix(&read_alike).map(str::to_string)))
    }

    // ----- query results ---------------------------------------------------

    /// Store a query's whole result, each entity as `(e, data)`, replacing
    /// what was held for it. Returns `true` when nothing was held for this
    /// query before: one more result is stored, so there may be one to evict
    /// ([`Tx::evict_queries`]).
    pub fn save_query<'r>(
        &mut self,
        hash: &str,
        meta: &QueryMeta,
        entities: impl IntoIterator<Item = (&'r [u8], &'r [u8])>,
    ) -> Result<bool> {
        let held: Option<(i64, i64)> = self.row(
            "UPDATE queries
                SET query = ?2, version = ?3, processed_tx_id = ?4, page_info = ?5,
                    aggregate = ?6, updated_at_ms = ?7, used_at_ms = ?7, whole_tx_id = ?8
              WHERE hash = ?1
              RETURNING q_id, triples",
            params![
                hash,
                meta.query,
                meta.version,
                meta.processed_tx_id,
                meta.page_info,
                meta.aggregate,
                self.now,
                meta.whole_tx_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let (q_id, new, had) = match held {
            Some((q_id, had)) => {
                let gone = self.exec("DELETE FROM query_entities WHERE q_id = ?1", [q_id])?;
                self.counts.entity_deletes += gone as u64;
                // A peer's frames lay over the rows that just went.
                self.drop_peer_segments_of(q_id)?;
                (q_id, false, had)
            }
            None => {
                self.exec(
                    "INSERT INTO queries
                       (hash, query, version, processed_tx_id, page_info, aggregate,
                        updated_at_ms, used_at_ms, whole_tx_id)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, ?8)",
                    params![
                        hash,
                        meta.query,
                        meta.version,
                        meta.processed_tx_id,
                        meta.page_info,
                        meta.aggregate,
                        self.now,
                        meta.whole_tx_id
                    ],
                )?;
                self.known.queries += 1;
                (self.tx.last_insert_rowid(), true, 0)
            }
        };
        // How much the result holds: known here, where all of it is written,
        // and kept so that nobody has to count it.
        let (mut rows, mut triples) = (0i64, 0i64);
        {
            let mut put = self
                .tx
                .prepare_cached("INSERT OR REPLACE INTO query_entities (q_id, e, data) VALUES (?1, ?2, ?3)")?;
            for (e, data) in entities {
                put.execute(params![q_id, e, data])?;
                self.counts.entity_upserts += 1;
                self.counts.blob_bytes_written += (e.len() + data.len()) as u64;
                rows += 1;
                triples += triples_in(data) as i64;
            }
        }
        self.exec(
            "UPDATE queries SET entity_count = ?2, triples = ?3 WHERE q_id = ?1",
            params![q_id, rows, triples],
        )?;
        self.hold_more(triples - had);
        Ok(new)
    }

    /// Write one entity of a stored result as it is now.
    ///
    /// One already held is rewritten where it lies: it keeps its place among
    /// the rows (they lie in the order of their keys, which is the order they
    /// are read back in) and the key's index is not touched. Replacing it
    /// would move it to the end of the table.
    pub(super) fn put_entity(&mut self, q_id: i64, e: &[u8], data: &[u8]) -> Result<Grown> {
        let held = self.row(
            "SELECT rowid, data FROM query_entities WHERE q_id = ?1 AND e = ?2",
            params![q_id, e],
            |r| Ok((r.get::<_, i64>(0)?, triples_in(blob(r, 1)?) as i64)),
        )?;
        self.counts.entity_upserts += 1;
        self.counts.blob_bytes_written += (e.len() + data.len()) as u64;
        let holds = triples_in(data) as i64;
        Ok(match held {
            Some((rowid, held)) => {
                self.exec("UPDATE query_entities SET data = ?2 WHERE rowid = ?1", params![rowid, data])?;
                Grown { rows: 0, triples: holds - held }
            }
            None => {
                self.exec("INSERT INTO query_entities (q_id, e, data) VALUES (?1, ?2, ?3)", params![q_id, e, data])?;
                Grown { rows: 1, triples: holds }
            }
        })
    }

    /// Take one entity out of a stored result.
    pub(super) fn take_entity(&mut self, q_id: i64, e: &[u8]) -> Result<Grown> {
        let held = self.row(
            "DELETE FROM query_entities WHERE q_id = ?1 AND e = ?2 RETURNING data",
            params![q_id, e],
            |r| Ok(triples_in(blob(r, 0)?) as i64),
        )?;
        let Some(held) = held else { return Ok(Grown::default()) };
        self.counts.entity_deletes += 1;
        Ok(Grown { rows: -1, triples: -held })
    }

    /// Keep with a stored result how much more it holds now.
    pub(super) fn has_grown(&mut self, q_id: i64, by: Grown) -> Result<()> {
        if by != Grown::default() {
            self.exec(
                "UPDATE queries SET entity_count = entity_count + ?2, triples = triples + ?3 WHERE q_id = ?1",
                params![q_id, by.rows, by.triples],
            )?;
            self.hold_more(by.triples);
        }
        Ok(())
    }

    pub(super) fn hold_more(&mut self, triples: i64) {
        if let Some(held) = &mut self.known.triples {
            *held = held.saturating_add_signed(triples);
        }
    }

    /// How many triples the stored results hold together. They are added up
    /// the first time somebody asks, and known from there on.
    fn stored_triples(&mut self) -> Result<u64> {
        if let Some(held) = self.known.triples {
            return Ok(held);
        }
        let held: i64 = self.row("SELECT COALESCE(SUM(triples), 0) FROM queries", (), |r| r.get(0))?.unwrap_or(0);
        let held = held.max(0) as u64;
        self.known.triples = Some(held);
        Ok(held)
    }

    /// Change a stored result where the result changed: the entities in
    /// `removed` go, and each in `upserted` is written with all its triples.
    /// No other row of the result is read or written, so the cost follows
    /// the change, whatever the size of the result.
    ///
    /// Fails, storing nothing, when no result is held for the query: a
    /// change with no base would leave part of a result on disk.
    pub fn patch_query<'r>(
        &mut self,
        hash: &str,
        version: Option<i64>,
        processed_tx_id: Option<i64>,
        removed: impl IntoIterator<Item = &'r [u8]>,
        upserted: impl IntoIterator<Item = (&'r [u8], &'r [u8])>,
    ) -> Result<()> {
        let held: Option<i64> = self.row(
            "UPDATE queries
                SET version = ?2, processed_tx_id = ?3, updated_at_ms = ?4, used_at_ms = ?4
              WHERE hash = ?1
              RETURNING q_id",
            params![hash, version, processed_tx_id, self.now],
            |r| r.get(0),
        )?;
        let Some(q_id) = held else {
            return Err(Error::Invariant(format!(
                "no result is stored for query {hash}: a change needs the result it changes"
            )));
        };
        // What the server says is newer than any frame a peer gave: the
        // frames go into the rows first, and the change lands over them.
        // A frame that was lost changes nothing here: the server's change
        // was made on the server's own rows, and brings its own version.
        if self.known.peer_segments > 0 {
            self.fold_peer_segments_of(q_id)?;
        }
        let mut grown = Grown::default();
        for e in removed {
            grown += self.take_entity(q_id, e)?;
        }
        for (e, data) in upserted {
            grown += self.put_entity(q_id, e, data)?;
        }
        self.has_grown(q_id, grown)
    }

    /// Replace what is kept beside a stored result's rows: its page info and
    /// its aggregate, each as JSON text or nothing. A change of them alone
    /// (a delta that moved a page's cursors) writes this one row.
    ///
    /// Storing them for a query no result is held for stores nothing.
    pub fn set_query_beside(
        &mut self,
        hash: &str,
        page_info: Option<&str>,
        aggregate: Option<&str>,
    ) -> Result<()> {
        self.exec(
            "UPDATE queries SET page_info = ?2, aggregate = ?3 WHERE hash = ?1",
            params![hash, page_info, aggregate],
        )?;
        Ok(())
    }

    /// Keep with a stored result as of when the server last said all of it
    /// ([`QueryMeta::whole_tx_id`]).
    ///
    /// For a query that no result is held for it stores nothing.
    pub fn set_query_whole(&mut self, hash: &str, whole_tx_id: Option<i64>) -> Result<()> {
        self.exec("UPDATE queries SET whole_tx_id = ?2 WHERE hash = ?1", params![hash, whole_tx_id])?;
        Ok(())
    }

    /// The page info kept beside a stored result, and none of its rows.
    pub fn query_page_info(&self, hash: &str) -> Result<Option<String>> {
        let kept = self.row("SELECT page_info FROM queries WHERE hash = ?1", [hash], |r| r.get::<_, Option<String>>(0))?;
        Ok(kept.flatten())
    }

    /// A stored result, or `None`. One that is held by the names of its
    /// entities alone ([`super::older_answers`]) is none.
    pub fn load_query(&self, hash: &str) -> Result<Option<(QueryMeta, EntityRows)>> {
        let held: Option<(i64, QueryMeta)> = self.row(
            &format!(
                "SELECT q_id, query, version, processed_tx_id, page_info, aggregate, whole_tx_id
                   FROM queries WHERE hash = ?1 AND {IS_WHOLE}"
            ),
            [hash],
            |r| {
                Ok((
                    r.get(0)?,
                    QueryMeta {
                        query: r.get(1)?,
                        version: r.get(2)?,
                        processed_tx_id: r.get(3)?,
                        whole_tx_id: r.get(6)?,
                        page_info: r.get(4)?,
                        aggregate: r.get(5)?,
                    },
                ))
            },
        )?;
        let Some((q_id, mut meta)) = held else { return Ok(None) };
        // A peer's frames over the result, oldest first: none, but for a
        // result a trusted peer has added to since it was last folded.
        let pieces = self.peer_segments_of(q_id)?;
        // Without a frame that was lost, the result is at the version it
        // had before that frame: whoever reads it goes on from there.
        if let Some(lost) = &pieces.lost {
            meta.version = Some(lost.base_version);
        }
        let segments = pieces.segments;
        let mut select = self
            .tx
            .prepare_cached("SELECT e, data FROM query_entities WHERE q_id = ?1")?;
        let mut found = select.query([q_id])?;
        let mut rows = EntityRows::new();
        while let Some(row) = found.next()? {
            let e = blob(row, 0)?;
            // A frame that names the entity speaks for it, below.
            if segments.iter().any(|segment| segment.find(e).is_some()) {
                continue;
            }
            // Borrowed from SQLite's page and copied once, into the one buffer.
            rows.push(e, blob(row, 1)?);
        }
        for (at, segment) in segments.iter().enumerate() {
            for i in 0..segment.len() {
                let (e, data) = (segment.id(i), segment.data(i));
                let newer_names_it = segments[at + 1..].iter().any(|newer| newer.find(e).is_some());
                if !newer_names_it && !data.is_empty() {
                    rows.push(e, data);
                }
            }
        }
        Ok(Some((meta, rows)))
    }

    /// The entities in a stored result's own rows. What a peer's frame says
    /// over them is not looked at.
    pub(super) fn ids_of_result(&self, q_id: i64) -> Result<HashSet<Eid>> {
        let mut read = self.tx.prepare_cached("SELECT e FROM query_entities WHERE q_id = ?1")?;
        let ids = read
            .query_map([q_id], |r| Ok(decode_eid(blob(r, 0)?)))?
            .filter_map(|id| id.transpose())
            .collect::<rusqlite::Result<_>>()?;
        Ok(ids)
    }

    /// The hash of every query a result is stored for.
    pub fn query_hashes(&self) -> Result<Vec<String>> {
        let mut select = self
            .tx
            .prepare_cached("SELECT hash FROM queries ORDER BY used_at_ms DESC, hash")?;
        let rows = select
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Which of these triples of the entity kept under `e`, each an attribute's
    /// id and a value, a stored result says: one search of the key's index in
    /// each result, however many are asked about.
    ///
    /// A peer's frame that names the entity is not looked into: until it is
    /// folded into the rows it counts as one that says them all. So does a
    /// result that holds the entity by name alone: what it said is not here.
    pub(super) fn said_by_results(&self, e: &[u8], triples: &[(&str, &SVal)]) -> Result<Vec<bool>> {
        if triples.is_empty() || self.named_by_frames(&[e])?[0] {
            return Ok(vec![true; triples.len()]);
        }
        let mut said = vec![false; triples.len()];
        // By value: a triple is mostly a link, and no two of one attribute
        // lead to the same place.
        let mut asked: Vec<(&SVal, Option<Uuid>, &str, usize)> =
            triples.iter().enumerate().map(|(at, (attr, value))| (*value, Uuid::parse(attr), *attr, at)).collect();
        asked.sort_by(|x, y| x.0.cmp(y.0));
        let mut held = self.tx.prepare_cached(
            "SELECT h.data FROM queries q CROSS JOIN query_entities h ON h.q_id = q.q_id AND h.e = ?1",
        )?;
        let mut held = held.query([e])?;
        while let Some(row) = held.next()? {
            let data = blob(row, 0)?;
            if data.is_empty() {
                return Ok(vec![true; triples.len()]);
            }
            read_datoms(data, |id, value, _| {
                let from = asked.partition_point(|asked| *asked.0 < value);
                for (_, uuid, text, at) in asked[from..].iter().take_while(|asked| *asked.0 == value) {
                    said[*at] |= match id {
                        AttrId::Uuid(id) => *uuid == Some(id),
                        AttrId::Text(id) => id == *text,
                    };
                }
            });
            if said.iter().all(|said| *said) {
                break;
            }
        }
        Ok(said)
    }

    /// Which of the entities kept under these keys a stored result holds, or
    /// a peer's frame over one names.
    pub(super) fn held_by_results(&mut self, keys: &[&[u8]]) -> Result<Vec<bool>> {
        // To search one result for one key takes about as long as to read the
        // keys of the rows that so many triples are in. So a few are searched
        // for, and for many the keys of all results are read once.
        const A_SEARCH: u64 = 128;
        let mut held = self.named_by_frames(keys)?;
        if keys.is_empty() {
            return Ok(held);
        }
        if keys.len() as u64 * self.known.queries * A_SEARCH <= self.stored_triples()? {
            let mut find = self.tx.prepare_cached(
                "SELECT EXISTS (
                   SELECT 1 FROM queries q CROSS JOIN query_entities h ON h.q_id = q.q_id AND h.e = ?1)",
            )?;
            for (e, held) in keys.iter().zip(&mut held) {
                *held = *held || find.query_row([e], |r| r.get(0))?;
            }
            return Ok(held);
        }
        let places: HashMap<&[u8], usize> = keys.iter().enumerate().map(|(at, e)| (*e, at)).collect();
        let mut all = self.tx.prepare_cached("SELECT e FROM query_entities")?;
        let mut all = all.query(())?;
        while let Some(row) = all.next()? {
            if let Some(at) = places.get(blob(row, 0)?) {
                held[*at] = true;
            }
        }
        Ok(held)
    }

    /// Which of the entities kept under these keys a frame names that a peer
    /// gave over a stored result.
    fn named_by_frames(&self, keys: &[&[u8]]) -> Result<Vec<bool>> {
        let mut named = vec![false; keys.len()];
        if self.known.peer_segments == 0 || keys.is_empty() {
            return Ok(named);
        }
        let mut results = self.tx.prepare_cached("SELECT DISTINCT q_id FROM peer_segments")?;
        let results = results.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<Vec<i64>>>()?;
        for q_id in results {
            for segment in self.peer_segments_of(q_id)?.segments {
                for (e, named) in keys.iter().zip(&mut named) {
                    *named = *named || segment.find(e).is_some();
                }
            }
        }
        Ok(named)
    }

    /// Whether a stored result was used within the last day, as far as that
    /// was noted.
    pub(crate) fn was_used_today(&self, hash: &str) -> Result<bool> {
        const DAY: i64 = 24 * 60 * 60 * 1_000;
        let used: Option<i64> = self.row("SELECT used_at_ms FROM queries WHERE hash = ?1", [hash], |r| r.get(0))?;
        Ok(used.is_some_and(|used| used > self.now - DAY))
    }

    /// Note that a stored result was just used, so it is evicted last.
    pub fn touch_query(&mut self, hash: &str) -> Result<()> {
        self.exec(
            "UPDATE queries SET used_at_ms = ?2 WHERE hash = ?1",
            params![hash, self.now],
        )?;
        Ok(())
    }

    pub fn remove_query(&mut self, hash: &str) -> Result<()> {
        // A peer's frames go with the result, and the files of the large
        // ones are not rows: they are named here to be removed.
        if self.known.peer_segments > 0 {
            let q_id: Option<i64> =
                self.row("SELECT q_id FROM queries WHERE hash = ?1", [hash], |r| r.get(0))?;
            if let Some(q_id) = q_id {
                self.drop_peer_segments_of(q_id)?;
            }
        }
        let held = self.row("DELETE FROM queries WHERE hash = ?1 RETURNING triples", [hash], |r| r.get::<_, i64>(0))?;
        if let Some(held) = held {
            self.known.queries = self.known.queries.saturating_sub(1);
            self.hold_more(-held);
        }
        Ok(())
    }

    /// Let go of stored results, the one used longest ago first, until they
    /// pass none of the limits of `keep`. Those named in `except` (the queries
    /// subscribed right now) stay, and count. Returns how many went.
    ///
    /// The first call after a launch reads what is said of each result: it
    /// adds up what they hold, and finds the ones nobody used for long. From
    /// there on nothing is read while they are within the limits.
    pub fn evict_queries(&mut self, keep: &KeptResults, except: &[&str]) -> Result<usize> {
        let is_first = self.known.triples.is_none();
        let mut triples = self.stored_triples()?;
        if !is_first && self.known.queries <= keep.results as u64 && triples <= keep.triples {
            return Ok(0);
        }
        let results = {
            let mut select = self
                .tx
                .prepare_cached("SELECT hash, used_at_ms, triples FROM queries ORDER BY used_at_ms, hash DESC")?;
            let rows = select.query_map((), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.collect::<rusqlite::Result<Vec<(String, i64, i64)>>>()?
        };
        let too_long_ago = self.now.saturating_sub(keep.unused_ms);
        let mut left = results.len();
        let mut evicted = 0usize;
        for (hash, used, holds) in results {
            if used >= too_long_ago && left <= keep.results && triples <= keep.triples {
                break;
            }
            if except.contains(&hash.as_str()) {
                continue;
            }
            self.remove_query(&hash)?;
            left -= 1;
            triples = triples.saturating_sub(holds as u64);
            evicted += 1;
        }
        Ok(evicted)
    }

    // ----- local ids and the user -------------------------------------------

    /// The device's id for `name`. The first call stores `fresh` and returns
    /// it; every later call, on any launch, returns that same id.
    pub fn local_id(&mut self, name: &str, fresh: &str) -> Result<String> {
        self.exec(
            "INSERT OR IGNORE INTO local_ids (name, id) VALUES (?1, ?2)",
            params![name, fresh],
        )?;
        Ok(self
            .tx
            .prepare_cached("SELECT id FROM local_ids WHERE name = ?1")?
            .query_row([name], |r| r.get(0))?)
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&self) -> Result<Vec<(String, String)>> {
        let mut read = self.tx.prepare("SELECT name, id FROM local_ids ORDER BY name")?;
        let ids = read.query_map((), |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        Ok(ids)
    }

    /// What the host keeps under `name`, which is its own: the store reads
    /// nothing from it.
    pub fn host_note(&self, name: &str) -> Result<Option<String>> {
        self.row("SELECT value FROM meta WHERE key = ?1", [host_key(name)], |r| r.get(0))
    }

    /// What the host keeps under each name that begins with `prefix`.
    pub fn host_notes(&self, prefix: &str) -> Result<HashMap<String, String>> {
        // The keys lie in the order of their bytes, so those that begin alike
        // lie together: the first of another kind ends it.
        let (from, kind) = (host_key(prefix), host_key(""));
        let mut read = self.tx.prepare_cached("SELECT key, value FROM meta WHERE key >= ?1 ORDER BY key")?;
        let mut rows = read.query([&from])?;
        let mut notes = HashMap::new();
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            if !key.starts_with(&from) {
                break;
            }
            notes.insert(key[kind.len()..].to_string(), row.get(1)?);
        }
        Ok(notes)
    }

    /// Keep `text` for the host under `name`, or nothing with `None`.
    pub fn keep_host_note(&mut self, name: &str, text: Option<&str>) -> Result<()> {
        match text {
            Some(text) => self.exec(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                params![host_key(name), text],
            )?,
            None => self.exec("DELETE FROM meta WHERE key = ?1", [host_key(name)])?,
        };
        Ok(())
    }

    /// Store the signed-in user, or remove it with `None`.
    pub fn save_user(&mut self, user: Option<&str>) -> Result<()> {
        match user {
            Some(json) => self.exec(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('user', ?1)",
                [json],
            )?,
            None => self.exec("DELETE FROM meta WHERE key = 'user'", ())?,
        };
        Ok(())
    }

    pub fn load_user(&self) -> Result<Option<String>> {
        self.row("SELECT value FROM meta WHERE key = 'user'", (), |r| r.get(0))
    }

    // ----- catch-up fences -------------------------------------------------

    /// Keep where a catch-up read has got to, under `name`, as text the
    /// caller wrote (`crate::paging::SettledFence`). It lands with everything
    /// else this transaction does or not at all: a caller that applies a page
    /// of rows and saves the fence in one transaction can never find the
    /// fence ahead of the rows after a crash.
    pub fn save_fence(&mut self, name: &str, fence: &str) -> Result<()> {
        self.exec(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
            params![fence_key(name), fence],
        )?;
        Ok(())
    }

    /// The fence kept under `name`, or `None`.
    pub fn load_fence(&self, name: &str) -> Result<Option<String>> {
        self.row("SELECT value FROM meta WHERE key = ?1", [fence_key(name)], |r| r.get(0))
    }

    /// Forget the fence kept under `name`: the next catch-up reads from the
    /// beginning.
    pub fn remove_fence(&mut self, name: &str) -> Result<()> {
        self.exec("DELETE FROM meta WHERE key = ?1", [fence_key(name)])?;
        Ok(())
    }

    // ----- write streams ---------------------------------------------------

    pub fn save_stream_writer(&mut self, writer: &StreamWriter) -> Result<()> {
        self.exec(
            "INSERT INTO stream_writers (client_id, reconnect_token, stream_id, done, abort_reason)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (client_id) DO UPDATE SET
               reconnect_token = excluded.reconnect_token, stream_id = excluded.stream_id,
               done = excluded.done, abort_reason = excluded.abort_reason",
            params![
                writer.client_id,
                writer.reconnect_token,
                writer.stream_id,
                writer.done as i64,
                writer.abort_reason
            ],
        )?;
        Ok(())
    }

    pub fn load_stream_writers(&self) -> Result<Vec<StreamWriter>> {
        let mut select = self.tx.prepare_cached(
            "SELECT client_id, reconnect_token, stream_id, done, abort_reason
               FROM stream_writers ORDER BY client_id",
        )?;
        let rows = select
            .query_map([], |r| {
                Ok(StreamWriter {
                    client_id: r.get(0)?,
                    reconnect_token: r.get(1)?,
                    stream_id: r.get(2)?,
                    done: r.get::<_, i64>(3)? != 0,
                    abort_reason: r.get(4)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Keep a chunk a write stream was given, at its byte offset.
    pub fn append_stream_chunk(&mut self, client_id: &str, byte_offset: u64, chunk: &str) -> Result<()> {
        self.exec(
            "INSERT OR REPLACE INTO stream_chunks (client_id, byte_offset, byte_len, chunk)
             VALUES (?1, ?2, ?3, ?4)",
            params![client_id, byte_offset as i64, chunk.len() as i64, chunk],
        )?;
        Ok(())
    }

    /// The server has everything before `byte_offset` on disk: the chunks
    /// that end at or before it are no longer needed.
    pub fn mark_stream_flushed(&mut self, client_id: &str, byte_offset: u64) -> Result<()> {
        self.exec(
            "DELETE FROM stream_chunks WHERE client_id = ?1 AND byte_offset + byte_len <= ?2",
            params![client_id, byte_offset as i64],
        )?;
        Ok(())
    }

    /// A stream's kept chunks, each with its byte offset, in order.
    pub fn load_stream_chunks(&self, client_id: &str) -> Result<Vec<(u64, String)>> {
        let mut select = self.tx.prepare_cached(
            "SELECT byte_offset, chunk FROM stream_chunks WHERE client_id = ?1 ORDER BY byte_offset",
        )?;
        let rows = select
            .query_map([client_id], |r| Ok((r.get::<_, i64>(0)? as u64, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn remove_stream_writer(&mut self, client_id: &str) -> Result<()> {
        self.exec("DELETE FROM stream_writers WHERE client_id = ?1", [client_id])?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::Store;
    use super::*;

    fn meta() -> QueryMeta {
        QueryMeta {
            query: "{}".into(),
            version: Some(1),
            processed_tx_id: None,
            whole_tx_id: None,
            page_info: None,
            aggregate: None,
        }
    }

    /// How many entity rows the file holds, for every query together.
    fn entity_rows(store: &mut Store) -> i64 {
        store
            .read(|tx| Ok(tx.tx.query_row("SELECT COUNT(*) FROM query_entities", (), |r| r.get(0))?))
            .unwrap()
    }

    fn ids(store: &mut Store, hash: &str) -> Vec<Vec<u8>> {
        let (_, rows) = store.read(|tx| tx.load_query(hash)).unwrap().unwrap();
        let mut ids: Vec<Vec<u8>> = rows.ids().map(<[u8]>::to_vec).collect();
        ids.sort();
        ids
    }

    const TWO: [(&[u8], &[u8]); 2] = [(b"e1", b"one"), (b"e2", b"two")];

    #[test]
    fn a_query_that_is_removed_or_evicted_takes_its_entities_with_it() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .write(|tx| {
                tx.save_query("a", &meta(), TWO)?;
                tx.save_query("b", &meta(), TWO)
            })
            .unwrap();
        assert_eq!(entity_rows(&mut store), 4);

        store.write(|tx| tx.remove_query("a")).unwrap();
        assert_eq!(entity_rows(&mut store), 2);
        let none = KeptResults { results: 0, ..KeptResults::default() };
        assert_eq!(store.write(|tx| tx.evict_queries(&none, &[])).unwrap(), 1);
        assert_eq!(entity_rows(&mut store), 0, "no entity is left without its query");
    }

    #[test]
    fn a_query_stored_again_after_it_was_removed_starts_from_nothing() {
        let mut store = Store::open_in_memory().unwrap();
        store.write(|tx| tx.save_query("a", &meta(), TWO)).unwrap();
        store.write(|tx| tx.remove_query("a")).unwrap();
        let new = store
            .write(|tx| tx.save_query("a", &meta(), [(&b"e9"[..], &b"nine"[..])]))
            .unwrap();
        assert!(new);
        assert_eq!(ids(&mut store, "a"), vec![b"e9".to_vec()]);
    }

    #[test]
    fn a_result_that_was_counted_since_says_when_all_of_it_was_said() {
        let mut store = Store::open_in_memory().unwrap();
        let numbers = |store: &mut Store| {
            let (held, _) = store.read(|tx| tx.load_query("a")).unwrap().unwrap();
            (held.processed_tx_id, held.whole_tx_id)
        };
        let counted = QueryMeta { processed_tx_id: Some(9), whole_tx_id: Some(5), ..meta() };
        store.write(|tx| tx.save_query("a", &counted, TWO)).unwrap();
        assert_eq!(numbers(&mut store), (Some(9), Some(5)));
        store.write(|tx| tx.patch_query("a", None, Some(10), [&b"e1"[..]], std::iter::empty())).unwrap();
        assert_eq!(numbers(&mut store), (Some(10), Some(5)), "one that leaves says nothing of the others");
        store.write(|tx| tx.set_query_whole("a", None)).unwrap();
        assert_eq!(numbers(&mut store), (Some(10), None));
        store.write(|tx| tx.save_query("a", &counted, TWO)).unwrap();
        store.write(|tx| tx.save_query("a", &meta(), TWO)).unwrap();
        assert_eq!(numbers(&mut store), (None, None), "written whole");
    }

    #[test]
    fn page_info_and_aggregate_are_kept_with_a_result_and_changed_alone() {
        let mut store = Store::open_in_memory().unwrap();
        let paged = QueryMeta {
            page_info: Some(r#"{"todos":{"has-next-page?":true}}"#.to_string()),
            aggregate: Some(r#"{"todos":{"count":2}}"#.to_string()),
            ..meta()
        };
        store.write(|tx| tx.save_query("a", &paged, TWO)).unwrap();
        let (held, _) = store.read(|tx| tx.load_query("a")).unwrap().unwrap();
        assert_eq!(held, paged);

        // A change of the rows leaves them as they are.
        store
            .write(|tx| tx.patch_query("a", Some(2), None, [&b"e1"[..]], std::iter::empty()))
            .unwrap();
        let (held, _) = store.read(|tx| tx.load_query("a")).unwrap().unwrap();
        assert_eq!((held.page_info, held.aggregate), (paged.page_info.clone(), paged.aggregate.clone()));

        // A change of them alone writes no entity.
        let before = store.metrics();
        store
            .write(|tx| tx.set_query_beside("a", Some(r#"{"todos":{"has-next-page?":false}}"#), None))
            .unwrap();
        let wrote = store.metrics().since(&before);
        assert_eq!((wrote.commits, wrote.entity_upserts, wrote.entity_deletes), (1, 0, 0));
        let (held, rows) = store.read(|tx| tx.load_query("a")).unwrap().unwrap();
        assert_eq!(held.page_info.as_deref(), Some(r#"{"todos":{"has-next-page?":false}}"#));
        assert_eq!(held.aggregate, None);
        assert_eq!(rows.iter().count(), 1, "the rows are as the patch left them");

        // For a query no result is held for, nothing is stored.
        store.write(|tx| tx.set_query_beside("never", Some("{}"), None)).unwrap();
        assert!(store.read(|tx| tx.load_query("never")).unwrap().is_none());
    }

    #[test]
    fn a_fence_is_kept_by_name_and_lands_with_its_transaction_or_not_at_all() {
        let mut store = Store::open_in_memory().unwrap();
        store.bind("app", "https://example.test").unwrap();
        assert_eq!(store.read(|tx| tx.load_fence("lines")).unwrap(), None);

        store
            .write(|tx| {
                tx.save_query("a", &meta(), TWO)?;
                tx.save_fence("lines", "first")
            })
            .unwrap();
        assert_eq!(store.read(|tx| tx.load_fence("lines")).unwrap().as_deref(), Some("first"));

        // A transaction that fails after saving the fence leaves the fence
        // where it was: the rows it was saved with are not there either.
        let failed: Result<()> = store.write(|tx| {
            tx.save_fence("lines", "second")?;
            tx.patch_query("no such query", None, None, std::iter::empty(), std::iter::empty())
        });
        assert!(failed.is_err());
        assert_eq!(store.read(|tx| tx.load_fence("lines")).unwrap().as_deref(), Some("first"));

        // Another name is another fence, and the file's owner is untouched.
        store.write(|tx| tx.save_fence("notes", "n")).unwrap();
        store.write(|tx| tx.remove_fence("lines")).unwrap();
        assert_eq!(store.read(|tx| tx.load_fence("lines")).unwrap(), None);
        assert_eq!(store.read(|tx| tx.load_fence("notes")).unwrap().as_deref(), Some("n"));
        assert!(store.bind("app", "https://example.test").is_ok());
    }

    /// How many pages the database holds.
    fn pages(store: &mut Store) -> i64 {
        store
            .read(|tx| Ok(tx.tx.query_row("PRAGMA page_count", (), |r| r.get(0))?))
            .unwrap()
    }

    /// How many pages SQLite has written out of its cache, to the log or to
    /// the database, since the connection opened
    /// (`SQLITE_DBSTATUS_CACHE_WRITE`).
    fn pages_written(store: &Store) -> i64 {
        let (mut now, mut high) = (0, 0);
        // SAFETY: the connection is open for as long as `store` is borrowed,
        // and SQLite writes two integers through the two pointers.
        let status = unsafe {
            rusqlite::ffi::sqlite3_db_status(
                store.conn.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
                &mut now,
                &mut high,
                0,
            )
        };
        assert_eq!(status, rusqlite::ffi::SQLITE_OK);
        i64::from(now)
    }

    /// A result of wide rows (a line of text with its word timings is over a
    /// thousand bytes) takes about its own size on disk, and each page of it
    /// is written once.
    ///
    /// Both failed before. In a table that is its own index a row of more
    /// than a quarter of a page is given a page of its own, so these rows
    /// took well over twice their size. And rows written in a hash map's
    /// order landed on pages all over that index, more pages than the 2 MB
    /// cache holds, so each was read back, changed and written out again.
    /// The rows here are in key order, as [`crate::persist::EncodedDiff`]
    /// gives them.
    #[test]
    fn wide_rows_take_their_own_size_on_disk_and_each_page_is_written_once() {
        const ROWS: u32 = 4_000;
        const ROW_BYTES: usize = 1_300;
        let mut keys: Vec<Vec<u8>> = (0..ROWS)
            .map(|n| {
                // 17 bytes, as a uuid's key is.
                let mut key = vec![1u8];
                key.extend_from_slice(&u128::from(n).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835).to_be_bytes());
                key
            })
            .collect();
        keys.sort();
        let data = vec![7u8; ROW_BYTES];

        let dir = std::env::temp_dir().join(format!("instant-client-wide-rows-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut store = Store::open(dir.join("store.sqlite"), Default::default()).unwrap();
        let (written_before, pages_before) = (pages_written(&store), pages(&mut store));
        store
            .write(|tx| tx.save_query("a", &meta(), keys.iter().map(|k| (&k[..], &data[..]))))
            .unwrap();
        assert_eq!(entity_rows(&mut store), i64::from(ROWS));
        let written = pages_written(&store) - written_before;
        let took = pages(&mut store) - pages_before;
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);

        let row_bytes = i64::from(ROWS) * (ROW_BYTES as i64 + 17);
        assert!(
            took * 4096 < row_bytes * 5 / 4,
            "{took} pages for {row_bytes} bytes of rows: more than a quarter over their own size"
        );
        assert!(
            written < took * 5 / 4,
            "{written} pages written for the {took} the rows took: each should be written once"
        );
    }

    #[test]
    fn the_same_entity_in_two_queries_is_a_row_in_each() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .write(|tx| {
                tx.save_query("a", &meta(), TWO)?;
                tx.save_query("b", &meta(), TWO)
            })
            .unwrap();
        // One query loses the entity, and has another rewritten.
        store
            .write(|tx| tx.patch_query("a", Some(2), None, [&b"e1"[..]], [(&b"e2"[..], &b"two, again"[..])]))
            .unwrap();
        assert_eq!(ids(&mut store, "a"), vec![b"e2".to_vec()]);
        assert_eq!(ids(&mut store, "b"), vec![b"e1".to_vec(), b"e2".to_vec()]);
        let (_, rows) = store.read(|tx| tx.load_query("a")).unwrap().unwrap();
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![(&b"e2"[..], &b"two, again"[..])]);
        // Removing an entity that is not there removes nothing.
        let before = store.metrics();
        store
            .write(|tx| tx.patch_query("a", Some(3), None, [&b"never"[..]], std::iter::empty()))
            .unwrap();
        assert_eq!(store.metrics().since(&before).entity_deletes, 0);
    }
}
