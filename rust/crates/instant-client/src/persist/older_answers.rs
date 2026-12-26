//! The answers an older client kept, each held here by name.
//!
//! ```text
//!   the Swift file
//!     ├─ instant_live_query_results ──▶ queries          the question, where its page starts and
//!     │                                                  ends, when it was last asked for, and how
//!     │                                                  new the answer is: -1, then -2, …
//!     └─ instant_live_query_triples ──▶ query_entities   what it held, each an id and no data
//! ```
//!
//! With no network a list shows what the server's last answer to it held
//! ([`super::answered`]). At the first launch after a move that is an answer
//! the Swift client kept. What the answer said of its entities lies among
//! that client's rows, and comes with them ([`super::older_rows`]). Which
//! entities it held is in no row. So that comes here, and nothing else does.
//!
//! An answer held by name is shown to nobody by itself, and no change is laid
//! over it: the server is asked for the whole. What it says then is held
//! against the names, so that what has left goes from the list and from the
//! device.
//!
//! How far the server had got with an answer, only a newer version of that
//! client wrote down. But each wrote down when an answer came. So they are
//! numbered by how new they are, back from the server's first transaction,
//! which is 1: whatever the server says from now on is newer than all of
//! them. A row has the number of the newest that held it
//! ([`Tx::device_number`]), and so is newer than an answer that came before
//! that one, as is a row the server spoke of since.

use std::collections::{HashMap, HashSet};

use instant_core::compact::Eid;
use rusqlite::params;
use serde_json::{json, Map, Value};

use super::codec::SortedKeys;
use super::older_rows::SourceRef;
use super::{Result, Tx};
use crate::reactor::query_hash;

/// Of a row of `queries`: all of the answer is here, not the names alone.
pub(super) const IS_WHOLE: &str = "COALESCE(processed_tx_id, 0) >= 0";

/// An answer the Swift client kept.
pub(crate) struct OlderAnswer {
    query: String,
    /// What the answers to that query are kept under.
    hash: String,
    /// How new it is: -1 for the newest. Two that came at one moment are as
    /// new as each other.
    number: i64,
    updated_at_ms: i64,
    used_at_ms: i64,
    /// The Swift client had it in memory at a launch.
    is_loaded: bool,
    triples: i64,
    page_info: Option<String>,
    /// The entities it held.
    ids: Vec<String>,
}

impl SourceRef<'_> {
    /// The answers the file holds, the newest first. One that is kept under
    /// no question, as those are that the Swift client is letting go of, is
    /// passed over: nobody can ask for it.
    ///
    /// An older file says nothing of pages, nor of what is loaded: then all
    /// is. One older still has the answers in another form, of which nothing
    /// is read.
    pub(crate) fn answers(&self) -> Result<Vec<OlderAnswer>> {
        let of_results = self.columns("instant_live_query_results")?;
        if !of_results.contains("query_id") || !self.columns("instant_live_query_triples")?.contains("query_id") {
            return Ok(Vec::new());
        }
        let column = |name: &'static str| if of_results.contains(name) { name } else { "NULL" };
        let mut results = self.conn.prepare(&format!(
            "SELECT query_id, query_key, triple_count, updated_at_ms, {}, {} FROM instant_live_query_results
              ORDER BY updated_at_ms DESC, query_id DESC",
            column("unloaded_at_ms"),
            column("page_info_json"),
        ))?;
        let mut held =
            self.conn.prepare("SELECT DISTINCT entity_id FROM instant_live_query_triples WHERE query_id = ?1")?;
        let mut answers: Vec<OlderAnswer> = Vec::new();
        let mut rows = results.query(())?;
        while let Some(row) = rows.next()? {
            let query: String = row.get(1)?;
            let Some(question) = serde_json::from_str(&query).ok().filter(Value::is_object) else { continue };
            let (updated_at_ms, unloaded_at_ms): (i64, Option<i64>) = (row.get(3)?, row.get(4)?);
            let page_info: Option<String> = row.get(5)?;
            answers.push(OlderAnswer {
                hash: query_hash(&question),
                query,
                number: match answers.last() {
                    None => -1,
                    Some(newer) if newer.updated_at_ms == updated_at_ms => newer.number,
                    Some(newer) => newer.number - 1,
                },
                updated_at_ms,
                // It was in use when it was let go of.
                used_at_ms: updated_at_ms.max(unloaded_at_ms.unwrap_or(0)),
                is_loaded: unloaded_at_ms.is_none(),
                triples: row.get::<_, Option<i64>>(2)?.unwrap_or(0),
                page_info: page_info.and_then(|kept| as_the_server_says(&question, &kept)),
                ids: held.query_map([row.get::<_, i64>(0)?], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?,
            });
        }
        Ok(answers)
    }

    /// The columns of a table of the file. None for one it does not have.
    fn columns(&self, table: &str) -> Result<HashSet<String>> {
        let mut read = self.conn.prepare("SELECT name FROM pragma_table_info(?1)")?;
        let names = read.query_map([table], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(names)
    }
}

/// Where a page of the answer to `question` starts and ends, as the Swift
/// client `kept` it, in the words the server has for it. A cursor that client
/// worked out itself has no such words, and is left out.
fn as_the_server_says(question: &Value, kept: &str) -> Option<String> {
    let mut asked = question.as_object()?.keys().filter(|name| !name.starts_with("$$"));
    let (Some(space), None) = (asked.next(), asked.next()) else { return None };
    let kept: Value = serde_json::from_str(kept).ok()?;
    let mut info = Map::new();
    for (name, theirs) in [("has-next-page?", "hasNextPage"), ("has-previous-page?", "hasPreviousPage")] {
        info.insert(name.to_string(), kept.get(theirs)?.clone());
    }
    for (name, theirs) in [("start-cursor", "startCursor"), ("end-cursor", "endCursor")] {
        let cursor = kept.get(theirs).and_then(|cursor| cursor.get("liveTuple")).filter(|tuple| tuple.is_array());
        info.extend(cursor.map(|tuple| (name.to_string(), tuple.clone())));
    }
    Some(json!({ space: info }).to_string())
}

/// What comes first of an older store's rows, each with its number
/// ([`Tx::device_number`]; 0 for one that nobody says anything of): what its
/// unanswered writes `touched`; what the server had `taken` of its writes,
/// with the transaction it took each as; and what its lists held, those it
/// showed at a launch before the others.
pub(super) fn what_comes_first(
    touched: Vec<String>,
    taken: Vec<(String, i64)>,
    answers: &[OlderAnswer],
) -> Vec<(String, i64)> {
    let mut numbers: HashMap<&str, i64> = HashMap::new();
    for answer in answers {
        for id in &answer.ids {
            // The newest that held it comes first.
            numbers.entry(id).or_insert(answer.number);
        }
    }
    for (id, upto) in &taken {
        let number = numbers.entry(id).or_insert(*upto);
        *number = (*number).max(*upto);
    }
    let (loaded, others): (Vec<_>, Vec<_>) = answers.iter().partition(|answer| answer.is_loaded);
    let held = loaded.into_iter().chain(others).flat_map(|answer| &answer.ids);
    let mut seen: HashSet<&str> = HashSet::new();
    touched
        .iter()
        .chain(taken.iter().map(|(id, _)| id))
        .chain(held)
        .filter(|id| seen.insert(id.as_str()))
        .map(|id| (id.clone(), numbers.get(id.as_str()).copied().unwrap_or(0)))
        .collect()
}

impl Tx<'_> {
    /// Keep these answers, each by the names of what it held. One to a
    /// question this store has an answer to stays out. Returns how many were
    /// kept.
    pub(super) fn keep_older_answers(&mut self, answers: &[OlderAnswer]) -> Result<u64> {
        let mut kept = 0;
        for answer in answers {
            let held: HashSet<Eid> = answer.ids.iter().map(|id| Eid::of(id)).collect();
            let q_id: Option<i64> = self.row(
                "INSERT INTO queries
                   (hash, query, processed_tx_id, page_info, updated_at_ms, used_at_ms, entity_count, triples)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (hash) DO NOTHING RETURNING q_id",
                params![
                    answer.hash,
                    answer.query,
                    answer.number,
                    answer.page_info,
                    answer.updated_at_ms,
                    answer.used_at_ms,
                    held.len() as i64,
                    answer.triples
                ],
                |r| r.get(0),
            )?;
            let Some(q_id) = q_id else { continue };
            for (_, key) in SortedKeys::of(held.iter()).iter() {
                self.exec("INSERT INTO query_entities (q_id, e, data) VALUES (?1, ?2, x'')", params![q_id, key])?;
            }
            self.known.queries += 1;
            self.hold_more(answer.triples);
            kept += 1;
        }
        Ok(kept)
    }

    /// What the answer kept under `hash` held, when it is held by name.
    /// `None` for one that is here whole, and when there is none.
    pub(crate) fn names_held(&self, hash: &str) -> Result<Option<HashSet<Eid>>> {
        let by_name = "SELECT q_id FROM queries WHERE hash = ?1 AND processed_tx_id < 0";
        self.row(by_name, [hash], |r| r.get(0))?.map(|q_id| self.ids_of_result(q_id)).transpose()
    }
}
