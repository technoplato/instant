//! What a query's subscribers hold: its rows, shared.
//!
//! [`QueryData`] is one pointer. Every subscriber of a query holds the same
//! one, and its rows point at the triples the client's store holds, so a
//! result of ten thousand rows is handed to a subscriber without a row being
//! copied.
//!
//! Two ways to read it:
//!
//! - [`QueryData::snapshot`]: the rows themselves ([`Snapshot`]). Read a
//!   field, a row or the whole result as JSON, paying for what is read.
//! - [`QueryData::json`]: the whole result as one JSON value,
//!   `{"todos": [{..}, ..]}`, as this client has always given it. Built the
//!   first time it is asked for and then shared by every holder.
//!
//! Beside the rows, what the server said about them ([`ResultInfo`]): where
//! the page starts and ends ([`QueryData::page_info`]), and how far through
//! the server's transactions the result reaches
//! ([`QueryData::processed_tx_id`], [`QueryData::processed_isn`]). The rows
//! and those values are of one server result, so a caller that keeps a page
//! and its cursor keeps a pair that belongs together. And, when the server
//! has failed the query since, why ([`QueryData::failure`]): the rows stand
//! as they last were.

use crate::failing::QueryFailure;
use std::fmt;
use std::sync::{Arc, OnceLock};

use instant_core::compact::Snapshot;
use instant_core::paging::PageInfo;
use serde_json::Value;

/// A query's result. Cheap to clone: every clone is the same shared result.
#[derive(Clone)]
pub struct QueryData(Arc<Inner>);

struct Inner {
    /// The rows, when the client computed the result from its store. `None`
    /// for a result handed over as JSON.
    snapshot: Option<Snapshot>,
    json: OnceLock<Value>,
    info: ResultInfo,
}

/// What the server said about a result, beside its rows.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResultInfo {
    /// The newest transaction the result includes.
    pub processed_tx_id: Option<i64>,
    /// How far through the database's commit order the result reaches:
    /// `"<slot>/<log position>"`. Results are comparable by commit order
    /// through it; a query cannot be ordered or resumed by it.
    pub processed_isn: Option<Arc<str>>,
    /// What the query counted, when it asked for an aggregate.
    pub aggregate: Option<instant_core::value::Value>,
    /// Whether the server sent these rows in this session. `false` for rows
    /// read back from the client's store on disk and shown until the server
    /// answers: they are what the server last said, in an earlier session.
    pub from_server: bool,
    /// No server ever answered this query, in this session or an earlier
    /// one: the rows are this device's unanswered writes over nothing
    /// ([`crate::ClientOptions::local_answers`]). A host that holds the
    /// device's own copy of every entity has more to show than these.
    pub device_only: bool,
    /// Why the server has not answered the query since it gave these rows.
    /// `None` again with its next answer.
    pub failure: Option<Arc<QueryFailure>>,
}

impl QueryData {
    pub fn from_snapshot(snapshot: Snapshot) -> QueryData {
        QueryData::from_snapshot_with(snapshot, ResultInfo::default())
    }

    /// The rows with what the server said about them.
    pub fn from_snapshot_with(snapshot: Snapshot, info: ResultInfo) -> QueryData {
        QueryData(Arc::new(Inner {
            snapshot: Some(snapshot),
            json: OnceLock::new(),
            info,
        }))
    }

    /// No rows, and why the server, which never gave any, gave none.
    pub fn failed(why: Arc<QueryFailure>) -> QueryData {
        QueryData(Arc::new(Inner {
            snapshot: None,
            json: OnceLock::new(),
            info: ResultInfo { failure: Some(why), device_only: true, ..ResultInfo::default() },
        }))
    }

    /// The same rows, with `info` beside them.
    pub(crate) fn with_info(&self, info: ResultInfo) -> QueryData {
        QueryData(Arc::new(Inner {
            snapshot: self.0.snapshot.clone(),
            json: match self.0.snapshot {
                // Built again if anyone asks for it.
                Some(_) => OnceLock::new(),
                None => self.0.json.clone(),
            },
            info,
        }))
    }

    pub fn from_json(json: Value) -> QueryData {
        QueryData(Arc::new(Inner {
            snapshot: None,
            json: OnceLock::from(json),
            info: ResultInfo::default(),
        }))
    }

    /// Where the page of `key`'s rows starts and ends, and whether there are
    /// rows before and after it, as the server said. `key` is a top-level
    /// name of the query (`"todos"`).
    ///
    /// `None` for a query that is neither ordered nor paged (the server sends
    /// page info only for a top-level form with an `order`, a `limit`,
    /// `first`, `last`, `offset` or a cursor), and for a result handed over
    /// as JSON.
    pub fn page_info(&self, key: &str) -> Option<PageInfo> {
        self.0
            .snapshot
            .as_ref()?
            .page_info
            .as_ref()?
            .get(key)
            .and_then(PageInfo::from_value)
    }

    /// Every key's page info as JSON, in the TypeScript client's spelling:
    /// `{"todos": {"startCursor": .., "endCursor": .., "hasNextPage": ..,
    /// "hasPreviousPage": ..}}`.
    pub fn page_info_json(&self) -> Option<Value> {
        let page_info = self.0.snapshot.as_ref()?.page_info.as_ref()?;
        Some(instant_core::compact::val::value_to_json(page_info))
    }

    /// The newest transaction this result includes.
    pub fn processed_tx_id(&self) -> Option<i64> {
        self.0.info.processed_tx_id
    }

    /// How far through the database's commit order this result reaches
    /// ([`ResultInfo::processed_isn`]).
    pub fn processed_isn(&self) -> Option<&str> {
        self.0.info.processed_isn.as_deref()
    }

    /// What the query counted, as JSON, when it asked for an aggregate.
    pub fn aggregate(&self) -> Option<Value> {
        self.0.info.aggregate.as_ref().map(instant_core::compact::val::value_to_json)
    }

    /// Whether the server sent these rows in this session
    /// ([`ResultInfo::from_server`]).
    pub fn from_server(&self) -> bool {
        self.0.info.from_server
    }

    /// Whether no server ever answered the query
    /// ([`ResultInfo::device_only`]).
    pub fn device_only(&self) -> bool {
        self.0.info.device_only
    }

    /// Why the server has not answered the query since it gave these rows
    /// ([`ResultInfo::failure`]).
    pub fn failure(&self) -> Option<&Arc<QueryFailure>> {
        self.0.info.failure.as_ref()
    }

    /// Whether this result went out with what `info` says a subscriber
    /// sees beside the rows: the aggregate, whether the server sent the
    /// rows in this session, and why it has failed the query since. (The
    /// transaction and the ISN a result reaches move with every refresh and
    /// wake nobody; see `PartialEq`.)
    pub(crate) fn shows_info(&self, info: &ResultInfo) -> bool {
        self.0.info.aggregate == info.aggregate
            && self.0.info.from_server == info.from_server
            && self.0.info.device_only == info.device_only
            && self.0.info.failure == info.failure
    }

    /// Whether `other` is this very result: the same shared rows, not rows
    /// that only read the same. Costs one comparison of two pointers, so a
    /// caller that numbers results can tell a new one without reading a row.
    pub fn is_same_result(&self, other: &QueryData) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// The rows, sharing the store's memory. `None` only for a result the
    /// client passed on as it arrived, without a store to compute it from.
    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.0.snapshot.as_ref()
    }

    /// The whole result as JSON, in user-facing shape:
    /// `{"todos": [{..}, ..]}`. Built on first use, then shared.
    pub fn json(&self) -> &Value {
        self.0.json.get_or_init(|| match &self.0.snapshot {
            Some(snapshot) => snapshot.to_json(),
            None => Value::Null,
        })
    }

    /// The whole result as JSON, owned. Built once for this caller when
    /// nobody has asked for the shared one, so a lone subscriber that wants
    /// its own value pays for one, not two.
    pub fn into_json(self) -> Value {
        match Arc::try_unwrap(self.0) {
            Ok(inner) => match (inner.json.into_inner(), inner.snapshot) {
                (Some(json), _) => json,
                (None, Some(snapshot)) => snapshot.to_json(),
                (None, None) => Value::Null,
            },
            Err(shared) => match (shared.json.get(), &shared.snapshot) {
                (Some(json), _) => json.clone(),
                (None, Some(snapshot)) => snapshot.to_json(),
                (None, None) => Value::Null,
            },
        }
    }

    /// How many rows the result holds at its top level, without building it.
    pub fn row_count(&self) -> usize {
        match &self.0.snapshot {
            Some(snapshot) => snapshot.row_count(),
            None => self
                .json()
                .as_object()
                .map(|o| o.values().filter_map(Value::as_array).map(Vec::len).sum())
                .unwrap_or(0),
        }
    }
}

/// Equal when a subscriber would see no difference. Two results computed
/// from the store compare by their rows, and a row that is the same shared
/// triples is equal without being read; otherwise the JSON is compared.
///
/// The page info and the aggregate are part of what a subscriber sees: a
/// page whose cursors moved, or that gained a next page, is a new result.
/// So is the server's first answer over rows read back from disk, and the
/// same rows with a failure beside them, or without it again. The
/// transaction and the ISN the result reaches are not: they move with every
/// refresh of the session, and a result restated without a change wakes
/// nobody.
impl PartialEq for QueryData {
    fn eq(&self, other: &QueryData) -> bool {
        if Arc::ptr_eq(&self.0, &other.0) {
            return true;
        }
        if !self.shows_info(&other.0.info) {
            return false;
        }
        match (&self.0.snapshot, &other.0.snapshot) {
            (Some(a), Some(b)) => a == b && a.page_info == b.page_info,
            _ => self.json() == other.json(),
        }
    }
}

impl PartialEq<Value> for QueryData {
    fn eq(&self, other: &Value) -> bool {
        self.json() == other
    }
}

impl fmt::Debug for QueryData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.json())
    }
}

impl fmt::Display for QueryData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.json())
    }
}

impl From<Value> for QueryData {
    fn from(json: Value) -> QueryData {
        QueryData::from_json(json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_result_handed_over_as_json_reads_back_as_it_was() {
        let data = QueryData::from_json(json!({"todos": [{"id": "a"}, {"id": "b"}]}));
        assert_eq!(data.json(), &json!({"todos": [{"id": "a"}, {"id": "b"}]}));
        assert_eq!(data.row_count(), 2);
        assert!(data.snapshot().is_none());
        assert_eq!(data.clone().into_json(), json!({"todos": [{"id": "a"}, {"id": "b"}]}));
        assert_eq!(data, QueryData::from_json(json!({"todos": [{"id": "a"}, {"id": "b"}]})));
        assert_ne!(data, QueryData::from_json(json!({"todos": []})));
    }
}
