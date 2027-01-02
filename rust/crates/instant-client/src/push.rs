//! A change told by a silent push note (`instant_delta`).
//!
//! An app that is not running hears nothing over its socket. A server can
//! still wake it for a moment with a silent note of at most 4,096 bytes, and
//! put the change itself in the note:
//!
//! ```text
//!   {"aps": {"content-available": 1},
//!    "instant_delta": {
//!      "v": 1, "deltaId": "d-9", "originDeviceId": "server-a", "seq": 9,
//!      "txId": "5001", "sentAtMs": 1700000000000,
//!      "ops": [{"op": "patch", "entity": "todos", "id": "t1",
//!               "attrs": {"title": "two"}, "unset": ["status"],
//!               "updatedAtMs": 1700000000000}]}}
//! ```
//!
//! This is the note as it is written and read. What it does to what the
//! device holds is in `reactor_push.rs`. The Swift client reads and writes
//! the same bytes.
//!
//! Notes come late, twice, or never, and in any order. So each says who sent
//! it and which of theirs it is (`originDeviceId`, `seq`), what it is called
//! (`deltaId`), and of each row when it was changed (`updatedAtMs`).

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Map, Value};

/// The key the change is under, beside `aps`.
pub const PAYLOAD_KEY: &str = "instant_delta";
/// The version of the format this build reads and writes.
pub const VERSION: i64 = 1;
/// A longer note is not delivered, and is not read here.
pub const HARD_LIMIT_BYTES: usize = 4_096;
/// What a sender keeps to unless it says otherwise.
pub const DEFAULT_MAX_BYTES: usize = 3_800;
/// The fields that stay longest in a note that is too long.
pub const PROTECTED_FIELDS: [&str; 8] =
    ["status", "startedAtMs", "endedAtMs", "updatedAtMs", "createdAtMs", "deviceId", "ownerUserID", "isLive"];
/// How long a text stays in a note that is too long, in characters.
pub const MAX_STRING_LENGTH: usize = 160;

/// Why a note is not read, or cannot be written.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PushError {
    #[error("this build reads version {VERSION} of a push delta, not {0}")]
    UnsupportedVersion(i64),
    #[error("a push delta names the device it comes from: originDeviceId is empty")]
    EmptyOrigin,
    #[error("a push delta's seq is 1 or more, not {0}")]
    InvalidSeq(i64),
    #[error("a push delta holds at least one op")]
    NoOps,
    #[error("op {0} of a push delta names no entity or no id")]
    EmptyEntityOrId(usize),
    #[error("the push payload is {bytes} bytes, more than {max}")]
    TooLarge { bytes: usize, max: usize },
    #[error("the push payload does not read: {0}")]
    Unreadable(String),
}

/// What a note says of one row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", rename_all_fields = "camelCase")]
pub enum PushOp {
    /// The row has these values. A `null` takes the field off it.
    Upsert {
        entity: String,
        id: String,
        #[serde(default, deserialize_with = "or_empty", skip_serializing_if = "Map::is_empty")]
        attrs: Map<String, Value>,
        #[serde(deserialize_with = "whole")]
        updated_at_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tx_id: Option<String>,
    },
    /// The same, and the fields in `unset` are taken off it.
    Patch {
        entity: String,
        id: String,
        #[serde(default, deserialize_with = "or_empty", skip_serializing_if = "Map::is_empty")]
        attrs: Map<String, Value>,
        #[serde(default, deserialize_with = "or_empty", skip_serializing_if = "Vec::is_empty")]
        unset: Vec<String>,
        #[serde(deserialize_with = "whole")]
        updated_at_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tx_id: Option<String>,
    },
    /// The row is gone.
    Delete {
        entity: String,
        id: String,
        #[serde(deserialize_with = "whole")]
        updated_at_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tx_id: Option<String>,
    },
    /// The row changed, and how did not fit. What the device holds of it
    /// stays until the server answers a query with it.
    Invalidate {
        entity: String,
        id: String,
        #[serde(deserialize_with = "whole")]
        updated_at_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tx_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// `null` is as good as nothing.
fn or_empty<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(from: D) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(from)?.unwrap_or_default())
}

/// A whole number, also one written `1.0`.
fn whole<'de, D: Deserializer<'de>>(from: D) -> Result<i64, D::Error> {
    let number = serde_json::Number::deserialize(from)?;
    let of_float = || number.as_f64().filter(|n| n.fract() == 0.0 && n.abs() < 9.0e18).map(|n| n as i64);
    number
        .as_i64()
        .or_else(of_float)
        .ok_or_else(|| serde::de::Error::custom(format!("{number} is not a whole number")))
}

impl PushOp {
    /// The namespace of the row.
    pub fn entity(&self) -> &str {
        match self {
            PushOp::Upsert { entity, .. }
            | PushOp::Patch { entity, .. }
            | PushOp::Delete { entity, .. }
            | PushOp::Invalidate { entity, .. } => entity,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            PushOp::Upsert { id, .. }
            | PushOp::Patch { id, .. }
            | PushOp::Delete { id, .. }
            | PushOp::Invalidate { id, .. } => id,
        }
    }

    /// When the row was changed, in milliseconds since 1970.
    pub fn updated_at_ms(&self) -> i64 {
        match self {
            PushOp::Upsert { updated_at_ms, .. }
            | PushOp::Patch { updated_at_ms, .. }
            | PushOp::Delete { updated_at_ms, .. }
            | PushOp::Invalidate { updated_at_ms, .. } => *updated_at_ms,
        }
    }

    pub fn tx_id(&self) -> Option<&str> {
        match self {
            PushOp::Upsert { tx_id, .. }
            | PushOp::Patch { tx_id, .. }
            | PushOp::Delete { tx_id, .. }
            | PushOp::Invalidate { tx_id, .. } => tx_id.as_deref(),
        }
    }
}

/// A note.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushDelta {
    #[serde(deserialize_with = "whole")]
    pub v: i64,
    /// What it is called: the same note is delivered under the same name.
    #[serde(default)]
    pub delta_id: Option<String>,
    pub origin_device_id: String,
    /// The sender's own count of its notes.
    #[serde(deserialize_with = "whole")]
    pub seq: i64,
    /// The server's transaction that made the change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<String>,
    #[serde(deserialize_with = "whole")]
    pub sent_at_ms: i64,
    pub ops: Vec<PushOp>,
}

/// What was left out of a note to make it short enough.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compaction {
    None,
    /// Long texts were cut, and arrays and objects left out.
    TruncatedStringsAndDroppedBulk,
    /// Only the protected fields are in it.
    KeptProtectedFieldsOnly,
    /// Of some rows, or of all, it says only that they changed.
    CompactedToInvalidates,
    /// Some rows are not in it at all.
    TrimmedOperations,
}

/// A note written out.
#[derive(Clone, Debug, PartialEq)]
pub struct PushPayload {
    pub bytes: Vec<u8>,
    /// The note the bytes hold.
    pub delta: PushDelta,
    pub compaction: Compaction,
}

fn is_blank(text: &str) -> bool {
    text.trim().is_empty()
}

impl PushDelta {
    /// What the note is called: by its sender and number when it has no name
    /// of its own.
    pub fn name(&self) -> String {
        match &self.delta_id {
            Some(name) if !is_blank(name) => name.clone(),
            _ => format!("{}:{}", self.origin_device_id, self.seq),
        }
    }

    /// Read a payload as it was delivered: a JSON object with the change
    /// under [`PAYLOAD_KEY`], as an object or as its JSON text. `None` for a
    /// note that carries no change: another kind of note.
    pub fn from_payload(_payload: &[u8]) -> Result<Option<PushDelta>, PushError> {
        Err(PushError::Unreadable("not yet".to_owned()))
    }

    /// The note as bytes to send, whole, or an error when it is longer than
    /// `max`.
    pub fn to_payload(&self, _max: usize) -> Result<Vec<u8>, PushError> {
        Err(PushError::Unreadable("not yet".to_owned()))
    }

    /// The note as bytes to send, with as much left out as it takes to keep
    /// it to `max`:
    ///
    /// ```text
    ///   as it is ▶ long texts cut, arrays and objects left out
    ///            ▶ only the fields in `protected`
    ///            ▶ of the largest rows, only that they changed
    ///            ▶ only the rows changed last
    /// ```
    pub fn to_compact_payload(&self, _max: usize, _protected: &[&str]) -> Result<PushPayload, PushError> {
        Err(PushError::Unreadable("not yet".to_owned()))
    }
}

fn cut(_value: &mut Value) {}

/// What came of a note.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushOutcome {
    /// It is on disk and shown: it said something new of this many rows.
    NewData { entity_count: usize },
    /// It carries no change: another kind of note.
    NoData,
    /// It was taken in before.
    Duplicate,
    /// The device knows something newer of every row it names.
    StaleWatermark,
    /// It was not taken in, and nothing was changed.
    Failed { reason: String },
}

/// What a system that woke the app for a note is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchResult {
    NewData,
    NoData,
    Failed,
}

impl PushOutcome {
    pub fn fetch_result(&self) -> FetchResult {
        match self {
            PushOutcome::NewData { .. } => FetchResult::NewData,
            PushOutcome::NoData | PushOutcome::Duplicate | PushOutcome::StaleWatermark => FetchResult::NoData,
            PushOutcome::Failed { .. } => FetchResult::Failed,
        }
    }
}

/// What the device keeps of a row that a note named.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushMark {
    pub entity: String,
    pub id: String,
    /// When the row was changed, as the newest note about it says.
    pub updated_at_ms: i64,
    pub tx_id: Option<String>,
    /// The row is as a note said, and no answer has named it since.
    pub is_push_hydrated: bool,
    /// A note said that it changed, not how, and no answer has named it
    /// since.
    pub needs_full_hydration: bool,
    /// A note said that it is gone, and no answer has named it since.
    pub is_deleted: bool,
    /// When this device took the note in.
    pub applied_at_ms: i64,
}

impl PushMark {
    /// Whether an answer of the server has named the row since the note.
    pub fn is_closed(&self) -> bool {
        !self.is_push_hydrated && !self.needs_full_hydration && !self.is_deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(ops: Value) -> Value {
        json!({"v": 1, "originDeviceId": "server-a", "seq": 7, "txId": "5001", "sentAtMs": 1_000, "ops": ops})
    }

    fn read(delta: Value) -> Result<Option<PushDelta>, PushError> {
        PushDelta::from_payload(json!({"aps": {"content-available": 1}, "instant_delta": delta}).to_string().as_bytes())
    }

    fn rows(count: usize, text: &str) -> PushDelta {
        // One by one: together they may be more than a payload holds.
        let of = |n: usize| {
            let op = json!({"op": "upsert", "entity": "todos", "id": format!("t{n}"), "updatedAtMs": 1_000 + n,
                            "attrs": {"status": "open", "title": text, "deviceId": text, "tags": [1, 2]}});
            read(note(json!([op]))).expect("it reads").expect("a delta")
        };
        let ops = (0..count).flat_map(|n| of(n).ops).collect();
        PushDelta { ops, ..of(0) }
    }

    #[test]
    fn a_note_reads_as_it_was_written_and_the_change_may_be_text() {
        let delta = note(json!([
            {"op": "upsert", "entity": "todos", "id": "t1", "attrs": {"title": "a/b", "n": 1, "done": true}, "updatedAtMs": 5},
            {"op": "patch", "entity": "todos", "id": "t1", "attrs": {"n": 2.5}, "unset": ["status"], "updatedAtMs": 6.0},
            {"op": "delete", "entity": "todos", "id": "t2", "updatedAtMs": 7, "txId": "5002"},
            {"op": "invalidate", "entity": "todos", "id": "t3", "updatedAtMs": 8, "reason": "payload_too_large"},
        ]));
        let held = read(delta.clone()).unwrap().unwrap();
        assert_eq!(held.delta_id.as_deref(), Some("server-a:7"), "without a name it goes by sender and number");
        assert_eq!(held.ops[1].updated_at_ms(), 6);
        assert_eq!(held.ops[2].tx_id(), Some("5002"));
        assert_eq!(read(json!(delta.to_string())).unwrap().unwrap(), held);

        let bytes = held.to_payload(DEFAULT_MAX_BYTES).unwrap();
        assert_eq!(PushDelta::from_payload(&bytes).unwrap().unwrap(), held);
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.starts_with(r#"{"aps":{"content-available":1},"instant_delta":{"#), "{text}");
        assert!(text.contains(r#""title":"a/b""#), "{text}");

        // A blank name is none, and `null` says nothing.
        let mut blank = delta;
        blank["deltaId"] = json!("  ");
        blank["ops"] = json!([{"op": "patch", "entity": "todos", "id": "t1", "attrs": null, "unset": null, "updatedAtMs": 5, "txId": null}]);
        assert_eq!(read(blank).unwrap().unwrap().name(), "server-a:7");
    }

    #[test]
    fn a_note_without_a_change_is_another_kind_of_note() {
        for payload in [r#"{"aps":{"alert":"hello"}}"#, r#"{"instant_delta":null}"#, "{}"] {
            assert_eq!(PushDelta::from_payload(payload.as_bytes()), Ok(None), "{payload}");
        }
    }

    #[test]
    fn a_note_that_lacks_something_is_refused_whole() {
        let op = json!({"op": "delete", "entity": "todos", "id": "t1", "updatedAtMs": 5});
        let with = |key: &str, value: Value| {
            let mut delta = note(json!([op]));
            delta[key] = value;
            read(delta)
        };
        assert_eq!(with("v", json!(2)), Err(PushError::UnsupportedVersion(2)));
        assert_eq!(with("originDeviceId", json!(" ")), Err(PushError::EmptyOrigin));
        assert_eq!(with("seq", json!(0)), Err(PushError::InvalidSeq(0)));
        assert_eq!(with("ops", json!([])), Err(PushError::NoOps));
        let nameless = json!([op, {"op": "delete", "entity": "todos", "id": " ", "updatedAtMs": 5}]);
        assert_eq!(with("ops", nameless), Err(PushError::EmptyEntityOrId(1)));
        for (key, value) in [
            ("seq", json!(1.5)),
            ("sentAtMs", Value::Null),
            ("ops", json!([op, {"op": "rename", "entity": "todos", "id": "t1", "updatedAtMs": 5}])),
            ("ops", json!([{"op": "delete", "entity": "todos", "id": "t1"}])),
            ("ops", json!([{"op": "upsert", "entity": "todos", "id": "t1", "updatedAtMs": 5, "attrs": [1]}])),
        ] {
            assert!(matches!(with(key, value.clone()), Err(PushError::Unreadable(_))), "{key}: {value}");
        }
        for payload in ["", "[]", "{", r#"{"instant_delta":7}"#, r#"{"instant_delta":"{"}"#] {
            assert!(matches!(PushDelta::from_payload(payload.as_bytes()), Err(PushError::Unreadable(_))), "{payload}");
        }
    }

    #[test]
    fn a_payload_is_read_up_to_its_hard_limit_and_written_up_to_the_senders() {
        let padded = |bytes: usize| {
            let text = json!({"instant_delta": note(json!([{"op": "delete", "entity": "todos", "id": "t1", "updatedAtMs": 5}]))});
            let mut text = text.to_string();
            text.push_str(&" ".repeat(bytes - text.len()));
            PushDelta::from_payload(text.as_bytes())
        };
        assert!(padded(HARD_LIMIT_BYTES).is_ok());
        assert_eq!(padded(HARD_LIMIT_BYTES + 1), Err(PushError::TooLarge { bytes: 4_097, max: 4_096 }));
        let long = rows(1, &"x".repeat(1_800));
        assert!(matches!(long.to_payload(3_000), Err(PushError::TooLarge { max: 3_000, .. })));
        assert!(long.to_payload(HARD_LIMIT_BYTES).is_ok());
    }

    #[test]
    fn a_note_that_is_too_long_loses_what_matters_least_first() {
        let compact = |delta: &PushDelta, max: usize| {
            let payload = delta.to_compact_payload(max, &PROTECTED_FIELDS).expect("it fits");
            assert!(payload.bytes.len() <= max);
            assert_eq!(PushDelta::from_payload(&payload.bytes).unwrap().unwrap(), payload.delta);
            payload
        };
        let attrs = |payload: &PushPayload, at: usize| match &payload.delta.ops[at] {
            PushOp::Upsert { attrs, .. } => attrs.clone(),
            other => panic!("{other:?}"),
        };
        let invalid = |payload: &PushPayload| {
            payload.delta.ops.iter().filter(|op| matches!(op, PushOp::Invalidate { .. })).count()
        };
        assert_eq!(compact(&rows(1, "short"), 3_800).compaction, Compaction::None);

        let less = compact(&rows(1, &"é".repeat(700)), 2_000);
        assert_eq!(less.compaction, Compaction::TruncatedStringsAndDroppedBulk);
        let title = attrs(&less, 0)["title"].as_str().unwrap().to_owned();
        assert_eq!((title.chars().count(), title.chars().last()), (160, Some('…')));
        assert_eq!(attrs(&less, 0)["deviceId"], "é".repeat(700), "a protected text stays whole");
        assert!(!attrs(&less, 0).contains_key("tags"));

        let least = compact(&rows(1, &"é".repeat(700)), 700);
        assert_eq!(least.compaction, Compaction::KeptProtectedFieldsOnly);
        assert_eq!(attrs(&least, 0).keys().collect::<Vec<_>>(), ["deviceId", "status"]);
        assert_eq!(attrs(&least, 0)["deviceId"].as_str().unwrap().chars().count(), 160);

        let some = compact(&rows(12, &"x".repeat(300)), 1_800);
        assert_eq!(some.compaction, Compaction::CompactedToInvalidates);
        assert!((1..12).contains(&invalid(&some)), "{} of 12", invalid(&some));

        let few = compact(&rows(12, &"x".repeat(300)), 500);
        assert_eq!(few.compaction, Compaction::TrimmedOperations);
        let last = few.delta.ops.last().expect("an op");
        assert_eq!(last.id(), "t11", "the row changed last stays");
        assert!(matches!(last, PushOp::Invalidate { reason: None, .. }));
        assert!(matches!(
            rows(2, "x").to_compact_payload(60, &PROTECTED_FIELDS),
            Err(PushError::TooLarge { max: 60, .. })
        ));
    }

    #[test]
    fn a_text_of_just_the_length_is_not_cut() {
        for (length, cut_to) in [(159, 159), (160, 160), (161, 160)] {
            let mut text = json!("x".repeat(length));
            cut(&mut text);
            assert_eq!(text.as_str().unwrap().chars().count(), cut_to);
            assert_eq!(text.as_str().unwrap().ends_with('…'), length > 160);
        }
    }
}
