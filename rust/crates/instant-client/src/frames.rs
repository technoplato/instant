//! A text frame from the server, read once.
//!
//! Most frames are small and are read as before: into a JSON tree, then into
//! a [`ServerMessage`](crate::protocol::ServerMessage).
//!
//! The two that carry a query's rows (`add-query-ok` and `refresh-ok`) can
//! be megabytes, and a tree of them costs four or five allocations per
//! triple before the store has looked at one. For those the frame is walked
//! once and each result becomes a table of offsets into the frame's own text
//! ([`ResultTriples`]): where each triple's entity, attribute and value lie.
//! The text travels with the table ([`ResultFrame`]), and the store reads
//! the values where they lie, building only the ones it does not hold.
//!
//! The text is not copied to be read. A frame larger than the socket's read
//! buffer is the socket's own bytes ([`Utf8Bytes`]), held by count: megabytes
//! of results are in memory once, from the socket's read to the store's last
//! look at them. A smaller frame is read where it lies in the socket's
//! buffer, and only one that carries results is copied, once, for the
//! reactor to keep. The buffer is then the socket's alone again, to read the
//! next frame into.
//!
//! The walk decides nothing it is not sure of. A frame that is not exactly
//! one of those two shapes is handed to the old reader as it always was:
//! the same message, the same diagnostics.

use std::cell::LazyCell;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::SystemTime;

use instant_core::compact::wire::{ResultSeed, ResultTriples};
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::{Map, Value};
/// A text frame as the socket hands it over: UTF-8, in the block it was read
/// into. A clone is another holder of that block, not a copy of the text.
pub use tungstenite::Utf8Bytes;
use tungstenite::Bytes;

use crate::connection::{parse_frames, parse_value_to_incoming, Incoming};
use crate::traffic::{Traffic, TrafficMeter};

/// A frame of query results, with its rows left in its text.
#[derive(Clone)]
pub struct ResultFrame {
    /// The frame's `client-event-id`: the request this answers, if any.
    pub client_event_id: Option<String>,
    /// The frame's whole text. Every [`ResultTriples`] in `kind` points into
    /// it. For a frame larger than the socket's read buffer it is the bytes
    /// the socket read the frame into. The count is of the text's holders,
    /// who together are one holder of those bytes.
    pub text: Arc<Utf8Bytes>,
    pub kind: ResultKind,
    /// When it was read ([`crate::connection::ServerFrame::came`]).
    pub came: SystemTime,
}

#[derive(Clone)]
pub enum ResultKind {
    /// `add-query-ok`: a query's first answer. Its page info and aggregate
    /// are in `result` ([`ResultTriples::page_info`]).
    AddQueryOk {
        q: Value,
        result: ResultTriples,
        processed_tx_id: Option<i64>,
        version: Option<i64>,
        /// `processed-isn`: how far through the database's commit order the
        /// result reaches.
        processed_isn: Option<String>,
    },
    /// `refresh-ok`: new results for some of the session's queries.
    RefreshOk {
        computations: Vec<Computation>,
        attrs: Option<Value>,
        /// `attrs-hash`: the server's name for that catalog.
        attrs_hash: Option<String>,
        processed_tx_id: Option<i64>,
        processed_isn: Option<String>,
    },
}

/// One query's part of a `refresh-ok`.
#[derive(Clone, Default)]
pub struct Computation {
    /// The key it sat under, when `computations` was an object keyed by hash.
    pub key: Option<String>,
    /// `instaql-query`.
    pub query: Option<Value>,
    /// `instaql-result`, when it was an array, with its page info and
    /// aggregate. `None` for a computation that carries no whole result (a
    /// delta, whose page info is inside the delta, or nothing).
    pub result: Option<ResultTriples>,
    pub version: Option<i64>,
    /// The computation's keys, for a diagnostic; `None` when it was not an
    /// object at all.
    pub keys: Option<Vec<String>>,
    /// Where the first of them lies in the frame's text.
    pub(crate) begins: Option<usize>,
    /// Every part of the computation this reader does not read itself
    /// (`instaql-delta` and whatever a later server adds), as it arrived.
    pub rest: Map<String, Value>,
}

impl fmt::Debug for ResultFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("ResultFrame");
        d.field("client_event_id", &self.client_event_id).field("bytes", &self.text.len());
        match &self.kind {
            ResultKind::AddQueryOk { result, .. } => d.field("op", &"add-query-ok").field("triples", &result.len()),
            ResultKind::RefreshOk { computations, .. } => {
                d.field("op", &"refresh-ok").field("computations", &computations.len())
            }
        };
        d.finish()
    }
}

/// Read one text frame (one JSON object, or an array of them): every message
/// in it and every diagnostic, in order.
///
/// Takes the text over, as a frame of results keeps it. A `String` is taken
/// as it is. A `&str` is copied first, which a test can afford.
pub fn read_text_frame(text: impl Into<Utf8Bytes>) -> Vec<Incoming> {
    read_shared_text_frame(Arc::new(text.into()))
}

/// A text that lies in memory somebody else owns. `owner` says where the
/// bytes are; it is kept for as long as anything reads the text, and
/// dropped when nothing does. `None` when the bytes are not UTF-8, and
/// `owner` is dropped at once.
pub fn text_held_by<T: AsRef<[u8]> + Send + 'static>(owner: T) -> Option<Utf8Bytes> {
    Utf8Bytes::try_from(Bytes::from_owner(owner)).ok()
}

/// [`read_text_frame`], for a text that somebody else holds too: a frame of
/// results holds this very text with them, and nothing is copied.
pub fn read_shared_text_frame(text: Arc<Utf8Bytes>) -> Vec<Incoming> {
    read(&text, None, || text.clone())
}

/// [`read_text_frame`], for a text that is only lent: it is read where it
/// lies, and a frame of results keeps a copy of its own. A text with no
/// such frame is not copied at all.
pub fn read_borrowed_text_frame(text: &str) -> Vec<Incoming> {
    read(text, None, || Arc::new(Utf8Bytes::from(text)))
}

/// [`read_shared_text_frame`], for a text that came over a connection: what
/// it brought is counted.
pub(crate) fn take_shared_text_frame(text: Arc<Utf8Bytes>, meter: &TrafficMeter) -> Vec<Incoming> {
    read(&text, Some(meter), || text.clone())
}

/// [`read_borrowed_text_frame`], for a text that came over a connection:
/// what it brought is counted.
pub(crate) fn take_borrowed_text_frame(text: &str, meter: &TrafficMeter) -> Vec<Incoming> {
    read(text, Some(meter), || Arc::new(Utf8Bytes::from(text)))
}

/// Read `text`, and count what it brings in `meter`. `keep` makes the text
/// that a frame of results holds. It is asked once at the most, and only for
/// a text with such a frame in it.
fn read(text: &str, meter: Option<&TrafficMeter>, keep: impl FnOnce() -> Arc<Utf8Bytes>) -> Vec<Incoming> {
    // An offset into the text is 32 bits. A longer frame is read the old way.
    if text.len() > u32::MAX as usize {
        return parse_frames(text);
    }
    let top = {
        let mut de = serde_json::Deserializer::from_str(text);
        match Top(text).deserialize(&mut de).and_then(|top| de.end().map(|()| top)) {
            Ok(top) => top,
            Err(e) => {
                if let Some(meter) = meter {
                    meter.counts().received(Traffic::UNREAD, text.len());
                }
                return vec![Incoming::UnparsedFrame {
                    error: e.to_string(),
                    op: None,
                    len: text.len(),
                    keys: Vec::new(),
                }];
            }
        }
    };
    let parts = match top {
        TopIs::Batch(items) if items.is_empty() => return vec![Incoming::Alive],
        TopIs::Batch(items) => items,
        TopIs::Frame(parts) => vec![ItemIs::Frame(parts)],
        TopIs::Other(value) => vec![ItemIs::Other(value)],
    };
    if let Some(meter) = meter {
        count(text, &parts, &mut meter.counts());
    }

    // The text the frames of results hold, made for the first of them.
    let kept = LazyCell::new(keep);
    // The old reader's answer for the whole text, made only if a frame turns
    // out to be one this reader is not sure of.
    let mut fallback: Option<Vec<Incoming>> = None;
    let mut out = Vec::with_capacity(parts.len());
    for (index, item) in parts.into_iter().enumerate() {
        let incoming = match item {
            ItemIs::Other(value) => parse_value_to_incoming(value),
            ItemIs::Frame(parts) => match parts.into_incoming(|| Arc::clone(LazyCell::force(&kept))) {
                Some(incoming) => incoming,
                None => fallback
                    .get_or_insert_with(|| parse_frames(text))
                    .get(index)
                    .cloned()
                    .unwrap_or(Incoming::Alive),
            },
        };
        out.push(incoming);
    }
    out
}

/// Count the messages that `text` holds, each with its own bytes. What stands
/// around those of a batch goes with the first, so that together they are the
/// text.
fn count(text: &str, items: &[ItemIs], traffic: &mut Traffic) {
    // From the last to the first: an object ends before the next begins.
    let (mut left, mut next) = (text.len(), text.len());
    for (place, item) in items.iter().enumerate().rev() {
        let parts = match item {
            ItemIs::Frame(parts) => Some(parts),
            ItemIs::Other(_) => None,
        };
        let lies = parts.and_then(|parts| object_at(text, parts.begins?, next));
        let own = lies.as_ref().map_or(0, Range::len);
        let bytes = if place == 0 { left } else { own };
        left = left.saturating_sub(own);
        traffic.received(parts.and_then(FrameParts::op).unwrap_or(Traffic::UNREAD), bytes);
        let (Some(parts), Some(lies)) = (parts, lies) else { continue };
        next = lies.start;
        match parts.op() {
            Some("add-query-ok" | "add-query-exists") => {
                traffic.answered(parts.rest.get("q").unwrap_or(&Value::Null), bytes)
            }
            Some("refresh-ok") => {
                let mut next = parts.after_computations.unwrap_or(lies.end - 1);
                for computation in parts.computations.iter().flatten().rev() {
                    let lies = computation.begins.and_then(|begins| object_at(text, begins, next));
                    let Some(lies) = lies else { continue };
                    traffic.answered(computation.query.as_ref().unwrap_or(&Value::Null), lies.len());
                    next = lies.start;
                }
            }
            _ => {}
        }
    }
}

/// Where an object of `text` lies whose first key lies at `begins`, when what
/// comes after it lies at `next`: no other brace stands between its own and
/// that key, or between its end and what comes after.
fn object_at(text: &str, begins: usize, next: usize) -> Option<Range<usize>> {
    let start = text.get(..begins)?.rfind('{')?;
    let last = text.get(start..next)?.rfind('}')?;
    Some(start..start + last + 1)
}

/// One object of a text frame, as the walk left it.
#[derive(Default)]
struct FrameParts {
    /// Where its first key lies in the text.
    begins: Option<usize>,
    /// Where the key after `computations` does.
    after_computations: Option<usize>,
    /// Every key the walk does not read specially, as a tree.
    rest: Map<String, Value>,
    /// `computations`, when the key was there.
    computations: Option<Vec<Computation>>,
    /// `result`, when it was an array.
    result: Option<ResultTriples>,
    /// A key that is read specially appeared twice: the old reader decides.
    unsure: bool,
}

/// `Ok(None)` for a key that is absent or null, `Err` for one that is there
/// and is not an integer (the old reader refuses such a frame).
fn optional_i64(rest: &Map<String, Value>, key: &str) -> Result<Option<i64>, ()> {
    match rest.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_i64().map(Some).ok_or(()),
    }
}

/// `processed-isn`, when it is text. Anything else is no ISN, as the old
/// reader has it (`protocol::isn_text`).
fn processed_isn(rest: &Map<String, Value>) -> Option<String> {
    optional_text(rest, "processed-isn")
}

fn optional_text(rest: &Map<String, Value>, key: &str) -> Option<String> {
    rest.get(key).and_then(Value::as_str).map(str::to_string)
}

impl FrameParts {
    fn op(&self) -> Option<&str> {
        self.rest.get("op").and_then(Value::as_str)
    }

    /// The frame as the reactor takes it. `None` when this reader is not
    /// sure of the frame and the old reader must read it. `text` is asked
    /// for the frame's text only when the frame holds results.
    fn into_incoming(mut self, text: impl FnOnce() -> Arc<Utf8Bytes>) -> Option<Incoming> {
        if self.unsure {
            return None;
        }
        let client_event_id = match self.rest.get("client-event-id") {
            Some(Value::String(id)) => Some(id.clone()),
            Some(Value::Null) | None => None,
            Some(other) => Some(other.to_string()),
        };
        let op = self.rest.get("op").and_then(Value::as_str);
        let kind = match (op, self.computations.take(), self.result.take()) {
            // No rows read specially: an ordinary frame, read as ever.
            (_, None, None) => return Some(parse_value_to_incoming(Value::Object(self.rest))),
            (Some("refresh-ok"), computations, None) => ResultKind::RefreshOk {
                computations: computations.unwrap_or_default(),
                processed_tx_id: optional_i64(&self.rest, "processed-tx-id").ok()?,
                processed_isn: processed_isn(&self.rest),
                attrs_hash: optional_text(&self.rest, "attrs-hash"),
                attrs: self.rest.remove("attrs").filter(|attrs| !attrs.is_null()),
            },
            (Some("add-query-ok"), None, Some(result)) => ResultKind::AddQueryOk {
                processed_tx_id: optional_i64(&self.rest, "processed-tx-id").ok()?,
                version: optional_i64(&self.rest, "version").ok()?,
                processed_isn: processed_isn(&self.rest),
                q: self.rest.remove("q")?,
                result,
            },
            _ => return None,
        };
        Some(Incoming::Results(Box::new(ResultFrame {
            client_event_id,
            text: text(),
            kind,
            came: SystemTime::now(),
        })))
    }
}

// ---------------------------------------------------------------------------
// The walk
// ---------------------------------------------------------------------------

enum TopIs {
    Frame(FrameParts),
    Batch(Vec<ItemIs>),
    Other(Value),
}

enum ItemIs {
    Frame(FrameParts),
    Other(Value),
}

/// The whole text: one frame, or a batch of them.
struct Top<'t>(&'t str);

impl<'de> DeserializeSeed<'de> for Top<'_> {
    type Value = TopIs;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<TopIs, D::Error> {
        deserializer.deserialize_any(self)
    }
}

/// Reads any value as a tree, for the parts the walk does not read itself.
macro_rules! scalars_as_tree {
    ($wrap:expr) => {
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok($wrap(Value::Null))
        }
        fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
            Ok($wrap(Value::Bool(v)))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok($wrap(Value::from(v)))
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok($wrap(Value::from(v)))
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok($wrap(Value::from(v)))
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok($wrap(Value::String(v.to_string())))
        }
    };
}

fn seq_as_tree<'de, A: SeqAccess<'de>>(seq: A) -> Result<Value, A::Error> {
    Value::deserialize(de::value::SeqAccessDeserializer::new(seq))
}

fn map_as_tree<'de, A: MapAccess<'de>>(map: A) -> Result<Value, A::Error> {
    Value::deserialize(de::value::MapAccessDeserializer::new(map))
}

impl<'de> Visitor<'de> for Top<'_> {
    type Value = TopIs;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a server frame")
    }

    scalars_as_tree!(TopIs::Other);

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<TopIs, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(Item(self.0))? {
            items.push(item);
        }
        Ok(TopIs::Batch(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<TopIs, A::Error> {
        read_frame(self.0, map).map(TopIs::Frame)
    }
}

/// One element of a batch.
struct Item<'t>(&'t str);

impl<'de> DeserializeSeed<'de> for Item<'_> {
    type Value = ItemIs;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<ItemIs, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Item<'_> {
    type Value = ItemIs;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a server frame in a batch")
    }

    scalars_as_tree!(ItemIs::Other);

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<ItemIs, A::Error> {
        seq_as_tree(seq).map(ItemIs::Other)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<ItemIs, A::Error> {
        read_frame(self.0, map).map(ItemIs::Frame)
    }
}

fn read_frame<'de, A: MapAccess<'de>>(text: &str, mut map: A) -> Result<FrameParts, A::Error> {
    let mut parts = FrameParts::default();
    while let Some(Key { is, lies_at }) = map.next_key_seed(KeyOf(&["computations", "result"], text))? {
        parts.begins = parts.begins.or(lies_at);
        if parts.computations.is_some() {
            parts.after_computations = parts.after_computations.or(lies_at);
        }
        match is {
            KeyIs::Known("computations") => {
                parts.unsure |= parts.computations.is_some();
                parts.computations = Some(map.next_value_seed(Computations(text))?);
            }
            KeyIs::Known(_) => {
                parts.unsure |= parts.result.is_some() || parts.rest.contains_key("result");
                match map.next_value_seed(ResultOrTree(text))? {
                    Ok(result) => parts.result = Some(result),
                    Err(tree) => {
                        parts.rest.insert("result".to_string(), tree);
                    }
                }
            }
            KeyIs::Other(key) => {
                let value = map.next_value::<Value>()?;
                parts.rest.insert(key, value);
            }
        }
    }
    Ok(parts)
}

enum KeyIs {
    Known(&'static str),
    Other(String),
}

struct Key {
    is: KeyIs,
    /// Where in the text. A key that is written with an escape is read out of
    /// a buffer, and not where it lies.
    lies_at: Option<usize>,
}

/// A key of an object in this text: one of a few the reader knows (no copy),
/// or any other.
struct KeyOf<'t>(&'static [&'static str], &'t str);

impl<'de> DeserializeSeed<'de> for KeyOf<'_> {
    type Value = Key;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Key, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeyOf<'_> {
    type Value = Key;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Key, E> {
        let KeyOf(known, text) = self;
        let is = match known.iter().copied().find(|known| *known == key) {
            Some(known) => KeyIs::Known(known),
            None => KeyIs::Other(key.to_string()),
        };
        // Only addresses are compared; nothing is read through them.
        let lies_at = (key.as_ptr() as usize).checked_sub(text.as_ptr() as usize);
        Ok(Key { is, lies_at: lies_at.filter(|at| *at < text.len()) })
    }
}

/// A `result`: its triples when it is an array, the tree of it otherwise.
struct ResultOrTree<'t>(&'t str);

impl<'de> DeserializeSeed<'de> for ResultOrTree<'_> {
    type Value = Result<ResultTriples, Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ResultOrTree<'_> {
    type Value = Result<ResultTriples, Value>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a query result")
    }

    scalars_as_tree!(Err);

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        map_as_tree(map).map(Err)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        let mut triples = ResultTriples::default();
        ResultSeed::new(self.0, &mut triples).visit_seq(seq)?;
        Ok(Ok(triples))
    }
}

/// `computations`: a list of them, or an object of them keyed by hash.
/// Anything else is no computations.
struct Computations<'t>(&'t str);

impl<'de> DeserializeSeed<'de> for Computations<'_> {
    type Value = Vec<Computation>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Computations<'_> {
    type Value = Vec<Computation>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a refresh's computations")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut out = Vec::new();
        while let Some(computation) = seq.next_element_seed(OneComputation(self.0))? {
            out.push(computation);
        }
        Ok(out)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut out = Vec::new();
        while let Some(key) = map.next_key::<String>()? {
            let mut computation = map.next_value_seed(OneComputation(self.0))?;
            computation.key = Some(key);
            out.push(computation);
        }
        Ok(out)
    }
}

struct OneComputation<'t>(&'t str);

impl<'de> DeserializeSeed<'de> for OneComputation<'_> {
    type Value = Computation;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Computation, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for OneComputation<'_> {
    type Value = Computation;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("one computation of a refresh")
    }

    // Not an object: a computation with nothing in it, which the reactor
    // counts and reports as it always has.
    fn visit_unit<E: de::Error>(self) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Computation, E> {
        Ok(Computation::default())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Computation, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Computation::default())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Computation, A::Error> {
        let mut computation = Computation {
            keys: Some(Vec::new()),
            ..Computation::default()
        };
        let known = &["instaql-query", "instaql-result", "version"];
        while let Some(Key { is: key, lies_at }) = map.next_key_seed(KeyOf(known, self.0))? {
            computation.begins = computation.begins.or(lies_at);
            let name = match &key {
                KeyIs::Known(known) => (*known).to_string(),
                KeyIs::Other(other) => other.clone(),
            };
            if let Some(keys) = &mut computation.keys {
                keys.push(name);
            }
            match key {
                KeyIs::Known("instaql-query") => computation.query = Some(map.next_value::<Value>()?),
                // Only an array is a result; anything else is none.
                KeyIs::Known("instaql-result") => {
                    computation.result = map.next_value_seed(ResultOrTree(self.0))?.ok();
                }
                KeyIs::Known(_) => computation.version = map.next_value::<Value>()?.as_i64(),
                KeyIs::Other(key) => {
                    let value = map.next_value::<Value>()?;
                    computation.rest.insert(key, value);
                }
            }
        }
        Ok(computation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::ServerFrame;
    use crate::protocol::ServerMessage;
    use instant_core::compact::TripleSource;

    fn one(text: &str) -> Incoming {
        let mut frames = read_text_frame(text.to_string());
        assert_eq!(frames.len(), 1, "{text}");
        frames.remove(0)
    }

    fn results(text: &str) -> ResultFrame {
        as_results(one(text))
    }

    fn as_results(incoming: Incoming) -> ResultFrame {
        match incoming {
            Incoming::Results(frame) => *frame,
            other => panic!("not a frame of results: {other:?}"),
        }
    }

    /// A batch of two `refresh-ok` frames, each with a whole result.
    fn two_refreshes() -> String {
        let refresh = format!(
            r#"{{"op":"refresh-ok","computations":[{{"instaql-query":{{"todos":{{}}}},"instaql-result":{RESULT}}}]}}"#
        );
        format!("[{refresh},{refresh}]")
    }

    fn triple_count(frame: &ResultFrame, triples: &ResultTriples) -> usize {
        let mut n = 0;
        triples.view(&frame.text).for_each(|_| n += 1);
        n
    }

    const RESULT: &str = r#"[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","v",1],["e1","a-2",2,2]]]}},"child-nodes":[]}]"#;

    #[test]
    fn an_add_query_ok_keeps_its_rows_in_its_text() {
        let text = format!(
            r#"{{"client-event-id":"e-7","op":"add-query-ok","q":{{"todos":{{}}}},"result":{RESULT},"processed-tx-id":41,"version":3}}"#
        );
        let frame = results(&text);
        assert_eq!(frame.client_event_id.as_deref(), Some("e-7"));
        let ResultKind::AddQueryOk { q, result, processed_tx_id, version, processed_isn } = &frame.kind else {
            panic!("not add-query-ok");
        };
        assert_eq!(q, &serde_json::json!({"todos": {}}));
        assert_eq!((*processed_tx_id, *version), (Some(41), Some(3)));
        assert_eq!(*processed_isn, None, "this frame carries no ISN");
        assert_eq!(triple_count(&frame, result), 2);
        assert!(result.page_info().is_none(), "nor page info: the query is not paged");
    }

    /// A paged query's first answer: the rows stay in the text, and what the
    /// server says beside them is read out. `page-info` and `aggregate` are
    /// in the first node's `data`; `processed-isn` is on the frame.
    #[test]
    fn an_add_query_ok_keeps_what_the_server_says_beside_the_rows() {
        let text = r#"{"op":"add-query-ok","q":{"todos":{"$":{"first":2}}},"processed-tx-id":41,
            "processed-isn":"0/16/B374D848","version":1,
            "result":[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","e1",1],["e2","a-1","e2",2]]]},
                               "page-info":{"todos":{"start-cursor":["e1","a-1","e1",1],
                                                     "end-cursor":["e2","a-1","e2",2],
                                                     "has-next-page?":true,"has-previous-page?":false}},
                               "aggregate":{"todos":{"count":9}}},
                       "child-nodes":[]}]}"#;
        let frame = results(text);
        let ResultKind::AddQueryOk { result, processed_isn, .. } = &frame.kind else {
            panic!("not add-query-ok");
        };
        assert_eq!(processed_isn.as_deref(), Some("0/16/B374D848"));
        assert_eq!(triple_count(&frame, result), 2);
        let page = instant_core::paging::PageInfo::from_value(
            result.page_info().and_then(|pi| pi.get("todos")).expect("page info of todos"),
        )
        .expect("page info");
        assert!(page.has_next_page && !page.has_previous_page);
        assert_eq!(page.end_cursor.map(|c| c.to_json()), Some(serde_json::json!(["e2", "a-1", "e2", 2])));
        assert!(result.aggregate().is_some());
    }

    /// A refresh: `processed-isn` once for the frame; each whole result's
    /// page info with its rows; a delta's page info inside the delta.
    #[test]
    fn a_refresh_ok_keeps_page_info_for_whole_results_and_for_deltas() {
        let text = r#"{"op":"refresh-ok","processed-tx-id":9,"processed-isn":"0/16/B374D900","computations":[
            {"instaql-query":{"todos":{"$":{"first":1}}},"version":2,
             "instaql-result":[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","e1",1]]]},
                                        "page-info":{"todos":{"end-cursor":["e1","a-1","e1",1],"has-next-page?":true}}}}]},
            {"instaql-query":{"notes":{"$":{"last":1}}},"version":5,
             "instaql-delta":{"base-version":4,"added":[["n2","a-2","n2",2]],"removed-entities":["n1"],
                              "page-info":{"notes":{"end-cursor":["n2","a-2","n2",2],"has-next-page?":false}}}}
        ]}"#;
        let frame = results(text);
        let ResultKind::RefreshOk { computations, processed_isn, .. } = &frame.kind else {
            panic!("not refresh-ok");
        };
        assert_eq!(processed_isn.as_deref(), Some("0/16/B374D900"));
        let whole = computations[0].result.as_ref().expect("a whole result");
        assert!(whole.page_info().and_then(|pi| pi.get("todos")).is_some());
        let delta = instant_core::delta::TriplesDelta::from_json(&computations[1].rest["instaql-delta"])
            .expect("the delta");
        assert!(delta.page_info.as_ref().and_then(|pi| pi.get("notes")).is_some());
    }

    #[test]
    fn a_refresh_ok_keeps_each_computations_rows_in_its_text() {
        let text = format!(
            r#"{{"op":"refresh-ok","processed-tx-id":9,"attrs":null,"computations":[
                {{"instaql-query":{{"todos":{{}}}},"instaql-result":{RESULT},"version":4}},
                {{"instaql-query":{{"notes":{{}}}},"instaql-delta":{{"base-version":1,"added":[]}}}},
                {{"instaql-query":{{"x":{{}}}},"instaql-result":null}},
                7
            ]}}"#
        );
        let frame = results(&text);
        assert_eq!(frame.client_event_id, None);
        let ResultKind::RefreshOk { computations, attrs, processed_tx_id, .. } = &frame.kind else {
            panic!("not refresh-ok");
        };
        assert_eq!(*processed_tx_id, Some(9));
        assert!(attrs.is_none(), "a null catalog is no catalog");
        assert_eq!(computations.len(), 4);
        assert_eq!(computations[0].version, Some(4));
        assert_eq!(triple_count(&frame, computations[0].result.as_ref().unwrap()), 2);
        assert!(computations[1].result.is_none(), "a delta carries no whole result");
        assert!(computations[1].rest.contains_key("instaql-delta"), "and is kept as it arrived");
        assert!(computations[2].result.is_none(), "a result that is not an array is none");
        assert_eq!(computations[2].keys.as_deref(), Some(&["instaql-query".to_string(), "instaql-result".to_string()][..]));
        assert!(computations[3].keys.is_none(), "a computation that is not an object");
    }

    #[test]
    fn a_delta_computation_keeps_its_delta_and_the_version_it_leads_to() {
        let text = r#"{"op":"refresh-ok","processed-tx-id":9,"computations":[
            {"instaql-query":{"todos":{}},"version":5,"instaql-delta":{"base-version":4,
              "added":[["e1","a-1","v",1]],"removed":[["e1","a-2",2,2]],"removed-entities":["e2"]}}
        ]}"#;
        let frame = results(text);
        let ResultKind::RefreshOk { computations, processed_tx_id, .. } = &frame.kind else {
            panic!("not refresh-ok");
        };
        assert_eq!(*processed_tx_id, Some(9));
        assert_eq!(computations[0].version, Some(5), "the version the delta leads to");
        assert!(computations[0].result.is_none());
        let delta = instant_core::delta::TriplesDelta::from_json(&computations[0].rest["instaql-delta"])
            .expect("the delta, as it arrived");
        assert_eq!(delta.base_version, 4);
        assert_eq!((delta.added.len(), delta.removed.len(), delta.removed_entities.len()), (1, 1, 1));
    }

    #[test]
    fn computations_keyed_by_hash_keep_their_keys() {
        let text = format!(r#"{{"op":"refresh-ok","computations":{{"abc":{{"instaql-result":{RESULT}}}}}}}"#);
        let frame = results(&text);
        let ResultKind::RefreshOk { computations, .. } = &frame.kind else { panic!() };
        assert_eq!(computations[0].key.as_deref(), Some("abc"));
        assert!(computations[0].result.is_some());
    }

    #[test]
    fn every_other_frame_reads_as_the_old_reader_reads_it() {
        for text in [
            r#"{"op":"transact-ok","tx-id":3,"client-event-id":"e-3"}"#,
            r#"{"op":"future-op","x":1}"#,
            "{broken",
            r#"{"op":"add-query-ok","q":{"todos":{}}}"#,
            r#"[{"op":"transact-ok","tx-id":1},{"op":"mystery-op"}]"#,
            "[]",
            "7",
            r#"[7,{"op":"transact-ok","tx-id":2}]"#,
            // A result that is not an array, a counter that is not a number,
            // a missing query, a key twice: not this reader's to decide.
            r#"{"op":"add-query-ok","q":{"todos":{}},"result":{"not":"an array"}}"#,
            r#"{"op":"refresh-ok","processed-tx-id":"nine","computations":[]}"#,
            r#"{"op":"add-query-ok","result":[]}"#,
            r#"{"op":"refresh-ok","computations":[],"computations":[]}"#,
            r#"{"op":"transact-ok","result":[],"tx-id":1}"#,
            r#"{"op":"init-ok","session-id":"s","attrs":[]}"#,
            r#"{"op":"refresh-presence","room-id":"r","data":{}}"#,
            // An ISN: text, or not text, which both readers take as none.
            r#"{"op":"transact-ok","tx-id":3,"isn":"0/16/B374D9A0"}"#,
            r#"{"op":"transact-ok","tx-id":3,"isn":7}"#,
        ] {
            let (new, old) = (read_text_frame(text.to_string()), parse_frames(text));
            assert_eq!(new.len(), old.len(), "{text}");
            for (mut a, mut b) in new.into_iter().zip(old) {
                // When it was read is each reading's own.
                for frame in [&mut a, &mut b] {
                    if let Incoming::Message(message) = frame {
                        message.came = SystemTime::UNIX_EPOCH;
                    }
                }
                let same = match (&a, &b) {
                    // A syntax error is worded by whichever reader met it.
                    (Incoming::UnparsedFrame { op: None, keys: ka, .. }, Incoming::UnparsedFrame { op: None, keys: kb, .. }) => ka == kb,
                    _ => format!("{a:?}") == format!("{b:?}"),
                };
                assert!(same, "{text}\n new: {a:?}\n old: {b:?}");
            }
        }
    }

    /// A text that is shared is held, not copied: a batch's frames of results
    /// all hold the very text the reader was given.
    #[test]
    fn a_shared_text_is_held_by_its_frames_of_results_and_not_copied() {
        let given = Arc::new(Utf8Bytes::from(two_refreshes()));
        let frames = read_shared_text_frame(given.clone());
        assert_eq!(frames.len(), 2);
        for frame in frames {
            assert!(Arc::ptr_eq(&as_results(frame).text, &given), "the text was copied");
        }
        assert_eq!(Arc::strong_count(&given), 1, "a frame that is gone still holds the text");
    }

    /// A text that is lent is copied once for the frames of results in it,
    /// however many there are, and not at all when there are none.
    #[test]
    fn a_lent_text_is_copied_once_for_its_results_and_never_for_another_frame() {
        let lent = two_refreshes();
        let mut frames = read_borrowed_text_frame(&lent);
        assert_eq!(frames.len(), 2);
        let (second, first) = (as_results(frames.remove(1)), as_results(frames.remove(0)));
        assert!(Arc::ptr_eq(&first.text, &second.text), "one copy for the batch");
        assert_ne!(first.text.as_str().as_ptr(), lent.as_ptr(), "the lender's bytes are still held");
        assert_eq!(first.text.as_str(), lent);

        let copies = std::cell::Cell::new(0);
        let keep = || {
            copies.set(copies.get() + 1);
            Arc::new(Utf8Bytes::from(""))
        };
        let other = r#"[{"op":"transact-ok","tx-id":1},{"op":"refresh-presence","room-id":"r","data":{}}]"#;
        assert_eq!(read(other, None, keep).len(), 2);
        assert_eq!(copies.get(), 0, "no frame of results, and still a copy");
    }

    #[test]
    fn a_batch_may_hold_results_beside_other_frames() {
        let text = format!(
            r#"[{{"op":"transact-ok","tx-id":1}},{{"op":"refresh-ok","computations":[{{"instaql-query":{{"todos":{{}}}},"instaql-result":{RESULT}}}]}}]"#
        );
        let frames = read_text_frame(text);
        assert_eq!(frames.len(), 2);
        assert!(matches!(
            &frames[0],
            Incoming::Message(ServerFrame { message: ServerMessage::TransactOk { tx_id: Some(1), .. }, .. })
        ));
        assert!(matches!(&frames[1], Incoming::Results(_)));
    }
}
