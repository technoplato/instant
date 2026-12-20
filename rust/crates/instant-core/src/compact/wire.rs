//! A server result read straight from a frame's text.
//!
//! The server answers a query with a tree of nodes, each holding rows of
//! triples:
//!
//! ```json
//! [{ "data": { "datalog-result": { "join-rows": [[[e, a, v, t], ...], ...] } },
//!    "child-nodes": [ ... ] }]
//! ```
//!
//! [`ResultSeed`] walks that text once and records, for every triple, where
//! its parts are in the text: four offsets and a time, 40 bytes, in one
//! growing table. Nothing else is built. No tree of JSON values, no copy of
//! any string. The store then reads the values where they lie
//! ([`ResultView`] is a [`TripleSource`]) and builds only the ones it does
//! not already hold.
//!
//! Beside its rows the first node's `data` may say where the page starts and
//! ends (`page-info`) and what the query counted (`aggregate`). Those are
//! small, and are read as values ([`ResultTriples::page_info`],
//! [`ResultTriples::aggregate`]): the TypeScript client reads the same two
//! places, `result[0].data['page-info']` and `result[0].data['aggregate']`.
//!
//! The table holds offsets, not borrows, so it can travel with the frame's
//! text (from the socket's task to the task that owns the store) with no
//! lifetime tying the two.

use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::value::Value;

use super::raw::{from_json, RawE, RawT, RawTriple, RawV, TripleSource};

/// A stretch of the frame's text.
#[derive(Clone, Copy, Debug, Default)]
struct Span {
    start: u32,
    len: u32,
}

#[derive(Clone, Copy, Debug)]
struct WireTriple {
    e: Span,
    a: Span,
    v: Span,
    /// The time; or, with `T_ODD`, an index into `odd`.
    t: i64,
    flags: u8,
}

/// The entity is `odd[e.start]`: not a plain string in the text.
const E_ODD: u8 = 1;
/// The attribute id is the string `odd[a.start]`: it had an escape.
const A_ODD: u8 = 2;
/// The triple has no time.
const T_NONE: u8 = 4;
/// The time is `odd[t]`: not an integer.
const T_ODD: u8 = 8;

/// The triples of one result, as places in the text of the frame it came in.
#[derive(Clone, Debug, Default)]
pub struct ResultTriples {
    triples: Vec<WireTriple>,
    /// The few parts that could not be left in the text.
    odd: Vec<Value>,
    /// `result[0].data["page-info"]`, when it is there and not null.
    page_info: Option<Value>,
    /// `result[0].data["aggregate"]`, when it is there and not null.
    aggregate: Option<Value>,
}

impl ResultTriples {
    /// Room for the triples a result of `text_bytes` is likely to hold.
    pub fn with_room_for(text_bytes: usize) -> ResultTriples {
        ResultTriples {
            // A triple with two uuids, a short value and a time is about 100 bytes.
            triples: Vec::with_capacity(text_bytes / 100),
            odd: Vec::new(),
            page_info: None,
            aggregate: None,
        }
    }

    pub fn len(&self) -> usize {
        self.triples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.triples.is_empty()
    }

    /// Where the result's pages start and end, as the server said it:
    /// `{"<etype>": {"start-cursor": .., "end-cursor": .., "has-next-page?":
    /// .., "has-previous-page?": ..}}`. `None` for a result that is not
    /// paged or ordered: the server sends it only for those.
    pub fn page_info(&self) -> Option<&Value> {
        self.page_info.as_ref()
    }

    /// What the query counted, when it asked for an aggregate.
    pub fn aggregate(&self) -> Option<&Value> {
        self.aggregate.as_ref()
    }

    /// The triples, read against the text they were found in. `text` must be
    /// the very text given to [`ResultSeed`]; a part that does not fall
    /// inside it is skipped.
    pub fn view<'a>(&'a self, text: &'a str) -> ResultView<'a> {
        ResultView { text, result: self }
    }
}

/// A result's triples with the text that holds them: a [`TripleSource`].
#[derive(Clone, Copy)]
pub struct ResultView<'a> {
    text: &'a str,
    result: &'a ResultTriples,
}

impl<'a> ResultView<'a> {
    /// [`ResultTriples::page_info`].
    pub fn page_info(&self) -> Option<&'a Value> {
        self.result.page_info.as_ref()
    }

    /// [`ResultTriples::aggregate`].
    pub fn aggregate(&self) -> Option<&'a Value> {
        self.result.aggregate.as_ref()
    }

    #[inline]
    fn slice(&self, span: Span) -> Option<&'a str> {
        let start = span.start as usize;
        self.text.get(start..start + span.len as usize)
    }
}

impl TripleSource for ResultView<'_> {
    fn triples(&self) -> usize {
        self.result.triples.len()
    }

    fn for_each<'s>(&'s self, mut f: impl FnMut(RawTriple<'s>)) {
        let odd = &self.result.odd;
        for triple in &self.result.triples {
            let e = if triple.flags & E_ODD != 0 {
                match odd.get(triple.e.start as usize) {
                    Some(value) => RawE::Value(value),
                    None => continue,
                }
            } else {
                match self.slice(triple.e) {
                    Some(text) => RawE::Str(text),
                    None => continue,
                }
            };
            let a = if triple.flags & A_ODD != 0 {
                odd.get(triple.a.start as usize).and_then(Value::as_str)
            } else {
                self.slice(triple.a)
            };
            let (Some(a), Some(v)) = (a, self.slice(triple.v)) else { continue };
            let t = if triple.flags & T_NONE != 0 {
                RawT::None
            } else if triple.flags & T_ODD != 0 {
                match odd.get(triple.t as usize) {
                    Some(value) => RawT::Value(value),
                    None => RawT::None,
                }
            } else {
                RawT::Int(triple.t)
            };
            f(RawTriple {
                e,
                a,
                v: RawV::Json(v),
                t,
            });
        }
    }
}

/// Read a result that is a whole text by itself (not inside a frame).
/// `None` when the text is not JSON or is not an array.
pub fn read_result(text: &str) -> Option<ResultTriples> {
    let mut triples = ResultTriples::with_room_for(text.len());
    let mut de = serde_json::Deserializer::from_str(text);
    let is_array = ResultSeed::new(text, &mut triples).deserialize(&mut de).ok()?;
    de.end().ok()?;
    is_array.then_some(triples)
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// Where the frame's text lies in memory, to turn a borrowed part of it into
/// an offset. Only addresses are compared; nothing is read through them.
#[derive(Clone, Copy)]
struct Base {
    start: usize,
    len: usize,
}

impl Base {
    fn of(text: &str) -> Base {
        Base {
            start: text.as_ptr() as usize,
            len: text.len(),
        }
    }

    /// The span of `part` within the text, when it lies inside it and the
    /// text is short enough to index with 32 bits.
    fn span(&self, part: &str) -> Option<Span> {
        let at = (part.as_ptr() as usize).checked_sub(self.start)?;
        let end = at.checked_add(part.len())?;
        if end > self.len || self.len > u32::MAX as usize {
            return None;
        }
        Some(Span {
            start: at as u32,
            len: part.len() as u32,
        })
    }
}

/// Reads one `instaql-result` from a deserializer over the frame's text and
/// adds its triples to `into`. Gives `true` when the value was an array (a
/// result), `false` for anything else, which is skipped whole.
pub struct ResultSeed<'r> {
    base: Base,
    into: &'r mut ResultTriples,
}

impl<'r> ResultSeed<'r> {
    /// `text` is the whole text the deserializer reads from.
    pub fn new(text: &str, into: &'r mut ResultTriples) -> ResultSeed<'r> {
        ResultSeed {
            base: Base::of(text),
            into,
        }
    }
}

/// What every reader here answers for a value of a kind it does not read:
/// it is passed over, never an error. A server that adds a field or sends a
/// null where an array was must not cost the client its frame.
macro_rules! pass_over_scalars {
    ($default:expr) => {
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok($default)
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok($default)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok($default)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok($default)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok($default)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok($default)
        }
    };
}

fn pass_over_seq<'de, A: SeqAccess<'de>>(mut seq: A) -> Result<(), A::Error> {
    while seq.next_element::<IgnoredAny>()?.is_some() {}
    Ok(())
}

fn pass_over_map<'de, A: MapAccess<'de>>(mut map: A) -> Result<(), A::Error> {
    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
    Ok(())
}

impl<'de> DeserializeSeed<'de> for ResultSeed<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

/// The array of nodes.
impl<'de> Visitor<'de> for ResultSeed<'_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a query result")
    }

    pass_over_scalars!(false);

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<bool, A::Error> {
        pass_over_map(map)?;
        Ok(false)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
        let mut first = true;
        while seq
            .next_element_seed(TopNode {
                base: self.base,
                into: &mut *self.into,
                first,
            })?
            .is_some()
        {
            first = false;
        }
        Ok(true)
    }
}

/// A node of the result's own list. Its rows are read as any node's are; the
/// first one's `data` is also where the server puts what it says beside the
/// rows.
struct TopNode<'r> {
    base: Base,
    into: &'r mut ResultTriples,
    first: bool,
}

impl<'de> DeserializeSeed<'de> for TopNode<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for TopNode<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a node of a query result")
    }

    pass_over_scalars!(());

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        pass_over_seq(seq)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key_seed(KeyIs(&["data", "child-nodes"]))? {
            match key {
                Some("data") => map.next_value_seed(TopData {
                    base: self.base,
                    into: &mut *self.into,
                    first: self.first,
                })?,
                Some("child-nodes") => map.next_value_seed(ChildNodes {
                    base: self.base,
                    into: &mut *self.into,
                })?,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// The `data` of a node of the result's own list: its rows, and in the first
/// node the page info and the aggregate.
struct TopData<'r> {
    base: Base,
    into: &'r mut ResultTriples,
    first: bool,
}

impl<'de> DeserializeSeed<'de> for TopData<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for TopData<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the data of a query result")
    }

    pass_over_scalars!(());

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        pass_over_seq(seq)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        /// A small value beside the rows, built; `None` for a null.
        fn beside<'de, A: MapAccess<'de>>(map: &mut A) -> Result<Option<Value>, A::Error> {
            let value = map.next_value::<serde_json::Value>()?;
            Ok((!value.is_null()).then(|| from_json(value)))
        }
        while let Some(key) = map.next_key_seed(KeyIs(&["datalog-result", "page-info", "aggregate"]))? {
            match key {
                Some("datalog-result") => map.next_value_seed(Datalog {
                    base: self.base,
                    into: &mut *self.into,
                })?,
                Some("page-info") if self.first => self.into.page_info = beside(&mut map)?,
                Some("aggregate") if self.first => self.into.aggregate = beside(&mut map)?,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// A map read by a few known keys, each key's value by its own reader;
/// every other key is passed over, as is anything that is not a map.
macro_rules! keyed_map {
    ($name:ident, $doc:literal, $( $key:literal => $child:ident ),+ $(,)?) => {
        #[doc = $doc]
        struct $name<'r> {
            base: Base,
            into: &'r mut ResultTriples,
        }

        impl<'de> DeserializeSeed<'de> for $name<'_> {
            type Value = ();

            fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
                deserializer.deserialize_any(self)
            }
        }

        impl<'de> Visitor<'de> for $name<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a part of a query result")
            }

            pass_over_scalars!(());

            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
                pass_over_seq(seq)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(key) = map.next_key_seed(KeyIs(&[$($key),+]))? {
                    match key {
                        $(
                            Some($key) => {
                                map.next_value_seed($child {
                                    base: self.base,
                                    into: &mut *self.into,
                                })?;
                            }
                        )+
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(())
            }
        }
    };
}

keyed_map!(
    Node,
    "A node under another: its own rows under `data`, its children under `child-nodes`.",
    "data" => Data,
    "child-nodes" => ChildNodes,
);

keyed_map!(
    Data,
    "A node's `data`: the rows are under `datalog-result`.",
    "datalog-result" => Datalog,
);

keyed_map!(
    Datalog,
    "A `datalog-result`: the rows are under `join-rows`.",
    "join-rows" => JoinRows,
);

/// Which of the keys a reader knows a map key is, with no copy of the key.
struct KeyIs(&'static [&'static str]);

impl<'de> DeserializeSeed<'de> for KeyIs {
    type Value = Option<&'static str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeyIs {
    type Value = Option<&'static str>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.iter().copied().find(|known| *known == key))
    }
}

/// A list whose every element is read by `$element`; anything that is not a
/// list is passed over.
macro_rules! list_of {
    ($name:ident, $doc:literal, $element:ident) => {
        #[doc = $doc]
        struct $name<'r> {
            base: Base,
            into: &'r mut ResultTriples,
        }

        impl<'de> DeserializeSeed<'de> for $name<'_> {
            type Value = ();

            fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
                deserializer.deserialize_any(self)
            }
        }

        impl<'de> Visitor<'de> for $name<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a list in a query result")
            }

            pass_over_scalars!(());

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
                pass_over_map(map)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq
                    .next_element_seed($element {
                        base: self.base,
                        into: &mut *self.into,
                    })?
                    .is_some()
                {}
                Ok(())
            }
        }
    };
}

list_of!(ChildNodes, "`child-nodes`: the nodes under a node.", Node);
list_of!(JoinRows, "`join-rows`: a list of rows.", JoinRow);
list_of!(JoinRow, "One row: a list of triples.", Triple);

/// One triple: `[entity, attribute, value, created_at]`.
struct Triple<'r> {
    base: Base,
    into: &'r mut ResultTriples,
}

impl<'de> DeserializeSeed<'de> for Triple<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Triple<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a triple")
    }

    pass_over_scalars!(());

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        pass_over_map(map)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let base = self.base;
        let (Some(e), Some(a)) = (seq.next_element_seed(Part(base))?, seq.next_element_seed(Part(base))?) else {
            return pass_over_seq(seq);
        };
        let Some(v) = seq.next_element::<&'de RawValue>()? else {
            return Ok(());
        };
        let t = seq.next_element::<Time>()?;
        pass_over_seq(seq)?;

        let into = self.into;
        let mut flags = 0u8;
        let mut keep = |value: Value| {
            into.odd.push(value);
            (into.odd.len() - 1) as u32
        };
        let e = match e {
            PartIs::InText(span) => span,
            PartIs::Copied(text) => {
                flags |= E_ODD;
                Span { start: keep(Value::String(text)), len: 0 }
            }
            PartIs::Other(value) => {
                flags |= E_ODD;
                Span { start: keep(value), len: 0 }
            }
        };
        let a = match a {
            PartIs::InText(span) => span,
            PartIs::Copied(text) => {
                flags |= A_ODD;
                Span { start: keep(Value::String(text)), len: 0 }
            }
            // An attribute id that is not a string names no attribute.
            PartIs::Other(_) => return Ok(()),
        };
        // The value stays in the text. (A text too long to index is not read
        // this way at all: its callers check before they start.)
        let Some(v) = base.span(v.get()) else { return Ok(()) };
        let t = match t {
            None => {
                flags |= T_NONE;
                0
            }
            Some(Time::Int(t)) => t,
            Some(Time::Other(value)) => {
                flags |= T_ODD;
                keep(value) as i64
            }
        };
        into.triples.push(WireTriple { e, a, v, t, flags });
        Ok(())
    }
}

/// An entity or attribute part of a triple.
enum PartIs {
    /// A string with no escapes: it is read from the text where it lies.
    InText(Span),
    /// A string that had an escape, or lay outside the text.
    Copied(String),
    /// Not a string.
    Other(Value),
}

struct Part(Base);

impl<'de> DeserializeSeed<'de> for Part {
    type Value = PartIs;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<PartIs, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Part {
    type Value = PartIs;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a triple's entity or attribute")
    }

    fn visit_borrowed_str<E: de::Error>(self, text: &'de str) -> Result<PartIs, E> {
        Ok(match self.0.span(text) {
            Some(span) => PartIs::InText(span),
            None => PartIs::Copied(text.to_string()),
        })
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<PartIs, E> {
        Ok(PartIs::Copied(text.to_string()))
    }

    fn visit_unit<E: de::Error>(self) -> Result<PartIs, E> {
        Ok(PartIs::Other(Value::Null))
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<PartIs, E> {
        Ok(PartIs::Other(Value::Bool(v)))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<PartIs, E> {
        Ok(PartIs::Other(from_json(serde_json::Value::from(v))))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<PartIs, E> {
        Ok(PartIs::Other(from_json(serde_json::Value::from(v))))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<PartIs, E> {
        Ok(PartIs::Other(from_json(serde_json::Value::from(v))))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<PartIs, A::Error> {
        let value = serde_json::Value::deserialize(de::value::SeqAccessDeserializer::new(seq))?;
        Ok(PartIs::Other(from_json(value)))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<PartIs, A::Error> {
        let value = serde_json::Value::deserialize(de::value::MapAccessDeserializer::new(map))?;
        Ok(PartIs::Other(from_json(value)))
    }
}

/// A triple's creation time: an integer, or (never from the server) anything else.
enum Time {
    Int(i64),
    Other(Value),
}

impl<'de> Deserialize<'de> for Time {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Time, D::Error> {
        struct TimeVisitor;

        impl<'de> Visitor<'de> for TimeVisitor {
            type Value = Time;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a creation time")
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Time, E> {
                Ok(Time::Int(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Time, E> {
                Ok(match i64::try_from(v) {
                    Ok(v) => Time::Int(v),
                    Err(_) => Time::Other(from_json(serde_json::Value::from(v))),
                })
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Time, E> {
                Ok(Time::Other(from_json(serde_json::Value::from(v))))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Time, E> {
                Ok(Time::Other(Value::Null))
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Time, E> {
                Ok(Time::Other(Value::Bool(v)))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Time, E> {
                Ok(Time::Other(Value::String(v.to_string())))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Time, A::Error> {
                let value = serde_json::Value::deserialize(de::value::SeqAccessDeserializer::new(seq))?;
                Ok(Time::Other(from_json(value)))
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Time, A::Error> {
                let value = serde_json::Value::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(Time::Other(from_json(value)))
            }
        }

        deserializer.deserialize_any(TimeVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compact::raw::strict_eq;

    /// The triples of a result's text as the client's tree walk reads them
    /// (`reactor::extract_triples` then `json_to_core_value`).
    fn by_tree(text: &str) -> Vec<Vec<Value>> {
        fn walk(nodes: &[serde_json::Value], out: &mut Vec<Vec<Value>>) {
            for node in nodes {
                if let Some(rows) = node
                    .get("data")
                    .and_then(|d| d.get("datalog-result"))
                    .and_then(|dr| dr.get("join-rows"))
                    .and_then(|jr| jr.as_array())
                {
                    for row in rows.iter().filter_map(|r| r.as_array()) {
                        for triple in row.iter().filter_map(|t| t.as_array()) {
                            out.push(triple.iter().cloned().map(from_json).collect());
                        }
                    }
                }
                if let Some(children) = node.get("child-nodes").and_then(|c| c.as_array()) {
                    walk(children, out);
                }
            }
        }
        let tree: serde_json::Value = serde_json::from_str(text).unwrap();
        let mut out = Vec::new();
        walk(tree.as_array().unwrap(), &mut out);
        out
    }

    /// The triples of a result's text as this module reads them, built.
    fn by_spans(text: &str) -> Vec<Vec<Value>> {
        let triples = read_result(text).expect("a result");
        let mut out = Vec::new();
        let mut scratch = String::new();
        triples.view(text).for_each(|t| {
            let mut triple = vec![
                match t.e {
                    RawE::Str(s) => Value::String(s.to_string()),
                    RawE::Value(v) => v.clone(),
                },
                Value::String(t.a.to_string()),
                t.v.build(&mut scratch).to_value(),
            ];
            match t.t {
                RawT::None => {}
                RawT::Int(i) => triple.push(Value::Int(i)),
                RawT::Value(v) => triple.push(v.clone()),
            }
            out.push(triple);
        });
        out
    }

    fn assert_same(text: &str) {
        let (tree, spans) = (by_tree(text), by_spans(text));
        // The tree walk keeps a triple of any length and an attribute of any
        // kind (the store then skips them); the span reader skips them itself.
        let kept: Vec<&Vec<Value>> = tree.iter().filter(|t| t.len() >= 3 && t[1].is_string()).collect();
        assert_eq!(kept.len(), spans.len(), "{text}");
        for (a, b) in kept.iter().zip(&spans) {
            let a: Vec<Value> = a.iter().take(4).cloned().collect();
            assert!(
                a.len() == b.len() && a.iter().zip(b).all(|(x, y)| strict_eq(x, y)),
                "{a:?} is not {b:?}"
            );
        }
    }

    #[test]
    fn a_result_reads_the_same_triples_as_the_tree_walk() {
        assert_same(
            r#"[{"data":{"datalog-result":{"join-rows":[
                [["0f8c6f34-3b12-4c12-bd50-b43e13350ffd","a-text","hello",1700000000000],
                 ["0f8c6f34-3b12-4c12-bd50-b43e13350ffd","a-n",3,1700000000001]],
                [["e2","a-text","say \"hi\" \\ there",1700000000002]]
            ]}},"child-nodes":[
                {"data":{"datalog-result":{"join-rows":[[["c1","a-obj",{"k":[1,2.5,null,true]},1700000000003]]]}},"child-nodes":[]}
            ]}]"#,
        );
    }

    #[test]
    fn odd_parts_are_kept_and_broken_shapes_are_passed_over() {
        assert_same(
            r#"[
              {"data":{"datalog-result":{"join-rows":[
                 [["e1","a-1","no time"]],
                 [["e1","a-1","an escaped entity",5]],
                 [["e1","a-1","an escaped attribute",6]],
                 [[7,"a-1","a number for an entity",8]],
                 [["e1",9,"a number for an attribute",10]],
                 [["e1","a-1","a float time",1.5]],
                 [["e1","a-1","a null time",null]],
                 [["e1","a-1","a fifth part",11,"extra"]],
                 [["too","short"]],
                 "not a row",
                 [["e1","a-1",18446744073709551615,18446744073709551615]],
                 ["not a triple", {"nor":"this"}]
              ]}}, "page-info": {"start-cursor": ["e1","a-1","x",1]}},
              {"data": null},
              {"data": {"datalog-result": null}},
              {"data": {"datalog-result": {"join-rows": {"not":"a list"}}}},
              {"child-nodes": "not a list"},
              "not a node",
              {"child-nodes":[{"data":{"datalog-result":{"join-rows":[[["deep","a-1",true,12]]]}}}], "data": {}}
            ]"#,
        );
    }

    #[test]
    fn the_first_nodes_data_says_where_the_page_starts_and_ends() {
        let text = r#"[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","v",1]]]},
            "page-info":{"todos":{"start-cursor":["e1","a-1","e1",1],"end-cursor":["e1","a-1","e1",1],
                                  "has-next-page?":true,"has-previous-page?":false}},
            "aggregate":{"todos":{"count":7}}},
          "child-nodes":[{"data":{"datalog-result":{"join-rows":[[["c1","a-1","w",2]]]},
                                  "page-info":{"nested":"never read"}}}]},
          {"data":{"page-info":{"second":"never read"},"aggregate":{"second":true}}}]"#;
        let triples = read_result(text).expect("a result");
        assert_eq!(triples.len(), 2, "the rows are read as before");
        let page_info = triples.page_info().expect("page info");
        let todos = page_info.get("todos").expect("keyed by the query's name");
        assert_eq!(todos.get("has-next-page?"), Some(&Value::Bool(true)));
        assert_eq!(
            todos.get("end-cursor").and_then(Value::as_array).map(Vec::len),
            Some(4)
        );
        assert!(page_info.get("nested").is_none() && page_info.get("second").is_none());
        assert_eq!(
            triples.aggregate().and_then(|a| a.get("todos")).and_then(|t| t.get("count")),
            Some(&Value::Int(7))
        );
        // The view carries the same two values.
        assert_eq!(triples.view(text).page_info(), triples.page_info());
        assert_eq!(triples.view(text).aggregate(), triples.aggregate());
    }

    #[test]
    fn a_result_that_is_not_paged_has_no_page_info() {
        for text in [
            r#"[{"data":{"datalog-result":{"join-rows":[]}},"child-nodes":[]}]"#,
            r#"[{"data":{"datalog-result":{"join-rows":[]},"page-info":null,"aggregate":null}}]"#,
            // Beside `data`, not inside it: not where the server puts it.
            r#"[{"data":{"datalog-result":{"join-rows":[]}},"page-info":{"todos":{}}}]"#,
            "[]",
        ] {
            let triples = read_result(text).expect("a result");
            assert!(triples.page_info().is_none() && triples.aggregate().is_none(), "{text}");
        }
    }

    #[test]
    fn a_value_that_is_not_a_result_is_not_one() {
        assert!(read_result("{\"instaql-result\": 1}").is_none());
        assert!(read_result("null").is_none());
        assert!(read_result("not json").is_none());
        assert!(read_result("[] trailing").is_none());
        assert_eq!(read_result("[]").map(|r| r.len()), Some(0));
    }

    #[test]
    fn nothing_but_the_table_is_allocated_for_plain_triples() {
        let text = r#"[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","v",1],["e1","a-2",2,2]]]}}}]"#;
        let triples = read_result(text).unwrap();
        assert_eq!(triples.len(), 2);
        assert!(triples.odd.is_empty(), "no part of a plain triple is copied");
    }
}
