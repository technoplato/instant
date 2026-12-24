//! A result's entities as bytes: what `query_entities` holds.
//!
//! ```text
//!   CompactDiff ── EncodedDiff::of ──▶ (e, data) rows ──▶ SQLite
//!   SQLite ──▶ EntityRows ── load_into ──▶ CompactStore
//! ```
//!
//! One entity is one row: `e` is its id and `data` all its triples. Both are
//! written with one encoding of a value, a tag and then what the tag says:
//!
//! ```text
//!   0x00 null                    0x05 false          0x06 true
//!   0x01 uuid        16 bytes    (an id in canonical lowercase form)
//!   0x02 string      length, then UTF-8
//!   0x03 integer     zigzag varint
//!   0x04 float       8 bytes, the bits as they are
//!   0x07 array       count, then each value
//!   0x08 object      count, then each key (length, UTF-8) and its value
//!
//!   e    := value                           a uuid or a string, in practice
//!   data := 0x01 (the format), count, then per triple:
//!           attribute id (a uuid or a string), value, creation time
//! ```
//!
//! Why bytes and not JSON text: an id is 17 bytes instead of 38, a number is
//! not parsed, a float comes back as the bits it had (`3.0` stays a float,
//! where JSON text read back would make it `3`), and reading builds the
//! store's values directly. No JSON tree is made on the way in or out.
//!
//! An attribute is written by its id, not by the number a store gave it: that
//! number is good in one store in one process. A row can be read by any
//! process that has the catalog.

use instant_core::attrs::AttrsStore;
use instant_core::compact::{AttrSym, CompactDiff, CompactStore, Datom, Eid, SVal, Uuid};
use instant_core::value::{OrderedFloat, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The first byte of every `data`: which layout the rest has.
const FORMAT: u8 = 1;

const NULL: u8 = 0x00;
const UUID: u8 = 0x01;
const STR: u8 = 0x02;
const INT: u8 = 0x03;
const FLOAT: u8 = 0x04;
const FALSE: u8 = 0x05;
const TRUE: u8 = 0x06;
const ARRAY: u8 = 0x07;
const OBJECT: u8 = 0x08;

/// How deep an array or object may nest. A value from the server is never
/// deeper (its JSON reader stops at 128); bytes that say otherwise are not
/// ones this codec wrote.
const MAX_DEPTH: u32 = 160;

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

pub(super) fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

#[inline]
pub(super) fn zigzag(i: i64) -> u64 {
    ((i << 1) ^ (i >> 63)) as u64
}

#[inline]
pub(super) fn unzigzag(n: u64) -> i64 {
    ((n >> 1) as i64) ^ -((n & 1) as i64)
}

fn put_str(out: &mut Vec<u8>, text: &str) {
    out.push(STR);
    put_varint(out, text.len() as u64);
    out.extend_from_slice(text.as_bytes());
}

/// A text that may be an id: 17 bytes when it is one.
fn put_text(out: &mut Vec<u8>, text: &str) {
    match Uuid::parse(text) {
        Some(uuid) => {
            out.push(UUID);
            out.extend_from_slice(&uuid.0);
        }
        None => put_str(out, text),
    }
}

fn put_float(out: &mut Vec<u8>, f: f64) {
    out.push(FLOAT);
    out.extend_from_slice(&f.to_bits().to_le_bytes());
}

fn put_int(out: &mut Vec<u8>, i: i64) {
    out.push(INT);
    put_varint(out, zigzag(i));
}

/// A value inside an array or an object.
fn put_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.push(NULL),
        Value::Bool(b) => out.push(if *b { TRUE } else { FALSE }),
        Value::Int(i) => put_int(out, *i),
        Value::Float(f) => put_float(out, f.0),
        Value::String(s) => put_text(out, s),
        Value::Array(items) => {
            out.push(ARRAY);
            put_varint(out, items.len() as u64);
            for item in items {
                put_value(out, item);
            }
        }
        Value::Object(map) => {
            out.push(OBJECT);
            put_varint(out, map.len() as u64);
            for (key, item) in map {
                put_varint(out, key.len() as u64);
                out.extend_from_slice(key.as_bytes());
                put_value(out, item);
            }
        }
    }
}

/// A triple's value, or its time.
pub(super) fn put_sval(out: &mut Vec<u8>, value: &SVal) {
    match value {
        SVal::Null => out.push(NULL),
        SVal::Bool(b) => out.push(if *b { TRUE } else { FALSE }),
        SVal::Int(i) => put_int(out, *i),
        SVal::Float(f) => put_float(out, f.0),
        SVal::Uuid(uuid) => {
            out.push(UUID);
            out.extend_from_slice(&uuid.0);
        }
        // A text has one form: one that is not `Uuid` is not a uuid.
        SVal::Inline(_) | SVal::Str(_) => {
            value.with_str(|text| put_str(out, text));
        }
        SVal::Json(nested) => put_value(out, nested),
    }
}

/// An entity's id as the bytes of its row's key.
pub fn encode_eid(id: &Eid, out: &mut Vec<u8>) {
    match id {
        Eid::Uuid(uuid) => {
            out.push(UUID);
            out.extend_from_slice(&uuid.0);
        }
        Eid::Other(value) => put_value(out, value),
        Eid::Inline(_) | Eid::Str(_) => {
            id.with_str(|text| put_str(out, text));
        }
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(super) struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Reader<'a> {
        Reader { rest: bytes }
    }

    /// Whether every byte was read.
    pub(super) fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    pub(super) fn byte(&mut self) -> Option<u8> {
        let (first, rest) = self.rest.split_first()?;
        self.rest = rest;
        Some(*first)
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.rest.len() < n {
            return None;
        }
        let (taken, rest) = self.rest.split_at(n);
        self.rest = rest;
        Some(taken)
    }

    pub(super) fn varint(&mut self) -> Option<u64> {
        let mut n: u64 = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            n |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(n);
            }
        }
        None
    }

    /// A length that the bytes left can hold.
    pub(super) fn count(&mut self) -> Option<usize> {
        let n = self.varint()?;
        (n <= self.rest.len() as u64).then_some(n as usize)
    }

    fn text(&mut self) -> Option<&'a str> {
        let len = self.count()?;
        std::str::from_utf8(self.take(len)?).ok()
    }

    fn uuid(&mut self) -> Option<Uuid> {
        Some(Uuid(self.take(16)?.try_into().ok()?))
    }

    fn float(&mut self) -> Option<f64> {
        Some(f64::from_bits(u64::from_le_bytes(self.take(8)?.try_into().ok()?)))
    }
}

/// The value after `tag`, as one that sits inside an array or an object.
fn read_value(tag: u8, r: &mut Reader<'_>, depth: u32) -> Option<Value> {
    Some(match tag {
        NULL => Value::Null,
        FALSE => Value::Bool(false),
        TRUE => Value::Bool(true),
        INT => Value::Int(unzigzag(r.varint()?)),
        FLOAT => Value::Float(OrderedFloat(r.float()?)),
        UUID => Value::String(r.uuid()?.to_string()),
        STR => Value::String(r.text()?.to_string()),
        ARRAY => {
            if depth >= MAX_DEPTH {
                return None;
            }
            // Every value is at least one byte, so `count` bounds the list.
            let n = r.count()?;
            let mut items = Vec::with_capacity(n);
            for _ in 0..n {
                let tag = r.byte()?;
                items.push(read_value(tag, r, depth + 1)?);
            }
            Value::Array(items)
        }
        OBJECT => {
            if depth >= MAX_DEPTH {
                return None;
            }
            let n = r.count()?;
            let mut map = BTreeMap::new();
            for _ in 0..n {
                let key = r.text()?.to_string();
                let tag = r.byte()?;
                map.insert(key, read_value(tag, r, depth + 1)?);
            }
            Value::Object(map)
        }
        _ => return None,
    })
}

/// Pass over a value where [`read_sval`] would read it: nothing is copied.
/// Whether the bytes of a text are one is not looked at.
pub(super) fn skip_sval(r: &mut Reader<'_>) -> Option<()> {
    skip_value(r, 0)
}

fn skip_value(r: &mut Reader<'_>, depth: u32) -> Option<()> {
    let tag = r.byte()?;
    match tag {
        NULL | FALSE | TRUE => {}
        INT => {
            r.varint()?;
        }
        FLOAT => {
            r.take(8)?;
        }
        UUID => {
            r.take(16)?;
        }
        STR => skip_text(r)?,
        ARRAY | OBJECT => {
            if depth >= MAX_DEPTH {
                return None;
            }
            for _ in 0..r.count()? {
                if tag == OBJECT {
                    skip_text(r)?;
                }
                skip_value(r, depth + 1)?;
            }
        }
        _ => return None,
    }
    Some(())
}

fn skip_text(r: &mut Reader<'_>) -> Option<()> {
    let len = r.count()?;
    r.take(len).map(|_| ())
}

/// A triple's value, or its time.
pub(super) fn read_sval(r: &mut Reader<'_>) -> Option<SVal> {
    Some(match r.byte()? {
        NULL => SVal::Null,
        FALSE => SVal::Bool(false),
        TRUE => SVal::Bool(true),
        INT => SVal::Int(unzigzag(r.varint()?)),
        FLOAT => SVal::Float(OrderedFloat(r.float()?)),
        UUID => SVal::Uuid(r.uuid()?),
        STR => SVal::string(r.text()?),
        tag @ (ARRAY | OBJECT) => SVal::Json(Arc::new(read_value(tag, r, 0)?)),
        _ => return None,
    })
}

/// The id a row's key is. `None` for bytes this codec did not write.
pub fn decode_eid(bytes: &[u8]) -> Option<Eid> {
    let mut r = Reader { rest: bytes };
    let id = match r.byte()? {
        UUID => Eid::Uuid(r.uuid()?),
        STR => Eid::of(r.text()?),
        tag => Eid::Other(Arc::new(read_value(tag, &mut r, 0)?)),
    };
    r.rest.is_empty().then_some(id)
}

/// An attribute as a row names it.
pub(super) enum AttrId<'a> {
    Uuid(Uuid),
    Text(&'a str),
}

/// How many triples an entity's row says it holds. None, for bytes this codec
/// did not write.
pub(super) fn triples_in(data: &[u8]) -> u64 {
    let mut r = Reader { rest: data };
    let counted = (r.byte() == Some(FORMAT)).then(|| r.count()).flatten();
    counted.unwrap_or(0) as u64
}

/// Read an entity's triples, handing each to `each`. `None` for bytes this
/// codec did not write; `each` may have been called for the triples before
/// the fault.
pub(super) fn read_datoms<'a>(data: &'a [u8], mut each: impl FnMut(AttrId<'a>, SVal, SVal)) -> Option<()> {
    let mut r = Reader { rest: data };
    if r.byte()? != FORMAT {
        return None;
    }
    let n = r.count()?;
    for _ in 0..n {
        let attr = match r.byte()? {
            UUID => AttrId::Uuid(r.uuid()?),
            STR => AttrId::Text(r.text()?),
            _ => return None,
        };
        let value = read_sval(&mut r)?;
        let time = read_sval(&mut r)?;
        each(attr, value, time);
    }
    r.rest.is_empty().then_some(())
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

/// Entities as they are stored, each an id and its triples as bytes, end to
/// end in one buffer: a result of thousands of entities is two allocations,
/// not thousands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntityRows {
    bytes: Vec<u8>,
    /// Where each row's `e` ends and where its `data` ends.
    ends: Vec<(usize, usize)>,
}

impl EntityRows {
    pub fn new() -> EntityRows {
        EntityRows::default()
    }

    /// Add a row from bytes already encoded.
    pub fn push(&mut self, e: &[u8], data: &[u8]) {
        self.bytes.extend_from_slice(e);
        let e_end = self.bytes.len();
        self.bytes.extend_from_slice(data);
        self.ends.push((e_end, self.bytes.len()));
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Each row as `(e, data)`.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
        let mut start = 0;
        self.ends.iter().map(move |&(e_end, data_end)| {
            let row = (&self.bytes[start..e_end], &self.bytes[e_end..data_end]);
            start = data_end;
            row
        })
    }

    /// Each row's `e`.
    pub fn ids(&self) -> impl Iterator<Item = &[u8]> + '_ {
        self.iter().map(|(e, _)| e)
    }

    /// Put every entity into `store`, which becomes the confirmed base these
    /// rows are a copy of. Values are built straight from the bytes.
    ///
    /// A triple of an attribute `attrs` does not know is left out, as it is
    /// from a server result. A row that is not what the codec writes is left
    /// out whole. [`Loaded::left_out`] counts both, so the caller knows
    /// whether the store now equals the rows.
    pub fn load_into(&self, store: &mut CompactStore, attrs: &AttrsStore) -> Loaded {
        let mut loaded = Loaded::default();
        let mut loader = store.load_entities(attrs);
        loader.reserve(self.len());
        // An attribute named by its 16 bytes is looked up once per load.
        let mut by_uuid: HashMap<[u8; 16], Option<AttrSym>> = HashMap::new();
        for (e, data) in self.iter() {
            let Some(id) = decode_eid(e) else {
                loaded.left_out += 1;
                continue;
            };
            let mut unknown = false;
            let read = read_datoms(data, |attr, value, time| {
                let sym = match attr {
                    AttrId::Uuid(uuid) => *by_uuid
                        .entry(uuid.0)
                        .or_insert_with(|| uuid.with_str(|text| loader.attr(text))),
                    AttrId::Text(text) => loader.attr(text),
                };
                match sym {
                    Some(sym) => loader.triple(sym, value, time),
                    None => unknown = true,
                }
            });
            if read.is_none() {
                loader.discard();
                loaded.left_out += 1;
                continue;
            }
            if unknown {
                loaded.left_out += 1;
            }
            if loader.entity(id) {
                loaded.entities += 1;
            }
        }
        loaded
    }

    /// Every triple of every row as `[entity, attribute, value, time]`, for
    /// a test or a diagnostic that wants to see what is stored. `None` when
    /// a row is not what the codec writes.
    pub fn triples(&self) -> Option<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        for (e, data) in self.iter() {
            let id = decode_eid(e)?.to_value();
            read_datoms(data, |attr, value, time| {
                let attr = match attr {
                    AttrId::Uuid(uuid) => uuid.to_string(),
                    AttrId::Text(text) => text.to_string(),
                };
                out.push(vec![id.clone(), Value::String(attr), value.to_value(), time.to_value()]);
            })?;
        }
        Some(out)
    }
}

/// What [`EntityRows::load_into`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Loaded {
    /// Entities the store took.
    pub entities: usize,
    /// Rows not taken as they are stored: unreadable, or holding a triple of
    /// an attribute the catalog does not know.
    pub left_out: usize,
}

impl Loaded {
    /// Whether the store holds exactly what the rows hold.
    pub fn whole(&self) -> bool {
        self.left_out == 0
    }
}

/// A change of a query's confirmed base as the rows to write: the ids that
/// left, and each entity that is new or changed with all its triples.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EncodedDiff {
    removed: EntityRows,
    upserted: EntityRows,
}

/// How many rows are encoded before the length of the rest is estimated.
const ROWS_SAMPLED: usize = 16;

/// Entity ids as their rows' keys, end to end, and the order those keys sort
/// in: byte by byte, which is the order SQLite keeps `query_entities` and
/// the device's rows in.
pub(super) struct SortedKeys {
    bytes: Vec<u8>,
    /// Where each id's key ends, in the order the ids were given.
    ends: Vec<usize>,
    /// The ids' places, in the order of their keys.
    order: Vec<u32>,
}

impl SortedKeys {
    pub(super) fn of<'a>(ids: impl ExactSizeIterator<Item = &'a Eid>) -> SortedKeys {
        let count = ids.len();
        // A uuid's key is 17 bytes.
        let mut bytes = Vec::with_capacity(count * 17);
        let mut ends = Vec::with_capacity(count);
        for id in ids {
            encode_eid(id, &mut bytes);
            ends.push(bytes.len());
        }
        let mut order: Vec<u32> = (0..count as u32).collect();
        let key = |at: u32| {
            let at = at as usize;
            &bytes[if at == 0 { 0 } else { ends[at - 1] }..ends[at]]
        };
        if count > 1 {
            order.sort_unstable_by(|a, b| key(*a).cmp(key(*b)));
        }
        SortedKeys { bytes, ends, order }
    }

    fn key(&self, at: u32) -> &[u8] {
        let at = at as usize;
        &self.bytes[if at == 0 { 0 } else { self.ends[at - 1] }..self.ends[at]]
    }

    /// Each id's place among those given and its key, in the order of the
    /// keys.
    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, &[u8])> + '_ {
        self.order.iter().map(|at| (*at as usize, self.key(*at)))
    }
}

impl EncodedDiff {
    /// Encode `diff`. An attribute's id is encoded once and copied for each
    /// triple of it.
    ///
    /// The rows come out in the order of their keys. `query_entities` is
    /// keyed by query and entity, and its key's index is kept in that order:
    /// rows written in it are added to the end of the table and to the end
    /// of the index, each page filled and left, written once. They then lie
    /// in the table in the order a query's rows are read back in, one page
    /// after another. Rows in a hash map's order land all over the index,
    /// on pages that have left a small cache and must be read back, changed
    /// and written again.
    ///
    /// Every row's bytes lie end to end in one buffer: a result of ten
    /// thousand entities is a handful of allocations, not twenty thousand.
    pub fn of(diff: &CompactDiff) -> EncodedDiff {
        let mut out = EncodedDiff::default();
        let removed = SortedKeys::of(diff.removed.iter());
        out.removed.ends.reserve(removed.order.len());
        out.removed.bytes.reserve(removed.bytes.len());
        for at in &removed.order {
            out.removed.bytes.extend_from_slice(removed.key(*at));
            let end = out.removed.bytes.len();
            out.removed.ends.push((end, end));
        }

        let keys = SortedKeys::of(diff.upserted.iter().map(|(id, _)| id));
        let triples: usize = diff.upserted.iter().map(|(_, datoms)| datoms.len()).sum();
        out.upserted.ends.reserve(diff.upserted.len());
        // A tag or two and a time: about 30 bytes a triple before its value,
        // which a line of text makes about as long again.
        out.upserted.bytes.reserve(keys.bytes.len() + triples * 64);
        let mut attr_bytes: Vec<u8> = Vec::new();
        let mut attr_at: Vec<Option<(usize, usize)>> = Vec::new();
        for (done, at) in keys.order.iter().enumerate() {
            let (_, datoms) = &diff.upserted[*at as usize];
            let bytes = &mut out.upserted.bytes;
            // Rows of one result are much alike: after a few, how long the
            // rest will be is known, and the buffer is made that long once
            // instead of being doubled, and copied, again and again.
            if done == ROWS_SAMPLED && keys.order.len() > ROWS_SAMPLED * 4 {
                let left = keys.order.len() - done;
                let a_row = bytes.len() / ROWS_SAMPLED + 1;
                bytes.reserve(a_row * left + a_row * left / 8);
            }
            bytes.extend_from_slice(keys.key(*at));
            let e_end = bytes.len();
            bytes.push(FORMAT);
            put_varint(bytes, datoms.len() as u64);
            for datom in datoms.iter() {
                let sym = datom.a as usize;
                if attr_at.len() <= sym {
                    attr_at.resize(sym + 1, None);
                }
                let (from, to) = *attr_at[sym].get_or_insert_with(|| {
                    let from = attr_bytes.len();
                    put_text(&mut attr_bytes, diff.attr_id(datom));
                    (from, attr_bytes.len())
                });
                bytes.extend_from_slice(&attr_bytes[from..to]);
                put_sval(bytes, &datom.v);
                put_time(bytes, diff, datom);
            }
            out.upserted.ends.push((e_end, bytes.len()));
        }
        out
    }

    /// The ids of the entities that left.
    pub fn removed(&self) -> impl Iterator<Item = &[u8]> + '_ {
        self.removed.ids()
    }

    /// Each new or changed entity as `(e, data)`.
    pub fn upserted(&self) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
        self.upserted.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.removed.is_empty() && self.upserted.is_empty()
    }
}

fn put_time(out: &mut Vec<u8>, diff: &CompactDiff, datom: &Datom) {
    match datom.time() {
        Some(t) => put_int(out, t),
        None => put_sval(out, &diff.time_of(datom)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(json: serde_json::Value) -> Value {
        Value::from_json(&json)
    }

    fn round_trip(v: &Value) -> Value {
        let mut bytes = Vec::new();
        put_sval(&mut bytes, &SVal::from_value(v));
        let mut r = Reader { rest: &bytes };
        let back = read_sval(&mut r).expect("reads back");
        assert!(r.rest.is_empty(), "nothing is left over for {v}");
        back.to_value()
    }

    /// Equal with nothing glossed over: `3` is not `3.0`, `0.0` is not `-0.0`.
    fn same(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Int(x), Value::Int(y)) => x == y,
            (Value::Float(x), Value::Float(y)) => x.0.to_bits() == y.0.to_bits(),
            (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q)),
            (Value::Object(x), Value::Object(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|((kp, p), (kq, q))| kp == kq && same(p, q))
            }
            (Value::Int(_) | Value::Float(_), _) | (_, Value::Int(_) | Value::Float(_)) => false,
            _ => a == b,
        }
    }

    #[test]
    fn every_kind_of_value_comes_back_as_it_went() {
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(-1),
            Value::Int(1_797_438_127_044),
            Value::Int(i64::MAX),
            Value::Int(i64::MIN),
            Value::Float(OrderedFloat(3.0)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(0.1 + 0.2)),
            Value::Float(OrderedFloat(f64::INFINITY)),
            Value::String(String::new()),
            Value::String("speaker-1".into()),
            Value::String("a line of text that is well over twenty-two bytes, with é and 😀".into()),
            Value::String("0f8c6f34-3b12-4c12-bd50-b43e13350ffd".into()),
            // Not canonical: kept as the text it is.
            Value::String("0F8C6F34-3B12-4C12-BD50-B43E13350FFD".into()),
            value(serde_json::json!([])),
            value(serde_json::json!({})),
            value(serde_json::json!([{"w": "hello", "s": 0, "e": 120}, {"w": "world", "s": 130, "e": 260}])),
            value(serde_json::json!({"id": "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "deep": [[1, [2, [3, null]]], true]})),
            Value::Array(vec![Value::Int(3), Value::Float(OrderedFloat(3.0)), Value::Float(OrderedFloat(-0.0))]),
        ];
        for v in &values {
            let back = round_trip(v);
            assert!(same(&back, v), "{v} came back as {back}");
        }
        // A float that is not a number has no equal, itself included: by its bits.
        let nan = round_trip(&Value::Float(OrderedFloat(f64::NAN)));
        assert!(matches!(nan, Value::Float(f) if f.0.is_nan()));
    }

    /// Values of every kind, one after the other: each is passed over to
    /// where the next one begins. Bytes that end too soon, or that are no
    /// value, are as little passed over as read.
    #[test]
    fn a_value_passed_over_ends_where_one_that_is_read_does() {
        let values = serde_json::json!([
            null, true, false, 0, -1, 300, 1_797_438_127_044_i64, 0.5, "", "a text", "0f8c6f34-3b12-4c12-bd50-b43e13350ffd",
            [], {}, [1, "two", [null, [3.5]]], {"a": {"b": [true, {"c": "0f8c6f34-3b12-4c12-bd50-b43e13350ffd"}]}, "": "x"},
        ]);
        let mut bytes = Vec::new();
        for v in values.as_array().expect("a list") {
            put_sval(&mut bytes, &SVal::from_value(&value(v.clone())));
        }
        let (mut read, mut passed) = (Reader::new(&bytes), Reader::new(&bytes));
        while !read.is_empty() {
            let from = read.rest;
            let value = read_sval(&mut read).expect("a value");
            skip_sval(&mut passed).expect("a value");
            assert_eq!(passed.rest.len(), read.rest.len(), "{value:?}");
            let its_own = &from[..from.len() - read.rest.len()];
            for short in 0..its_own.len() {
                let cut = &its_own[..short];
                assert!(read_sval(&mut Reader::new(cut)).is_none(), "{cut:?}");
                assert!(skip_sval(&mut Reader::new(cut)).is_none(), "{cut:?}");
            }
        }
        assert!(passed.is_empty());

        let nested = |deep: u32| {
            let mut bytes = [ARRAY, 1].repeat(deep as usize);
            bytes.push(NULL);
            (read_sval(&mut Reader::new(&bytes)).is_some(), skip_sval(&mut Reader::new(&bytes)).is_some())
        };
        assert_eq!(nested(MAX_DEPTH), (true, true));
        assert_eq!(nested(MAX_DEPTH + 1), (false, false));
        assert!(skip_sval(&mut Reader::new(&[0xff])).is_none());
    }

    #[test]
    fn an_id_is_17_bytes_and_a_small_number_two() {
        let mut bytes = Vec::new();
        encode_eid(&Eid::of("0f8c6f34-3b12-4c12-bd50-b43e13350ffd"), &mut bytes);
        assert_eq!(bytes.len(), 17);
        bytes.clear();
        put_sval(&mut bytes, &SVal::Int(42));
        assert_eq!(bytes.len(), 2);
        bytes.clear();
        put_sval(&mut bytes, &SVal::Bool(true));
        assert_eq!(bytes.len(), 1);
    }

    #[test]
    fn every_form_of_id_comes_back_as_the_same_id() {
        let ids = [
            Eid::of("0f8c6f34-3b12-4c12-bd50-b43e13350ffd"),
            Eid::of("t1"),
            Eid::of(""),
            Eid::of("an id of more than twenty-two bytes"),
            Eid::from_value(&Value::Int(7)),
            Eid::from_value(&value(serde_json::json!(["a-handle", "joe"]))),
        ];
        for id in &ids {
            let mut bytes = Vec::new();
            encode_eid(id, &mut bytes);
            assert_eq!(decode_eid(&bytes).as_ref(), Some(id), "{id:?}");
        }
        // Two ids are the same id exactly when their bytes are the same.
        let encoded: Vec<Vec<u8>> = ids
            .iter()
            .map(|id| {
                let mut bytes = Vec::new();
                encode_eid(id, &mut bytes);
                bytes
            })
            .collect();
        for (i, a) in encoded.iter().enumerate() {
            for (j, b) in encoded.iter().enumerate() {
                assert_eq!(a == b, i == j);
            }
        }
    }

    #[test]
    fn bytes_this_codec_did_not_write_are_refused_not_guessed_at() {
        let not_written: [&[u8]; 10] = [
            &[],
            &[0xff],
            &[UUID, 1, 2, 3],
            &[STR, 5, b'a'],
            &[STR, 2, 0xff, 0xfe],
            &[INT],
            &[FLOAT, 0, 0],
            &[ARRAY, 200],
            &[OBJECT, 1, 1, b'k'],
            // One value, then a byte nobody asked for.
            &[NULL, NULL],
        ];
        for bytes in not_written {
            assert_eq!(decode_eid(bytes), None, "{bytes:?}");
        }
        // An array nested deeper than any the server sends.
        let mut deep = vec![ARRAY, 1].repeat(MAX_DEPTH as usize + 2);
        deep.push(NULL);
        assert_eq!(decode_eid(&deep), None);

        assert!(read_datoms(&[], |_, _, _| {}).is_none());
        assert!(read_datoms(&[FORMAT + 1, 0], |_, _, _| {}).is_none(), "another format");
        assert!(read_datoms(&[FORMAT, 1, STR, 1, b'a', NULL], |_, _, _| {}).is_none(), "a triple cut short");
        assert!(read_datoms(&[FORMAT, 0], |_, _, _| {}).is_some());
    }

    /// A diff's rows come out in the order of their keys, whatever order
    /// the store's hash map gave its entities in: the order the table on
    /// disk is kept in.
    #[test]
    fn a_diffs_rows_come_out_in_the_order_of_their_keys() {
        use instant_core::attrs::InstantDBAttr;
        let attr: InstantDBAttr = serde_json::from_value(serde_json::json!({
            "id": "a-note-id", "value-type": "blob", "cardinality": "one",
            "forward-identity": ["f-note-id", "notes", "id"], "unique?": true, "index?": true
        }))
        .expect("an attribute");
        let attrs = AttrsStore::new([(attr.id.clone(), attr)].into_iter().collect(), None);
        // Uuids, short texts and long ones, mixed.
        let ids: Vec<String> = (0..600u32)
            .map(|n| match n % 3 {
                0 => format!("7c1e2f6a-0b3d-4e5f-8a9b-{:012x}", n.wrapping_mul(2_654_435_761)),
                1 => format!("n{}", n.wrapping_mul(40_503) % 997),
                _ => format!("a note id of more than twenty-two bytes, number {}", n.wrapping_mul(7919) % 1000),
            })
            .collect();
        let triples: Vec<Vec<Value>> = ids
            .iter()
            .map(|id| vec![Value::String(id.clone()), Value::String("a-note-id".into()), Value::String(id.clone()), Value::Int(1)])
            .collect();
        let mut store = CompactStore::from_triples(&attrs, &triples, None, None);
        let whole = EncodedDiff::of(&store.whole());
        let keys: Vec<&[u8]> = whole.upserted().map(|(e, _)| e).collect();
        assert_eq!(keys.len(), store.entity_count());
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "every key sorts after the one before it");

        // Every row is still its own entity's: read back, it is the store.
        let mut rows = EntityRows::new();
        for (e, data) in whole.upserted() {
            rows.push(e, data);
        }
        let mut back = CompactStore::new();
        assert!(rows.load_into(&mut back, &attrs).whole());
        let sorted = |mut t: Vec<Vec<Value>>| {
            t.sort();
            t
        };
        assert_eq!(sorted(back.all_triples()), sorted(store.all_triples()));

        // The entities a change removes are named in key order too.
        let (_, gone) = store.apply_result_with_diff(&attrs, &triples[..10]);
        let gone = EncodedDiff::of(&gone);
        let removed: Vec<&[u8]> = gone.removed().collect();
        assert_eq!(removed.len(), store.entity_count().abs_diff(keys.len()));
        assert!(removed.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn rows_are_kept_end_to_end_and_read_back_in_order() {
        let mut rows = EntityRows::new();
        rows.push(b"e1", b"first");
        rows.push(b"", b"");
        rows.push(b"e3", b"third");
        assert_eq!(rows.len(), 3);
        let read: Vec<(&[u8], &[u8])> = rows.iter().collect();
        assert_eq!(read, vec![(&b"e1"[..], &b"first"[..]), (&b""[..], &b""[..]), (&b"e3"[..], &b"third"[..])]);
        assert_eq!(rows.ids().collect::<Vec<_>>(), vec![&b"e1"[..], &b""[..], &b"e3"[..]]);
    }
}
