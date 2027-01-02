//! The data plane's bytes: three flat layouts, little-endian, no JSON.
//!
//! A host reads and writes these in buffers it owns. Nothing here is a
//! schema language: each layout is a few fixed fields and tagged values,
//! and this file is its whole definition.
//!
//! ```text
//!   value := tag u8, then
//!     0 null   1 false   2 true
//!     3 integer   i64
//!     4 float     f64 (its bits)
//!     5 string    u32 length, UTF-8
//!     6 array     u32 count, values
//!     7 object    u32 count, then each key (u16 length, UTF-8) and value
//!
//!   text16 := u16 length, UTF-8
//! ```
//!
//! **A patch** (`IQP4`): how a query's rows changed since a version.
//!
//! ```text
//!   u32 "IQP4"
//!   u8  kind         1 every row, 2 a delta
//!   u8  flags        bit 0: the server sent these rows in this session
//!                    bit 1: no server ever answered the query: the rows are
//!                           this device's unanswered writes over nothing
//!                    bit 2: the server failed the query and has not answered
//!                           it since: the rows are the ones from before, if
//!                           there are any
//!   u16 collections  how many top-level keys follow
//!   u64 epoch
//!   u64 base version (0 for every row)
//!   u64 version
//!   u32 names offset from the start of the buffer
//!   with bit 2: u8 what the failure means (1 a permission rule refused the
//!               query, 2 the query is not valid, 3 refused for another
//!               reason, 4 it passes and the query is asked again), then
//!               text16 the server's words, then four values, each null where
//!               it said none: its status, its type, its hint as JSON text, and
//!               what its own records name the answer by
//!   then each collection:
//!     text16 key
//!     u8  change     0 unchanged, 1 every row, 2 a delta
//!     u32 rows       how many rows the key holds at `version`
//!     u8  page       where the server says these rows start and end
//!                    bit 0: elsewhere than at the base version, or every row
//!                           is restated; without it no other bit is set
//!                    bit 1: it does say so: the query is ordered or paged
//!                    bit 2: there are rows after them
//!                    bit 3: there are rows before them
//!                    bit 4: the first row's cursor follows, as u32 length,
//!                           UTF-8: the server's own, as JSON
//!                    bit 5: the last row's follows, after it
//!     change 1: each row, in order
//!     change 2: u32 removed, u32 inserted, u32 updated;
//!               the removed positions (u32 each, in the base's rows),
//!               each inserted row as u32 position, row
//!               each updated row as u32 position, row
//!   at the names offset: u16 count, then each name as text16
//!
//!   row := text16 id
//!          u16 fields, each: u16 name index, value
//!          u16 children, each: u16 name index,
//!                              u8 1 when the link holds one at the most,
//!                              u32 rows, rows
//! ```
//!
//! Positions of inserted and updated rows are in the rows at `version`;
//! each list rises. A field's name is written once a patch, in the names
//! table, and a row names it by its index there.
//!
//! **A row** (`IRW1`): one row by itself, as a watch of rows hands it over
//! ([`crate::FfiRowChange`]).
//!
//! ```text
//!   u32 "IRW1"
//!   u32 names offset from the start of the buffer
//!   row, as in a patch
//!   at the names offset: u16 count, then each name as text16
//! ```
//!
//! **A write** (`ITX1`): what `transact` takes.
//!
//! ```text
//!   u32 "ITX1"
//!   u32 chunks, each:
//!     u8 kind        1 set these fields of the entity, 2 delete the entity
//!     text16 namespace
//!     text16 entity id
//!     u16 fields, each: text16 name, value      (none for a delete)
//! ```
//!
//! **Device rows** (`IDR1`): entities of the device's own copy, each with
//! what its host asked for of it ([`FfiStore::device_read`]).
//!
//! ```text
//!   u32 "IDR1"
//!   u32 names, each text16          an attribute as `namespace/label`
//!   u32 entities, each:
//!     text16 id
//!     u32 facts, each: u32 name index, value, i64 time (ms since 1970)
//!   u32 gone, each text16           ids asked for that the device has not
//!   u32 questions, each:            those a read by ids was for, in order
//!     u32 entities it leaves out, each u32 place among the entities, or
//!     0xFFFF_FFFF                   its scopes are to be read again
//! ```
//!
//! **Host commands** (`host_drain`): what a host that owns the socket is to
//! do, one after another until the buffer ends.
//!
//! ```text
//!   u8 kind          1 send this text frame, 2 send a ping, 3 close
//!   u64 connection
//!   u32 length, then the frame's UTF-8 (0 for a ping or a close)
//! ```

use std::collections::BTreeMap;

use instant_client::{
    CollectionChange, Failure, HostCommand, QueryData, QueryFailure, QueryPatch, RowsChange,
};
use instant_core::compact::{Rows, SVal};
use instant_core::instatx::{tx, TransactionChunk};
use instant_core::value::{OrderedFloat, Value};

use crate::FfiPageInfo;

pub const PATCH_MAGIC: [u8; 4] = *b"IQP4";
pub const ROW_MAGIC: [u8; 4] = *b"IRW1";
pub const WRITE_MAGIC: [u8; 4] = *b"ITX1";
pub const DEVICE_MAGIC: [u8; 4] = *b"IDR1";

pub const PATCH_WHOLE: u8 = 1;
pub const PATCH_DELTA: u8 = 2;

const FROM_SERVER: u8 = 1;
const DEVICE_ONLY: u8 = 1 << 1;
const FAILED: u8 = 1 << 2;

const PAGE_ELSEWHERE: u8 = 1;
const PAGE_SAID: u8 = 1 << 1;
const PAGE_HAS_NEXT: u8 = 1 << 2;
const PAGE_HAS_PREVIOUS: u8 = 1 << 3;
const PAGE_START: u8 = 1 << 4;
const PAGE_END: u8 = 1 << 5;

/// What a failure means, each at the place that is its byte less one.
const FAILURES: [Failure; 4] = [
    Failure::PermissionDenied,
    Failure::Invalid,
    Failure::Refused,
    Failure::Transient,
];

/// In place of how many entities a question leaves out.
const READ_AGAIN: u32 = u32::MAX;

const TAG_NULL: u8 = 0;
const TAG_FALSE: u8 = 1;
const TAG_TRUE: u8 = 2;
const TAG_INT: u8 = 3;
const TAG_FLOAT: u8 = 4;
const TAG_STRING: u8 = 5;
const TAG_ARRAY: u8 = 6;
const TAG_OBJECT: u8 = 7;

const CHUNK_UPDATE: u8 = 1;
const CHUNK_DELETE: u8 = 2;

pub const HOST_TEXT: u8 = 1;
pub const HOST_PING: u8 = 2;
pub const HOST_CLOSE: u8 = 3;

/// Bytes of a host command before its text: kind, connection, length.
pub const HOST_HEADER: usize = 1 + 8 + 4;

/// Where the names offset is written in a patch's header.
const NAMES_OFFSET_AT: usize = 4 + 1 + 1 + 2 + 8 + 8 + 8;

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

fn put_u16(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&(n.min(u16::MAX as usize) as u16).to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&(n.min(u32::MAX as usize) as u32).to_le_bytes());
}

/// A text of at most 65,535 bytes; a longer one is cut at a character.
fn put_text16(out: &mut Vec<u8>, text: &str) {
    let mut end = text.len().min(u16::MAX as usize);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    put_u16(out, end);
    out.extend_from_slice(&text.as_bytes()[..end]);
}

fn put_string(out: &mut Vec<u8>, text: &str) {
    out.push(TAG_STRING);
    put_u32(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

/// A value inside an array or an object.
pub fn put_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.push(TAG_NULL),
        Value::Bool(false) => out.push(TAG_FALSE),
        Value::Bool(true) => out.push(TAG_TRUE),
        Value::Int(i) => {
            out.push(TAG_INT);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Value::Float(f) => {
            out.push(TAG_FLOAT);
            out.extend_from_slice(&f.0.to_bits().to_le_bytes());
        }
        Value::String(text) => put_string(out, text),
        Value::Array(items) => {
            out.push(TAG_ARRAY);
            put_u32(out, items.len());
            for item in items {
                put_value(out, item);
            }
        }
        Value::Object(map) => {
            out.push(TAG_OBJECT);
            put_u32(out, map.len());
            for (key, item) in map {
                put_text16(out, key);
                put_value(out, item);
            }
        }
    }
}

/// A field's value as the store holds it.
fn put_sval(out: &mut Vec<u8>, value: &SVal) {
    match value {
        SVal::Null => out.push(TAG_NULL),
        SVal::Bool(false) => out.push(TAG_FALSE),
        SVal::Bool(true) => out.push(TAG_TRUE),
        SVal::Int(i) => {
            out.push(TAG_INT);
            out.extend_from_slice(&i.to_le_bytes());
        }
        SVal::Float(f) => {
            out.push(TAG_FLOAT);
            out.extend_from_slice(&f.0.to_bits().to_le_bytes());
        }
        SVal::Json(value) => put_value(out, value),
        // An id, a short text held inline, or a text: all strings to a host.
        text => {
            if text.with_str(|text| put_string(out, text)).is_none() {
                out.push(TAG_NULL);
            }
        }
    }
}

/// Entities of the device's own copy, as `IDR1`.
pub fn encode_device_rows(rows: &instant_client::persist::device::Rows, out: &mut Vec<u8>) {
    let mut names: Vec<&str> = Vec::new();
    let mut index: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
    // About what they take: an id's text, and a value of a few letters.
    let facts: usize = rows.entities.iter().map(|(_, facts)| facts.len()).sum();
    let mut body: Vec<u8> = Vec::with_capacity(16 + rows.entities.len() * 44 + facts * 24);
    put_u32(&mut body, rows.entities.len());
    for (id, facts) in &rows.entities {
        if id.with_str(|text| put_text16(&mut body, text)).is_none() {
            put_text16(&mut body, "");
        }
        put_u32(&mut body, facts.len());
        for fact in facts.iter() {
            let at = *index.entry(&fact.attr).or_insert_with(|| {
                names.push(&fact.attr);
                names.len() - 1
            });
            put_u32(&mut body, at);
            put_sval(&mut body, &fact.value);
            body.extend_from_slice(&fact.time.to_le_bytes());
        }
    }
    put_u32(&mut body, rows.gone.len());
    for id in &rows.gone {
        if id.with_str(|text| put_text16(&mut body, text)).is_none() {
            put_text16(&mut body, "");
        }
    }
    put_u32(&mut body, rows.left_out.len());
    for left_out in &rows.left_out {
        match left_out {
            Some(places) => {
                put_u32(&mut body, places.len());
                for place in places {
                    put_u32(&mut body, *place);
                }
            }
            None => body.extend_from_slice(&READ_AGAIN.to_le_bytes()),
        }
    }
    out.reserve(8 + names.iter().map(|name| 2 + name.len()).sum::<usize>() + body.len());
    out.extend_from_slice(&DEVICE_MAGIC);
    put_u32(out, names.len());
    for name in names {
        put_text16(out, name);
    }
    out.extend_from_slice(&body);
}

/// The names a patch's rows use, each written once.
#[derive(Default)]
struct Names<'a> {
    list: Vec<&'a str>,
}

impl<'a> Names<'a> {
    /// The index of `name`, adding it when it is new. A query shows a
    /// handful of fields and every row names them by the same text in the
    /// same memory, so the list is short and most finds compare a pointer.
    fn index(&mut self, name: &'a str) -> u16 {
        for (at, held) in self.list.iter().enumerate() {
            if std::ptr::eq(held.as_ptr(), name.as_ptr()) && held.len() == name.len() {
                return at as u16;
            }
        }
        for (at, held) in self.list.iter().enumerate() {
            if *held == name {
                return at as u16;
            }
        }
        self.list.push(name);
        (self.list.len() - 1).min(u16::MAX as usize) as u16
    }
}

impl Names<'_> {
    /// The table, behind all that is written, and where it is, at `offset_at`.
    fn put_at_the_end(&self, out: &mut Vec<u8>, offset_at: usize) {
        let names_at = out.len().min(u32::MAX as usize) as u32;
        out[offset_at..offset_at + 4].copy_from_slice(&names_at.to_le_bytes());
        put_u16(out, self.list.len());
        for name in &self.list {
            put_text16(out, name);
        }
    }
}

/// What encoding one patch took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Encoded {
    /// Rows written, nested rows included.
    pub rows: u64,
    /// The patch restates every row.
    pub whole: bool,
}

#[derive(Default)]
struct RowWriter<'a> {
    names: Names<'a>,
    /// A row's fields while they are gathered: an attribute with several
    /// values names its field once a value, and the last one is shown.
    fields: Vec<(u16, &'a SVal)>,
    rows: u64,
}

impl<'a> RowWriter<'a> {
    fn put_row(&mut self, out: &mut Vec<u8>, rows: &'a Rows, row: &'a instant_core::compact::query::Row) {
        self.rows += 1;
        if row.id.with_str(|id| put_text16(out, id)).is_none() {
            // An id that is not a string: its JSON text names it.
            let id = instant_core::compact::val::value_to_json(&row.id.to_value());
            put_text16(out, &id.to_string());
        }
        self.fields.clear();
        let (names, fields) = (&mut self.names, &mut self.fields);
        rows.for_each_field_of(row, |name, value| {
            let index = names.index(name);
            match fields.iter_mut().find(|(held, _)| *held == index) {
                Some(held) => held.1 = value,
                None => fields.push((index, value)),
            }
        });
        put_u16(out, self.fields.len());
        for (index, value) in &self.fields {
            out.extend_from_slice(&index.to_le_bytes());
            put_sval(out, value);
        }
        put_u16(out, row.children.len());
        for child in &row.children {
            let index = self.names.index(&child.label);
            out.extend_from_slice(&index.to_le_bytes());
            out.push(u8::from(child.holds_one));
            put_u32(out, child.rows.rows.len());
            for nested in &child.rows.rows {
                self.put_row(out, &child.rows, nested);
            }
        }
    }
}

/// One row by itself, as `IRW1`. `rows` names its fields.
pub fn encode_row(rows: &Rows, row: &instant_core::compact::query::Row) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(&ROW_MAGIC);
    out.extend_from_slice(&0u32.to_le_bytes());
    let mut writer = RowWriter::default();
    writer.put_row(&mut out, rows, row);
    writer.names.put_at_the_end(&mut out, ROW_MAGIC.len());
    out
}

/// Where a key's rows start and end, when that is to be said.
fn put_page(out: &mut Vec<u8>, result: &QueryData, collection: &CollectionChange) {
    if !collection.page_moved {
        return out.push(0);
    }
    let Some(info) = result.page_info(&collection.key).map(FfiPageInfo::from) else {
        return out.push(PAGE_ELSEWHERE);
    };
    let cursors = [&info.start_cursor, &info.end_cursor];
    let mut bits = PAGE_ELSEWHERE | PAGE_SAID;
    for (bit, set) in [
        (PAGE_HAS_NEXT, info.has_next_page),
        (PAGE_HAS_PREVIOUS, info.has_previous_page),
        (PAGE_START, cursors[0].is_some()),
        (PAGE_END, cursors[1].is_some()),
    ] {
        bits |= if set { bit } else { 0 };
    }
    out.push(bits);
    for cursor in cursors.into_iter().flatten() {
        put_u32(out, cursor.len());
        out.extend_from_slice(cursor.as_bytes());
    }
}

/// Write `patch` into `out` (cleared first). Only the rows the patch names
/// are read from its result.
pub fn encode_patch(patch: &QueryPatch, out: &mut Vec<u8>) -> Encoded {
    out.clear();
    let whole = patch.is_whole();
    out.extend_from_slice(&PATCH_MAGIC);
    out.push(if whole { PATCH_WHOLE } else { PATCH_DELTA });
    let result = &patch.result;
    let mut flags = 0;
    for (flag, set) in [
        (FROM_SERVER, result.from_server()),
        (DEVICE_ONLY, result.device_only()),
        (FAILED, result.failure().is_some()),
    ] {
        flags |= if set { flag } else { 0 };
    }
    out.push(flags);
    put_u16(out, patch.collections.len());
    out.extend_from_slice(&patch.epoch.to_le_bytes());
    out.extend_from_slice(&patch.base_version.to_le_bytes());
    out.extend_from_slice(&patch.version.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    if let Some(why) = result.failure() {
        let means = FAILURES.iter().position(|failure| *failure == why.means);
        out.push(means.expect("every failure is listed") as u8 + 1);
        put_text16(out, &why.message);
        put_value(out, &why.status.map_or(Value::Null, Value::Int));
        let hint = why.hint.as_ref().map(|hint| hint.to_string());
        for said in [&why.server_type, &hint, &why.trace_id] {
            match said {
                Some(said) => put_string(out, said),
                None => out.push(TAG_NULL),
            }
        }
    }

    let mut writer = RowWriter::default();
    for (index, collection) in patch.collections.iter().enumerate() {
        put_text16(out, &collection.key);
        let Some(rows) = patch.rows(index) else {
            out.push(0);
            put_u32(out, 0);
            put_page(out, result, collection);
            continue;
        };
        match &collection.change {
            RowsChange::Unchanged => {
                out.push(0);
                put_u32(out, rows.rows.len());
                put_page(out, result, collection);
            }
            RowsChange::Whole => {
                out.push(1);
                put_u32(out, rows.rows.len());
                put_page(out, result, collection);
                for row in &rows.rows {
                    writer.put_row(out, rows, row);
                }
            }
            RowsChange::Delta {
                removed,
                inserted,
                updated,
            } => {
                out.push(2);
                put_u32(out, rows.rows.len());
                put_page(out, result, collection);
                put_u32(out, removed.len());
                put_u32(out, inserted.len());
                put_u32(out, updated.len());
                for position in removed {
                    out.extend_from_slice(&position.to_le_bytes());
                }
                for position in inserted.iter().chain(updated) {
                    out.extend_from_slice(&position.to_le_bytes());
                    writer.put_row(out, rows, &rows.rows[*position as usize]);
                }
            }
        }
    }
    writer.names.put_at_the_end(out, NAMES_OFFSET_AT);
    Encoded {
        rows: writer.rows,
        whole,
    }
}

/// One host command as bytes, appended to `out`.
pub fn put_host_command(out: &mut Vec<u8>, command: &HostCommand) {
    let (kind, text) = match command {
        HostCommand::Text { text, .. } => (HOST_TEXT, text.as_str()),
        HostCommand::Ping { .. } => (HOST_PING, ""),
        HostCommand::Close { .. } => (HOST_CLOSE, ""),
    };
    out.push(kind);
    out.extend_from_slice(&command.connection().to_le_bytes());
    put_u32(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

/// How many bytes [`put_host_command`] writes for `command`.
pub fn host_command_len(command: &HostCommand) -> usize {
    HOST_HEADER
        + match command {
            HostCommand::Text { text, .. } => text.len(),
            _ => 0,
        }
}

/// Builds the bytes `transact` takes. A host in another language writes
/// the same layout itself; this is for Rust hosts and this crate's tests.
#[derive(Debug, Default, Clone)]
pub struct WriteBuffer {
    bytes: Vec<u8>,
    chunks: u32,
}

impl WriteBuffer {
    pub fn new() -> WriteBuffer {
        let mut bytes = Vec::with_capacity(256);
        bytes.extend_from_slice(&WRITE_MAGIC);
        bytes.extend_from_slice(&0u32.to_le_bytes());
        WriteBuffer { bytes, chunks: 0 }
    }

    /// Set `fields` of the entity `id` of `namespace`, making it if new.
    pub fn update(mut self, namespace: &str, id: &str, fields: &[(&str, Value)]) -> WriteBuffer {
        self.bytes.push(CHUNK_UPDATE);
        put_text16(&mut self.bytes, namespace);
        put_text16(&mut self.bytes, id);
        put_u16(&mut self.bytes, fields.len());
        for (name, value) in fields {
            put_text16(&mut self.bytes, name);
            put_value(&mut self.bytes, value);
        }
        self.chunks += 1;
        self
    }

    /// Delete the entity `id` of `namespace`.
    pub fn delete(mut self, namespace: &str, id: &str) -> WriteBuffer {
        self.bytes.push(CHUNK_DELETE);
        put_text16(&mut self.bytes, namespace);
        put_text16(&mut self.bytes, id);
        put_u16(&mut self.bytes, 0);
        self.chunks += 1;
        self
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.bytes[4..8].copy_from_slice(&self.chunks.to_le_bytes());
        self.bytes
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// Reads a buffer from its start, refusing to read past its end.
pub struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

type Read<T> = Result<T, String>;

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Reader<'a> {
        Reader { bytes, at: 0 }
    }

    pub fn at(&self) -> usize {
        self.at
    }

    pub fn is_at_end(&self) -> bool {
        self.at >= self.bytes.len()
    }

    pub fn seek(&mut self, at: usize) -> Read<()> {
        if at > self.bytes.len() {
            return Err(format!(
                "offset {at} is past the buffer's {} bytes",
                self.bytes.len()
            ));
        }
        self.at = at;
        Ok(())
    }

    pub fn take(&mut self, len: usize) -> Read<&'a [u8]> {
        let end = self
            .at
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len());
        let Some(end) = end else {
            return Err(format!(
                "{len} bytes wanted at offset {}, and the buffer has {}",
                self.at,
                self.bytes.len()
            ));
        };
        let taken = &self.bytes[self.at..end];
        self.at = end;
        Ok(taken)
    }

    pub fn u8(&mut self) -> Read<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn u16(&mut self) -> Read<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().expect("two bytes"),
        ))
    }

    pub fn u32(&mut self) -> Read<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }

    pub fn u64(&mut self) -> Read<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn text(&mut self, len: usize) -> Read<&'a str> {
        let at = self.at;
        std::str::from_utf8(self.take(len)?)
            .map_err(|e| format!("the text at offset {at} is not UTF-8: {e}"))
    }

    pub fn text16(&mut self) -> Read<&'a str> {
        let len = self.u16()? as usize;
        self.text(len)
    }

    fn text_or_null(&mut self) -> Read<Option<String>> {
        match self.value()? {
            Value::Null => Ok(None),
            Value::String(text) => Ok(Some(text.to_string())),
            other => Err(format!("a text was due, not {other:?}")),
        }
    }

    pub fn value(&mut self) -> Read<Value> {
        self.value_at_depth(0)
    }

    fn value_at_depth(&mut self, depth: u32) -> Read<Value> {
        if depth > 128 {
            return Err("a value nests deeper than 128 levels".to_owned());
        }
        Ok(match self.u8()? {
            TAG_NULL => Value::Null,
            TAG_FALSE => Value::Bool(false),
            TAG_TRUE => Value::Bool(true),
            TAG_INT => Value::Int(i64::from_le_bytes(
                self.take(8)?.try_into().expect("eight bytes"),
            )),
            TAG_FLOAT => Value::Float(OrderedFloat(f64::from_bits(self.u64()?))),
            TAG_STRING => {
                let len = self.u32()? as usize;
                Value::String(self.text(len)?.to_owned())
            }
            TAG_ARRAY => {
                let count = self.u32()? as usize;
                // A count the buffer cannot hold is not believed.
                let mut items = Vec::with_capacity(count.min(self.bytes.len() - self.at));
                for _ in 0..count {
                    items.push(self.value_at_depth(depth + 1)?);
                }
                Value::Array(items)
            }
            TAG_OBJECT => {
                let count = self.u32()?;
                let mut map = BTreeMap::new();
                for _ in 0..count {
                    let key = self.text16()?.to_owned();
                    map.insert(key, self.value_at_depth(depth + 1)?);
                }
                Value::Object(map)
            }
            other => {
                return Err(format!(
                    "unknown value tag {other} at offset {}",
                    self.at - 1
                ))
            }
        })
    }
}

/// The chunks of a write buffer, as the client takes them.
pub fn decode_writes(bytes: &[u8]) -> Read<Vec<TransactionChunk>> {
    let mut reader = Reader::new(bytes);
    if reader.take(4)? != WRITE_MAGIC {
        return Err("not a write buffer: it does not start with ITX1".to_owned());
    }
    let count = reader.u32()? as usize;
    let mut chunks = Vec::with_capacity(count.min(bytes.len()));
    for _ in 0..count {
        let kind = reader.u8()?;
        let namespace = reader.text16()?;
        let id = reader.text16()?;
        let fields = reader.u16()?;
        let mut map = BTreeMap::new();
        for _ in 0..fields {
            let name = reader.text16()?.to_owned();
            map.insert(name, reader.value()?);
        }
        chunks.push(match kind {
            CHUNK_UPDATE => tx(namespace, id).update(Value::Object(map)),
            CHUNK_DELETE => tx(namespace, id).delete(),
            other => return Err(format!("unknown chunk kind {other}")),
        });
    }
    if chunks.is_empty() {
        return Err("a write with no chunk".to_owned());
    }
    Ok(chunks)
}

/// A row read back from a patch.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedRow {
    pub id: String,
    /// (name, value), in the order written.
    pub fields: Vec<(String, Value)>,
    pub children: Vec<DecodedChild>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedChild {
    pub label: String,
    pub singular: bool,
    pub rows: Vec<DecodedRow>,
}

/// How one top-level key's rows changed, with the rows read.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedChange {
    Unchanged,
    Whole(Vec<DecodedRow>),
    Delta {
        removed: Vec<u32>,
        inserted: Vec<(u32, DecodedRow)>,
        updated: Vec<(u32, DecodedRow)>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedCollection {
    pub key: String,
    /// How many rows the key holds at the patch's version.
    pub rows: u32,
    pub page: DecodedPage,
    pub change: DecodedChange,
}

/// What a patch says of where a key's rows start and end.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedPage {
    /// As at the base version.
    Unchanged,
    /// What the server said of it. `None` for a query that is neither ordered
    /// nor paged, and until it was answered.
    Is(Option<FfiPageInfo>),
}

/// A patch read back: what a host's reader makes of the bytes. Hosts in
/// other languages carry their own reader of the same layout; this one is
/// for Rust hosts and for the tests that hold the layout still.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedPatch {
    pub kind: u8,
    pub from_server: bool,
    /// No server ever answered the query.
    pub device_only: bool,
    pub epoch: u64,
    pub base_version: u64,
    pub version: u64,
    /// Why the server has not answered the query since it gave the rows, or
    /// gave none.
    pub failure: Option<QueryFailure>,
    pub collections: Vec<DecodedCollection>,
}

fn read_row(reader: &mut Reader<'_>, names: &[String], depth: u32) -> Read<DecodedRow> {
    if depth > 32 {
        return Err("rows nest deeper than 32 levels".to_owned());
    }
    let name = |index: u16| -> Read<String> {
        names.get(index as usize).cloned().ok_or_else(|| {
            format!(
                "a row names field {index}, and the patch has {} names",
                names.len()
            )
        })
    };
    let id = reader.text16()?.to_owned();
    let mut fields = Vec::new();
    for _ in 0..reader.u16()? {
        let field = name(reader.u16()?)?;
        fields.push((field, reader.value()?));
    }
    let mut children = Vec::new();
    for _ in 0..reader.u16()? {
        let label = name(reader.u16()?)?;
        let singular = reader.u8()? != 0;
        let mut rows = Vec::new();
        for _ in 0..reader.u32()? {
            rows.push(read_row(reader, names, depth + 1)?);
        }
        children.push(DecodedChild {
            label,
            singular,
            rows,
        });
    }
    Ok(DecodedRow {
        id,
        fields,
        children,
    })
}

/// The names table at `names_at`. The reader stays where it is.
fn read_names(reader: &mut Reader<'_>, names_at: usize) -> Read<Vec<String>> {
    let body_at = reader.at();
    reader.seek(names_at)?;
    let names = (0..reader.u16()?).map(|_| reader.text16().map(str::to_owned)).collect::<Read<_>>()?;
    reader.seek(body_at)?;
    Ok(names)
}

/// A row that was handed over by itself ([`crate::FfiRow`]).
pub fn decode_row(bytes: &[u8]) -> Read<DecodedRow> {
    let mut reader = Reader::new(bytes);
    if reader.take(4)? != ROW_MAGIC {
        return Err("not a row: it does not start with IRW1".to_owned());
    }
    let names_at = reader.u32()? as usize;
    let names = read_names(&mut reader, names_at)?;
    read_row(&mut reader, &names, 0)
}

fn read_page(reader: &mut Reader<'_>) -> Read<DecodedPage> {
    let bits = reader.u8()?;
    let has = |bit: u8| bits & bit != 0;
    if !has(PAGE_ELSEWHERE) {
        return Ok(DecodedPage::Unchanged);
    }
    if !has(PAGE_SAID) {
        return Ok(DecodedPage::Is(None));
    }
    let mut cursor = |bit: u8| -> Read<Option<String>> {
        if !has(bit) {
            return Ok(None);
        }
        let len = reader.u32()? as usize;
        Ok(Some(reader.text(len)?.to_owned()))
    };
    Ok(DecodedPage::Is(Some(FfiPageInfo {
        start_cursor: cursor(PAGE_START)?,
        end_cursor: cursor(PAGE_END)?,
        has_next_page: has(PAGE_HAS_NEXT),
        has_previous_page: has(PAGE_HAS_PREVIOUS),
    })))
}

pub fn decode_patch(bytes: &[u8]) -> Read<DecodedPatch> {
    let mut reader = Reader::new(bytes);
    if reader.take(4)? != PATCH_MAGIC {
        return Err("not a patch: it does not start with IQP4".to_owned());
    }
    let kind = reader.u8()?;
    let flags = reader.u8()?;
    let collection_count = reader.u16()?;
    let epoch = reader.u64()?;
    let base_version = reader.u64()?;
    let version = reader.u64()?;
    let names_at = reader.u32()? as usize;
    if kind != PATCH_WHOLE && kind != PATCH_DELTA {
        return Err(format!("unknown patch kind {kind}"));
    }
    let failure = if flags & FAILED == 0 {
        None
    } else {
        let means = reader.u8()?;
        Some(QueryFailure {
            means: *FAILURES
                .get(usize::from(means).wrapping_sub(1))
                .ok_or_else(|| format!("unknown failure {means}"))?,
            message: reader.text16()?.to_owned(),
            status: match reader.value()? {
                Value::Null => None,
                Value::Int(status) => Some(status),
                other => return Err(format!("a status is a whole number, not {other:?}")),
            },
            server_type: reader.text_or_null()?,
            hint: match reader.text_or_null()? {
                None => None,
                Some(json) => Some(serde_json::from_str(&json).map_err(|e| format!("the hint is not JSON: {e}"))?),
            },
            trace_id: reader.text_or_null()?,
        })
    };
    let mut patch = DecodedPatch {
        kind,
        from_server: flags & FROM_SERVER != 0,
        device_only: flags & DEVICE_ONLY != 0,
        epoch,
        base_version,
        version,
        failure,
        collections: Vec::new(),
    };
    let names = read_names(&mut reader, names_at)?;
    for _ in 0..collection_count {
        let key = reader.text16()?.to_owned();
        let change = reader.u8()?;
        let rows = reader.u32()?;
        let page = read_page(&mut reader)?;
        let change = match change {
            0 => DecodedChange::Unchanged,
            1 => {
                let mut all = Vec::new();
                for _ in 0..rows {
                    all.push(read_row(&mut reader, &names, 0)?);
                }
                DecodedChange::Whole(all)
            }
            2 => {
                let (gone, came, changed) = (reader.u32()?, reader.u32()?, reader.u32()?);
                let mut removed = Vec::new();
                for _ in 0..gone {
                    removed.push(reader.u32()?);
                }
                let mut read_placed = |count: u32| -> Read<Vec<(u32, DecodedRow)>> {
                    let mut placed = Vec::new();
                    for _ in 0..count {
                        let position = reader.u32()?;
                        placed.push((position, read_row(&mut reader, &names, 0)?));
                    }
                    Ok(placed)
                };
                let inserted = read_placed(came)?;
                let updated = read_placed(changed)?;
                DecodedChange::Delta {
                    removed,
                    inserted,
                    updated,
                }
            }
            other => return Err(format!("unknown change kind {other} for {key}")),
        };
        patch
            .collections
            .push(DecodedCollection { key, rows, page, change });
    }
    Ok(patch)
}

impl DecodedChange {
    /// Bring `held`, the key's rows at the base version, in step with the
    /// patch: what a host's mirror does with its own row type. Returns
    /// `false`, leaving `held` as it was, when the change does not fit it.
    pub fn apply(&self, held: &mut Vec<DecodedRow>, rows: u32) -> bool {
        match self {
            DecodedChange::Unchanged => held.len() == rows as usize,
            DecodedChange::Whole(all) => {
                held.clone_from(all);
                true
            }
            DecodedChange::Delta {
                removed,
                inserted,
                updated,
            } => {
                let fits = removed.len() <= held.len()
                    && held.len() - removed.len() + inserted.len() == rows as usize
                    && removed.iter().all(|at| (*at as usize) < held.len())
                    && inserted.iter().chain(updated).all(|(at, _)| *at < rows);
                if !fits {
                    return false;
                }
                let mut gone = removed.iter().copied().peekable();
                let old = std::mem::take(held);
                let mut kept = old.into_iter().enumerate().filter_map(|(at, row)| {
                    if gone.peek() == Some(&(at as u32)) {
                        gone.next();
                        None
                    } else {
                        Some(row)
                    }
                });
                let mut fresh = inserted.iter().peekable();
                for position in 0..rows {
                    if fresh.peek().is_some_and(|(at, _)| *at == position) {
                        held.push(fresh.next().expect("peeked").1.clone());
                    } else if let Some(row) = kept.next() {
                        held.push(row);
                    }
                }
                for (position, row) in updated {
                    held[*position as usize] = row.clone();
                }
                true
            }
        }
    }
}

/// Device rows as a host reads them: each entity's id and its facts as
/// `(attribute, value, time)`, then the ids the device holds nothing of, and
/// what each question leaves out.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DecodedDeviceRows {
    pub entities: Vec<(String, Vec<(String, Value, i64)>)>,
    pub gone: Vec<String>,
    pub left_out: Vec<Option<Vec<usize>>>,
}

pub fn decode_device_rows(bytes: &[u8]) -> Read<DecodedDeviceRows> {
    let mut reader = Reader::new(bytes);
    if reader.take(4)? != DEVICE_MAGIC {
        return Err("the bytes are not device rows (IDR1)".to_owned());
    }
    let mut names = Vec::new();
    for _ in 0..reader.u32()? {
        names.push(reader.text16()?.to_owned());
    }
    let mut rows = DecodedDeviceRows::default();
    for _ in 0..reader.u32()? {
        let id = reader.text16()?.to_owned();
        let mut facts = Vec::new();
        for _ in 0..reader.u32()? {
            let name = reader.u32()? as usize;
            let Some(name) = names.get(name) else {
                return Err(format!("a fact names attribute {name}, and the rows name {}", names.len()));
            };
            let value = reader.value()?;
            let time = reader.u64()? as i64;
            facts.push((name.clone(), value, time));
        }
        rows.entities.push((id, facts));
    }
    for _ in 0..reader.u32()? {
        rows.gone.push(reader.text16()?.to_owned());
    }
    for _ in 0..reader.u32()? {
        let left_out = match reader.u32()? {
            READ_AGAIN => None,
            count => Some((0..count).map(|_| Ok(reader.u32()? as usize)).collect::<Read<_>>()?),
        };
        rows.left_out.push(left_out);
    }
    Ok(rows)
}

/// The host commands in a buffer [`crate::FfiStore::host_drain`] filled,
/// in order.
pub fn decode_host_commands(bytes: &[u8]) -> Read<Vec<HostCommand>> {
    let mut reader = Reader::new(bytes);
    let mut commands = Vec::new();
    while !reader.is_at_end() {
        let kind = reader.u8()?;
        let connection = reader.u64()?;
        let len = reader.u32()? as usize;
        let text = reader.take(len)?;
        commands.push(match kind {
            HOST_TEXT => HostCommand::Text {
                connection,
                text: std::str::from_utf8(text)
                    .map_err(|e| format!("a frame to send is not UTF-8: {e}"))?
                    .to_owned(),
            },
            HOST_PING => HostCommand::Ping { connection },
            HOST_CLOSE => HostCommand::Close { connection },
            other => return Err(format!("unknown host command {other}")),
        });
    }
    Ok(commands)
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_client::persist::device::{Fact, Rows as DeviceRows};
    use instant_client::ResultInfo;
    use instant_core::attrs::{AttrsStore, InstantDBAttr};
    use instant_core::compact::{self, CompactStore, Eid, Snapshot};
    use instant_core::value::OrderedFloat;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// A store of `lines`, and the query that lists them oldest first.
    struct World {
        attrs: AttrsStore,
        store: CompactStore,
    }

    impl World {
        fn new() -> World {
            let defs = json!([
                {"id": "a-id", "value-type": "blob", "cardinality": "one", "forward-identity": ["f0", "lines", "id"]},
                {"id": "a-text", "value-type": "blob", "cardinality": "one", "forward-identity": ["f1", "lines", "text"]},
                {"id": "a-seq", "value-type": "blob", "cardinality": "one", "forward-identity": ["f2", "lines", "seq"]}
            ]);
            let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).unwrap();
            World {
                attrs: AttrsStore::new(
                    attrs
                        .into_iter()
                        .map(|a| (a.id.clone(), a))
                        .collect::<HashMap<_, _>>(),
                    None,
                ),
                store: CompactStore::new(),
            }
        }

        fn id(n: u32) -> String {
            format!("9b9f87d9-71cf-4756-9f48-5b86{n:08x}")
        }

        /// The server restates the result as `lines`: (row number, text),
        /// in the order they are to be listed. `seq` is the row number, or
        /// a text when the number is odd past 100: a wrong-typed value is a
        /// value like any other.
        fn show(&mut self, lines: &[(u32, &str)]) -> QueryData {
            let mut triples: Vec<Vec<Value>> = Vec::new();
            for (at, (n, text)) in lines.iter().enumerate() {
                let (id, time) = (World::id(*n), Value::Int(1_700_000_000_000 + at as i64));
                let seq = if *n > 100 {
                    Value::from(format!("not-a-number-{n}"))
                } else {
                    Value::Int(i64::from(*n))
                };
                triples.push(vec![
                    Value::from(id.clone()),
                    Value::from("a-id"),
                    Value::from(id.clone()),
                    time.clone(),
                ]);
                triples.push(vec![
                    Value::from(id.clone()),
                    Value::from("a-text"),
                    Value::from(*text),
                    time.clone(),
                ]);
                triples.push(vec![Value::from(id), Value::from("a-seq"), seq, time]);
            }
            self.store.apply_result(&self.attrs, &triples);
            let query = Value::from_json(&json!({"lines": {}}));
            QueryData::from_snapshot(compact::query(
                &self.store,
                &mut self.attrs.clone(),
                None,
                &query,
            ))
        }
    }

    /// Where the header ends.
    const HEADER: usize = NAMES_OFFSET_AT + 4;

    /// The place of row `n` in the order of `seq`, as the server states it.
    fn place(n: u32) -> serde_json::Value {
        json!([World::id(n), "a-seq", n, 1_700_000_000_000_i64])
    }

    /// `rows` as a page that the server says starts and ends at these rows.
    fn paged(rows: &QueryData, (start, end): (u32, u32), has_next_page: bool) -> QueryData {
        let info = json!({"lines": {
            "start-cursor": place(start), "end-cursor": place(end),
            "has-next-page?": has_next_page, "has-previous-page?": false,
        }});
        let page_info = Some(Value::from_json(&info));
        QueryData::from_snapshot(Snapshot { page_info, ..rows.snapshot().unwrap().clone() })
    }

    fn page_info((start, end): (u32, u32), has_next_page: bool) -> FfiPageInfo {
        FfiPageInfo {
            start_cursor: Some(place(start).to_string()),
            end_cursor: Some(place(end).to_string()),
            has_next_page,
            has_previous_page: false,
        }
    }

    /// `rows`, and why the server has not answered since.
    fn failed(rows: &QueryData, why: &QueryFailure) -> QueryData {
        let info = ResultInfo {
            failure: Some(Arc::new(why.clone())),
            ..ResultInfo::default()
        };
        QueryData::from_snapshot_with(rows.snapshot().unwrap().clone(), info)
    }

    fn field<'a>(row: &'a DecodedRow, name: &str) -> &'a Value {
        &row.fields
            .iter()
            .find(|(held, _)| held == name)
            .expect("the row has the field")
            .1
    }

    /// (id, text, seq) of each row.
    fn shown(rows: &[DecodedRow]) -> Vec<(String, Value, Value)> {
        rows.iter()
            .map(|row| {
                (
                    row.id.clone(),
                    field(row, "text").clone(),
                    field(row, "seq").clone(),
                )
            })
            .collect()
    }

    fn whole_rows(patch: &DecodedPatch) -> Vec<DecodedRow> {
        match &patch.collections[0].change {
            DecodedChange::Whole(rows) => rows.clone(),
            other => panic!("not every row: {other:?}"),
        }
    }

    #[test]
    fn a_whole_patch_reads_back_as_the_rows_the_query_shows() {
        let mut world = World::new();
        let result = world.show(&[(1, "one"), (2, "two"), (101, "a text where a number goes")]);
        let patch = QueryPatch::between(7, None, 1, result);
        let mut bytes = vec![0xAA; 3];
        let encoded = encode_patch(&patch, &mut bytes);
        assert_eq!(
            encoded,
            Encoded {
                rows: 3,
                whole: true
            }
        );

        let read = decode_patch(&bytes).unwrap();
        assert_eq!(
            (read.kind, read.epoch, read.base_version, read.version),
            (PATCH_WHOLE, 7, 0, 1)
        );
        assert_eq!(read.collections.len(), 1);
        assert_eq!(
            (read.collections[0].key.as_str(), read.collections[0].rows),
            ("lines", 3)
        );
        assert_eq!(
            shown(&whole_rows(&read)),
            vec![
                (World::id(1), Value::from("one"), Value::Int(1)),
                (World::id(2), Value::from("two"), Value::Int(2)),
                // The text in a number's place crosses as the text it is.
                (
                    World::id(101),
                    Value::from("a text where a number goes"),
                    Value::from("not-a-number-101")
                ),
            ]
        );
    }

    /// Where a page's rows start and end crosses with them: whole with every
    /// row, and after that when the server says otherwise, whether a row
    /// changed or not.
    #[test]
    fn a_patch_says_where_its_rows_start_and_end() {
        let mut world = World::new();
        let rows = world.show(&[(1, "one"), (2, "two")]);
        let edited = world.show(&[(1, "one"), (2, "TWO")]);
        let moved = world.show(&[(2, "TWO"), (3, "three")]);
        let crosses = |base: Option<&QueryData>, result: &QueryData| {
            let mut bytes = Vec::new();
            encode_patch(&QueryPatch::between(7, base.map(|base| (1, base)), 2, result.clone()), &mut bytes);
            let collection = decode_patch(&bytes).unwrap().collections.remove(0);
            (collection.page, collection.change == DecodedChange::Unchanged)
        };
        let is = |ends, has_next_page| DecodedPage::Is(Some(page_info(ends, has_next_page)));

        assert_eq!(crosses(None, &rows), (DecodedPage::Is(None), false), "no page, and that is said");
        let first = paged(&rows, (1, 2), true);
        assert_eq!(crosses(None, &first), (is((1, 2), true), false));
        assert_eq!(crosses(Some(&first), &paged(&edited, (1, 2), true)), (DecodedPage::Unchanged, false));
        assert_eq!(crosses(Some(&first), &paged(&rows, (1, 2), false)), (is((1, 2), false), true), "no row more");
        assert_eq!(crosses(Some(&first), &paged(&moved, (2, 3), true)), (is((2, 3), true), false));
        assert_eq!(crosses(Some(&first), &rows), (DecodedPage::Is(None), true), "and no page any more");
    }

    #[test]
    fn a_delta_patch_carries_only_the_rows_that_changed() {
        let mut world = World::new();
        let base = world.show(&[(1, "one"), (2, "two"), (3, "three")]);
        let mut bytes = Vec::new();
        encode_patch(&QueryPatch::between(7, None, 1, base.clone()), &mut bytes);
        let mut held = whole_rows(&decode_patch(&bytes).unwrap());

        // The first row goes, the second is edited, a fourth is appended.
        let new = world.show(&[(2, "TWO"), (3, "three"), (4, "four")]);
        let patch = QueryPatch::between(7, Some((1, &base)), 2, new.clone());
        let encoded = encode_patch(&patch, &mut bytes);
        assert_eq!(
            encoded,
            Encoded {
                rows: 2,
                whole: false
            },
            "two rows cross, not three"
        );

        let read = decode_patch(&bytes).unwrap();
        assert_eq!(
            (read.kind, read.base_version, read.version),
            (PATCH_DELTA, 1, 2)
        );
        let collection = &read.collections[0];
        match &collection.change {
            DecodedChange::Delta {
                removed,
                inserted,
                updated,
            } => {
                assert_eq!(removed, &vec![0]);
                assert_eq!(
                    inserted
                        .iter()
                        .map(|(at, row)| (*at, row.id.clone()))
                        .collect::<Vec<_>>(),
                    vec![(2, World::id(4))]
                );
                assert_eq!(
                    updated
                        .iter()
                        .map(|(at, row)| (*at, row.id.clone()))
                        .collect::<Vec<_>>(),
                    vec![(0, World::id(2))]
                );
            }
            other => panic!("not a delta: {other:?}"),
        }
        assert!(collection.change.apply(&mut held, collection.rows));

        encode_patch(&QueryPatch::between(7, None, 2, new), &mut bytes);
        assert_eq!(
            held,
            whole_rows(&decode_patch(&bytes).unwrap()),
            "the patched rows are the query's rows, in its order"
        );
    }

    #[test]
    fn a_delta_that_does_not_fit_the_held_rows_is_refused_and_changes_nothing() {
        let mut world = World::new();
        let base = world.show(&[(1, "one"), (2, "two")]);
        let new = world.show(&[(1, "one"), (2, "two"), (3, "three")]);
        let mut bytes = Vec::new();
        encode_patch(
            &QueryPatch::between(7, Some((1, &base)), 2, new),
            &mut bytes,
        );
        let read = decode_patch(&bytes).unwrap();
        // A host that holds one row, not the two the patch was made from.
        let mut held = vec![DecodedRow {
            id: World::id(1),
            fields: vec![],
            children: vec![],
        }];
        let before = held.clone();
        assert!(!read.collections[0]
            .change
            .apply(&mut held, read.collections[0].rows));
        assert_eq!(held, before);
    }

    #[test]
    fn every_cut_of_a_patch_is_refused_and_none_panics() {
        let mut world = World::new();
        let base = world.show(&[(1, "one"), (2, "two")]);
        let new = world.show(&[(2, "TWO"), (3, "three")]);
        let mut whole = Vec::new();
        encode_patch(&QueryPatch::between(7, None, 1, base.clone()), &mut whole);
        let mut delta = Vec::new();
        encode_patch(
            &QueryPatch::between(7, Some((1, &base)), 2, new),
            &mut delta,
        );
        for bytes in [&whole, &delta] {
            assert!(decode_patch(bytes).is_ok());
            for cut in 0..bytes.len() {
                assert!(
                    decode_patch(&bytes[..cut]).is_err(),
                    "a patch cut to {cut} of {} bytes was read",
                    bytes.len()
                );
            }
        }
        // Bytes that are not a patch at all.
        assert!(decode_patch(b"ITX1\x00\x00\x00\x00").is_err());
        let mut wild = whole.clone();
        wild[NAMES_OFFSET_AT..NAMES_OFFSET_AT + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(
            decode_patch(&wild).is_err(),
            "a names offset past the buffer is refused"
        );
    }

    #[test]
    fn a_failure_goes_beside_the_rows_there_are() {
        let mut world = World::new();
        let rows = world.show(&[(1, "one")]);
        let mut bytes = Vec::new();
        for means in FAILURES {
            let why = QueryFailure {
                status: Some(400),
                server_type: Some("validation-failed".to_owned()),
                hint: Some(json!({"input": ["notes", {"limit": 0.5}]})),
                ..QueryFailure::new(means, "in the server's words")
            };

            // Before there was anything to show.
            let none = QueryData::failed(Arc::new(why.clone()));
            encode_patch(&QueryPatch::between(7, None, 1, none), &mut bytes);
            let read = decode_patch(&bytes).unwrap();
            assert_eq!((read.kind, read.epoch, read.version), (PATCH_WHOLE, 7, 1));
            assert_eq!((read.failure.as_ref(), read.collections.len()), (Some(&why), 0));
            assert!(read.device_only && !read.from_server, "no server ever answered it");

            // Over rows: they stand.
            encode_patch(&QueryPatch::between(7, Some((1, &rows)), 2, failed(&rows, &why)), &mut bytes);
            let read = decode_patch(&bytes).unwrap();
            assert_eq!((read.kind, read.base_version, read.version), (PATCH_DELTA, 1, 2));
            assert_eq!(read.failure, Some(why));
            assert_eq!(read.collections[0].rows, 1);
            assert_eq!(read.collections[0].change, DecodedChange::Unchanged);
        }
        // A failure this reader has no name for is not passed over.
        bytes[HEADER] = 9;
        assert!(decode_patch(&bytes).unwrap_err().contains("unknown failure 9"));
    }

    #[test]
    fn a_value_of_every_kind_survives_the_trip() {
        let mut object = BTreeMap::new();
        object.insert(
            "clé".to_owned(),
            Value::Array(vec![Value::Null, Value::Bool(true), Value::Bool(false)]),
        );
        object.insert("n".to_owned(), Value::Int(i64::MIN));
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(i64::MAX),
            Value::Int(-1),
            Value::Float(OrderedFloat(1.5)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(f64::MAX)),
            Value::from(""),
            Value::from("a text, 文字, 🙂"),
            Value::Array(vec![]),
            Value::Object(object),
        ];
        for value in values {
            let mut bytes = Vec::new();
            put_value(&mut bytes, &value);
            let mut reader = Reader::new(&bytes);
            assert_eq!(reader.value().unwrap(), value);
            assert!(reader.is_at_end(), "{value:?} left bytes unread");
            for cut in 0..bytes.len() {
                assert!(
                    Reader::new(&bytes[..cut]).value().is_err(),
                    "{value:?} cut to {cut} bytes was read"
                );
            }
        }
        // A whole number keeps its kind: 3 is an integer, 3.0 a float.
        let (mut int, mut float) = (Vec::new(), Vec::new());
        put_value(&mut int, &Value::Int(3));
        put_value(&mut float, &Value::Float(OrderedFloat(3.0)));
        assert_eq!((int[0], float[0]), (TAG_INT, TAG_FLOAT));
    }

    #[test]
    fn a_write_buffer_reads_back_as_the_same_chunks() {
        let bytes = WriteBuffer::new()
            .update(
                "lines",
                &World::id(1),
                &[
                    ("text", Value::from("hello")),
                    ("seq", Value::Int(4)),
                    ("final", Value::Bool(true)),
                    ("score", Value::Float(OrderedFloat(0.25))),
                ],
            )
            .delete("lines", &World::id(2))
            .finish();
        let chunks = decode_writes(&bytes).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("text".to_owned(), Value::from("hello"));
        fields.insert("seq".to_owned(), Value::Int(4));
        fields.insert("final".to_owned(), Value::Bool(true));
        fields.insert("score".to_owned(), Value::Float(OrderedFloat(0.25)));
        let expected = [
            tx("lines", World::id(1).as_str()).update(Value::Object(fields)),
            tx("lines", World::id(2).as_str()).delete(),
        ];
        assert_eq!(chunks.len(), 2);
        for (read, expected) in chunks.iter().zip(&expected) {
            assert_eq!((&read.etype, &read.ops), (&expected.etype, &expected.ops));
        }

        for cut in 0..bytes.len() {
            assert!(
                decode_writes(&bytes[..cut]).is_err(),
                "a write cut to {cut} bytes was read"
            );
        }
        assert!(
            decode_writes(&WriteBuffer::new().finish()).is_err(),
            "a write with no chunk is refused"
        );
        let mut unknown = bytes.clone();
        unknown[8] = 9;
        assert!(
            decode_writes(&unknown).is_err(),
            "an unknown chunk kind is refused"
        );
    }

    #[test]
    fn host_commands_read_back_in_order() {
        let commands = vec![
            HostCommand::Text {
                connection: 3,
                text: "{\"op\":\"init\"}".to_owned(),
            },
            HostCommand::Ping { connection: 3 },
            HostCommand::Close {
                connection: u64::MAX,
            },
        ];
        let mut bytes = Vec::new();
        for command in &commands {
            let before = bytes.len();
            put_host_command(&mut bytes, command);
            assert_eq!(bytes.len() - before, host_command_len(command));
        }
        assert_eq!(decode_host_commands(&bytes).unwrap(), commands);
        assert!(decode_host_commands(&bytes[..bytes.len() - 1]).is_err());
    }

    /// Every buffer the Swift package's tests read, by file name.
    fn swift_fixtures() -> Vec<(&'static str, Vec<u8>)> {
        let mut world = World::new();
        let first = world.show(&[(1, "one"), (2, "two"), (3, "three")]);
        // The first row goes, the second is edited, a fourth is appended.
        let second = world.show(&[(2, "TWO"), (3, "three"), (4, "four")]);
        // A list that grows at its end, and a text where a number goes.
        let third = world.show(&[
            (2, "TWO"),
            (3, "three"),
            (4, "four"),
            (5, "five"),
            (101, "文字 🙂"),
        ]);
        // One row edited where it lies: the list keeps its length.
        let fourth = world.show(&[
            (2, "TWO"),
            (3, "THREE"),
            (4, "four"),
            (5, "five"),
            (101, "文字 🙂"),
        ]);
        let patch = |patch: QueryPatch| {
            let mut bytes = Vec::new();
            encode_patch(&patch, &mut bytes);
            bytes
        };
        // A page: a row edited in it, then nothing left to follow it, then
        // its first row gone and another come behind the rest.
        let mut world = World::new();
        let page = paged(&world.show(&[(1, "one"), (2, "two"), (3, "three")]), (1, 3), true);
        let edited = world.show(&[(1, "one"), (2, "TWO"), (3, "three")]);
        let last = paged(&edited, (1, 3), false);
        let edited = paged(&edited, (1, 3), true);
        let moved = paged(&world.show(&[(2, "TWO"), (3, "three"), (4, "four")]), (2, 4), true);
        let passes = QueryFailure::new(Failure::Transient, "the database is restarting");
        let refused = QueryFailure {
            status: Some(400),
            server_type: Some("permission-denied".to_owned()),
            hint: Some(json!({"expected": "perms-pass?"})),
            trace_id: Some("a-trace".to_owned()),
            ..QueryFailure::new(Failure::PermissionDenied, "Permission denied: not perms-pass?")
        };

        let mut object = BTreeMap::new();
        object.insert(
            "list".to_owned(),
            Value::Array(vec![Value::Null, Value::Bool(true), Value::Bool(false)]),
        );
        object.insert("n".to_owned(), Value::Int(i64::MIN));
        let write = WriteBuffer::new()
            .update(
                "lines",
                &World::id(1),
                &[
                    ("text", Value::from("a text, 文字, 🙂")),
                    ("seq", Value::Int(4)),
                    ("final", Value::Bool(true)),
                    ("score", Value::Float(OrderedFloat(0.25))),
                    ("nothing", Value::Null),
                    ("shape", Value::Object(object)),
                ],
            )
            .delete("lines", &World::id(2))
            .finish();

        let mut host = Vec::new();
        for command in [
            HostCommand::Text {
                connection: 3,
                text: "{\"op\":\"init\"}".to_owned(),
            },
            HostCommand::Ping { connection: 3 },
            HostCommand::Close {
                connection: u64::MAX,
            },
        ] {
            put_host_command(&mut host, &command);
        }

        let fact = |attr: &str, value: Value, time| Fact { attr: attr.into(), value: SVal::from_value(&value), time };
        let text = |text: &str, time| fact("lines/text", Value::from(text), time);
        let rows = DeviceRows {
            entities: vec![
                (Eid::of(&World::id(1)), Arc::new(vec![fact("lines/final", Value::Bool(true), 5), text("one", 4)])),
                (Eid::of(&World::id(2)), Arc::new(vec![text("文字 🙂", 6)])),
            ],
            gone: vec![Eid::of(&World::id(3))],
            left_out: vec![Some(vec![1]), None, Some(Vec::new())],
        };
        let mut device = Vec::new();
        encode_device_rows(&rows, &mut device);

        vec![
            (
                "whole-v1.iqp",
                patch(QueryPatch::between(7, None, 1, first.clone())),
            ),
            (
                "delta-v1-v2.iqp",
                patch(QueryPatch::between(7, Some((1, &first)), 2, second.clone())),
            ),
            (
                "whole-v2.iqp",
                patch(QueryPatch::between(7, None, 2, second.clone())),
            ),
            (
                "delta-v2-v3.iqp",
                patch(QueryPatch::between(7, Some((2, &second)), 3, third.clone())),
            ),
            (
                "whole-v3.iqp",
                patch(QueryPatch::between(7, None, 3, third.clone())),
            ),
            (
                "delta-v3-v4.iqp",
                patch(QueryPatch::between(7, Some((3, &third)), 4, fourth.clone())),
            ),
            (
                "whole-v4.iqp",
                patch(QueryPatch::between(7, None, 4, fourth.clone())),
            ),
            // The server fails the query over the rows it gave, and refuses
            // one that has none.
            (
                "failed-v4-v5.iqp",
                patch(QueryPatch::between(7, Some((4, &fourth)), 5, failed(&fourth, &passes))),
            ),
            (
                "failed-v1.iqp",
                patch(QueryPatch::between(8, None, 1, QueryData::failed(Arc::new(refused)))),
            ),
            ("page-v1.iqp", patch(QueryPatch::between(9, None, 1, page.clone()))),
            ("page-v1-v2.iqp", patch(QueryPatch::between(9, Some((1, &page)), 2, edited.clone()))),
            ("page-v2-v3.iqp", patch(QueryPatch::between(9, Some((2, &edited)), 3, last.clone()))),
            ("page-v3-v4.iqp", patch(QueryPatch::between(9, Some((3, &last)), 4, moved))),
            ("write.itx", write),
            ("host.cmds", host),
            ("device.idr", device),
        ]
    }

    #[test]
    fn device_rows_read_back_with_what_each_question_leaves_out() {
        let kept = swift_fixtures().into_iter().find(|(name, _)| *name == "device.idr");
        let (_, bytes) = kept.expect("device rows");
        let read = decode_device_rows(&bytes).unwrap();
        let fact = |attr: &str, value: Value, time| (attr.to_owned(), value, time);
        let entities = [
            (World::id(1), vec![fact("lines/final", Value::Bool(true), 5), fact("lines/text", "one".into(), 4)]),
            (World::id(2), vec![fact("lines/text", "文字 🙂".into(), 6)]),
        ];
        assert_eq!(read.entities, entities);
        assert_eq!(read.gone, [World::id(3)]);
        assert_eq!(read.left_out, [Some(vec![1]), None, Some(vec![])]);
        for cut in 0..bytes.len() {
            assert!(decode_device_rows(&bytes[..cut]).is_err(), "cut to {cut} of {} bytes", bytes.len());
        }
    }

    /// The Swift reader is held against what this crate writes, not against
    /// a second description of the layout: its tests read these files. A
    /// change to the layout fails here until the files are written again
    /// (`INSTANT_FFI_WRITE_FIXTURES=1 cargo test -p instant-ffi swift_tests`)
    /// and then fails the Swift tests until the reader follows.
    #[test]
    fn the_bytes_the_swift_tests_read_are_the_bytes_written_here() {
        let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../swift/InstantRustEngine/Tests/InstantRustEngineTests/Fixtures");
        let rewrite = std::env::var_os("INSTANT_FFI_WRITE_FIXTURES").is_some();
        if rewrite {
            std::fs::create_dir_all(&folder).unwrap();
        }
        for (name, bytes) in swift_fixtures() {
            let path = folder.join(name);
            if rewrite {
                std::fs::write(&path, &bytes).unwrap();
            }
            let kept = std::fs::read(&path).unwrap_or_else(|error| {
                panic!(
                    "{}: {error}; write it with INSTANT_FFI_WRITE_FIXTURES=1",
                    path.display()
                )
            });
            assert!(
                kept == bytes,
                "{name} is not what this crate writes now ({} bytes kept, {} written); \
                 write it again with INSTANT_FFI_WRITE_FIXTURES=1 and run the Swift tests",
                kept.len(),
                bytes.len()
            );
        }
    }
}
