//! The values the compact store holds: 24 bytes each, most of them with no
//! heap allocation behind them.
//!
//! - [`Uuid`]: an id in the canonical lowercase form, kept as its 16 bytes.
//! - [`Eid`]: an entity id (a uuid, any other string, or, rarely, another value).
//! - [`SVal`]: a triple's value. A number, a boolean, a uuid and a string of up
//!   to 22 bytes live inline; a longer string is one shared allocation; an
//!   array or an object is a shared [`Value`].
//!
//! Equality and order are [`Value`]'s, so a query answers the same whichever
//! store holds the rows (`tests/compact_store_parity.rs` holds the two side by
//! side).

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::value::{OrderedFloat, Value};

use super::raw::strict_eq;

// ---------------------------------------------------------------------------
// Uuid
// ---------------------------------------------------------------------------

/// A uuid in the canonical form `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` with
/// lowercase digits, as its 16 bytes. Only that exact text parses, so the
/// text it prints is the text it was read from, and two of them order as
/// their texts do.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Uuid(pub [u8; 16]);

const HEX: &[u8; 16] = b"0123456789abcdef";
/// Where the dashes sit in the 36 characters.
const DASHES: [usize; 4] = [8, 13, 18, 23];

#[inline]
fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

impl Uuid {
    /// The uuid `text` is, if it is one in canonical lowercase form.
    #[inline]
    pub fn parse(text: &str) -> Option<Uuid> {
        Uuid::parse_bytes(text.as_bytes())
    }

    #[inline]
    pub fn parse_bytes(b: &[u8]) -> Option<Uuid> {
        if b.len() != 36 || b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
            return None;
        }
        let mut out = [0u8; 16];
        let mut at = 0;
        for byte in out.iter_mut() {
            if DASHES.contains(&at) {
                at += 1;
            }
            *byte = (hex_value(b[at])? << 4) | hex_value(b[at + 1])?;
            at += 2;
        }
        Some(Uuid(out))
    }

    /// The 36 characters.
    #[inline]
    pub fn text(&self) -> [u8; 36] {
        let mut out = [b'-'; 36];
        let mut at = 0;
        for byte in self.0 {
            if DASHES.contains(&at) {
                at += 1;
            }
            out[at] = HEX[(byte >> 4) as usize];
            out[at + 1] = HEX[(byte & 15) as usize];
            at += 2;
        }
        out
    }

    /// Calls `f` with the uuid's text.
    #[inline]
    pub fn with_str<R>(&self, f: impl FnOnce(&str) -> R) -> R {
        let text = self.text();
        // Only ASCII hex digits and dashes were written.
        f(std::str::from_utf8(&text).unwrap_or(""))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_str(|s| f.write_str(s))
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_str(|s| write!(f, "{s:?}"))
    }
}

// ---------------------------------------------------------------------------
// Inline
// ---------------------------------------------------------------------------

/// The longest string kept inline.
pub const INLINE_MAX: usize = 22;

/// A string of up to 22 bytes, held in place.
#[derive(Clone, Copy)]
pub struct Inline {
    len: u8,
    bytes: [u8; INLINE_MAX],
}

impl Inline {
    #[inline]
    pub fn new(text: &str) -> Option<Inline> {
        if text.len() > INLINE_MAX {
            return None;
        }
        let mut bytes = [0u8; INLINE_MAX];
        bytes[..text.len()].copy_from_slice(text.as_bytes());
        Some(Inline {
            len: text.len() as u8,
            bytes,
        })
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        // Only whole strings are ever copied in.
        std::str::from_utf8(self.as_bytes()).unwrap_or("")
    }
}

impl PartialEq for Inline {
    #[inline]
    fn eq(&self, other: &Inline) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Inline {}

impl fmt::Debug for Inline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.as_str())
    }
}

// ---------------------------------------------------------------------------
// Eid
// ---------------------------------------------------------------------------

/// An entity's id. A text has exactly one form, the same three a string
/// value has ([`SVal`]): a canonical uuid is always `Uuid`, any other text
/// of 22 bytes or fewer is `Inline`, the rest are `Str`. So two ids are the
/// same id exactly when they compare equal, and an id and a link's value
/// turn into one another at no cost.
#[derive(Clone, Debug)]
pub enum Eid {
    Uuid(Uuid),
    Inline(Inline),
    Str(Arc<str>),
    /// An id that is not a string. The server never sends one; the store
    /// keeps it because the TypeScript client's store would.
    Other(Arc<Value>),
}

/// An [`Eid`] read from text that is not kept: a key to look one up with, at
/// no allocation.
#[derive(Clone, Copy, Debug)]
pub enum EidRef<'a> {
    Uuid(Uuid),
    Str(&'a str),
}

impl<'a> EidRef<'a> {
    #[inline]
    pub fn of(text: &'a str) -> EidRef<'a> {
        match Uuid::parse(text) {
            Some(uuid) => EidRef::Uuid(uuid),
            None => EidRef::Str(text),
        }
    }

    pub fn to_eid(self) -> Eid {
        match self {
            EidRef::Uuid(u) => Eid::Uuid(u),
            EidRef::Str(s) => match Inline::new(s) {
                Some(inline) => Eid::Inline(inline),
                None => Eid::Str(Arc::from(s)),
            },
        }
    }
}

impl Eid {
    #[inline]
    pub fn of(text: &str) -> Eid {
        EidRef::of(text).to_eid()
    }

    /// The id a [`Value`] names.
    pub fn from_value(value: &Value) -> Eid {
        match value {
            Value::String(s) => Eid::of(s),
            other => Eid::Other(Arc::new(other.clone())),
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            Eid::Uuid(u) => Value::String(u.to_string()),
            Eid::Inline(s) => Value::String(s.as_str().to_string()),
            Eid::Str(s) => Value::String(s.to_string()),
            Eid::Other(v) => (**v).clone(),
        }
    }

    /// As a triple's value (a reference to this entity). No allocation.
    #[inline]
    pub fn to_sval(&self) -> SVal {
        match self {
            Eid::Uuid(u) => SVal::Uuid(*u),
            Eid::Inline(s) => SVal::Inline(*s),
            Eid::Str(s) => SVal::Str(s.clone()),
            Eid::Other(v) => SVal::from_value(v),
        }
    }

    pub fn is_string(&self) -> bool {
        !matches!(self, Eid::Other(_))
    }

    /// Calls `f` with the id's text; `None` for an id that is not a string.
    #[inline]
    pub fn with_str<R>(&self, f: impl FnOnce(&str) -> R) -> Option<R> {
        match self {
            Eid::Uuid(u) => Some(u.with_str(f)),
            Eid::Inline(s) => Some(f(s.as_str())),
            Eid::Str(s) => Some(f(s)),
            Eid::Other(_) => None,
        }
    }

    pub fn to_text(&self) -> Option<String> {
        self.with_str(str::to_string)
    }

    /// The order of the two ids' texts, byte by byte (`utils::id::uuid_compare`).
    /// An id that is not a string sorts as the empty text.
    pub fn cmp_text(&self, other: &Eid) -> Ordering {
        match (self, other) {
            (Eid::Uuid(a), Eid::Uuid(b)) => a.cmp(b),
            _ => {
                let a = self.text_bytes();
                let b = other.text_bytes();
                a.as_slice().cmp(b.as_slice())
            }
        }
    }

    fn text_bytes(&self) -> TextBytes<'_> {
        match self {
            Eid::Uuid(u) => TextBytes::Owned(u.text()),
            Eid::Inline(s) => TextBytes::Borrowed(s.as_bytes()),
            Eid::Str(s) => TextBytes::Borrowed(s.as_bytes()),
            Eid::Other(_) => TextBytes::Borrowed(&[]),
        }
    }
}

enum TextBytes<'a> {
    Owned([u8; 36]),
    Borrowed(&'a [u8]),
}

impl TextBytes<'_> {
    fn as_slice(&self) -> &[u8] {
        match self {
            TextBytes::Owned(b) => b,
            TextBytes::Borrowed(b) => b,
        }
    }
}

impl PartialEq for Eid {
    #[inline]
    fn eq(&self, other: &Eid) -> bool {
        match (self, other) {
            (Eid::Uuid(a), Eid::Uuid(b)) => a == b,
            (Eid::Inline(a), Eid::Inline(b)) => a == b,
            (Eid::Str(a), Eid::Str(b)) => Arc::ptr_eq(a, b) || a == b,
            (Eid::Other(a), Eid::Other(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Eid {}

impl Hash for Eid {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Eid::Uuid(u) => {
                state.write_u8(0);
                state.write(&u.0);
            }
            Eid::Inline(s) => {
                state.write_u8(1);
                state.write(s.as_bytes());
            }
            Eid::Str(s) => {
                state.write_u8(1);
                state.write(s.as_bytes());
            }
            Eid::Other(v) => {
                state.write_u8(2);
                v.hash(state);
            }
        }
    }
}

// The same bytes as `Eid`'s, so a map keyed by `Eid` can be read with one.
impl Hash for EidRef<'_> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            EidRef::Uuid(u) => {
                state.write_u8(0);
                state.write(&u.0);
            }
            EidRef::Str(s) => {
                state.write_u8(1);
                state.write(s.as_bytes());
            }
        }
    }
}

impl hashbrown::Equivalent<Eid> for EidRef<'_> {
    #[inline]
    fn equivalent(&self, key: &Eid) -> bool {
        match (self, key) {
            (EidRef::Uuid(a), Eid::Uuid(b)) => a == b,
            (EidRef::Str(a), Eid::Inline(b)) => a.as_bytes() == b.as_bytes(),
            (EidRef::Str(a), Eid::Str(b)) => *a == &**b,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// SVal
// ---------------------------------------------------------------------------

/// A triple's value, in 24 bytes.
///
/// Three of its forms are strings: `Uuid` (canonical uuid text), `Inline`
/// (up to 22 bytes) and `Str`. A given text has exactly one form: a uuid is
/// always `Uuid`, any other text of 22 bytes or fewer is `Inline`, the rest
/// are `Str`. [`SVal::string`] is the only way one is made.
#[derive(Clone)]
pub enum SVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat),
    Uuid(Uuid),
    Inline(Inline),
    Str(Arc<str>),
    /// An array or an object.
    Json(Arc<Value>),
}

impl SVal {
    /// The value for a string.
    #[inline]
    pub fn string(text: &str) -> SVal {
        if let Some(uuid) = Uuid::parse(text) {
            return SVal::Uuid(uuid);
        }
        match Inline::new(text) {
            Some(inline) => SVal::Inline(inline),
            None => SVal::Str(Arc::from(text)),
        }
    }

    pub fn from_value(value: &Value) -> SVal {
        match value {
            Value::Null => SVal::Null,
            Value::Bool(b) => SVal::Bool(*b),
            Value::Int(i) => SVal::Int(*i),
            Value::Float(f) => SVal::Float(*f),
            Value::String(s) => SVal::string(s),
            Value::Array(_) | Value::Object(_) => SVal::Json(Arc::new(value.clone())),
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            SVal::Null => Value::Null,
            SVal::Bool(b) => Value::Bool(*b),
            SVal::Int(i) => Value::Int(*i),
            SVal::Float(f) => Value::Float(*f),
            SVal::Uuid(u) => Value::String(u.to_string()),
            SVal::Inline(_) | SVal::Str(_) => {
                Value::String(self.with_str(str::to_string).unwrap_or_default())
            }
            SVal::Json(v) => (**v).clone(),
        }
    }

    /// As JSON for a subscriber, by the client's long-standing rule: an
    /// integer as an integer, a float as a float (`null` when it is not
    /// finite).
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            SVal::Null => serde_json::Value::Null,
            SVal::Bool(b) => serde_json::Value::Bool(*b),
            SVal::Int(i) => serde_json::Value::from(*i),
            SVal::Float(f) => serde_json::Number::from_f64(f.0)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            SVal::Uuid(u) => serde_json::Value::String(u.to_string()),
            SVal::Inline(_) | SVal::Str(_) => {
                serde_json::Value::String(self.with_str(str::to_string).unwrap_or_default())
            }
            SVal::Json(v) => value_to_json(v),
        }
    }

    #[inline]
    pub fn is_null(&self) -> bool {
        matches!(self, SVal::Null)
    }

    #[inline]
    pub fn is_string(&self) -> bool {
        matches!(self, SVal::Uuid(_) | SVal::Inline(_) | SVal::Str(_))
    }

    /// Calls `f` with the text of a string value; `None` for any other.
    #[inline]
    pub fn with_str<R>(&self, f: impl FnOnce(&str) -> R) -> Option<R> {
        match self {
            SVal::Uuid(u) => Some(u.with_str(f)),
            SVal::Inline(s) => Some(f(s.as_str())),
            SVal::Str(s) => Some(f(s)),
            _ => None,
        }
    }

    /// Whether this string value is exactly `text`. `false` for a value that
    /// is not a string.
    #[inline]
    pub fn str_eq(&self, text: &str) -> bool {
        match self {
            SVal::Uuid(u) => Uuid::parse(text) == Some(*u),
            SVal::Inline(s) => s.as_bytes() == text.as_bytes(),
            SVal::Str(s) => &**s == text,
            _ => false,
        }
    }

    /// The entity this value names, when it is a string (a link's value).
    /// No allocation.
    #[inline]
    pub fn as_eid(&self) -> Option<Eid> {
        match self {
            SVal::Uuid(u) => Some(Eid::Uuid(*u)),
            SVal::Inline(s) => Some(Eid::Inline(*s)),
            SVal::Str(s) => Some(Eid::Str(s.clone())),
            _ => None,
        }
    }

    /// The entity this value names, whatever the value is.
    pub fn to_eid(&self) -> Eid {
        self.as_eid().unwrap_or_else(|| Eid::Other(Arc::new(self.to_value())))
    }

    /// Whether this value names the entity `id`.
    #[inline]
    pub fn names(&self, id: &Eid) -> bool {
        match (self, id) {
            (SVal::Uuid(a), Eid::Uuid(b)) => a == b,
            (SVal::Inline(a), Eid::Inline(b)) => a == b,
            (SVal::Str(a), Eid::Str(b)) => Arc::ptr_eq(a, b) || a == b,
            (_, Eid::Other(v)) => self.eq_value(v),
            _ => false,
        }
    }

    /// `Value`'s order tag: null, boolean, number, string, array, object.
    #[inline]
    /// Two texts, two numbers or two booleans: values of which one comes
    /// before the other.
    pub fn is_of_one_kind_with(&self, other: &SVal) -> bool {
        self.tag() == other.tag() && (1..=3).contains(&self.tag())
    }

    fn tag(&self) -> u8 {
        match self {
            SVal::Null => 0,
            SVal::Bool(_) => 1,
            SVal::Int(_) | SVal::Float(_) => 2,
            SVal::Uuid(_) | SVal::Inline(_) | SVal::Str(_) => 3,
            SVal::Json(v) => match **v {
                Value::Array(_) => 4,
                Value::Object(_) => 5,
                // Never built: `from_value` keeps scalars out of `Json`.
                _ => 6,
            },
        }
    }

    #[inline]
    fn as_f64(&self) -> Option<f64> {
        match self {
            SVal::Int(i) => Some(*i as f64),
            SVal::Float(f) => Some(f.0),
            _ => None,
        }
    }

    /// Equal as [`Value`]s are: `Int(3)` is `Float(3.0)`.
    pub fn eq_value(&self, other: &Value) -> bool {
        match (self, other) {
            (SVal::Null, Value::Null) => true,
            (SVal::Bool(a), Value::Bool(b)) => a == b,
            (SVal::Int(_) | SVal::Float(_), Value::Int(_) | Value::Float(_)) => {
                let b = match other {
                    Value::Int(i) => *i as f64,
                    Value::Float(f) => f.0,
                    _ => return false,
                };
                OrderedFloat(self.as_f64().unwrap_or(0.0)) == OrderedFloat(b)
            }
            (_, Value::String(s)) => self.str_eq(s),
            (SVal::Json(a), b) => **a == *b,
            _ => false,
        }
    }

    /// Equal with nothing glossed over, as [`strict_eq`] compares: `3` is not
    /// `3.0`.
    pub fn is_same(&self, other: &SVal) -> bool {
        match (self, other) {
            (SVal::Int(a), SVal::Int(b)) => a == b,
            (SVal::Float(a), SVal::Float(b)) => a.0.to_bits() == b.0.to_bits(),
            (SVal::Int(_), SVal::Float(_)) | (SVal::Float(_), SVal::Int(_)) => false,
            (SVal::Json(a), SVal::Json(b)) => Arc::ptr_eq(a, b) || strict_eq(a, b),
            _ => self == other,
        }
    }

    /// The order of the two string values' texts, byte by byte.
    fn cmp_str(&self, other: &SVal) -> Ordering {
        match (self, other) {
            (SVal::Uuid(a), SVal::Uuid(b)) => a.cmp(b),
            (SVal::Str(a), SVal::Str(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => self
                .with_str(|a| other.with_str(|b| a.as_bytes().cmp(b.as_bytes())))
                .flatten()
                .unwrap_or(Ordering::Equal),
        }
    }
}

impl PartialEq for SVal {
    fn eq(&self, other: &SVal) -> bool {
        match (self, other) {
            (SVal::Null, SVal::Null) => true,
            (SVal::Bool(a), SVal::Bool(b)) => a == b,
            (SVal::Int(_) | SVal::Float(_), SVal::Int(_) | SVal::Float(_)) => {
                OrderedFloat(self.as_f64().unwrap_or(0.0)) == OrderedFloat(other.as_f64().unwrap_or(0.0))
            }
            (SVal::Uuid(a), SVal::Uuid(b)) => a == b,
            (SVal::Inline(a), SVal::Inline(b)) => a == b,
            (SVal::Str(a), SVal::Str(b)) => Arc::ptr_eq(a, b) || a == b,
            (SVal::Json(a), SVal::Json(b)) => Arc::ptr_eq(a, b) || a == b,
            // A text has one form, so two string values of different forms differ.
            _ => false,
        }
    }
}

impl Eq for SVal {}

impl PartialOrd for SVal {
    fn partial_cmp(&self, other: &SVal) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SVal {
    fn cmp(&self, other: &SVal) -> Ordering {
        let (ta, tb) = (self.tag(), other.tag());
        if ta != tb {
            return ta.cmp(&tb);
        }
        match (self, other) {
            (SVal::Bool(a), SVal::Bool(b)) => a.cmp(b),
            (SVal::Json(a), SVal::Json(b)) => a.cmp(b),
            _ if ta == 2 => {
                OrderedFloat(self.as_f64().unwrap_or(0.0)).cmp(&OrderedFloat(other.as_f64().unwrap_or(0.0)))
            }
            _ if ta == 3 => self.cmp_str(other),
            _ => Ordering::Equal,
        }
    }
}

impl fmt::Debug for SVal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_value())
    }
}

/// A [`Value`] as JSON for a subscriber (the client's `core_value_to_json`).
pub fn value_to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::Value::from(*i),
        Value::Float(f) => serde_json::Number::from_f64(f.0)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::String(s) => serde_json::Value::String(s.clone()),
        Value::Array(arr) => serde_json::Value::Array(arr.iter().map(value_to_json).collect()),
        Value::Object(obj) => {
            let mut map = serde_json::Map::new();
            for (k, v) in obj {
                map.insert(k.clone(), value_to_json(v));
            }
            serde_json::Value::Object(map)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::val;

    #[test]
    fn a_value_is_24_bytes_and_an_id_is_24() {
        assert_eq!(std::mem::size_of::<SVal>(), 24);
        assert_eq!(std::mem::size_of::<Eid>(), 24);
    }

    #[test]
    fn only_the_canonical_lowercase_form_is_a_uuid() {
        let text = "0f8c6f34-3b12-4c12-bd50-b43e13350ffd";
        let uuid = Uuid::parse(text).expect("canonical");
        assert_eq!(uuid.to_string(), text);
        for not in [
            "0F8C6F34-3B12-4C12-BD50-B43E13350FFD",
            "0f8c6f343b124c12bd50b43e13350ffd",
            "0f8c6f34-3b12-4c12-bd50-b43e13350ff",
            "0f8c6f34-3b12-4c12-bd50-b43e13350ffdd",
            "0f8c6f34_3b12-4c12-bd50-b43e13350ffd",
            "0g8c6f34-3b12-4c12-bd50-b43e13350ffd",
            "",
        ] {
            assert!(Uuid::parse(not).is_none(), "{not}");
        }
    }

    #[test]
    fn uuids_order_as_their_texts_do() {
        let texts = [
            "00000000-0000-4000-8000-000000000000",
            "0f8c6f34-3b12-4c12-bd50-b43e13350ffd",
            "a0000000-0000-4000-8000-000000000000",
            "9fffffff-ffff-4fff-bfff-ffffffffffff",
        ];
        for a in texts {
            for b in texts {
                assert_eq!(
                    Uuid::parse(a).unwrap().cmp(&Uuid::parse(b).unwrap()),
                    a.as_bytes().cmp(b.as_bytes()),
                    "{a} {b}"
                );
            }
        }
    }

    #[test]
    fn a_text_has_one_form() {
        assert!(matches!(SVal::string("0f8c6f34-3b12-4c12-bd50-b43e13350ffd"), SVal::Uuid(_)));
        assert!(matches!(SVal::string("speaker-1"), SVal::Inline(_)));
        assert!(matches!(SVal::string("exactly twenty-two byt"), SVal::Inline(_)));
        assert!(matches!(SVal::string("twenty-three bytes long"), SVal::Str(_)));
        assert!(matches!(SVal::string(""), SVal::Inline(s) if s.as_str().is_empty()));
        // Not a boundary inside a character: a string is copied whole or not at all.
        assert!(matches!(SVal::string("ééééééééééé"), SVal::Inline(s) if s.as_bytes().len() == 22));
        // An id takes the same form its text takes as a value.
        for text in ["0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "user-1", "", "twenty-three bytes long"] {
            assert_eq!(Eid::of(text).to_sval(), SVal::string(text));
            assert_eq!(SVal::string(text).as_eid(), Some(Eid::of(text)));
            assert!(SVal::string(text).names(&Eid::of(text)));
        }
    }

    fn samples() -> Vec<Value> {
        vec![
            val!(null),
            val!(true),
            val!(false),
            val!(0_i64),
            val!(3_i64),
            Value::from(3.0_f64),
            Value::from(3.5_f64),
            val!(-7_i64),
            Value::from(f64::NAN),
            Value::from(-0.0_f64),
            val!(9007199254740993_i64),
            val!(9007199254740992_i64),
            val!(""),
            val!("a"),
            val!("speaker-1"),
            val!("exactly twenty-two byt"),
            val!("twenty-three bytes long"),
            val!("0f8c6f34-3b12-4c12-bd50-b43e13350ffd"),
            val!("0f8c6f34-3b12-4c12-bd50-b43e13350ffe"),
            val!("0f8c6f34"),
            val!("zzz"),
            val!([1_i64, 2_i64]),
            val!([1_i64, 3_i64]),
            val!({"a": 1_i64}),
            val!({"a": 2_i64, "b": null}),
        ]
    }

    #[test]
    fn equality_and_order_are_values() {
        let values = samples();
        for a in &values {
            for b in &values {
                let (sa, sb) = (SVal::from_value(a), SVal::from_value(b));
                assert_eq!(sa == sb, a == b, "eq {a} {b}");
                assert_eq!(sa.cmp(&sb), a.cmp(b), "cmp {a} {b}");
                assert_eq!(sa.eq_value(b), a == b, "eq_value {a} {b}");
            }
        }
    }

    #[test]
    fn a_value_survives_the_round_trip() {
        for v in samples() {
            let back = SVal::from_value(&v).to_value();
            assert_eq!(back, v);
            assert_eq!(format!("{back}"), format!("{v}"));
        }
    }

    #[test]
    fn ids_read_from_text_find_ids_kept() {
        use std::hash::BuildHasher;
        let build = hashbrown::DefaultHashBuilder::default();
        for text in ["0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "user-1", "", "an id of more than twenty-two bytes"] {
            let kept = Eid::of(text);
            let read = EidRef::of(text);
            assert_eq!(build.hash_one(&kept), build.hash_one(read));
            assert!(hashbrown::Equivalent::equivalent(&read, &kept));
        }
        assert!(!hashbrown::Equivalent::equivalent(&EidRef::of("user-1"), &Eid::of("user-2")));
    }

    #[test]
    fn ids_order_as_their_texts_do() {
        let texts = [
            "user-1",
            "user-2",
            "0f8c6f34-3b12-4c12-bd50-b43e13350ffd",
            "a",
            "",
            "zzzzzzzz-zzzz",
            "an id of more than twenty-two bytes",
        ];
        for a in texts {
            for b in texts {
                assert_eq!(Eid::of(a).cmp_text(&Eid::of(b)), a.as_bytes().cmp(b.as_bytes()), "{a} {b}");
            }
        }
    }
}
