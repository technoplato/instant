//! ┌─────────────────────────────────────────────────────┐
//! │  VALUE                                              │
//! │  Core JSON-like enum with total ordering & hashing  │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  Value                                              │
//! │  ├── Null                                           │
//! │  ├── Bool(bool)                                     │
//! │  ├── Int(i64)          ─┐                           │
//! │  ├── Float(OrderedFloat) ├─ numeric cross-compare   │
//! │  ├── String(String)      │  Int(3) == Float(3.0)    │
//! │  ├── Array(Vec<Value>) ─┘                           │
//! │  └── Object(BTreeMap<String, Value>)                │
//! │                                                     │
//! │  OrderedFloat: NaN==NaN, +0==-0, total Ord          │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: serde_json::Value cannot be hashed or totally │
//! │  ordered, but triple-store indexes (HashMap keys)   │
//! │  require both Hash + Eq + Ord. This type fills that │
//! │  gap while staying JSON-compatible via serde.        │
//! │                                                     │
//! │  ALTERNATIVES: ordered-float crate (adds dep for    │
//! │  one wrapper); keeping serde_json::Value and using  │
//! │  BTreeMap everywhere (loses HashMap performance).   │
//! │                                                     │
//! │  TESTED BY: value::tests (inline), plus transitive  │
//! │  coverage from every module that uses val!()        │
//! │  EDGE CASES: NaN equality, +0/-0 hashing, Int/Float│
//! │  cross-type Eq+Hash coherence                       │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow -- src/value.rs│
//! └─────────────────────────────────────────────────────┘
//!
//! Core value type used throughout the InstantDB Rust SDK.
//!
//! [`Value`] is a JSON-like enum (Null, Bool, Int, Float, String, Array,
//! Object) that supports total ordering and hashing -- unlike
//! `serde_json::Value` -- so it can be used as a HashMap key in indexes.
//!
//! Also provides the [`val!`](crate::val) macro for concise literal construction.

use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::cmp::Ordering;
use serde::{Deserialize, Serialize, Deserializer, Serializer};
use serde::de::{self, Visitor, MapAccess, SeqAccess};

// ---------------------------------------------------------------------------
// OrderedFloat
// ---------------------------------------------------------------------------

/// Wrapper around f64 that provides total ordering and hashing.
/// NaN == NaN, and ordering: NaN < -inf < ... < inf
#[derive(Clone, Copy, Debug)]
pub struct OrderedFloat(pub f64);

impl OrderedFloat {
    #[inline]
    fn canonical_bits(self) -> u64 {
        let v = self.0;
        if v.is_nan() {
            // Collapse all NaN bit-patterns to a single canonical value.
            0x7FF8_0000_0000_0000u64
        } else if v == 0.0 {
            // +0.0 and -0.0 should compare equal; pick +0.0 bits.
            0u64
        } else {
            v.to_bits()
        }
    }
}

impl PartialEq for OrderedFloat {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_bits() == other.canonical_bits()
    }
}

impl Eq for OrderedFloat {}

impl Hash for OrderedFloat {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_bits().hash(state);
    }
}

impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> Ordering {
        let a = self.0;
        let b = other.0;
        match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
        }
    }
}

impl fmt::Display for OrderedFloat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

// ---------------------------------------------------------------------------
// Value
// ---------------------------------------------------------------------------

/// The core value type - a JSON-like enum that can be hashed, compared,
/// and ordered deterministically.
#[derive(Clone, Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat),
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}

// ---------------------------------------------------------------------------
// Type-tag ordering (used for cross-variant comparison)
// ---------------------------------------------------------------------------

impl Value {
    /// Returns a discriminant for ordering across variants.
    /// Null(0) < Bool(1) < Numeric(2) < String(3) < Array(4) < Object(5)
    fn type_tag(&self) -> u8 {
        match self {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int(_) | Value::Float(_) => 2, // numerics share a tag
            Value::String(_) => 3,
            Value::Array(_) => 4,
            Value::Object(_) => 5,
        }
    }

    /// Two texts, two numbers or two booleans: values of which one comes
    /// before the other.
    pub(crate) fn is_of_one_kind_with(&self, other: &Value) -> bool {
        self.type_tag() == other.type_tag() && (1..=3).contains(&self.type_tag())
    }

    /// Convert a numeric Value to f64 for cross-type numeric comparison.
    fn as_f64_for_cmp(&self) -> Option<f64> {
        match self {
            Value::Int(i) => Some(*i as f64),
            Value::Float(f) => Some(f.0),
            _ => None,
        }
    }

    /// Normalize a numeric value for hashing so that Int(3) and Float(3.0) hash equally.
    fn numeric_hash_bits(&self) -> Option<u64> {
        match self {
            Value::Int(i) => {
                let f = *i as f64;
                Some(OrderedFloat(f).canonical_bits())
            }
            Value::Float(f) => Some(f.canonical_bits()),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// PartialEq / Eq
// ---------------------------------------------------------------------------

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Array(a), Value::Array(b)) => a == b,
            (Value::Object(a), Value::Object(b)) => a == b,
            // Numeric cross-type comparison: Int(3) == Float(3.0)
            (a, b) if a.type_tag() == 2 && b.type_tag() == 2 => {
                OrderedFloat(a.as_f64_for_cmp().unwrap())
                    == OrderedFloat(b.as_f64_for_cmp().unwrap())
            }
            _ => false,
        }
    }
}

impl Eq for Value {}

// ---------------------------------------------------------------------------
// Hash  (must agree with Eq: Int(3) and Float(3.0) must hash the same)
// ---------------------------------------------------------------------------

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.type_tag().hash(state);
        match self {
            Value::Null => {}
            Value::Bool(b) => b.hash(state),
            Value::Int(_) | Value::Float(_) => {
                self.numeric_hash_bits().unwrap().hash(state);
            }
            Value::String(s) => s.hash(state),
            Value::Array(arr) => {
                arr.len().hash(state);
                for v in arr {
                    v.hash(state);
                }
            }
            Value::Object(map) => {
                map.len().hash(state);
                for (k, v) in map {
                    k.hash(state);
                    v.hash(state);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// PartialOrd / Ord
// ---------------------------------------------------------------------------

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        let tag_a = self.type_tag();
        let tag_b = other.type_tag();
        if tag_a != tag_b {
            return tag_a.cmp(&tag_b);
        }
        match (self, other) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            // Both are numeric (tag == 2)
            (a, b) if tag_a == 2 => {
                let fa = OrderedFloat(a.as_f64_for_cmp().unwrap());
                let fb = OrderedFloat(b.as_f64_for_cmp().unwrap());
                fa.cmp(&fb)
            }
            (Value::String(a), Value::String(b)) => a.cmp(b),
            (Value::Array(a), Value::Array(b)) => a.cmp(b),
            (Value::Object(a), Value::Object(b)) => {
                // Lexicographic by (key, value) pairs
                let mut ai = a.iter();
                let mut bi = b.iter();
                loop {
                    match (ai.next(), bi.next()) {
                        (None, None) => return Ordering::Equal,
                        (None, Some(_)) => return Ordering::Less,
                        (Some(_), None) => return Ordering::Greater,
                        (Some((ak, av)), Some((bk, bv))) => {
                            match ak.cmp(bk) {
                                Ordering::Equal => {}
                                ord => return ord,
                            }
                            match av.cmp(bv) {
                                Ordering::Equal => {}
                                ord => return ord,
                            }
                        }
                    }
                }
            }
            _ => Ordering::Equal,
        }
    }
}

// ---------------------------------------------------------------------------
// Display
// ---------------------------------------------------------------------------

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => write!(f, "null"),
            Value::Bool(b) => write!(f, "{}", b),
            Value::Int(i) => write!(f, "{}", i),
            Value::Float(n) => {
                if n.0.fract() == 0.0 && n.0.is_finite() {
                    write!(f, "{:.1}", n.0)
                } else {
                    write!(f, "{}", n.0)
                }
            }
            Value::String(s) => write!(f, "\"{}\"", s),
            Value::Array(arr) => {
                write!(f, "[")?;
                for (i, v) in arr.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", v)?;
                }
                write!(f, "]")
            }
            Value::Object(map) => {
                write!(f, "{{")?;
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "\"{}\": {}", k, v)?;
                }
                write!(f, "}}")
            }
        }
    }
}

// ---------------------------------------------------------------------------
// From impls
// ---------------------------------------------------------------------------

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Value::Bool(b)
    }
}

impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Value::Int(i)
    }
}

impl From<i32> for Value {
    fn from(i: i32) -> Self {
        Value::Int(i as i64)
    }
}

impl From<u64> for Value {
    fn from(i: u64) -> Self {
        Value::Int(i as i64)
    }
}

impl From<u32> for Value {
    fn from(i: u32) -> Self {
        Value::Int(i as i64)
    }
}

impl From<usize> for Value {
    fn from(i: usize) -> Self {
        Value::Int(i as i64)
    }
}

impl From<f64> for Value {
    fn from(f: f64) -> Self {
        Value::Float(OrderedFloat(f))
    }
}

impl From<f32> for Value {
    fn from(f: f32) -> Self {
        Value::Float(OrderedFloat(f as f64))
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::String(s.to_string())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::String(s)
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Value::Array(v)
    }
}

impl From<BTreeMap<String, Value>> for Value {
    fn from(m: BTreeMap<String, Value>) -> Self {
        Value::Object(m)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Value::Null,
        }
    }
}

// ---------------------------------------------------------------------------
// Accessor / query helpers
// ---------------------------------------------------------------------------

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn is_bool(&self) -> bool {
        matches!(self, Value::Bool(_))
    }

    pub fn is_number(&self) -> bool {
        matches!(self, Value::Int(_) | Value::Float(_))
    }

    pub fn is_string(&self) -> bool {
        matches!(self, Value::String(_))
    }

    pub fn is_array(&self) -> bool {
        matches!(self, Value::Array(_))
    }

    pub fn is_object(&self) -> bool {
        matches!(self, Value::Object(_))
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            Value::Float(f) if f.0.fract() == 0.0 && f.0.is_finite() => Some(f.0 as i64),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Int(i) => Some(*i as f64),
            Value::Float(f) => Some(f.0),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(a) => Some(a),
            _ => None,
        }
    }

    pub fn as_array_mut(&mut self) -> Option<&mut Vec<Value>> {
        match self {
            Value::Array(a) => Some(a),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Value::Object(m) => Some(m),
            _ => None,
        }
    }

    pub fn as_object_mut(&mut self) -> Option<&mut BTreeMap<String, Value>> {
        match self {
            Value::Object(m) => Some(m),
            _ => None,
        }
    }

    /// Lookup a key on an Object value.  Returns None for non-objects or missing keys.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_object().and_then(|m| m.get(key))
    }

    /// Index into an Array value.
    pub fn get_index(&self, idx: usize) -> Option<&Value> {
        self.as_array().and_then(|a| a.get(idx))
    }

    /// Convert from a serde_json::Value to our Value type.
    pub fn from_json(json: &serde_json::Value) -> Value {
        match json {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(b) => Value::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Value::Int(i)
                } else {
                    Value::Float(OrderedFloat(n.as_f64().unwrap_or(0.0)))
                }
            }
            serde_json::Value::String(s) => Value::String(s.clone()),
            serde_json::Value::Array(arr) => {
                Value::Array(arr.iter().map(Value::from_json).collect())
            }
            serde_json::Value::Object(map) => {
                let btree: BTreeMap<String, Value> = map
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::from_json(v)))
                    .collect();
                Value::Object(btree)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Serde: Serialize
// ---------------------------------------------------------------------------

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Value::Null => serializer.serialize_none(),
            Value::Bool(b) => serializer.serialize_bool(*b),
            Value::Int(i) => serializer.serialize_i64(*i),
            Value::Float(f) => serializer.serialize_f64(f.0),
            Value::String(s) => serializer.serialize_str(s),
            Value::Array(arr) => {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(arr.len()))?;
                for v in arr {
                    seq.serialize_element(v)?;
                }
                seq.end()
            }
            Value::Object(map) => {
                use serde::ser::SerializeMap;
                let mut m = serializer.serialize_map(Some(map.len()))?;
                for (k, v) in map {
                    m.serialize_entry(k, v)?;
                }
                m.end()
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Serde: Deserialize
// ---------------------------------------------------------------------------

struct ValueVisitor;

impl<'de> Visitor<'de> for ValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON-compatible value")
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Int(v))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Int(v as i64))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        // If the float is actually an integer (no fractional part), store as Int.
        if v.fract() == 0.0 && v.is_finite() && v >= i64::MIN as f64 && v <= i64::MAX as f64 {
            Ok(Value::Int(v as i64))
        } else {
            Ok(Value::Float(OrderedFloat(v)))
        }
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_string()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_none<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut vec = Vec::new();
        while let Some(elem) = seq.next_element()? {
            vec.push(elem);
        }
        Ok(Value::Array(vec))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut btree = BTreeMap::new();
        while let Some((key, value)) = map.next_entry()? {
            btree.insert(key, value);
        }
        Ok(Value::Object(btree))
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ValueVisitor)
    }
}

// ---------------------------------------------------------------------------
// Conversion to/from serde_json::Value
// ---------------------------------------------------------------------------

impl From<serde_json::Value> for Value {
    fn from(jv: serde_json::Value) -> Self {
        match jv {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(b) => Value::Bool(b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Value::Int(i)
                } else if let Some(u) = n.as_u64() {
                    Value::Int(u as i64)
                } else if let Some(f) = n.as_f64() {
                    Value::Float(OrderedFloat(f))
                } else {
                    Value::Null
                }
            }
            serde_json::Value::String(s) => Value::String(s),
            serde_json::Value::Array(arr) => {
                Value::Array(arr.into_iter().map(Value::from).collect())
            }
            serde_json::Value::Object(map) => {
                let btree: BTreeMap<String, Value> = map
                    .into_iter()
                    .map(|(k, v)| (k, Value::from(v)))
                    .collect();
                Value::Object(btree)
            }
        }
    }
}

impl From<Value> for serde_json::Value {
    fn from(v: Value) -> Self {
        match v {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => serde_json::Value::Bool(b),
            Value::Int(i) => serde_json::json!(i),
            Value::Float(f) => {
                serde_json::Number::from_f64(f.0)
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            }
            Value::String(s) => serde_json::Value::String(s),
            Value::Array(arr) => {
                serde_json::Value::Array(arr.into_iter().map(serde_json::Value::from).collect())
            }
            Value::Object(map) => {
                let obj: serde_json::Map<String, serde_json::Value> = map
                    .into_iter()
                    .map(|(k, v)| (k, serde_json::Value::from(v)))
                    .collect();
                serde_json::Value::Object(obj)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// val! macro
// ---------------------------------------------------------------------------

/// Construct a `Value` using JSON-like syntax.
///
/// ```
/// use instant_core::val;
/// use instant_core::value::Value;
///
/// let v = val!({
///     "name": "Alice",
///     "age": 30,
///     "scores": [1, 2, 3]
/// });
/// ```
#[macro_export]
macro_rules! val {
    (null) => {
        $crate::value::Value::Null
    };
    (true) => {
        $crate::value::Value::Bool(true)
    };
    (false) => {
        $crate::value::Value::Bool(false)
    };
    ([]) => {
        $crate::value::Value::Array(::std::vec::Vec::new())
    };
    ([ $($elem:tt),* $(,)? ]) => {
        $crate::value::Value::Array(::std::vec![ $( val!($elem) ),* ])
    };
    ({}) => {
        $crate::value::Value::Object(::std::collections::BTreeMap::new())
    };
    ({ $( $key:tt : $val:tt ),* $(,)? }) => {{
        let mut map = ::std::collections::BTreeMap::new();
        $( map.insert(String::from($key), val!($val)); )*
        $crate::value::Value::Object(map)
    }};
    ($other:expr) => {
        $crate::value::Value::from($other)
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_float_nan_eq() {
        let a = OrderedFloat(f64::NAN);
        let b = OrderedFloat(f64::NAN);
        assert_eq!(a, b);
    }

    #[test]
    fn ordered_float_nan_less_than_everything() {
        assert!(OrderedFloat(f64::NAN) < OrderedFloat(f64::NEG_INFINITY));
        assert!(OrderedFloat(f64::NAN) < OrderedFloat(0.0));
    }

    #[test]
    fn ordered_float_zero_equality() {
        assert_eq!(OrderedFloat(0.0), OrderedFloat(-0.0));
    }

    #[test]
    fn value_int_float_equality() {
        assert_eq!(Value::Int(3), Value::Float(OrderedFloat(3.0)));
        assert_eq!(Value::Float(OrderedFloat(3.0)), Value::Int(3));
    }

    #[test]
    fn value_int_float_hash_equality() {
        use std::collections::hash_map::DefaultHasher;
        fn compute_hash(v: &Value) -> u64 {
            let mut h = DefaultHasher::new();
            v.hash(&mut h);
            h.finish()
        }
        assert_eq!(
            compute_hash(&Value::Int(3)),
            compute_hash(&Value::Float(OrderedFloat(3.0)))
        );
    }

    #[test]
    fn value_ordering_across_types() {
        assert!(Value::Null < Value::Bool(false));
        assert!(Value::Bool(true) < Value::Int(0));
        assert!(Value::Int(0) < Value::String("".into()));
        assert!(Value::String("".into()) < Value::Array(vec![]));
        assert!(Value::Array(vec![]) < Value::Object(BTreeMap::new()));
    }

    #[test]
    fn value_serde_roundtrip() {
        let v = val!({
            "name": "Alice",
            "age": 30,
            "active": true,
            "score": 95.5,
            "tags": ["a", "b"],
            "meta": null
        });
        let json_str = serde_json::to_string(&v).unwrap();
        let parsed: Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(v, parsed);
    }

    #[test]
    fn val_macro_primitives() {
        assert_eq!(val!(null), Value::Null);
        assert_eq!(val!(true), Value::Bool(true));
        assert_eq!(val!(false), Value::Bool(false));
        assert_eq!(val!(42_i64), Value::Int(42));
        assert_eq!(val!("hello"), Value::String("hello".into()));
    }

    #[test]
    fn val_macro_array() {
        let v = val!([1_i64, 2_i64, 3_i64]);
        assert_eq!(v, Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)]));
    }

    #[test]
    fn value_display() {
        assert_eq!(format!("{}", Value::Null), "null");
        assert_eq!(format!("{}", Value::Bool(true)), "true");
        assert_eq!(format!("{}", Value::Int(42)), "42");
        assert_eq!(format!("{}", Value::String("hi".into())), "\"hi\"");
    }

    #[test]
    fn value_accessors() {
        let v = val!({
            "name": "Bob",
            "age": 25_i64
        });
        assert_eq!(v.get("name").and_then(|v| v.as_str()), Some("Bob"));
        assert_eq!(v.get("age").and_then(|v| v.as_i64()), Some(25));
        assert!(v.is_object());
        assert!(!v.is_null());
    }

    #[test]
    fn from_serde_json_value() {
        let jv: serde_json::Value = serde_json::json!({
            "x": 1,
            "y": 2.5,
            "z": [true, null, "hi"]
        });
        let v = Value::from(jv);
        assert_eq!(v.get("x").and_then(|v| v.as_i64()), Some(1));
        assert!(v.get("y").unwrap().is_number());
        assert!(v.get("z").unwrap().is_array());
    }
}
