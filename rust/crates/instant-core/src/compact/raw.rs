//! Triples as they arrive, before the store holds them: either [`Value`]s a
//! caller built, or slices of a frame's JSON text that nothing has copied yet.
//!
//! The store compares an arriving triple with the one it already holds
//! without building anything ([`RawV::is`]): for a result the server restates
//! whole, almost every triple is one it holds, so almost nothing is made.

use crate::value::{OrderedFloat, Value};

use super::val::SVal;

/// One triple of a result: entity, attribute, value, creation time.
#[derive(Clone, Copy)]
pub struct RawTriple<'a> {
    pub e: RawE<'a>,
    /// The attribute's id.
    pub a: &'a str,
    pub v: RawV<'a>,
    pub t: RawT<'a>,
}

#[derive(Clone, Copy)]
pub enum RawE<'a> {
    Str(&'a str),
    /// An id that is not a string.
    Value(&'a Value),
}

impl RawE<'_> {
    /// Whether the two name the same entity, by their text.
    #[inline]
    pub fn same(&self, other: &RawE<'_>) -> bool {
        match (self, other) {
            (RawE::Str(a), RawE::Str(b)) => a == b,
            (RawE::Value(a), RawE::Value(b)) => strict_eq(a, b),
            _ => false,
        }
    }
}

#[derive(Clone, Copy)]
pub enum RawV<'a> {
    /// One JSON value's text, as it stood in a frame.
    Json(&'a str),
    Value(&'a Value),
}

#[derive(Clone, Copy)]
pub enum RawT<'a> {
    /// The triple carries no time: one is made for it.
    None,
    Int(i64),
    Value(&'a Value),
}

/// A source of triples, in the order they arrived.
pub trait TripleSource {
    fn for_each<'s>(&'s self, f: impl FnMut(RawTriple<'s>));

    /// About how many triples `for_each` will give, when that is known
    /// without reading them; 0 when it is not. A store makes room by it.
    fn triples(&self) -> usize {
        0
    }
}

/// Triples a caller built: `[entity, attribute, value]` or
/// `[entity, attribute, value, created_at]`. Shorter ones are skipped, as is
/// one whose attribute is not a string.
impl TripleSource for [Vec<Value>] {
    fn triples(&self) -> usize {
        self.len()
    }

    fn for_each<'s>(&'s self, mut f: impl FnMut(RawTriple<'s>)) {
        for triple in self {
            if triple.len() < 3 {
                continue;
            }
            let Some(a) = triple[1].as_str() else { continue };
            f(RawTriple {
                e: match &triple[0] {
                    Value::String(s) => RawE::Str(s),
                    other => RawE::Value(other),
                },
                a,
                v: RawV::Value(&triple[2]),
                t: match triple.get(3) {
                    None => RawT::None,
                    Some(Value::Int(i)) => RawT::Int(*i),
                    Some(other) => RawT::Value(other),
                },
            });
        }
    }
}

impl TripleSource for Vec<Vec<Value>> {
    fn for_each<'s>(&'s self, f: impl FnMut(RawTriple<'s>)) {
        self.as_slice().for_each(f)
    }

    fn triples(&self) -> usize {
        self.len()
    }
}

impl RawV<'_> {
    /// Whether this is the value `held`, exactly: the same kind of number,
    /// the same text. (`3` is not `3.0` here, though the two compare equal
    /// as [`Value`]s: a store rebuilt from this triple would hold `3`.)
    #[inline]
    pub fn is(&self, held: &SVal) -> bool {
        match self {
            RawV::Value(v) => value_is(v, held),
            RawV::Json(text) => json_is(text, held),
        }
    }

    /// The value, built. `scratch` is working room, kept by the caller so
    /// that a string with escapes costs no allocation of its own.
    pub fn build(&self, scratch: &mut String) -> SVal {
        match self {
            RawV::Value(v) => SVal::from_value(v),
            RawV::Json(text) => json_build(text, scratch),
        }
    }
}

fn value_is(v: &Value, held: &SVal) -> bool {
    match (v, held) {
        (Value::Null, SVal::Null) => true,
        (Value::Bool(a), SVal::Bool(b)) => a == b,
        (Value::Int(a), SVal::Int(b)) => a == b,
        (Value::Float(a), SVal::Float(b)) => a.0.to_bits() == b.0.to_bits(),
        (Value::String(s), _) => held.str_eq(s),
        (Value::Array(_) | Value::Object(_), SVal::Json(h)) => strict_eq(v, h),
        _ => false,
    }
}

/// Equal with nothing glossed over: `3` is not `3.0`, `0.0` is not `-0.0`.
pub fn strict_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Int(x), Value::Int(y)) => x == y,
        (Value::Float(x), Value::Float(y)) => x.0.to_bits() == y.0.to_bits(),
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| strict_eq(p, q)),
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|((kp, p), (kq, q))| kp == kq && strict_eq(p, q))
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// JSON text
// ---------------------------------------------------------------------------

fn json_is(text: &str, held: &SVal) -> bool {
    let bytes = text.as_bytes();
    match bytes.first() {
        Some(b'"') => match held {
            SVal::Uuid(u) => {
                // A uuid's text has no escapes; the token is it between quotes.
                bytes.len() == 38 && bytes[1..37] == u.text()
            }
            SVal::Inline(_) | SVal::Str(_) => held.with_str(|h| json_string_is(text, h)).unwrap_or(false),
            _ => false,
        },
        Some(b'n') => matches!(held, SVal::Null),
        Some(b't') => matches!(held, SVal::Bool(true)),
        Some(b'f') => matches!(held, SVal::Bool(false)),
        Some(b'[' | b'{') => match held {
            SVal::Json(h) => json_value(text).is_some_and(|v| strict_eq(&v, h)),
            _ => false,
        },
        Some(_) => match (json_number(text), held) {
            (Some(Value::Int(a)), SVal::Int(b)) => a == *b,
            (Some(Value::Float(a)), SVal::Float(b)) => a.0.to_bits() == b.0.to_bits(),
            _ => false,
        },
        None => false,
    }
}

fn json_build(text: &str, scratch: &mut String) -> SVal {
    match text.as_bytes().first() {
        Some(b'"') => match json_string(text, scratch) {
            Some(s) => SVal::string(s),
            None => SVal::Null,
        },
        Some(b'n') => SVal::Null,
        Some(b't') => SVal::Bool(true),
        Some(b'f') => SVal::Bool(false),
        Some(b'[' | b'{') => json_value(text).map(|v| SVal::from_value(&v)).unwrap_or(SVal::Null),
        Some(_) => json_number(text).map(|v| SVal::from_value(&v)).unwrap_or(SVal::Null),
        None => SVal::Null,
    }
}

/// A JSON number as the client has always read one: an integer that fits in
/// `i64` is an integer, anything else is a float.
pub fn json_number(text: &str) -> Option<Value> {
    let b = text.as_bytes();
    let digits = if b.first() == Some(&b'-') { &b[1..] } else { b };
    // At most 18 digits is always inside i64. `-0` is left to the parser,
    // which reads it as the float it is.
    if !digits.is_empty() && digits.len() <= 18 && digits.iter().all(u8::is_ascii_digit) && text != "-0" {
        return text.parse::<i64>().ok().map(Value::Int);
    }
    let number: serde_json::Number = serde_json::from_str(text).ok()?;
    match number.as_i64() {
        Some(i) => Some(Value::Int(i)),
        None => number.as_f64().map(|f| Value::Float(OrderedFloat(f))),
    }
}

/// Any JSON text as a [`Value`], numbers read as [`json_number`] reads them.
pub fn json_value(text: &str) -> Option<Value> {
    serde_json::from_str::<serde_json::Value>(text).ok().map(from_json)
}

/// A parsed JSON value as a [`Value`], numbers as [`json_number`].
pub fn from_json(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => n.as_f64().map(|f| Value::Float(OrderedFloat(f))).unwrap_or(Value::Null),
        },
        serde_json::Value::String(s) => Value::String(s),
        serde_json::Value::Array(arr) => Value::Array(arr.into_iter().map(from_json).collect()),
        serde_json::Value::Object(obj) => Value::Object(obj.into_iter().map(|(k, v)| (k, from_json(v))).collect()),
    }
}

/// The text of a JSON string token (quotes included). Borrowed from the
/// token when it has no escapes, else written to `scratch`. `None` when the
/// token is not a well-formed string.
pub fn json_string<'a>(token: &'a str, scratch: &'a mut String) -> Option<&'a str> {
    let inner = token.strip_prefix('"')?.strip_suffix('"')?;
    if !inner.as_bytes().contains(&b'\\') {
        return Some(inner);
    }
    scratch.clear();
    let mut walker = Unescape::new(inner);
    while let Some(piece) = walker.next_piece() {
        match piece? {
            Piece::Text(s) => scratch.push_str(s),
            Piece::Char(c) => scratch.push(c),
        }
    }
    Some(scratch.as_str())
}

/// Whether a JSON string token (quotes included) spells exactly `held`,
/// reading its escapes as it goes and building nothing.
pub fn json_string_is(token: &str, held: &str) -> bool {
    let Some(inner) = token.strip_prefix('"').and_then(|t| t.strip_suffix('"')) else {
        return false;
    };
    // The unescaped text is never longer than the token's.
    if inner.len() < held.len() {
        return false;
    }
    if !inner.as_bytes().contains(&b'\\') {
        return inner == held;
    }
    let mut rest = held.as_bytes();
    let mut walker = Unescape::new(inner);
    while let Some(piece) = walker.next_piece() {
        let Some(piece) = piece else { return false };
        let mut utf8 = [0u8; 4];
        let bytes = match piece {
            Piece::Text(s) => s.as_bytes(),
            Piece::Char(c) => c.encode_utf8(&mut utf8).as_bytes(),
        };
        if rest.len() < bytes.len() || rest[..bytes.len()] != *bytes {
            return false;
        }
        rest = &rest[bytes.len()..];
    }
    rest.is_empty()
}

enum Piece<'a> {
    /// A stretch with no escape in it.
    Text(&'a str),
    /// One escape, read.
    Char(char),
}

/// Walks the inside of a JSON string, one unescaped stretch or one escape at
/// a time.
struct Unescape<'a> {
    rest: &'a str,
}

impl<'a> Unescape<'a> {
    fn new(inner: &'a str) -> Self {
        Unescape { rest: inner }
    }

    /// The next piece; `Some(None)` when an escape is malformed.
    fn next_piece(&mut self) -> Option<Option<Piece<'a>>> {
        if self.rest.is_empty() {
            return None;
        }
        let bytes = self.rest.as_bytes();
        if bytes[0] != b'\\' {
            let end = bytes.iter().position(|b| *b == b'\\').unwrap_or(bytes.len());
            // A backslash is ASCII, so `end` is a character boundary.
            let (text, rest) = self.rest.split_at(end);
            self.rest = rest;
            return Some(Some(Piece::Text(text)));
        }
        let Some(&kind) = bytes.get(1) else { return Some(None) };
        let simple = match kind {
            b'"' => Some('"'),
            b'\\' => Some('\\'),
            b'/' => Some('/'),
            b'b' => Some('\u{0008}'),
            b'f' => Some('\u{000C}'),
            b'n' => Some('\n'),
            b'r' => Some('\r'),
            b't' => Some('\t'),
            _ => None,
        };
        if let Some(c) = simple {
            self.rest = &self.rest[2..];
            return Some(Some(Piece::Char(c)));
        }
        if kind != b'u' {
            return Some(None);
        }
        let Some(first) = hex4(bytes.get(2..6)) else { return Some(None) };
        let mut used = 6;
        let code = if (0xD800..0xDC00).contains(&first) {
            // A high surrogate: the low one follows as its own escape.
            if bytes.get(6) != Some(&b'\\') || bytes.get(7) != Some(&b'u') {
                return Some(None);
            }
            let Some(second) = hex4(bytes.get(8..12)) else { return Some(None) };
            if !(0xDC00..0xE000).contains(&second) {
                return Some(None);
            }
            used = 12;
            0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
        } else {
            first
        };
        let Some(c) = char::from_u32(code) else { return Some(None) };
        self.rest = &self.rest[used..];
        Some(Some(Piece::Char(c)))
    }
}

fn hex4(digits: Option<&[u8]>) -> Option<u32> {
    let digits = digits?;
    let mut value = 0u32;
    for d in digits {
        value = (value << 4) | (*d as char).to_digit(16)?;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Texts that exercise every escape and both lengths of string.
    fn texts() -> Vec<String> {
        vec![
            "".into(),
            "plain".into(),
            "speaker-1".into(),
            "0f8c6f34-3b12-4c12-bd50-b43e13350ffd".into(),
            "a \"quoted\" word and a back\\slash".into(),
            "[{\"w\":\"hello\",\"s\":0,\"e\":120},{\"w\":\"world\",\"s\":130,\"e\":260}]".into(),
            "tab\there, newline\nthere, return\r, bell\u{0008}, feed\u{000C}, slash/".into(),
            "snowman \u{2603}, astral \u{1F600}, nul \u{0000}, é".into(),
            "a long line of plain text that is well over twenty-two bytes".into(),
        ]
    }

    #[test]
    fn a_string_token_reads_as_serde_json_reads_it() {
        for text in texts() {
            let token = serde_json::to_string(&text).unwrap();
            let mut scratch = String::new();
            assert_eq!(json_string(&token, &mut scratch), Some(text.as_str()), "{token}");
            assert!(json_string_is(&token, &text), "{token}");
            assert!(!json_string_is(&token, &format!("{text}x")), "{token}");
            if !text.is_empty() {
                assert!(!json_string_is(&token, &text[..text.len() - text.chars().last().unwrap().len_utf8()]));
            }
        }
    }

    #[test]
    fn every_escape_form_is_read() {
        // serde_json writes few escapes itself; a server may write any.
        let token = r#""A\/é😀\b\f\n\r\t\"\\""#;
        let expected: String = serde_json::from_str(token).unwrap();
        let mut scratch = String::new();
        assert_eq!(json_string(token, &mut scratch), Some(expected.as_str()));
        assert!(json_string_is(token, &expected));
    }

    #[test]
    fn a_malformed_escape_matches_nothing() {
        let mut scratch = String::new();
        for token in [r#""\x""#, r#""\u12""#, r#""\ud83d""#, r#""\ud83dA""#, r#""\""#, "no quotes"] {
            assert_eq!(json_string(token, &mut scratch), None, "{token}");
            assert!(!json_string_is(token, ""), "{token}");
        }
    }

    #[test]
    fn numbers_read_as_the_client_reads_them() {
        for (text, expected) in [
            ("0", Value::Int(0)),
            ("-7", Value::Int(-7)),
            ("1797438127044", Value::Int(1797438127044)),
            ("9223372036854775807", Value::Int(i64::MAX)),
            ("-9223372036854775808", Value::Int(i64::MIN)),
            ("9223372036854775808", Value::Float(OrderedFloat(9223372036854775808.0))),
            ("18446744073709551615", Value::Float(OrderedFloat(18446744073709551615.0))),
            ("3.0", Value::Float(OrderedFloat(3.0))),
            ("3.5", Value::Float(OrderedFloat(3.5))),
            ("1e3", Value::Float(OrderedFloat(1000.0))),
            ("-0.0", Value::Float(OrderedFloat(-0.0))),
            ("-0", Value::Float(OrderedFloat(-0.0))),
        ] {
            let got = json_number(text).unwrap();
            assert!(strict_eq(&got, &expected), "{text}: {got} is not {expected}");
            // The same as parsing the frame to a tree and converting it.
            let tree: serde_json::Value = serde_json::from_str(text).unwrap();
            assert!(strict_eq(&from_json(tree), &expected), "{text} by tree");
        }
    }

    #[test]
    fn a_json_value_is_itself_and_no_other() {
        let cases = [
            ("\"speaker-1\"", "\"speaker-2\""),
            ("\"0f8c6f34-3b12-4c12-bd50-b43e13350ffd\"", "\"0f8c6f34-3b12-4c12-bd50-b43e13350ffe\""),
            ("3", "3.0"),
            ("3.5", "3.25"),
            ("true", "false"),
            ("null", "0"),
            ("[1,2]", "[1,2.0]"),
            ("{\"a\":1}", "{\"a\":2}"),
            ("\"a long line of plain text that is well over twenty-two bytes\"", "\"a long line of plain text that is well over twenty-two bytez\""),
            ("\"with \\\"escapes\\\" that run past twenty-two bytes\"", "\"with \\\"escapes\\\" that run past twenty-two bytez\""),
        ];
        let mut scratch = String::new();
        for (a, b) in cases {
            let (held_a, held_b) = (RawV::Json(a).build(&mut scratch), RawV::Json(b).build(&mut scratch));
            assert!(RawV::Json(a).is(&held_a), "{a}");
            assert!(RawV::Json(b).is(&held_b), "{b}");
            assert!(!RawV::Json(a).is(&held_b), "{a} vs {b}");
            assert!(!RawV::Json(b).is(&held_a), "{b} vs {a}");
            // The built value is what the frame's tree would convert to.
            let tree = json_value(a).unwrap();
            assert!(RawV::Value(&tree).is(&held_a), "{a} by tree");
            assert_eq!(held_a.to_value(), tree);
        }
    }
}
