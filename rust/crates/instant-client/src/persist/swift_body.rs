//! Reading a write as the Swift client stored it, and writing it as the
//! steps that client would have sent.
//!
//! ```text
//!   body (text, or 0x01 ++ length ++ DEFLATE)
//!     └─ {"transaction":{"operations":[{"insert":{"_0":{..}}}, ..]}, "failure":{..}}
//!          └─ lower ──▶ [["add-triple", entity, "notes/title", "hello", {"mode":"create"}], ..]
//! ```
//!
//! Two things are kept exactly as they were written. A number is carried as
//! its digits, never through a float: `0.008567385895756813` leaves as those
//! characters. And an attribute keeps the name the Swift client gave it
//! (`notes/title`): that client learns the server's ids when it connects and
//! does not store them, so the name is resolved when this client has a
//! catalog (`crate::named_attrs`), as the Swift client resolved it on every
//! send.
//!
//! A body this cannot read in full is an error, never a guess: its caller
//! keeps the write whole and holds it aside.

use super::inflate::inflate;
use super::Slot;
use std::collections::{HashMap, HashSet};

/// Why a body could not be read.
pub(crate) type Why = String;

// ---------------------------------------------------------------------------
// JSON, with numbers left as text
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Json<'a> {
    Null,
    Bool(bool),
    /// The digits as written.
    Number(&'a str),
    String(String),
    Array(Vec<Json<'a>>),
    /// The members in the order written.
    Object(Vec<(String, Json<'a>)>),
}

/// How deep a value may nest. A body is a few levels; this only stops a
/// damaged one from using the whole stack.
const DEEPEST: usize = 200;

struct Reader<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Reader<'a> {
    fn bytes(&self) -> &'a [u8] {
        self.text.as_bytes()
    }

    fn skip_space(&mut self) {
        while let Some(b' ' | b'\n' | b'\r' | b'\t') = self.bytes().get(self.at) {
            self.at += 1;
        }
    }

    fn fail<T>(&self, what: &str) -> Result<T, Why> {
        Err(format!("{what} at byte {} of the body", self.at))
    }

    fn word(&mut self, word: &str, value: Json<'a>) -> Result<Json<'a>, Why> {
        if self.text[self.at..].starts_with(word) {
            self.at += word.len();
            Ok(value)
        } else {
            self.fail("not JSON")
        }
    }

    fn value(&mut self, depth: usize) -> Result<Json<'a>, Why> {
        if depth > DEEPEST {
            return self.fail("nested too deep");
        }
        self.skip_space();
        match self.bytes().get(self.at) {
            Some(b'n') => self.word("null", Json::Null),
            Some(b't') => self.word("true", Json::Bool(true)),
            Some(b'f') => self.word("false", Json::Bool(false)),
            Some(b'"') => Ok(Json::String(self.string()?)),
            Some(b'[') => {
                self.at += 1;
                let mut items = Vec::new();
                self.skip_space();
                if self.bytes().get(self.at) == Some(&b']') {
                    self.at += 1;
                    return Ok(Json::Array(items));
                }
                loop {
                    items.push(self.value(depth + 1)?);
                    self.skip_space();
                    match self.bytes().get(self.at) {
                        Some(b',') => self.at += 1,
                        Some(b']') => {
                            self.at += 1;
                            return Ok(Json::Array(items));
                        }
                        _ => return self.fail("an array that does not end"),
                    }
                }
            }
            Some(b'{') => {
                self.at += 1;
                let mut members = Vec::new();
                self.skip_space();
                if self.bytes().get(self.at) == Some(&b'}') {
                    self.at += 1;
                    return Ok(Json::Object(members));
                }
                loop {
                    self.skip_space();
                    if self.bytes().get(self.at) != Some(&b'"') {
                        return self.fail("an object member with no name");
                    }
                    let name = self.string()?;
                    self.skip_space();
                    if self.bytes().get(self.at) != Some(&b':') {
                        return self.fail("an object member with no value");
                    }
                    self.at += 1;
                    members.push((name, self.value(depth + 1)?));
                    self.skip_space();
                    match self.bytes().get(self.at) {
                        Some(b',') => self.at += 1,
                        Some(b'}') => {
                            self.at += 1;
                            return Ok(Json::Object(members));
                        }
                        _ => return self.fail("an object that does not end"),
                    }
                }
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.at;
                while let Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9') =
                    self.bytes().get(self.at)
                {
                    self.at += 1;
                }
                let digits = &self.text[start..self.at];
                // Rust's own reading of a number is the test of whether it is one.
                if digits.parse::<f64>().is_err() {
                    self.at = start;
                    return self.fail("not a number");
                }
                Ok(Json::Number(digits))
            }
            _ => self.fail("not JSON"),
        }
    }

    fn hex4(&mut self) -> Result<u32, Why> {
        let digits = self.text.get(self.at..self.at + 4);
        match digits.and_then(|d| u32::from_str_radix(d, 16).ok()) {
            Some(unit) => {
                self.at += 4;
                Ok(unit)
            }
            None => self.fail("a \\u escape that is not four hex digits"),
        }
    }

    /// The string that starts at the quote under the cursor.
    fn string(&mut self) -> Result<String, Why> {
        self.at += 1;
        let mut out = String::new();
        loop {
            let start = self.at;
            while !matches!(self.bytes().get(self.at), Some(b'"' | b'\\') | None) {
                self.at += 1;
            }
            // Both stops are ASCII, so this is a whole number of characters.
            out.push_str(&self.text[start..self.at]);
            match self.bytes().get(self.at) {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.at += 1;
                    let escape = self.bytes().get(self.at).copied();
                    self.at += 1;
                    match escape {
                        Some(b'"') => out.push('"'),
                        Some(b'\\') => out.push('\\'),
                        Some(b'/') => out.push('/'),
                        Some(b'b') => out.push('\u{08}'),
                        Some(b'f') => out.push('\u{0c}'),
                        Some(b'n') => out.push('\n'),
                        Some(b'r') => out.push('\r'),
                        Some(b't') => out.push('\t'),
                        Some(b'u') => {
                            let mut unit = self.hex4()?;
                            if (0xD800..0xDC00).contains(&unit) {
                                if !self.text[self.at..].starts_with("\\u") {
                                    return self.fail("half of a surrogate pair");
                                }
                                self.at += 2;
                                let low = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&low) {
                                    return self.fail("half of a surrogate pair");
                                }
                                unit = 0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00);
                            }
                            match char::from_u32(unit) {
                                Some(c) => out.push(c),
                                None => return self.fail("half of a surrogate pair"),
                            }
                        }
                        _ => return self.fail("an escape JSON does not have"),
                    }
                }
                _ => return self.fail("a string that does not end"),
            }
        }
    }
}

impl<'a> Json<'a> {
    pub(crate) fn parse(text: &'a str) -> Result<Json<'a>, Why> {
        let mut reader = Reader { text, at: 0 };
        let value = reader.value(0)?;
        reader.skip_space();
        if reader.at != text.len() {
            return reader.fail("more after the value");
        }
        Ok(value)
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Json<'a>> {
        match self {
            Json::Object(members) => members.iter().find(|(n, _)| n == name).map(|(_, v)| v),
            _ => None,
        }
    }

    pub(crate) fn str(&self) -> Option<&str> {
        match self {
            Json::String(text) => Some(text),
            _ => None,
        }
    }

    pub(crate) fn number(&self) -> Option<&'a str> {
        match self {
            Json::Number(digits) => Some(digits),
            _ => None,
        }
    }

    /// This value for code that works on `serde_json`, each number the one
    /// its digits say: read by the standard library, which rounds to the
    /// nearest float, where `serde_json` reads a long decimal faster and may
    /// land one unit in the last place away. `None` for a number no float
    /// holds.
    pub(crate) fn to_value(&self) -> Option<serde_json::Value> {
        use serde_json::{Number, Value};
        Some(match self {
            Json::Null => Value::Null,
            Json::Bool(b) => Value::Bool(*b),
            Json::String(text) => Value::String(text.clone()),
            Json::Number(digits) => {
                let whole = !digits.contains(['.', 'e', 'E']);
                let minus_zero = digits.starts_with('-') && digits.parse::<f64>().ok()? == 0.0;
                let exact = match (whole && !minus_zero, digits.parse::<i64>(), digits.parse::<u64>()) {
                    (true, Ok(n), _) => Some(Number::from(n)),
                    (true, _, Ok(n)) => Some(Number::from(n)),
                    _ => None,
                };
                Value::Number(match exact {
                    Some(number) => number,
                    None => Number::from_f64(digits.parse::<f64>().ok()?)?,
                })
            }
            Json::Array(items) => Value::Array(
                items
                    .iter()
                    .map(Json::to_value)
                    .collect::<Option<Vec<_>>>()?,
            ),
            Json::Object(members) => Value::Object(
                members
                    .iter()
                    .map(|(name, value)| Some((name.clone(), value.to_value()?)))
                    .collect::<Option<serde_json::Map<_, _>>>()?,
            ),
        })
    }

    pub(super) fn array(&self) -> Option<&[Json<'a>]> {
        match self {
            Json::Array(items) => Some(items),
            _ => None,
        }
    }
}

/// `text` as a JSON string.
pub(crate) fn quote(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

// ---------------------------------------------------------------------------
// The stored body
// ---------------------------------------------------------------------------

/// A body as text. The Swift client stores one compressed: a format byte
/// (1), the text's length in four bytes, then raw DEFLATE. One it could not
/// shorten, or an older one, is the text itself.
pub(crate) fn body_text(stored: rusqlite::types::ValueRef<'_>) -> Result<String, Why> {
    use rusqlite::types::ValueRef;
    match stored {
        ValueRef::Text(text) => String::from_utf8(text.to_vec())
            .map_err(|_| "the body is text that is not UTF-8".to_string()),
        ValueRef::Blob(bytes) => {
            if bytes.len() < 5 || bytes[0] != 1 {
                return Err("the body is compressed in a format this build does not read".into());
            }
            let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
            let text = inflate(&bytes[5..], length).map_err(str::to_string)?;
            String::from_utf8(text)
                .map_err(|_| "the body inflates to text that is not UTF-8".into())
        }
        ValueRef::Null => Err("the write has no body".into()),
        _ => Err("the body is a number, not a body".into()),
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// The one case a Swift enum's coding names, and what it holds.
pub(super) fn case_of<'j, 'a>(value: &'j Json<'a>, what: &str) -> Result<(&'j str, &'j Json<'a>), Why> {
    match value {
        Json::Object(members) if members.len() == 1 => Ok((&members[0].0, &members[0].1)),
        _ => Err(format!("{what} is not one case of its kind")),
    }
}

pub(super) fn held<'j, 'a>(inner: &'j Json<'a>, what: &str) -> Result<&'j Json<'a>, Why> {
    inner
        .get("_0")
        .ok_or_else(|| format!("{what} holds no value"))
}

pub(super) fn member<'j, 'a>(of: &'j Json<'a>, name: &str, what: &str) -> Result<&'j Json<'a>, Why> {
    of.get(name).ok_or_else(|| format!("{what} has no {name}"))
}

pub(super) fn text_of<'j>(of: &'j Json<'_>, name: &str, what: &str) -> Result<&'j str, Why> {
    member(of, name, what)?
        .str()
        .ok_or_else(|| format!("{what}'s {name} is not text"))
}

/// Seconds between 1970 and 2001, where Foundation's dates count from.
const REFERENCE_DATE: f64 = 978_307_200.0;

/// A date as the Swift client sends one: ISO 8601 in UTC with milliseconds.
/// `seconds` counts from 2001, as Foundation codes a date. The milliseconds
/// are rounded half up, in this double arithmetic: over 300,000 dates from
/// 1939 to 2099, whole, fractional and exactly between two milliseconds,
/// that gave the text `ISO8601DateFormatter` gives, every time. Cutting them
/// differed for one date in six, and the two other roundings tried for some.
fn iso_date(seconds: f64) -> Result<String, Why> {
    let millis = ((seconds + REFERENCE_DATE) * 1000.0 + 0.5).floor();
    if !millis.is_finite() || millis.abs() > 2.5e14 {
        return Err("a date is outside the years a date can be sent in".into());
    }
    let millis = millis as i64;
    let (days, of_day) = (millis.div_euclid(86_400_000), millis.rem_euclid(86_400_000));
    // Days to a civil date (Hinnant's `civil_from_days`).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    if !(1..=9999).contains(&year) {
        return Err("a date is outside the years a date can be sent in".into());
    }
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000
    ))
}

/// A `JSONValue` as plain JSON, an object's members in the order of their
/// names (the order the Swift client sends them in).
fn plain_json(value: &Json<'_>, out: &mut String, depth: usize) -> Result<(), Why> {
    if depth > DEEPEST {
        return Err("a value nests too deep".into());
    }
    let (case, inner) = case_of(value, "a JSON value")?;
    match case {
        "null" => out.push_str("null"),
        "bool" => match held(inner, "a boolean")? {
            Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            _ => return Err("a boolean is not true or false".into()),
        },
        "number" => out.push_str(
            held(inner, "a number")?
                .number()
                .ok_or("a number is not a number")?,
        ),
        "string" => quote(
            out,
            held(inner, "a string")?
                .str()
                .ok_or("a string is not text")?,
        ),
        "array" => {
            let items = held(inner, "an array")?
                .array()
                .ok_or("an array is not a list")?;
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                plain_json(item, out, depth + 1)?;
            }
            out.push(']');
        }
        "object" => {
            let Json::Object(members) = held(inner, "an object")? else {
                return Err("an object is not members".into());
            };
            let mut members: Vec<&(String, Json<'_>)> = members.iter().collect();
            members.sort_by(|a, b| a.0.cmp(&b.0));
            out.push('{');
            for (i, (name, item)) in members.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                quote(out, name);
                out.push(':');
                plain_json(item, out, depth + 1)?;
            }
            out.push('}');
        }
        other => {
            return Err(format!(
                "a JSON value of a kind this build does not know: {other}"
            ))
        }
    }
    Ok(())
}

/// A value of a triple (or, with `lookups` off, of a lookup) as it is sent.
fn sent_value(value: &Json<'_>, out: &mut String, lookups: bool) -> Result<(), Why> {
    let (case, inner) = case_of(value, "a value")?;
    match case {
        "null" => out.push_str("null"),
        "bool" => match held(inner, "a boolean")? {
            Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            _ => return Err("a boolean is not true or false".into()),
        },
        "number" => out.push_str(
            held(inner, "a number")?
                .number()
                .ok_or("a number is not a number")?,
        ),
        "string" | "ref" => quote(
            out,
            held(inner, "a string")?
                .str()
                .ok_or("a string is not text")?,
        ),
        "date" => {
            let seconds = held(inner, "a date")?
                .number()
                .and_then(|digits| digits.parse::<f64>().ok())
                .ok_or("a date is not a number of seconds")?;
            quote(out, &iso_date(seconds)?);
        }
        "json" => plain_json(held(inner, "a JSON value")?, out, 0)?,
        "lookupRef" if lookups => lookup(held(inner, "a lookup")?, out)?,
        other => {
            return Err(format!(
                "a value of a kind this build does not know: {other}"
            ))
        }
    }
    Ok(())
}

/// A stored fact's value as the Swift client would send it: what the server
/// holds for it. A lookup is not a value a fact holds.
pub(crate) fn value_text(value: &Json<'_>, out: &mut String) -> Result<(), Why> {
    sent_value(value, out, false)
}

/// A lookup, `{"attributeID", "value"}`, as it is sent: `[attribute, value]`.
fn lookup(of: &Json<'_>, out: &mut String) -> Result<(), Why> {
    out.push('[');
    quote(out, text_of(of, "attributeID", "a lookup")?);
    out.push(',');
    sent_value(member(of, "value", "a lookup")?, out, false)?;
    out.push(']');
    Ok(())
}

// ---------------------------------------------------------------------------
// Operations to steps
// ---------------------------------------------------------------------------

/// A write's steps as the text sent to the server, with what they set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Lowered {
    pub(crate) steps: String,
    pub(crate) slots: Vec<Slot>,
    pub(crate) step_count: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Create,
    Update,
}

/// An entity a step names: by id, or by a lookup.
struct Entity {
    /// As it is sent.
    json: String,
    /// What names it among slots: the id, or the lookup's text.
    key: String,
}

fn by_id(id: &str) -> Entity {
    let mut json = String::new();
    quote(&mut json, id);
    Entity {
        json,
        key: id.to_string(),
    }
}

fn by_lookup(of: &Json<'_>) -> Result<Entity, Why> {
    let mut json = String::new();
    lookup(of, &mut json)?;
    Ok(Entity {
        key: json.clone(),
        json,
    })
}

/// The namespace an attribute's name starts with: `notes` of `notes/title`.
fn namespace_in(attribute: &str) -> Option<&str> {
    match attribute.find('/') {
        Some(0) | None => None,
        Some(at) => Some(&attribute[..at]),
    }
}

/// The steps the Swift client would send for these operations, in their
/// order. `many` names the attributes that hold many values: each value of
/// one is its own slot.
///
/// An operation that requires something of an entity sends nothing by
/// itself. It decides the mode of the steps after it that set that entity:
/// one required to be missing is created, one required to exist is updated.
pub(crate) fn lower(operations: &Json<'_>, many: &HashSet<String>) -> Result<Lowered, Why> {
    let operations = operations
        .array()
        .ok_or("the write's operations are not a list")?;
    let mut modes: HashMap<String, Mode> = HashMap::new();
    let mut namespaces: HashMap<String, String> = HashMap::new();
    let mut steps = String::from("[");
    let mut slots: Vec<Slot> = Vec::new();
    let mut step_count = 0u64;

    // Remember what was required of an entity. A namespace of none forgets
    // the one it had, as the Swift client's table does.
    fn require(
        modes: &mut HashMap<String, Mode>,
        namespaces: &mut HashMap<String, String>,
        entity: Entity,
        namespace: Option<&str>,
        mode: Mode,
    ) {
        if mode == Mode::Update
            && modes.get(&entity.json) == Some(&Mode::Create)
            && namespaces.get(&entity.json).map(String::as_str) == namespace
        {
            return;
        }
        modes.insert(entity.json.clone(), mode);
        match namespace {
            Some(namespace) => namespaces.insert(entity.json, namespace.to_string()),
            None => namespaces.remove(&entity.json),
        };
    }

    let mut begin = |steps: &mut String, action: &str, entity: &Entity| {
        if step_count > 0 {
            steps.push(',');
        }
        step_count += 1;
        steps.push_str("[\"");
        steps.push_str(action);
        steps.push_str("\",");
        steps.push_str(&entity.json);
    };

    for operation in operations {
        let (kind, of) = case_of(operation, "an operation")?;
        let namespace = || of.get("namespace").and_then(Json::str);
        // A triple's parts: an operation on an id holds a triple, one on a
        // lookup holds the same parts beside the lookup.
        let triple = |of: &Json<'_>| -> Result<(String, String), Why> {
            let mut value = String::new();
            sent_value(member(of, "value", "a triple")?, &mut value, true)?;
            Ok((text_of(of, "attributeID", "a triple")?.to_string(), value))
        };
        let set = |steps: &mut String,
                   slots: &mut Vec<Slot>,
                   entity: &Entity,
                   attribute: &str,
                   value: &str,
                   mode: Option<Mode>,
                   says: bool| {
            steps.push(',');
            quote(steps, attribute);
            steps.push(',');
            steps.push_str(value);
            match mode {
                Some(Mode::Create) => steps.push_str(",{\"mode\":\"create\"}"),
                Some(Mode::Update) => steps.push_str(",{\"mode\":\"update\"}"),
                None => {}
            }
            steps.push(']');
            let facet = if many.contains(attribute) {
                format!("{attribute}\u{1f}{value}")
            } else {
                attribute.to_string()
            };
            slots.push(Slot::new(entity.key.clone(), facet).saying(says.then(|| value.to_string())));
        };

        match kind {
            "requireEntityMissing" => {
                let entity = by_id(text_of(of, "entityID", "an operation")?);
                require(
                    &mut modes,
                    &mut namespaces,
                    entity,
                    namespace(),
                    Mode::Create,
                );
            }
            "requireEntityMissingByLookup" => {
                let entity = by_lookup(held(of, "an operation")?)?;
                require(
                    &mut modes,
                    &mut namespaces,
                    entity,
                    namespace(),
                    Mode::Create,
                );
            }
            "requireEntityExists" => {
                let entity = by_id(text_of(of, "entityID", "an operation")?);
                require(
                    &mut modes,
                    &mut namespaces,
                    entity,
                    namespace(),
                    Mode::Update,
                );
            }
            "requireEntityExistsByLookup" => {
                let entity = by_lookup(held(of, "an operation")?)?;
                require(
                    &mut modes,
                    &mut namespaces,
                    entity,
                    namespace(),
                    Mode::Update,
                );
            }
            "requireTripleExists" => {
                // Read, so that one this build cannot read is not passed
                // over; it sends nothing.
                text_of(of, "entityID", "an operation")?;
                triple(of)?;
            }
            "insert" | "merge" | "retract" => {
                let of = held(of, "an operation")?;
                let entity = by_id(text_of(of, "entityID", "a triple")?);
                let (attribute, value) = triple(of)?;
                let (action, mode) = match kind {
                    "insert" => ("add-triple", modes.get(&entity.json).copied()),
                    "merge" => ("deep-merge-triple", modes.get(&entity.json).copied()),
                    _ => ("retract-triple", None),
                };
                begin(&mut steps, action, &entity);
                // Only a plain insert on an id says a value the server's own
                // rows can be held against.
                set(&mut steps, &mut slots, &entity, &attribute, &value, mode, kind == "insert");
            }
            "insertByLookup" | "mergeByLookup" | "retractByLookup" => {
                let entity = by_lookup(member(of, "entity", "an operation")?)?;
                let (attribute, value) = triple(of)?;
                let (action, mode) = match kind {
                    "insertByLookup" => ("add-triple", modes.get(&entity.json).copied()),
                    "mergeByLookup" => ("deep-merge-triple", modes.get(&entity.json).copied()),
                    _ => ("retract-triple", None),
                };
                begin(&mut steps, action, &entity);
                set(&mut steps, &mut slots, &entity, &attribute, &value, mode, false);
            }
            "deleteEntity" | "deleteEntityInNamespace" | "deleteEntityByLookup" => {
                let (entity, namespace) = match kind {
                    "deleteEntity" => {
                        let id = held(of, "an operation")?
                            .str()
                            .ok_or("a deleted entity's id is not text")?;
                        let entity = by_id(id);
                        let namespace = namespaces.get(&entity.json).cloned();
                        (entity, namespace)
                    }
                    "deleteEntityInNamespace" => (
                        by_id(text_of(of, "entityID", "an operation")?),
                        Some(text_of(of, "namespace", "an operation")?.to_string()),
                    ),
                    _ => {
                        let of = held(of, "an operation")?;
                        let entity = by_lookup(of)?;
                        let namespace = namespaces.get(&entity.json).cloned().or_else(|| {
                            of.get("attributeID")
                                .and_then(Json::str)
                                .and_then(namespace_in)
                                .map(String::from)
                        });
                        (entity, namespace)
                    }
                };
                begin(&mut steps, "delete-entity", &entity);
                if let Some(namespace) = &namespace {
                    steps.push(',');
                    quote(&mut steps, namespace);
                }
                steps.push(']');
                slots.push(Slot::whole_entity(entity.key));
            }
            "ruleParams" | "ruleParamsByLookup" => {
                let entity = if kind == "ruleParams" {
                    by_id(text_of(of, "entityID", "an operation")?)
                } else {
                    by_lookup(member(of, "entity", "an operation")?)?
                };
                begin(&mut steps, "rule-params", &entity);
                steps.push(',');
                quote(&mut steps, text_of(of, "namespace", "an operation")?);
                steps.push(',');
                plain_json(member(of, "params", "an operation")?, &mut steps, 0)?;
                steps.push(']');
            }
            other => {
                return Err(format!(
                    "an operation of a kind this build does not know: {other}"
                ))
            }
        }
    }
    steps.push(']');
    Ok(Lowered {
        steps,
        slots,
        step_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn steps_of(operations: &str) -> Result<String, Why> {
        let operations = Json::parse(operations).unwrap();
        lower(&operations, &HashSet::new()).map(|lowered| lowered.steps)
    }

    fn insert(entity: &str, attribute: &str, value: &str) -> String {
        format!(
            r#"{{"insert":{{"_0":{{"attributeID":"{attribute}","entityID":"{entity}","txID":"t","txTime":{{"milliseconds":1}},"value":{value}}}}}}}"#
        )
    }

    #[test]
    fn a_number_keeps_the_digits_it_was_written_with() {
        // Read as a float and written again, the first comes back one unit
        // in the last place away in some readers.
        for digits in [
            "0.008567385895756813",
            "1",
            "-0",
            "1e+20",
            "123456789012345678901234567890",
            "2.5E-7",
        ] {
            let steps = steps_of(&format!(
                "[{}]",
                insert(
                    "e",
                    "notes/n",
                    &format!(r#"{{"number":{{"_0":{digits}}}}}"#)
                )
            ))
            .unwrap();
            assert_eq!(steps, format!(r#"[["add-triple","e","notes/n",{digits}]]"#));
        }
    }

    #[test]
    fn a_number_read_for_sending_is_the_one_its_digits_say() {
        for digits in [
            "0.008567385895756813",
            "0.1",
            "1",
            "-7",
            "18446744073709551615",
            "-0",
            "1e+20",
            "123456789012345678901234567890",
            "2.5E-7",
            "5e-324",
            "1.7976931348623157e308",
            "0.30000000000000004",
            "9007199254740993",
        ] {
            let text = format!(r#"[["add-triple","e","a",{digits}]]"#);
            let read = crate::persist::read_steps(&text).unwrap();
            let number = &read[0][3];
            let said: f64 = digits.parse().unwrap();
            assert_eq!(number.as_f64().unwrap().to_bits(), said.to_bits(), "{digits}");
            // A whole number that fits stays whole: it is not sent as 1.0.
            if let Ok(whole) = digits.parse::<i64>() {
                if digits != "-0" {
                    assert_eq!(number.as_i64(), Some(whole), "{digits}");
                }
            }
        }
        assert_eq!(crate::persist::read_steps("[[1e999]]"), None);
        assert_eq!(crate::persist::read_steps("not json"), None);
        assert_eq!(
            crate::persist::read_steps(r#"[["add-triple","e","a",{"k":[null,true,"\u00e9"]}]]"#),
            Some(serde_json::json!([["add-triple", "e", "a", {"k": [null, true, "\u{e9}"]}]]))
        );
    }

    #[test]
    fn text_comes_through_its_escapes_whole() {
        let steps = steps_of(&format!(
            "[{}]",
            insert(
                "e",
                "notes/title",
                r#"{"string":{"_0":"a \"q\" \\ \/ \n \t \u00e9 \ud83d\ude00 \u0001 é"}}"#
            )
        ))
        .unwrap();
        assert_eq!(
            steps,
            "[[\"add-triple\",\"e\",\"notes/title\",\"a \\\"q\\\" \\\\ / \\n \\t é 😀 \\u0001 é\"]]"
        );
        // And reads back as the same text.
        let again: serde_json::Value = serde_json::from_str(&steps).unwrap();
        assert_eq!(again[0][3], "a \"q\" \\ / \n \t é 😀 \u{1} é");
    }

    #[test]
    fn a_date_is_sent_as_the_swift_client_formats_it() {
        // Seconds from 2001, as Foundation codes a date.
        for (seconds, sent) in [
            ("0", "2001-01-01T00:00:00.000Z"),
            ("788000000.5", "2025-12-21T08:53:20.500Z"),
            ("-978307200", "1970-01-01T00:00:00.000Z"),
            ("-978307200.001", "1969-12-31T23:59:59.999Z"),
            ("68169600.999", "2003-03-01T00:00:00.999Z"),
            ("99705600", "2004-02-29T00:00:00.000Z"),
            ("3155759999.25", "2101-01-01T23:59:59.250Z"),
            // Each of these reads one millisecond lower when cut.
            ("220558917.88865042", "2007-12-28T18:21:57.889Z"),
            ("-372892564.134", "1989-03-09T02:43:55.866Z"),
            ("2870194743.2005", "2091-12-14T20:19:03.201Z"),
        ] {
            let steps = steps_of(&format!(
                "[{}]",
                insert(
                    "e",
                    "notes/at",
                    &format!(r#"{{"date":{{"_0":{seconds}}}}}"#)
                )
            ))
            .unwrap();
            assert_eq!(
                steps,
                format!(r#"[["add-triple","e","notes/at","{sent}"]]"#),
                "{seconds}"
            );
        }
        assert!(steps_of(&format!(
            "[{}]",
            insert("e", "notes/at", r#"{"date":{"_0":1e300}}"#)
        ))
        .is_err());
    }

    #[test]
    fn what_this_build_cannot_read_is_an_error_and_not_a_shorter_write() {
        for operations in [
            r#"[{"teleport":{"entityID":"e"}}]"#,
            r#"[{"insert":{"_0":{"attributeID":"notes/n","entityID":"e","value":{"quaternion":{"_0":1}}}}}]"#,
            r#"[{"insert":{"_0":{"entityID":"e","value":{"null":{}}}}}]"#,
            r#"[{"insert":{"_0":{"attributeID":"notes/n","entityID":"e"}}}]"#,
            r#"[{"insert":{}, "merge":{}}]"#,
            r#"[{"deleteEntity":{"_0":7}}]"#,
            r#"{"insert":{}}"#,
        ] {
            assert!(steps_of(operations).is_err(), "{operations}");
        }
        for body in [
            "{",
            r#"{"a":1,}"#,
            r#"["\ud83d"]"#,
            "[1.2.3]",
            "[] []",
            r#"{"a" 1}"#,
        ] {
            assert!(Json::parse(body).is_err(), "{body}");
        }
    }
}
