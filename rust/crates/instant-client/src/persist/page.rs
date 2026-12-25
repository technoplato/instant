//! A page of the device's rows: the part of a read's filter, order and
//! bound that the store itself answers.
//!
//! A host that reads a namespace to show the hundred oldest rows with no
//! file does not want the namespace. Without a page a read hands over every
//! entity of its scope, and the host filters, orders and cuts them; with
//! one the store does, from an index, and hands over the page:
//!
//! ```text
//!   scope: a namespace (and the links to cross)
//!     page: which entities pass      pred    null, held, eq, ne, in, lt..ge, and, or, any
//!           in what order            order   one attribute, up or down
//!           how many to keep         keep    the first so many in that order
//!     follow: each link may carry a page of its own, kept for each parent
//! ```
//!
//! What comes back is never less than the page, and may be more. The host
//! answers its query over what it is handed, by its own rules, so the store
//! has only to hand over every entity that answer can hold:
//!
//! - `any` stands for a part of the filter the host could not say in these
//!   terms. An entity that passes only if that part holds is kept, and is
//!   not counted against `keep`.
//! - An entity whose value of the order's attribute is a text, an array or
//!   an object is not placed (a host orders texts by its own collation): it
//!   is kept, and not counted.
//! - Entities that tie with the last one kept are kept too: the host breaks
//!   the tie by id, by its own comparison of ids.
//! - A host compares texts by their characters, not their bytes: a text
//!   with a character past ASCII may be, to it, another text of different
//!   bytes. Whether two such are one text is the host's to say: the entity
//!   is kept, and not counted.
//!
//! An unanswered write's entity passes, is placed and is counted as the
//! write leaves it.
//!
//! So the page is exact where the store can be sure, and wider where it
//! cannot. A filter of only `any` with no order reads as the scope did
//! before there were pages.
//!
//! An attribute said to hold `one` value is read by its newest fact when a
//! row holds several (of equally new ones, the last in the row's order).
//! The host reads such a row by the same rule.
//!
//! The index (`device_index`) is made for an attribute the first time a
//! page orders by it or looks an entity up by it, in one pass over the
//! attribute's namespace, and is kept in step with the rows from then on:
//!
//! ```text
//!   device_index (attr, k, n)    k: the value, so that keys order as values do
//!     00            the entity holds no value of the attribute, or null
//!     01 b          a boolean
//!     02 8 bytes    a number, as a double
//!     03 text       a text of ASCII alone: its first 64 bytes
//!     04            a text with a character past ASCII
//!     05            a number that is not one (NaN)
//!     06            an array or an object
//!     07            the entity holds several values (beside a key for each)
//! ```
//!
//! A read finds its candidates by the narrowest of: an id a filter names
//! (`device_values`), a point or a range of the index, a walk of the order's
//! index that stops when the page is full, or, failing all, the namespace.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use instant_core::compact::{Eid, SVal};
use rusqlite::params;

use super::answered::Judge;
use super::device::{namespace_of, Fact, Facts, Follow, Met, Part, Reading, Scope, Seen};
use super::laid::Laid;
use super::{found, Result, Tx};

/// Past this many candidates a way of finding them is not the narrow one.
const NARROW: i64 = 256;
/// The most index rows a walk of the order reads before another way is
/// taken: a filter that passes few entities would walk the whole index.
const WALK: usize = 4096;
/// How many index rows a walk reads at a time.
const STRIDE: usize = 64;
/// How many bytes of a text are in its key.
const TEXT: usize = 64;

const K_NULL: u8 = 0x00;
const K_BOOL: u8 = 0x01;
const K_NUMBER: u8 = 0x02;
const K_TEXT: u8 = 0x03;
const K_WIDE: u8 = 0x04;
const K_NAN: u8 = 0x05;
const K_JSON: u8 = 0x06;
const K_SEVERAL: u8 = 0x07;

// ---------------------------------------------------------------------------
// What a page asks
// ---------------------------------------------------------------------------

/// What a read keeps of the entities it reaches at one level.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Page {
    /// Which entities pass. `None`: all of them.
    pub pred: Option<Pred>,
    pub order: Option<Order>,
    /// With an order: keep the first so many in it.
    pub keep: Option<usize>,
}

/// One attribute to order by.
#[derive(Clone, Debug, PartialEq)]
pub struct Order {
    /// `namespace/label`.
    pub attr: String,
    pub descending: bool,
    /// The attribute holds one value.
    pub one: bool,
}

/// A value a filter compares with.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Text(String),
    Number(f64),
    Bool(bool),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Lt,
    Le,
    Gt,
    Ge,
}

/// Which entities pass.
#[derive(Clone, Debug, PartialEq)]
pub enum Pred {
    And(Vec<Pred>),
    Or(Vec<Pred>),
    /// A part the host could not say: it may hold of any entity.
    Any,
    /// The entity holds no value of the attribute, or null.
    Null {
        attr: String,
        one: bool,
    },
    /// The entity holds a value of the attribute that is not null.
    Held {
        attr: String,
        one: bool,
    },
    Eq {
        attr: String,
        value: Scalar,
        one: bool,
    },
    /// The entity holds no value, a null, or a value that is not this one.
    Ne {
        attr: String,
        value: Scalar,
        one: bool,
    },
    In {
        attr: String,
        values: Vec<Scalar>,
        one: bool,
    },
    /// A number of the entity's compares so with this one.
    Cmp {
        attr: String,
        op: Op,
        value: f64,
        one: bool,
    },
}

impl Page {
    /// From a host's text: `{"pred": .., "order": {"attr": "todos/at",
    /// "desc": true, "one": true}, "keep": 13}`, each part optional. A part
    /// that does not read is taken as not said: the read is then wider.
    pub fn from_json(json: &serde_json::Value) -> Option<Page> {
        let json = json.as_object()?;
        let order = json.get("order").and_then(Order::from_json);
        let keep = match (&order, json.get("keep").and_then(|keep| keep.as_u64())) {
            (Some(_), Some(keep)) => Some(keep as usize),
            _ => None,
        };
        Some(Page {
            pred: json
                .get("pred")
                .filter(|pred| !pred.is_null())
                .map(Pred::from_json),
            order,
            keep,
        })
    }

    /// Every attribute the page tells by whether it keeps an entity.
    pub(super) fn referenced_attrs(&self, into: &mut Vec<String>) {
        into.extend(self.order.iter().map(|order| order.attr.clone()));
        if let Some(pred) = &self.pred {
            pred.referenced_attrs(into);
        }
    }

    /// The attributes this page is read by an index of.
    pub(crate) fn indexes(&self, into: &mut Vec<String>) {
        // An order is walked only where each entity has one place in it.
        // The walk sets aside each entity whose text only the host can
        // compare, and finds those by the index of that text's attribute.
        if let (Some(order), Some(_)) = (&self.order, self.keep) {
            if order.one {
                into.push(order.attr.clone());
                let mut texts = Vec::new();
                if self
                    .pred
                    .as_ref()
                    .is_some_and(|pred| pred.unsure_by(&mut texts))
                {
                    into.append(&mut texts);
                }
            }
        }
        if let Some(pred) = &self.pred {
            for part in pred.parts() {
                part.indexes(into);
            }
        }
    }
}

impl Order {
    /// From a host's text: `{"attr": "todos/at", "desc": true, "one": true}`.
    pub(super) fn from_json(json: &serde_json::Value) -> Option<Order> {
        Some(Order {
            attr: json.get("attr")?.as_str()?.to_string(),
            descending: json.get("desc").and_then(|d| d.as_bool()).unwrap_or(false),
            one: json.get("one").and_then(|o| o.as_bool()).unwrap_or(false),
        })
    }
}

impl Scalar {
    fn from_json(json: &serde_json::Value) -> Option<Scalar> {
        match json {
            serde_json::Value::String(text) => Some(Scalar::Text(text.clone())),
            serde_json::Value::Bool(b) => Some(Scalar::Bool(*b)),
            serde_json::Value::Number(n) => n.as_f64().map(Scalar::Number),
            _ => None,
        }
    }

    /// The id this text is, when it is one.
    fn uuid(&self) -> Option<[u8; 16]> {
        match self {
            Scalar::Text(text) => match SVal::string(text) {
                SVal::Uuid(uuid) => Some(uuid.0),
                _ => None,
            },
            _ => None,
        }
    }

    /// Whether the entities that hold this value can be found by it. A
    /// text past ASCII may be, to a host, any text of other bytes.
    fn finds(&self) -> bool {
        !matches!(self, Scalar::Text(text) if !text.is_ascii())
    }

    fn key(&self) -> Vec<u8> {
        match self {
            Scalar::Text(text) => text_key(text),
            Scalar::Number(n) => number_key(*n),
            Scalar::Bool(b) => vec![K_BOOL, *b as u8],
        }
    }
}

impl Pred {
    /// A filter a host wrote. Whatever does not read is [`Pred::Any`].
    pub fn from_json(json: &serde_json::Value) -> Pred {
        Pred::read(json).unwrap_or(Pred::Any)
    }

    fn read(json: &serde_json::Value) -> Option<Pred> {
        let json = json.as_object()?;
        let one = json
            .get("one")
            .and_then(|one| one.as_bool())
            .unwrap_or(false);
        let named = |key: &str| {
            json.get(key)
                .and_then(|attr| attr.as_str())
                .map(str::to_string)
        };
        if let Some(parts) = json.get("and").and_then(|parts| parts.as_array()) {
            return Some(Pred::And(parts.iter().map(Pred::from_json).collect()));
        }
        if let Some(parts) = json.get("or").and_then(|parts| parts.as_array()) {
            return Some(Pred::Or(parts.iter().map(Pred::from_json).collect()));
        }
        if let Some(attr) = named("null") {
            return Some(Pred::Null { attr, one });
        }
        if let Some(attr) = named("held") {
            return Some(Pred::Held { attr, one });
        }
        if let Some(attr) = named("eq") {
            return Some(Pred::Eq {
                attr,
                value: Scalar::from_json(json.get("v")?)?,
                one,
            });
        }
        if let Some(attr) = named("ne") {
            return Some(Pred::Ne {
                attr,
                value: Scalar::from_json(json.get("v")?)?,
                one,
            });
        }
        if let Some(attr) = named("in") {
            let values = json
                .get("vs")?
                .as_array()?
                .iter()
                .map(Scalar::from_json)
                .collect::<Option<Vec<_>>>()?;
            return Some(Pred::In { attr, values, one });
        }
        for (key, op) in [
            ("lt", Op::Lt),
            ("le", Op::Le),
            ("gt", Op::Gt),
            ("ge", Op::Ge),
        ] {
            if let Some(attr) = named(key) {
                return Some(Pred::Cmp {
                    attr,
                    op,
                    value: json.get("v")?.as_f64()?,
                    one,
                });
            }
        }
        None
    }

    /// Every attribute the filter names.
    fn referenced_attrs(&self, into: &mut Vec<String>) {
        match self {
            Pred::Any => {}
            Pred::And(parts) | Pred::Or(parts) => parts.iter().for_each(|part| part.referenced_attrs(into)),
            Pred::Null { attr, .. }
            | Pred::Held { attr, .. }
            | Pred::Eq { attr, .. }
            | Pred::Ne { attr, .. }
            | Pred::In { attr, .. }
            | Pred::Cmp { attr, .. } => into.push(attr.clone()),
        }
    }

    /// The parts every one of which must hold.
    fn parts(&self) -> Vec<&Pred> {
        match self {
            Pred::And(parts) => parts.iter().flat_map(Pred::parts).collect(),
            other => vec![other],
        }
    }

    /// Whether every entity this filter is unsure of can be told apart
    /// before it is read: they are the entities that hold a text past
    /// ASCII under one of the attributes added to `texts`. `false` when
    /// they cannot: a part is the host's alone, or a text asked for is
    /// itself past ASCII, and any text may then be it.
    fn unsure_by(&self, texts: &mut Vec<String>) -> bool {
        let mut text = |attr: &String, value: &Scalar| match value {
            Scalar::Text(asked) if value.uuid().is_none() => {
                if !asked.is_ascii() {
                    return false;
                }
                if !texts.contains(attr) {
                    texts.push(attr.clone());
                }
                true
            }
            _ => true,
        };
        match self {
            Pred::Any => false,
            Pred::And(parts) | Pred::Or(parts) => {
                let mut told = true;
                for part in parts {
                    told &= part.unsure_by(texts);
                }
                told
            }
            Pred::Eq { attr, value, .. } | Pred::Ne { attr, value, .. } => text(attr, value),
            Pred::In { attr, values, .. } => {
                let mut told = true;
                for value in values {
                    told &= text(attr, value);
                }
                told
            }
            Pred::Null { .. } | Pred::Held { .. } | Pred::Cmp { .. } => true,
        }
    }

    fn indexes(&self, into: &mut Vec<String>) {
        match self {
            Pred::Null { attr, .. } | Pred::Cmp { attr, .. } => into.push(attr.clone()),
            Pred::Eq { attr, value, .. } if value.finds() && value.uuid().is_none() => {
                into.push(attr.clone())
            }
            Pred::In { attr, values, .. }
                if values.iter().all(Scalar::finds)
                    && values.iter().any(|value| value.uuid().is_none()) =>
            {
                into.push(attr.clone())
            }
            // Every branch must find its entities, or none helps.
            Pred::Or(parts) if !parts.is_empty() && parts.iter().all(Pred::finds) => {
                for part in parts {
                    part.indexes(into);
                }
            }
            _ => {}
        }
    }

    /// Whether the entities that pass can be found without reading the
    /// namespace.
    fn finds(&self) -> bool {
        match self {
            Pred::Null { .. } | Pred::Cmp { .. } => true,
            Pred::Eq { value, .. } => value.finds(),
            Pred::In { values, .. } => values.iter().all(Scalar::finds),
            Pred::Or(parts) => !parts.is_empty() && parts.iter().all(Pred::finds),
            Pred::And(parts) => parts.iter().any(Pred::finds),
            Pred::Any | Pred::Held { .. } | Pred::Ne { .. } => false,
        }
    }
}

// ---------------------------------------------------------------------------
// Whether an entity passes, and where it is placed
// ---------------------------------------------------------------------------

/// Whether a filter holds of an entity, as far as the store can say.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Passes {
    No,
    Yes,
    /// Only the host can say.
    Maybe,
}

/// The values an entity holds of `attr`. An entity is its own `id`, when
/// no fact says so.
pub(super) fn held<'a>(id: &Eid, facts: &'a [Fact], attr: &str, one: bool) -> Vec<Cow<'a, SVal>> {
    let mut found: Vec<&Fact> = facts.iter().filter(|fact| &*fact.attr == attr).collect();
    if one && found.len() > 1 {
        // The newest; of equally new ones, the last.
        let mut newest = found[0];
        for fact in &found[1..] {
            if fact.time >= newest.time {
                newest = fact;
            }
        }
        found = vec![newest];
    }
    if found.is_empty()
        && attr
            .rsplit_once('/')
            .is_some_and(|(_, label)| label == "id")
    {
        return id
            .with_str(|text| vec![Cow::Owned(SVal::string(text))])
            .unwrap_or_default();
    }
    found
        .into_iter()
        .map(|fact| Cow::Borrowed(&fact.value))
        .collect()
}

fn number(value: &SVal) -> Option<f64> {
    match value {
        SVal::Int(i) => Some(*i as f64),
        SVal::Float(f) => Some(f.0),
        _ => None,
    }
}

/// Whether a host reads `value` as equal to `scalar`: a number as a double,
/// a text (an id is one) by its characters. Two texts of ASCII alone are one
/// text when their bytes are the same, and only then. With a character past
/// ASCII in either, texts of different bytes may still be one to the host
/// (a letter and its accent written together or apart): only it can say.
fn alike(value: &SVal, scalar: &Scalar) -> Passes {
    let say = |holds: bool| if holds { Passes::Yes } else { Passes::No };
    match (value, scalar) {
        (SVal::Bool(held), Scalar::Bool(asked)) => say(held == asked),
        (SVal::Int(_) | SVal::Float(_), Scalar::Number(asked)) => {
            say(number(value) == Some(*asked))
        }
        (_, Scalar::Text(asked)) => value
            .with_str(|held| {
                if held == asked {
                    Passes::Yes
                } else if (held.is_ascii() && asked.is_ascii()) || scalar.uuid().is_some() {
                    // An id's text is no other text to a host: its digits,
                    // letters and dashes are no character's other form.
                    Passes::No
                } else {
                    Passes::Maybe
                }
            })
            .unwrap_or(Passes::No),
        _ => Passes::No,
    }
}

/// Whether any of `values` is one of `asked`.
fn among(values: &[Cow<'_, SVal>], asked: &[Scalar]) -> Passes {
    let mut found = Passes::No;
    for held in values {
        for value in asked {
            match alike(held, value) {
                Passes::Yes => return Passes::Yes,
                Passes::Maybe => found = Passes::Maybe,
                Passes::No => {}
            }
        }
    }
    found
}

impl Page {
    fn passes(&self, id: &Eid, facts: &[Fact]) -> Passes {
        self.pred.as_ref().map_or(Passes::Yes, |pred| passes(pred, id, facts))
    }

    /// Whether its filter keeps an entity, or only the host can say.
    pub(super) fn may_keep(&self, id: &Eid, facts: &[Fact]) -> bool {
        self.passes(id, facts) != Passes::No
    }
}

fn passes(pred: &Pred, id: &Eid, facts: &[Fact]) -> Passes {
    let say = |holds: bool| if holds { Passes::Yes } else { Passes::No };
    match pred {
        Pred::Any => Passes::Maybe,
        Pred::And(parts) => {
            let mut all = Passes::Yes;
            for part in parts {
                match passes(part, id, facts) {
                    Passes::No => return Passes::No,
                    Passes::Maybe => all = Passes::Maybe,
                    Passes::Yes => {}
                }
            }
            all
        }
        Pred::Or(parts) => {
            let mut one = Passes::No;
            for part in parts {
                match passes(part, id, facts) {
                    Passes::Yes => return Passes::Yes,
                    Passes::Maybe => one = Passes::Maybe,
                    Passes::No => {}
                }
            }
            one
        }
        Pred::Null { attr, one } => {
            let values = held(id, facts, attr, *one);
            say(values.is_empty() || values.iter().any(|value| value.is_null()))
        }
        Pred::Held { attr, one } => {
            let values = held(id, facts, attr, *one);
            say(!(values.is_empty() || values.iter().any(|value| value.is_null())))
        }
        Pred::Eq { attr, value, one } => {
            among(&held(id, facts, attr, *one), std::slice::from_ref(value))
        }
        Pred::Ne { attr, value, one } => {
            // No value, or one that is surely another.
            let values = held(id, facts, attr, *one);
            if values.is_empty() {
                return Passes::Yes;
            }
            let mut differs = Passes::No;
            for held in &values {
                match alike(held, value) {
                    Passes::No => return Passes::Yes,
                    Passes::Maybe => differs = Passes::Maybe,
                    Passes::Yes => {}
                }
            }
            differs
        }
        Pred::In { attr, values, one } => among(&held(id, facts, attr, *one), values),
        Pred::Cmp {
            attr,
            op,
            value,
            one,
        } => say(held(id, facts, attr, *one).iter().any(|held| {
            let Some(held) = number(held) else {
                return false;
            };
            // As a host compares two doubles: equal, else less, else greater.
            let (equal, less) = (held == *value, held < *value);
            match op {
                Op::Lt => !equal && less,
                Op::Le => equal || less,
                Op::Gt => !equal && !less,
                Op::Ge => equal || !less,
            }
        })),
    }
}

/// Where an entity stands in an order, when the store can say: nothing
/// first, then booleans, then numbers.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub(super) enum Place {
    Nothing,
    Bool(bool),
    Number(f64),
}

impl Place {
    pub(super) fn cmp(&self, other: &Place) -> std::cmp::Ordering {
        self.partial_cmp(other).unwrap_or(std::cmp::Ordering::Equal)
    }

    fn key(&self) -> Vec<u8> {
        match self {
            Place::Nothing => vec![K_NULL],
            Place::Bool(b) => vec![K_BOOL, *b as u8],
            Place::Number(n) => number_key(*n),
        }
    }
}

/// Where the entity stands in `order`; `None` when only the host can say.
pub(super) fn place(order: &Order, id: &Eid, facts: &[Fact]) -> Option<Place> {
    let values = held(id, facts, &order.attr, order.one);
    match values.as_slice() {
        [] => Some(Place::Nothing),
        [value] => place_of(value),
        _ => None,
    }
}

/// Where an entity stands whose value of the order's attribute is this one.
pub(super) fn place_of(value: &SVal) -> Option<Place> {
    match value {
        SVal::Null => Some(Place::Nothing),
        SVal::Bool(b) => Some(Place::Bool(*b)),
        SVal::Int(_) | SVal::Float(_) => number(value)
            .filter(|n| !n.is_nan())
            .map(|n| Place::Number(n + 0.0)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

/// A number's key: eight bytes that order as doubles do, with one zero.
fn number_key(n: f64) -> Vec<u8> {
    if n.is_nan() {
        return vec![K_NAN];
    }
    let bits = (n + 0.0).to_bits();
    let ordered = if bits >> 63 == 0 {
        bits ^ (1 << 63)
    } else {
        !bits
    };
    let mut key = Vec::with_capacity(9);
    key.push(K_NUMBER);
    key.extend_from_slice(&ordered.to_be_bytes());
    key
}

fn text_key(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut key = Vec::with_capacity(1 + bytes.len().min(TEXT));
    key.push(K_TEXT);
    key.extend_from_slice(&bytes[..bytes.len().min(TEXT)]);
    key
}

fn value_key(value: &SVal) -> Vec<u8> {
    match value {
        SVal::Null => vec![K_NULL],
        SVal::Bool(b) => vec![K_BOOL, *b as u8],
        SVal::Int(_) | SVal::Float(_) => number_key(number(value).unwrap_or(f64::NAN)),
        SVal::Json(_) => vec![K_JSON],
        text => text
            .with_str(|text| {
                if text.is_ascii() {
                    text_key(text)
                } else {
                    vec![K_WIDE]
                }
            })
            .unwrap_or_else(|| vec![K_JSON]),
    }
}

/// The keys an entity is under for `attr`.
pub(super) fn keys_of(facts: &[Fact], attr: &str) -> BTreeSet<Vec<u8>> {
    let mut keys: BTreeSet<Vec<u8>> = facts
        .iter()
        .filter(|fact| &*fact.attr == attr)
        .map(|fact| value_key(&fact.value))
        .collect();
    match keys.len() {
        0 => {
            keys.insert(vec![K_NULL]);
        }
        1 => {}
        _ => {
            keys.insert(vec![K_SEVERAL]);
        }
    }
    keys
}

// ---------------------------------------------------------------------------
// The index
// ---------------------------------------------------------------------------

impl Tx<'_> {
    /// The attributes that have an index, each with the number it is kept
    /// under.
    pub(super) fn indexed(&mut self) -> Result<Arc<Vec<(i64, Arc<str>)>>> {
        if let Some(indexed) = &self.names.indexed {
            return Ok(indexed.clone());
        }
        let mut indexed = Vec::new();
        {
            let mut read = self.tx.prepare_cached(
                "SELECT i.attr, n.name FROM device_indexed i JOIN device_names n ON n.id = i.attr",
            )?;
            let mut rows = read.query(())?;
            while let Some(row) = rows.next()? {
                let (attr, name): (i64, String) = (row.get(0)?, row.get(1)?);
                indexed.push((attr, Arc::<str>::from(name)));
            }
        }
        let indexed = Arc::new(indexed);
        self.names.indexed = Some(indexed.clone());
        Ok(indexed)
    }

    /// Whether `attr` has an index.
    fn is_indexed(&mut self, attr: &str) -> Result<bool> {
        Ok(self.indexed()?.iter().any(|(_, name)| &**name == attr))
    }

    /// The entities whose rows may say `value` of `attr`, by its index.
    /// `None` when it has none.
    pub(super) fn device_indexed(&mut self, attr: &str, value: &SVal) -> Result<Option<Vec<Met>>> {
        let Some(attr) = self.indexed_number(attr)? else { return Ok(None) };
        let sql = "SELECT n FROM found_index WHERE attr = ?1 AND k = ?2";
        self.rows_met(sql, params![attr, value_key(value)]).map(Some)
    }

    /// Which of `attrs` have no index yet.
    pub(crate) fn device_unindexed(&mut self, attrs: &[String]) -> Result<Vec<String>> {
        let mut missing = Vec::new();
        for attr in attrs {
            if !self.is_indexed(attr)? && !missing.contains(attr) {
                missing.push(attr.clone());
            }
        }
        Ok(missing)
    }

    /// Make the index of each of `attrs` that has none: one pass over each
    /// namespace, for all of its attributes. Returns how many entities were
    /// read.
    pub(crate) fn device_index(&mut self, attrs: &[String]) -> Result<u64> {
        let missing = self.device_unindexed(attrs)?;
        if missing.is_empty() {
            return Ok(0);
        }
        let mut indexed = Vec::clone(&*self.indexed()?);
        let mut made: Vec<(i64, String)> = Vec::with_capacity(missing.len());
        for attr in missing {
            let number = self.name_id(&attr)?;
            self.exec(
                "INSERT OR IGNORE INTO device_indexed (attr) VALUES (?1)",
                params![number],
            )?;
            indexed.push((number, Arc::from(attr.as_str())));
            made.push((number, attr));
        }
        self.names.indexed = Some(Arc::new(indexed));
        let mut spaces: Vec<&str> = made.iter().map(|(_, attr)| namespace_of(attr)).collect();
        spaces.sort_unstable();
        spaces.dedup();
        let mut read = 0;
        let mut rows = found::Rows::default();
        let names: Vec<String> = made.iter().map(|(_, attr)| attr.clone()).collect();
        let part = self.part(Vec::new(), &names, false)?;
        for space in spaces {
            let Some(ns) = self.known_name(space)? else {
                continue;
            };
            let mut numbers = self.numbers("SELECT n FROM found_scopes WHERE ns = ?1 ORDER BY n", params![ns])?;
            numbers.dedup();
            for n in numbers {
                let Some((_, Some(entity))) = self.device_row(n, Some(&part), |_| true)? else {
                    continue;
                };
                read += 1;
                for (number, attr) in made.iter().filter(|(_, attr)| namespace_of(attr) == space) {
                    for k in keys_of(&entity.facts, attr) {
                        rows.put((found::Table::Index, *number, k), n);
                    }
                }
                if rows.are_many() {
                    self.write_rows(&mut rows)?;
                }
            }
        }
        self.write_rows(&mut rows)?;
        Ok(read)
    }
}

// ---------------------------------------------------------------------------
// Finding the candidates
// ---------------------------------------------------------------------------

/// A way to find every entity a filter can pass, without the namespace.
#[derive(Debug)]
enum Way {
    /// The entities that hold this id as a value of the attribute, and the
    /// entity of that id.
    Id { attr: Option<i64>, uuid: [u8; 16] },
    /// One key of an index.
    Point { attr: i64, k: Vec<u8> },
    /// The numbers of an index from `from` to `to`, both among them.
    Range {
        attr: i64,
        from: Vec<u8>,
        to: Vec<u8>,
    },
    /// Whatever any of these finds.
    Either(Vec<Way>),
}

impl Tx<'_> {
    /// How to find the entities `pred` passes, when it says how: `None`
    /// when only reading the namespace would.
    fn way(&mut self, pred: &Pred) -> Result<Option<Way>> {
        Ok(match pred {
            Pred::Eq { attr, value, .. } => self.way_to(attr, value)?,
            Pred::In { attr, values, .. } => {
                let mut ways = Vec::with_capacity(values.len());
                for value in values {
                    match self.way_to(attr, value)? {
                        Some(way) => ways.push(way),
                        None => return Ok(None),
                    }
                }
                Some(Way::Either(ways))
            }
            Pred::Null { attr, .. } => self.indexed_number(attr)?.map(|attr| Way::Point {
                attr,
                k: vec![K_NULL],
            }),
            Pred::Cmp {
                attr, op, value, ..
            } if !value.is_nan() => self.indexed_number(attr)?.map(|attr| {
                // Wider than the comparison by the number itself: each entity is read and asked.
                match op {
                    Op::Lt | Op::Le => Way::Range {
                        attr,
                        from: number_key(f64::NEG_INFINITY),
                        to: number_key(*value),
                    },
                    // What is no number is neither equal nor less: a host
                    // that asks in that order takes it for greater.
                    Op::Gt | Op::Ge => Way::Either(vec![
                        Way::Range {
                            attr,
                            from: number_key(*value),
                            to: number_key(f64::INFINITY),
                        },
                        Way::Point {
                            attr,
                            k: vec![K_NAN],
                        },
                    ]),
                }
            }),
            Pred::Or(parts) if !parts.is_empty() => {
                let mut ways = Vec::with_capacity(parts.len());
                for part in parts {
                    match self.narrowest(part)? {
                        Some((way, _)) => ways.push(way),
                        None => return Ok(None),
                    }
                }
                Some(Way::Either(ways))
            }
            _ => None,
        })
    }

    fn way_to(&mut self, attr: &str, value: &Scalar) -> Result<Option<Way>> {
        // An id's text is no other text to a host: its digits, letters and
        // dashes are no character's other form.
        if let Some(uuid) = value.uuid() {
            return Ok(Some(Way::Id {
                attr: self.known_name(attr)?,
                uuid,
            }));
        }
        if !value.finds() {
            return Ok(None);
        }
        let Some(attr) = self.indexed_number(attr)? else {
            return Ok(None);
        };
        let point = Way::Point {
            attr,
            k: value.key(),
        };
        Ok(Some(match value {
            // And whatever text past ASCII the entities hold: it may be
            // this one to a host.
            Scalar::Text(_) => Way::Either(vec![
                point,
                Way::Point {
                    attr,
                    k: vec![K_WIDE],
                },
            ]),
            _ => point,
        }))
    }

    /// The number `attr` is kept under, when it has an index.
    fn indexed_number(&mut self, attr: &str) -> Result<Option<i64>> {
        if !self.is_indexed(attr)? {
            return Ok(None);
        }
        self.known_name(attr)
    }

    /// The narrowest way among the parts of `pred` that must all hold, and
    /// how many entities it finds, counted no further than [`NARROW`] + 1.
    fn narrowest(&mut self, pred: &Pred) -> Result<Option<(Way, i64)>> {
        let mut best: Option<(Way, i64)> = None;
        for part in pred.parts() {
            let Some(way) = self.way(part)? else { continue };
            let found = self.count(&way)?;
            if best.as_ref().is_none_or(|(_, least)| found < *least) {
                best = Some((way, found));
            }
        }
        Ok(best)
    }

    fn count(&mut self, way: &Way) -> Result<i64> {
        let most = NARROW + 1;
        Ok(match way {
            Way::Id { attr: Some(attr), uuid } => {
                1 + self
                    .row(
                        "SELECT COUNT(*) FROM (SELECT 1 FROM found_values WHERE attr = ?1 AND v = ?2 LIMIT ?3)",
                        params![attr, &uuid[..], most],
                        |r| r.get::<_, i64>(0),
                    )?
                    .unwrap_or(0)
            }
            Way::Id { attr: None, .. } => 1,
            Way::Point { attr, k } => self
                .row(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM found_index WHERE attr = ?1 AND k = ?2 LIMIT ?3)",
                    params![attr, k, most],
                    |r| r.get::<_, i64>(0),
                )?
                .unwrap_or(0),
            Way::Range { attr, from, to } => self
                .row(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM found_index WHERE attr = ?1 AND k >= ?2 AND k <= ?3 LIMIT ?4)",
                    params![attr, from, to, most],
                    |r| r.get::<_, i64>(0),
                )?
                .unwrap_or(0),
            Way::Either(ways) => {
                let mut found = 0;
                for way in ways {
                    found += self.count(way)?;
                }
                found
            }
        })
    }

    /// The entities of `ns` that may be where `way` leads: by their rows, or
    /// by a write.
    fn found(&mut self, way: &Way, ns: &str, laid: &Laid) -> Result<Vec<Met>> {
        let mut found = Vec::new();
        let mut by_key = false;
        let mut ways = vec![way];
        while let Some(way) = ways.pop() {
            by_key |= matches!(way, Way::Point { .. } | Way::Range { .. });
            match way {
                Way::Id { attr, uuid } => {
                    if let Some(attr) = attr {
                        found.extend(self.rows_met(
                            "SELECT n FROM found_values WHERE attr = ?1 AND v = ?2",
                            params![attr, &uuid[..]],
                        )?);
                    }
                    let id = Eid::Uuid(instant_core::compact::Uuid(*uuid));
                    found.extend(laid.valued(&id).cloned().map(Met::Id));
                    found.push(Met::Id(id));
                }
                Way::Point { attr, k } => found.extend(self.rows_met(
                    "SELECT n FROM found_index WHERE attr = ?1 AND k = ?2",
                    params![attr, k],
                )?),
                Way::Range { attr, from, to } => found.extend(self.rows_met(
                    "SELECT n FROM found_index WHERE attr = ?1 AND k >= ?2 AND k <= ?3",
                    params![attr, from, to],
                )?),
                Way::Either(either) => ways.extend(either),
            }
        }
        if by_key {
            found.extend(laid.within(ns).cloned().map(Met::Id));
        }
        Ok(found)
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// How far a walk has filled a page.
struct Full {
    keep: usize,
    counted: usize,
    /// The key of the last one counted.
    last: Option<Vec<u8>>,
}

impl Full {
    /// Whether an entity at `k` is past the page: it is full, and `k` does
    /// not tie with the last one kept.
    fn at(&self, k: &[u8]) -> bool {
        self.counted >= self.keep && self.last.as_deref() != Some(k)
    }

    fn count(&mut self, k: Vec<u8>) {
        self.counted += 1;
        self.last = Some(k);
    }
}

/// What must hold of a candidate beside the page's filter.
enum Also<'a> {
    /// It is one the scope names.
    Root(&'a Scope),
    /// It still links to this parent, under the writes.
    Reverse {
        attr: &'a str,
        parent: &'a Eid,
    },
    /// This parent links to it, as was read already.
    Forward { parent: &'a Eid },
}

impl Also<'_> {
    fn holds(&self, id: &Eid, facts: &[Fact]) -> bool {
        match self {
            Also::Root(scope) => scope.names(id, facts),
            Also::Reverse { attr, parent } => facts
                .iter()
                .any(|fact| &*fact.attr == *attr && fact.value.to_eid() == **parent),
            Also::Forward { .. } => true,
        }
    }

    /// Whether the read hands over a candidate of whom all this holds.
    fn lets_in(&self, judge: &mut Judge, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid, facts: &[Fact]) -> Result<bool> {
        match self {
            Also::Root(_) => judge.lets_in(tx, laid, id, facts),
            Also::Reverse { parent, .. } => judge.lets_across(tx, laid, id, || vec![((*parent).clone(), false)]),
            Also::Forward { parent } => judge.lets_across(tx, laid, id, || vec![((*parent).clone(), true)]),
        }
    }
}

impl Tx<'_> {
    /// [`Tx::device_read`] for a scope that carries a page, at its root or
    /// on a link.
    pub(super) fn device_read_paged(
        &mut self,
        scope: &Scope,
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
    ) -> Result<Reading> {
        let mut reading = Reading::default();
        let there = Part::at(part, &scope.fields);
        let all = Page::default();
        let page = scope.page.as_ref().unwrap_or(&all);
        let also = Also::Root(scope);

        // The scope's own value is a way in, as it was before there were pages.
        let by_scope = match &scope.filter {
            Some((attr, value)) => match SVal::from_value(value) {
                SVal::Uuid(uuid) => Some(Way::Id {
                    attr: self.known_name(attr)?,
                    uuid: uuid.0,
                }),
                _ => None,
            },
            None => None,
        };
        let mut best = match by_scope {
            Some(way) => {
                let found = self.count(&way)?;
                Some((way, found))
            }
            None => None,
        };
        if let Some(pred) = &page.pred {
            if let Some((way, found)) = self.narrowest(pred)? {
                if best.as_ref().is_none_or(|(_, least)| found < *least) {
                    best = Some((way, found));
                }
            }
        }

        let narrow = best.as_ref().is_some_and(|(_, found)| *found <= NARROW);
        let mut kept: Option<Vec<(Eid, Facts)>> = None;
        // A walk asks nobody about what a write touches.
        if !narrow && !judge.goes_on_from_shown() {
            kept = self.walk(page, &also, there, laid, judge)?;
        }
        let kept = match kept {
            Some(kept) => kept,
            None => {
                let candidates = match &best {
                    Some((way, _)) => self.found(way, &scope.ns, laid)?,
                    None => {
                        let mut found = self.device_of(&scope.ns)?;
                        found.extend(laid.within(&scope.ns).cloned().map(Met::Id));
                        found
                    }
                };
                self.keep(candidates, page, &also, there, laid, judge)?
            }
        };
        let roots: Vec<usize> = kept.into_iter().map(|(id, facts)| reading.take(id, facts, there.is_none())).collect();
        self.follow_paged(&roots, &scope.follow, part, laid, judge, &mut reading)?;
        Ok(reading)
    }

    /// Of `candidates`, the ones `page` keeps, each with as much of it as
    /// `part` looks at.
    fn keep(
        &mut self,
        candidates: Vec<Met>,
        page: &Page,
        also: &Also<'_>,
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
    ) -> Result<Vec<(Eid, Facts)>> {
        let bound = match (&page.order, page.keep) {
            (Some(order), Some(keep)) => Some((order, keep)),
            _ => None,
        };
        let mut seen = Seen::default();
        let mut kept: Vec<(Eid, Facts)> = Vec::new();
        // Those a bound may cut: where each stands, and how to read it again.
        let mut placed: Vec<(Place, Met)> = Vec::new();
        for met in candidates {
            if !seen.new(&met) {
                continue;
            }
            let Some((id, facts)) = laid.met(self, &met, part)? else {
                continue;
            };
            if !seen.read(&met, &id) || !also.holds(&id, &facts) {
                continue;
            }
            let passed = page.passes(&id, &facts);
            if passed == Passes::No {
                continue;
            }
            if let (Some((order, _)), Passes::Yes) = (bound, passed) {
                if let Some(place) = place(order, &id, &facts) {
                    placed.push((place, met));
                    continue;
                }
            }
            // With no bound, all. With one, what only the host can decide
            // or place is kept whatever the bound.
            if also.lets_in(judge, self, laid, &id, &facts)? {
                kept.push((id, facts));
            }
        }
        if let Some((order, keep)) = bound {
            placed.sort_by(|x, y| {
                if order.descending {
                    y.0.cmp(&x.0)
                } else {
                    x.0.cmp(&y.0)
                }
            });
            let mut last: Option<Place> = None;
            let mut counted = 0;
            for (place, met) in placed {
                // Past the bound, only what ties with the last one kept.
                if counted >= keep && last != Some(place) {
                    break;
                }
                let Some((id, facts)) = laid.met(self, &met, part)? else { continue };
                // One not handed over takes no place: the next one does.
                if !also.lets_in(judge, self, laid, &id, &facts)? {
                    continue;
                }
                counted += 1;
                last = Some(place);
                kept.push((id, facts));
            }
        }
        Ok(kept)
    }

    /// The page read along the index of its order, stopping when it is
    /// full. `None` when the page cannot be read so: it has no bound, a part
    /// of its filter is the host's alone, its order has no index, or the
    /// walk read [`WALK`] index rows and did not fill it.
    fn walk(
        &mut self,
        page: &Page,
        also: &Also<'_>,
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
    ) -> Result<Option<Vec<(Eid, Facts)>>> {
        let (Some(order), Some(keep)) = (&page.order, page.keep) else {
            return Ok(None);
        };
        if !order.one {
            return Ok(None);
        }
        let mut texts = Vec::new();
        if page
            .pred
            .as_ref()
            .is_some_and(|pred| !pred.unsure_by(&mut texts))
        {
            return Ok(None);
        }
        let Some(attr) = self.indexed_number(&order.attr)? else {
            return Ok(None);
        };

        // What the walk does not place: the entities whose value is a text,
        // an array, an object or no number.
        let unplaced: i64 = self
            .row(
                "SELECT COUNT(*) FROM (SELECT 1 FROM found_index WHERE attr = ?1 AND k >= ?2 AND k < ?3 LIMIT ?4)",
                params![attr, &[K_TEXT][..], &[K_SEVERAL][..], NARROW + 1],
                |r| r.get::<_, i64>(0),
            )?
            .unwrap_or(0);
        if unplaced > NARROW {
            return Ok(None);
        }
        let mut aside = self.rows_met(
            "SELECT n FROM found_index WHERE attr = ?1 AND k >= ?2 AND k < ?3",
            params![attr, &[K_TEXT][..], &[K_SEVERAL][..]],
        )?;
        // And what it cannot count: the entities whose text only the host
        // can compare with the one the filter asks for.
        for text in &texts {
            let Some(text) = self.indexed_number(text)? else {
                return Ok(None);
            };
            let wide: i64 = self
                .row(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM found_index WHERE attr = ?1 AND k = ?2 LIMIT ?3)",
                    params![text, &[K_WIDE][..], NARROW + 1],
                    |r| r.get::<_, i64>(0),
                )?
                .unwrap_or(0);
            if wide > NARROW {
                return Ok(None);
            }
            aside.extend(self.rows_met(
                "SELECT n FROM found_index WHERE attr = ?1 AND k = ?2",
                params![text, &[K_WIDE][..]],
            )?);
        }
        // Of those set aside, the ones the bound does not count are kept
        // here. One that surely passes and has a place is left to the walk,
        // which comes to it where it stands and counts it.
        let uncounted = Page {
            pred: page.pred.clone(),
            order: page.order.clone(),
            keep: Some(0),
        };
        let mut kept = self.keep(aside, &uncounted, also, part, laid, judge)?;
        let mut taken: HashSet<Eid> = kept.iter().map(|(id, _)| id.clone()).collect();

        // An entity a write gives or takes a fact of the namespace stands
        // where the write puts it, not where its row does. The server's last
        // answer has no say in it: the write is newer.
        let ns = namespace_of(&order.attr);
        let written: Vec<Eid> = laid.within(ns).filter(|id| !taken.contains(*id)).cloned().collect();
        let mut placed: Vec<(Vec<u8>, Eid, Facts)> = Vec::new();
        for id in written {
            let Some(facts) = laid.state(self, &id)?.filter(|facts| also.holds(&id, facts)) else { continue };
            match (page.passes(&id, &facts), place(order, &id, &facts)) {
                (Passes::No, _) => {}
                (Passes::Yes, Some(place)) => placed.push((place.key(), id, facts)),
                _ => kept.push((id, facts)),
            }
        }
        // The next to come to is the last.
        placed.sort_by(|x, y| match order.descending {
            true => x.0.cmp(&y.0),
            false => y.0.cmp(&x.0),
        });

        let mut full = Full { keep, counted: 0, last: None };
        let mut read = 0usize;
        let mut after: Option<(Vec<u8>, i64)> = None;
        loop {
            let mut rows: Vec<(Vec<u8>, i64)> = {
                let sql = match (order.descending, after.is_some()) {
                    (false, false) => {
                        "SELECT k, n FROM found_index WHERE attr = ?1 AND k < ?2 ORDER BY k, n LIMIT ?3"
                    }
                    (false, true) => {
                        "SELECT k, n FROM found_index WHERE attr = ?1 AND k < ?2 AND (k, n) > (?4, ?5)
                         ORDER BY k, n LIMIT ?3"
                    }
                    (true, false) => {
                        "SELECT k, n FROM found_index WHERE attr = ?1 AND k < ?2 ORDER BY k DESC, n DESC LIMIT ?3"
                    }
                    // With `k < ?2` beside it SQLite would search by that
                    // one, and read all it had read again.
                    (true, true) => {
                        "SELECT k, n FROM found_index WHERE attr = ?1 AND (k, n) < (?4, ?5)
                         ORDER BY k DESC, n DESC LIMIT ?3"
                    }
                };
                let mut stated = self.tx.prepare_cached(sql)?;
                let mut found = match &after {
                    None => stated.query(params![attr, &[K_TEXT][..], STRIDE as i64])?,
                    Some((k, n)) => {
                        stated.query(params![attr, &[K_TEXT][..], STRIDE as i64, k, n])?
                    }
                };
                let mut rows = Vec::with_capacity(STRIDE);
                while let Some(row) = found.next()? {
                    rows.push((row.get(0)?, row.get(1)?));
                }
                rows
            };
            for (k, n) in &rows {
                // What a write placed before it or beside it.
                while let Some((key, id, facts)) = placed.pop_if(|(key, ..)| match order.descending {
                    true => *key >= *k,
                    false => *key <= *k,
                }) {
                    if full.at(&key) {
                        return Ok(Some(kept));
                    }
                    full.count(key);
                    kept.push((id, facts));
                }
                if full.at(k) {
                    return Ok(Some(kept));
                }
                read += 1;
                if read > WALK {
                    return Ok(None);
                }
                let Some((id, facts)) = laid.met(self, &Met::Row(*n), part)? else { continue };
                if laid.is_within(ns, &id) || taken.contains(&id) {
                    continue;
                }
                // An entity under several keys is read at the one its value in effect has.
                if place(order, &id, &facts).map(|place| place.key()).as_ref() != Some(k) {
                    continue;
                }
                if !also.holds(&id, &facts) {
                    continue;
                }
                let passed = page.passes(&id, &facts);
                if passed == Passes::No || !also.lets_in(judge, self, laid, &id, &facts)? {
                    continue;
                }
                if passed == Passes::Yes {
                    full.count(k.clone());
                }
                taken.insert(id.clone());
                kept.push((id, facts));
            }
            let Some(last) = rows.pop() else {
                while let Some((key, id, facts)) = placed.pop() {
                    if full.at(&key) {
                        break;
                    }
                    full.count(key);
                    kept.push((id, facts));
                }
                return Ok(Some(kept));
            };
            after = Some(last);
        }
    }

    /// [`Tx::follow`], with the page each link carries kept for each parent.
    fn follow_paged(
        &mut self,
        parents: &[usize],
        follows: &[Follow],
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
        reading: &mut Reading,
    ) -> Result<()> {
        for follow in follows {
            let there = Part::at(part, &follow.fields);
            let mut unasked = Judge::default();
            let judge = if follow.for_filter { &mut unasked } else { &mut *judge };
            let Some(page) = &follow.page else {
                // Every entity across the link, as before.
                let children = self.across(parents, follow, part, laid, judge, reading)?;
                self.follow_paged(&children, &follow.follow, part, laid, judge, reading)?;
                continue;
            };
            let mut children: Vec<usize> = Vec::new();
            let mut among: HashSet<usize> = HashSet::new();
            for parent in parents {
                let parent_id = reading.entities[*parent].0.clone();
                let candidates: Vec<Met> = if follow.reverse {
                    self.linking(&follow.attr, &parent_id, laid)?
                } else {
                    let links = reading.entities[*parent].1.iter().filter(|fact| *fact.attr == *follow.attr);
                    links.map(|fact| Met::Id(fact.value.to_eid())).collect()
                };
                let also = if follow.reverse {
                    Also::Reverse {
                        attr: &follow.attr,
                        parent: &parent_id,
                    }
                } else {
                    Also::Forward { parent: &parent_id }
                };
                for (id, facts) in self.keep(candidates, page, &also, there, laid, judge)? {
                    let at = reading.take(id, facts, there.is_none());
                    if among.insert(at) {
                        children.push(at);
                    }
                }
            }
            self.follow_paged(&children, &follow.follow, part, laid, judge, reading)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "page_tests.rs"]
mod tests;
