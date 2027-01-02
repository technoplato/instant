//! InstaQL over the compact store.
//!
//! The query is turned into the same patterns `crate::instaql` makes (its
//! pattern builders are used as they are), then:
//!
//! 1. **Compiled once.** Each pattern's variables become numbered slots and
//!    its attribute ids become the store's numbers, so matching a triple
//!    compares integers and 24-byte values, not strings in hash maps. A
//!    nested query is compiled once and run for each parent with the parent
//!    bound, not rebuilt per parent.
//! 2. **Matched in place.** Bindings live in one flat table per step. No map
//!    is cloned per triple and no triple is copied out of the store.
//! 3. **Answered with shared rows.** A [`Row`] points at the entity's triples
//!    in the store. Building a result of N rows allocates one table of N
//!    pointers; a row that did not change is the same pointer as last time.
//!
//! [`Snapshot::to_value`] gives exactly what `instaql::query` returns for the
//! same triples and query (`tests/compact_store_parity.rs`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::instaql as iq;
use crate::store::sql_like_match;
use crate::value::Value;

use super::store::{AttrSym, CompactStore, Datom, Datoms, CHANGES_KEPT};
use super::val::{value_to_json, Eid, SVal};

// ---------------------------------------------------------------------------
// The answer
// ---------------------------------------------------------------------------

/// Which of an entity's attributes a row shows, and under what names.
#[derive(Debug, Default)]
pub struct Shape {
    /// (attribute, field name), sorted by attribute.
    fields: Vec<(AttrSym, Arc<str>)>,
}

/// One row of a result: an entity, its triples as the store holds them, and
/// the rows of its nested queries.
#[derive(Clone, Debug)]
pub struct Row {
    pub id: Eid,
    pub datoms: Datoms,
    pub children: Vec<Child>,
}

/// A nested query's rows under one parent.
#[derive(Clone, Debug)]
pub struct Child {
    pub label: Arc<str>,
    pub rows: Rows,
    /// The link holds one entity: shown as that row (or null), not a list.
    pub singular: bool,
    /// The catalog says that the link holds one entity at the most, however
    /// it is shown.
    pub holds_one: bool,
}

/// The rows of one entity type, in the query's order.
#[derive(Clone, Debug, Default)]
pub struct Rows {
    pub shape: Arc<Shape>,
    pub rows: RowList,
}

/// The rows of one list of an answer, in order.
///
/// A query run whole makes its list in one go. An answer kept in step
/// holds its rows in pieces, and two answers of one kept query share every
/// piece no change touched: the next answer costs the pieces that changed,
/// not the length of the list, and [`RowList::shared_prefix`] and
/// [`RowList::shared_suffix`] say which rows are untouched without one of
/// them being read.
#[derive(Clone, Debug, Default)]
pub struct RowList(Held);

#[derive(Clone, Debug)]
enum Held {
    /// A list made in one go.
    Owned(Vec<Row>),
    /// The first `len` rows of one shared list.
    One { rows: Arc<Vec<Row>>, len: usize },
    /// The first `len` rows of these pieces, each with the count of rows up
    /// to its end. No piece is empty, and the last one shows a row.
    Many { pieces: Vec<(usize, Arc<Vec<Row>>)>, len: usize },
}

impl Default for Held {
    fn default() -> Held {
        Held::Owned(Vec::new())
    }
}

/// The rows of a [`RowList`], in order.
pub struct RowIter<'a> {
    now: std::slice::Iter<'a, Row>,
    rest: std::slice::Iter<'a, (usize, Arc<Vec<Row>>)>,
    left: usize,
}

impl<'a> Iterator for RowIter<'a> {
    type Item = &'a Row;

    #[inline]
    fn next(&mut self) -> Option<&'a Row> {
        if self.left == 0 {
            return None;
        }
        loop {
            if let Some(row) = self.now.next() {
                self.left -= 1;
                return Some(row);
            }
            self.now = self.rest.next()?.1.iter();
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for RowIter<'_> {}

impl RowList {
    /// One shared list, shown whole. An empty one holds nothing.
    fn one(rows: Vec<Row>) -> RowList {
        if rows.is_empty() {
            return RowList::default();
        }
        RowList(Held::One {
            len: rows.len(),
            rows: Arc::new(rows),
        })
    }

    pub fn len(&self) -> usize {
        match &self.0 {
            Held::Owned(rows) => rows.len(),
            Held::One { len, .. } | Held::Many { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The row at `index`. `None` past the last row.
    pub fn get(&self, index: usize) -> Option<&Row> {
        match &self.0 {
            Held::Owned(rows) => rows.get(index),
            Held::One { rows, len } => rows.get(index).filter(|_| index < *len),
            Held::Many { pieces, len } => {
                if index >= *len {
                    return None;
                }
                let at = pieces.partition_point(|(end, _)| *end <= index);
                let (end, rows) = pieces.get(at)?;
                rows.get(index + rows.len() - end)
            }
        }
    }

    pub fn first(&self) -> Option<&Row> {
        self.get(0)
    }

    pub fn last(&self) -> Option<&Row> {
        self.len().checked_sub(1).and_then(|at| self.get(at))
    }

    pub fn iter(&self) -> RowIter<'_> {
        match &self.0 {
            Held::Owned(rows) => RowIter {
                now: rows.iter(),
                rest: <&[(usize, Arc<Vec<Row>>)]>::default().iter(),
                left: rows.len(),
            },
            Held::One { rows, len } => RowIter {
                now: rows.iter(),
                rest: <&[(usize, Arc<Vec<Row>>)]>::default().iter(),
                left: (*len).min(rows.len()),
            },
            Held::Many { pieces, len } => RowIter {
                now: <&[Row]>::default().iter(),
                rest: pieces.iter(),
                left: *len,
            },
        }
    }

    /// How many rows from the start are the same rows in both lists, told
    /// without one being read: the rows of the pieces both lists share. Two
    /// answers of one kept query share every piece no change touched. `0`
    /// for lists that share nothing, which says nothing about their rows.
    pub fn shared_prefix(&self, other: &RowList) -> usize {
        match (&self.0, &other.0) {
            (Held::One { rows: a, len: a_len }, Held::One { rows: b, len: b_len }) if Arc::ptr_eq(a, b) => {
                (*a_len).min(*b_len)
            }
            (Held::Many { pieces: a, len: a_len }, Held::Many { pieces: b, len: b_len }) => {
                let mut same = 0;
                for ((end, mine), (_, theirs)) in a.iter().zip(b) {
                    if !Arc::ptr_eq(mine, theirs) {
                        break;
                    }
                    same = *end;
                }
                same.min(*a_len).min(*b_len)
            }
            _ => 0,
        }
    }

    /// How many rows from the end are the same rows in both lists, told
    /// without one being read. See [`RowList::shared_prefix`]; the two may
    /// overlap, as they do for a list held against itself.
    pub fn shared_suffix(&self, other: &RowList) -> usize {
        match (&self.0, &other.0) {
            (Held::One { rows: a, len: a_len }, Held::One { rows: b, len: b_len })
                if Arc::ptr_eq(a, b) && a_len == b_len =>
            {
                *a_len
            }
            (Held::Many { pieces: a, len: a_len }, Held::Many { pieces: b, len: b_len }) => {
                let (Some((a_end, a_last)), Some((b_end, b_last))) = (a.last(), b.last()) else {
                    return 0;
                };
                // The last piece of each may show only its first rows: the
                // same rows when as many of the same piece are hidden.
                let hidden = a_end - a_len;
                if !Arc::ptr_eq(a_last, b_last) || hidden != b_end - b_len {
                    return 0;
                }
                let mut same = a_last.len() - hidden;
                for ((_, mine), (_, theirs)) in a.iter().rev().zip(b.iter().rev()).skip(1) {
                    if !Arc::ptr_eq(mine, theirs) {
                        break;
                    }
                    same += mine.len();
                }
                same
            }
            _ => 0,
        }
    }
}

impl std::ops::Index<usize> for RowList {
    type Output = Row;

    fn index(&self, index: usize) -> &Row {
        match self.get(index) {
            Some(row) => row,
            None => panic!("row {index} of a list of {}", self.len()),
        }
    }
}

impl From<Vec<Row>> for RowList {
    fn from(rows: Vec<Row>) -> RowList {
        RowList(Held::Owned(rows))
    }
}

impl FromIterator<Row> for RowList {
    fn from_iter<I: IntoIterator<Item = Row>>(rows: I) -> RowList {
        RowList(Held::Owned(rows.into_iter().collect()))
    }
}

impl<'a> IntoIterator for &'a RowList {
    type Item = &'a Row;
    type IntoIter = RowIter<'a>;

    fn into_iter(self) -> RowIter<'a> {
        self.iter()
    }
}

/// A query's whole answer.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    /// One entry per top-level key of the query, in the key's order.
    pub data: Vec<(String, Rows)>,
    pub page_info: Option<Value>,
}

impl Shape {
    /// Calls `f` with each (field name, value) a row shows, in attribute
    /// order; for an attribute with several values the last one named wins,
    /// as it does when the row is turned into an object.
    #[inline]
    fn for_each_field<'a>(&'a self, datoms: &'a [Datom], mut f: impl FnMut(&'a Arc<str>, &'a SVal)) {
        let fields = &self.fields;
        let mut at = 0;
        for d in datoms {
            while at < fields.len() && fields[at].0 < d.a {
                at += 1;
            }
            // More than one field may show the same attribute.
            let mut same = at;
            while same < fields.len() && fields[same].0 == d.a {
                f(&fields[same].1, &d.v);
                same += 1;
            }
        }
    }
}

impl Row {
    fn to_value(&self, shape: &Shape) -> Value {
        let mut map = BTreeMap::new();
        shape.for_each_field(&self.datoms, |label, v| {
            map.insert(label.to_string(), v.to_value());
        });
        for child in &self.children {
            map.insert(child.label.to_string(), child.to_value());
        }
        Value::Object(map)
    }

    fn to_json(&self, shape: &Shape) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        shape.for_each_field(&self.datoms, |label, v| {
            map.insert(label.to_string(), v.to_json());
        });
        for child in &self.children {
            map.insert(child.label.to_string(), child.to_json());
        }
        serde_json::Value::Object(map)
    }

    /// Whether the two rows show the same thing. `same_shape`: the two
    /// shapes name the same fields.
    fn shows_same(&self, shape: &Shape, other: &Row, other_shape: &Shape, same_shape: bool) -> bool {
        if self.id != other.id || self.children.len() != other.children.len() {
            return false;
        }
        let same_fields = (same_shape && Arc::ptr_eq(&self.datoms, &other.datoms)) || {
            let mut mine: Vec<(&str, &SVal)> = Vec::new();
            shape.for_each_field(&self.datoms, |label, v| put_field(&mut mine, label, v));
            let mut theirs: Vec<(&str, &SVal)> = Vec::new();
            other_shape.for_each_field(&other.datoms, |label, v| put_field(&mut theirs, label, v));
            mine.sort_by(|a, b| a.0.cmp(b.0));
            theirs.sort_by(|a, b| a.0.cmp(b.0));
            mine.len() == theirs.len() && mine.iter().zip(&theirs).all(|(a, b)| a.0 == b.0 && shown_same(a.1, b.1))
        };
        same_fields
            && self.children.iter().zip(&other.children).all(|(a, b)| {
                a.label == b.label && a.singular == b.singular && a.holds_one == b.holds_one && a.rows == b.rows
            })
    }
}

fn put_field<'a>(fields: &mut Vec<(&'a str, &'a SVal)>, label: &'a Arc<str>, v: &'a SVal) {
    match fields.iter_mut().find(|(l, _)| *l == &**label) {
        Some(held) => held.1 = v,
        None => fields.push((label, v)),
    }
}

/// Whether two values read the same to a subscriber: as their JSON would
/// compare (an integer is not the float of the same size).
fn shown_same(a: &SVal, b: &SVal) -> bool {
    match (a, b) {
        (SVal::Int(x), SVal::Int(y)) => x == y,
        (SVal::Float(x), SVal::Float(y)) => x.0 == y.0 || x.0.to_bits() == y.0.to_bits(),
        (SVal::Int(_), SVal::Float(_)) | (SVal::Float(_), SVal::Int(_)) => false,
        (SVal::Json(x), SVal::Json(y)) => Arc::ptr_eq(x, y) || value_to_json(x) == value_to_json(y),
        _ => a == b,
    }
}

impl Child {
    fn to_value(&self) -> Value {
        if self.singular {
            self.rows.rows.first().map_or(Value::Null, |row| row.to_value(&self.rows.shape))
        } else {
            self.rows.to_value()
        }
    }

    fn to_json(&self) -> serde_json::Value {
        if self.singular {
            self.rows
                .rows
                .first()
                .map_or(serde_json::Value::Null, |row| row.to_json(&self.rows.shape))
        } else {
            self.rows.to_json()
        }
    }
}

impl Rows {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The rows as a list of objects (`instaql::query`'s shape).
    pub fn to_value(&self) -> Value {
        Value::Array(self.rows.iter().map(|row| row.to_value(&self.shape)).collect())
    }

    /// The rows as JSON for a subscriber.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::Value::Array(self.rows.iter().map(|row| row.to_json(&self.shape)).collect())
    }

    /// One row as JSON.
    pub fn row_json(&self, index: usize) -> Option<serde_json::Value> {
        self.rows.get(index).map(|row| row.to_json(&self.shape))
    }

    /// A row's id, as text. `None` past the last row.
    pub fn id(&self, index: usize) -> Option<String> {
        let row = self.rows.get(index)?;
        row.id.to_text()
    }

    /// When the server created a row: the time of the row's `id` triple, in
    /// milliseconds by the server's clock. It is what the order
    /// `serverCreatedAt` sorts by and the last part of the row's cursor.
    /// `None` for a row written locally that the server has not passed.
    pub fn created_at(&self, index: usize) -> Option<i64> {
        let row = self.rows.get(index)?;
        let id_attr = self.shape.fields.iter().find(|(_, label)| &**label == "id")?.0;
        row.datoms.iter().find(|d| d.a == id_attr).and_then(Datom::time)
    }

    /// A field of a row, by name: its value as the store holds it.
    pub fn field<'a>(&'a self, index: usize, name: &str) -> Option<&'a SVal> {
        let row = self.rows.get(index)?;
        let mut found = None;
        self.shape.for_each_field(&row.datoms, |label, v| {
            if &**label == name {
                found = Some(v);
            }
        });
        found
    }

    /// Calls `f` with each (field name, value) row `index` shows, in
    /// attribute order, reading the store's triples where they lie. An
    /// attribute with several values is named once a value; the last one is
    /// what the row shows, as [`Rows::field`] and the row's JSON have it.
    /// Calls nothing past the last row.
    #[inline]
    pub fn for_each_field<'a>(&'a self, index: usize, mut f: impl FnMut(&'a str, &'a SVal)) {
        let Some(row) = self.rows.get(index) else {
            return;
        };
        self.shape.for_each_field(&row.datoms, |label, v| f(label, v));
    }

    /// [`Rows::for_each_field`], for a row of these rows already in hand.
    #[inline]
    pub fn for_each_field_of<'a>(&'a self, row: &'a Row, mut f: impl FnMut(&'a str, &'a SVal)) {
        self.shape.for_each_field(&row.datoms, |label, v| f(label, v));
    }

    /// Whether these rows and `other`'s show the same fields under the same
    /// names. Two answers of one kept query do, and say so without a field
    /// being read. Ask once, then pass it to [`Rows::row_shows_same`].
    pub fn names_same_fields(&self, other: &Rows) -> bool {
        Arc::ptr_eq(&self.shape, &other.shape) || self.shape.fields == other.shape.fields
    }

    /// Whether row `index` here and row `other_index` of `other` read the
    /// same to a subscriber: the same id, fields and nested rows. A row that
    /// is the same shared triples is equal without being read. `same_fields`
    /// is [`Rows::names_same_fields`] of the two. `false` past either end.
    pub fn row_shows_same(&self, index: usize, other: &Rows, other_index: usize, same_fields: bool) -> bool {
        match (self.rows.get(index), other.rows.get(other_index)) {
            (Some(a), Some(b)) => a.shows_same(&self.shape, b, &other.shape, same_fields),
            _ => false,
        }
    }
}

/// Two results are equal when a subscriber would see no difference: the same
/// rows in the same order showing the same fields. A row that is the same
/// shared triples is equal without being read.
impl PartialEq for Rows {
    fn eq(&self, other: &Rows) -> bool {
        if self.rows.len() != other.rows.len() {
            return false;
        }
        // Two answers of one kept query show the same fields: asked once,
        // not once a row.
        let same_fields = Arc::ptr_eq(&self.shape, &other.shape) || self.shape.fields == other.shape.fields;
        // Rows in pieces both lists share are the same rows: not read.
        let shared = if same_fields { self.rows.shared_prefix(&other.rows) } else { 0 };
        (shared..self.rows.len()).all(|at| match (self.rows.get(at), other.rows.get(at)) {
            (Some(a), Some(b)) => a.shows_same(&self.shape, b, &other.shape, same_fields),
            _ => false,
        })
    }
}

impl PartialEq for Snapshot {
    fn eq(&self, other: &Snapshot) -> bool {
        self.data == other.data
    }
}

impl Snapshot {
    /// What `instaql::query` returns as `data`: `{"todos": [{..}, ..]}`.
    pub fn to_value(&self) -> Value {
        Value::Object(self.data.iter().map(|(k, rows)| (k.clone(), rows.to_value())).collect())
    }

    /// The same as JSON for a subscriber.
    pub fn to_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        for (k, rows) in &self.data {
            map.insert(k.clone(), rows.to_json());
        }
        serde_json::Value::Object(map)
    }

    /// The rows of one top-level key.
    pub fn rows(&self, key: &str) -> Option<&Rows> {
        self.data.iter().find(|(k, _)| k == key).map(|(_, rows)| rows)
    }

    /// How many rows the answer holds at its top level.
    pub fn row_count(&self) -> usize {
        self.data.iter().map(|(_, rows)| rows.len()).sum()
    }
}

// ---------------------------------------------------------------------------
// Compiled patterns
// ---------------------------------------------------------------------------

enum ETerm {
    Any,
    Var(usize),
    Is(Eid),
    Never,
}

enum ATerm {
    Any,
    Var(usize),
    Is(AttrSym),
    Never,
}

enum VTerm {
    Any,
    Var(usize),
    Is(SVal),
    Filter(Filter),
    Never,
}

enum TTerm {
    Any,
    Var(usize),
    Is(SVal),
    Never,
}

struct Pattern {
    e: ETerm,
    a: ATerm,
    v: VTerm,
    t: TTerm,
}

enum Clause {
    Pattern(Pattern),
    /// Any of the alternatives: their matches together.
    Or(Vec<Vec<Clause>>),
    /// Every alternative in turn.
    And(Vec<Vec<Clause>>),
    /// A clause of a shape this engine does not know: it restricts nothing.
    Pass,
}

#[derive(Clone, Copy)]
enum CmpOp {
    Is,
    IsNot,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// A condition on a triple's value (`store::triples_by_value`).
enum Filter {
    Not(SVal),
    IsNull {
        attr: Option<String>,
        is_null: bool,
        reverse: bool,
    },
    Like {
        pattern: String,
        case_sensitive: bool,
    },
    /// Asked of a date, both sides are the moments they name.
    Cmp {
        op: CmpOp,
        val: Option<SVal>,
        is_date: bool,
    },
    In {
        values: Vec<SVal>,
        is_date: bool,
    },
    All,
}

const ARG_MAP_KEYS: [&str; 5] = ["in", "$in", "$not", "$isNull", "$comparator"];

fn is_args_map(v: &Value) -> bool {
    v.as_object()
        .is_some_and(|obj| ARG_MAP_KEYS.iter().any(|key| obj.contains_key(*key)))
}

fn is_variable(v: &Value) -> bool {
    v.as_str().is_some_and(|s| s.starts_with('?'))
}

impl Filter {
    fn parse(v: &Value) -> Filter {
        if let Some(not) = v.get("$not") {
            return Filter::Not(SVal::from_value(not));
        }
        if let Some(is_null) = v.get("$isNull") {
            return Filter::IsNull {
                attr: is_null.get("attrId").and_then(Value::as_str).map(str::to_string),
                is_null: is_null.get("isNull").and_then(Value::as_bool).unwrap_or(false),
                reverse: is_null.get("reverse").and_then(Value::as_bool).unwrap_or(false),
            };
        }
        if v.get("$comparator").is_some() {
            let val = v.get("$val");
            let is_date = v.get("$is_date").and_then(Value::as_bool).unwrap_or(false);
            let named = |v: &Value| match SVal::from_value(v) {
                v if is_date => comparable_date(v),
                v => v,
            };
            let cmp = |op: CmpOp| Filter::Cmp { op, val: val.map(named), is_date };
            return match v.get("$op_type").and_then(Value::as_str).unwrap_or("") {
                "like" | "ilike" => Filter::Like {
                    pattern: val.and_then(Value::as_str).unwrap_or("").to_string(),
                    case_sensitive: v.get("$case_sensitive").and_then(Value::as_bool).unwrap_or(true),
                },
                "is" => cmp(CmpOp::Is),
                "not" => cmp(CmpOp::IsNot),
                "gt" => cmp(CmpOp::Gt),
                "gte" => cmp(CmpOp::Gte),
                "lt" => cmp(CmpOp::Lt),
                "lte" => cmp(CmpOp::Lte),
                "in" => Filter::In {
                    values: val.and_then(Value::as_array).into_iter().flatten().map(named).collect(),
                    is_date,
                },
                _ => Filter::All,
            };
        }
        match v.get("$in").or_else(|| v.get("in")).and_then(Value::as_array) {
            Some(values) => Filter::In {
                values: values.iter().map(SVal::from_value).collect(),
                is_date: false,
            },
            None => Filter::All,
        }
    }

    fn passes(&self, store: &CompactStore, candidate: &SVal) -> bool {
        match self {
            Filter::Not(v) => candidate != v,
            Filter::IsNull { attr, is_null, reverse } => {
                let Some(attr) = attr else { return false };
                let sym = store.attr_sym(attr);
                let value_is_null = if *reverse {
                    match sym {
                        Some(sym) => !store.links_to(&candidate.to_eid()).iter().any(|(a, _)| *a == sym),
                        None => true,
                    }
                } else {
                    match sym.and_then(|sym| store.entity(&candidate.to_eid()).map(|d| (sym, d))) {
                        Some((sym, datoms)) => {
                            let values = CompactStore::values_of(datoms, sym);
                            values.is_empty() || values.iter().any(|d| d.v.is_null())
                        }
                        None => true,
                    }
                };
                *is_null == value_is_null
            }
            Filter::Like { pattern, case_sensitive } => candidate
                .with_str(|s| sql_like_match(s, pattern, *case_sensitive))
                .unwrap_or(false),
            Filter::Cmp { op, val, is_date } => {
                let Some(val) = val else { return false };
                let held = &*by_moment(candidate, *is_date);
                match op {
                    CmpOp::Is => held == val,
                    CmpOp::IsNot => held != val,
                    // On neither side (`instaql::compares`).
                    _ if !held.is_of_one_kind_with(val) => false,
                    CmpOp::Gt => held > val,
                    CmpOp::Gte => held >= val,
                    CmpOp::Lt => held < val,
                    CmpOp::Lte => held <= val,
                }
            }
            Filter::In { values, is_date } => {
                let held = &*by_moment(candidate, *is_date);
                values.iter().any(|v| v == held)
            }
            Filter::All => true,
        }
    }
}

/// What a stored value is compared by: the moment a date names, else itself.
fn by_moment(v: &SVal, is_date: bool) -> Cow<'_, SVal> {
    if is_date {
        Cow::Owned(comparable_date(v.clone()))
    } else {
        Cow::Borrowed(v)
    }
}

/// The variables of a query, each given a slot.
#[derive(Default)]
struct Vars {
    names: Vec<String>,
}

impl Vars {
    fn slot(&mut self, name: &str) -> usize {
        match self.names.iter().position(|n| n == name) {
            Some(i) => i,
            None => {
                self.names.push(name.to_string());
                self.names.len() - 1
            }
        }
    }

    fn find(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n == name)
    }
}

fn compile_pattern(store: &CompactStore, vars: &mut Vars, parts: &[Value]) -> Pattern {
    let never = Pattern {
        e: ETerm::Never,
        a: ATerm::Any,
        v: VTerm::Any,
        t: TTerm::Any,
    };
    // A triple has four parts: a longer pattern matches none.
    if parts.len() > 4 {
        return never;
    }
    let e = match parts.first() {
        None => ETerm::Any,
        Some(p) if is_variable(p) => ETerm::Var(vars.slot(p.as_str().unwrap_or(""))),
        Some(Value::Object(_)) => ETerm::Never,
        Some(p) => ETerm::Is(Eid::from_value(p)),
    };
    let a = match parts.get(1) {
        None => ATerm::Any,
        Some(p) if is_variable(p) => ATerm::Var(vars.slot(p.as_str().unwrap_or(""))),
        Some(Value::String(id)) => match store.attr_sym(id) {
            Some(sym) => ATerm::Is(sym),
            None => ATerm::Never,
        },
        Some(_) => ATerm::Never,
    };
    let v = match parts.get(2) {
        None => VTerm::Any,
        Some(p) if is_variable(p) => VTerm::Var(vars.slot(p.as_str().unwrap_or(""))),
        Some(p @ Value::Object(_)) => {
            if is_args_map(p) {
                VTerm::Filter(Filter::parse(p))
            } else {
                VTerm::Never
            }
        }
        Some(p) => VTerm::Is(SVal::from_value(p)),
    };
    let t = match parts.get(3) {
        None => TTerm::Any,
        Some(p) if is_variable(p) => TTerm::Var(vars.slot(p.as_str().unwrap_or(""))),
        Some(p @ Value::Object(_)) => {
            if is_args_map(p) {
                TTerm::Any
            } else {
                TTerm::Never
            }
        }
        Some(p) => TTerm::Is(SVal::from_value(p)),
    };
    Pattern { e, a, v, t }
}

fn compile_clauses(store: &CompactStore, vars: &mut Vars, clauses: &[Value]) -> Vec<Clause> {
    clauses.iter().map(|c| compile_clause(store, vars, c)).collect()
}

fn compile_clause(store: &CompactStore, vars: &mut Vars, clause: &Value) -> Clause {
    let lists_of = |key: &str| clause.get(key).and_then(|c| c.get("patterns")).and_then(Value::as_array);
    let mut compile_lists = |lists: &Vec<Value>| -> Vec<Vec<Clause>> {
        lists
            .iter()
            .filter_map(Value::as_array)
            .map(|list| compile_clauses(store, vars, list))
            .collect()
    };
    if let Some(lists) = lists_of("or") {
        return Clause::Or(compile_lists(lists));
    }
    if let Some(lists) = lists_of("and") {
        return Clause::And(compile_lists(lists));
    }
    match clause.as_array() {
        Some(parts) => Clause::Pattern(compile_pattern(store, vars, parts)),
        None => Clause::Pass,
    }
}

// ---------------------------------------------------------------------------
// Matching
// ---------------------------------------------------------------------------

/// A table of bindings: `count` rows of `width` slots each.
#[derive(Clone)]
struct Bindings {
    width: usize,
    count: usize,
    slots: Vec<Option<SVal>>,
}

impl Bindings {
    fn empty(width: usize) -> Bindings {
        Bindings {
            width,
            count: 0,
            slots: Vec::new(),
        }
    }

    /// One row with nothing bound.
    fn one(width: usize) -> Bindings {
        Bindings {
            width,
            count: 1,
            slots: vec![None; width],
        }
    }

    #[inline]
    fn row(&self, i: usize) -> &[Option<SVal>] {
        &self.slots[i * self.width..(i + 1) * self.width]
    }

    fn append(&mut self, mut other: Bindings) {
        self.count += other.count;
        self.slots.append(&mut other.slots);
    }
}

/// A variable bound to an object never matches again: the engine this
/// follows reads an object in a pattern as a condition, not a value.
#[inline]
fn bound_matches(bound: &SVal, actual: &SVal) -> bool {
    if let SVal::Json(v) = bound {
        if v.is_object() {
            return false;
        }
    }
    bound == actual
}

fn eval_clauses(store: &CompactStore, clauses: &[Clause], mut current: Bindings) -> Bindings {
    for clause in clauses {
        current = match clause {
            Clause::Pattern(pattern) => {
                let mut out = Bindings::empty(current.width);
                // A pattern usually keeps each row it is given, once: room
                // for that is made in one piece, not by doubling.
                if current.count > 1 {
                    out.slots.reserve(current.count * current.width);
                }
                for i in 0..current.count {
                    eval_pattern(store, pattern, current.row(i), &mut out);
                }
                out
            }
            Clause::Or(alternatives) => {
                let mut out = Bindings::empty(current.width);
                for alternative in alternatives {
                    out.append(eval_clauses(store, alternative, current.clone()));
                }
                out
            }
            Clause::And(alternatives) => {
                let mut all = current;
                for alternative in alternatives {
                    all = eval_clauses(store, alternative, all);
                }
                all
            }
            Clause::Pass => current,
        };
        if current.count == 0 {
            break;
        }
    }
    current
}

/// Every way `pattern` matches the store under one row of bindings, each
/// added to `out` as that row with the pattern's variables bound.
fn eval_pattern(store: &CompactStore, pattern: &Pattern, row: &[Option<SVal>], out: &mut Bindings) {
    // What each part is under these bindings: fixed, or free to bind.
    let (e_is, e_free): (Option<Eid>, Option<usize>) = match &pattern.e {
        ETerm::Never => return,
        ETerm::Any => (None, None),
        ETerm::Is(id) => (Some(id.clone()), None),
        ETerm::Var(slot) => match &row[*slot] {
            Some(bound) => (Some(bound.to_eid()), None),
            None => (None, Some(*slot)),
        },
    };
    let (a_is, a_free): (Option<AttrSym>, Option<usize>) = match &pattern.a {
        ATerm::Never => return,
        ATerm::Any => (None, None),
        ATerm::Is(sym) => (Some(*sym), None),
        ATerm::Var(slot) => match &row[*slot] {
            Some(bound) => match bound.with_str(|id| store.attr_sym(id)).flatten() {
                Some(sym) => (Some(sym), None),
                None => return,
            },
            None => (None, Some(*slot)),
        },
    };
    let (v_is, v_filter, v_free): (Option<&SVal>, Option<&Filter>, Option<usize>) = match &pattern.v {
        VTerm::Never => return,
        VTerm::Any => (None, None, None),
        VTerm::Is(v) => (Some(v), None, None),
        VTerm::Filter(filter) => (None, Some(filter), None),
        VTerm::Var(slot) => match &row[*slot] {
            Some(bound) => {
                if matches!(bound, SVal::Json(v) if v.is_object()) {
                    return;
                }
                (Some(bound), None, None)
            }
            None => (None, None, Some(*slot)),
        },
    };
    let (t_is, t_free): (Option<&SVal>, Option<usize>) = match &pattern.t {
        TTerm::Never => return,
        TTerm::Any => (None, None),
        TTerm::Is(t) => (Some(t), None),
        TTerm::Var(slot) => match &row[*slot] {
            Some(bound) => (Some(bound), None),
            None => (None, Some(*slot)),
        },
    };

    // A scan of every entity for one attribute: about one match each.
    if e_is.is_none() && a_is.is_some() && v_is.is_none() && v_filter.is_none() {
        out.slots.reserve(store.entity_count() * out.width);
    }

    let mut emit = |id: &Eid, d: &Datom| {
        if let Some(v) = v_is {
            if d.v != *v {
                return;
            }
        }
        if let Some(filter) = v_filter {
            if !filter.passes(store, &d.v) {
                return;
            }
        }
        if let Some(t) = t_is {
            if !bound_matches(t, &store.time_of(d)) {
                return;
            }
        }
        let base = out.slots.len();
        out.slots.extend_from_slice(row);
        let new = &mut out.slots[base..];
        let mut ok = true;
        // In the pattern's order, so a variable named twice binds at its
        // first place and is checked at its second.
        if let Some(slot) = e_free {
            new[slot] = Some(id.to_sval());
        }
        if let Some(slot) = a_free {
            let a = SVal::string(store.attr_id(d.a));
            match &new[slot] {
                Some(bound) => ok &= bound_matches(bound, &a),
                None => new[slot] = Some(a),
            }
        }
        if let Some(slot) = v_free {
            match &new[slot] {
                Some(bound) => ok &= bound_matches(bound, &d.v),
                None => new[slot] = Some(d.v.clone()),
            }
        }
        if let Some(slot) = t_free {
            let t = store.time_of(d);
            match &new[slot] {
                Some(bound) => ok &= bound_matches(bound, &t),
                None => new[slot] = Some(t),
            }
        }
        if ok {
            out.count += 1;
        } else {
            out.slots.truncate(base);
        }
    };

    let of_attr = |datoms: &'_ Datoms| -> std::ops::Range<usize> {
        match a_is {
            Some(sym) => {
                let start = datoms.partition_point(|d| d.a < sym);
                start..start + datoms[start..].partition_point(|d| d.a == sym)
            }
            None => 0..datoms.len(),
        }
    };

    match &e_is {
        Some(id) => {
            if let Some(datoms) = store.entity(id) {
                for d in &datoms[of_attr(datoms)] {
                    emit(id, d);
                }
            }
        }
        None => match (a_is, v_is) {
            // Who links to this entity: the reverse-link index answers it.
            (Some(sym), Some(target)) if store.attr_is_link(sym) && !target.is_null() => {
                for (a, source) in store.links_to(&target.to_eid()) {
                    if *a != sym {
                        continue;
                    }
                    if let Some(datoms) = store.entity(source) {
                        for d in &datoms[of_attr(datoms)] {
                            emit(source, d);
                        }
                    }
                }
            }
            _ => {
                for (id, datoms) in store.entities() {
                    for d in &datoms[of_attr(datoms)] {
                        emit(id, d);
                    }
                }
            }
        },
    }
}

impl CompactStore {
    /// `store::get_triples`: the triples matching `[e, a, v]`, each part a
    /// value, a variable (a string starting with `?`) or null for any.
    pub fn get_triples(&self, pattern: &[Value]) -> Vec<Vec<Value>> {
        // Here a null part means "any", as a variable does.
        let parts: Vec<Value> = pattern
            .iter()
            .take(3)
            .map(|p| if p.is_null() { Value::String("?_".into()) } else { p.clone() })
            .collect();
        let mut vars = Vars::default();
        let mut compiled = compile_pattern(self, &mut vars, &parts);
        // Each part is matched alone: a variable named twice binds nothing.
        if matches!(compiled.e, ETerm::Var(_)) {
            compiled.e = ETerm::Any;
        }
        if matches!(compiled.a, ATerm::Var(_)) {
            compiled.a = ATerm::Any;
        }
        if matches!(compiled.v, VTerm::Var(_)) {
            compiled.v = VTerm::Any;
        }
        let mut out = Vec::new();
        self.for_each_match(&compiled, |id, d| out.push(self.triple(id, d)));
        out
    }

    fn for_each_match(&self, pattern: &Pattern, mut f: impl FnMut(&Eid, &Datom)) {
        let a_is = match &pattern.a {
            ATerm::Is(sym) => Some(*sym),
            ATerm::Never => return,
            _ => None,
        };
        let passes = |d: &Datom| match &pattern.v {
            VTerm::Is(v) => d.v == *v,
            VTerm::Filter(filter) => filter.passes(self, &d.v),
            VTerm::Never => false,
            _ => true,
        };
        let mut visit = |id: &Eid, datoms: &Datoms| {
            let range = match a_is {
                Some(sym) => CompactStore::values_of(datoms, sym),
                None => &datoms[..],
            };
            for d in range.iter().filter(|d| passes(d)) {
                f(id, d);
            }
        };
        match &pattern.e {
            ETerm::Never => {}
            ETerm::Is(id) => {
                if let Some(datoms) = self.entity(id) {
                    visit(id, datoms);
                }
            }
            _ => {
                for (id, datoms) in self.entities() {
                    visit(id, datoms);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The query plan
// ---------------------------------------------------------------------------

/// One level of a query, compiled: how to find its rows, order them and
/// show them, and the levels nested under it.
struct Plan {
    /// `None`: an attribute the query names does not exist, so it has no rows.
    exec: Option<Exec>,
    children: Vec<ChildPlan>,
}

struct ChildJoin {
    /// The link attribute's symbol in `store`, if the store has met it yet.
    link_sym: Option<AttrSym>,
    /// `true`: parent holds `(parent, link_sym, child)`;
    /// `false`: child holds `(child, link_sym, parent)`.
    forward: bool,
}

struct ChildPlan {
    label: Arc<str>,
    singular: bool,
    holds_one: bool,
    join: Option<ChildJoin>,
    /// `None`: the link does not exist; every parent has no rows under it.
    plan: Option<Plan>,
}

struct Exec {
    clauses: Vec<Clause>,
    width: usize,
    id_slot: Option<usize>,
    time_slot: Option<usize>,
    /// The slot a parent's id is bound to before the clauses run.
    parent_slot: Option<usize>,
    order: Option<OrderBy>,
    descending: bool,
    cursors: Option<Cursors>,
    shape: Arc<Shape>,
    limit: Option<usize>,
}

struct OrderBy {
    /// The attribute rows are ordered by; `None` when it is the id, which
    /// orders by creation time.
    attr: Option<AttrSym>,
    by_id: bool,
    is_date: bool,
}

/// The bounds of a page the server cut (a query with `offset`, `before` or
/// `after`). A query from the beginning of its order has none: it is never
/// cut at a cursor, so a row written locally past the last row the server
/// sent shows at once.
struct Cursors {
    order_attr: InstantDBAttr,
    start: Option<Vec<Value>>,
    end: Option<Vec<Value>>,
}

const NO_FORM: &BTreeMap<String, Value> = &BTreeMap::new();

fn plan(
    store: &CompactStore,
    attrs: &mut AttrsStore,
    etype: &str,
    level: usize,
    form: &BTreeMap<String, Value>,
    join: Option<(&iq::Pat, &str)>,
    page_info: Option<&Value>,
) -> Plan {
    let exec = plan_exec(store, attrs, etype, level, form, join, page_info).ok().flatten();
    let mut children = Vec::new();
    if exec.is_some() {
        for label in form.keys().filter(|k| k.as_str() != "$") {
            let singular = store.cardinality_inference.unwrap_or(false)
                && attrs
                    .link_index
                    .as_ref()
                    .and_then(|index| index.get(etype))
                    .and_then(|labels| labels.get(label.as_str()))
                    .is_some_and(|info| info.is_singular);
            let child_form = form.get(label.as_str()).and_then(Value::as_object).unwrap_or(NO_FORM);
            let (join_info, holds_one, plan) = match iq::ref_attr_pat(attrs, etype, level, label) {
                Ok((next_etype, next_level, pat, attr, forward)) => {
                    let parent_var = iq::make_var(etype, level);
                    let join_info = ChildJoin {
                        link_sym: store.attr_sym(&attr.id),
                        forward,
                    };
                    let child_plan = plan(
                        store,
                        attrs,
                        &next_etype,
                        next_level,
                        child_form,
                        Some((&pat, &parent_var)),
                        None,
                    );
                    // Read backwards, a link leads to one when no two
                    // entities may hold the same.
                    let holds_one = if forward { attr.cardinality == "one" } else { attr.unique };
                    (Some(join_info), holds_one, Some(child_plan))
                }
                Err(iq::AttrNotFoundError) => (None, false, None),
            };
            children.push(ChildPlan {
                label: Arc::from(label.as_str()),
                singular,
                holds_one,
                join: join_info,
                plan,
            });
        }
    }
    Plan { exec, children }
}

/// `Ok(None)`: the query is a page after a cursor it was not given, so it
/// has no rows.
fn plan_exec(
    store: &CompactStore,
    attrs: &mut AttrsStore,
    etype: &str,
    level: usize,
    form: &BTreeMap<String, Value>,
    join: Option<(&iq::Pat, &str)>,
    page_info: Option<&Value>,
) -> Result<Option<Exec>, iq::AttrNotFoundError> {
    let dollar = form.get("$");
    let leading = iq::is_leading(form);
    if !leading && !page_info.and_then(|pi| pi.get("start-cursor")).is_some_and(|c| !c.is_null()) {
        return Ok(None);
    }

    let where_clause = dollar.and_then(|d| d.get("where")).and_then(Value::as_object);
    let where_pats = iq::make_where(attrs, etype, level, where_clause)?;
    let find = iq::make_find(etype, level);

    let mut vars = Vars::default();
    let mut clauses = Vec::with_capacity(where_pats.len() + 1);
    let mut parent_slot = None;
    if let Some((pat, parent_var)) = join {
        parent_slot = Some(vars.slot(parent_var));
        clauses.push(Clause::Pattern(compile_pattern(store, &mut vars, pat)));
    }
    clauses.extend(compile_clauses(store, &mut vars, &where_pats));
    let id_slot = find.first().and_then(Value::as_str).and_then(|name| vars.find(name));
    let time_slot = find.get(1).and_then(Value::as_str).and_then(|name| vars.find(name));

    let order = dollar.and_then(|d| d.get("order")).and_then(Value::as_object);
    let start = page_info
        .and_then(|pi| pi.get("start-cursor"))
        .and_then(Value::as_array)
        .cloned();
    let end = page_info
        .and_then(|pi| pi.get("end-cursor"))
        .and_then(Value::as_array)
        .cloned();
    let order_attr = iq::get_order_attr(attrs, etype, start.as_ref(), order);
    let order_by = order_attr.as_ref().map(|attr| OrderBy {
        attr: store.attr_sym(&attr.id),
        by_id: attr.fwd_label() == "id",
        is_date: attr.checked_data_type.as_deref() == Some("date"),
    });
    let cursors = match order_attr {
        Some(order_attr) if !leading && (start.is_some() || end.is_some()) => Some(Cursors {
            order_attr,
            start,
            end,
        }),
        _ => None,
    };

    let fields = dollar.and_then(|d| d.get("fields")).and_then(Value::as_array);
    let shape = Arc::new(shape_of(store, attrs, etype, fields));
    // `offset` is the server's: it skipped those rows before it sent the
    // page, and the page's cursors keep the answer to its range. It is not
    // applied a second time here.
    let limit = dollar
        .and_then(|d| d.get("limit").or_else(|| d.get("first")).or_else(|| d.get("last")))
        .and_then(Value::as_i64)
        .map(|n| n as usize);

    Ok(Some(Exec {
        clauses,
        width: vars.names.len(),
        id_slot,
        time_slot,
        parent_slot,
        order: order_by,
        descending: iq::determine_direction(form) == "desc",
        cursors,
        shape,
        limit,
    }))
}

/// The fields a row of `etype` shows: all its data attributes, or the ones
/// the query names (and always `id`).
fn shape_of(store: &CompactStore, attrs: &mut AttrsStore, etype: &str, fields: Option<&Vec<Value>>) -> Shape {
    let mut out: Vec<(AttrSym, Arc<str>)> = Vec::new();
    match fields {
        None => {
            if let Some(blobs) = attrs.get_blob_attrs(etype) {
                for (label, attr) in blobs {
                    if let Some(sym) = store.attr_sym(&attr.id) {
                        out.push((sym, Arc::from(label.as_str())));
                    }
                }
            }
        }
        Some(names) => {
            let mut named: Vec<(String, String)> = Vec::new();
            for name in names.iter().filter_map(Value::as_str) {
                if let Some(attr) = attrs.get_attr_by_fwd_ident(etype, name) {
                    if attr.is_blob() {
                        named.retain(|(label, _)| label != attr.fwd_label());
                        named.push((attr.fwd_label().to_string(), attr.id.clone()));
                    }
                }
            }
            if !named.iter().any(|(label, _)| label == "id") {
                if let Some(attr) = attrs.get_attr_by_fwd_ident(etype, "id") {
                    named.push((attr.fwd_label().to_string(), attr.id.clone()));
                }
            }
            for (label, id) in named {
                if let Some(sym) = store.attr_sym(&id) {
                    out.push((sym, Arc::from(label.as_str())));
                }
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Shape { fields: out }
}

/// The order of two rows: by their order value, nulls first, and by id when
/// the values are equal (`instaql::compare_order`).
#[inline]
fn compare_rows(a: &(Eid, SVal), b: &(Eid, SVal)) -> Ordering {
    compare_keys(&a.0, &a.1, &b.0, &b.1)
}

/// [`compare_rows`], on the parts of two rows.
#[inline]
fn compare_keys(a_id: &Eid, a: &SVal, b_id: &Eid, b: &SVal) -> Ordering {
    let (a_null, b_null) = (a.is_null(), b.is_null());
    if (a_null && b_null) || a == b {
        return a_id.cmp_text(b_id);
    }
    if b_null {
        return Ordering::Greater;
    }
    if a_null {
        return Ordering::Less;
    }
    a.cmp(b)
}

/// A date's order value: the moment it names, as a float of milliseconds. A
/// number is milliseconds already; text is read as a date
/// (`instaql::date_ms`). Text that is no date is left as it is.
fn comparable_date(v: SVal) -> SVal {
    let moment = match &v {
        SVal::Int(i) => Some(*i as f64),
        SVal::Float(_) | SVal::Null | SVal::Bool(_) => None,
        other => other.with_str(iq::date_ms).flatten(),
    };
    match moment {
        Some(ms) => SVal::Float(crate::value::OrderedFloat(ms)),
        None => v,
    }
}

impl Exec {
    /// Whether a row is outside the page the server cut: before its start
    /// cursor or after its end cursor. Never, for a query from the beginning
    /// of its order.
    fn cuts(&self, id: &Eid, order_value: &SVal) -> bool {
        let Some(cursors) = &self.cursors else { return false };
        let direction = if self.descending { "desc" } else { "asc" };
        id.with_str(|text| {
            let v = order_value.to_value();
            let before = cursors
                .start
                .as_ref()
                .is_some_and(|sc| iq::is_before(sc, &cursors.order_attr, direction, text, &v));
            before
                || cursors
                    .end
                    .as_ref()
                    .is_some_and(|ec| iq::is_after(ec, &cursors.order_attr, direction, text, &v))
        })
        .unwrap_or(false)
    }
}

/// The rows of one level that match, in the query's order and inside the
/// server's page, not yet cut to the query's limit.
fn matched(store: &CompactStore, exec: &Exec, parent: Option<&Eid>) -> Vec<Row> {
    let mut start = Bindings::one(exec.width);
    if let (Some(slot), Some(parent)) = (exec.parent_slot, parent) {
        start.slots[slot] = Some(parent.to_sval());
    }
    let matched = eval_clauses(store, &exec.clauses, start);

    // (id, order value) per match: the id must be a string, the order value
    // is the id triple's time unless the query orders by another attribute.
    let mut keys: Vec<(Eid, SVal)> = Vec::with_capacity(matched.count);
    for i in 0..matched.count {
        let row = matched.row(i);
        let Some(id) = exec.id_slot.and_then(|slot| row[slot].as_ref()).and_then(SVal::as_eid) else {
            continue;
        };
        let mut order_value = exec
            .time_slot
            .and_then(|slot| row[slot].clone())
            .unwrap_or(SVal::Null);
        if let Some(order) = exec.order.as_ref().filter(|order| !order.by_id) {
            order_value = order
                .attr
                .and_then(|sym| store.entity(&id).and_then(|datoms| CompactStore::values_of(datoms, sym).first()))
                .map_or(SVal::Null, |d| d.v.clone());
            if order.is_date {
                order_value = comparable_date(order_value);
            }
        }
        keys.push((id, order_value));
    }
    if exec.descending {
        keys.sort_by(|a, b| compare_rows(b, a));
    } else {
        keys.sort_by(compare_rows);
    }

    let mut rows: Vec<Row> = Vec::with_capacity(keys.len());
    let mut last: Option<&Eid> = None;
    for (id, order_value) in &keys {
        crate::probe::count_dedup_probe();
        // A row that matched more than once is kept once. Every match of one
        // id has the same order value (an entity has one id triple and one
        // first value of the order attribute), so they sort side by side
        // and the neighbor is the only one to check.
        if last == Some(id) {
            continue;
        }
        last = Some(id);
        if exec.cuts(id, order_value) {
            continue;
        }
        let Some(datoms) = store.entity(id) else { continue };
        rows.push(Row {
            id: id.clone(),
            datoms: datoms.clone(),
            children: Vec::new(),
        });
    }
    rows
}

fn run(store: &CompactStore, plan: &Plan, parent: Option<&Eid>) -> Rows {
    let Some(exec) = &plan.exec else { return Rows::default() };
    let mut rows = matched(store, exec, parent);

    if let Some(limit) = exec.limit {
        rows.truncate(limit);
    }

    if !plan.children.is_empty() {
        for row in &mut rows {
            row.children = plan
                .children
                .iter()
                .map(|child| Child {
                    label: child.label.clone(),
                    singular: child.singular,
                    holds_one: child.holds_one,
                    rows: match &child.plan {
                        Some(plan) => run(store, plan, Some(&row.id)),
                        None => Rows::default(),
                    },
                })
                .collect();
        }
    }
    Rows {
        shape: exec.shape.clone(),
        rows: rows.into(),
    }
}

/// Run an InstaQL query: `instaql::query_with`, answered with rows that
/// share the store's triples.
///
/// `attrs` is mutable only so that its lookup tables can be built on first
/// use; a query never changes the attributes.
pub fn query(store: &CompactStore, attrs: &mut AttrsStore, page_info: Option<&Value>, q: &Value) -> Snapshot {
    crate::probe::count_query_run();
    let Some(q_obj) = q.as_object() else {
        return Snapshot::default();
    };
    let mut data = Vec::with_capacity(q_obj.len());
    for (key, form) in q_obj {
        if key == "$$ruleParams" {
            continue;
        }
        let form = form.as_object().unwrap_or(NO_FORM);
        let plan = plan(store, attrs, key, 0, form, None, page_info.and_then(|pi| pi.get(key)));
        data.push((key.clone(), run(store, &plan, None)));
    }
    Snapshot {
        data,
        page_info: page_info.map(iq::format_page_info),
    }
}

// ---------------------------------------------------------------------------
// An answer kept in step with its store
// ---------------------------------------------------------------------------

/// A query's answer, kept in step with the query's store at the cost of what
/// changed in the store, not of what the store holds.
///
/// ```text
///   store changes ──▶ the entities that changed, each as it was   (CompactStore::take_changes)
///        │
///        ▼
///   for each:  find its row among the kept rows by a search        (Sorted::seat)
///              write the one piece of rows that holds it           (the rest are shared as they are)
///              a row shown: bring its nested rows in step          (relink, set_child)
/// ```
///
/// No untouched entity is read, nothing is sorted again and no table of
/// bindings is made. The answer is then the first `limit` of the kept rows,
/// in the pieces they are kept in: two answers share every piece no change
/// touched ([`RowList`]), so an answer costs what changed, not how long the
/// list is.
///
/// A query is kept this way when each top-level row is decided by its own
/// triples, with or without nested queries one link away (a link read from
/// either end, the nested rows filtered, ordered and limited by their own
/// triples). Nested rows are gathered for the rows the answer shows, and for
/// a row when it comes to be shown. Any other query (a nested query under a
/// nested query, a `where` that reads another entity), a burst of more
/// changes than half the rows kept, a changed catalog, an attribute the
/// store had not met, or moved cursors, is answered by running the query
/// whole, exactly as [`query`] does. `tests/compact_store_parity.rs` and
/// `tests/kept_links_parity.rs` hold the two equal after every random
/// change; `tests/kept_cost.rs` holds the cost.
#[derive(Default)]
pub struct IncrementalQuery {
    kept: Option<Kept>,
    /// How many times the query was run whole.
    whole_runs: u64,
}

/// The most rows one piece of a kept answer holds. One changed row costs
/// one piece copied (when an answer given out still shares it), so a piece
/// is small; the list is a row of pieces, so it is not tiny.
const PIECE_MAX: usize = 128;
/// How many rows a piece is cut to when an answer is first made, and the
/// most two small pieces may hold to be joined: room is left to grow.
const PIECE_FILL: usize = 96;
/// A piece with fewer rows joins a neighbor, if the two fit in one.
const PIECE_MIN: usize = 32;

/// One run of a kept answer's rows, shared with the answers given out.
struct Piece {
    rows: Arc<Vec<Row>>,
    /// The order value of the piece's last row: where a row belongs among
    /// the pieces is found without a row being read.
    last: SVal,
}

/// Every row of one key that matches, in the query's order, in pieces.
///
/// ```text
///   pieces   [ r0 .. r95 ] [ r96 .. r191 ] [ r192 .. ]      each an Arc
///                 │              │
///   an answer  ───┴──────────────┴───▶ the same Arcs, the first `limit` rows
/// ```
///
/// A change finds its piece by the pieces' last order values, its row by a
/// search of that one piece, and writes that piece alone: copied first if
/// an answer still shares it. Every other piece goes into the next answer
/// as it is.
#[derive(Default)]
struct Sorted {
    pieces: Vec<Piece>,
    len: usize,
}

impl Sorted {
    /// The rows [`matched`] found, already in order, cut into pieces.
    fn of(local: &LocalExec, store: &CompactStore, rows: Vec<Row>) -> Sorted {
        let len = rows.len();
        let mut pieces = Vec::with_capacity(len / PIECE_FILL + 1);
        let mut rows = rows.into_iter();
        loop {
            let piece: Vec<Row> = rows.by_ref().take(PIECE_FILL).collect();
            let Some(last) = piece.last() else { break };
            let last = local.order_value(store, &last.id, &last.datoms);
            pieces.push(Piece {
                rows: Arc::new(piece),
                last,
            });
        }
        Sorted { pieces, len }
    }

    /// Where the key `(id, value)` sorts: the piece, and in it `Ok` where
    /// the row with that key is or `Err` where one would go.
    fn seat(&self, local: &LocalExec, store: &CompactStore, id: &Eid, value: &SVal) -> (usize, Result<usize, usize>) {
        // The first piece whose last row does not sort before the key.
        let piece = self.pieces.partition_point(|piece| {
            piece
                .rows
                .last()
                .is_none_or(|last| local.order(&last.id, &piece.last, id, value) == Ordering::Less)
        });
        match self.pieces.get(piece) {
            Some(held) => (piece, local.seat(store, &held.rows, id, value)),
            // Past every row: at the end of the last piece.
            None => match self.pieces.last() {
                Some(last) => (piece - 1, Err(last.rows.len())),
                None => (0, Err(0)),
            },
        }
    }

    fn row(&self, piece: usize, offset: usize) -> &Row {
        &self.pieces[piece].rows[offset]
    }

    /// The row, to be written: its piece is copied first if an answer
    /// given out still shares it.
    fn row_mut(&mut self, piece: usize, offset: usize) -> &mut Row {
        &mut Arc::make_mut(&mut self.pieces[piece].rows)[offset]
    }

    /// How many rows sort before the row at (`piece`, `offset`).
    fn index(&self, piece: usize, offset: usize) -> usize {
        self.pieces[..piece].iter().map(|piece| piece.rows.len()).sum::<usize>() + offset
    }

    /// The piece and offset of the row `index` rows from the start.
    fn at(&self, index: usize) -> Option<(usize, usize)> {
        let mut before = 0;
        for (piece, held) in self.pieces.iter().enumerate() {
            if index < before + held.rows.len() {
                return Some((piece, index - before));
            }
            before += held.rows.len();
        }
        None
    }

    /// Puts `row`, whose order value is `value`, where [`Sorted::seat`]
    /// said it goes.
    fn insert(&mut self, local: &LocalExec, store: &CompactStore, piece: usize, offset: usize, row: Row, value: SVal) {
        self.len += 1;
        let Some(held) = self.pieces.get_mut(piece) else {
            self.pieces.push(Piece {
                rows: Arc::new(vec![row]),
                last: value,
            });
            return;
        };
        let rows = Arc::make_mut(&mut held.rows);
        if offset == rows.len() {
            held.last = value;
        }
        rows.insert(offset, row);
        if rows.len() > PIECE_MAX {
            let tail = rows.split_off(rows.len() / 2);
            let Some(last) = rows.last() else { return };
            let last = local.order_value(store, &last.id, &last.datoms);
            let tail = Piece {
                rows: Arc::new(tail),
                last: std::mem::replace(&mut held.last, last),
            };
            self.pieces.insert(piece + 1, tail);
        }
    }

    /// Takes out the row at (`piece`, `offset`).
    fn remove(&mut self, local: &LocalExec, store: &CompactStore, piece: usize, offset: usize) -> Row {
        self.len -= 1;
        let held = &mut self.pieces[piece];
        let rows = Arc::make_mut(&mut held.rows);
        let row = rows.remove(offset);
        match rows.last() {
            None => {
                self.pieces.remove(piece);
            }
            Some(last) => {
                if offset == rows.len() {
                    held.last = local.order_value(store, &last.id, &last.datoms);
                }
                if rows.len() < PIECE_MIN {
                    self.join(piece);
                }
            }
        }
        row
    }

    /// Joins a small piece to a neighbor when the two fit in one.
    fn join(&mut self, piece: usize) {
        let len = |at: usize| self.pieces.get(at).map_or(usize::MAX / 2, |piece| piece.rows.len());
        let left = if len(piece) + len(piece + 1) <= PIECE_FILL {
            piece
        } else if piece > 0 && len(piece - 1) + len(piece) <= PIECE_FILL {
            piece - 1
        } else {
            return;
        };
        let Piece { rows, last } = self.pieces.remove(left + 1);
        let held = &mut self.pieces[left];
        let into = Arc::make_mut(&mut held.rows);
        // The rows themselves, unless an answer given out still shares them.
        match Arc::try_unwrap(rows) {
            Ok(rows) => into.extend(rows),
            Err(shared) => into.extend(shared.iter().cloned()),
        }
        held.last = last;
    }

    /// The first `limit` rows, as an answer shows them: the pieces
    /// themselves, shared.
    fn shown(&self, limit: Option<usize>) -> RowList {
        let len = limit.map_or(self.len, |limit| limit.min(self.len));
        let Some(first) = self.pieces.first().filter(|_| len > 0) else {
            return RowList::default();
        };
        if len <= first.rows.len() {
            return RowList(Held::One {
                rows: first.rows.clone(),
                len,
            });
        }
        let mut pieces = Vec::with_capacity(match limit {
            Some(_) => (len / PIECE_MIN + 1).min(self.pieces.len()),
            None => self.pieces.len(),
        });
        let mut end = 0;
        for piece in &self.pieces {
            end += piece.rows.len();
            pieces.push((end, piece.rows.clone()));
            if end >= len {
                break;
            }
        }
        RowList(Held::Many { pieces, len })
    }
}

/// The shown parents that link to one child. A child most parents link to
/// has thousands; one is found among them without the rest being read.
enum Parents {
    Few(Vec<Eid>),
    Many(hashbrown::HashSet<Eid>),
}

/// More parents than this are held as a set.
const PARENTS_FEW: usize = 8;

impl Parents {
    fn add(&mut self, parent: &Eid) {
        match self {
            Parents::Few(held) => {
                if held.contains(parent) {
                    return;
                }
                if held.len() < PARENTS_FEW {
                    held.push(parent.clone());
                    return;
                }
                let mut many: hashbrown::HashSet<Eid> = held.drain(..).collect();
                many.insert(parent.clone());
                *self = Parents::Many(many);
            }
            Parents::Many(held) => {
                held.insert(parent.clone());
            }
        }
    }

    fn remove(&mut self, parent: &Eid) {
        match self {
            Parents::Few(held) => {
                if let Some(at) = held.iter().position(|held| held == parent) {
                    held.swap_remove(at);
                }
            }
            Parents::Many(held) => {
                held.remove(parent);
            }
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Parents::Few(held) => held.is_empty(),
            Parents::Many(held) => held.is_empty(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &Eid> + '_ {
        let (few, many) = match self {
            Parents::Few(held) => (Some(held.iter()), None),
            Parents::Many(held) => (None, Some(held.iter())),
        };
        few.into_iter().flatten().chain(many.into_iter().flatten())
    }
}

/// For each shown parent, and each nested query of the key: every row under
/// that parent that matches, in order. The parent's row shows the first
/// `limit` of each. A parent the answer does not show has none: its nested
/// rows are gathered when it comes to be shown.
type Under = hashbrown::HashMap<Eid, Vec<Vec<Row>>>;

/// A nested list as a parent's row shows it: the first `limit` of `set`.
fn child_of(spec: &KeptChildSpec, set: &[Row]) -> Child {
    let rows = match &spec.kind {
        KeptChildKind::Empty => Rows::default(),
        KeptChildKind::Local { local, .. } => {
            let shown = local.exec.limit.map_or(set.len(), |limit| limit.min(set.len()));
            Rows {
                shape: local.exec.shape.clone(),
                rows: RowList::one(set[..shown].to_vec()),
            }
        }
    };
    Child {
        label: spec.label.clone(),
        singular: spec.singular,
        holds_one: spec.holds_one,
        rows,
    }
}

/// One 1-hop child plan attached to a [`KeptKey`].
struct KeptChildSpec {
    label: Arc<str>,
    singular: bool,
    holds_one: bool,
    kind: KeptChildKind,
}

enum KeptChildKind {
    /// Missing link or empty child plan: every parent holds zero child rows.
    Empty,
    /// 1-hop child maintained incrementally per parent.
    Local {
        local: LocalExec,
        link_sym: Option<AttrSym>,
        forward: bool,
        /// For a forward link (the parent holds `(parent, link_sym, child)`):
        /// the shown parents that link to each child, so that a changed
        /// child finds the rows it shows under.
        forward_refs: hashbrown::HashMap<Eid, Parents>,
    },
}

struct Kept {
    /// The catalog the plans were compiled from, by identity.
    catalog: Arc<std::collections::HashMap<String, InstantDBAttr>>,
    /// How many attributes the store had numbered then: a plan holds those
    /// numbers, and reads an attribute the store had not met as no attribute.
    attr_count: usize,
    /// The server's page info the last answer went out with.
    page_info: Option<Value>,
    keys: Vec<KeptKey>,
}

/// One top-level key of a kept query.
struct KeptKey {
    key: String,
    /// `None`: the key has no rows under this catalog and this page info.
    exec: Option<LocalExec>,
    /// What of the server's page info the plan was compiled from.
    page: PageKey,
    /// Every row that matches, in order. The answer shows the first `limit`.
    placed: Sorted,
    /// 1-hop nested child specs for each row of this key.
    children: Vec<KeptChildSpec>,
    /// What the nested lists of the shown rows are made from.
    under: Under,
}

/// A plan whose every clause is decided for an entity by that entity's own
/// triples (for top-level plans, all clauses; for 1-hop child plans, all
/// clauses after the leading parent-join pattern).
struct LocalExec {
    exec: Exec,
    id_slot: usize,
    /// The attribute of the row's id triple, whose time orders a query with
    /// no named order. `None`: the store holds no triple of it, so no row.
    eid_attr: Option<AttrSym>,
    /// The id attributes `$isNull` conditions read through.
    is_null_through: Vec<AttrSym>,
    /// Index of the first clause to evaluate on the entity itself (`0` for
    /// top-level plans, `1` for 1-hop child plans after the join pattern).
    clause_start: usize,
}

/// What of a key's page info its plan depends on.
#[derive(PartialEq)]
enum PageKey {
    /// A query from the beginning of its order: only the attribute its start
    /// cursor names, which decides the order.
    Leading(Option<Option<Value>>),
    /// A page the server cut: all of it.
    Cut(Option<Value>),
}

impl PageKey {
    fn of(leading: bool, page_info: Option<&Value>) -> PageKey {
        if leading {
            PageKey::Leading(
                page_info
                    .and_then(|pi| pi.get("start-cursor"))
                    .and_then(Value::as_array)
                    .map(|cursor| cursor.get(1).cloned()),
            )
        } else {
            PageKey::Cut(page_info.cloned())
        }
    }
}

/// An entity cannot be decided from its own triples after all.
struct NotLocal;

impl LocalExec {
    /// `exec`, if every clause of it is decided by one entity's own triples:
    /// each pattern is about the row itself, and no variable but the row's
    /// carries a value from one pattern to another.
    fn of(exec: Exec) -> Result<LocalExec, Exec> {
        let (Some(id_slot), Some(time_slot)) = (exec.id_slot, exec.time_slot) else {
            return Err(exec);
        };
        if exec.parent_slot.is_some() {
            return Err(exec);
        }
        Self::check_local(exec, id_slot, time_slot, 0, None)
    }

    /// Like [`Self::of`], for a 1-hop child plan whose `clauses[0]` is the
    /// parent-join pattern (`parent_slot` bound to the parent entity id).
    fn of_child(exec: Exec, join: &ChildJoin, store: &CompactStore) -> Result<LocalExec, Exec> {
        let (Some(id_slot), Some(time_slot), Some(parent_slot)) = (exec.id_slot, exec.time_slot, exec.parent_slot) else {
            return Err(exec);
        };
        if parent_slot == id_slot || exec.clauses.is_empty() {
            return Err(exec);
        }
        // Reverse-link incremental population uses `store.links_to(parent_id)`,
        // which indexes link attributes (`attr_is_link`).
        if !join.forward {
            if let Some(sym) = join.link_sym {
                if !store.attr_is_link(sym) {
                    return Err(exec);
                }
            }
        }
        // Verify `clauses[0]` is the expected 1-hop join pattern.
        let join_ok = match &exec.clauses[0] {
            Clause::Pattern(Pattern { e, a, v, t }) => {
                let a_ok = match (join.link_sym, a) {
                    (Some(sym), ATerm::Is(s)) => *s == sym,
                    (None, ATerm::Never) => true,
                    _ => false,
                };
                let t_ok = matches!(t, TTerm::Any | TTerm::Var(_));
                let ends_ok = if join.forward {
                    matches!(e, ETerm::Var(es) if *es == parent_slot) && matches!(v, VTerm::Var(vs) if *vs == id_slot)
                } else {
                    matches!(e, ETerm::Var(es) if *es == id_slot) && matches!(v, VTerm::Var(vs) if *vs == parent_slot)
                };
                a_ok && t_ok && ends_ok
            }
            _ => false,
        };
        if !join_ok {
            return Err(exec);
        }
        Self::check_local(exec, id_slot, time_slot, 1, Some(parent_slot))
    }

    fn check_local(
        exec: Exec,
        id_slot: usize,
        time_slot: usize,
        clause_start: usize,
        parent_slot: Option<usize>,
    ) -> Result<LocalExec, Exec> {
        let local_clauses = &exec.clauses[clause_start..];
        let mut uses = vec![0usize; exec.width];
        let mut is_null_through = Vec::new();
        if !clauses_are_local(local_clauses, id_slot, &mut uses, &mut is_null_through) {
            return Err(exec);
        }
        if let Some(pslot) = parent_slot {
            if uses[pslot] > 0 {
                return Err(exec);
            }
        }
        if uses.iter().enumerate().any(|(slot, n)| slot != id_slot && *n > 1) {
            return Err(exec);
        }
        // The row's id triple, at the top level: `[?row, id, ?row, ?time]`.
        let eid_attr = local_clauses.iter().find_map(|clause| match clause {
            Clause::Pattern(Pattern {
                e: ETerm::Var(e),
                a,
                v: VTerm::Var(v),
                t: TTerm::Var(t),
            }) if *e == id_slot && *v == id_slot && *t == time_slot => match a {
                ATerm::Is(sym) => Some(Some(*sym)),
                ATerm::Never => Some(None),
                _ => None,
            },
            _ => None,
        });
        let Some(eid_attr) = eid_attr else { return Err(exec) };
        Ok(LocalExec {
            exec,
            id_slot,
            eid_attr,
            is_null_through,
            clause_start,
        })
    }

    /// A row's order value from its own triples: what [`matched`] sorts by.
    fn order_value(&self, store: &CompactStore, id: &Eid, datoms: &[Datom]) -> SVal {
        match self.exec.order.as_ref().filter(|order| !order.by_id) {
            Some(order) => {
                let value = order
                    .attr
                    .and_then(|sym| CompactStore::values_of(datoms, sym).first())
                    .map_or(SVal::Null, |d| d.v.clone());
                if order.is_date {
                    comparable_date(value)
                } else {
                    value
                }
            }
            None => self
                .eid_attr
                .and_then(|sym| CompactStore::values_of(datoms, sym).iter().find(|d| d.v.names(id)))
                .map_or(SVal::Null, |d| store.time_of(d)),
        }
    }

    /// How the key `(row_id, row_value)` sorts against `(id, value)` in
    /// this query's order.
    #[inline]
    fn order(&self, row_id: &Eid, row_value: &SVal, id: &Eid, value: &SVal) -> Ordering {
        let order = compare_keys(row_id, row_value, id, value);
        if self.exec.descending {
            order.reverse()
        } else {
            order
        }
    }

    /// Where the key `(id, value)` sorts among `rows`, which are in order:
    /// `Ok` where the row with that key is, `Err` where one would go. A kept
    /// row holds the triples its entity had, so it sorts where they put it.
    fn seat(&self, store: &CompactStore, rows: &[Row], id: &Eid, value: &SVal) -> Result<usize, usize> {
        rows.binary_search_by(|row| {
            let row_value = self.order_value(store, &row.id, &row.datoms);
            self.order(&row.id, &row_value, id, value)
        })
    }

    /// Whether the entity is a row of the answer, and if so its order value.
    fn place(&self, store: &CompactStore, id: &Eid, datoms: &[Datom]) -> Result<Option<SVal>, NotLocal> {
        // A row's id is a string, as it is in [`matched`].
        if !id.is_string() {
            return Ok(None);
        }
        // A `$isNull` condition reads the entity an id triple names. That is
        // the row itself, unless the row holds an id triple naming another.
        for sym in &self.is_null_through {
            if CompactStore::values_of(datoms, *sym).iter().any(|d| !d.v.names(id)) {
                return Err(NotLocal);
            }
        }
        if !holds(store, &self.exec.clauses[self.clause_start..], self.id_slot, id, datoms) {
            return Ok(None);
        }
        let order_value = self.order_value(store, id, datoms);
        Ok((!self.exec.cuts(id, &order_value)).then_some(order_value))
    }
}

/// Whether each pattern is about the row itself. Counts, in `uses`, how
/// often each other variable is named.
fn clauses_are_local(clauses: &[Clause], id_slot: usize, uses: &mut [usize], is_null_through: &mut Vec<AttrSym>) -> bool {
    clauses.iter().all(|clause| match clause {
        Clause::Pass => true,
        Clause::Or(alternatives) | Clause::And(alternatives) => alternatives
            .iter()
            .all(|alternative| clauses_are_local(alternative, id_slot, uses, is_null_through)),
        Clause::Pattern(pattern) => {
            if !matches!(pattern.e, ETerm::Var(slot) if slot == id_slot) {
                return false;
            }
            match &pattern.a {
                ATerm::Var(slot) if *slot == id_slot => return false,
                ATerm::Var(slot) => uses[*slot] += 1,
                _ => {}
            }
            match &pattern.v {
                VTerm::Var(slot) if *slot != id_slot => uses[*slot] += 1,
                // Who links to the row is not in the row's own triples.
                VTerm::Filter(Filter::IsNull { reverse: true, .. }) => return false,
                VTerm::Filter(Filter::IsNull { .. }) => match &pattern.a {
                    ATerm::Is(sym) => is_null_through.push(*sym),
                    ATerm::Never => {}
                    _ => return false,
                },
                _ => {}
            }
            match &pattern.t {
                TTerm::Var(slot) if *slot == id_slot => return false,
                TTerm::Var(slot) => uses[*slot] += 1,
                _ => {}
            }
            true
        }
    })
}

/// Whether an entity with these triples satisfies the clauses: what
/// [`eval_clauses`] finds with the row's variable bound to it, for clauses
/// [`clauses_are_local`] passed. No bindings are made: with no value carried
/// from one pattern to another, each pattern is a question of its own.
fn holds(store: &CompactStore, clauses: &[Clause], id_slot: usize, id: &Eid, datoms: &[Datom]) -> bool {
    clauses.iter().all(|clause| match clause {
        Clause::Pass => true,
        Clause::Or(alternatives) => alternatives
            .iter()
            .any(|alternative| holds(store, alternative, id_slot, id, datoms)),
        Clause::And(alternatives) => alternatives
            .iter()
            .all(|alternative| holds(store, alternative, id_slot, id, datoms)),
        Clause::Pattern(pattern) => {
            let of_attr = match &pattern.a {
                ATerm::Is(sym) => CompactStore::values_of(datoms, *sym),
                ATerm::Any | ATerm::Var(_) => datoms,
                ATerm::Never => return false,
            };
            of_attr.iter().any(|d| {
                let value = match &pattern.v {
                    VTerm::Any => true,
                    VTerm::Var(slot) => *slot != id_slot || d.v.names(id),
                    VTerm::Is(v) => d.v == *v,
                    VTerm::Filter(filter) => filter.passes(store, &d.v),
                    VTerm::Never => false,
                };
                value
                    && match &pattern.t {
                        TTerm::Any | TTerm::Var(_) => true,
                        TTerm::Is(t) => bound_matches(t, &store.time_of(d)),
                        TTerm::Never => false,
                    }
            })
        }
    })
}

/// Gathers one parent's nested rows from the store as it is: for each
/// nested query every row under the parent that matches, in order, and the
/// lists the parent's row shows of them. Notes, for a forward link, that
/// this parent links to each child its triples name.
fn gather(
    store: &CompactStore,
    specs: &mut [KeptChildSpec],
    parent: &Eid,
    datoms: &[Datom],
) -> Result<(Vec<Vec<Row>>, Vec<Child>), NotLocal> {
    let mut sets = Vec::with_capacity(specs.len());
    let mut shown = Vec::with_capacity(specs.len());
    for spec in specs.iter_mut() {
        let mut set: Vec<Row> = Vec::new();
        if let KeptChildKind::Local {
            local,
            link_sym: Some(sym),
            forward,
            forward_refs,
        } = &mut spec.kind
        {
            let mut found: Vec<(Eid, SVal, &Datoms)> = Vec::new();
            if *forward {
                for d in CompactStore::values_of(datoms, *sym) {
                    let cid = d.v.to_eid();
                    forward_refs
                        .entry(cid.clone())
                        .or_insert_with(|| Parents::Few(Vec::new()))
                        .add(parent);
                    if let Some(cdatoms) = store.entity(&cid) {
                        if let Some(value) = local.place(store, &cid, cdatoms)? {
                            found.push((cid, value, cdatoms));
                        }
                    }
                }
            } else {
                for (a, cid) in store.links_to(parent) {
                    if *a != *sym {
                        continue;
                    }
                    if let Some(cdatoms) = store.entity(cid) {
                        if let Some(value) = local.place(store, cid, cdatoms)? {
                            found.push((cid.clone(), value, cdatoms));
                        }
                    }
                }
            }
            if found.len() > 1 {
                found.sort_by(|a, b| local.order(&a.0, &a.1, &b.0, &b.1));
                // A row found more than once is kept once, as in [`matched`].
                found.dedup_by(|a, b| a.0 == b.0);
            }
            set.extend(found.into_iter().map(|(id, _, cdatoms)| Row {
                id,
                datoms: cdatoms.clone(),
                children: Vec::new(),
            }));
        }
        shown.push(child_of(spec, &set));
        sets.push(set);
    }
    Ok((sets, shown))
}

/// A parent is shown no longer: its nested rows are let go, and so is the
/// note of each child its triples (`datoms`, as its row held them) link to.
fn let_go(specs: &mut [KeptChildSpec], under: &mut Under, parent: &Eid, datoms: &[Datom]) {
    if under.remove(parent).is_none() {
        return;
    }
    for spec in specs.iter_mut() {
        if let KeptChildKind::Local {
            link_sym: Some(sym),
            forward: true,
            forward_refs,
            ..
        } = &mut spec.kind
        {
            for d in CompactStore::values_of(datoms, *sym) {
                unlink(forward_refs, &d.v.to_eid(), parent);
            }
        }
    }
}

fn unlink(forward_refs: &mut hashbrown::HashMap<Eid, Parents>, child: &Eid, parent: &Eid) {
    if let Some(parents) = forward_refs.get_mut(child) {
        parents.remove(parent);
        if parents.is_empty() {
            forward_refs.remove(child);
        }
    }
}

/// A shown parent's triples changed from `had` to those `row` holds now:
/// the children it links to no longer leave its nested rows, those it links
/// to now join them.
fn relink(
    store: &CompactStore,
    specs: &mut [KeptChildSpec],
    under: &mut Under,
    row: &mut Row,
    had: &[Datom],
) -> Result<(), NotLocal> {
    for (c, spec) in specs.iter_mut().enumerate() {
        let KeptChildKind::Local {
            local,
            link_sym: Some(sym),
            forward: true,
            forward_refs,
        } = &mut spec.kind
        else {
            continue;
        };
        let (old, new) = (CompactStore::values_of(had, *sym), CompactStore::values_of(&row.datoms, *sym));
        if old.len() == new.len() && old.iter().zip(new).all(|(a, b)| a.v == b.v) {
            continue;
        }
        let Some(set) = under.get_mut(&row.id).and_then(|sets| sets.get_mut(c)) else {
            return Err(NotLocal);
        };
        let limit = local.exec.limit.unwrap_or(usize::MAX);
        let mut seen = false;
        // An entity's triples of one attribute lie in the order of their
        // values: the two lists are walked side by side. Those that left go
        // first, so that a value the walk took for both leaving and coming
        // ends as it should: there.
        let mut came: Vec<Eid> = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < old.len() || j < new.len() {
            let order = match (old.get(i), new.get(j)) {
                (Some(a), Some(b)) => a.v.cmp(&b.v),
                (Some(_), None) => Ordering::Less,
                (None, _) => Ordering::Greater,
            };
            match order {
                Ordering::Equal => {
                    i += 1;
                    j += 1;
                }
                Ordering::Less => {
                    let cid = old[i].v.to_eid();
                    i += 1;
                    unlink(forward_refs, &cid, &row.id);
                    if let Some(at) = set.iter().position(|held| held.id == cid) {
                        set.remove(at);
                        seen |= at < limit;
                    }
                }
                Ordering::Greater => {
                    came.push(new[j].v.to_eid());
                    j += 1;
                }
            }
        }
        for cid in came {
            forward_refs
                .entry(cid.clone())
                .or_insert_with(|| Parents::Few(Vec::new()))
                .add(&row.id);
            let Some(cdatoms) = store.entity(&cid) else { continue };
            let Some(value) = local.place(store, &cid, cdatoms)? else { continue };
            match local.seat(store, set, &cid, &value) {
                Err(at) => {
                    set.insert(
                        at,
                        Row {
                            id: cid,
                            datoms: cdatoms.clone(),
                            children: Vec::new(),
                        },
                    );
                    seen |= at < limit;
                }
                // There already: the walk took it for both leaving and coming.
                Ok(at) if set[at].id == cid => {}
                Ok(_) => return Err(NotLocal),
            }
        }
        if seen {
            match row.children.get_mut(c) {
                Some(child) => *child = child_of(spec, set),
                None => return Err(NotLocal),
            }
        }
    }
    Ok(())
}

/// Brings one child in step in one parent's nested rows. `before`: the
/// triples the child had when the changes began. `now`: its order value and
/// triples, if it belongs under this parent. Says whether the rows the
/// parent shows changed.
///
/// Its row lies where the triples it held put it. Those are the triples it
/// had, or, in a set gathered or relinked since the changes began, the ones
/// it has: so a child is brought in step once however often it is named.
fn set_child(
    local: &LocalExec,
    store: &CompactStore,
    set: &mut Vec<Row>,
    cid: &Eid,
    before: Option<&Datoms>,
    now: Option<(&SVal, &Datoms)>,
) -> Result<bool, NotLocal> {
    let limit = local.exec.limit.unwrap_or(usize::MAX);
    let mut was = None;
    if let Some(before) = before {
        let value = local.order_value(store, cid, before);
        if let Ok(at) = local.seat(store, set, cid, &value) {
            // Two rows that sort as one are not rows this can tell apart.
            if set[at].id != *cid {
                return Err(NotLocal);
            }
            was = Some(at);
        }
    }
    if was.is_none() {
        if let Some((value, _)) = now {
            if let Ok(at) = local.seat(store, set, cid, value) {
                if set[at].id != *cid {
                    return Err(NotLocal);
                }
                was = Some(at);
            }
        }
    }
    let row = |datoms: &Datoms| Row {
        id: cid.clone(),
        datoms: datoms.clone(),
        children: Vec::new(),
    };
    match (was, now) {
        (None, None) => Ok(false),
        (Some(at), None) => {
            set.remove(at);
            Ok(at < limit)
        }
        (None, Some((value, datoms))) => match local.seat(store, set, cid, value) {
            Err(at) => {
                set.insert(at, row(datoms));
                Ok(at < limit)
            }
            Ok(_) => Err(NotLocal),
        },
        (Some(at), Some((value, datoms))) => {
            if Arc::ptr_eq(&set[at].datoms, datoms) {
                return Ok(false);
            }
            let held = local.order_value(store, cid, &set[at].datoms);
            if local.order(cid, &held, cid, value) == Ordering::Equal {
                set[at].datoms = datoms.clone();
                return Ok(at < limit);
            }
            set.remove(at);
            match local.seat(store, set, cid, value) {
                Err(to) => {
                    set.insert(to, row(datoms));
                    Ok(at < limit || to < limit)
                }
                Ok(_) => Err(NotLocal),
            }
        }
    }
}

impl KeptKey {
    /// The key's rows as the answer shows them: the first `limit` kept, in
    /// the pieces they are kept in.
    fn rows(&self) -> Rows {
        let Some(local) = &self.exec else { return Rows::default() };
        Rows {
            shape: local.exec.shape.clone(),
            rows: self.placed.shown(local.exec.limit),
        }
    }

    /// Bring this key's rows, and the nested rows of those it shows, in
    /// step with `changes`. Says whether the answer changed.
    fn patch_changes(&mut self, store: &CompactStore, changes: &[(Eid, Option<Datoms>)]) -> Result<bool, NotLocal> {
        let KeptKey {
            exec,
            placed,
            children,
            under,
            ..
        } = self;
        let Some(local) = exec.as_ref() else { return Ok(false) };
        let limit = local.exec.limit.unwrap_or(usize::MAX);
        let nested = !children.is_empty();
        // How many rows sort before a row. A list with no limit shows every
        // row: nothing is counted.
        let index = |placed: &Sorted, piece: usize, offset: usize| match limit {
            usize::MAX => 0,
            _ => placed.index(piece, offset),
        };
        let mut changed = false;

        // The changed entities as rows of the key itself.
        for (id, before) in changes {
            let after = store.entity(id);
            if let (Some(before), Some(after)) = (before, after) {
                if Arc::ptr_eq(before, after) {
                    continue;
                }
            }
            // Where its row was: a kept row holds the triples the entity
            // had, so it sorts where those triples put it.
            let was = match before {
                Some(before) => {
                    let value = local.order_value(store, id, before);
                    match placed.seat(local, store, id, &value) {
                        (piece, Ok(offset)) => {
                            // Two rows that sort as one are not rows this
                            // can tell apart.
                            if placed.row(piece, offset).id != *id {
                                return Err(NotLocal);
                            }
                            Some((piece, offset, value))
                        }
                        _ => None,
                    }
                }
                None => None,
            };
            let now = match after {
                Some(after) => local.place(store, id, after)?.map(|value| (after, value)),
                None => None,
            };

            match (was, now) {
                (None, None) => {}
                // Still a row, sorting where it did: its triples are replaced.
                (Some((piece, offset, old)), Some((after, new))) if local.order(id, &old, id, &new) == Ordering::Equal => {
                    if Arc::ptr_eq(&placed.row(piece, offset).datoms, after) {
                        continue;
                    }
                    let shown = index(placed, piece, offset) < limit;
                    let held = &mut placed.pieces[piece];
                    let rows = Arc::make_mut(&mut held.rows);
                    if offset + 1 == rows.len() {
                        held.last = new;
                    }
                    let row = &mut rows[offset];
                    let had = std::mem::replace(&mut row.datoms, after.clone());
                    if shown {
                        changed = true;
                        if nested {
                            relink(store, children, under, row, &had)?;
                        }
                    }
                }
                (was, now) => {
                    let mut was_shown = false;
                    let mut taken = None;
                    if let Some((piece, offset, _)) = was {
                        was_shown = index(placed, piece, offset) < limit;
                        taken = Some(placed.remove(local, store, piece, offset));
                    }
                    let mut now_shown = false;
                    match now {
                        Some((after, value)) => {
                            let (piece, Err(offset)) = placed.seat(local, store, id, &value) else {
                                return Err(NotLocal);
                            };
                            now_shown = index(placed, piece, offset) < limit;
                            let mut row = Row {
                                id: id.clone(),
                                datoms: after.clone(),
                                children: Vec::new(),
                            };
                            if nested {
                                match (taken, was_shown, now_shown) {
                                    // Shown before and after: its nested
                                    // rows go with it.
                                    (Some(taken), true, true) => {
                                        row.children = taken.children;
                                        relink(store, children, under, &mut row, &taken.datoms)?;
                                    }
                                    (Some(taken), true, false) => let_go(children, under, id, &taken.datoms),
                                    (_, _, true) => {
                                        let (sets, shown) = gather(store, children, id, after)?;
                                        row.children = shown;
                                        under.insert(id.clone(), sets);
                                    }
                                    _ => {}
                                }
                            }
                            placed.insert(local, store, piece, offset, row, value);
                        }
                        None => {
                            if let Some(taken) = taken.filter(|_| nested && was_shown) {
                                let_go(children, under, id, &taken.datoms);
                            }
                        }
                    }
                    changed |= was_shown || now_shown;
                    // A row that left the shown rows made room for the next
                    // one; a row that joined them pushed the last one out.
                    if nested && limit > 0 && limit != usize::MAX && was_shown != now_shown {
                        if was_shown {
                            if let Some((piece, offset)) = placed.at(limit - 1) {
                                let (pid, datoms) = {
                                    let row = placed.row(piece, offset);
                                    (row.id.clone(), row.datoms.clone())
                                };
                                if !under.contains_key(&pid) {
                                    let (sets, shown) = gather(store, children, &pid, &datoms)?;
                                    placed.row_mut(piece, offset).children = shown;
                                    under.insert(pid, sets);
                                }
                            }
                        } else if let Some((piece, offset)) = placed.at(limit) {
                            let (pid, datoms) = {
                                let row = placed.row(piece, offset);
                                (row.id.clone(), row.datoms.clone())
                            };
                            let_go(children, under, &pid, &datoms);
                            if !placed.row(piece, offset).children.is_empty() {
                                placed.row_mut(piece, offset).children = Vec::new();
                            }
                        }
                    }
                }
            }
        }

        if !nested || under.is_empty() {
            return Ok(changed);
        }

        // The changed entities as nested rows of the rows shown. Every row
        // of the key now holds the triples its entity has.
        let mut redo: hashbrown::HashSet<(Eid, usize)> = hashbrown::HashSet::new();
        for (c, spec) in children.iter().enumerate() {
            let KeptChildKind::Local {
                local: child_local,
                link_sym: Some(sym),
                forward,
                forward_refs,
            } = &spec.kind
            else {
                continue;
            };
            for (cid, before) in changes {
                let after = store.entity(cid);
                if let (Some(before), Some(after)) = (before, after) {
                    if Arc::ptr_eq(before, after) {
                        continue;
                    }
                }
                if *forward {
                    let Some(parents) = forward_refs.get(cid) else { continue };
                    let now = match after {
                        Some(cdatoms) => child_local.place(store, cid, cdatoms)?.map(|value| (value, cdatoms)),
                        None => None,
                    };
                    for pid in parents.iter() {
                        let Some(set) = under.get_mut(pid).and_then(|sets| sets.get_mut(c)) else {
                            continue;
                        };
                        let now = now.as_ref().map(|(value, cdatoms)| (value, *cdatoms));
                        if set_child(child_local, store, set, cid, before.as_ref(), now)? {
                            redo.insert((pid.clone(), c));
                        }
                    }
                } else {
                    // The child holds `(child, sym, parent)`: the parents it
                    // named and those it names. One named in both is
                    // brought in step twice, which is once.
                    let none: &[Datom] = &[];
                    let old_links = before.as_deref().map_or(none, |d| CompactStore::values_of(d, *sym));
                    let new_links = after.map_or(none, |d| CompactStore::values_of(d, *sym));
                    let mut now: Option<Option<(SVal, &Datoms)>> = None;
                    for d in old_links.iter().chain(new_links) {
                        let pid = d.v.to_eid();
                        let Some(set) = under.get_mut(&pid).and_then(|sets| sets.get_mut(c)) else {
                            continue;
                        };
                        // Placed once, and only for a child a shown parent is named by.
                        if now.is_none() {
                            now = Some(match after {
                                Some(cdatoms) => child_local.place(store, cid, cdatoms)?.map(|value| (value, cdatoms)),
                                None => None,
                            });
                        }
                        let still = new_links.iter().any(|d| d.v.names(&pid));
                        let now = now
                            .as_ref()
                            .and_then(Option::as_ref)
                            .filter(|_| still)
                            .map(|(value, cdatoms)| (value, *cdatoms));
                        if set_child(child_local, store, set, cid, before.as_ref(), now)? {
                            redo.insert((pid, c));
                        }
                    }
                }
            }
        }

        // Each parent whose nested rows changed shows them anew.
        for (pid, c) in redo {
            let (Some(sets), Some(datoms)) = (under.get(&pid), store.entity(&pid)) else {
                return Err(NotLocal);
            };
            let value = local.order_value(store, &pid, datoms);
            let (piece, Ok(offset)) = placed.seat(local, store, &pid, &value) else {
                return Err(NotLocal);
            };
            let row = placed.row_mut(piece, offset);
            match (row.children.get_mut(c), sets.get(c)) {
                (Some(child), Some(set)) if row.id == pid => *child = child_of(&children[c], set),
                _ => return Err(NotLocal),
            }
            changed = true;
        }
        Ok(changed)
    }
}

impl IncrementalQuery {
    pub fn new() -> IncrementalQuery {
        IncrementalQuery::default()
    }

    /// Whether the answer is being kept in step by its changes. `false` for
    /// a query that is run whole each time.
    pub fn is_kept(&self) -> bool {
        self.kept.is_some()
    }

    /// The query's answer now: exactly what [`query`] returns for the same
    /// store, catalog, page info and query.
    ///
    /// `None` when that is the answer this last gave, row for row: nothing
    /// was computed and nothing a subscriber sees has changed.
    /// [`Self::answer`] gives it again.
    ///
    /// The store must be the one this was last called with, and so must the
    /// query: one `IncrementalQuery` follows one query over one store.
    pub fn refresh(
        &mut self,
        store: &mut CompactStore,
        attrs: &mut AttrsStore,
        page_info: Option<&Value>,
        q: &Value,
    ) -> Option<Snapshot> {
        if let Some(kept) = &mut self.kept {
            if let Some(changes) = store.take_changes() {
                match kept.patch(store, attrs, page_info, &changes) {
                    Some(true) => return Some(kept.answer()),
                    Some(false) => return None,
                    None => {}
                }
            }
        }
        let (answer, kept) = Kept::whole(store, attrs, page_info, q);
        match &kept {
            Some(_) => store.watch_changes(),
            None => store.unwatch_changes(),
        }
        self.kept = kept;
        self.whole_runs += 1;
        Some(answer)
    }

    /// How many times [`Self::refresh`] ran the query whole: the first
    /// answer, and each change it could not follow by the entities that
    /// changed. Every other answer cost what changed.
    pub fn whole_runs(&self) -> u64 {
        self.whole_runs
    }

    /// The answer [`Self::refresh`] last gave, again. `None` for a query
    /// that is not kept ([`Self::is_kept`]).
    pub fn answer(&self) -> Option<Snapshot> {
        self.kept.as_ref().map(Kept::answer)
    }
}

/// Compile a list of 1-hop `ChildPlan`s into incremental `KeptChildSpec`s.
/// Returns `Err(children)` if any child has 2-hop grandchildren or non-local clauses.
fn try_keep_children(store: &CompactStore, children: Vec<ChildPlan>) -> Result<Vec<KeptChildSpec>, Vec<ChildPlan>> {
    // First validate every child without consuming `children` so fallback is lossless.
    let mut specs = Vec::with_capacity(children.len());
    let mut originals = children.into_iter();
    let mut kept_originals: Vec<ChildPlan> = Vec::new();
    while let Some(child) = originals.next() {
        match child.plan {
            None => {
                specs.push(KeptChildSpec {
                    label: child.label,
                    singular: child.singular,
                    holds_one: child.holds_one,
                    kind: KeptChildKind::Empty,
                });
            }
            Some(Plan { exec: None, .. }) => {
                specs.push(KeptChildSpec {
                    label: child.label,
                    singular: child.singular,
                    holds_one: child.holds_one,
                    kind: KeptChildKind::Empty,
                });
            }
            Some(Plan {
                exec: Some(child_exec),
                children: grand_children,
            }) => {
                if !grand_children.is_empty() {
                    // 2-hop+ nested query: fall back to running whole.
                    kept_originals.push(ChildPlan {
                        label: child.label,
                        singular: child.singular,
                        holds_one: child.holds_one,
                        join: child.join,
                        plan: Some(Plan {
                            exec: Some(child_exec),
                            children: grand_children,
                        }),
                    });
                    kept_originals.extend(originals);
                    return Err(reconstruct_children(specs, kept_originals));
                }
                let Some(join) = child.join else {
                    kept_originals.push(ChildPlan {
                        label: child.label,
                        singular: child.singular,
                        holds_one: child.holds_one,
                        join: None,
                        plan: Some(Plan {
                            exec: Some(child_exec),
                            children: Vec::new(),
                        }),
                    });
                    kept_originals.extend(originals);
                    return Err(reconstruct_children(specs, kept_originals));
                };
                match LocalExec::of_child(child_exec, &join, store) {
                    Ok(local) => {
                        specs.push(KeptChildSpec {
                            label: child.label,
                            singular: child.singular,
                            holds_one: child.holds_one,
                            kind: KeptChildKind::Local {
                                local,
                                link_sym: join.link_sym,
                                forward: join.forward,
                                forward_refs: hashbrown::HashMap::new(),
                            },
                        });
                    }
                    Err(child_exec) => {
                        kept_originals.push(ChildPlan {
                            label: child.label,
                            singular: child.singular,
                            holds_one: child.holds_one,
                            join: Some(join),
                            plan: Some(Plan {
                                exec: Some(child_exec),
                                children: Vec::new(),
                            }),
                        });
                        kept_originals.extend(originals);
                        return Err(reconstruct_children(specs, kept_originals));
                    }
                }
            }
        }
    }
    Ok(specs)
}

/// Rebuild original `ChildPlan` list if a later child failed local compilation.
fn reconstruct_children(specs: Vec<KeptChildSpec>, tail: Vec<ChildPlan>) -> Vec<ChildPlan> {
    let mut out = Vec::with_capacity(specs.len() + tail.len());
    for spec in specs {
        let (join, plan) = match spec.kind {
            KeptChildKind::Empty => (None, None),
            KeptChildKind::Local {
                local,
                link_sym,
                forward,
                ..
            } => (
                Some(ChildJoin { link_sym, forward }),
                Some(Plan {
                    exec: Some(local.exec),
                    children: Vec::new(),
                }),
            ),
        };
        out.push(ChildPlan {
            label: spec.label,
            singular: spec.singular,
            holds_one: spec.holds_one,
            join,
            plan,
        });
    }
    out.extend(tail);
    out
}

impl Kept {
    fn answer(&self) -> Snapshot {
        Snapshot {
            data: self.keys.iter().map(|kept| (kept.key.clone(), kept.rows())).collect(),
            page_info: self.page_info.as_ref().map(iq::format_page_info),
        }
    }

    /// Run the query whole, as [`query`] does, and keep its rows if it is a
    /// query that can be kept in step (flat or 1-hop linked).
    fn whole(
        store: &CompactStore,
        attrs: &mut AttrsStore,
        page_info: Option<&Value>,
        q: &Value,
    ) -> (Snapshot, Option<Kept>) {
        crate::probe::count_query_run();
        let Some(q_obj) = q.as_object() else {
            return (Snapshot::default(), None);
        };
        let mut data = Vec::with_capacity(q_obj.len());
        let mut keys = Some(Vec::with_capacity(q_obj.len()));
        for (key, form) in q_obj {
            if key == "$$ruleParams" {
                continue;
            }
            let form = form.as_object().unwrap_or(NO_FORM);
            let key_page = page_info.and_then(|pi| pi.get(key));
            let Plan { exec, children } = plan(store, attrs, key, 0, form, None, key_page);
            let page = PageKey::of(iq::is_leading(form), key_page);
            match exec {
                None => {
                    let (kept, rows) = KeptKey::whole(store, key, None, Vec::new(), page);
                    data.push((key.clone(), rows));
                    match (kept, &mut keys) {
                        (Some(kept), Some(keys)) => keys.push(kept),
                        (None, _) => keys = None,
                        (Some(_), None) => {}
                    }
                }
                Some(exec) => match LocalExec::of(exec) {
                    Ok(local) => match try_keep_children(store, children) {
                        Ok(child_specs) => {
                            let (kept, rows) = KeptKey::whole(store, key, Some(local), child_specs, page);
                            data.push((key.clone(), rows));
                            match (kept, &mut keys) {
                                (Some(kept), Some(keys)) => keys.push(kept),
                                (None, _) => keys = None,
                                (Some(_), None) => {}
                            }
                        }
                        Err(children) => {
                            let plan = Plan {
                                exec: Some(local.exec),
                                children,
                            };
                            data.push((key.clone(), run(store, &plan, None)));
                            keys = None;
                        }
                    },
                    Err(exec) => {
                        let plan = Plan {
                            exec: Some(exec),
                            children,
                        };
                        data.push((key.clone(), run(store, &plan, None)));
                        keys = None;
                    }
                },
            }
        }
        let answer = Snapshot {
            data,
            page_info: page_info.map(iq::format_page_info),
        };
        let kept = keys.map(|keys| Kept {
            catalog: attrs.attrs.clone(),
            attr_count: store.attr_count(),
            page_info: page_info.cloned(),
            keys,
        });
        (answer, kept)
    }

    /// Bring every key in step with the store. `Some(true)`: a row the
    /// answer shows changed, or what goes out beside the rows did.
    /// `Some(false)`: the answer is as it was. `None`: this cannot be told
    /// from the changed entities, or there are more of them than following
    /// is worth; run the query whole.
    fn patch(
        &mut self,
        store: &CompactStore,
        attrs: &AttrsStore,
        page_info: Option<&Value>,
        changes: &[(Eid, Option<Datoms>)],
    ) -> Option<bool> {
        if !Arc::ptr_eq(&self.catalog, &attrs.attrs) || self.attr_count != store.attr_count() {
            return None;
        }
        // Following a change costs about what finding one row whole does.
        // More changes than half the rows kept, nested rows counted: the
        // query is run whole.
        if changes.len() > CHANGES_KEPT {
            let rows: usize = self
                .keys
                .iter()
                .map(|kept| {
                    let nested: usize = kept.under.values().flatten().map(Vec::len).sum();
                    kept.placed.len + nested
                })
                .sum();
            if changes.len() > rows / 2 {
                return None;
            }
        }
        let mut changed = false;
        for kept in &mut self.keys {
            let leading = matches!(kept.page, PageKey::Leading(_));
            if kept.page != PageKey::of(leading, page_info.and_then(|pi| pi.get(&kept.key))) {
                return None;
            }
            changed |= kept.patch_changes(store, changes).ok()?;
        }
        if self.page_info.as_ref() != page_info {
            self.page_info = page_info.cloned();
            changed = true;
        }
        Some(changed)
    }
}

fn has_strays(store: &CompactStore, is_null_through: &[AttrSym]) -> bool {
    !is_null_through.is_empty()
        && store.entities().any(|(id, datoms)| {
            is_null_through
                .iter()
                .any(|sym| CompactStore::values_of(datoms, *sym).iter().any(|d| !d.v.names(id)))
        })
}

impl KeptKey {
    /// Find the key's rows whole: the rows the answer shows, and the key to
    /// keep them in step with. No key when they cannot be kept in step
    /// after all: some row's `$isNull` reads another entity.
    fn whole(
        store: &CompactStore,
        key: &str,
        local: Option<LocalExec>,
        mut children: Vec<KeptChildSpec>,
        page: PageKey,
    ) -> (Option<KeptKey>, Rows) {
        let Some(local) = local else {
            let kept = KeptKey {
                key: key.to_string(),
                exec: None,
                page,
                placed: Sorted::default(),
                children: Vec::new(),
                under: Under::new(),
            };
            return (Some(kept), Rows::default());
        };
        let matched_rows = matched(store, &local.exec, None);
        let strays = has_strays(store, &local.is_null_through)
            || children.iter().any(|spec| match &spec.kind {
                KeptChildKind::Local { local: child_local, .. } => has_strays(store, &child_local.is_null_through),
                KeptChildKind::Empty => false,
            });
        let mut kept = None;
        if !strays {
            let mut placed = Sorted::of(&local, store, matched_rows);
            let mut under = Under::new();
            let mut gathered = true;
            if !children.is_empty() {
                // The nested rows of the rows shown, and of no other.
                let mut left = local.exec.limit.unwrap_or(usize::MAX);
                'shown: for piece in &mut placed.pieces {
                    if left == 0 {
                        break;
                    }
                    let rows = Arc::make_mut(&mut piece.rows);
                    for row in rows.iter_mut().take(left) {
                        match gather(store, &mut children, &row.id, &row.datoms) {
                            Ok((sets, shown)) => {
                                row.children = shown;
                                under.insert(row.id.clone(), sets);
                            }
                            Err(NotLocal) => {
                                gathered = false;
                                break 'shown;
                            }
                        }
                    }
                    left = left.saturating_sub(rows.len());
                }
            }
            if gathered {
                kept = Some((placed, under));
            }
        }
        if let Some((placed, under)) = kept {
            let kept = KeptKey {
                key: key.to_string(),
                exec: Some(local),
                page,
                placed,
                children,
                under,
            };
            let rows = kept.rows();
            (Some(kept), rows)
        } else {
            // Not a key that can be kept in step after all: its rows are
            // found whole, and it is not kept.
            let shape = local.exec.shape.clone();
            let mut rows = matched(store, &local.exec, None);
            if let Some(limit) = local.exec.limit {
                rows.truncate(limit);
            }
            if !children.is_empty() {
                let child_plans = reconstruct_children(children, Vec::new());
                for row in &mut rows {
                    row.children = child_plans
                        .iter()
                        .map(|child| Child {
                            label: child.label.clone(),
                            singular: child.singular,
                            holds_one: child.holds_one,
                            rows: match &child.plan {
                                Some(plan) => run(store, plan, Some(&row.id)),
                                None => Rows::default(),
                            },
                        })
                        .collect();
                }
            }
            (None, Rows { shape, rows: rows.into() })
        }
    }
}
