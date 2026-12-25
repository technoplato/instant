//! The page's own parts, and every way a page is read checked against a
//! plain reading of the namespace.
//!
//! The check ([`check`]) reads a scope with its pages, and the whole
//! namespace without any. What the pages must hand over is worked out from
//! the second reading alone, by rules written here over the values as a host
//! sees them, and the two are compared: no index, no way in and no walk has
//! a part in the second. Both are read under the same waiting writes; what
//! those make of a row is held to a plain reading of its own
//! (`laid_tests.rs`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use instant_core::attrs::AttrsStore;
use instant_core::value::Value;
use serde_json::{json, Value as Json};

use super::*;
use crate::persist::answered::{Asking, KeptList, Link, Spoken, Stands};
use crate::persist::device::{eid, key_of, part_tests, Rows};
use crate::persist::found::tests::{in_step, opened_again};
use crate::persist::laid::{Wait, Waiting};
use crate::persist::{QueryMeta, Store};

// ---------------------------------------------------------------------------
// The page's parts
// ---------------------------------------------------------------------------

#[test]
fn keys_order_as_values_do() {
    let numbers = [
        f64::NEG_INFINITY,
        -1e300,
        -2.5,
        -1.0,
        -1e-300,
        0.0,
        1e-300,
        1.0,
        2.5,
        1e300,
        f64::INFINITY,
    ];
    for pair in numbers.windows(2) {
        assert!(
            number_key(pair[0]) < number_key(pair[1]),
            "{} before {}",
            pair[0],
            pair[1]
        );
    }
    assert_eq!(number_key(-0.0), number_key(0.0), "one zero");
    assert_eq!(
        value_key(&SVal::Int(3)),
        number_key(3.0),
        "a whole number is the same number"
    );
    assert_eq!(number_key(f64::NAN), vec![K_NAN]);

    // Nothing, then booleans, then numbers, then what the store does not place.
    let classes = [
        value_key(&SVal::Null),
        value_key(&SVal::Bool(false)),
        value_key(&SVal::Bool(true)),
        number_key(f64::NEG_INFINITY),
        number_key(f64::INFINITY),
        text_key(""),
        text_key("a"),
        number_key(f64::NAN),
    ];
    for pair in classes.windows(2) {
        assert!(pair[0] < pair[1], "{:?} before {:?}", pair[0], pair[1]);
    }
    // A text is in its key by its first bytes, and an id by its text.
    assert_eq!(text_key(&"a".repeat(200)).len(), 1 + TEXT);
    let id = "11111111-1111-4111-8111-111111111111";
    assert_eq!(value_key(&SVal::string(id)), text_key(id));
    // A text past ASCII has one key, whatever it says: it is not found by
    // its bytes.
    assert_eq!(value_key(&SVal::string("na\u{ef}ve")), vec![K_WIDE]);
    assert_eq!(value_key(&SVal::string("nai\u{308}ve")), vec![K_WIDE]);
    assert!(text_key("zzz") < vec![K_WIDE] && vec![K_WIDE] < number_key(f64::NAN));
}

#[test]
fn two_texts_are_one_to_the_store_only_when_they_must_be_to_a_host() {
    let text = |text: &str| Scalar::Text(text.to_string());
    assert_eq!(alike(&SVal::string("plain"), &text("plain")), Passes::Yes);
    assert_eq!(alike(&SVal::string("plain"), &text("Plain")), Passes::No);
    assert_eq!(
        alike(&SVal::string("na\u{ef}ve"), &text("na\u{ef}ve")),
        Passes::Yes
    );
    // Composed and apart, and a sign that is a letter: the host's to say.
    assert_eq!(
        alike(&SVal::string("nai\u{308}ve"), &text("na\u{ef}ve")),
        Passes::Maybe
    );
    assert_eq!(alike(&SVal::string("\u{212a}"), &text("K")), Passes::Maybe);
    assert_eq!(alike(&SVal::string("K"), &text("\u{212a}")), Passes::Maybe);
    // What is no text is no text, and a number is itself whole or not.
    assert_eq!(alike(&SVal::Int(3), &text("3")), Passes::No);
    assert_eq!(alike(&SVal::Int(3), &Scalar::Number(3.0)), Passes::Yes);
    assert_eq!(alike(&SVal::Bool(true), &Scalar::Number(1.0)), Passes::No);
    assert_eq!(alike(&SVal::Null, &text("")), Passes::No);
    // No text is an id's text but itself.
    let id = text("11111111-1111-4111-8111-111111111111");
    assert_eq!(alike(&SVal::string("na\u{ef}ve"), &id), Passes::No);
    // An id is found by itself; a text past ASCII by nothing.
    assert!(text("11111111-1111-4111-8111-111111111111").finds());
    assert!(!text("na\u{ef}ve").finds());
}

#[test]
fn a_page_reads_from_a_hosts_text() {
    let page = Page::from_json(&json!({
        "pred": {"and": [{"null": "t/a", "one": true}, {"matches": "t/b", "v": "^a"}, {"in": "t/c", "vs": [1, "x"]}]},
        "order": {"attr": "t/at", "desc": true, "one": true},
        "keep": 13,
    }))
    .expect("a page");
    assert_eq!(
        page.pred,
        Some(Pred::And(vec![
            Pred::Null {
                attr: "t/a".into(),
                one: true
            },
            Pred::Any,
            Pred::In {
                attr: "t/c".into(),
                values: vec![Scalar::Number(1.0), Scalar::Text("x".into())],
                one: false
            },
        ]))
    );
    assert_eq!(
        page.order,
        Some(Order {
            attr: "t/at".into(),
            descending: true,
            one: true
        })
    );
    assert_eq!(page.keep, Some(13));

    // A bound with no order bounds nothing.
    assert_eq!(Page::from_json(&json!({"keep": 3})), Some(Page::default()));
    // A value the store does not compare with: only the host can say.
    assert_eq!(Pred::from_json(&json!({"eq": "t/a", "v": [1]})), Pred::Any);
    assert_eq!(
        Pred::from_json(&json!({"lt": "t/a", "v": "text"})),
        Pred::Any
    );
    assert_eq!(Pred::from_json(&json!("anything")), Pred::Any);
    assert_eq!(Page::from_json(&json!([1])), None);

    // The indexes a page is read by: its order when each entity has one
    // place in it, and the parts of its filter that find entities.
    let mut wanted = Vec::new();
    page.indexes(&mut wanted);
    assert_eq!(wanted, ["t/at", "t/a", "t/c"]);
    let mut wanted = Vec::new();
    Page::from_json(&json!({
        "pred": {"or": [{"null": "t/a"}, {"ne": "t/b", "v": 1}]},
        "order": {"attr": "t/at"},
        "keep": 2,
    }))
    .expect("a page")
    .indexes(&mut wanted);
    assert!(
        wanted.is_empty(),
        "a branch that finds nothing leaves the others no use: {wanted:?}"
    );
}

// ---------------------------------------------------------------------------
// A world of items
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len() as u64) as usize]
    }
}

/// Two of these are one text for their first sixty-four bytes, and two are
/// past ASCII.
const KINDS: [&str; 7] = [
    "image",
    "audio",
    "note",
    "a kind with a name longer than the sixty-four bytes a key holds of it: one",
    "a kind with a name longer than the sixty-four bytes a key holds of it: two",
    // One text to a host, of different bytes: its letters composed and apart.
    "na\u{ef}ve",
    "nai\u{308}ve",
];
const TAGS: [&str; 3] = ["red", "green", "blue"];

fn item(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn owner(n: u64) -> String {
    format!("00000000-0000-4000-a000-{n:012}")
}

fn fact(attr: &str, value: Json, time: i64) -> Fact {
    Fact {
        attr: Arc::from(attr),
        value: SVal::from_value(&Value::from_json(&value)),
        time,
    }
}

/// A number an item may be at: whole, or not.
fn a_number(rng: &mut Rng) -> Json {
    match rng.below(4) {
        0 => json!(rng.below(6) as f64),
        1 => json!(rng.below(12) as f64 + 0.5),
        _ => json!(rng.below(12) as i64 - 3),
    }
}

/// Few, so that many items are made at one.
const MOMENTS: u64 = 5;

/// Item `n`, with whatever an item may hold or lack.
fn an_item(rng: &mut Rng, n: u32) -> (Eid, Vec<Fact>) {
    let id = item(n);
    let mut facts = Vec::new();
    if !rng.one_in(8) {
        facts.push(fact("items/id", json!(id), rng.below(MOMENTS) as i64 + 1));
    }
    match rng.below(12) {
        0 => {}
        1 => facts.push(fact("items/at", Json::Null, 7)),
        2 => facts.push(fact("items/at", json!("soon"), 7)),
        3 => facts.push(fact("items/at", json!([1, 2]), 7)),
        4 => {
            // Two values, one newer.
            let older = rng.below(12);
            facts.push(fact("items/at", json!(older), 5));
            facts.push(fact("items/at", json!(older as f64 + 20.5), 9));
        }
        5 => {
            // Two values, equally new.
            let lesser = rng.below(12);
            facts.push(fact("items/at", json!(lesser), 7));
            facts.push(fact("items/at", json!(lesser + 30), 7));
        }
        _ => facts.push(fact("items/at", a_number(rng), 7)),
    }
    if !rng.one_in(6) {
        facts.push(fact("items/kind", json!(rng.pick(&KINDS)), 7));
    }
    if !rng.one_in(3) {
        facts.push(fact("items/flag", json!(rng.one_in(2)), 7));
    }
    for tag in TAGS {
        if rng.one_in(3) {
            facts.push(fact("items/tags", json!(tag), 7));
        }
    }
    if !rng.one_in(4) {
        facts.push(fact("items/owner", json!(owner(rng.below(3))), 7));
    }
    if !rng.one_in(3) {
        facts.push(fact("items/under", json!(item(rng.below(4) as u32)), 7));
    }
    (eid(&id), facts)
}

fn catalog() -> AttrsStore {
    let attrs: Vec<instant_core::attrs::InstantDBAttr> = serde_json::from_value(json!([
        {"id": "a-id", "value-type": "blob", "cardinality": "one", "forward-identity": ["f1", "items", "id"]},
        {"id": "a-at", "value-type": "blob", "cardinality": "one", "forward-identity": ["f2", "items", "at"]},
        {"id": "a-kind", "value-type": "blob", "cardinality": "one", "forward-identity": ["f3", "items", "kind"]},
        {"id": "a-flag", "value-type": "blob", "cardinality": "one", "forward-identity": ["f4", "items", "flag"]},
        {"id": "a-tags", "value-type": "blob", "cardinality": "many", "forward-identity": ["f5", "items", "tags"]},
        {"id": "a-owner", "value-type": "blob", "cardinality": "one", "forward-identity": ["f6", "items", "owner"]},
        {"id": "a-file", "value-type": "blob", "cardinality": "one", "forward-identity": ["f7", "items", "file"]},
        {"id": "a-under", "value-type": "ref", "cardinality": "one", "forward-identity": ["f8", "items", "under"],
         "reverse-identity": ["r8", "items", "over"]},
    ]))
    .unwrap();
    AttrsStore::new(
        attrs
            .into_iter()
            .map(|attr| (attr.id.clone(), attr))
            .collect(),
        None,
    )
}

/// One write of `steps`.
fn writes(steps: &[Json]) -> Vec<Vec<Vec<Value>>> {
    let steps = steps
        .iter()
        .map(|step| {
            step.as_array()
                .expect("a step")
                .iter()
                .map(Value::from_json)
                .collect()
        })
        .collect();
    vec![steps]
}

// ---------------------------------------------------------------------------
// What a page must hand over, from a plain reading
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Row {
    id: String,
    /// As the reading has them, in its order: attribute, value, time.
    facts: Vec<(String, Json, i64)>,
}

fn rows_of(rows: &Rows) -> Vec<Row> {
    rows.entities
        .iter()
        .map(|(id, facts)| Row {
            id: id.to_text().expect("an id"),
            facts: facts
                .iter()
                .map(|fact| (fact.attr.to_string(), fact.value.to_json(), fact.time))
                .collect(),
        })
        .collect()
}

/// The values a host reads of `attr`: all, or with `one` the newest (of
/// equally new ones, the last). An entity is its own `id`.
fn values_of(row: &Row, attr: &str, one: bool) -> Vec<Json> {
    let mut found: Vec<&(String, Json, i64)> =
        row.facts.iter().filter(|fact| fact.0 == attr).collect();
    if one && found.len() > 1 {
        let newest = found.iter().map(|fact| fact.2).max().expect("some");
        let last = *found
            .iter()
            .rev()
            .find(|fact| fact.2 == newest)
            .expect("some");
        found = vec![last];
    }
    if found.is_empty() && attr.ends_with("/id") {
        return vec![json!(row.id)];
    }
    found.into_iter().map(|fact| fact.1.clone()).collect()
}

/// Whether a host reads the two as one value: `None` when they are texts
/// of different bytes and either is past ASCII, which only the host can say.
fn one_value(held: &Json, asked: &Json) -> Option<bool> {
    match (held, asked) {
        (Json::Number(held), Json::Number(asked)) => Some(held.as_f64() == asked.as_f64()),
        (Json::String(held), Json::String(asked)) if held == asked => Some(true),
        (Json::String(held), Json::String(asked)) => {
            // An id's text is no other text.
            let an_id =
                asked.len() == 36 && asked.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-');
            ((held.is_ascii() && asked.is_ascii()) || an_id).then_some(false)
        }
        (Json::Bool(held), Json::Bool(asked)) => Some(held == asked),
        _ => Some(false),
    }
}

/// Whether the filter holds of the row, with each part the store does not
/// know, and each comparison of texts only a host can make, taken to come
/// out as `unknown` wants: to pass the row when it is `true`.
fn holds(pred: &Json, row: &Row, unknown: bool) -> bool {
    let one = pred.get("one").and_then(Json::as_bool).unwrap_or(false);
    let of = |key: &str| {
        pred.get(key)
            .and_then(Json::as_str)
            .map(|attr| values_of(row, attr, one))
    };
    let nothing = |values: &[Json]| values.is_empty() || values.iter().any(Json::is_null);
    if let Some(parts) = pred.get("and").and_then(Json::as_array) {
        return parts.iter().all(|part| holds(part, row, unknown));
    }
    if let Some(parts) = pred.get("or").and_then(Json::as_array) {
        return parts.iter().any(|part| holds(part, row, unknown));
    }
    if let Some(values) = of("null") {
        return nothing(&values);
    }
    if let Some(values) = of("held") {
        return !nothing(&values);
    }
    if let Some(values) = of("eq") {
        return values
            .iter()
            .any(|held| one_value(held, &pred["v"]).unwrap_or(unknown));
    }
    if let Some(values) = of("ne") {
        return values.is_empty()
            || values
                .iter()
                .any(|held| !one_value(held, &pred["v"]).unwrap_or(!unknown));
    }
    if let Some(values) = of("in") {
        let asked = pred["vs"].as_array().expect("values");
        return values.iter().any(|held| {
            asked
                .iter()
                .any(|asked| one_value(held, asked).unwrap_or(unknown))
        });
    }
    let compares: [(&str, fn(f64, f64) -> bool); 4] = [
        ("lt", |x, y| x < y),
        ("le", |x, y| x <= y),
        ("gt", |x, y| x > y),
        ("ge", |x, y| x >= y),
    ];
    for (key, compare) in compares {
        if let Some(values) = of(key) {
            let asked = pred["v"].as_f64().expect("a number");
            return values
                .iter()
                .any(|held| held.as_f64().is_some_and(|held| compare(held, asked)));
        }
    }
    unknown
}

/// Where a row stands in an order: nothing, then booleans, then numbers.
/// `None` when the row holds a text, a list or several values.
fn place_of(row: &Row, attr: &str, one: bool) -> Option<(u8, f64)> {
    match values_of(row, attr, one).as_slice() {
        [] | [Json::Null] => Some((0, 0.0)),
        [Json::Bool(b)] => Some((1, f64::from(u8::from(*b)))),
        [Json::Number(n)] => Some((2, n.as_f64().expect("a number"))),
        _ => None,
    }
}

/// The rows `page` must hand over of `rows`, and no other: every row that
/// may pass and that the bound does not cut. The bound counts the rows that
/// pass whatever the unknown parts say and that have a place; it keeps the
/// first so many and those that tie with the last of them.
fn expected<'a>(rows: &[&'a Row], page: &Json) -> Vec<&'a Row> {
    let pred = page.get("pred").filter(|pred| !pred.is_null());
    let may_pass = |row: &Row| pred.is_none_or(|pred| holds(pred, row, true));
    let surely = |row: &Row| pred.is_none_or(|pred| holds(pred, row, false));
    let order = page
        .get("order")
        .filter(|order| order.get("attr").is_some());
    let keep = order.and(page.get("keep")).and_then(Json::as_u64);
    let mut out: Vec<&Row> = Vec::new();
    let mut placed: Vec<((u8, f64), &Row)> = Vec::new();
    for row in rows.iter().copied().filter(|row| may_pass(row)) {
        let place = match (order, keep) {
            (Some(order), Some(_)) => {
                let one = order.get("one").and_then(Json::as_bool).unwrap_or(false);
                place_of(row, order["attr"].as_str().expect("a name"), one).filter(|_| surely(row))
            }
            _ => None,
        };
        match place {
            Some(place) => placed.push((place, row)),
            None => out.push(row),
        }
    }
    if let (Some(order), Some(keep)) = (order, keep) {
        let descending = order.get("desc").and_then(Json::as_bool).unwrap_or(false);
        placed.sort_by(|x, y| {
            let ordering = x.0.partial_cmp(&y.0).expect("no number is not one");
            if descending {
                ordering.reverse()
            } else {
                ordering
            }
        });
        let mut last: Option<(u8, f64)> = None;
        for (at, (place, row)) in placed.iter().enumerate() {
            if at as u64 >= keep && last != Some(*place) {
                break;
            }
            last = Some(*place);
            out.push(row);
        }
    }
    out
}

/// The rows a scope of the items finds by themselves, and must hand over of
/// `all`, when it is read for a question.
fn found_by_themselves<'r>(all: &'r [Row], scope: &Json, question: Option<&Question>) -> Vec<&'r Row> {
    let of_it = |row: &&Row| match scope.get("where") {
        Some(pair) => values_of(row, pair[0].as_str().expect("a name"), false).contains(&pair[1]),
        None => true,
    };
    let let_in = |row: &&Row| question.is_none_or(|question| question.lets_in(row));
    let roots: Vec<&Row> = all.iter().filter(of_it).filter(let_in).collect();
    expected(&roots, &scope["page"])
}

/// The ids a scope of the items, and its links, must hand over of `all`,
/// when it is read for a question: of the rows that question lets through.
/// Each with whether a place of the scope leads to it that names no fields.
fn reached(all: &[Row], scope: &Json, question: Option<&Question>) -> BTreeMap<String, bool> {
    fn across(
        all: &[Row],
        from: &[&Row],
        scope: &Json,
        question: Option<&Question>,
        into: &mut BTreeMap<String, bool>,
    ) {
        for row in from {
            *into.entry(row.id.clone()).or_default() |= scope.get("fields").is_none();
        }
        for follow in scope["follow"].as_array().into_iter().flatten() {
            let question = question.filter(|_| follow["filter"] != json!(true));
            let link = follow["attr"].as_str().expect("a link");
            let points = |row: &Row, to: &Row| values_of(row, link, false).contains(&json!(to.id));
            let reverse = follow["reverse"] == json!(true);
            // The page is of each one's own.
            for row in from {
                let mut next: Vec<&Row> = match reverse {
                    true => all.iter().filter(|other| points(other, row)).collect(),
                    false => all.iter().filter(|other| points(row, other)).collect(),
                };
                // One that is handed over already is there for every place
                // that leads to it, whatever the answer says of this link.
                next.retain(|other| {
                    let is_there = into.contains_key(&other.id);
                    is_there || question.is_none_or(|question| question.lets_across(other, row, !reverse))
                });
                across(all, &expected(&next, &follow["page"]), follow, question, into);
            }
        }
    }
    let mut into = BTreeMap::new();
    across(all, &found_by_themselves(all, scope, question), scope, question, &mut into);
    into
}

/// What the reads of a question are kept under: the same while the server is
/// asked the same.
fn key(asks: &Json) -> String {
    asks.to_string()
}

/// The server's answer to the question the reads are for.
struct Answer {
    ids: HashSet<String>,
    upto: i64,
    /// All of it is as of this, when a host counted it since.
    whole: Option<i64>,
    /// As the server states it: whether more rows lie on either side, and
    /// the first and the last row.
    before: Option<End>,
    after: Option<End>,
}

/// Which row it is, the value it stands at, and when it was made.
type End = (String, Json, i64);

/// The facts of each row, by its id.
type ById = HashMap<String, Vec<(String, Json, i64)>>;

/// The rows that this device's writes touched, each with the transaction that
/// the server took the last of those as.
type Saved = HashMap<String, i64>;

/// What brings an item in, by the fields a question names.
#[derive(Clone, Debug, Default)]
struct Decides {
    own: Vec<&'static str>,
    /// Of the item it lies under.
    above: Vec<&'static str>,
    /// Of those that lie under it.
    below: Vec<&'static str>,
    /// The question does not say.
    is_unsaid: bool,
}

/// A question, with what the rules about it go by.
struct Question {
    /// What the server was asked.
    asks: Json,
    decides: Decides,
    /// The same of the item that one lies under, and of those that lie under
    /// one, at each place where the question goes on to them.
    across: [Vec<Decides>; 2],
    /// The order a host states for it.
    order: Option<Json>,
    /// `None`: the server never answered it.
    answer: Option<Answer>,
    /// What the client knows of how far the server went on since.
    stands: Stands,
    touched: HashSet<String>,
    saved: Saved,
    /// Which row a write that waits gives which value.
    given: HashSet<(String, String)>,
    /// Since when the device has it that a row lies under another.
    linked: HashMap<String, i64>,
    /// The rows that something newer than the answer brings in,
    newer: HashSet<String>,
    /// and across its links by what is asked for there.
    newer_across: [HashSet<String>; 2],
}

/// The transactions as of which an answer has the last word on a row that it
/// lacks: on what the device has of the row, and on what it has not.
#[derive(Clone, Copy)]
struct LastWord {
    said: i64,
    stands: i64,
}

impl Question {
    fn upto_on_disk(&self) -> i64 {
        self.answer.as_ref().map_or(0, |answer| answer.upto)
    }

    /// On a row that it asks for by itself.
    fn last_word(&self) -> LastWord {
        let said = self.stands.kept.and_then(|list| list.counted).unwrap_or(self.upto_on_disk());
        LastWord { said, stands: self.stands.upto.unwrap_or(said) }
    }

    /// On one that lies under another. A host counts the rows of its list and
    /// nothing under them, so for that a list is as it was last answered
    /// whole, also when nobody keeps it any more.
    fn last_word_under(&self) -> LastWord {
        let on_disk = self.answer.as_ref().and_then(|answer| answer.whole);
        let whole = match self.stands.kept {
            Some(list) => list.whole.or(on_disk).unwrap_or(self.upto_on_disk()),
            None => match on_disk {
                Some(whole) => whole,
                None => return self.last_word(),
            },
        };
        LastWord { said: whole, stands: whole }
    }

    /// The answer holds it, or cannot: it is this device's own.
    fn is_known(&self, id: &str) -> bool {
        let answer = self.answer.as_ref().expect("an answer");
        answer.ids.contains(id) || self.touched.contains(id)
    }

    /// Whether this device saved something of it since a word up to `number`.
    fn is_saved_since(&self, id: &str, number: i64) -> bool {
        self.saved.get(id).is_some_and(|taken| *taken > number)
    }

    /// Whether something newer than the answer brings the item in, of what
    /// `decides` about it: a field that the device has since after what the
    /// question last `said`; or one that is not there, when the row that lacks
    /// it changed since the answer was last said to stand. Where no row says
    /// since when, the server was not heard of the question at all. `bare` are
    /// the rows without the writes.
    fn is_newer(
        &self,
        decides: &Decides,
        LastWord { said, stands }: LastWord,
        store: &mut Store,
        bare: &ById,
        waiting: &Waiting,
        id: &str,
    ) -> bool {
        // The number of a row, and since when each of the fields is there.
        let mut since = |id: &str, fields: &[&str]| -> (i64, Vec<Option<i64>>) {
            // A write that waits says it, of a row that a link leads to.
            let is_said_now = steps_of(waiting).any(|step| {
                step[1] == id && (step[0] == "delete-entity" || fields.contains(&&*step[2].replace("a-", "items/")))
            });
            match is_said_now {
                true => (0, vec![Some(i64::MAX)]),
                false => store.read(|tx| tx.device_told(&eid(id), fields)).expect("since when"),
            }
        };
        let lies_under = |id: &str| -> Vec<String> {
            let facts = bare.get(id).into_iter().flatten().filter(|fact| fact.0 == "items/under");
            facts.map(|fact| fact.1.as_str().expect("an id").to_string()).collect()
        };
        // Each with whether no row says since when a field lacks.
        let (number, mut own) = since(id, &decides.own);
        own.extend(decides.is_unsaid.then_some(None));
        let mut looks = vec![(number, own, false)];
        let mut there = |one: &String, fields: &[&str]| {
            let (number, told) = since(one, fields);
            (number, told, number == i64::MIN)
        };
        if !decides.above.is_empty() {
            // That there is none is a field of its own that lacks.
            looks.extend(lies_under(id).iter().map(|one| there(one, &decides.above)));
        }
        if !decides.below.is_empty() {
            let mut below: BTreeSet<String> =
                bare.keys().filter(|one| lies_under(one).iter().any(|to| to == id)).cloned().collect();
            let given = steps_of(waiting).filter(|step| step[2] == "a-under" && step[3] == id);
            below.extend(given.map(|step| step[1].clone()));
            looks.extend(below.iter().map(|one| there(one, &decides.below)));
            if below.is_empty() {
                looks.push((number, vec![None], true));
            }
        }
        looks.into_iter().any(|(number, told, is_unsaid)| {
            let since_then = number > stands || (is_unsaid && self.stands.upto.is_none());
            told.iter().flatten().any(|told| *told > said) || (told.contains(&None) && since_then)
        })
    }

    fn lets_in(&self, row: &Row) -> bool {
        let Some(answer) = &self.answer else { return true };
        let is_saved = self.is_saved_since(&row.id, self.last_word().said);
        if self.is_known(&row.id) || is_saved || self.newer.contains(&row.id) {
            return true;
        }
        let place = |value: &Json| {
            let one = |attr: &str| self.order.as_ref().is_some_and(|order| order["attr"] == json!(attr));
            let attr = if one("items/at") { "items/at" } else { "items/flag" };
            let held = Row { id: String::new(), facts: vec![(attr.to_string(), value.clone(), 1)] };
            place_of(&held, attr, true)
        };
        // Where a host states no order the question may be in the server's
        // own: by when it made the rows, and up when it says no way.
        let options = &self.asks["items"]["$"];
        let made = match (&self.order, &options["order"]) {
            (None, Json::Null) => Some("asc"),
            (None, order) => order["serverCreatedAt"].as_str(),
            _ => None,
        };
        let (stands, descending) = match &self.order {
            Some(order) => {
                let one = order["one"] == json!(true);
                (place_of(row, order["attr"].as_str().expect("a name"), one), order["desc"] == json!(true))
            }
            None => {
                let own = row.facts.iter().find(|fact| fact.0 == "items/id").filter(|_| made.is_some());
                (own.map(|fact| (2, fact.2 as f64)), made == Some("desc"))
            }
        };
        // Nobody was told when the server made it, the host as little as
        // the device: it lies past no end that goes by that.
        if made.is_some() && stands.is_none() {
            return false;
        }
        let past = |end: &Option<End>, beyond: std::cmp::Ordering| {
            let Some((id, value, made)) = end else { return false };
            let edge = if self.order.is_some() { place(value) } else { Some((2, *made as f64)) };
            // Whoever cannot say on which side it lies hands it over.
            let (Some(stands), Some(edge)) = (stands, edge) else { return true };
            let side = stands.partial_cmp(&edge).expect("no number is not one").then_with(|| row.id.cmp(id));
            side == if descending { beyond.reverse() } else { beyond }
        };
        past(&answer.before, std::cmp::Ordering::Less) || past(&answer.after, std::cmp::Ordering::Greater)
    }

    /// Of one that lies across a link from `parent`: the server tells each
    /// link that a row of the answer comes to have.
    fn lets_across(&self, row: &Row, parent: &Row, holds_the_link: bool) -> bool {
        let Some(answer) = &self.answer else { return true };
        let linked_here = || self.given.contains(&(parent.id.clone(), row.id.clone()));
        let (holder, newer) = match holds_the_link {
            true => (parent, &self.newer_across[0]),
            false => (row, &self.newer_across[1]),
        };
        self.is_known(&row.id)
            || self.is_saved_since(&row.id, self.last_word_under().stands)
            || !answer.ids.contains(&parent.id)
            || self.linked.get(&holder.id).is_some_and(|linked| *linked > self.last_word_under().stands)
            || (holds_the_link && linked_here())
            || newer.contains(&row.id)
    }
}

/// Read `scope`, and hold what comes to what the whole namespace says it
/// must be.
fn check(store: &mut Store, scope: &Json, when: &str) {
    check_under(store, scope, &Waiting::none(), when);
}

/// [`check`], with the writes of `waiting` over the rows.
fn check_under(store: &mut Store, scope: &Json, waiting: &Arc<Waiting>, when: &str) {
    check_for(store, scope, None, waiting, when);
}

/// [`check_under`], for a question when one is asked.
fn check_for(store: &mut Store, scope: &Json, question: Option<&mut Question>, waiting: &Arc<Waiting>, when: &str) {
    let whole = store.device_read_under(&Scope::of("items"), waiting).expect("read");
    let all = rows_of(&whole);
    let (mut asking, mut asked) = (Asking::default(), None);
    let mut scope = scope.clone();
    if let Some(question) = question {
        let bare = store.device_read_under(&Scope::of("items"), &Waiting::none()).expect("read");
        let bare: ById = rows_of(&bare).into_iter().map(|row| (row.id, row.facts)).collect();
        question.linked = linked(store, &all);
        question.touched = touched(&bare, waiting, &all);
        question.given = given(waiting);
        let mut newer = |places: &[Decides], last: LastWord| -> HashSet<String> {
            let mut newer_by =
                |row: &Row, decides: &Decides| question.is_newer(decides, last, store, &bare, waiting, &row.id);
            let newer = all.iter().filter(|row| places.iter().any(|decides| newer_by(row, decides)));
            newer.map(|row| row.id.clone()).collect()
        };
        let across = [0, 1].map(|way| newer(&question.across[way], question.last_word_under()));
        question.newer = newer(std::slice::from_ref(&question.decides), question.last_word());
        question.newer_across = across;
        asking.stands = question.stands;
        // The items are linked to one another: read to filter by, the
        // answer has no word of any.
        let filters = scope["follow"].as_array().is_some_and(|links| links.iter().any(|link| link["filter"] == json!(true)));
        let spoken = if filters { Spoken::Perhaps } else { Spoken::Of };
        asking.spaces = Some(HashMap::from([("items".into(), spoken)]));
        let links = scope["follow"].as_array().into_iter().flatten().filter(|link| link["filter"] != json!(true));
        asking.links = links
            .map(|link| Link {
                name: link["attr"].as_str().expect("a link").into(),
                reverse: link["reverse"] == json!(true),
                to: "items".into(),
            })
            .collect();
        scope["asked"] = json!({"key": key(&question.asks), "order": question.order});
        asked = Some(&*question);
    }
    let scope = &scope;
    let want: BTreeSet<String> = reached(&all, scope, asked).into_keys().collect();

    let paged = Scope::from_json(scope).expect("a scope");
    assert!(paged.page.is_some(), "{scope}");
    let got = store.read(|tx| tx.device_read_for(&paged, &asking, waiting)).expect("read");
    let have: BTreeSet<String> = got.entities.iter().filter_map(|(id, _)| id.to_text()).collect();
    if have != want {
        let when = asked.map_or(when.to_string(), |question| {
            let ends = question.answer.as_ref().map(|answer| (answer.upto, &answer.before, &answer.after));
            format!("{when}: {:?}, answered {ends:?}, {:?}", question.decides, question.stands)
        });
        let in_one = |row: &&Row| have.contains(&row.id) != want.contains(&row.id);
        let odd: Vec<&Row> = all.iter().filter(in_one).collect();
        let decides = ["items/under", "items/flag", "items/kind", "items/at", "items/owner", "items/tags"];
        let mut since = |row: &Row| store.read(|tx| tx.device_told(&eid(&row.id), &decides)).expect("since when");
        let every: Vec<String> = all.iter().map(|row| format!("{row:?} since {:?}", since(row))).collect();
        panic!("{when}: {scope}\nin one alone: {odd:?}\nhanded over: {have:?}\nof all:\n{}", every.join("\n"));
    }
    if let Some(question) = asked {
        // What a read of the question handed over, one by its ids does too,
        // if it can tell. Of no entity it can.
        let can_tell = asking.spaces.as_ref().is_some_and(|spaces| spaces["items"] == Spoken::Of);
        let leaves_out = (can_tell || got.entities.is_empty()).then(Vec::new);
        let ids: Vec<Eid> = got.entities.iter().map(|(id, _)| id.clone()).collect();
        let by_ids = [(key(&question.asks), asking.stands)];
        let again = store.read(|tx| tx.device_entities_for(&ids, None, &by_ids, &asking.open, waiting)).expect("read by ids");
        assert_eq!((again.gone, again.left_out), (Vec::new(), vec![leaves_out]), "{when}: {scope}");
        assert_eq!(again.entities, got.entities, "{when}: {scope}");
        // And what the rows it found by themselves lead to, for a host that
        // shows those: together all of it, and one of them no more.
        let found: Vec<&str> = found_by_themselves(&all, scope, Some(question)).iter().map(|row| &*row.id).collect();
        let mut leads_to = |these: &[&str]| -> BTreeSet<String> {
            let mut part = scope.clone();
            part["page"] = json!({"pred": {"in": "items/id", "vs": these, "one": true}});
            part["asked"] = json!({"key": key(&question.asks), "shown": true});
            let part = Scope::from_json(&part).expect("a scope");
            let asking = Asking { stands: asking.stands, ..Asking::default() };
            let read = store.read(|tx| tx.device_read_for(&part, &asking, waiting)).expect("read from what is shown");
            read.entities.iter().filter_map(|(id, _)| id.to_text()).collect()
        };
        assert_eq!(leads_to(&found), have, "{when}, from {found:?}: {scope}");
        if let Some(one) = found.first() {
            let of_one = leads_to(&[*one]);
            assert!(of_one.contains(*one) && of_one.is_subset(&have), "{when}, from {one}: {of_one:?}: {scope}");
        }
    }
    assert_eq!(have.len(), got.entities.len(), "{when}, each once: {scope}");
    // Each entity as the plain reading has it.
    let held: HashMap<&Eid, &Facts> = whole
        .entities
        .iter()
        .map(|(id, facts)| (id, facts))
        .collect();
    for (id, facts) in &got.entities {
        assert_eq!(held.get(id), Some(&facts), "{when}: {scope}");
    }
    check_in_part(store, &all, scope, asked, &asking, waiting, &got, when);
}

/// The same read, which handed over `got`, for a host that uses some facts of
/// the items at some places, and at others all of them. And all the items by
/// their ids.
#[allow(clippy::too_many_arguments)]
fn check_in_part(
    store: &mut Store,
    all: &[Row],
    scope: &Json,
    question: Option<&Question>,
    asking: &Asking,
    waiting: &Arc<Waiting>,
    got: &Rows,
    when: &str,
) {
    // By dice of its own: what happens in a world is as it was.
    let text = format!("{when}: {scope}");
    let seed =
        text.bytes().fold(0xCBF2_9CE4_8422_2325, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01B3));
    let mut rng = Rng(seed | 1);
    let mut named: Vec<String> = Vec::new();
    let mut scope = scope.clone();
    let mut name = |place: &mut Json| {
        if !rng.one_in(4) {
            let fields: Vec<&str> = (0..rng.below(4)).map(|_| rng.pick(&FIELDS)).collect();
            named.extend(fields.iter().map(|field| field.to_string()));
            place["fields"] = json!(fields);
        }
    };
    name(&mut scope);
    for follow in scope.get_mut("follow").and_then(Json::as_array_mut).into_iter().flatten() {
        name(follow);
    }

    let uncut = reached(all, &scope, question).into_iter().filter(|(_, is_whole)| *is_whole).map(|(id, _)| id).collect();
    let named_scope = Scope::from_json(&scope).expect("a scope");
    let part = store.read(|tx| tx.device_read_for(&named_scope, asking, waiting)).expect("read in part");
    part_tests::hold(got, &named, &uncut, &part, || format!("{when}: {scope}"));

    let ids: Vec<Eid> = all.iter().map(|row| eid(&row.id)).chain([eid(&item(9_999))]).collect();
    let asked: Vec<(String, Stands)> =
        question.iter().map(|question| (key(&question.asks), asking.stands)).collect();
    let mut by_ids = |fields: Option<&[String]>| {
        store.read(|tx| tx.device_entities_for(&ids, fields, &asked, &asking.open, waiting)).expect("read by ids")
    };
    let (whole, part) = (by_ids(None), by_ids(Some(&named)));
    part_tests::hold(&whole, &named, &BTreeSet::new(), &part, || format!("{when}, by ids: {scope}"));
    // An item that stands in the question by itself is never left out,
    // however a read came to it before.
    let Some(question) = question else { return };
    for at in whole.left_out.iter().flatten().flatten() {
        let id = whole.entities[*at].0.to_text().expect("an id");
        let row = all.iter().find(|row| row.id == id).expect("one of them");
        assert!(!question.lets_in(row), "{when}, by ids: {scope}: left out {row:?}");
    }
}

/// What a host may name of an item, and what no item has.
const FIELDS: [&str; 9] = [
    "items/at",
    "items/file",
    "items/flag",
    "items/id",
    "items/kind",
    "items/owner",
    "items/tags",
    "items/under",
    "others/at",
];

/// Since when the device has it of each of `rows` that it lies under another.
fn linked(store: &mut Store, rows: &[Row]) -> HashMap<String, i64> {
    let mut since = |row: &Row| -> Option<(String, i64)> {
        let (_, told) = store.read(|tx| tx.device_told(&eid(&row.id), &["items/under"])).expect("since when");
        Some((row.id.clone(), told[0]?))
    };
    rows.iter().filter_map(|row| since(row)).collect()
}

/// The rows the writes name, and those they change without naming them.
fn touched(bare: &ById, waiting: &Waiting, under: &[Row]) -> HashSet<String> {
    let mut touched: HashSet<String> = steps_of(waiting).map(|step| step[1].clone()).collect();
    touched.extend(under.iter().filter(|row| bare.get(&row.id) != Some(&row.facts)).map(|row| row.id.clone()));
    touched
}

/// The rows the writes give a value, each with the value. Whether it stands
/// is for the rows to say.
fn given(waiting: &Waiting) -> HashSet<(String, String)> {
    let gives = steps_of(waiting).filter(|step| step[0] == "add-triple");
    gives.map(|step| (step[1].clone(), step[3].clone())).collect()
}

/// The words of each step of the writes that wait: what it does, the row, the
/// attribute and the value. One that is no text is none here.
fn steps_of(waiting: &Waiting) -> impl Iterator<Item = [String; 4]> + '_ {
    let word = |step: &[Value], at: usize| step.get(at).and_then(Value::as_str).unwrap_or_default().to_string();
    let steps = waiting.writes.iter().flat_map(|write| write.steps.iter());
    steps.map(move |step| [0, 1, 2, 3].map(|at| word(step, at)))
}

// ---------------------------------------------------------------------------
// Pages at random
// ---------------------------------------------------------------------------

/// A question about the items, and an answer the server gave it some time,
/// in place of the one before.
fn a_question(rng: &mut Rng, store: &mut Store, items: u32) -> Question {
    let order = (!rng.one_in(4)).then(|| {
        let attr = rng.pick(&["items/at", "items/at", "items/flag"]);
        json!({"attr": attr, "desc": rng.one_in(2), "one": !rng.one_in(5)})
    });
    let edge = |rng: &mut Rng, chance: u64| {
        rng.one_in(chance).then(|| {
            let value = if rng.one_in(8) { json!("soon") } else { a_number(rng) };
            (item(rng.below(u64::from(items)) as u32), value, rng.below(MOMENTS) as i64 + 1)
        })
    };
    let answer = Answer {
        ids: (0..items).filter(|_| rng.one_in(3)).map(item).collect(),
        upto: rng.below(NUMBERS) as i64,
        whole: rng.one_in(4).then(|| rng.below(NUMBERS) as i64),
        before: edge(rng, 4),
        after: edge(rng, 2),
    };
    let (conditions, mut decides) = a_condition(rng);
    let mut options = match (&order, rng.below(4)) {
        (Some(_), _) => json!({"order": {"at": "asc"}}),
        (None, 0) => json!({}),
        (None, 1) => json!({"order": {"serverCreatedAt": "asc"}}),
        (None, 2) => json!({"order": {"serverCreatedAt": "desc"}}),
        // By a value that the host reads by rules of its own.
        (None, _) => json!({"order": {"kind": "asc"}}),
    };
    if !rng.one_in(3) {
        options["where"] = conditions;
    } else {
        decides = Decides::default();
    }
    let is_cut = rng.one_in(3);
    if is_cut {
        options["limit"] = json!(3);
    }
    if is_cut || options.get("where").is_none() {
        // Of a page the order brings a row in too, and of all the items that
        // it is one.
        let by = |field: &str| is_cut && options["order"].get(field).is_some();
        decides.own.push(if by("at") { "items/at" } else if by("kind") { "items/kind" } else { "items/id" });
    }
    let mut asks = json!({"items": {"$": options}});
    let mut across: [Vec<Decides>; 2] = Default::default();
    const LINKS: [&str; 2] = ["under", "over"];
    for link in LINKS {
        let Some(mut asked) = a_place(rng, link, &mut across) else { continue };
        // From some it goes on, across the same link or the other one.
        let then = rng.pick(&LINKS);
        if let Some(there) = rng.one_in(3).then(|| a_place(rng, then, &mut across)).flatten() {
            asked[then] = there;
        }
        asks["items"][link] = asked;
    }
    for places in across.iter_mut().filter(|places| places.is_empty()) {
        places.push(Decides { is_unsaid: true, ..Decides::default() });
    }
    answered(store, &asks, &answer);
    // The server went on with it, or its host counted it; or nobody knows of
    // either.
    let known = |rng: &mut Rng| (!rng.one_in(3)).then(|| rng.below(NUMBERS) as i64);
    let kept = rng.one_in(3).then(|| KeptList { counted: known(rng), whole: known(rng) });
    let said = kept.and_then(|list| list.counted).unwrap_or(answer.upto);
    let stands = Stands { upto: known(rng).map(|further| said + further), kept };
    let (touched, saved, given, linked, newer, newer_across) = Default::default();
    let answer = Some(answer);
    Question { asks, decides, across, order, answer, stands, touched, saved, given, linked, newer, newer_across }
}

/// What a question asks for of the items across `link`. What decides about
/// those there goes to `across`. `None`: it does not go there, though the
/// reads do.
fn a_place(rng: &mut Rng, link: &str, across: &mut [Vec<Decides>; 2]) -> Option<Json> {
    let by = |field: &'static str| Decides { own: vec![field], ..Decides::default() };
    let (conditions, decides) = a_condition(rng);
    let (asked, decides) = match rng.below(5) {
        0 => return None,
        // For all of them, it is the link and nothing else.
        1 => (json!({}), Decides::default()),
        2 => (json!({"$": {"order": {"at": "asc"}, "limit": 2}}), by("items/at")),
        3 => (json!({"$": {"where": conditions, "first": 2}}), decides),
        _ => (json!({"$": {"where": conditions}}), decides),
    };
    across[usize::from(link == "over")].push(decides);
    Some(asked)
}

/// What a question may ask of an item, and what decides about that.
fn a_condition(rng: &mut Rng) -> (Json, Decides) {
    let decides = |own: &[&'static str], above: &[&'static str], below: &[&'static str]| Decides {
        own: own.to_vec(),
        above: above.to_vec(),
        below: below.to_vec(),
        is_unsaid: false,
    };
    let mut all = vec![
        (json!({"kind": "draft"}), decides(&["items/kind"], &[], &[])),
        (json!({"kind": {"$isNull": true}, "tags": "one"}), decides(&["items/kind", "items/tags"], &[], &[])),
        (
            json!({"and": [{"flag": true}, {"or": [{"at": {"$gt": 3}}, {"owner": "nobody"}]}]}),
            decides(&["items/flag", "items/at", "items/owner"], &[], &[]),
        ),
        (json!({"under": item(1)}), decides(&["items/under"], &[], &[])),
        (json!({"under.kind": "note", "flag": true}), decides(&["items/under", "items/flag"], &["items/kind"], &[])),
        (json!({"over": item(1)}), decides(&[], &[], &["items/under"])),
        (json!({"over.flag": true, "kind": "note"}), decides(&["items/kind"], &[], &["items/under", "items/flag"])),
    ];
    all.swap_remove(rng.below(all.len() as u64) as usize)
}

/// The server's answer to what it `asks` is this one from here on.
fn answered(store: &mut Store, asks: &Json, answer: &Answer) {
    let ends = |end: &Option<End>| end.as_ref().map(|(id, value, made)| json!([id, "a-at", value, made]));
    let info = json!({"items": {
        "start-cursor": ends(&answer.before), "end-cursor": ends(&answer.after),
        "has-previous-page?": answer.before.is_some(), "has-next-page?": answer.after.is_some(),
    }});
    let meta = QueryMeta {
        query: asks.to_string(),
        version: None,
        processed_tx_id: Some(answer.upto),
        whole_tx_id: answer.whole,
        page_info: Some(info.to_string()),
        aggregate: None,
    };
    let keys: Vec<Vec<u8>> = answer.ids.iter().map(|id| key_of(&eid(id))).collect();
    let rows = keys.iter().map(|key| (key.as_slice(), &b"some facts"[..]));
    store.write(|tx| tx.save_query(&key(asks), &meta, rows)).expect("an answer");
}

/// The server's transactions the rows and the answers of a world are of.
const NUMBERS: u64 = 12;

fn a_leaf(rng: &mut Rng, items: u32) -> Json {
    let one = !rng.one_in(4);
    match rng.below(15) {
        0 => json!({"null": "items/at", "one": one}),
        1 => json!({"null": "items/kind", "one": true}),
        2 => json!({"held": "items/flag", "one": true}),
        3 => json!({"held": "items/at", "one": one}),
        4 => json!({"eq": "items/kind", "v": rng.pick(&KINDS), "one": true}),
        5 => json!({"ne": "items/kind", "v": rng.pick(&KINDS), "one": true}),
        6 => json!({"eq": "items/at", "v": a_number(rng), "one": one}),
        7 => json!({"in": "items/at", "vs": [a_number(rng), a_number(rng), "soon"], "one": one}),
        8 => {
            let op = rng.pick(&["lt", "le", "gt", "ge"]);
            let mut leaf = json!({"v": a_number(rng), "one": one});
            leaf[op] = json!("items/at");
            leaf
        }
        9 => json!({"eq": "items/flag", "v": rng.one_in(2), "one": true}),
        10 => json!({"eq": "items/owner", "v": owner(rng.below(4)), "one": true}),
        11 => json!({"in": "items/owner", "vs": [owner(rng.below(4)), "nobody"], "one": true}),
        12 => json!({"eq": "items/tags", "v": rng.pick(&TAGS)}),
        13 => json!({"eq": "items/id", "v": item(rng.below(u64::from(items) + 2) as u32)}),
        _ => json!({"like": "items/kind", "v": "%a%"}),
    }
}

fn a_filter(rng: &mut Rng, items: u32, depth: u32) -> Json {
    if depth == 0 || rng.one_in(3) {
        return a_leaf(rng, items);
    }
    let parts: Vec<Json> = (0..rng.below(4))
        .map(|_| a_filter(rng, items, depth - 1))
        .collect();
    if rng.one_in(2) {
        json!({"and": parts})
    } else {
        json!({"or": parts})
    }
}

/// A page of the items, the bound up to `most`.
fn a_page(rng: &mut Rng, items: u32, most: u64) -> Json {
    let mut page = serde_json::Map::new();
    if !rng.one_in(4) {
        page.insert("pred".into(), a_filter(rng, items, 2));
    }
    if !rng.one_in(4) {
        let attr = rng.pick(&[
            "items/at",
            "items/at",
            "items/at",
            "items/flag",
            "items/kind",
        ]);
        page.insert(
            "order".into(),
            json!({"attr": attr, "desc": rng.one_in(2), "one": !rng.one_in(5)}),
        );
        if !rng.one_in(5) {
            page.insert("keep".into(), json!(rng.below(most)));
        }
    }
    json!(page)
}

/// A read of the items with a page, and now and then of those under each, or
/// of the one each is under, with a page of their own.
fn a_scope(rng: &mut Rng, items: u32, most: u64) -> Json {
    let mut scope = json!({"ns": "items", "page": a_page(rng, items, most)});
    if rng.one_in(6) {
        scope["where"] = json!(["items/owner", owner(rng.below(4))]);
    }
    if rng.one_in(3) {
        scope["follow"] = json!([
            {"attr": "items/under", "reverse": !rng.one_in(3), "page": a_page(rng, items, 4)},
        ]);
    }
    scope
}

/// Rows arrive in one of three ways. What finds them goes into the tables at
/// once, or it is in the run until it is put there: for the parts of an
/// older store's rows, and for what this device makes itself.
///
/// In a world whose process may end (`ends`) no part of an older store's
/// comes: what is lost of one is its copy's to bring again.
fn arrive(
    rng: &mut Rng,
    store: &mut Store,
    attrs: &AttrsStore,
    fresh: Vec<(Eid, Vec<Fact>)>,
    ends: bool,
    saved: &mut Saved,
) {
    if rng.one_in(2) {
        store.write(|tx| tx.device_import(fresh)).expect("import");
    } else if !ends {
        store.write(|tx| tx.older_rows_take(fresh)).expect("a turn");
    } else {
        let steps: Vec<Json> = fresh
            .iter()
            .flat_map(|(id, facts)| facts.iter().map(move |fact| (id.to_text().expect("an id"), fact)))
            .map(|(id, fact)| {
                let label = fact.attr.split_once('/').expect("a name").1;
                json!(["add-triple", id, format!("a-{label}"), fact.value.to_json()])
            })
            .collect();
        let upto = rng.below(NUMBERS) as i64;
        store.write(|tx| tx.device_apply(&Waiting::of(attrs, &writes(&steps)), upto)).expect("made here");
        are_saved(saved, fresh.iter().map(|(id, _)| id.to_text().expect("an id")), upto);
    }
}

fn are_saved(saved: &mut Saved, touched: impl IntoIterator<Item = String>, upto: i64) {
    for id in touched {
        let last = saved.entry(id).or_insert(upto);
        *last = upto.max(*last);
    }
}

/// What a write says of a few of the items, and of one there is not.
fn a_few_steps(rng: &mut Rng, items: u32) -> Vec<Json> {
    let step = |rng: &mut Rng| {
        let id = item(rng.below(u64::from(items) + 1) as u32);
        match rng.below(8) {
            0 => json!(["delete-entity", id, "items"]),
            1 | 2 => json!(["add-triple", id, "a-at", a_number(rng)]),
            3 => json!(["add-triple", id, "a-at", "later"]),
            4 => json!(["add-triple", id, "a-kind", rng.pick(&KINDS)]),
            5 => json!(["add-triple", id, "a-tags", rng.pick(&TAGS)]),
            6 => json!(["add-triple", id, "a-under", item(rng.below(4) as u32)]),
            _ => json!(["add-triple", id, "a-owner", owner(rng.below(4))]),
        }
    };
    (0..rng.below(6)).map(|_| step(rng)).collect()
}

/// New rows arrive, the server takes writes of others, some of the run goes
/// into its tables, and with `ends` the process may end and another open the
/// store.
fn change(
    rng: &mut Rng,
    store: &mut Store,
    attrs: &AttrsStore,
    items: &mut u32,
    ends: bool,
    saved: &mut Saved,
) {
    let mut fresh = Vec::new();
    for _ in 0..rng.below(4) {
        fresh.push(an_item(rng, *items));
        *items += 1;
    }
    arrive(rng, store, attrs, fresh, ends, saved);
    let steps = a_few_steps(rng, *items);
    if !steps.is_empty() {
        let upto = rng.below(NUMBERS) as i64;
        let every = |store: &mut Store| {
            rows_of(&store.device_read_under(&Scope::of("items"), &Waiting::none()).expect("read"))
        };
        let bare: ById = every(store).into_iter().map(|row| (row.id, row.facts)).collect();
        let taken = Waiting::of(attrs, &writes(&steps));
        store.write(|tx| tx.device_apply(&taken, upto)).expect("apply");
        are_saved(saved, touched(&bare, &taken, &every(store)), upto);
    }
    if rng.one_in(2) {
        let most = rng.below(40) as usize + 1;
        store.write(|tx| tx.settle_run(most)).expect("settle");
    }
    if ends && rng.one_in(3) {
        opened_again(store);
    }
}

#[test]
fn every_page_is_what_a_plain_reading_of_the_namespace_says_it_must_be() {
    read_at_random(Rng(0x9E37_79B9_7F4A_7C15), false);
}

/// The same reads, each for a question: of the rows its answer leaves out,
/// only what is newer, or may lie past the end of a page, is handed over,
/// and takes a place in the read's own page.
#[test]
fn every_page_read_for_a_question_is_of_the_rows_the_servers_answer_leaves_standing() {
    read_at_random(Rng(0xD1B5_4A32_D192_ED03), true);
}

fn read_at_random(mut rng: Rng, for_a_question: bool) {
    for world in 0..160 {
        // Most worlds are small; some are past what a narrow way in finds.
        let (first, most) = if world % 20 == 19 {
            (700, 150)
        } else {
            (rng.below(40) as u32 + 1, 8)
        };
        let ends = world % 2 == 1;
        let mut store = Store::open_in_memory().expect("open");
        let attrs = catalog();
        let mut items = first;
        let mut saved = Saved::new();
        let rows: Vec<(Eid, Vec<Fact>)> = (0..first).map(|n| an_item(&mut rng, n)).collect();
        arrive(&mut rng, &mut store, &attrs, rows, ends, &mut saved);
        // In half of the worlds writes wait all the while: they come and go
        // between the reads, and the rows change under them.
        let waits = world % 4 > 1;
        let mut line: Vec<Wait> = Vec::new();
        // No answer has come in the first turn.
        let mut question = for_a_question.then(|| Question {
            asks: json!({"items": {"$": {"order": {"at": "asc"}}}}),
            decides: Decides::default(),
            across: Default::default(),
            order: Some(json!({"attr": "items/at", "desc": false, "one": true})),
            answer: None,
            stands: Stands::default(),
            touched: HashSet::new(),
            saved: Saved::new(),
            given: HashSet::new(),
            linked: HashMap::new(),
            newer: HashSet::new(),
            newer_across: Default::default(),
        });
        for turn in 0..5 {
            for read in 0..5 {
                let mut scope = a_scope(&mut rng, items, most);
                if let Some(follow) = scope.get_mut("follow").filter(|_| for_a_question) {
                    // One that a first parent lets in is there for a second,
                    // and takes a place in its page too: how long each page
                    // is goes by the order the parents are come to.
                    follow[0]["page"].as_object_mut().expect("a page").remove("keep");
                    follow[0]["filter"] = json!(rng.one_in(4));
                }
                if waits && line.len() < 6 && !rng.one_in(3) {
                    let steps = writes(&a_few_steps(&mut rng, items)).remove(0);
                    line.push(Wait::of(steps, i64::from(world) * 100 + turn * 10 + read));
                } else if !line.is_empty() && rng.one_in(2) {
                    line.remove(rng.below(line.len() as u64) as usize);
                }
                let waiting = Arc::new(Waiting { attrs: attrs.clone(), writes: line.clone() });
                check_for(
                    &mut store,
                    &scope,
                    question.as_mut(),
                    &waiting,
                    &format!("world {world}, turn {turn}, read {read}, {} writes wait", line.len()),
                );
            }
            // The indexes the reads made are kept in step from here on.
            change(&mut rng, &mut store, &attrs, &mut items, ends, &mut saved);
            in_step(&mut store, &format!("world {world}, turn {turn}"));
            if for_a_question {
                question = Some(Question { saved: saved.clone(), ..a_question(&mut rng, &mut store, items) });
            }
        }
    }
}

/// Item 4 is under item 1, and a read comes to it that way while the server
/// has not answered.
///
/// ```text
///   the answer     1 | more rows lie past 3
///   by the link    1 is in it, and so is its word of what is under 1: not 4
///   by itself      4 lies past the end of the page, and may be shown
/// ```
#[test]
fn an_item_a_link_led_to_is_looked_at_by_itself_too() {
    let mut store = many(6);
    let asks = json!({"items": {"$": {"order": {"at": "asc"}}}});
    let under = writes(&[json!(["add-triple", item(4), "a-under", item(1)])]);
    store.write(|tx| tx.device_apply(&Waiting::of(&catalog(), &under), 0)).expect("apply");
    let scope = Scope::from_json(&json!({
        "ns": "items",
        "where": ["items/id", item(1)],
        "follow": [{"attr": "items/under", "reverse": true}],
        "asked": {"key": key(&asks), "order": {"attr": "items/at", "one": true}},
    }))
    .expect("a scope");
    let spaces = Some(HashMap::from([("items".into(), Spoken::Of)]));
    let asking = Asking { spaces, ..Asking::default() };
    let none = Waiting::none();
    let rows = store.read(|tx| tx.device_read_for(&scope, &asking, &none)).expect("read");
    assert_eq!(rows.entities.len(), 2, "1, and 4 across the link");

    let after = Some((item(3), json!(3), 7));
    answered(&mut store, &asks, &Answer { ids: [item(1)].into(), upto: 9, whole: None, before: None, after });
    let ids = [1, 2, 4].map(|n| eid(&item(n)));
    let asked = [(key(&asks), Stands::default())];
    for _ in 0..2 {
        let rows = store.read(|tx| tx.device_entities_for(&ids, None, &asked, &asking.open, &none)).expect("read by ids");
        assert_eq!(rows.left_out, [Some(vec![1])], "2 alone, which stands before the end");
    }
}

// ---------------------------------------------------------------------------
// The ways in, past their bounds
// ---------------------------------------------------------------------------

/// Item `n` of a large world at `n`: every seventh has no file, every item
/// but the last two is a draft.
fn many(count: u32) -> Store {
    let mut store = Store::open_in_memory().expect("open");
    let rows: Vec<(Eid, Vec<Fact>)> = (0..count)
        .map(|n| {
            let id = item(n);
            let mut facts = vec![
                fact("items/id", json!(id), 7),
                fact("items/at", json!(n), 7),
                fact(
                    "items/kind",
                    json!(if n + 2 < count { "draft" } else { "note" }),
                    7,
                ),
            ];
            if n % 7 != 0 {
                facts.push(fact("items/file", json!(format!("file-{n}")), 7));
            }
            (eid(&id), facts)
        })
        .collect();
    store.write(|tx| tx.device_import(rows)).expect("import");
    store
}

#[test]
fn a_page_past_what_a_narrow_way_or_a_walk_reads_is_still_the_page() {
    const COUNT: u32 = 4_400;
    let mut store = many(COUNT);
    let order = |desc: bool| json!({"attr": "items/at", "desc": desc, "one": true});
    let pages = [
        // More than one stride of the order's index.
        json!({"order": order(false), "keep": 200}),
        json!({"order": order(true), "keep": 65}),
        // A filter that finds more than a narrow way holds: the order is walked.
        json!({"pred": {"null": "items/file", "one": true}, "order": order(false), "keep": 5}),
        json!({"pred": {"null": "items/file", "one": true}, "order": order(true), "keep": 70}),
        json!({"pred": {"held": "items/file", "one": true}, "order": order(true), "keep": 3}),
        // A filter that passes two rows, the last a walk would come to: the
        // walk gives way, and the namespace is read.
        json!({"pred": {"ne": "items/kind", "v": "draft", "one": true}, "order": order(false), "keep": 3}),
        // The same from the other end is two rows into the walk.
        json!({"pred": {"ne": "items/kind", "v": "draft", "one": true}, "order": order(true), "keep": 3}),
        // A range wider than a narrow way, and one within it.
        json!({"pred": {"ge": "items/at", "v": 1000, "one": true}, "order": order(false), "keep": 4}),
        json!({"pred": {"lt": "items/at", "v": 10, "one": true}}),
        json!({"pred": {"eq": "items/kind", "v": "note", "one": true}}),
        json!({"pred": {"null": "items/file", "one": true}}),
    ];
    for (at, page) in pages.iter().enumerate() {
        check(
            &mut store,
            &json!({"ns": "items", "page": page}),
            &format!("page {at}"),
        );
    }
    let kept = |store: &mut Store, page: Json| {
        let scope = Scope::from_json(&json!({"ns": "items", "page": page})).expect("a scope");
        store.device_read(&scope).expect("read").entities.len()
    };
    assert_eq!(kept(&mut store, pages[0].clone()), 200);
    assert_eq!(kept(&mut store, pages[5].clone()), 2);
    assert_eq!(kept(&mut store, pages[6].clone()), 2);
}

#[test]
fn an_index_is_made_when_a_page_first_reads_by_it_and_not_before() {
    let mut store = many(30);
    let count = |store: &mut Store, sql: &str| -> i64 {
        store
            .read(|tx| tx.row(sql, (), |r| r.get::<_, i64>(0)))
            .expect("count")
            .expect("a row")
    };
    let read = |store: &mut Store, scope: Json| {
        store
            .device_read(&Scope::from_json(&scope).expect("a scope"))
            .expect("read")
            .entities
            .len()
    };
    assert_eq!(read(&mut store, json!({"ns": "items"})), 30);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_indexed"), 0);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_index"), 0);

    let no_file = json!({"ns": "items", "page": {"pred": {"null": "items/file", "one": true}}});
    assert_eq!(read(&mut store, no_file.clone()), 5);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_indexed"), 1);
    assert_eq!(
        count(&mut store, "SELECT COUNT(*) FROM device_index"),
        30,
        "a key for each item"
    );
    assert_eq!(read(&mut store, no_file), 5);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_indexed"), 1);

    let oldest =
        json!({"ns": "items", "page": {"order": {"attr": "items/at", "one": true}, "keep": 4}});
    assert_eq!(read(&mut store, oldest), 4);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_indexed"), 2);
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_index"), 60);

    // A row that comes is in each index; one that goes leaves each.
    let comes = vec![(
        eid(&item(99)),
        vec![
            fact("items/id", json!(item(99)), 7),
            fact("items/at", json!(99), 7),
        ],
    )];
    store.write(|tx| tx.device_import(comes)).expect("import");
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_index"), 62);
    let goes = writes(&[json!(["delete-entity", item(99), "items"])]);
    store
        .write(|tx| tx.device_apply(&Waiting::of(&catalog(), &goes), 0))
        .expect("apply");
    assert_eq!(count(&mut store, "SELECT COUNT(*) FROM device_index"), 60);
    assert_eq!(read(&mut store, json!({"ns": "items"})), 30);
}

#[test]
fn a_walk_reads_an_unanswered_write_as_it_leaves_the_row() {
    let mut store = many(400);
    let oldest = Scope::from_json(
        &json!({"ns": "items", "page": {"order": {"attr": "items/at", "one": true}, "keep": 2}}),
    )
    .expect("a scope");
    let ids = |rows: &Rows| {
        let mut ids: Vec<String> = rows
            .entities
            .iter()
            .filter_map(|(id, _)| id.to_text())
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(
        ids(&store.device_read(&oldest).expect("read")),
        [item(0), item(1)]
    );

    // Unanswered: the oldest item is made the newest, item 300 is deleted,
    // and an item older than all is made.
    let waiting = writes(&[
        json!(["add-triple", item(0), "a-at", 9000]),
        json!(["delete-entity", item(300), "items"]),
        json!(["add-triple", item(900), "a-id", item(900)]),
        json!(["add-triple", item(900), "a-at", -5]),
    ]);
    let waiting = Waiting::of(&catalog(), &waiting);
    let rows = store.read(|tx| tx.device_read(&oldest, &waiting)).expect("read");
    let mut want = vec![item(900), item(1)];
    want.sort();
    assert_eq!(ids(&rows), want);
}
