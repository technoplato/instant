//! An answer kept in step, held against the query run whole, over worlds made by dice.
//!
//! `compact_store_parity.rs` holds a list of queries somebody thought of. Here the queries are drawn too: which rows, by
//! which filter, in which order, how many, with which fields, and which links are crossed, each way, with a filter, an
//! order and a bound of their own. Then so many changes: rows and links written, moved, cut and deleted, by the server
//! and on this device; links to rows that are not there yet; a result restated; a pending write taken off; a burst.
//!
//! After each change the kept answer must be the answer of the query run whole, to the byte, and "nothing changed" must
//! be true.
//!
//! A world is its number. `FIRST=<number> WORLDS=1` draws one again, `WORLDS=2000` draws more of them than a plain run.

use std::collections::{BTreeMap, HashMap};

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore, TriplesDelta};
use instant_core::val;
use instant_core::value::Value;
use serde_json::{json, Map, Value as Json};

struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
    fn one_of<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

// ---------------------------------------------------------------------------
// The world: people and notes, linked every way a link can be
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Text,
    Number,
    Moment,
    Flag,
    Many,
}

/// (attribute, entity type, label, what it holds)
static FIELDS: [(&str, &str, &str, Kind); 9] = [
    ("a-note-text", "notes", "text", Kind::Text),
    ("a-note-n", "notes", "n", Kind::Number),
    ("a-note-at", "notes", "at", Kind::Moment),
    ("a-note-done", "notes", "done", Kind::Flag),
    ("a-note-labels", "notes", "labels", Kind::Many),
    ("a-person-name", "people", "name", Kind::Text),
    ("a-person-age", "people", "age", Kind::Number),
    ("a-person-born", "people", "born", Kind::Moment),
    ("a-person-tags", "people", "tags", Kind::Many),
];

/// (attribute, from, label, to, label back, cardinality, one back)
static LINKS: [(&str, &str, &str, &str, &str, &str, bool); 5] = [
    ("a-note-owner", "notes", "owner", "people", "notes", "one", false),
    ("a-note-readers", "notes", "readers", "people", "reads", "many", false),
    ("a-note-parent", "notes", "parent", "notes", "children", "one", false),
    ("a-person-friend", "people", "friend", "people", "friends", "one", false),
    ("a-person-desk", "people", "desk", "notes", "sitter", "one", true),
];

fn attrs() -> AttrsStore {
    let mut all: HashMap<String, InstantDBAttr> = HashMap::new();
    let mut add = |id: &str, etype: &str, label: &str, value_type: &str, cardinality: &str| {
        let attr = InstantDBAttr {
            id: id.into(),
            value_type: value_type.into(),
            cardinality: cardinality.into(),
            forward_identity: (format!("f-{id}"), etype.into(), label.into()),
            reverse_identity: None,
            unique: label == "id",
            index: true,
            required: false,
            primary: false,
            inferred_types: None,
            catalog: None,
            on_delete: None,
            on_delete_reverse: None,
            checked_data_type: None,
            indexing: None,
            setting_unique: None,
            is_unsynced: None,
        };
        all.insert(id.into(), attr);
    };
    add("a-note-id", "notes", "id", "blob", "one");
    add("a-person-id", "people", "id", "blob", "one");
    for (id, etype, label, kind) in FIELDS {
        add(id, etype, label, "blob", if kind == Kind::Many { "many" } else { "one" });
    }
    for (id, from, label, _, _, cardinality, _) in LINKS {
        add(id, from, label, "ref", cardinality);
    }
    for (id, _, _, kind) in FIELDS {
        let checked = match kind {
            Kind::Number => Some("number"),
            Kind::Moment => Some("date"),
            _ => None,
        };
        all.get_mut(id).unwrap().checked_data_type = checked.map(Into::into);
    }
    for (id, _, _, to, back, _, one_back) in LINKS {
        let link = all.get_mut(id).unwrap();
        link.reverse_identity = Some((format!("r-{id}"), to.into(), back.into()));
        link.unique = one_back;
    }
    AttrsStore::new(all, None)
}

fn id_attr(etype: &str) -> &'static str {
    if etype == "notes" {
        "a-note-id"
    } else {
        "a-person-id"
    }
}

/// How many of each there can be. The first so many are there from the start; a link may name one that is not.
#[derive(Clone, Copy)]
struct Size {
    notes: usize,
    people: usize,
}

/// A uuid, a short text or a long one, by turns.
fn id_of(etype: &str, i: usize) -> String {
    match (etype, i % 3) {
        ("notes", 0) => format!("7c1e2f6a-0b3d-4e5f-8a9b-{i:012x}"),
        ("notes", 1) => format!("note-{i}"),
        ("notes", _) => format!("a note id of more than twenty-two bytes, number {i}"),
        (_, 0) => format!("person-{i}"),
        (_, _) => format!("0a0a0a0a-0b3d-4e5f-8a9b-{i:012x}"),
    }
}

fn any_id(dice: &mut Dice, etype: &str, size: Size) -> String {
    let n = if etype == "notes" { size.notes } else { size.people };
    id_of(etype, dice.below(n))
}

/// Few distinct values, so rows tie, leave a filter and come back.
fn value_of(dice: &mut Dice, kind: Kind) -> Json {
    match kind {
        Kind::Text => match dice.below(6) {
            0 => Json::Null,
            1 => json!("beta, a text of more than twenty-two bytes"),
            2 => json!("alpha"),
            3 => json!("alphabet"),
            4 => json!(""),
            _ => json!("gamma"),
        },
        Kind::Number => match dice.below(7) {
            0 => Json::Null,
            1 => json!(2.5),
            n => json!(n as i64 - 2),
        },
        Kind::Moment => match dice.below(6) {
            0 => json!("2026-03-01T10:00:00Z"),
            1 => json!("2026-03-01T10:00:00.250Z"),
            2 => json!(1_772_359_200_000_i64 + dice.below(3) as i64),
            3 => Json::Null,
            _ => json!("2025-12-31T23:59:59Z"),
        },
        Kind::Flag => json!(dice.one_in(2)),
        Kind::Many => json!(*dice.one_of(&["x", "y", "z"])),
    }
}

// ---------------------------------------------------------------------------
// A query, drawn
// ---------------------------------------------------------------------------

fn fields_of(etype: &str) -> Vec<(&'static str, &'static str, Kind)> {
    FIELDS.iter().filter(|f| f.1 == etype).map(|f| (f.0, f.2, f.3)).collect()
}

/// The links that leave `etype`, each way: the label, and what it leads to.
fn links_of(etype: &str) -> Vec<(&'static str, &'static str)> {
    let forward = LINKS.iter().filter(|l| l.1 == etype).map(|l| (l.2, l.3));
    let back = LINKS.iter().filter(|l| l.3 == etype).map(|l| (l.4, l.1));
    forward.chain(back).collect()
}

fn condition(dice: &mut Dice, etype: &str, size: Size, out: &mut Map<String, Json>) {
    let fields = fields_of(etype);
    let (_, label, kind) = *dice.one_of(&fields);
    match dice.below(14) {
        0 => {
            out.insert("id".into(), json!(any_id(dice, etype, size)));
        }
        1 => {
            let ids: Vec<String> = (0..3).map(|_| any_id(dice, etype, size)).collect();
            out.insert("id".into(), json!({ "$in": ids }));
        }
        2 | 3 => {
            out.insert(label.into(), json!({ "$isNull": dice.one_in(2) }));
        }
        4 => {
            out.insert(label.into(), json!({ "$not": not_null(dice, kind) }));
        }
        5 => {
            let (a, b) = (not_null(dice, kind), not_null(dice, kind));
            out.insert(label.into(), json!({ "$in": [a, b] }));
        }
        6 | 7 if matches!(kind, Kind::Number | Kind::Text) => {
            let op = *dice.one_of(&["$gt", "$gte", "$lt", "$lte"]);
            out.insert(label.into(), json!({ op: not_null(dice, kind) }));
        }
        8 if kind == Kind::Text => {
            out.insert(label.into(), json!({ "$like": "al%" }));
        }
        // Of a link: the row it leads to, whether there is one, or a field of it (which one row cannot decide).
        9 => {
            let links = links_of(etype);
            let (link, to) = *dice.one_of(&links);
            match dice.below(3) {
                0 => out.insert(link.into(), json!(any_id(dice, to, size))),
                1 => out.insert(link.into(), json!({ "$isNull": dice.one_in(2) })),
                _ => {
                    let theirs = fields_of(to);
                    let (_, label, kind) = *dice.one_of(&theirs);
                    out.insert(format!("{link}.{label}"), not_null(dice, kind))
                }
            };
        }
        _ => {
            out.insert(label.into(), not_null(dice, kind));
        }
    }
}

fn not_null(dice: &mut Dice, kind: Kind) -> Json {
    loop {
        let v = value_of(dice, kind);
        if !v.is_null() {
            return v;
        }
    }
}

fn filter(dice: &mut Dice, etype: &str, size: Size) -> Json {
    let mut out = Map::new();
    for _ in 0..1 + dice.below(2) {
        condition(dice, etype, size, &mut out);
    }
    if dice.one_in(4) {
        let mut parts = Vec::new();
        for _ in 0..2 {
            let mut part = Map::new();
            condition(dice, etype, size, &mut part);
            parts.push(Json::Object(part));
        }
        out.insert((*dice.one_of(&["or", "and"])).into(), Json::Array(parts));
    }
    Json::Object(out)
}

/// What is asked of one level: a filter, an order, a bound and fields, each or none.
fn asked(dice: &mut Dice, etype: &str, size: Size) -> Map<String, Json> {
    let mut out = Map::new();
    if dice.one_in(3) {
        out.insert("where".into(), filter(dice, etype, size));
    }
    if !dice.one_in(3) {
        let direction = *dice.one_of(&["asc", "desc"]);
        let ordered: Vec<&str> =
            fields_of(etype).iter().filter(|f| !matches!(f.2, Kind::Many | Kind::Flag)).map(|f| f.1).collect();
        let by = if dice.one_in(3) { "serverCreatedAt" } else { *dice.one_of(&ordered) };
        out.insert("order".into(), json!({ by: direction }));
    }
    if !dice.one_in(3) {
        let bound = *dice.one_of(&["limit", "limit", "limit", "first", "last"]);
        let n = [0, 1, 1, 2, 3, 5, 9][dice.below(7)];
        out.insert(bound.into(), json!(n));
    }
    if dice.one_in(5) {
        let some: Vec<&str> = fields_of(etype).iter().filter(|_| dice.one_in(2)).map(|f| f.1).collect();
        out.insert("fields".into(), json!(some));
    }
    out
}

fn form(dice: &mut Dice, etype: &str, size: Size, depth: usize) -> Json {
    let mut out = Map::new();
    let mut dollar = asked(dice, etype, size);
    if depth > 0 {
        // A page under a link is the server's to cut; here it is asked for from its beginning.
        if let Some(n) = dollar.remove("last") {
            dollar.insert("limit".into(), n);
        }
    }
    if !dollar.is_empty() {
        out.insert("$".into(), Json::Object(dollar));
    }
    let links = match depth {
        0 => [0, 1, 1, 1, 2, 3][dice.below(6)],
        // Now and then a link of a link, which is run whole.
        1 => usize::from(dice.one_in(12)),
        _ => 0,
    };
    for _ in 0..links {
        let (label, to) = *dice.one_of(&links_of(etype));
        out.insert(label.into(), form(dice, to, size, depth + 1));
    }
    Json::Object(out)
}

/// A query, and the page info it goes out with.
fn query(dice: &mut Dice, size: Size) -> (Value, Option<Value>) {
    let mut q = Map::new();
    let mut page = None;
    let etype = *dice.one_of(&["notes", "notes", "people"]);
    let mut top = form(dice, etype, size, 0);
    if dice.one_in(8) {
        // A page the server cut: after a cursor, shown by the two cursors it gave.
        let top = top.as_object_mut().unwrap();
        let dollar = top.entry("$").or_insert_with(|| json!({})).as_object_mut().unwrap();
        for gone in ["limit", "first", "last", "order"] {
            dollar.remove(gone);
        }
        dollar.insert("order".into(), json!({ "serverCreatedAt": "asc" }));
        dollar.insert("first".into(), json!(6));
        let cursor = |i: usize, t: i64| json!([id_of(etype, i), id_attr(etype), id_of(etype, i), t]);
        dollar.insert("after".into(), cursor(1, 1_000_001));
        page = Some(json!({ etype: {
            "start-cursor": cursor(2, 1_000_002 + dice.below(4) as i64),
            "end-cursor": cursor(3, 1_000_008 + dice.below(20) as i64),
            "has-next-page?": true, "has-previous-page?": true
        }}));
    }
    q.insert(etype.into(), top);
    if dice.one_in(6) {
        let other = if etype == "notes" { "people" } else { "notes" };
        q.insert(other.into(), form(dice, other, size, 0));
    }
    (Value::from_json(&Json::Object(q)), page.map(|p| Value::from_json(&p)))
}

// ---------------------------------------------------------------------------
// A change, drawn
// ---------------------------------------------------------------------------

type Triple = Vec<Value>;

/// One fact of a row of `etype`: a field, or a link to a row that may not be there.
fn fact(dice: &mut Dice, etype: &str, size: Size) -> (&'static str, Value) {
    if dice.one_in(3) {
        let links: Vec<_> = LINKS.iter().filter(|l| l.1 == etype).collect();
        let link = *dice.one_of(&links);
        return (link.0, val!(any_id(dice, link.3, size).as_str()));
    }
    let fields = fields_of(etype);
    let (attr, _, kind) = *dice.one_of(&fields);
    (attr, Value::from_json(&value_of(dice, kind)))
}

fn row(dice: &mut Dice, etype: &str, id: &str, size: Size, t: i64) -> Vec<Triple> {
    let mut out = vec![vec![val!(id), val!(id_attr(etype)), val!(id), Value::Int(t)]];
    for _ in 0..1 + dice.below(4) {
        let (a, v) = fact(dice, etype, size);
        out.push(vec![val!(id), val!(a), v, Value::Int(t)]);
    }
    out
}

#[derive(Debug)]
enum Change {
    Delta(TriplesDelta),
    /// The server restates its whole result, with these rows gone and these facts said anew.
    Restated(Vec<String>, Vec<Triple>),
    Write(u64, Vec<Triple>),
    Unwrite(u64),
    DropPending,
    Nothing,
}

struct Making {
    clock: i64,
    next_write: u64,
    on: Vec<u64>,
}

fn change(dice: &mut Dice, size: Size, making: &mut Making) -> Change {
    making.clock += 1 + dice.below(3) as i64;
    let t = 1_000_000 + making.clock - (dice.below(2) * dice.below(3)) as i64;
    let etype = *dice.one_of(&["notes", "notes", "people"]);
    let id = any_id(dice, etype, size);
    let delta = |added: Vec<Triple>, removed: Vec<Triple>, gone: Vec<Value>| {
        Change::Delta(TriplesDelta { base_version: 1, added, removed, removed_entities: gone, ..Default::default() })
    };
    match dice.below(20) {
        0..=4 => {
            let added = row(dice, etype, &id, size, t);
            delta(added, vec![], vec![])
        }
        // A fact alone, without the row's id said again: the row may not even be there.
        5..=8 => {
            let (a, v) = fact(dice, etype, size);
            delta(vec![vec![val!(id.as_str()), val!(a), v, Value::Int(t)]], vec![], vec![])
        }
        9 | 10 => delta(vec![], vec![], vec![val!(id.as_str())]),
        11 => {
            let (a, v) = fact(dice, etype, size);
            delta(vec![], vec![vec![val!(id.as_str()), val!(a), v]], vec![])
        }
        // Several rows in one answer; now and then more than an answer is patched from.
        12 => {
            let many = if dice.one_in(4) { 70 } else { 2 + dice.below(8) };
            let mut added = Vec::new();
            for _ in 0..many {
                let etype = *dice.one_of(&["notes", "people"]);
                let id = any_id(dice, etype, size);
                added.extend(row(dice, etype, &id, size, t));
            }
            let gone = (0..dice.below(3)).map(|_| val!(any_id(dice, "notes", size).as_str())).collect();
            delta(added, vec![], gone)
        }
        13 => {
            let gone = (0..dice.below(3)).map(|_| any_id(dice, etype, size)).collect();
            let mut said = Vec::new();
            for _ in 0..dice.below(4) {
                let etype = *dice.one_of(&["notes", "people"]);
                let id = any_id(dice, etype, size);
                said.extend(row(dice, etype, &id, size, t));
            }
            Change::Restated(gone, said)
        }
        14..=16 => {
            let e = val!(id.as_str());
            let mut steps = Vec::new();
            match dice.below(6) {
                0 => steps.push(vec![val!("delete-entity"), e, val!(etype)]),
                1 => {
                    let (a, v) = fact(dice, etype, size);
                    steps.push(vec![val!("retract-triple"), e, val!(a), v]);
                }
                _ => {
                    steps.push(vec![val!("add-triple"), e.clone(), val!(id_attr(etype)), e.clone()]);
                    for _ in 0..1 + dice.below(3) {
                        let (a, v) = fact(dice, etype, size);
                        steps.push(vec![val!("add-triple"), e.clone(), val!(a), v]);
                    }
                }
            }
            making.next_write += 1;
            making.on.push(making.next_write);
            Change::Write(making.next_write, steps)
        }
        17 | 18 if !making.on.is_empty() => {
            let which = dice.below(making.on.len());
            Change::Unwrite(making.on.remove(which))
        }
        19 if dice.one_in(3) => {
            making.on.clear();
            Change::DropPending
        }
        _ => Change::Nothing,
    }
}

// ---------------------------------------------------------------------------
// One query, its own store, and its kept answer
// ---------------------------------------------------------------------------

struct Held {
    q: Value,
    page: Option<Value>,
    linked: bool,
    store: CompactStore,
    kept: compact::IncrementalQuery,
    last: String,
    failed: bool,
}

/// How the answers of a run came about.
#[derive(Default, Debug)]
struct Tally {
    /// From the changes alone: for a query that crosses no link, and for one that does.
    from_changes: [usize; 2],
    /// Said to be the answer already given.
    the_same: [usize; 2],
    run_whole: [usize; 2],
}

impl Held {
    fn put_on(&mut self, attrs: &AttrsStore, names: &[u64], writes: &HashMap<u64, Vec<Triple>>) {
        for name in names {
            self.store.begin_write(*name);
            self.store.transact_in_place(&mut attrs.clone(), &writes[name]);
        }
    }

    /// The server's word lands on what it has confirmed: the pending writes come off and go back on.
    fn beneath(&mut self, attrs: &AttrsStore, writes: &HashMap<u64, Vec<Triple>>, f: impl FnOnce(&mut CompactStore)) {
        let on: Vec<u64> = self.store.pending_writes().collect();
        self.store.drop_pending();
        f(&mut self.store);
        self.put_on(attrs, &on, writes);
    }

    fn apply(&mut self, attrs: &AttrsStore, change: &Change, writes: &HashMap<u64, Vec<Triple>>) {
        match change {
            Change::Delta(delta) => self.beneath(attrs, writes, |store| {
                store.apply_delta(attrs, delta);
            }),
            Change::Restated(gone, said) => self.beneath(attrs, writes, |store| {
                let mut triples = store.all_triples();
                triples.retain(|t| !gone.iter().any(|id| t[0] == val!(id.as_str())));
                for fact in said {
                    let many = matches!(fact[1].as_str(), Some("a-note-labels" | "a-note-readers" | "a-person-tags"));
                    triples.retain(|t| t[0] != fact[0] || t[1] != fact[1] || (many && t[2] != fact[2]));
                    triples.push(fact.clone());
                }
                // A result names an entity's triples together.
                triples.sort_by(|a, b| a[0].cmp(&b[0]));
                store.apply_result(attrs, &triples);
            }),
            Change::Write(name, _) => self.put_on(attrs, &[*name], writes),
            Change::Unwrite(name) => {
                let again = self.store.remove_write(*name);
                self.put_on(attrs, &again, writes);
            }
            Change::DropPending => self.store.drop_pending(),
            Change::Nothing => {}
        }
    }

    /// `None`: the kept answer is the query run whole. Else what each says.
    fn check(&mut self, attrs: &AttrsStore, tally: &mut Tally) -> Option<(String, String)> {
        let runs = self.kept.whole_runs();
        let answer = self.kept.refresh(&mut self.store, &mut attrs.clone(), self.page.as_ref(), &self.q);
        let linked = usize::from(self.linked);
        match (&answer, self.kept.whole_runs() == runs) {
            (None, _) => tally.the_same[linked] += 1,
            (Some(_), true) => tally.from_changes[linked] += 1,
            (Some(_), false) => tally.run_whole[linked] += 1,
        }
        let want = compact::query(&self.store, &mut attrs.clone(), self.page.as_ref(), &self.q).to_json().to_string();
        let got = answer.map_or_else(|| self.last.clone(), |a| a.to_json().to_string());
        // Asked for again, a kept answer is the one it gives.
        let again = self.kept.answer().map(|a| a.to_json().to_string());
        self.last = want.clone();
        if got != want {
            return Some((got, want));
        }
        match again {
            Some(again) if again != want => Some((format!("given again: {again}"), want)),
            _ => None,
        }
    }
}

fn number(name: &str, otherwise: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(otherwise)
}

fn crosses_a_link(q: &Value) -> bool {
    q.as_object().is_some_and(|keys| {
        keys.values().any(|form| form.as_object().is_some_and(|f| f.keys().any(|k| k.as_str() != "$")))
    })
}

/// One world: a store, queries over it, and changes. What differed, said once a query.
fn world(seed: u64, steps: usize, tally: &mut Tally) -> Vec<String> {
    let mut dice = Dice(seed.wrapping_mul(0xD134_2543_DE82_EF95));
    let attrs = attrs();
    // One world in five is large enough that a burst is weighed against the store's size.
    let size = if seed % 5 == 0 { Size { notes: 260, people: 60 } } else { Size { notes: 24, people: 8 } };
    let mut first: Vec<Triple> = Vec::new();
    for i in 0..size.notes * 5 / 6 {
        first.extend(row(&mut dice, "notes", &id_of("notes", i), size, 1_000_000 + i as i64));
    }
    for i in 0..size.people * 5 / 6 {
        first.extend(row(&mut dice, "people", &id_of("people", i), size, 900_000 + i as i64));
    }
    // One value a field of one: the last said, as a server's result has it.
    let mut said: BTreeMap<String, Triple> = BTreeMap::new();
    for t in first {
        let many = matches!(t[1].as_str(), Some("a-note-labels" | "a-note-readers" | "a-person-tags"));
        let key = format!("{:?} {:?} {}", t[0], t[1], if many { format!("{:?}", t[2]) } else { String::new() });
        said.insert(key, t);
    }
    let mut first: Vec<Triple> = said.into_values().collect();
    first.sort_by(|a, b| a[0].cmp(&b[0]));
    let inference = [None, Some(true), Some(false)][dice.below(3)];
    let mut held: Vec<Held> = (0..12)
        .map(|_| {
            let (q, page) = query(&mut dice, size);
            Held {
                linked: crosses_a_link(&q),
                q,
                page,
                store: CompactStore::from_triples(&attrs, &first, inference, None),
                kept: compact::IncrementalQuery::new(),
                last: String::new(),
                failed: false,
            }
        })
        .collect();
    let mut found = Vec::new();
    let mut look = |held: &mut Vec<Held>, what: &str, tally: &mut Tally| {
        for (n, h) in held.iter_mut().enumerate().filter(|(_, h)| !h.failed) {
            if let Some((got, want)) = h.check(&attrs, tally) {
                h.failed = true;
                found.push(format!(
                    "world {seed}, {what}, query {n}: {}\n    page {:?}\n    kept  {}\n    whole {}",
                    Json::from(h.q.clone()),
                    h.page.clone().map(Json::from),
                    short(&got, &want),
                    short(&want, &got)
                ));
            }
        }
    };
    look(&mut held, "the first answer", tally);
    let mut making = Making { clock: 100, next_write: 0, on: Vec::new() };
    let mut writes: HashMap<u64, Vec<Triple>> = HashMap::new();
    for step in 0..steps {
        let change = change(&mut dice, size, &mut making);
        if let Change::Write(name, write) = &change {
            writes.insert(*name, write.clone());
        }
        for h in held.iter_mut().filter(|h| !h.failed) {
            h.apply(&attrs, &change, &writes);
        }
        let said = format!("{change:?}");
        let said: String = said.chars().take(400).collect();
        look(&mut held, &format!("after change {step} ({said})"), tally);
    }
    found
}

/// The part of `a` from a little before it leaves `b`.
fn short(a: &str, b: &str) -> String {
    let same = a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count();
    let from = (0..=same.saturating_sub(120)).rev().find(|i| a.is_char_boundary(*i)).unwrap_or(0);
    let part: String = a[from..].chars().take(360).collect();
    format!("(from byte {from} of {}) …{part}", a.len())
}

#[test]
fn a_kept_answer_is_the_query_run_whole_in_every_world() {
    let (first, worlds, steps) = (number("FIRST", 1), number("WORLDS", 120), number("STEPS", 60) as usize);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()).min(6) as u64;
    let results: Vec<(Vec<String>, Tally)> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let (mut found, mut tally) = (Vec::new(), Tally::default());
                    for seed in (first..first + worlds).filter(|s| s % threads == thread) {
                        let run = std::panic::AssertUnwindSafe(|| world(seed, steps, &mut tally));
                        match std::panic::catch_unwind(run) {
                            Ok(some) => found.extend(some),
                            Err(_) => {
                                found.push(format!("world {seed} came to a stop by itself (its words are above)"))
                            }
                        }
                    }
                    (found, tally)
                })
            })
            .collect();
        running.into_iter().map(|t| t.join().expect("a world ran to its end")).collect()
    });
    let mut total = Tally::default();
    let mut found = Vec::new();
    for (some, tally) in results {
        found.extend(some);
        for i in 0..2 {
            total.from_changes[i] += tally.from_changes[i];
            total.the_same[i] += tally.the_same[i];
            total.run_whole[i] += tally.run_whole[i];
        }
    }
    println!("worlds {first} to {}, {steps} changes each, 12 queries each", first + worlds - 1);
    println!("answers without a link, with one: {total:?}");
    println!("queries whose kept answer differed: {}", found.len());
    for f in found.iter().take(12) {
        println!("{f}\n");
    }
    assert!(found.is_empty(), "{} queries were answered otherwise than run whole", found.len());
}
