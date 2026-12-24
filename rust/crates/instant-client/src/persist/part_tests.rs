//! A read that names the facts its host uses gives what the same read gives
//! when it names none, each entity cut to them. That is the whole rule, and
//! it is asked wherever something else is: the tests that read the device's
//! copy read it through here, or by the two reads of [`Tx`] that only tests
//! make, which hold themselves to it.
//!
//! What is asked here alone is where a part of an entity might answer
//! otherwise than all of it does.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value as Json};

use super::*;
use crate::persist::Store;

// ---------------------------------------------------------------------------
// The rule
// ---------------------------------------------------------------------------

/// What a host may use of `rows`: one half of what they hold, the other
/// half, something none of them holds, and nothing.
pub(crate) fn choices(rows: &Rows) -> [Vec<String>; 4] {
    let facts = rows.entities.iter().flat_map(|(_, facts)| facts.iter());
    let names: BTreeSet<&str> = facts.map(|fact| &*fact.attr).collect();
    let half = |from: usize| names.iter().skip(from).step_by(2).map(|name| name.to_string()).collect();
    [half(0), half(1), vec!["nobody/holds".to_string()], Vec::new()]
}

/// One of them, now this and now that.
pub(crate) fn a_choice(rows: &Rows) -> Vec<String> {
    let facts: usize = rows.entities.iter().map(|(_, facts)| facts.len()).sum();
    choices(rows).into_iter().nth(facts % 4).expect("one of four")
}

/// `scope` for a host that uses, at each of its places, what `fields` says.
/// `None` is everything.
pub(crate) fn naming(scope: &Scope, fields: &mut dyn FnMut() -> Option<Vec<String>>) -> Scope {
    fn across(follows: &[Follow], fields: &mut dyn FnMut() -> Option<Vec<String>>) -> Vec<Follow> {
        let mut named = Vec::with_capacity(follows.len());
        for follow in follows {
            let there = fields();
            named.push(Follow { fields: there, follow: across(&follow.follow, fields), ..follow.clone() });
        }
        named
    }
    let here = fields();
    Scope { fields: here, follow: across(&scope.follow, fields), ..scope.clone() }
}

/// Hold `part`, a read that named `fields`, to `whole`, the same read when it
/// names none. Those of `uncut` come whole all the same: a place of the read
/// that names nothing leads to them.
pub(crate) fn hold(whole: &Rows, fields: &[String], uncut: &BTreeSet<String>, part: &Rows, of: impl Fn() -> String) {
    let text = |id: &Eid| id.to_text().expect("an id a host can name");
    let gone = |rows: &Rows| rows.gone.iter().map(text).collect::<BTreeSet<String>>();
    let left_out = |rows: &Rows| -> Vec<Option<BTreeSet<String>>> {
        let ids = |places: &Vec<usize>| places.iter().map(|at| text(&rows.entities[*at].0)).collect();
        rows.left_out.iter().map(|places| places.as_ref().map(ids)).collect()
    };
    let is_used = |id: &str, fact: &Fact| uncut.contains(id) || fields.iter().any(|name| **name == *fact.attr);
    let want: BTreeMap<String, Vec<Fact>> = whole
        .entities
        .iter()
        .map(|(id, facts)| {
            let id = text(id);
            let used = facts.iter().filter(|fact| is_used(&id, fact)).cloned().collect();
            (id, used)
        })
        .collect();
    let have: BTreeMap<String, Vec<Fact>> =
        part.entities.iter().map(|(id, facts)| (text(id), facts.to_vec())).collect();
    assert_eq!(have, want, "with {fields:?} asked for, and {uncut:?} whole: {}", of());
    assert_eq!(part.entities.len(), have.len(), "each once, with {fields:?} asked for: {}", of());
    assert_eq!((gone(part), left_out(part)), (gone(whole), left_out(whole)), "with {fields:?} asked for: {}", of());
}

/// Read `scope`, and hold it to the same read for hosts that use less of it.
pub(crate) fn read(store: &mut Store, scope: &Scope, waiting: &Arc<Waiting>) -> Rows {
    let whole = store.device_read_under(scope, waiting).expect("read");
    for fields in choices(&whole) {
        let named = naming(scope, &mut || Some(fields.clone()));
        let part = store.device_read_under(&named, waiting).expect("read in part");
        hold(&whole, &fields, &BTreeSet::new(), &part, || format!("{scope:?}"));
    }
    whole
}

// ---------------------------------------------------------------------------
// Where a part might answer otherwise
// ---------------------------------------------------------------------------

fn id(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

/// An entity by its number, and what it holds.
type Entity<'a> = (u32, Vec<(&'a str, Json)>);

fn holding(entities: Vec<Entity<'_>>) -> Store {
    let fact = |(attr, value): (&str, Json)| Fact {
        attr: Arc::from(attr),
        value: SVal::from_value(&Value::from_json(&value)),
        time: 7,
    };
    let entities = entities.into_iter().map(|(n, facts)| (eid(&id(n)), facts.into_iter().map(fact).collect()));
    let mut store = Store::open_in_memory().expect("open");
    store.write(|tx| tx.device_import(entities.collect())).expect("import");
    store
}

/// A note that says which one is next.
fn note(n: u32, next: u32) -> Entity<'static> {
    let facts = vec![
        ("notes/at", json!(n)),
        ("notes/id", json!(id(n))),
        ("notes/next", json!(id(next))),
        ("notes/text", json!("a long text")),
    ];
    (n, facts)
}

/// A write nobody answered, which gives the note `n` a value.
fn saying(n: u32, label: &str, value: Json) -> Arc<Waiting> {
    let attribute = |label: &str| {
        json!({"id": format!("a-{label}"), "value-type": "blob", "cardinality": "one",
               "forward-identity": [format!("f-{label}"), "notes", label]})
    };
    let attrs: Vec<instant_core::attrs::InstantDBAttr> =
        serde_json::from_value(json!(["at", "id", "next", "text"].map(attribute))).expect("a catalog");
    let attrs = AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None);
    let step = [json!("add-triple"), json!(id(n)), json!(format!("a-{label}")), value];
    Waiting::of(&attrs, &[vec![step.iter().map(Value::from_json).collect()]])
}

/// Each entity by its number, with the labels of the facts it came with.
fn said(rows: &Rows) -> String {
    let mut all = Vec::new();
    for (id, facts) in &rows.entities {
        let number = id.to_text().expect("an id made here")[24..].trim_start_matches('0').to_string();
        let labels = facts.iter().map(|fact| fact.attr.split_once('/').expect("namespace/label").1.to_string());
        all.push(std::iter::once(number).chain(labels).collect::<Vec<_>>().join(" "));
    }
    all.sort();
    all.join("; ")
}

fn read_json(store: &mut Store, scope: &Json) -> Rows {
    store.device_read(&Scope::from_json(scope).expect("a scope")).expect("read")
}

/// An entity is of the namespaces its facts are of, whichever of them anybody
/// asks for. One that this device changed a field of and never read says no
/// `id`.
#[test]
fn an_entity_that_says_no_id_is_found_by_facts_nobody_asked_for() {
    let mut store = holding(vec![
        (1, vec![("notes/text", json!("a")), ("notes/title", json!("b")), ("tasks/done", json!(true))]),
        (2, vec![("tasks/at", json!(1)), ("tasks/id", json!(id(2)))]),
    ]);
    let one = "1 text title done";
    for (space, found) in [("notes", one.to_string()), ("tasks", format!("{one}; 2 at id")), ("files", String::new())] {
        for scope in [Scope::of(space), Scope::of(space).paged(Page::default())] {
            assert_eq!(said(&read(&mut store, &scope, &Waiting::none())), found, "{space}");
        }
    }
    // What says the namespace is looked at, and is not handed over.
    assert_eq!(said(&read_json(&mut store, &json!({"ns": "notes", "fields": ["tasks/done"]}))), "1 done");
}

/// ```text
///   1 ──next──▶ 2 ──next──▶ 1        and 3, that nothing links to
/// ```
#[test]
fn an_entity_comes_with_what_any_place_names_and_whole_where_one_names_nothing() {
    let mut store = holding(vec![note(1, 2), note(2, 1), note(3, 4)]);
    let all = "1 at id next text; 2 at id next text; 3 at id next text";
    let cases = [
        // Asked for of the notes, and of the one that is next.
        (json!(["notes/at"]), json!(["notes/text"]), "1 at text; 2 at text; 3 at text"),
        (json!(["notes/at"]), Json::Null, "1 at id next text; 2 at id next text; 3 at"),
        (Json::Null, json!(["notes/at"]), all),
        (json!([]), json!([]), "1; 2; 3"),
        // What is no list of names is no word of it.
        (json!("notes/at"), json!(["notes/at", 7]), all),
        // Named twice, and what no entity holds.
        (json!(["notes/none", "notes/at", "notes/at"]), json!([]), "1 at; 2 at; 3 at"),
    ];
    for (here, there, want) in cases {
        let mut scope = json!({"ns": "notes", "fields": here, "follow": [{"attr": "notes/next", "fields": there}]});
        assert_eq!(said(&read_json(&mut store, &scope)), want, "{scope}");
        scope["page"] = json!({"order": {"attr": "notes/text"}});
        assert_eq!(said(&read_json(&mut store, &scope)), want, "{scope}");
        scope["follow"][0]["page"] = json!({"order": {"attr": "notes/text"}});
        assert_eq!(said(&read_json(&mut store, &scope)), want, "{scope}");
    }
}

/// Who links to an entity is looked for among all that a write gives its id,
/// and a write gives an entity its own. That is no link: a place that hands
/// over whole what links to the note does not lead to the note.
#[test]
fn an_entity_is_not_whole_for_a_place_that_does_not_lead_to_it() {
    let mut store = holding(vec![note(1, 9), note(2, 1)]);
    let scope = json!({
        "ns": "notes",
        "fields": ["notes/at"],
        "follow": [{"attr": "notes/next", "reverse": true}],
    });
    let waiting = saying(1, "id", json!(id(1)));
    let rows = store.device_read_under(&Scope::from_json(&scope).expect("a scope"), &waiting).expect("read");
    assert_eq!(said(&rows), "1 at; 2 at id next text");
}

/// What a read chooses its entities by is no concern of its host's: a filter,
/// an order and a link hold of an entity that is handed over without them.
#[test]
fn what_a_read_chooses_by_need_not_be_asked_for() {
    let mut store = holding((1..=9).map(|n| note(n, n % 3 + 1)).collect());
    // Notes 1, 4 and 7 lead to 2.
    let mut scope = json!({
        "ns": "notes",
        "where": ["notes/next", id(2)],
        "fields": ["notes/text"],
        "page": {
            "pred": {"ne": "notes/id", "v": id(7), "one": true},
            "order": {"attr": "notes/at", "desc": true, "one": true},
            "keep": 1,
        },
        "follow": [{"attr": "notes/next", "fields": []}],
    });
    assert_eq!(said(&read_json(&mut store, &scope)), "2 text; 4 text");
    // Which entities, and nothing they hold, is less than any part.
    scope["only"] = json!("ids");
    assert_eq!(said(&read_json(&mut store, &scope)), "2; 4");
}

/// An entity that a write changes is kept as the write leaves it, for every
/// read until the write goes. One that hands over a part leaves all of it
/// there.
#[test]
fn a_part_is_cut_out_of_a_copy_of_what_is_kept() {
    let mut store = holding(vec![note(1, 2), note(2, 3)]);
    let waiting = saying(1, "text", json!("changed here"));
    let some = Scope::of("notes").selecting(vec!["notes/at".to_string()]);
    for _ in 0..2 {
        let rows = store.device_read_under(&some, &waiting).expect("read in part");
        assert_eq!(said(&rows), "1 at; 2 at");
        let rows = read(&mut store, &Scope::of("notes"), &waiting);
        assert_eq!(said(&rows), "1 at id next text; 2 at id next text");
    }
}
