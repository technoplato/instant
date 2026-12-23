//! A change of the confirmed base, as the entities it touched.
//!
//! A copy of a query's base kept somewhere else (the client's store on disk)
//! is held equal to it by taking, after each server result and each delta,
//! the entities that went and the entities that are new or changed. These
//! tests keep such a copy by nothing but those diffs and compare it with the
//! store, and they hold the cost to what changed: a result restated with one
//! entity changed names one entity.

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{CompactDiff, CompactStore, Eid, SVal};
use instant_core::delta::TriplesDelta;
use instant_core::value::Value;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};

fn attrs() -> AttrsStore {
    let defs = json!([
        {"id": "a-title",   "value-type": "blob", "cardinality": "one",  "forward-identity": ["f1", "todos", "title"]},
        {"id": "a-status",  "value-type": "blob", "cardinality": "one",  "forward-identity": ["f2", "todos", "status"]},
        {"id": "a-tags",    "value-type": "blob", "cardinality": "many", "forward-identity": ["f3", "todos", "tags"]},
        {"id": "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "value-type": "blob", "cardinality": "one",
                                                                         "forward-identity": ["f6", "todos", "words"]},
        {"id": "a-owner",   "value-type": "ref",  "cardinality": "one",  "forward-identity": ["f4", "todos", "owner"],
                                                                         "reverse-identity": ["r4", "users", "todos"]}
    ]);
    let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).unwrap();
    AttrsStore::new(
        attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(),
        None,
    )
}

fn triples(json: serde_json::Value) -> Vec<Vec<Value>> {
    json.as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_array().unwrap().iter().map(Value::from_json).collect())
        .collect()
}

/// A result of `n` todos, each with a title, a status and two tags.
fn todos(n: usize) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for i in 0..n {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        let at = 1_700_000_000_000 + i as i64;
        out.push(vec![Value::from(id.clone()), Value::from("a-title"), Value::from(format!("todo {i}")), Value::Int(at)]);
        out.push(vec![Value::from(id.clone()), Value::from("a-status"), Value::from("open"), Value::Int(at)]);
        out.push(vec![Value::from(id.clone()), Value::from("a-tags"), Value::from("red"), Value::Int(at)]);
        out.push(vec![Value::from(id), Value::from("a-tags"), Value::from("blue"), Value::Int(at)]);
    }
    out
}

fn sorted(mut triples: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    triples.sort();
    triples
}

/// A copy of a base, kept by diffs alone: each entity's triples by its id.
#[derive(Default)]
struct Mirror {
    entities: BTreeMap<Value, Vec<Vec<Value>>>,
}

impl Mirror {
    fn take(&mut self, diff: &CompactDiff) {
        for id in &diff.removed {
            assert!(self.entities.remove(&id.to_value()).is_some(), "{id:?} was removed but never held");
        }
        for (id, datoms) in &diff.upserted {
            let id = id.to_value();
            let triples = datoms
                .iter()
                .map(|d| {
                    vec![
                        id.clone(),
                        Value::from(diff.attr_id(d)),
                        d.v.to_value(),
                        diff.time_of(d).to_value(),
                    ]
                })
                .collect();
            self.entities.insert(id, triples);
        }
    }

    fn triples(&self) -> Vec<Vec<Value>> {
        sorted(self.entities.values().flatten().cloned().collect())
    }
}

/// The attributes and values among triples.
fn facts(triples: &[Vec<Value>]) -> Vec<(Value, Value)> {
    let mut facts: Vec<(Value, Value)> = triples.iter().map(|t| (t[1].clone(), t[2].clone())).collect();
    facts.sort();
    facts
}

/// What a diff says was there until now, held to a copy that has not taken
/// it yet.
fn says_what_was(diff: &CompactDiff, copy: &Mirror, when: &str) {
    let mut entered = diff.entered();
    for (at, (id, datoms)) in diff.upserted.iter().enumerate() {
        let now: Vec<(&str, Value)> = datoms.iter().map(|d| (diff.attr_id(d), d.v.to_value())).collect();
        let was = copy.entities.get(&id.to_value());
        if was.is_none() {
            assert_eq!(entered.next(), Some(id), "{when}: {id:?} is new");
        }
        let mut gone = facts(was.map_or(&[], |was| was));
        gone.retain(|(attr, value)| !now.iter().any(|(a, v)| Some(*a) == attr.as_str() && v == value));
        let mut went: Vec<(Value, Value)> =
            diff.went(at).map(|d| (Value::from(diff.attr_id(d)), d.v.to_value())).collect();
        went.sort();
        assert_eq!(went, gone, "{when}: what {id:?} has no more");
    }
    assert_eq!(entered.next(), None, "{when}: nothing else is new");
    let mut left = 0;
    for (id, datoms) in diff.left() {
        let triples = |d| vec![id.to_value(), Value::from(diff.attr_id(d)), d.v.to_value(), diff.time_of(d).to_value()];
        let was: Vec<Vec<Value>> = datoms.iter().map(triples).collect();
        assert_eq!(Some(&was), copy.entities.get(&id.to_value()), "{when}: what {id:?} was that left");
        left += 1;
    }
    assert_eq!(left, diff.removed.len(), "{when}: each that left is said with what it was");
}

#[test]
fn a_first_result_is_every_entity_new() {
    let attrs = attrs();
    let mut store = CompactStore::new();
    let (stats, diff) = store.apply_result_with_diff(&attrs, &todos(50));
    assert_eq!(stats.entities_added, 50);
    assert_eq!(diff.upserted.len(), 50);
    assert!(diff.removed.is_empty());
    assert_eq!(diff.len(), 50);

    let mut copy = Mirror::default();
    copy.take(&diff);
    assert_eq!(copy.triples(), sorted(store.all_triples()));
}

#[test]
fn a_result_restated_unchanged_is_an_empty_diff() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &todos(3_000), None, None);
    let (stats, diff) = store.apply_result_with_diff(&attrs, &todos(3_000));
    assert_eq!(stats.entities_unchanged, 3_000);
    assert!(diff.is_empty(), "{} entities named for a result that changed nothing", diff.len());
}

#[test]
fn a_result_restated_with_one_entity_changed_names_that_entity_and_no_other() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &todos(3_000), None, None);

    let mut restated = todos(3_000);
    // Entity 1,234's title (the first of its four triples).
    restated[1_234 * 4][2] = Value::from("said again");
    let changed = Eid::from_value(&restated[1_234 * 4][0]);

    let (stats, diff) = store.apply_result_with_diff(&attrs, &restated);
    assert_eq!((stats.entities_changed, stats.entities_unchanged), (1, 2_999));
    assert!(diff.removed.is_empty());
    assert_eq!(diff.upserted.len(), 1, "one entity changed: one entity is named");
    assert_eq!(diff.upserted[0].0, changed);
    // The triples named are the ones the store holds: the same memory.
    assert!(std::sync::Arc::ptr_eq(&diff.upserted[0].1, store.entity(&changed).unwrap()));
}

#[test]
fn an_entity_the_result_no_longer_names_is_removed() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &todos(10), None, None);
    let mut restated = todos(10);
    let gone = Eid::from_value(&restated[4 * 4][0]);
    restated.drain(4 * 4..5 * 4);
    let (_, diff) = store.apply_result_with_diff(&attrs, &restated);
    assert_eq!(diff.removed, vec![gone]);
    assert!(diff.upserted.is_empty());
}

#[test]
fn a_delta_names_the_entities_it_touched() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(
        &attrs,
        &triples(json!([
            ["t1", "a-title", "one", 10],
            ["t1", "a-tags", "red", 10],
            ["t1", "a-tags", "blue", 10],
            ["t2", "a-title", "two", 11],
            ["t3", "a-title", "three", 12]
        ])),
        None,
        None,
    );
    let mut copy = Mirror::default();
    copy.take(&store.whole());

    // t2 leaves, t1 loses a tag and gets a status, t4 arrives, t3 is not named.
    let delta = TriplesDelta::from_json(&json!({
        "base-version": 1,
        "removed-entities": ["t2"],
        "removed": [["t1", "a-tags", "blue", 10]],
        "added": [["t1", "a-status", "done", 20], ["t4", "a-title", "four", 21]]
    }))
    .unwrap();
    let (_, diff) = store.apply_delta_with_diff(&attrs, &delta);

    assert_eq!(diff.removed, vec![Eid::of("t2")]);
    let mut upserted: Vec<Value> = diff.upserted.iter().map(|(id, _)| id.to_value()).collect();
    upserted.sort();
    assert_eq!(upserted, vec![Value::from("t1"), Value::from("t4")]);

    copy.take(&diff);
    assert_eq!(copy.triples(), sorted(store.all_triples()));
}

#[test]
fn a_delta_that_changes_nothing_names_nothing() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &triples(json!([["t1", "a-title", "one", 10]])), None, None);
    let delta = TriplesDelta {
        base_version: 1,
        added: Vec::new(),
        // Not held: nothing to take away.
        removed: triples(json!([["t1", "a-tags", "red", 10], ["t9", "a-title", "nine", 1]])),
        removed_entities: vec![Value::from("never-held")],
        ..Default::default()
    };
    let (_, diff) = store.apply_delta_with_diff(&attrs, &delta);
    assert!(diff.is_empty(), "{diff:?}");
}

#[test]
fn a_local_write_is_never_in_a_diff() {
    let mut attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &todos(5), None, None);
    let mut copy = Mirror::default();
    copy.take(&store.whole());

    // A write the server has not passed sits on the pending layer.
    store.begin_pending();
    store.transact_in_place(
        &mut attrs,
        &[vec![Value::from("add-triple"), Value::from("mine"), Value::from("a-title"), Value::from("not sent yet")]],
    );
    assert_eq!(store.entity_count(), 6);

    // The server speaks: the layer comes off, then the result is taken.
    store.drop_pending();
    let mut restated = todos(5);
    restated[0][2] = Value::from("changed by the server");
    let (_, diff) = store.apply_result_with_diff(&attrs, &restated);
    assert_eq!(diff.upserted.len(), 1);
    assert!(diff.removed.is_empty(), "the local entity was never part of the base");
    copy.take(&diff);
    assert_eq!(copy.triples(), sorted(store.all_triples()));
    assert_eq!(copy.triples(), sorted(restated));
}

#[test]
fn a_change_made_without_asking_for_a_diff_is_not_carried_into_the_next() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &todos(4), None, None);
    let mut first = todos(4);
    first[0][2] = Value::from("first change");
    store.apply_result(&attrs, &first);

    let mut second = first.clone();
    second[4][2] = Value::from("second change");
    let (_, diff) = store.apply_result_with_diff(&attrs, &second);
    assert_eq!(diff.upserted.len(), 1, "only what this result changed");
    assert_eq!(diff.upserted[0].0, Eid::from_value(&second[4][0]));
}

#[test]
fn a_copy_kept_by_diffs_alone_stays_equal_through_any_results_and_deltas() {
    let attrs = attrs();
    let mut seed: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next_u = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let attr_ids = ["a-title", "a-status", "a-tags", "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "a-owner"];
    let result = |next_u: &mut dyn FnMut(u64) -> u64| -> Vec<Vec<Value>> {
        let mut out: Vec<Vec<Value>> = Vec::new();
        for entity in 0..8 {
            if next_u(4) == 0 {
                continue;
            }
            for attr in attr_ids {
                let many = attrs.get_attr(attr).unwrap().cardinality == "many";
                let values = if many { next_u(4) } else { next_u(2) };
                let mut seen: Vec<u64> = Vec::new();
                for _ in 0..values {
                    let pick = next_u(6);
                    if seen.contains(&pick) {
                        continue;
                    }
                    seen.push(pick);
                    let value = match pick {
                        0 => Value::from("short"),
                        1 => Value::from("a text of more than twenty-two bytes"),
                        2 => Value::Int(42),
                        3 => Value::from(1.5_f64),
                        4 => Value::from_json(&json!([{"w": "hello", "s": 0, "e": 120}])),
                        _ => Value::from("0f8c6f34-3b12-4c12-bd50-b43e13350f01"),
                    };
                    out.push(vec![Value::from(format!("e{entity}")), Value::from(attr), value, Value::Int(next_u(3) as i64)]);
                }
            }
        }
        out
    };

    let mut store = CompactStore::new();
    let mut copy = Mirror::default();
    let mut held: Vec<Vec<Value>> = Vec::new();
    for round in 0..400 {
        let next = result(&mut next_u);
        let diff = if round % 3 == 0 {
            // A whole result.
            store.apply_result_with_diff(&attrs, &next).1
        } else {
            // The server's delta from what is held to `next`.
            let added: Vec<Vec<Value>> = next.iter().filter(|t| !held.contains(t)).cloned().collect();
            let replaced: Vec<(Value, Value)> = added
                .iter()
                .filter(|t| t[1].as_str().and_then(|id| attrs.get_attr(id)).is_some_and(|a| a.cardinality == "one"))
                .map(|t| (t[0].clone(), t[1].clone()))
                .collect();
            let remaining: Vec<&Value> = next.iter().map(|t| &t[0]).collect();
            let mut removed = Vec::new();
            let mut removed_entities: Vec<Value> = Vec::new();
            for t in &held {
                if next.contains(t) || replaced.contains(&(t[0].clone(), t[1].clone())) {
                    continue;
                }
                if remaining.contains(&&t[0]) {
                    removed.push(t.clone());
                } else if !removed_entities.contains(&t[0]) {
                    removed_entities.push(t[0].clone());
                }
            }
            let delta = TriplesDelta {
                base_version: round,
                added,
                removed,
                removed_entities,
                ..Default::default()
            };
            store.apply_delta_with_diff(&attrs, &delta).1
        };
        says_what_was(&diff, &copy, &format!("round {round}"));
        copy.take(&diff);
        assert_eq!(copy.triples(), sorted(store.all_triples()), "round {round}");
        assert_eq!(copy.triples(), sorted(next.clone()), "round {round}: the store holds the result");
        held = next;
    }
}

// ---------------------------------------------------------------------------
// Reading a copy back
// ---------------------------------------------------------------------------

/// Read every entity of `diff` into a new store, as a cache read from disk
/// would be.
fn loaded_from(attrs: &AttrsStore, diff: &CompactDiff) -> CompactStore {
    let mut store = CompactStore::new();
    let mut loader = store.load_entities(attrs);
    loader.reserve(diff.upserted.len());
    for (id, datoms) in &diff.upserted {
        for d in datoms.iter() {
            if let Some(a) = loader.attr(diff.attr_id(d)) {
                loader.triple(a, d.v.clone(), diff.time_of(d));
            }
        }
        assert!(loader.entity(id.clone()));
    }
    store
}

#[test]
fn entities_read_back_make_the_base_they_were_a_copy_of() {
    let attrs = attrs();
    let mut result = todos(200);
    result.extend(triples(json!([
        ["t-words", "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", [{"w": "hello", "s": 0, "e": 120}], 5],
        ["t-words", "a-owner", "u1", 6],
        ["t-odd", "a-title", "a time that is no integer", 1.5]
    ])));
    let original = CompactStore::from_triples(&attrs, &result, None, None);

    let mut loaded = loaded_from(&attrs, &original.whole());
    assert_eq!(sorted(loaded.all_triples()), sorted(original.all_triples()));
    assert_eq!(loaded.entity_count(), original.entity_count());
    assert_eq!(loaded.len(), original.len());
    // The reverse links are there too.
    assert_eq!(loaded.links_to(&Eid::of("u1")).len(), 1);

    // The server then restates the result: nothing the copy held is rebuilt,
    // and nothing needs writing back.
    let (stats, diff) = loaded.apply_result_with_diff(&attrs, &result);
    assert_eq!(stats.entities_unchanged, original.entity_count());
    assert_eq!(stats.values_built, 0);
    assert!(diff.is_empty());
}

#[test]
fn a_triple_of_an_attribute_the_catalog_lacks_is_not_read_back() {
    let attrs = attrs();
    let original = CompactStore::from_triples(
        &attrs,
        &triples(json!([["t1", "a-title", "one", 10], ["t1", "a-status", "open", 10], ["t2", "a-status", "open", 11]])),
        None,
        None,
    );
    // The catalog the copy is read back with no longer has `status`.
    let mut smaller = attrs.clone();
    smaller.delete_attr("a-status");
    let mut store = CompactStore::new();
    let whole = original.whole();
    let mut loader = store.load_entities(&smaller);
    let mut taken = 0;
    for (id, datoms) in &whole.upserted {
        for d in datoms.iter() {
            if let Some(a) = loader.attr(whole.attr_id(d)) {
                loader.triple(a, d.v.clone(), whole.time_of(d));
            }
        }
        // An entity left with no triple is not held.
        taken += loader.entity(id.clone()) as usize;
    }
    assert_eq!(taken, 1);
    assert_eq!(sorted(store.all_triples()), triples(json!([["t1", "a-title", "one", 10]])));
}

#[test]
fn a_store_and_the_diffs_made_from_it_share_its_attribute_names() {
    let attrs = attrs();
    let mut store = CompactStore::from_triples(&attrs, &triples(json!([["t1", "a-title", "one", 10]])), None, None);
    let before = store.whole();
    // A new attribute arrives while `before` is still held: the diff keeps
    // reading the names it was made with.
    let (_, after) = store.apply_result_with_diff(
        &attrs,
        &triples(json!([["t1", "a-title", "one", 10], ["t1", "a-status", "open", 11]])),
    );
    assert_eq!(before.attr_id(&before.upserted[0].1[0]), "a-title");
    let names: Vec<&str> = after.upserted[0].1.iter().map(|d| after.attr_id(d)).collect();
    assert_eq!(names, vec!["a-title", "a-status"]);
}

/// What the server said of an entity is read whatever this device's writes
/// have made of it since, and however many lie over each other. One that
/// changes the attributes themselves has the whole store built again.
#[test]
fn the_confirmed_triples_are_read_under_any_writes() {
    for changes_attributes in [false, true] {
        let mut attrs = attrs();
        let said = todos(3);
        let mut store = CompactStore::from_triples(&attrs, &said, None, None);
        let [first, second, third] = [0, 4, 8].map(|at| said[at][0].as_str().expect("an id").to_string());
        let ids: Vec<Eid> = [&*first, &*second, &*third, "mine"].map(Eid::of).into();
        let is_as_said = |store: &CompactStore, when: &str| {
            let mut copy = Mirror::default();
            copy.take(&store.restated(&ids));
            assert_eq!(copy.triples(), sorted(said.clone()), "{when}: said again");
            let mut copy = Mirror::default();
            copy.take(&store.whole());
            assert_eq!(copy.triples(), sorted(said.clone()), "{when}: all of it");
            let one_by_one = ids.iter().filter_map(|id| store.confirmed(id).map(|(base, datoms)| (id, base, datoms)));
            let triples = one_by_one.flat_map(|(id, base, datoms)| datoms.iter().map(|d| base.triple(id, d)));
            assert_eq!(sorted(triples.collect()), sorted(said.clone()), "{when}: one by one");
        };
        is_as_said(&store, "with nothing over it");
        let mut writes = vec![
            json!([
                ["add-triple", first, "a-title", "mine"],
                ["delete-entity", second, "todos"],
                ["add-triple", "mine", "a-title", "a new one"]
            ]),
            json!([
                ["retract-triple", first, "a-tags", "red"],
                ["add-triple", second, "a-title", "made again"],
                ["delete-entity", "mine", "todos"]
            ]),
            json!([["delete-entity", third, "todos"], ["add-triple", first, "a-title", "the last word"]]),
        ];
        if changes_attributes {
            writes.push(json!([["delete-attr", "a-status"], ["add-triple", third, "a-title", "with no status"]]));
        }
        for (key, write) in (1..).zip(writes) {
            store.begin_write(key);
            store.transact_in_place(&mut attrs, &triples(write));
            is_as_said(&store, &format!("under {key} writes"));
        }
        // They leave in any order.
        for key in [2, 1, 3, 4] {
            store.remove_write(key);
            is_as_said(&store, &format!("once write {key} has left"));
        }
    }
}

/// An attribute has a number from the first triple of it on, a write's or
/// the server's. Whose it was can be asked.
#[test]
fn an_attribute_that_only_a_write_named_is_not_a_stated_one() {
    let mut attrs = attrs();
    let titles: Vec<Vec<Value>> = todos(2).into_iter().filter(|t| t[1].as_str() == Some("a-title")).collect();
    let mut store = CompactStore::from_triples(&attrs, &titles, None, None);
    let is_stated = |store: &CompactStore, id: &str| store.attr_is_stated(store.attr_sym(id).expect("it has a number"));
    store.begin_write(1);
    let write = json!([["add-triple", titles[0][0].as_str(), "a-status", "mine"], ["add-triple", "mine", "a-tags", "red"]]);
    store.transact_in_place(&mut attrs, &triples(write));
    assert!(is_stated(&store, "a-title"));
    assert!(!is_stated(&store, "a-status") && !is_stated(&store, "a-tags"));
    store.drop_pending();
    assert!(!is_stated(&store, "a-status"), "nor is it once the write has gone");

    // A result says one, a delta the other.
    let mut next = titles.clone();
    next.push(vec![titles[0][0].clone(), Value::from("a-status"), Value::from("open"), Value::Int(5)]);
    store.apply_result(&attrs, &next);
    assert!(is_stated(&store, "a-status") && !is_stated(&store, "a-tags"));
    let added = triples(json!([[titles[0][0].as_str(), "a-tags", "blue", 6]]));
    store.apply_delta(&attrs, &TriplesDelta { base_version: 1, added, ..Default::default() });
    assert!(is_stated(&store, "a-tags"));

    // And so is one that was read from a copy of a base.
    let mut read = CompactStore::new();
    let mut loader = read.load_entities(&attrs);
    let status = loader.attr("a-status").expect("a known one");
    loader.triple(status, SVal::from_value(&Value::from("open")), SVal::Int(5));
    loader.entity(Eid::of("e1"));
    assert!(is_stated(&read, "a-status"));
}
