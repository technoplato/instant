//! A refresh delta applied to a query's store must leave exactly the store
//! the whole new result would have built.
//!
//! The server's rule for making a delta (`triples-delta` in
//! `server/src/instant/reactive/session.clj`) is written out again here, so
//! the applier is checked against what the server computes and not against
//! itself.
//!
//! There is one delta type. The reference store and the compact store each
//! take it, and the last section holds what they then hold equal.

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::CompactStore;
use instant_core::delta::{apply_triples_delta, TriplesDelta};
use instant_core::store::{all_map_values, create_store, Store};
use instant_core::value::Value;
use serde_json::json;
use std::collections::HashMap;

fn attrs() -> AttrsStore {
    let defs = json!([
        {"id": "a-title",   "value-type": "blob", "cardinality": "one",  "forward-identity": ["f1", "todos", "title"]},
        {"id": "a-status",  "value-type": "blob", "cardinality": "one",  "forward-identity": ["f2", "todos", "status"]},
        {"id": "a-tags",    "value-type": "blob", "cardinality": "many", "forward-identity": ["f3", "todos", "tags"]},
        {"id": "a-owner",   "value-type": "ref",  "cardinality": "one",  "forward-identity": ["f4", "todos", "owner"],
                                                                         "reverse-identity": ["r4", "users", "todos"]},
        {"id": "a-watchers","value-type": "ref",  "cardinality": "many", "forward-identity": ["f5", "todos", "watchers"],
                                                                         "reverse-identity": ["r5", "users", "watching"]}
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

fn store_of(attrs: &AttrsStore, triples: &[Vec<Value>]) -> Store {
    create_store(attrs, triples, None, None)
}

/// Every triple of every index, as sorted text: two stores that print the
/// same hold the same rows and the same reverse links.
fn printed(store: &Store) -> Vec<String> {
    let mut out = Vec::new();
    for (name, index) in [("eav", &store.eav), ("aev", &store.aev), ("vae", &store.vae)] {
        for triple in all_map_values(index, 3) {
            let json: Vec<serde_json::Value> =
                triple.into_iter().map(serde_json::Value::from).collect();
            out.push(format!("{name} {}", serde_json::Value::Array(json)));
        }
    }
    out.sort();
    out
}

/// The server's `triples-delta`, in the order it documents: entities with
/// nothing left, triples that left (but not the old value of a single-valued
/// attribute that an added triple replaces), then what was added.
fn server_delta(attrs: &AttrsStore, prev: &[Vec<Value>], next: &[Vec<Value>]) -> TriplesDelta {
    let added: Vec<Vec<Value>> = next.iter().filter(|t| !prev.contains(t)).cloned().collect();
    let replaced: Vec<(Value, Value)> = added
        .iter()
        .filter(|t| {
            t[1].as_str()
                .and_then(|id| attrs.get_attr(id))
                .is_some_and(|a| a.cardinality == "one")
        })
        .map(|t| (t[0].clone(), t[1].clone()))
        .collect();
    let remaining: Vec<&Value> = next.iter().map(|t| &t[0]).collect();
    let mut removed = Vec::new();
    let mut removed_entities: Vec<Value> = Vec::new();
    for t in prev {
        if next.contains(t) || replaced.contains(&(t[0].clone(), t[1].clone())) {
            continue;
        }
        if remaining.contains(&&t[0]) {
            removed.push(t.clone());
        } else if !removed_entities.contains(&t[0]) {
            removed_entities.push(t[0].clone());
        }
    }
    TriplesDelta {
        base_version: 1,
        added,
        removed,
        removed_entities,
        ..Default::default()
    }
}

/// Apply the server's delta from `prev` to `next` and compare with a store
/// built from `next`.
fn assert_delta_reaches(prev: serde_json::Value, next: serde_json::Value) {
    let attrs = attrs();
    let (prev, next) = (triples(prev), triples(next));
    let delta = server_delta(&attrs, &prev, &next);
    let mut store = store_of(&attrs, &prev);
    apply_triples_delta(&mut store, &attrs, &delta);
    assert_eq!(
        printed(&store),
        printed(&store_of(&attrs, &next)),
        "delta {delta:?}"
    );
}

#[test]
fn an_added_row_arrives() {
    assert_delta_reaches(
        json!([["t1", "a-title", "one", 10]]),
        json!([["t1", "a-title", "one", 10], ["t2", "a-title", "two", 11], ["t2", "a-tags", "red", 11]]),
    );
}

#[test]
fn a_single_valued_attribute_takes_its_new_value_without_being_sent_the_old_one() {
    let attrs = attrs();
    let prev = triples(json!([["t1", "a-status", "open", 10], ["t1", "a-owner", "u1", 10]]));
    let next = triples(json!([["t1", "a-status", "done", 20], ["t1", "a-owner", "u2", 21]]));
    let delta = server_delta(&attrs, &prev, &next);
    assert!(delta.removed.is_empty(), "the server sends no old value: {delta:?}");

    let mut store = store_of(&attrs, &prev);
    apply_triples_delta(&mut store, &attrs, &delta);
    // The reverse link from u1 is gone too, not only the forward value.
    assert_eq!(printed(&store), printed(&store_of(&attrs, &next)));
}

#[test]
fn one_value_of_a_many_valued_attribute_leaves_and_the_others_stay() {
    assert_delta_reaches(
        json!([
            ["t1", "a-tags", "red", 10], ["t1", "a-tags", "blue", 10],
            ["t1", "a-watchers", "u1", 10], ["t1", "a-watchers", "u2", 10]
        ]),
        json!([["t1", "a-tags", "red", 10], ["t1", "a-watchers", "u2", 10]]),
    );
}

#[test]
fn an_entity_with_nothing_left_goes_with_all_its_triples_and_its_reverse_links() {
    let attrs = attrs();
    let prev = triples(json!([
        ["t1", "a-title", "one", 10], ["t1", "a-owner", "u1", 10], ["t1", "a-watchers", "u2", 10],
        ["t2", "a-title", "two", 11]
    ]));
    let next = triples(json!([["t2", "a-title", "two", 11]]));
    let delta = server_delta(&attrs, &prev, &next);
    assert_eq!(delta.removed_entities, vec![Value::from("t1")]);
    assert!(delta.removed.is_empty());

    let mut store = store_of(&attrs, &prev);
    apply_triples_delta(&mut store, &attrs, &delta);
    assert_eq!(printed(&store), printed(&store_of(&attrs, &next)));
}

#[test]
fn a_triple_whose_time_changed_takes_the_new_time() {
    assert_delta_reaches(
        json!([["t1", "a-tags", "red", 10], ["t1", "a-title", "one", 10]]),
        json!([["t1", "a-tags", "red", 99], ["t1", "a-title", "one", 98]]),
    );
}

#[test]
fn a_value_that_is_a_list_of_two_is_stored_as_it_is() {
    // A local write may name an entity by a lookup, `[attribute, value]`. A
    // server triple never does: a two-item list is a value.
    assert_delta_reaches(
        json!([["t1", "a-title", "one", 10]]),
        json!([["t1", "a-title", "one", 10], ["t1", "a-tags", ["a-title", "one"], 11]]),
    );
}

#[test]
fn a_triple_of_an_attribute_the_catalog_lacks_is_left_out() {
    let attrs = attrs();
    let mut store = store_of(&attrs, &[]);
    apply_triples_delta(
        &mut store,
        &attrs,
        &TriplesDelta {
            base_version: 1,
            added: triples(json!([["t1", "a-unknown", "x", 1], ["t1", "a-title", "one", 2]])),
            removed: Vec::new(),
            removed_entities: Vec::new(),
            ..Default::default()
        },
    );
    assert_eq!(
        printed(&store),
        printed(&store_of(&attrs, &triples(json!([["t1", "a-title", "one", 2]]))))
    );
}

#[test]
fn any_change_between_two_results_reaches_the_same_store() {
    let attrs = attrs();
    let mut seed: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next_u = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let attr_ids = ["a-title", "a-status", "a-tags", "a-owner", "a-watchers"];
    let result = |next_u: &mut dyn FnMut(u64) -> u64| -> Vec<Vec<Value>> {
        let mut out: Vec<Vec<Value>> = Vec::new();
        for entity in 0..6 {
            if next_u(4) == 0 {
                continue; // this entity is not in the result
            }
            for attr in attr_ids {
                let many = attrs.get_attr(attr).unwrap().cardinality == "many";
                let values = if many { next_u(4) } else { next_u(2) };
                let mut seen: Vec<String> = Vec::new();
                for _ in 0..values {
                    let value = format!("v{}", next_u(5));
                    if seen.contains(&value) {
                        continue;
                    }
                    seen.push(value.clone());
                    out.push(vec![
                        Value::from(format!("e{entity}")),
                        Value::from(attr),
                        Value::from(value),
                        Value::Int(next_u(3) as i64),
                    ]);
                }
            }
        }
        out
    };
    let mut prev = result(&mut next_u);
    for round in 0..300 {
        let next = result(&mut next_u);
        let delta = server_delta(&attrs, &prev, &next);
        let mut store = store_of(&attrs, &prev);
        apply_triples_delta(&mut store, &attrs, &delta);
        assert_eq!(
            printed(&store),
            printed(&store_of(&attrs, &next)),
            "round {round}: delta {delta:?}"
        );
        prev = next;
    }
}

// ---------------------------------------------------------------------------
// One delta, both stores
// ---------------------------------------------------------------------------

/// What the reference store holds, listed as the compact store lists its own.
fn reference_triples(store: &Store) -> Vec<Vec<Value>> {
    let mut triples = all_map_values(&store.eav, 3);
    triples.sort();
    triples
}

fn compact_triples(store: &CompactStore) -> Vec<Vec<Value>> {
    let mut triples = store.all_triples();
    triples.sort();
    triples
}

#[test]
fn the_compact_module_names_the_same_delta_type() {
    let delta = TriplesDelta {
        base_version: 3,
        added: triples(json!([["t1", "a-title", "one", 10]])),
        removed: Vec::new(),
        removed_entities: Vec::new(),
        ..Default::default()
    };
    // Not a look-alike with the same fields: the same type, so a delta read
    // once from a frame is handed to either store as it is.
    let same: &instant_core::compact::TriplesDelta = &delta;
    assert_eq!(same.base_version, 3);
    assert_eq!(same.len(), 1);
    assert!(!same.is_empty());
}

#[test]
fn the_compact_store_takes_the_delta_the_reference_store_takes() {
    let attrs = attrs();
    let prev = triples(json!([
        ["t1", "a-title", "one", 10],
        ["t1", "a-status", "open", 10],
        ["t1", "a-tags", "red", 10],
        ["t1", "a-tags", "blue", 10],
        ["t1", "a-owner", "u1", 10],
        ["t2", "a-title", "two", 11],
        ["t3", "a-title", "three", 12]
    ]));
    // t2 leaves, t1's status and owner change, t1 loses a tag, t4 arrives.
    let next = triples(json!([
        ["t1", "a-title", "one", 10],
        ["t1", "a-status", "done", 20],
        ["t1", "a-tags", "red", 10],
        ["t1", "a-owner", "u2", 21],
        ["t3", "a-title", "three", 12],
        ["t4", "a-title", "four", 22],
        ["t4", "a-watchers", "u1", 22]
    ]));
    let delta = server_delta(&attrs, &prev, &next);

    let mut reference = store_of(&attrs, &prev);
    apply_triples_delta(&mut reference, &attrs, &delta);
    let mut compact = CompactStore::from_triples(&attrs, &prev, None, None);
    let stats = compact.apply_delta(&attrs, &delta);

    assert_eq!(compact_triples(&compact), reference_triples(&reference));
    assert_eq!(compact_triples(&compact), compact_triples(&CompactStore::from_triples(&attrs, &next, None, None)));
    assert_eq!((stats.entities_added, stats.entities_changed, stats.entities_removed), (1, 1, 1));
}

#[test]
fn any_change_between_two_results_reaches_the_same_triples_in_both_stores() {
    let attrs = attrs();
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_u = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let attr_ids = ["a-title", "a-status", "a-tags", "a-owner", "a-watchers"];
    let result = |next_u: &mut dyn FnMut(u64) -> u64| -> Vec<Vec<Value>> {
        let mut out: Vec<Vec<Value>> = Vec::new();
        for entity in 0..6 {
            if next_u(4) == 0 {
                continue; // this entity is not in the result
            }
            for attr in attr_ids {
                let many = attrs.get_attr(attr).unwrap().cardinality == "many";
                let values = if many { next_u(4) } else { next_u(2) };
                let mut seen: Vec<String> = Vec::new();
                for _ in 0..values {
                    let value = format!("v{}", next_u(5));
                    if seen.contains(&value) {
                        continue;
                    }
                    seen.push(value.clone());
                    out.push(vec![
                        Value::from(format!("e{entity}")),
                        Value::from(attr),
                        Value::from(value),
                        Value::Int(next_u(3) as i64),
                    ]);
                }
            }
        }
        out
    };
    let mut prev = result(&mut next_u);
    // One compact store, patched round after round, as a client's is.
    let mut compact = CompactStore::from_triples(&attrs, &prev, None, None);
    for round in 0..300 {
        let next = result(&mut next_u);
        let delta = server_delta(&attrs, &prev, &next);
        let mut reference = store_of(&attrs, &prev);
        apply_triples_delta(&mut reference, &attrs, &delta);
        compact.apply_delta(&attrs, &delta);
        assert_eq!(
            compact_triples(&compact),
            reference_triples(&reference),
            "round {round}: delta {delta:?}"
        );
        prev = next;
    }
}
