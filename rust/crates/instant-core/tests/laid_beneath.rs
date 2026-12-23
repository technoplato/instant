//! What is known of an entity from elsewhere, laid beneath a pending write.
//!
//! A store is one question's: the server's answer to it, with this client's
//! writes on top. A write may be about an entity the answer has no word of.
//! What is known of that one from elsewhere goes beneath the write, and the
//! write then does what it would do to an entity the answer holds.

use std::collections::{HashMap, HashSet};

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore, Eid, SVal};
use instant_core::value::Value;
use serde_json::json;

fn attrs() -> AttrsStore {
    let blob = |label: &str, cardinality: &str| {
        json!({
            "id": format!("notes/{label}"), "value-type": "blob", "cardinality": cardinality,
            "forward-identity": [format!("f-{label}"), "notes", label],
        })
    };
    let mut board = blob("board", "one");
    board["value-type"] = json!("ref");
    board["reverse-identity"] = json!(["r-board", "boards", "notes"]);
    let defs = json!([blob("id", "one"), blob("owner", "one"), blob("at", "one"), blob("more", "one"), blob("tags", "many"), board]);
    let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).expect("attributes");
    AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect::<HashMap<_, _>>(), None)
}

fn note(n: usize) -> String {
    format!("7c1e2f6a-0b3d-4e5f-8a9b-{n:012}")
}

type Fact = (&'static str, serde_json::Value);

/// All there is of a note, but for what `others` say of it.
fn whole(n: usize, owner: &str) -> Vec<Fact> {
    let board = json!(format!("board {}", n % 2));
    vec![
        ("notes/id", json!(note(n))),
        ("notes/owner", json!(owner)),
        ("notes/at", json!(n)),
        ("notes/more", json!({"title": {"text": format!("note {n}"), "size": 1}})),
        ("notes/tags", json!("red")),
        ("notes/tags", json!("blue")),
        ("notes/board", board),
    ]
}

fn triples(n: usize, facts: &[Fact]) -> Vec<Vec<Value>> {
    let triple = |(attr, value): &Fact| {
        vec![Value::from(note(n)), Value::from(*attr), Value::from_json(value), Value::Int(1_000 + n as i64)]
    };
    facts.iter().map(triple).collect()
}

fn holding(attrs: &AttrsStore, notes: impl IntoIterator<Item = (usize, Vec<Fact>)>) -> CompactStore {
    let triples: Vec<Vec<Value>> = notes.into_iter().flat_map(|(n, facts)| triples(n, &facts)).collect();
    CompactStore::from_triples(attrs, &triples, None, None)
}

fn lay(store: &mut CompactStore, attrs: &AttrsStore, n: usize, facts: &[Fact]) {
    let facts = facts.iter().map(|(attr, value)| {
        let attr = attrs.get_attr(attr).expect("an attribute");
        (attr, SVal::from_value(&Value::from_json(value)), 1_000 + n as i64)
    });
    store.lay_beneath(&Eid::of(&note(n)), facts);
}

fn steps(steps: serde_json::Value) -> Vec<Vec<Value>> {
    let step = |step: &serde_json::Value| step.as_array().expect("a step").iter().map(Value::from_json).collect();
    steps.as_array().expect("steps").iter().map(step).collect()
}

/// My notes, by their place.
fn mine(store: &CompactStore, attrs: &AttrsStore) -> Vec<usize> {
    let question = json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}}}});
    let answer = compact::query(store, &mut attrs.clone(), None, &Value::from_json(&question)).to_json();
    let place = |note: &serde_json::Value| note["id"].as_str().expect("its id")[24..].parse().expect("its place");
    answer["notes"].as_array().expect("notes").iter().map(place).collect()
}

/// All a store holds, but for the times its writes were made at.
fn held(store: &CompactStore) -> Vec<Vec<Value>> {
    let mut held: Vec<Vec<Value>> = store.all_triples().into_iter().map(|triple| triple[..3].to_vec()).collect();
    held.sort();
    held
}

#[test]
fn a_write_lands_on_what_lies_beneath_it_and_takes_it_along() {
    let mut attrs = attrs();
    let mut store = holding(&attrs, [(1, whole(1, "me")), (3, whole(3, "me"))]);
    let (before, second) = (held(&store), Eid::of(&note(2)));

    store.begin_write(7);
    lay(&mut store, &attrs, 2, &whole(2, "you"));
    assert_eq!(mine(&store, &attrs), [1, 3], "somebody else's lies beneath");
    store.transact_in_place(&mut attrs, &steps(json!([["add-triple", note(2), "notes/owner", "me"]])));
    assert_eq!(mine(&store, &attrs), [1, 2, 3]);
    let expected = holding(&attrs, (1..=3).map(|n| (n, whole(n, "me"))));
    assert_eq!(held(&store), held(&expected), "all of it is there");
    let made: Vec<Option<i64>> = {
        let id = store.attr_sym("notes/id").expect("a number");
        CompactStore::values_of(store.entity(&second).expect("the note"), id).iter().map(|id| id.time()).collect()
    };
    assert_eq!(made, [Some(1_002)], "and it was made when it was");

    assert!(store.confirmed(&second).is_none(), "the answer has no word of it");
    assert_eq!(store.whole().upserted.len(), 2);
    assert!(store.is_laid_beneath(&second) && store.pending_on(&second) == 1);

    assert!(store.remove_write(7).is_empty());
    assert_eq!(held(&store), before);
    assert!(!store.is_laid_beneath(&second) && store.pending_on(&second) == 0);
}

/// A second write about the entity finds it as the first left it. Without
/// the first, it goes on again over what lies beneath it then.
#[test]
fn a_later_write_comes_off_with_the_one_it_was_laid_for() {
    let mut attrs = attrs();
    let mut store = holding(&attrs, [(1, whole(1, "me"))]);
    store.begin_write(1);
    lay(&mut store, &attrs, 2, &whole(2, "you"));
    store.transact_in_place(&mut attrs, &steps(json!([["add-triple", note(2), "notes/owner", "me"]])));
    store.begin_write(2);
    store.transact_in_place(&mut attrs, &steps(json!([["add-triple", note(2), "notes/at", 0]])));
    assert_eq!(mine(&store, &attrs), [2, 1]);
    assert_eq!(store.pending_on(&Eid::of(&note(2))), 2);
    assert_eq!(store.remove_write(1), [2], "the second goes on again");
    assert!(!store.is_laid_beneath(&Eid::of(&note(2))) && !store.has_pending());
}

/// It is known that nothing is known: of an entity nobody has, and of one the
/// write deletes. A later write is put on over that, and comes off with it.
#[test]
fn that_nothing_lies_beneath_is_remembered() {
    let mut attrs = attrs();
    let mut store = holding(&attrs, [(1, whole(1, "me"))]);
    let second = Eid::of(&note(2));
    store.begin_write(1);
    lay(&mut store, &attrs, 2, &[]);
    store.transact_in_place(&mut attrs, &steps(json!([["delete-entity", note(2), "notes"]])));
    assert!(store.is_laid_beneath(&second) && !store.has_entity(&second));
    store.begin_write(2);
    store.transact_in_place(&mut attrs, &steps(json!([["add-triple", note(2), "notes/owner", "me"]])));
    assert_eq!(mine(&store, &attrs), [1], "one with no id is no row");
    assert_eq!(store.remove_write(1), [2]);
    assert!(!store.is_laid_beneath(&second) && store.pending_on(&second) == 0);
}

/// A write that changes the attributes has the whole store built again.
#[test]
fn what_lies_beneath_stays_when_the_store_is_built_again() {
    let mut attrs = attrs();
    let mut store = holding(&attrs, [(1, whole(1, "me"))]);
    let (before, second) = (held(&store), Eid::of(&note(2)));
    store.begin_write(1);
    lay(&mut store, &attrs, 2, &whole(2, "you"));
    store.transact_in_place(&mut attrs, &steps(json!([["add-triple", note(2), "notes/owner", "me"]])));
    store.begin_write(2);
    store.transact_in_place(&mut attrs, &steps(json!([["delete-attr", "notes/more"]])));
    assert_eq!(mine(&store, &attrs), [1, 2]);
    assert!(store.is_laid_beneath(&second) && store.confirmed(&second).is_none());
    store.drop_pending();
    assert_eq!(held(&store), before);
    assert!(!store.is_laid_beneath(&second));
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Notes 0 to 3 are in the answer, 4 to 8 are known from elsewhere, and of 9
/// to 11 nobody knows anything.
const ANSWERED: usize = 4;
const KNOWN: usize = 9;
const NOTES: usize = 12;

fn some_write(rng: &mut Rng) -> Vec<serde_json::Value> {
    let some_step = |rng: &mut Rng, steps: &mut Vec<serde_json::Value>| {
        let n = rng.below(NOTES);
        let id = note(n);
        let (tag, owner) = (["red", "blue"][rng.below(2)], ["me", "you"][rng.below(2)]);
        match rng.below(8) {
            0 => steps.push(json!(["delete-entity", id, "notes"])),
            1 => steps.push(json!(["delete-entity", id])),
            2 => steps.push(json!(["retract-triple", id, "notes/tags", tag])),
            3 => steps.push(json!(["retract-triple", id, "notes/board", format!("board {}", n % 2)])),
            4 => steps.push(json!(["deep-merge-triple", id, "notes/more", {"title": {"size": rng.below(9)}}])),
            5 => steps.push(json!(["add-triple", id, "notes/id", id])),
            6 => steps.push(json!(["add-triple", id, "notes/tags", "green"])),
            _ => {}
        }
        steps.push(json!(["add-triple", id, "notes/owner", owner]));
    };
    let mut steps = Vec::new();
    for _ in 0..1 + rng.below(3) {
        some_step(rng, &mut steps);
    }
    steps
}

/// The notes a write names, in its order.
fn named(write: &[serde_json::Value]) -> Vec<usize> {
    write.iter().map(|step| step[1].as_str().expect("an id")[24..].parse().expect("a place")).collect()
}

/// Whatever is written, and whichever write leaves first, a store with facts
/// laid beneath its writes holds what one holds whose answer had them.
#[test]
fn beneath_a_write_is_as_good_as_in_the_answer() {
    let attrs = attrs();
    for seed in 1..=300u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let writes: Vec<Vec<serde_json::Value>> = (0..6).map(|_| some_write(&mut rng)).collect();
        let put_on = |store: &mut CompactStore, on: &[u64], lays: bool| {
            for key in on {
                let write = &writes[*key as usize];
                store.begin_write(*key);
                for (at, n) in named(write).into_iter().enumerate().filter(|_| lays) {
                    let id = Eid::of(&note(n));
                    if store.confirmed(&id).is_some() || store.is_laid_beneath(&id) {
                        continue;
                    }
                    let is_deleted = write[at][0] == json!("delete-entity");
                    let is_known = !is_deleted && n < KNOWN;
                    lay(store, &attrs, n, &if is_known { whole(n, "you") } else { Vec::new() });
                }
                store.transact_in_place(&mut attrs.clone(), &steps(json!(write)));
            }
        };
        // As if the answer held each that a write names.
        let answered = |on: &[u64]| {
            let named: HashSet<usize> = on.iter().flat_map(|key| named(&writes[*key as usize])).collect();
            let known = (ANSWERED..KNOWN).filter(|n| named.contains(n)).map(|n| (n, whole(n, "you")));
            let mut store = holding(&attrs, (0..ANSWERED).map(|n| (n, whole(n, "me"))).chain(known));
            put_on(&mut store, on, false);
            store
        };

        let mut store = holding(&attrs, (0..ANSWERED).map(|n| (n, whole(n, "me"))));
        let before = held(&store);
        let mut on: Vec<u64> = (0..writes.len() as u64).collect();
        put_on(&mut store, &on, true);
        while !on.is_empty() {
            let as_answered = answered(&on);
            assert_eq!(held(&store), held(&as_answered), "seed {seed}, writes {on:?}");
            assert_eq!(mine(&store, &attrs), mine(&as_answered, &attrs), "seed {seed}, writes {on:?}: my notes");
            let gone = on.remove(rng.below(on.len()));
            let again = store.remove_write(gone);
            put_on(&mut store, &again, true);
            assert_eq!(store.pending_writes().collect::<Vec<_>>(), on, "seed {seed}, without {gone}");
        }
        assert_eq!(held(&store), before, "seed {seed}: and nothing is left of it");
        assert!((0..NOTES).all(|n| !store.is_laid_beneath(&Eid::of(&note(n)))), "seed {seed}");
        assert_eq!(store.pending_entities(), 0);
    }
}
