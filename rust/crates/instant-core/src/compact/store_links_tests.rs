//! The index of who points at whom, kept in step with a row that changes:
//! that it stays right, and what it costs.
//!
//! A row that holds one link for each of its lines is changed again and
//! again while its lines arrive. Each change replaces the row, and the index
//! is told what the row was and what it is. Telling it must cost by the
//! links, one comparison each, and not by the links times the row's triples:
//! at 600 links the second is 360,000 comparisons for a change that moves no
//! link at all.
//!
//! The cost is counted in comparisons (`probe::link_compares`), so the same
//! test reads the same number on every machine.

use std::collections::{BTreeMap, HashMap};

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::compact::{AttrSym, CompactStore, Eid};
use crate::probe;
use crate::value::Value;

fn attr(id: &str, etype: &str, label: &str, value_type: &str, cardinality: &str) -> InstantDBAttr {
    InstantDBAttr {
        id: id.into(),
        value_type: value_type.into(),
        cardinality: cardinality.into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: None,
        unique: label == "id",
        index: label == "id",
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
    }
}

/// Recordings, each holding a link to every one of its lines and one to its
/// owner, and a count that changes while it records.
fn world() -> AttrsStore {
    let mut lines = attr("a-rec-lines", "recordings", "lines", "ref", "many");
    lines.reverse_identity = Some(("r-a-rec-lines".into(), "lines".into(), "recording".into()));
    let mut owner = attr("a-rec-owner", "recordings", "owner", "ref", "one");
    owner.reverse_identity = Some(("r-a-rec-owner".into(), "people".into(), "recordings".into()));
    let attrs = vec![
        attr("a-rec-id", "recordings", "id", "blob", "one"),
        attr("a-rec-words", "recordings", "words", "blob", "one"),
        attr("a-rec-title", "recordings", "title", "blob", "one"),
        lines,
        owner,
        attr("a-line-id", "lines", "id", "blob", "one"),
        attr("a-person-id", "people", "id", "blob", "one"),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

fn recording(i: usize) -> String {
    format!("aaaaaaaa-0000-4000-8000-{i:012x}")
}

fn line(i: usize) -> String {
    format!("bbbbbbbb-0000-4000-8000-{i:012x}")
}

fn person(i: usize) -> String {
    format!("cccccccc-0000-4000-8000-{i:012x}")
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

fn add(e: &str, a: &str, v: Value) -> Vec<Value> {
    vec![text("add-triple"), text(e), text(a), v]
}

fn retract(e: &str, a: &str, v: Value) -> Vec<Value> {
    vec![text("retract-triple"), text(e), text(a), v]
}

/// A recording with its id, a title, a count and `links` lines.
fn a_recording_with(store: &mut CompactStore, attrs: &mut AttrsStore, links: usize) -> String {
    let rec = recording(1);
    let mut steps = vec![
        add(&rec, "a-rec-id", text(&rec)),
        add(&rec, "a-rec-title", text("a morning's recording")),
        add(&rec, "a-rec-words", Value::Int(0)),
    ];
    for i in 0..links {
        steps.push(add(&rec, "a-rec-lines", text(&line(i))));
    }
    store.transact_in_place(attrs, &steps);
    rec
}

const LINKS: usize = 600;

/// Twice the links: one comparison a link is what the walk needs, and the
/// allowance is two so the test holds the shape and not the last instruction.
fn allowance(links: usize) -> u64 {
    2 * links as u64 + 8
}

#[test]
fn a_change_to_a_field_that_is_no_link_compares_each_link_at_most_twice() {
    let mut attrs = world();
    let mut store = CompactStore::new();
    let rec = a_recording_with(&mut store, &mut attrs, LINKS);

    probe::reset();
    store.transact_in_place(&mut attrs, &[add(&rec, "a-rec-words", Value::Int(7))]);
    let compares = probe::link_compares();

    assert!(
        compares <= allowance(LINKS),
        "a change to the count of a recording with {LINKS} lines compared links {compares} times; \
         at most {} is one walk of them",
        allowance(LINKS)
    );
    assert_eq!(store.links_to(&Eid::of(&line(17))).len(), 1, "no link moved");
}

#[test]
fn a_link_added_to_a_row_of_many_costs_by_its_links_and_not_by_their_square() {
    let mut attrs = world();
    let mut store = CompactStore::new();
    let rec = a_recording_with(&mut store, &mut attrs, LINKS);

    probe::reset();
    store.transact_in_place(&mut attrs, &[add(&rec, "a-rec-lines", text(&line(LINKS)))]);
    let compares = probe::link_compares();

    assert!(
        compares <= allowance(LINKS + 1),
        "one more line under a recording with {LINKS} lines compared links {compares} times; at most {}",
        allowance(LINKS + 1)
    );
    assert_eq!(store.links_to(&Eid::of(&line(LINKS))).len(), 1, "the new line is pointed at");
    assert_eq!(store.links_to(&Eid::of(&line(0))).len(), 1, "and the first still is");
}

#[test]
fn a_link_taken_from_a_row_of_many_costs_by_its_links_and_not_by_their_square() {
    let mut attrs = world();
    let mut store = CompactStore::new();
    let rec = a_recording_with(&mut store, &mut attrs, LINKS);

    probe::reset();
    store.transact_in_place(&mut attrs, &[retract(&rec, "a-rec-lines", text(&line(300)))]);
    let compares = probe::link_compares();

    assert!(
        compares <= allowance(LINKS),
        "one line taken from a recording with {LINKS} lines compared links {compares} times; at most {}",
        allowance(LINKS)
    );
    assert!(store.links_to(&Eid::of(&line(300))).is_empty(), "the line taken is pointed at by nothing");
    assert_eq!(store.links_to(&Eid::of(&line(299))).len(), 1);
    assert_eq!(store.links_to(&Eid::of(&line(301))).len(), 1);
}

/// Who points at each entity, read from the rows themselves.
fn pointed_at(store: &CompactStore) -> BTreeMap<String, Vec<(AttrSym, String)>> {
    let mut by_target: BTreeMap<String, Vec<(AttrSym, String)>> = BTreeMap::new();
    for (id, datoms) in store.entities() {
        for datom in datoms.iter().filter(|d| store.attr_is_link(d.a)) {
            let target = datom.v.to_eid().to_text().expect("a link names an entity by text");
            let holder = id.to_text().expect("an id is text");
            by_target.entry(target).or_default().push((datom.a, holder));
        }
    }
    for holders in by_target.values_mut() {
        holders.sort();
    }
    by_target
}

/// Held: the index says of every entity that could be pointed at exactly
/// what the rows say.
fn the_index_is_the_rows(store: &CompactStore, targets: &[String], after: &str) {
    let rows = pointed_at(store);
    for target in targets {
        let mut indexed: Vec<(AttrSym, String)> = store
            .links_to(&Eid::of(target))
            .iter()
            .map(|(a, holder)| (*a, holder.to_text().expect("an id is text")))
            .collect();
        indexed.sort();
        let stated = rows.get(target).cloned().unwrap_or_default();
        assert_eq!(indexed, stated, "who points at {target}, after {after}");
    }
}

/// A small generator of the same numbers on every run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % sides
    }
}

#[test]
fn the_index_follows_links_that_come_and_go_over_random_changes() {
    const RECORDINGS: usize = 6;
    const LINES: usize = 40;
    const PEOPLE: usize = 4;
    let targets: Vec<String> = (0..LINES).map(line).chain((0..PEOPLE).map(person)).collect();

    for seed in [3u64, 11, 2026] {
        let mut dice = Dice(seed);
        let mut attrs = world();
        let mut store = CompactStore::new();
        for step in 0..900 {
            let rec = recording(dice.roll(RECORDINGS));
            let what = match dice.roll(10) {
                // A line comes under a recording: several in one write, as a
                // row written with many fields is.
                0..=2 => {
                    let mut steps = vec![add(&rec, "a-rec-id", text(&rec))];
                    for _ in 0..1 + dice.roll(4) {
                        steps.push(add(&rec, "a-rec-lines", text(&line(dice.roll(LINES)))));
                    }
                    store.transact_in_place(&mut attrs, &steps);
                    "lines added"
                }
                // A line goes.
                3..=4 => {
                    let gone = line(dice.roll(LINES));
                    store.transact_in_place(&mut attrs, &[retract(&rec, "a-rec-lines", text(&gone))]);
                    "a line retracted"
                }
                // The owner is set: one value, so the link moves.
                5 => {
                    let owner = person(dice.roll(PEOPLE));
                    store.transact_in_place(&mut attrs, &[add(&rec, "a-rec-owner", text(&owner))]);
                    "the owner set"
                }
                // A field that is no link changes.
                6..=7 => {
                    let words = Value::Int(dice.roll(1000) as i64);
                    store.transact_in_place(&mut attrs, &[add(&rec, "a-rec-words", words)]);
                    "the count changed"
                }
                // A recording goes whole, or a line does and its links with it.
                8 => {
                    let gone = if dice.roll(2) == 0 { rec.clone() } else { line(dice.roll(LINES)) };
                    store.transact_in_place(&mut attrs, &[vec![text("delete-entity"), text(&gone)]]);
                    "an entity deleted"
                }
                // A pending write is put on and taken off again: every row it
                // touched is put back, and the index with it.
                _ => {
                    store.begin_pending();
                    let owner = person(dice.roll(PEOPLE));
                    let steps = vec![
                        add(&rec, "a-rec-id", text(&rec)),
                        add(&rec, "a-rec-owner", text(&owner)),
                        add(&rec, "a-rec-lines", text(&line(dice.roll(LINES)))),
                        retract(&rec, "a-rec-lines", text(&line(dice.roll(LINES)))),
                    ];
                    store.transact_in_place(&mut attrs, &steps);
                    the_index_is_the_rows(&store, &targets, &format!("seed {seed} step {step}: a pending write on"));
                    store.drop_pending();
                    "a pending write taken off"
                }
            };
            the_index_is_the_rows(&store, &targets, &format!("seed {seed} step {step}: {what}"));
        }
    }
}
