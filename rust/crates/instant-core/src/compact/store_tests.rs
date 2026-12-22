//! What a change of one entity costs, counted in triples read
//! ([`crate::probe::triples_read`]).
//!
//! An entity that thousands of others hang from is an ordinary one: a board
//! and its notes. A change of it, and its going, may read each of its
//! triples a few times, never each against each.

use std::collections::HashMap as StdMap;

use super::*;
use crate::{probe, val};

/// Enough to tell each of them a few times from each against each.
const NOTES: usize = 300;

/// The triples of [`a_board_of_notes`].
const IN_ALL: usize = 2 + NOTES + 3 * NOTES + 1;

/// Boards and notes. A board holds its notes by a link with many values, and
/// they go with it. A note names its author.
fn world() -> AttrsStore {
    let attr = |id: &str, etype: &str, label: &str, to: Option<(&str, &str)>, many: bool| InstantDBAttr {
        id: id.into(),
        value_type: if to.is_some() { "ref" } else { "blob" }.into(),
        cardinality: if many { "many" } else { "one" }.into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: to.map(|(to, back)| (format!("r-{id}"), to.into(), back.into())),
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
    };
    let mut notes = attr("board-notes", "boards", "notes", Some(("notes", "board")), true);
    notes.on_delete_reverse = Some("cascade".into());
    let attrs = [
        attr("board-id", "boards", "id", None, false),
        attr("board-title", "boards", "title", None, false),
        notes,
        attr("note-id", "notes", "id", None, false),
        attr("note-text", "notes", "text", None, false),
        attr("note-author", "notes", "author", Some(("people", "notes")), false),
        attr("person-id", "people", "id", None, false),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<StdMap<_, _>>(), None)
}

fn note(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn triple(e: &str, a: &str, v: &str) -> Vec<Value> {
    vec![val!(e), val!(a), val!(v), Value::Int(1)]
}

fn step(op: &str, e: &str, a: &str, v: &str) -> Vec<Value> {
    vec![val!(op), val!(e), val!(a), val!(v)]
}

/// A board with its [`NOTES`], all by one author.
fn a_board_of_notes(attrs: &AttrsStore) -> CompactStore {
    let mut triples = vec![triple("board", "board-id", "board"), triple("board", "board-title", "a board")];
    triples.extend((0..NOTES).map(|n| triple("board", "board-notes", &note(n))));
    for n in 0..NOTES {
        triples.push(triple(&note(n), "note-id", &note(n)));
        triples.push(triple(&note(n), "note-text", "a text"));
        triples.push(triple(&note(n), "note-author", "ann"));
    }
    triples.push(triple("ann", "person-id", "ann"));
    let store = CompactStore::from_triples(attrs, &triples, None, None);
    assert_eq!(store.len(), IN_ALL);
    store
}

/// How many triples are read while `steps` are applied as one write.
fn read_by(store: &mut CompactStore, attrs: &mut AttrsStore, steps: &[Vec<Value>]) -> u64 {
    probe::reset();
    store.transact_in_place(attrs, steps);
    probe::triples_read()
}

#[test]
fn a_change_of_an_entity_reads_each_of_its_triples_a_few_times() {
    let mut attrs = world();
    let mut store = a_board_of_notes(&attrs);
    let most = 8 * NOTES as u64;
    for (what, change) in [
        ("a note linked", step("add-triple", "board", "board-notes", &note(NOTES))),
        ("a new title", step("add-triple", "board", "board-title", "another title")),
        ("a note unlinked", step("retract-triple", "board", "board-notes", &note(7))),
    ] {
        let read = read_by(&mut store, &mut attrs, &[change]);
        assert!(read <= most, "{what}: {read} triples read, for a board of {NOTES} notes");
    }
    assert_eq!(store.links_to(&Eid::of(&note(7))), []);
    assert_eq!(store.links_to(&Eid::of(&note(NOTES))).len(), 1);
}

/// Many changes of one entity in one write cost what each says, and the
/// entity once.
#[test]
fn a_run_of_changes_of_one_entity_reads_its_triples_a_few_times() {
    let mut attrs = world();
    let mut store = a_board_of_notes(&attrs);
    let steps: Vec<Vec<Value>> = (0..NOTES)
        .flat_map(|n| {
            [
                step("add-triple", "board", "board-notes", &note(NOTES + n)),
                step("add-triple", "board", "board-title", &format!("title {n}")),
            ]
        })
        .collect();
    let read = read_by(&mut store, &mut attrs, &steps);
    let most = 8 * (2 * NOTES) as u64 + 40 * steps.len() as u64;
    assert!(read <= most, "{read} triples read, for a board of {NOTES} notes and {} steps", steps.len());
    let board = store.entity(&Eid::of("board")).expect("held");
    assert_eq!(board.len(), 2 + 2 * NOTES);
    assert!(board.windows(2).all(|two| (two[0].a, &two[0].v) < (two[1].a, &two[1].v)), "in order");
}

#[test]
fn an_entity_that_takes_others_with_it_goes_at_the_cost_of_each_once() {
    let mut attrs = world();
    let mut store = a_board_of_notes(&attrs);
    let read = read_by(&mut store, &mut attrs, &[vec![val!("delete-entity"), val!("board"), val!("boards")]]);
    assert!(read <= 8 * IN_ALL as u64, "{read} triples read, for {IN_ALL} in all");
    assert_eq!(store.entity_count(), 1, "only the author is left");
    assert_eq!(store.links_to(&Eid::of("ann")), []);
}

#[test]
fn an_entity_many_point_at_goes_at_the_cost_of_each_once() {
    let mut attrs = world();
    let mut store = a_board_of_notes(&attrs);
    let read = read_by(&mut store, &mut attrs, &[vec![val!("delete-entity"), val!("ann"), val!("people")]]);
    assert!(read <= 8 * IN_ALL as u64, "{read} triples read, for {IN_ALL} in all");
    assert_eq!(store.entity_count(), 1 + NOTES);
    assert_eq!(store.entity(&Eid::of(&note(3))).expect("held").len(), 2, "its author is gone");
}

/// A board and its notes as a nested query's answer brings them: the board in
/// its own node, and again beside each note it holds, notes the last to the
/// first.
fn a_nested_answer(notes: usize) -> Vec<Vec<Value>> {
    let mut triples = vec![triple("board", "board-id", "board"), triple("board", "board-title", "a board")];
    for n in (0..notes).rev() {
        triples.push(triple("board", "board-notes", &note(n)));
        triples.push(triple(&note(n), "note-id", &note(n)));
        triples.push(triple(&note(n), "note-text", "a text"));
    }
    triples
}

/// The first answer, the same one restated, and one with a note more: each is
/// taken in at the cost of its triples.
#[test]
fn an_entity_named_beside_each_of_its_children_is_put_together_once() {
    let attrs = world();
    let mut store = CompactStore::new();
    let mut taken_in = |what: &str, answer: Vec<Vec<Value>>| {
        probe::reset();
        let stats = store.apply_result(&attrs, &answer);
        let read = probe::triples_read();
        assert!(read <= 16 * answer.len() as u64, "{what}: {read} triples read, for an answer of {}", answer.len());
        assert_eq!(store.len(), answer.len());
        assert_eq!(store.links_to(&Eid::of(&note(3))).len(), 1);
        (stats.entities_added, stats.entities_changed, stats.entities_unchanged)
    };
    assert_eq!(taken_in("first", a_nested_answer(NOTES)), (1 + NOTES, 0, 0));
    assert_eq!(taken_in("restated", a_nested_answer(NOTES)), (0, 0, 1 + NOTES));
    assert_eq!(taken_in("a note more", a_nested_answer(NOTES + 1)), (1, 1, NOTES));
}

/// An entity of many triples that the server restates as it is held has not
/// changed: nobody is told of it, and nothing is written again.
#[test]
fn an_entity_of_many_triples_restated_as_held_has_not_changed() {
    let attrs = world();
    let mut store = a_board_of_notes(&attrs);
    let mut again = store.all_triples();
    again.reverse();
    again.sort_by_key(|triple| triple[0].as_str().map(str::to_string));
    probe::reset();
    let (stats, diff) = store.apply_result_with_diff(&attrs, &again);
    assert!(!stats.changed(), "{stats:?}");
    assert!(diff.is_empty(), "{} named as changed", diff.len());
    let read = probe::triples_read();
    assert!(read <= 16 * IN_ALL as u64, "{read} triples read, for {IN_ALL} in all");
}

/// The triples of an entity as `(attribute, value, time)`.
fn held(store: &CompactStore, id: &str) -> Vec<(String, String, Option<i64>)> {
    let said = |datom: &Datom| {
        let value = datom.v.to_value();
        let value = value.as_str().map_or_else(|| value.to_string(), str::to_string);
        (store.attr_id(datom.a).to_string(), value, datom.time())
    };
    let mut held: Vec<_> = store.entity(&Eid::of(id)).into_iter().flat_map(|datoms| datoms.iter().map(said)).collect();
    held.sort();
    held
}

fn said(attr: &str, value: &str, time: i64) -> (String, String, Option<i64>) {
    (attr.to_string(), value.to_string(), Some(time))
}

/// A write that is applied again later, or a part of it at a time, makes the
/// same triples each time, their times too.
#[test]
fn what_a_step_makes_has_the_time_its_caller_gives_it() {
    let mut attrs = world();
    let steps = [
        step("add-triple", "a", "note-id", "a"),
        step("add-triple", "a", "note-text", "one"),
        step("deep-merge-triple", "a", "note-text", "two"),
        step("add-triple", "a", "note-author", "ann"),
        step("add-triple", "a", "note-text", "three"),
    ];
    let at = |times: [i64; 5]| -> Vec<MadeAt<'_>> {
        steps.iter().zip(times).map(|(step, time)| MadeAt { step, time }).collect()
    };
    // Two writes, together and one after the other.
    let mut together = CompactStore::new();
    together.transact_in_place(&mut attrs, &at([10, 10, 10, 20, 20]));
    let mut apart = CompactStore::new();
    apart.transact_in_place(&mut attrs, &at([10, 10, 10, 20, 20])[..3]);
    apart.transact_in_place(&mut attrs, &at([10, 10, 10, 20, 20])[3..]);
    let expected = [said("note-author", "ann", 20), said("note-id", "a", 10), said("note-text", "three", 20)];
    assert_eq!(held(&together, "a"), expected);
    assert_eq!(held(&apart, "a"), expected);

    // What is said as it is held keeps the time it has.
    together.transact_in_place(&mut attrs, &at([30; 5])[..1]);
    together.transact_in_place(&mut attrs, &at([30; 5])[3..]);
    assert_eq!(held(&together, "a"), expected);
}

/// A caller that applies the steps of one entity at a time, and knows itself
/// what a delete takes with it.
#[test]
fn entities_that_stand_apart_come_and_go_alone() {
    let mut attrs = world();
    let mut store = CompactStore::apart();
    let mut steps: Vec<Vec<Value>> = vec![step("add-triple", "board", "board-id", "board")];
    steps.extend((0..NOTES).map(|n| step("add-triple", "board", "board-notes", &note(n))));
    steps.push(step("add-triple", &note(1), "note-id", &note(1)));
    store.transact_in_place(&mut attrs, &steps);
    assert_eq!(store.links_to(&Eid::of(&note(1))), [], "who links to whom is not kept");

    // In and out at the cost of its triples.
    probe::reset();
    let board = store.let_go(&Eid::of("board")).expect("held");
    assert_eq!(board.len(), 1 + NOTES);
    assert_eq!((store.entity_count(), store.len()), (1, 1));
    assert_eq!(probe::triples_read(), 0);

    // The delete of a board leaves the note it owned, and that of the note
    // the board's link to it.
    store.transact_in_place(&mut attrs, &steps);
    store.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!(note(1)), val!("notes")]]);
    assert_eq!(store.entity(&Eid::of("board")).map(|board| board.len()), Some(1 + NOTES));
    store.transact_in_place(&mut attrs, &steps);
    store.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!("board"), val!("boards")]]);
    assert!(store.entity(&Eid::of("board")).is_none());
    assert!(store.entity(&Eid::of(&note(1))).is_some());
}
