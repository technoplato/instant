//! Some rows of one question's answer, joined to the answer of another.
//!
//! A long list can be kept without being sent whole again: a small question
//! asks for the rows that changed, and those take their places in what is
//! held of the list. A row is said whole each time, so what is held of it
//! goes when the new word of it comes. What the small question does not
//! speak of stays as it is.

use std::collections::{BTreeSet, HashMap, HashSet};

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactDiff, CompactStore, Eid};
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
    let defs = json!([blob("id", "one"), blob("text", "one"), blob("at", "one"), blob("tags", "many"), board]);
    let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).expect("attributes");
    AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect::<HashMap<_, _>>(), None)
}

fn note(n: usize) -> String {
    format!("7c1e2f6a-0b3d-4e5f-8a9b-{n:012}")
}

fn eid(n: usize) -> Eid {
    Eid::of(&note(n))
}

fn eids(notes: impl IntoIterator<Item = usize>) -> HashSet<Eid> {
    notes.into_iter().map(eid).collect()
}

fn board(n: usize) -> String {
    format!("7c1e2f6a-0b3d-4e5f-8a9b-b{n:011}")
}

/// A note: its place, its text, its tags and the board it hangs on.
#[derive(Clone, Debug, PartialEq)]
struct Note {
    n: usize,
    text: String,
    tags: BTreeSet<&'static str>,
    board: usize,
    /// When the server made its facts. Its clock may give halves.
    made: f64,
}

impl Note {
    fn new(n: usize) -> Note {
        Note { n, text: format!("note {n}"), tags: BTreeSet::from(["red", "blue"]), board: n % 2, made: 1_000.0 + n as f64 }
    }

    fn saying(self, text: &str) -> Note {
        Note { text: text.to_owned(), ..self }
    }

    fn triples(&self) -> Vec<Vec<Value>> {
        let made = match self.made.fract() == 0.0 {
            true => Value::Int(self.made as i64),
            false => Value::from(self.made),
        };
        let fact = |label: &str, value: Value| {
            vec![Value::from(note(self.n)), Value::from(format!("notes/{label}")), value, made.clone()]
        };
        let mut triples = vec![
            fact("id", Value::from(note(self.n))),
            fact("text", Value::from(self.text.clone())),
            fact("at", Value::Int(self.n as i64)),
            fact("board", Value::from(board(self.board))),
        ];
        triples.extend(self.tags.iter().map(|tag| fact("tags", Value::from(*tag))));
        triples
    }
}

fn store(attrs: &AttrsStore, notes: &[Note]) -> CompactStore {
    let triples: Vec<Vec<Value>> = notes.iter().flat_map(Note::triples).collect();
    CompactStore::from_triples(attrs, &triples, None, None)
}

/// An answer that says these notes. It met the attributes in an order of its
/// own: the last fact of the last note came first.
fn answer(attrs: &AttrsStore, notes: &[Note]) -> CompactDiff {
    let mut triples: Vec<Vec<Value>> = notes.iter().flat_map(Note::triples).collect();
    triples.reverse();
    CompactStore::from_triples(attrs, &triples, None, None).whole()
}

fn held(store: &CompactStore) -> Vec<Vec<Value>> {
    let mut held = store.all_triples();
    held.sort();
    held
}

/// The places of the notes a diff says, and of those it takes away.
fn named(diff: &CompactDiff) -> (Vec<usize>, Vec<usize>) {
    let place = |id: &Eid| id.to_text().expect("an id")[24..].parse().expect("its place");
    let mut said: Vec<usize> = diff.upserted.iter().map(|(id, _)| place(id)).collect();
    let mut gone: Vec<usize> = diff.removed.iter().map(place).collect();
    said.sort();
    gone.sort();
    (said, gone)
}

/// The texts of the notes on a board, by their place: read across the link.
fn on_board(store: &CompactStore, attrs: &AttrsStore, n: usize) -> Vec<String> {
    let question = json!({"notes": {"$": {"where": {"board": board(n)}, "order": {"at": "asc"}}}});
    let answer = compact::query(store, &mut attrs.clone(), None, &Value::from_json(&question)).to_json();
    let text = |note: &serde_json::Value| note["text"].as_str().expect("its text").to_owned();
    answer["notes"].as_array().expect("notes").iter().map(text).collect()
}

#[test]
fn a_row_takes_the_place_of_what_was_held_of_it() {
    let attrs = attrs();
    let mut list = store(&attrs, &[Note::new(1), Note::new(2), Note::new(3)]);
    let second = Note { tags: BTreeSet::from(["green"]), board: 1, made: 2_000.0, ..Note::new(2).saying("said anew") };
    let said = answer(&attrs, &[second.clone(), Note::new(4)]);

    let diff = list.join(&attrs, &said, &eids([2, 4]), &eids([3]));
    assert_eq!(named(&diff), (vec![2, 4], vec![3]));
    assert_eq!(held(&list), held(&store(&attrs, &[Note::new(1), second, Note::new(4)])));
    assert_eq!(on_board(&list, &attrs, 0), ["note 4"], "its board does not hold it any more");
    assert_eq!(on_board(&list, &attrs, 1), ["note 1", "said anew"], "and the third is on none");

    // What it was until now goes with it, for whoever keeps a copy.
    assert_eq!(diff.entered().collect::<Vec<_>>(), [&eid(4)]);
    let at = diff.upserted.iter().position(|(id, _)| *id == eid(2)).expect("the second");
    let mut went: Vec<Value> = diff.went(at).map(|fact| fact.v.to_value()).collect();
    went.sort();
    let mut expected = vec![Value::from("note 2"), Value::from("red"), Value::from("blue"), Value::from(board(0))];
    expected.sort();
    assert_eq!(went, expected);
    assert_eq!(diff.left().map(|(id, facts)| (id.clone(), facts.len())).collect::<Vec<_>>(), [(eid(3), 6)]);
}

/// Most of what a question about the newest rows says is held already.
#[test]
fn what_is_held_already_is_not_named() {
    let attrs = attrs();
    let notes: Vec<Note> = (1..=5).map(|n| Note { made: 1_000.5, ..Note::new(n) }).collect();
    let mut list = store(&attrs, &notes);
    let before = held(&list);
    let diff = list.join(&attrs, &answer(&attrs, &notes), &eids(1..=5), &eids([9]));
    assert!(diff.is_empty(), "{:?}", named(&diff));
    assert_eq!(held(&list), before);

    // The same words said at another time are another fact: whether a fact is
    // older than a write is told by its time.
    let later = Note { made: 1_001.5, ..notes[2].clone() };
    let diff = list.join(&attrs, &answer(&attrs, &[notes[1].clone(), later]), &eids([2, 3]), &eids([]));
    assert_eq!(named(&diff), (vec![3], vec![]));
}

#[test]
fn a_row_the_answer_is_silent_about_goes() {
    let attrs = attrs();
    let mut list = store(&attrs, &[Note::new(1), Note::new(2), Note::new(3)]);
    let said = answer(&attrs, &[Note::new(3).saying("beside"), Note::new(4)]);
    // The second was asked for, and the answer does not have it. What the
    // answer says of rows nobody asks to join is no word about the list.
    let diff = list.join(&attrs, &said, &eids([2]), &eids([]));
    assert_eq!(named(&diff), (vec![], vec![2]));
    assert_eq!(held(&list), held(&store(&attrs, &[Note::new(1), Note::new(3)])));
    // One that is to go goes, though the answer says it.
    let diff = list.join(&attrs, &said, &eids([4]), &eids([3]));
    assert_eq!(named(&diff), (vec![4], vec![3]));
}

#[test]
fn an_answer_of_a_store_that_holds_nothing_joins_an_empty_one() {
    let attrs = attrs();
    let mut list = CompactStore::new();
    assert!(list.join(&attrs, &answer(&attrs, &[]), &eids([1]), &eids([2])).is_empty());
    let diff = list.join(&attrs, &answer(&attrs, &[Note::new(1)]), &eids([1]), &eids([]));
    assert_eq!(named(&diff), (vec![1], vec![]));
    assert_eq!(held(&list), held(&store(&attrs, &[Note::new(1)])));
}

/// A small generator, so that a failure is found again by its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % n
    }
}

/// Whatever rows an answer says and whichever of them join, the list holds
/// what one read whole would hold, and a copy kept by the diffs is equal.
#[test]
fn a_joined_list_is_the_list_read_whole() {
    let attrs = attrs();
    for seed in 0..300 {
        let mut random = Random(seed);
        let mut notes: Vec<Option<Note>> = (0..12).map(|n| (random.below(3) > 0).then(|| Note::new(n))).collect();
        let whole = |notes: &[Option<Note>]| notes.iter().flatten().cloned().collect::<Vec<_>>();
        let mut list = store(&attrs, &whole(&notes));
        let mut copy = store(&attrs, &whole(&notes));
        for step in 0..8 {
            // What the server has now, and which rows are joined of it.
            let mut server = notes.clone();
            for (n, note) in server.iter_mut().enumerate() {
                *note = match random.below(6) {
                    0 => None,
                    1 => Some(Note { made: 2_000.0 + step as f64 / 2.0, ..Note::new(n).saying(&format!("step {step}")) }),
                    2 => Some(Note { tags: BTreeSet::from(["blue", "green"]), board: random.below(3), ..Note::new(n) }),
                    _ => note.take(),
                };
            }
            let rows: HashSet<Eid> = (0..12).filter(|_| random.below(2) == 0).map(eid).collect();
            let leaving: HashSet<Eid> = (0..12).filter(|_| random.below(8) == 0).map(eid).collect();
            for n in 0..12 {
                if rows.contains(&eid(n)) {
                    notes[n] = server[n].clone();
                } else if leaving.contains(&eid(n)) {
                    notes[n] = None;
                }
            }

            let before = held(&list);
            let diff = list.join(&attrs, &answer(&attrs, &whole(&server)), &rows, &leaving);
            let expected = store(&attrs, &whole(&notes));
            assert_eq!(held(&list), held(&expected), "seed {seed}, step {step}");
            for n in 0..3 {
                assert_eq!(on_board(&list, &attrs, n), on_board(&expected, &attrs, n), "seed {seed}, step {step}");
            }
            // It names what differs, and no more.
            assert_eq!(diff.is_empty(), before == held(&list), "seed {seed}, step {step}");
            let ids: HashSet<Eid> = diff.upserted.iter().map(|(id, _)| id.clone()).collect();
            let again = copy.join(&attrs, &diff, &ids, &diff.removed.iter().cloned().collect());
            assert_eq!(named(&again), named(&diff), "seed {seed}, step {step}");
            assert_eq!(held(&copy), held(&list), "seed {seed}, step {step}");
        }
    }
}
