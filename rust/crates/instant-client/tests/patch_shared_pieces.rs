//! What changed between two answers of one kept query is the same whether
//! or not the rows the two share are skipped.
//!
//! An answer kept in step holds its rows in pieces, and the next answer
//! shares every piece no change touched. `diff_rows` does not read the rows
//! of a piece both answers share. Here each pair of answers is also copied
//! row by row into lists that share nothing, so that every row is read, and
//! the two differences are held equal after every one of hundreds of random
//! changes. The difference is also applied to the ids a subscriber holds,
//! which must then be the new answer's ids.

use std::collections::{HashMap, HashSet};

use instant_client::patch::{diff_rows, RowsChange};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::query::{Child, Row};
use instant_core::compact::{CompactStore, IncrementalQuery, Rows, Snapshot, TriplesDelta};
use instant_core::val;
use instant_core::value::Value;

fn attr(id: &str, etype: &str, label: &str, value_type: &str) -> InstantDBAttr {
    InstantDBAttr {
        id: id.into(),
        value_type: value_type.into(),
        cardinality: "one".into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: None,
        unique: label == "id",
        index: label == "id" || label == "seq",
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

/// Lines, each said by one of a few speakers.
fn world() -> AttrsStore {
    let mut seq = attr("a-line-seq", "lines", "seq", "blob");
    seq.checked_data_type = Some("number".into());
    let mut author = attr("a-line-author", "lines", "author", "ref");
    author.reverse_identity = Some(("r-a-line-author".into(), "speakers".into(), "lines".into()));
    let attrs = vec![
        attr("a-line-id", "lines", "id", "blob"),
        seq,
        attr("a-line-text", "lines", "text", "blob"),
        author,
        attr("a-speaker-id", "speakers", "id", "blob"),
        attr("a-speaker-name", "speakers", "name", "blob"),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

/// xorshift64: the same steps on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

const SPEAKERS: usize = 4;
const LINES: usize = 400;
const SPAN: usize = 40_000;

fn line(i: usize) -> String {
    format!("00000000-0000-4000-8000-{i:012x}")
}

fn speaker(i: usize) -> String {
    format!("11111111-0000-4000-8000-{i:012x}")
}

/// The lines there are, and the clock of the triples written.
struct Model {
    lines: Vec<usize>,
    next_line: usize,
    time: i64,
}

impl Model {
    fn tick(&mut self) -> i64 {
        self.time += 1;
        self.time
    }

    fn new_line(&mut self, rng: &mut Rng, added: &mut Vec<Vec<Value>>) -> usize {
        let number = self.next_line;
        self.next_line += 1;
        let (id, t) = (line(number), self.tick());
        let said_by = speaker(rng.below(SPEAKERS));
        added.push(vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)]);
        added.push(vec![val!(id.as_str()), val!("a-line-seq"), Value::Int(rng.below(SPAN) as i64), Value::Int(t)]);
        added.push(vec![val!(id.as_str()), val!("a-line-text"), val!("said once"), Value::Int(t)]);
        added.push(vec![val!(id.as_str()), val!("a-line-author"), val!(said_by.as_str()), Value::Int(t)]);
        self.lines.push(number);
        number
    }

    /// One change, made of `ops` single changes, each to a line of its own.
    fn change(&mut self, rng: &mut Rng, ops: usize) -> TriplesDelta {
        let mut added = Vec::new();
        let mut removed_entities = Vec::new();
        let mut touched: HashSet<usize> = HashSet::new();
        let mut named: HashSet<usize> = HashSet::new();
        for _ in 0..ops {
            let t = self.tick();
            let kind = rng.below(10);
            if kind < 2 || self.lines.len() < 200 {
                let number = self.new_line(rng, &mut added);
                touched.insert(number);
                continue;
            }
            let at = rng.below(self.lines.len());
            let number = self.lines[at];
            if !touched.insert(number) {
                continue;
            }
            let id = line(number);
            match kind {
                // Taken away.
                2 | 3 => {
                    self.lines.swap_remove(at);
                    removed_entities.push(val!(id.as_str()));
                }
                // Moved in the order.
                4 | 5 => added.push(vec![val!(id.as_str()), val!("a-line-seq"), Value::Int(rng.below(SPAN) as i64), Value::Int(t)]),
                // Said again: it stays where it is.
                6 | 7 => {
                    let text = format!("said again at {t}");
                    added.push(vec![val!(id.as_str()), val!("a-line-text"), val!(text.as_str()), Value::Int(t)]);
                }
                // Given to another speaker.
                8 => {
                    let said_by = speaker(rng.below(SPEAKERS));
                    added.push(vec![val!(id.as_str()), val!("a-line-author"), val!(said_by.as_str()), Value::Int(t)]);
                }
                // Its speaker named again: the line reads differently, and
                // none of its own triples changed.
                _ => {
                    let s = rng.below(SPEAKERS);
                    if !named.insert(s) {
                        continue;
                    }
                    let s = speaker(s);
                    let name = format!("named at {t}");
                    added.push(vec![val!(s.as_str()), val!("a-speaker-name"), val!(name.as_str()), Value::Int(t)]);
                }
            }
        }
        TriplesDelta {
            base_version: self.time,
            added,
            removed_entities,
            ..Default::default()
        }
    }
}

/// The same rows, in lists that share nothing with any other.
fn apart(rows: &Rows) -> Rows {
    Rows {
        shape: rows.shape.clone(),
        rows: rows
            .rows
            .iter()
            .map(|row| Row {
                id: row.id.clone(),
                datoms: row.datoms.clone(),
                children: row
                    .children
                    .iter()
                    .map(|child| Child {
                        label: child.label.clone(),
                        singular: child.singular,
                        holds_one: child.holds_one,
                        rows: apart(&child.rows),
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn ids(rows: &Rows) -> Vec<String> {
    (0..rows.len()).map(|at| rows.id(at).unwrap_or_default()).collect()
}

/// Holds the difference between two answers to the one found with every row
/// read. Says how many rows the two share without reading them.
fn hold(base: &Snapshot, new: &Snapshot, what: &str) -> usize {
    let mut shared = 0;
    assert_eq!(base.data.len(), new.data.len(), "{what}: keys");
    for ((key, was), (_, now)) in base.data.iter().zip(&new.data) {
        let (was_apart, now_apart) = (apart(was), apart(now));
        assert_eq!(was_apart.rows.shared_prefix(&now_apart.rows), 0, "{what}: {key}: copies share nothing");
        assert_eq!(was_apart.rows.shared_suffix(&now_apart.rows), 0, "{what}: {key}: copies share nothing");
        let change = diff_rows(was, now);
        assert_eq!(change, diff_rows(&was_apart, &now_apart), "{what}: {key}: with every row read");
        // Against a copy of one side only: nothing is skipped there either.
        assert_eq!(change, diff_rows(was, &now_apart), "{what}: {key}: against a copy of the new answer");
        assert_eq!((change == RowsChange::Unchanged), (was == now), "{what}: {key}: unchanged is equal");

        // Applied to the ids a subscriber holds, it gives the new ids.
        let now_ids = ids(now);
        let mut held = ids(was);
        let fitted = change.splice(&mut held, now_ids.len(), |at| now_ids[at].clone());
        assert!(fitted, "{what}: {key}: the change fits the rows it was made from");
        assert_eq!(held, now_ids, "{what}: {key}: the ids after the change");
        if let RowsChange::Delta { removed, inserted, updated } = &change {
            for list in [removed, inserted, updated] {
                assert!(list.windows(2).all(|pair| pair[0] < pair[1]), "{what}: {key}: ascending: {list:?}");
            }
        }
        shared += was.rows.shared_prefix(&now.rows).max(was.rows.shared_suffix(&now.rows));
    }
    shared
}

#[test]
fn the_difference_between_two_kept_answers_is_the_same_with_shared_rows_skipped() {
    let attrs = world();
    let queries = [
        val!({"lines": {"$": {"order": {"seq": "asc"}}}}),
        val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 150}}}),
        val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 130}, "author": {}}}),
        val!({"lines": {"$": {"order": {"seq": "asc"}}, "author": {}}, "speakers": {}}),
    ];
    for seed in [0x2545_f491_4f6c_dd1d_u64, 0x0bad_5eed_0dd_ba11] {
        let mut rng = Rng(seed);
        let mut model = Model {
            lines: Vec::new(),
            next_line: 0,
            time: 1_000_000,
        };
        let mut first = Vec::new();
        for s in 0..SPEAKERS {
            let (id, t) = (speaker(s), model.tick());
            first.push(vec![val!(id.as_str()), val!("a-speaker-id"), val!(id.as_str()), Value::Int(t)]);
            first.push(vec![val!(id.as_str()), val!("a-speaker-name"), val!("named once"), Value::Int(t)]);
        }
        for _ in 0..LINES {
            model.new_line(&mut rng, &mut first);
        }

        let mut held: Vec<(CompactStore, IncrementalQuery, Snapshot)> = queries
            .iter()
            .enumerate()
            .map(|(at, q)| {
                let mut store = CompactStore::from_triples(&attrs, &first, Some(true), None);
                let mut kept = IncrementalQuery::new();
                let answer = kept.refresh(&mut store, &mut attrs.clone(), None, q).expect("a first answer");
                assert!(kept.is_kept(), "query {at} is kept in step");
                (store, kept, answer)
            })
            .collect();

        let steps = 240;
        let mut shared_steps = 0;
        for step in 0..steps {
            let ops = if step % 9 == 8 { 2 + rng.below(30) } else { 1 };
            let change = model.change(&mut rng, ops);
            for (at, ((store, kept, last), q)) in held.iter_mut().zip(&queries).enumerate() {
                let what = format!("seed {seed:#x}, step {step}, query {at}");
                store.apply_delta(&attrs, &change);
                let answer = match kept.refresh(store, &mut attrs.clone(), None, q) {
                    Some(answer) => answer,
                    None => kept.answer().expect("a kept answer, again"),
                };
                let shared = hold(last, &answer, &what);
                // An answer held against itself differs nowhere.
                assert_eq!(hold(&answer, &answer.clone(), &what), shared_with_itself(&answer), "{what}");
                if at == 0 && shared > 0 {
                    shared_steps += 1;
                }
                *last = answer;
            }
        }
        // The long list is in several pieces, and one change touches one or
        // two of them: most steps share rows.
        assert!(
            shared_steps * 10 >= steps * 7,
            "seed {seed:#x}: rows were shared after {shared_steps} of {steps} changes"
        );
    }
}

/// What [`hold`] counts for an answer against its own clone: every list
/// shared whole.
fn shared_with_itself(answer: &Snapshot) -> usize {
    answer
        .data
        .iter()
        .map(|(_, rows)| rows.rows.shared_prefix(&rows.rows).max(rows.rows.shared_suffix(&rows.rows)))
        .sum()
}
