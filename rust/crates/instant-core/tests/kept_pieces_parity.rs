//! A kept answer of hundreds of rows, held against the same query run whole
//! after every one of thousands of random changes.
//!
//! An answer kept in step holds its rows in pieces of at most 128, shared
//! with the answers it gives out. `compact_store_parity.rs` and
//! `kept_links_parity.rs` hold answers of about twenty rows: one piece,
//! never cut and never joined. Here the lists are long enough to lie in
//! several pieces, and the changes are aimed at them: rows piled into one
//! stretch of the order until its piece is cut in two, a stretch emptied
//! until its pieces join, rows moved from one end to the other, limits that
//! end inside a piece and across two, parents that enter and leave the rows
//! shown with hundreds of nested rows, and bursts from two changes to half
//! the list.
//!
//! Held, after every change: the kept answer is the query run whole, row
//! for row and as JSON; a list reads the same by position as in order; and
//! every row two answers say they share is the same row.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore, IncrementalQuery, TriplesDelta};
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

/// Lines, each said by one of a few speakers, or by none.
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

const SPEAKERS: usize = 6;
const LINES: usize = 260;
/// The order values lines begin with run from 0 to this.
const SPAN: i64 = 18_000;

fn line(i: usize) -> String {
    match i % 3 {
        0 => format!("00000000-0000-4000-8000-{i:012x}"),
        1 => format!("line-{i}"),
        _ => format!("a line id of more than twenty-two bytes, number {i}"),
    }
}

fn speaker(i: usize) -> String {
    format!("11111111-0000-4000-8000-{i:012x}")
}

fn names(rng: &mut Rng) -> Value {
    match rng.below(5) {
        0 => val!("ada"),
        1 => val!("grace, a name of more than twenty-two bytes"),
        2 => val!("linus"),
        3 => Value::Null,
        _ => val!("barbara"),
    }
}

/// What the test knows of the rows that exist.
struct Model {
    /// (line number, order value) of each line there is.
    lines: Vec<(usize, i64)>,
    next_line: usize,
    there: [bool; SPEAKERS],
    time: i64,
}

impl Model {
    fn tick(&mut self) -> i64 {
        self.time += 1;
        self.time
    }

    fn new_line(&mut self, rng: &mut Rng, seq: i64, added: &mut Vec<Vec<Value>>) -> usize {
        let number = self.next_line;
        self.next_line += 1;
        let (id, t) = (line(number), self.tick());
        added.push(vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)]);
        added.push(vec![val!(id.as_str()), val!("a-line-seq"), Value::Int(seq), Value::Int(t)]);
        added.push(vec![val!(id.as_str()), val!("a-line-text"), val!("a line of more than twenty-two bytes"), Value::Int(t)]);
        // One line in six has no speaker; one names a speaker that may be gone.
        if rng.below(6) != 0 {
            let said_by = speaker(rng.below(SPEAKERS));
            added.push(vec![val!(id.as_str()), val!("a-line-author"), val!(said_by.as_str()), Value::Int(t)]);
        }
        self.lines.push((number, seq));
        number
    }

    fn first(rng: &mut Rng) -> (Model, Vec<Vec<Value>>) {
        let mut model = Model {
            lines: Vec::new(),
            next_line: 0,
            there: [true; SPEAKERS],
            time: 1_000_000,
        };
        let mut triples = Vec::new();
        for s in 0..SPEAKERS {
            let (id, t) = (speaker(s), model.tick());
            triples.push(vec![val!(id.as_str()), val!("a-speaker-id"), val!(id.as_str()), Value::Int(t)]);
            triples.push(vec![val!(id.as_str()), val!("a-speaker-name"), names(rng), Value::Int(t)]);
        }
        for i in 0..LINES {
            // Mostly apart, now and then the same order value as a neighbor.
            let seq = (i as i64) * (SPAN / LINES as i64) + if rng.below(8) == 0 { 0 } else { rng.below(40) as i64 };
            model.new_line(rng, seq, &mut triples);
        }
        (model, triples)
    }

    /// An order value: in `stretch` if one is named, anywhere otherwise.
    fn some_seq(rng: &mut Rng, stretch: Option<(i64, i64)>) -> i64 {
        match stretch {
            Some((from, to)) => from + rng.below((to - from) as usize) as i64,
            None => rng.below(SPAN as usize + 2_000) as i64 - 1_000,
        }
    }

    /// One change, made of `ops` single changes to rows no other of them touches.
    ///
    /// `pile`: a stretch of the order new and moved lines go to. `clear`: a
    /// stretch lines are taken from.
    fn change(&mut self, rng: &mut Rng, ops: usize, pile: Option<(i64, i64)>, clear: Option<(i64, i64)>) -> TriplesDelta {
        let mut added = Vec::new();
        let mut removed_entities = Vec::new();
        let mut touched_lines: HashSet<usize> = HashSet::new();
        let mut touched_speakers: HashSet<usize> = HashSet::new();
        for _ in 0..ops {
            // A line there is, not yet touched by this change: one in the
            // stretch being cleared, if there is one.
            // `only_there`: none at all when that stretch has none left.
            let pick = |model: &Model, rng: &mut Rng, touched: &HashSet<usize>, only_there: bool| -> Option<usize> {
                if model.lines.is_empty() {
                    return None;
                }
                for _ in 0..12 {
                    let at = rng.below(model.lines.len());
                    let (number, seq) = model.lines[at];
                    let wanted = clear.is_none_or(|(from, to)| (from..to).contains(&seq));
                    if wanted && !touched.contains(&number) {
                        return Some(at);
                    }
                }
                if only_there && clear.is_some() {
                    return None;
                }
                (0..model.lines.len()).find(|at| !touched.contains(&model.lines[*at].0))
            };
            let kind = match (pile, clear) {
                (Some(_), _) => [0, 0, 0, 0, 2, 2, 3, 4, 5, 6][rng.below(10)],
                (_, Some(_)) => [1, 1, 1, 1, 1, 2, 3, 4, 5, 0][rng.below(10)],
                _ => [0, 0, 1, 1, 2, 2, 2, 3, 3, 4, 4, 5, 6, 7][rng.below(14)],
            };
            let t = self.tick();
            match kind {
                // A new line.
                0 => {
                    let seq = Self::some_seq(rng, pile);
                    let number = self.new_line(rng, seq, &mut added);
                    touched_lines.insert(number);
                }
                // A line taken away.
                1 => {
                    let Some(at) = pick(self, rng, &touched_lines, true) else { continue };
                    let (number, _) = self.lines.swap_remove(at);
                    touched_lines.insert(number);
                    removed_entities.push(val!(line(number).as_str()));
                }
                // A line moved in the order.
                2 => {
                    let Some(at) = pick(self, rng, &touched_lines, false) else { continue };
                    let seq = Self::some_seq(rng, pile);
                    let number = self.lines[at].0;
                    self.lines[at].1 = seq;
                    touched_lines.insert(number);
                    added.push(vec![val!(line(number).as_str()), val!("a-line-seq"), Value::Int(seq), Value::Int(t)]);
                }
                // A line said again: it stays where it is.
                3 => {
                    let Some(at) = pick(self, rng, &touched_lines, false) else { continue };
                    let number = self.lines[at].0;
                    touched_lines.insert(number);
                    let text = format!("a line said again, of more than twenty-two bytes, at {t}");
                    added.push(vec![val!(line(number).as_str()), val!("a-line-text"), val!(text.as_str()), Value::Int(t)]);
                }
                // A line given to another speaker, who may be gone.
                4 => {
                    let Some(at) = pick(self, rng, &touched_lines, false) else { continue };
                    let number = self.lines[at].0;
                    touched_lines.insert(number);
                    let said_by = speaker(rng.below(SPEAKERS));
                    added.push(vec![val!(line(number).as_str()), val!("a-line-author"), val!(said_by.as_str()), Value::Int(t)]);
                }
                // A speaker named again: it moves among the speakers.
                5 => {
                    let s = rng.below(SPEAKERS);
                    if !self.there[s] || !touched_speakers.insert(s) {
                        continue;
                    }
                    added.push(vec![val!(speaker(s).as_str()), val!("a-speaker-name"), names(rng), Value::Int(t)]);
                }
                // A speaker taken away: the lines that name it name nobody there.
                6 => {
                    let s = rng.below(SPEAKERS);
                    if !self.there[s] || !touched_speakers.insert(s) {
                        continue;
                    }
                    self.there[s] = false;
                    removed_entities.push(val!(speaker(s).as_str()));
                }
                // A speaker that was gone, there again.
                _ => {
                    let Some(s) = (0..SPEAKERS).find(|s| !self.there[*s] && !touched_speakers.contains(s)) else {
                        continue;
                    };
                    touched_speakers.insert(s);
                    self.there[s] = true;
                    let id = speaker(s);
                    added.push(vec![val!(id.as_str()), val!("a-speaker-id"), val!(id.as_str()), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-speaker-name"), names(rng), Value::Int(t)]);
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

fn queries() -> Vec<(&'static str, Value)> {
    vec![
        ("every line in order", val!({"lines": {"$": {"order": {"seq": "asc"}}}})),
        ("the last 150 lines", val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 150}}})),
        ("the first 100 lines made", val!({"lines": {"$": {"limit": 100}}})),
        ("every line with its speaker", val!({"lines": {"$": {"order": {"seq": "asc"}}, "author": {}}})),
        (
            "the last 7 lines with their speaker",
            val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 7}, "author": {}}}),
        ),
        (
            "the last 130 lines with their speaker",
            val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 130}, "author": {}}}),
        ),
        (
            "each speaker with its last 3 lines",
            val!({"speakers": {"lines": {"$": {"order": {"seq": "desc"}, "limit": 3}}}}),
        ),
        (
            "the first 2 speakers by name with every line of theirs",
            val!({"speakers": {"$": {"order": {"name": "asc"}, "limit": 2}, "lines": {"$": {"order": {"seq": "asc"}}}}}),
        ),
        (
            "lines and speakers",
            val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 40}}, "speakers": {"lines": {}}}),
        ),
    ]
}

/// One query's store and its kept answer.
struct Held {
    name: &'static str,
    q: Value,
    store: CompactStore,
    kept: IncrementalQuery,
    /// The answer a subscriber holds: the last one given.
    last: compact::Snapshot,
}

impl Held {
    /// Follows a change and holds the answer to the query run whole.
    /// `holding`: the subscriber still holds the last answer while the next
    /// is made, so the two share rows; otherwise it has let it go.
    /// `as_json`: the two are also held equal as the JSON a subscriber reads.
    fn follow(&mut self, attrs: &AttrsStore, change: &TriplesDelta, holding: bool, as_json: bool, what: &str) {
        self.store.apply_delta(attrs, change);
        let base = holding.then(|| self.last.clone());
        if !holding {
            self.last = compact::Snapshot::default();
        }
        let answer = self.kept.refresh(&mut self.store, &mut attrs.clone(), None, &self.q);
        assert!(self.kept.is_kept(), "{}: {what}: still kept in step", self.name);
        let got = match answer {
            Some(answer) => answer,
            None => self.kept.answer().expect("a kept answer, again"),
        };
        let want = compact::query(&self.store, &mut attrs.clone(), None, &self.q);
        assert_same(&got, &want, self.name, what, as_json);
        if let Some(base) = &base {
            assert_shares_only_the_same_rows(base, &got, self.name, what);
        }
        self.last = got;
    }
}

fn ids(rows: &compact::Rows) -> Vec<String> {
    (0..rows.len()).map(|at| rows.id(at).unwrap_or_default()).collect()
}

fn assert_same(got: &compact::Snapshot, want: &compact::Snapshot, name: &str, what: &str, as_json: bool) {
    assert_eq!(got.data.len(), want.data.len(), "{name}: {what}: keys");
    for ((got_key, got_rows), (want_key, want_rows)) in got.data.iter().zip(&want.data) {
        assert_eq!(got_key, want_key, "{name}: {what}");
        assert_eq!(ids(got_rows), ids(want_rows), "{name}: {what}: the rows of {got_key}, in order");
        // A list reads the same by position as in order.
        assert_eq!(got_rows.rows.len(), got_rows.rows.iter().count(), "{name}: {what}: len");
        for (at, row) in got_rows.rows.iter().enumerate() {
            assert!(
                got_rows.rows.get(at).is_some_and(|by_position| std::ptr::eq(by_position, row)),
                "{name}: {what}: row {at} of {got_key} by position"
            );
        }
        assert!(got_rows.rows.get(got_rows.rows.len()).is_none(), "{name}: {what}: no row past the last");
        for (at, (g, w)) in got_rows.rows.iter().zip(&want_rows.rows).enumerate() {
            assert!(
                Arc::ptr_eq(&g.datoms, &w.datoms),
                "{name}: {what}: row {at} of {got_key} holds the triples the store holds"
            );
            assert_eq!(g.children.len(), w.children.len(), "{name}: {what}: row {at} of {got_key}: nested lists");
            for (gc, wc) in g.children.iter().zip(&w.children) {
                assert_eq!(gc.label, wc.label, "{name}: {what}");
                assert_eq!(gc.singular, wc.singular, "{name}: {what}");
                assert_eq!(
                    ids(&gc.rows),
                    ids(&wc.rows),
                    "{name}: {what}: the {} of row {at} of {got_key} ({:?})",
                    gc.label,
                    got_rows.id(at)
                );
                for (gr, wr) in gc.rows.rows.iter().zip(&wc.rows.rows) {
                    assert!(Arc::ptr_eq(&gr.datoms, &wr.datoms), "{name}: {what}: a nested row's triples");
                }
            }
        }
    }
    assert!(got == want, "{name}: {what}: equal as a subscriber sees it");
    if as_json {
        assert_eq!(got.to_json(), want.to_json(), "{name}: {what}: as JSON");
    }
}

/// Every row two answers say they share, from the start or from the end, is
/// the same row in both: the same id, triples and nested rows.
fn assert_shares_only_the_same_rows(base: &compact::Snapshot, new: &compact::Snapshot, name: &str, what: &str) {
    for ((key, was), (_, now)) in base.data.iter().zip(&new.data) {
        let same_fields = was.names_same_fields(now);
        let from_start = was.rows.shared_prefix(&now.rows);
        assert!(from_start <= was.rows.len().min(now.rows.len()), "{name}: {what}: {key}: shared from the start");
        for at in 0..from_start {
            assert!(
                now.row_shows_same(at, was, at, same_fields),
                "{name}: {what}: row {at} of {key} is said to be shared from the start, and differs"
            );
        }
        let from_end = was.rows.shared_suffix(&now.rows);
        assert!(from_end <= was.rows.len().min(now.rows.len()), "{name}: {what}: {key}: shared from the end");
        for back in 1..=from_end {
            assert!(
                now.row_shows_same(now.rows.len() - back, was, was.rows.len() - back, same_fields),
                "{name}: {what}: the row {back} from the end of {key} is said to be shared, and differs"
            );
        }
    }
}

/// How many changes each seed makes.
const STEPS: usize = 360;

#[test]
fn a_long_answer_kept_in_pieces_is_the_query_run_whole_after_every_change() {
    let attrs = world();
    for seed in [0x9e37_79b9_7f4a_7c15_u64, 0x0123_4567_89ab_cdef] {
        let mut rng = Rng(seed);
        let (mut model, first) = Model::first(&mut rng);
        let mut held: Vec<Held> = queries()
            .into_iter()
            .map(|(name, q)| {
                let mut store = CompactStore::from_triples(&attrs, &first, Some(true), None);
                let mut kept = IncrementalQuery::new();
                let last = kept.refresh(&mut store, &mut attrs.clone(), None, &q).expect("a first answer");
                assert!(kept.is_kept(), "{name} is a query kept in step");
                assert_same(&last, &compact::query(&store, &mut attrs.clone(), None, &q), name, "the first answer", true);
                Held {
                    name,
                    q,
                    store,
                    kept,
                    last,
                }
            })
            .collect();

        let mut giants = 0;
        for step in 0..STEPS {
            // Lines piled into one stretch until its piece is cut, a
            // stretch emptied until its pieces join, then changes anywhere.
            let (mut pile, mut clear) = match step {
                0..=99 => (Some((6_000, 6_300)), None),
                100..=219 => (None, Some((0, 9_000))),
                _ => (None, None),
            };
            let ops = match step {
                // Half the list at once, anywhere.
                s if s % 97 == 96 => {
                    giants += 1;
                    (pile, clear) = (None, None);
                    150
                }
                s if s % 7 == 6 => 2 + rng.below(40),
                _ => 1,
            };
            let change = model.change(&mut rng, ops, pile, clear);
            let what = format!("seed {seed:#x}, step {step}, {ops} changes");
            for held in &mut held {
                // By turns the subscriber holds the last answer, and has let it go.
                held.follow(&attrs, &change, step % 3 != 0, step % 8 == 0 || ops > 1, &what);
            }
        }

        assert!(model.lines.len() > 128, "{} lines at the end: still several pieces", model.lines.len());
        for held in &held {
            // The first answer, and at most each change of 150 rows at
            // once: every other change was followed by what changed.
            assert!(
                held.kept.whole_runs() <= 1 + giants,
                "{}: run whole {} times over {STEPS} changes, {giants} of them of 150 rows at once",
                held.name,
                held.kept.whole_runs()
            );
        }
    }
}
