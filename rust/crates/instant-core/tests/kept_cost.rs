//! What an answer kept in step costs, held to what it should cost.
//!
//! `compact_store_parity.rs` and `kept_links_parity.rs` hold a kept answer
//! equal to the query run whole. These hold its cost: a burst of changes
//! smaller than the list is followed by its changes, one change costs the
//! same in a long list as in a short one, and a query that shows five rows
//! does not gather the nested rows of the rows it does not show.
//!
//! Cost is counted in bytes asked of the allocator on the test's own
//! thread: it is the same on every run and on every machine, and a pass
//! over every row of a list shows in it as plainly as in time.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore, IncrementalQuery, TriplesDelta};
use instant_core::val;
use instant_core::value::Value;

struct Counting;

thread_local! {
    /// Bytes this thread has asked for, in all.
    static ASKED: Cell<u64> = const { Cell::new(0) };
    /// Bytes this thread holds now: asked for and not given back.
    static HELD: Cell<i64> = const { Cell::new(0) };
}

// The counters are plain thread-local cells: reading one never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ASKED.try_with(|n| n.set(n.get() + layout.size() as u64));
        let _ = HELD.try_with(|n| n.set(n.get() + layout.size() as i64));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = HELD.try_with(|n| n.set(n.get() - layout.size() as i64));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn asked() -> u64 {
    ASKED.with(Cell::get)
}

fn held() -> i64 {
    HELD.with(Cell::get)
}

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

/// Lines, each said by one of sixteen speakers.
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

fn line(i: usize) -> String {
    format!("00000000-0000-4000-8000-{i:012x}")
}

fn speaker(i: usize) -> String {
    format!("11111111-0000-4000-8000-{i:012x}")
}

const SPEAKERS: usize = 16;

fn line_triples(i: usize, t: i64) -> Vec<Vec<Value>> {
    let id = line(i);
    vec![
        vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)],
        vec![val!(id.as_str()), val!("a-line-seq"), Value::Int(i as i64 * 2), Value::Int(t)],
        vec![val!(id.as_str()), val!("a-line-text"), val!("a line of more than twenty-two bytes"), Value::Int(t)],
        vec![val!(id.as_str()), val!("a-line-author"), val!(speaker(i % SPEAKERS).as_str()), Value::Int(t)],
    ]
}

fn first_result(lines: usize) -> Vec<Vec<Value>> {
    let mut triples = Vec::new();
    for s in 0..SPEAKERS {
        let id = speaker(s);
        triples.push(vec![val!(id.as_str()), val!("a-speaker-id"), val!(id.as_str()), Value::Int(1_000 + s as i64)]);
        triples.push(vec![val!(id.as_str()), val!("a-speaker-name"), val!(format!("speaker {s}").as_str()), Value::Int(1_000)]);
    }
    for i in 0..lines {
        triples.extend(line_triples(i, 1_000_000 + i as i64));
    }
    triples
}

/// A line's text said again.
fn retext(i: usize, step: usize) -> Vec<Value> {
    let id = line(i);
    vec![
        val!(id.as_str()),
        val!("a-line-text"),
        val!(format!("a line said again, of more than twenty-two bytes, {step}").as_str()),
        Value::Int(2_000_000 + step as i64),
    ]
}

fn delta(step: usize, added: Vec<Vec<Value>>) -> TriplesDelta {
    TriplesDelta {
        base_version: step as i64 + 1,
        added,
        ..Default::default()
    }
}

struct Held {
    attrs: AttrsStore,
    store: CompactStore,
    kept: IncrementalQuery,
    q: Value,
    /// The answer a subscriber holds: the last one given.
    last: compact::Snapshot,
    /// Bytes asked for by the first answer alone.
    first_asked: u64,
    /// Bytes still held because the answer is kept: the first answer's own
    /// rows and the state that follows its changes.
    first_held: i64,
}

fn held_query(lines: usize, q: Value) -> Held {
    let mut attrs = world();
    let mut store = CompactStore::from_triples(&attrs, &first_result(lines), Some(true), None);
    let mut kept = IncrementalQuery::new();
    let (asked_before, held_before) = (asked(), held());
    let last = kept.refresh(&mut store, &mut attrs, None, &q).expect("a first answer");
    let (first_asked, first_held) = (asked() - asked_before, held() - held_before);
    assert!(kept.is_kept(), "{q:?} is a query kept in step");
    Held {
        attrs,
        store,
        kept,
        q,
        last,
        first_asked,
        first_held,
    }
}

impl Held {
    /// One change from the server, followed. Returns the bytes following it
    /// asked for (the change to the store itself is not counted).
    fn follow(&mut self, change: &TriplesDelta) -> u64 {
        self.store.apply_delta(&self.attrs, change);
        let before = asked();
        let answer = self.kept.refresh(&mut self.store, &mut self.attrs, None, &self.q);
        let cost = asked() - before;
        if let Some(answer) = answer {
            self.last = answer;
        }
        cost
    }

    fn assert_is_the_query_run_whole(&mut self, what: &str) {
        let want = compact::query(&self.store, &mut self.attrs.clone(), None, &self.q);
        assert!(self.last == want, "{what}: the kept answer is the query run whole");
        assert_eq!(self.last.to_json(), want.to_json(), "{what}: and reads the same");
    }
}

/// A hundred lines change in one go, in a list of five hundred: a fifth of
/// it. Following a hundred changes is less work than finding five hundred
/// rows again, so the answer is patched, not run whole.
#[test]
fn a_burst_of_a_hundred_changes_over_five_hundred_rows_is_followed_by_its_changes() {
    let mut held = held_query(500, val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 50}}}));
    assert_eq!(held.kept.whole_runs(), 1, "the first answer");
    let mut cost = 0;
    for burst in 0..3 {
        let added = (0..100).map(|k| retext(400 + k, burst * 100 + k)).collect();
        cost += held.follow(&delta(burst, added));
        held.assert_is_the_query_run_whole("after a burst of a hundred");
    }
    eprintln!("COST flat: 3 bursts of 100 over 500 rows asked for {cost} bytes; run whole {} times", held.kept.whole_runs());
    assert_eq!(held.kept.whole_runs(), 1, "no burst was answered by running the query whole");
}

/// The same hundred changes with nested rows: each line with its speaker.
#[test]
fn a_burst_over_a_linked_list_is_followed_by_its_changes() {
    let mut held = held_query(
        500,
        val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 50}, "author": {}}}),
    );
    let mut cost = 0;
    for burst in 0..3 {
        let added = (0..100).map(|k| retext(400 + k, burst * 100 + k)).collect();
        cost += held.follow(&delta(burst, added));
        held.assert_is_the_query_run_whole("after a burst of a hundred");
    }
    eprintln!("COST linked: 3 bursts of 100 over 500 rows asked for {cost} bytes; run whole {} times", held.kept.whole_runs());
    assert_eq!(held.kept.whole_runs(), 1, "no burst was answered by running the query whole");
}

/// What twenty single changes to a list with no limit cost, the subscriber
/// holding the last answer throughout: an append, an edit near the end, an
/// edit in the middle and an edit at the start, by turns.
fn twenty_changes(lines: usize, q: Value) -> u64 {
    let mut held = held_query(lines, q);
    let mut cost = 0;
    for step in 0..20 {
        let change = match step % 4 {
            0 => delta(step, line_triples(lines + step, 3_000_000 + step as i64)),
            1 => delta(step, vec![retext(lines - 1, step)]),
            2 => delta(step, vec![retext(lines / 2, step)]),
            _ => delta(step, vec![retext(0, step)]),
        };
        cost += held.follow(&change);
    }
    held.assert_is_the_query_run_whole("after twenty changes");
    assert_eq!(held.kept.whole_runs(), 1);
    cost
}

/// One row changes in a list of eight thousand. The next answer is the last
/// one with that row changed: it costs what it costs in a list of five
/// hundred, not sixteen times as much.
#[test]
fn one_change_costs_the_same_in_a_long_list_as_in_a_short_one() {
    let q = || val!({"lines": {"$": {"order": {"seq": "asc"}}}});
    let (short, long) = (twenty_changes(500, q()), twenty_changes(8_000, q()));
    eprintln!("COST flat: twenty changes asked for {short} bytes over 500 rows and {long} over 8000");
    assert!(
        long < short * 2,
        "twenty changes asked for {short} bytes over 500 rows and {long} over 8000"
    );
}

/// The same with nested rows: each line with its speaker.
#[test]
fn one_change_to_a_linked_list_costs_the_same_in_a_long_list_as_in_a_short_one() {
    let q = || val!({"lines": {"$": {"order": {"seq": "asc"}}, "author": {}}});
    let (short, long) = (twenty_changes(500, q()), twenty_changes(8_000, q()));
    eprintln!("COST linked: twenty changes asked for {short} bytes over 500 rows and {long} over 8000");
    assert!(
        long < short * 2,
        "twenty changes asked for {short} bytes over 500 rows and {long} over 8000"
    );
}

/// A query that shows the five newest of four thousand lines, each with its
/// speaker. Its first answer gathers five speakers, and keeping it in step
/// holds a little for each line beyond the five: not the nested rows of
/// every line.
#[test]
fn a_query_that_shows_five_rows_gathers_the_nested_rows_of_five() {
    let q = val!({"lines": {"$": {"order": {"seq": "desc"}, "limit": 5}, "author": {}}});
    let lines = 4_000;

    // The same query run whole, once: what finding its rows costs.
    let mut attrs = world();
    let store = CompactStore::from_triples(&attrs, &first_result(lines), Some(true), None);
    let before = asked();
    let whole = compact::query(&store, &mut attrs, None, &q);
    let whole_asked = asked() - before;
    assert_eq!(whole.row_count(), 5);

    let held = held_query(lines, q);
    eprintln!(
        "COST five of {lines}: the first answer asked for {} bytes kept in step, {whole_asked} run whole; keeping it holds {} bytes, {} a line",
        held.first_asked,
        held.first_held,
        held.first_held / lines as i64
    );
    assert!(held.last == whole);
    assert!(
        held.first_asked < whole_asked * 2,
        "the first answer asked for {} bytes kept in step, {whole_asked} run whole",
        held.first_asked
    );
    let per_line = held.first_held / lines as i64;
    assert!(
        per_line <= 128,
        "keeping the answer in step holds {per_line} bytes for each of {lines} lines"
    );
}
