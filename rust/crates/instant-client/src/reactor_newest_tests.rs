//! What the device's one row of a note says, when several answers and this
//! device's own writes speak of it.
//!
//! The server numbers its transactions. An answer that holds everything up to
//! one of them, and a write that was taken as one, are the newer the higher
//! that number is, in whichever order they arrive here. The newest that says
//! something of a field stands. And a row is here for as long as an answer
//! that is kept holds it.

use instant_core::compact::SVal;
use serde_json::{json, Value};

use super::by_hand::{answer, board, number_of, says, Device};
use super::tests::{note, temp_dir};
use super::*;
use crate::persist::device::{Fact, Facts};
use crate::reactor::QueryState;

/// Every note, and all it says.
fn every() -> Value {
    json!({"notes": {}})
}

fn one(n: u32) -> Value {
    json!({"notes": {"$": {"where": {"id": note(n)}}}})
}

/// Notes with their places, and nothing else of them.
fn places() -> Value {
    json!({"notes": {"$": {"fields": ["at"]}}})
}

/// My notes with their places: each says whose it is, for it is found by that.
fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "fields": ["at"]}}})
}

/// Boards with the notes pinned to them.
fn pinned() -> Value {
    json!({"boards": {"pins": {}}})
}

/// All that a note of mine says.
fn whole(n: u32, at: u32, text: &str) -> Vec<Value> {
    says(&note(n), vec![("notes/owner", json!("me")), ("notes/at", json!(at)), ("notes/text", json!(text))])
}

fn is(n: u32, at: u32, text: &str) -> Value {
    answer(vec![whole(n, at, text)], None)
}

fn places_are(places: &[(u32, u32)]) -> Value {
    answer(places.iter().map(|(n, at)| says(&note(*n), vec![("notes/at", json!(at))])).collect(), None)
}

fn mine_are(notes: &[(u32, u32)]) -> Value {
    let of_mine = |(n, at): &(u32, u32)| says(&note(*n), vec![("notes/owner", json!("me")), ("notes/at", json!(at))]);
    answer(notes.iter().map(of_mine).collect(), None)
}

/// Board 1, with these notes pinned to it.
fn pins_are(pins: &[u32]) -> Value {
    board_is("a board", pins)
}

fn board_is(name: &str, pins: &[u32]) -> Value {
    let mut of_board = vec![("boards/name", json!(name))];
    of_board.extend(pins.iter().map(|n| ("boards/pins", json!(note(*n)))));
    let mut rows = vec![says(&board(1), of_board)];
    rows.extend(pins.iter().map(|n| whole(*n, *n, "pinned")));
    answer(rows, None)
}

fn text(n: u32, text: &str) -> Value {
    json!([["add-triple", note(n), "notes/text", text]])
}

impl Device {
    /// The one value a note says of a field. `None`: it says none.
    async fn says(&self, n: u32, label: &str) -> Option<Value> {
        let mut values = self.row(&note(n)).await.remove(label)?;
        assert_eq!(values.len(), 1, "{label} holds one value: {values:?}");
        values.pop()
    }

    async fn text_of(&self, n: u32) -> Option<String> {
        self.says(n, "text").await.map(|text| text.as_str().expect("a text").to_string())
    }

    async fn place_of(&self, n: u32) -> Option<Value> {
        self.says(n, "at").await
    }

    /// Whether these notes, and no others, are pinned to board 1.
    async fn has_pinned(&self, notes: &[u32]) -> bool {
        let mut pins = self.row(&board(1)).await.remove("pins").unwrap_or_default();
        pins.sort_by_key(Value::to_string);
        pins == notes.iter().map(|n| json!(note(*n))).collect::<Vec<_>>()
    }

    /// The notes that are here, by when the server took each: the times that
    /// come with their ids.
    pub(super) async fn as_they_were_taken(&self) -> Vec<u32> {
        self.settles().await;
        let rows = self.reads_scope(Scope::of("notes")).await;
        let when = |facts: &[Fact]| facts.iter().find(|fact| &*fact.attr == "notes/id").map(|fact| fact.time);
        let place = |(id, facts): &(Eid, Facts)| {
            (when(facts).expect("a note says which it is"), number_of(&id.to_text().expect("an id made here")))
        };
        let mut notes: Vec<(i64, u32)> = rows.entities.iter().map(place).collect();
        notes.sort();
        notes.into_iter().map(|(_, n)| n).collect()
    }

    /// Something this device writes, and the server takes as `upto`.
    async fn saves(&self, steps: Value, upto: i64) {
        self.writes(steps).await;
        self.takes(Some(upto)).await;
    }
}

// ---------------------------------------------------------------------------
// Which rows are here
// ---------------------------------------------------------------------------

/// A screen that is closed left its answer here, for when it opens again. A
/// row of that is not another question's to take away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_stays_while_an_answer_that_is_kept_holds_it() {
    let device = Device::new().await;
    device.answered(&places(), places_are(&[(1, 1), (2, 2)]), 5).await;
    device.closes(&places()).await;
    device.answered(&mine(), mine_are(&[(1, 1), (2, 2)]), 6).await;
    // Note 2 is given away. The answer lets go of all it ever said of it,
    // and it is all that is held of the note.
    device.goes_on(vec![(&mine(), mine_are(&[(1, 1)]))], 7).await;
    assert_eq!(device.place_of(2).await, Some(json!(2)), "the places that are kept have note 2");
}

/// A question's own store counts the attributes this device's writes name
/// with those the server spoke of. What the server never said of a row is no
/// reason to take the row away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_waiting_write_names_is_not_taken_for_said_by_an_answer() {
    let device = Device::new().await;
    let fact = |attr: &str, value: Value| Fact {
        attr: Arc::from(attr),
        value: SVal::from_value(&CoreValue::from_json(&value)),
        time: 1,
    };
    // From an older store, and in no answer that is kept.
    let two = vec![
        fact("notes/at", json!(2)),
        fact("notes/id", json!(note(2))),
        fact("notes/owner", json!("me")),
        fact("notes/text", json!("the second")),
    ];
    device.reactor.take_rows(vec![(Eid::of(&note(2)), two)]).await.expect("imported");
    device.answered(&mine(), mine_are(&[(1, 1), (2, 2)]), 5).await;
    device.writes(text(1, "the first")).await;
    device.goes_on(vec![(&mine(), mine_are(&[(1, 1)]))], 6).await;
    assert_eq!(device.text_of(2).await.as_deref(), Some("the second"));
}

// ---------------------------------------------------------------------------
// Which of two answers is the newer
// ---------------------------------------------------------------------------

/// What is kept of a question's answer is what the server says again, so
/// nothing in the answer is news. What the row says since is, all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_asked_again_puts_right_what_changed_while_it_was_closed() {
    let device = Device::new().await;
    device.answered(&one(1), is(1, 1, "a"), 5).await;
    device.closes(&one(1)).await;
    device.answered(&every(), is(1, 1, "b"), 6).await;
    device.closes(&every()).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    // Another device puts it back, and nobody here asks.
    device.answered(&one(1), is(1, 1, "a"), 7).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));

    // The same when it was this device that said the other thing.
    device.closes(&one(1)).await;
    device.saves(text(1, "c"), 8).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("c"));
    device.answered(&one(1), is(1, 1, "a"), 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
}

/// The server looks at each question at a moment of its own, and names those
/// whose answers are others than it last sent. One that saw nothing of a
/// change that came and went is not named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_question_said_does_not_outlast_its_letting_go() {
    let device = Device::new().await;
    device.answered(&places(), places_are(&[(1, 1), (2, 2)]), 5).await;
    device.answered(&mine(), mine_are(&[(1, 1), (2, 2)]), 5).await;
    // Note 2 moves. My list is looked at after that, the places were before.
    device.goes_on(vec![(&mine(), mine_are(&[(1, 1), (2, 9)]))], 6).await;
    assert_eq!(device.place_of(2).await, Some(json!(9)));
    // It moves back, and is given away.
    device.goes_on(vec![(&mine(), mine_are(&[(1, 1)]))], 8).await;
    assert_eq!(device.place_of(2).await, Some(json!(2)), "the places hold note 2, and have the last word on it");
}

/// As after a new connection, to a server that has not come as far as the
/// last one had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_older_than_another_says_nothing_over_it() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "b"), 10).await;
    device.answered(&one(1), is(1, 1, "a"), 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.goes_on(vec![(&one(1), is(1, 1, "b"))], 10).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
}

/// What a screen was told before it closed stands while no other answer has
/// come as far. The silence of one that has is the news.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_closed_question_said_stands_until_another_has_come_as_far() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.answered(&one(1), is(1, 1, "b"), 7).await;
    device.closes(&one(1)).await;
    device.goes_on(vec![], 6).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.goes_on(vec![], 8).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
}

/// A question's first answer can be from before another's, though it says that
/// it has come as far. The next one lets go of the note, which takes along
/// what the question said of it. What this device writes stands over both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_lets_go_of_a_note_takes_its_older_words_along() {
    for writes in [false, true] {
        let device = Device::new().await;
        device.answered(&every(), is(1, 2, "a"), 5).await;
        device.answered(&mine(), mine_are(&[(1, 1)]), 5).await;
        assert_eq!(device.place_of(1).await, Some(json!(1)), "the later of two that have come as far");
        if writes {
            device.writes(json!([["add-triple", note(1), "notes/at", 3]])).await;
        }
        device.goes_on(vec![(&mine(), mine_are(&[]))], 5).await;
        assert_eq!(device.place_of(1).await, Some(json!(if writes { 3 } else { 2 })));
        assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
    }
}

/// The server reads an answer's number before it works the answer out. So of
/// two answers the one with the lower number can know of a change that the
/// other one lacks. But an open question is told of each change of a row that
/// it holds: what the one says that keeps the note is so, whatever its number
/// was, once the other one lets go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_question_that_keeps_a_note_says_how_it_is_whatever_its_number() {
    for upto in 5..=7 {
        let device = Device::new().await;
        device.answered(&every(), is(1, 2, "a"), upto).await;
        device.answered(&mine(), mine_are(&[(1, 1)]), 6).await;
        device.goes_on(vec![(&mine(), mine_are(&[]))], 8).await;
        assert_eq!(device.place_of(1).await, Some(json!(2)), "it was answered as of {upto}");
    }

    // Both showed the note before the connection was lost, and the one that
    // lets go of it says once more what it said then.
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.answered(&mine(), mine_are(&[(1, 1)]), 5).await;
    device.answered_anew(&every(), is(1, 2, "a"), 7).await;
    device.answers(&mine(), mine_are(&[(1, 1)]), 7).await;
    device.goes_on(vec![(&mine(), mine_are(&[]))], 8).await;
    assert_eq!(device.place_of(1).await, Some(json!(2)));
}

/// The question that keeps the note is not told of its changes: it has no
/// answer over this connection yet, or nobody shows it any more. What it has
/// of the note is from before what the other one said, which stays until the
/// server answers the question again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_later_word_stays_where_nothing_tells_the_question_that_keeps_the_note() {
    for is_closed in [false, true] {
        let device = Device::new().await;
        device.answered(&every(), is(1, 1, "a"), 5).await;
        if is_closed {
            device.closes(&every()).await;
        } else {
            device.opens_a_session().await;
        }
        device.answered(&mine(), mine_are(&[(1, 2)]), 6).await;
        device.goes_on(vec![(&mine(), mine_are(&[]))], 7).await;
        assert_eq!(device.place_of(1).await, Some(json!(2)), "nobody shows it: {is_closed}");
        assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
        device.goes_on(vec![], 8).await;
        assert_eq!(device.place_of(1).await, Some(json!(2)), "nobody shows it: {is_closed}");

        if is_closed {
            device.answered(&every(), is(1, 1, "a"), 8).await;
        } else {
            device.answers(&every(), is(1, 1, "a"), 8).await;
        }
        assert_eq!(device.place_of(1).await, Some(json!(1)), "nobody showed it: {is_closed}");
    }
}

/// What the question that keeps a row has of it no more is a word as well: a
/// text, a board, a pin that only the other one had go with it. It says
/// nothing of a field that it does not ask for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_row_lost_goes_with_the_older_words_about_it() {
    let on_boards = json!({"notes": {"board": {}}});
    let mine_on_boards = json!({"notes": {"$": {"where": {"owner": "me"}}, "board": {}}});
    let on_board_1 = || {
        let mut row = whole(1, 1, "a");
        row.push(json!([note(1), "notes/board", board(1), 1]));
        answer(vec![row, says(&board(1), vec![("boards/name", json!("a board"))])], None)
    };
    let nothing = || answer(Vec::new(), None);
    for waits in [false, true] {
        let device = Device::new().await;
        device.answered(&on_boards, answer(vec![says(&note(1), vec![("notes/at", json!(2))])], None), 5).await;
        device.answered(&mine_on_boards, on_board_1(), 5).await;
        assert_eq!(device.text_of(1).await.as_deref(), Some("a"), "the later of two that have come as far");
        assert_eq!(device.says(1, "board").await, Some(json!(board(1))));
        if waits {
            device.writes(json!([["add-triple", note(1), "notes/at", 3]])).await;
        }
        device.goes_on(vec![(&mine_on_boards, nothing())], 6).await;
        assert_eq!(device.place_of(1).await, Some(json!(if waits { 3 } else { 2 })));
        assert_eq!((device.text_of(1).await, device.says(1, "board").await), (None, None), "a write waits: {waits}");
    }

    let by_name = json!({"boards": {"$": {"where": {"name": "a board"}}, "pins": {}}});
    let device = Device::new().await;
    let with_pin_2 = says(&board(1), vec![("boards/pins", json!(note(2)))]);
    device.answered(&pinned(), answer(vec![with_pin_2, whole(2, 2, "pinned")], None), 5).await;
    device.answered(&by_name, board_is("a board", &[1, 2]), 5).await;
    assert!(device.has_pinned(&[1, 2]).await, "the later of two that have come as far");
    device.goes_on(vec![(&by_name, nothing())], 6).await;
    assert!(device.has_pinned(&[2]).await);
    assert_eq!(device.row(&board(1)).await.get("name"), None);

    let device = Device::new().await;
    device.answered(&on_boards, on_board_1(), 5).await;
    device.answered(&mine(), mine_are(&[(1, 2)]), 6).await;
    device.goes_on(vec![(&on_boards, nothing())], 7).await;
    assert_eq!(device.place_of(1).await, Some(json!(2)));
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"), "my notes are asked for with their places alone");
    assert_eq!(device.says(1, "board").await, Some(json!(board(1))));
}

// ---------------------------------------------------------------------------
// Which of an answer and a write is the newer
// ---------------------------------------------------------------------------

/// Another device put back what this one had just changed. The answer is what
/// it was before, so the server has nothing to say: its silence is the news.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_that_another_device_undid_is_undone_here() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.saves(text(1, "b"), 6).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.goes_on(vec![], 7).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));

    // The same when the server's word on the write comes after that.
    device.writes(text(1, "c")).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("c"));
    device.goes_on(vec![], 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("c"), "nobody answered the write yet");
    device.takes(Some(8)).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));

    // A note this device deleted, and another made again as it was.
    device.saves(json!([["delete-entity", note(1), "notes"]]), 10).await;
    assert_eq!(device.text_of(1).await, None);
    device.goes_on(vec![], 11).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
}

/// The same of links, of which an entity holds many.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_that_another_device_undid_is_undone_here() {
    let device = Device::new().await;
    let pin = |op: &str, n: u32| json!([[op, board(1), "boards/pins", note(n)]]);
    device.answered(&pinned(), pins_are(&[1, 2]), 5).await;
    device.saves(pin("add-triple", 3), 6).await;
    assert!(device.has_pinned(&[1, 2, 3]).await);
    device.goes_on(vec![], 7).await;
    assert!(device.has_pinned(&[1, 2]).await, "another device took the pin away");
    device.saves(pin("retract-triple", 1), 8).await;
    assert!(device.has_pinned(&[2]).await);
    device.goes_on(vec![], 9).await;
    assert!(device.has_pinned(&[1, 2]).await, "another device pinned it again");
}

/// The answer that comes behind a save may still be one from before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_from_before_a_save_puts_nothing_old_back() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.saves(text(1, "b"), 8).await;
    // Another device moved the note before that.
    device.goes_on(vec![(&every(), is(1, 4, "a"))], 7).await;
    assert_eq!(device.place_of(1).await, Some(json!(4)));
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    // Nor does the first answer to another question.
    device.answered(&one(1), is(1, 4, "a"), 7).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    // The next has passed the save, and says no more than the last did: the
    // old text was put back since.
    device.goes_on(vec![], 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
}

/// The same of a link, which no answer from before it can have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_from_before_a_link_does_not_undo_it() {
    let device = Device::new().await;
    device.answered(&pinned(), board_is("one", &[1, 2]), 5).await;
    device.saves(json!([["add-triple", board(1), "boards/pins", note(3)]]), 8).await;
    device.goes_on(vec![(&pinned(), board_is("two", &[1, 2]))], 7).await;
    assert_eq!(device.row(&board(1)).await["name"], [json!("two")]);
    assert!(device.has_pinned(&[1, 2, 3]).await);
    device.goes_on(vec![(&pinned(), board_is("two", &[1, 2, 3]))], 8).await;
    assert!(device.has_pinned(&[1, 2, 3]).await);
}

/// The same when what was saved is that the note is no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_from_before_a_delete_brings_nothing_back() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.saves(json!([["delete-entity", note(1), "notes"]]), 8).await;
    device.goes_on(vec![(&every(), is(1, 4, "a"))], 7).await;
    assert!(device.row(&note(1)).await.is_empty());
    device.answered(&one(1), is(1, 4, "a"), 7).await;
    assert!(device.row(&note(1)).await.is_empty());
    let nothing = || answer(Vec::new(), None);
    device.goes_on(vec![(&every(), nothing()), (&one(1), nothing())], 8).await;
    assert!(device.row(&note(1)).await.is_empty());
}

/// What was saved before a launch is held to the answers after it as what is
/// saved in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_stands_over_an_older_answer_at_the_next_launch_too() {
    let dir = temp_dir("newest-at-a-launch");
    let path = dir.join("store.sqlite");
    let device = Device::online(&path).await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.saves(text(1, "b"), 8).await;
    device.durable.close().await;

    let device = Device::online(&path).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.answered(&every(), is(1, 1, "a"), 6).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.goes_on(vec![], 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
    device.durable.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A write that was taken a while ago leaves the line, whether every answer
/// has come to it or not. One that does later has its say all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_that_left_the_line_early_is_undone_too() {
    let device = Device::new().await;
    {
        let mut s = device.reactor.state.write().await;
        (s.confirmed_write_keep, s.confirmed_write_threshold) = (std::time::Duration::ZERO, 0);
    }
    device.answered(&every(), is(1, 1, "a"), 5).await;
    device.saves(text(1, "b"), 8).await;
    device.goes_on(vec![], 6).await;
    assert!(device.reactor.state.read().await.pending_mutations.is_empty(), "it has left the line");
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    device.goes_on(vec![], 9).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("a"));
}

/// This device deletes a note and makes it again in one write. Another gives
/// the new one a place. The server's word on the write comes after its
/// answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_note_made_again_got_from_another_device_stays() {
    let device = Device::new().await;
    device.answered(&every(), is(1, 1, "a"), 5).await;
    let made_again = json!([
        ["delete-entity", note(1), "notes"],
        ["add-triple", note(1), "notes/id", note(1)],
        ["add-triple", note(1), "notes/text", "b"],
    ]);
    device.writes(made_again).await;
    let placed = says(&note(1), vec![("notes/at", json!(4)), ("notes/text", json!("b"))]);
    device.goes_on(vec![(&every(), answer(vec![placed], None))], 9).await;
    device.takes(Some(8)).await;
    assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    assert_eq!(device.place_of(1).await, Some(json!(4)));
    assert_eq!(device.says(1, "owner").await, None);
}

/// Two answers have come to the same transaction, and one of them holds a
/// later one too: the server looked at its question last. That one stands,
/// whichever of the two questions it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_answers_that_have_come_as_far_the_later_one_stands() {
    let ids = json!({"boards": {}});
    let with = |field: &str| json!({"boards": {"pins": {"$": {"fields": [field]}}}});
    let pins = |of: &[u32]| {
        let board = says(&board(1), of.iter().map(|n| ("boards/pins", json!(note(*n)))).collect());
        answer(std::iter::once(board).chain(of.iter().map(|n| says(&note(*n), Vec::new()))).collect(), None)
    };
    for (first, last) in [(with("text"), with("at")), (with("at"), with("text"))] {
        let device = Device::new().await;
        device.answered(&ids, pins(&[]), 5).await;
        device.answered(&first, pins(&[1]), 5).await;
        device.answered(&last, pins(&[1, 2]), 5).await;
        // The two say the board again: one that held it too is closed.
        device.closes(&ids).await;
        device.goes_on(Vec::new(), 6).await;
        assert!(device.has_pinned(&[1, 2]).await, "{last} was answered last");
    }
}

// ---------------------------------------------------------------------------
// What a write that waits says, and what it does not
// ---------------------------------------------------------------------------

/// Another device takes a pin off while a write of this one about the board
/// waits. The pin goes with the server's word: the write says nothing of it,
/// also where it pins another note. What it does say of a pin stands until the
/// server knows of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pin_taken_off_elsewhere_goes_though_a_write_of_the_board_waits() {
    for (pin, pins) in [(3, [2, 3]), (1, [1, 2])] {
        let device = Device::new().await;
        device.answered(&pinned(), board_is("one", &[1, 2]), 5).await;
        let name = json!(["add-triple", board(1), "boards/name", "mine"]);
        device.writes(json!([name, ["add-triple", board(1), "boards/pins", note(pin)]])).await;
        device.goes_on(vec![(&pinned(), board_is("two", &[2]))], 6).await;
        assert!(device.has_pinned(&pins).await, "note {pin} is pinned here");
        assert_eq!(device.row(&board(1)).await["name"], [json!("mine")]);
        device.takes(Some(7)).await;
        device.goes_on(vec![(&pinned(), board_is("mine", &pins))], 7).await;
        assert!(device.has_pinned(&pins).await, "note {pin} is pinned everywhere");
    }
}

/// The server refuses such a write. What the other device did is all that is
/// left: the pin that it took off stays off, whether this one had put it on
/// again or had taken it off too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_another_device_did_is_left_when_a_write_is_refused() {
    for (op, pins) in [("add-triple", vec![1, 2]), ("retract-triple", vec![2])] {
        let device = Device::new().await;
        device.answered(&pinned(), board_is("one", &[1, 2]), 5).await;
        let name = json!(["add-triple", board(1), "boards/name", "mine"]);
        let write = device.writes(json!([name, [op, board(1), "boards/pins", note(1)]])).await;
        device.goes_on(vec![(&pinned(), board_is("two", &[2]))], 6).await;
        assert!(device.has_pinned(&pins).await, "{op}");
        device.is_refused(&write).await;
        assert!(device.has_pinned(&[2]).await, "{op}");
        assert_eq!(device.row(&board(1)).await["name"], [json!("two")]);
    }
}

/// The same of a link of which a note has one, taken away with no other in
/// its place. When the server refuses the write, which may have put another
/// there, the note is on no board.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_taken_off_its_board_elsewhere_is_on_none_though_a_write_of_it_waits() {
    let on_boards = json!({"notes": {"board": {}}});
    let is_on = |on: bool, text: &str| {
        let mut rows = vec![says(&note(1), vec![("notes/text", json!(text))])];
        if on {
            rows[0].push(json!([note(1), "notes/board", board(1), 1]));
            rows.push(says(&board(1), vec![("boards/name", json!("a board"))]));
        }
        answer(rows, None)
    };
    for moves_to in [None, Some(board(2))] {
        let device = Device::new().await;
        device.answered(&on_boards, is_on(true, "a"), 5).await;
        assert_eq!(device.says(1, "board").await, Some(json!(board(1))));
        let mut steps = vec![json!(["add-triple", note(1), "notes/text", "mine"])];
        steps.extend(moves_to.iter().map(|to| json!(["add-triple", note(1), "notes/board", to])));
        let write = device.writes(json!(steps)).await;
        device.goes_on(vec![(&on_boards, is_on(false, "b"))], 6).await;
        assert_eq!(device.says(1, "board").await, moves_to.map(|to| json!(to)));
        assert_eq!(device.text_of(1).await.as_deref(), Some("mine"));

        device.is_refused(&write).await;
        assert_eq!(device.says(1, "board").await, None);
        assert_eq!(device.text_of(1).await.as_deref(), Some("b"));
    }
}

/// A question that does not ask for a board's pins says nothing of them. One
/// that this device put on stays, though the server's answer has passed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_question_does_not_ask_for_stays_as_it_was_written_here() {
    let boards = json!({"boards": {}});
    let named = |name: &str| answer(vec![says(&board(1), vec![("boards/name", json!(name))])], None);
    let device = Device::new().await;
    device.answered(&boards, named("one"), 5).await;
    let name = json!(["add-triple", board(1), "boards/name", "mine"]);
    device.saves(json!([name, ["add-triple", board(1), "boards/pins", note(1)]]), 6).await;
    device.goes_on(vec![(&boards, named("two"))], 7).await;
    assert_eq!(device.row(&board(1)).await["name"], [json!("two")]);
    assert!(device.has_pinned(&[1]).await);
}

/// The server answers with what this device wrote: a pin that it put on, then
/// one that it took off. Each was shown when it was written. The pin that is
/// here has the server's time from then on, and is read once more with it. For
/// the one that is gone there is nothing to read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_holds_what_this_device_wrote_names_what_reads_differently() {
    let device = Device::new().await;
    device.answered(&every(), answer((1..4).map(|n| whole(n, n, "pinned")).collect(), None), 5).await;
    device.answered(&pinned(), board_is("mine", &[1, 2]), 5).await;
    for (op, pin, pins, upto, again) in [
        ("add-triple", 3, vec![1, 2, 3], 6, vec![1]),
        ("retract-triple", 1, vec![2, 3], 7, vec![]),
    ] {
        device.saves(json!([[op, board(1), "boards/pins", note(pin)]]), upto).await;
        assert_eq!(device.told().await.map(|named| named.contains(&1)), Some(true), "{op}: it was shown at once");
        device.goes_on(vec![(&pinned(), board_is("mine", &pins))], upto).await;
        assert_eq!(device.told().await, Some(again), "{op}");
        assert!(device.has_pinned(&pins).await, "{op}");
    }
}

// ---------------------------------------------------------------------------
// Where a row stands in a list that names no order
// ---------------------------------------------------------------------------

/// Notes of mine, each with the time at which the server took it.
fn taken_at(notes: &[(u32, i64)]) -> Value {
    let at = |(n, time): &(u32, i64)| {
        let facts = whole(*n, *n, "a note").into_iter();
        facts.map(|fact| json!([fact[0], fact[1], fact[2], time])).collect()
    };
    answer(notes.iter().map(at).collect(), None)
}

/// Every fact of a note, as a save that makes it.
fn makes(n: u32) -> Value {
    whole(n, n, "a note").into_iter().map(|fact| json!(["add-triple", fact[0], fact[1], fact[2]])).collect()
}

/// The notes a list shows, from its first to its last.
fn from_the_first(list: &watch::Receiver<QueryState>) -> Vec<u32> {
    let shown = list.borrow().data().cloned().expect("an answer");
    let notes = shown["notes"].as_array().expect("its notes").iter();
    notes.map(|note| number_of(note["id"].as_str().expect("an id"))).collect()
}

/// A list that names no order has its rows in the order in which the server
/// took them. Another device deletes the first note, and a save of this one
/// brings it back: for the server that is a new note, and it stands at the
/// end. So it does here once the server has said so, in the list's own rows
/// and in the device's, whether another save of the note waits then or none,
/// and at the next launch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_that_a_save_brings_back_stands_where_the_server_took_it() {
    for another_waits in [false, true] {
        let dir = temp_dir(&format!("newest-place-{another_waits}"));
        let path = dir.join("store.sqlite");
        let device = Device::online(&path).await;
        let list = device.reactor.subscribe(every()).await;
        device.answers(&every(), taken_at(&[(1, 10), (2, 20), (3, 30)]), 5).await;
        assert_eq!(from_the_first(&list), [1, 2, 3]);
        assert_eq!(device.as_they_were_taken().await, [1, 2, 3]);

        device.saves(makes(1), 7).await;
        if another_waits {
            device.writes(text(1, "a newer text")).await;
        }
        let _ = device.told().await;
        device.goes_on(vec![(&every(), taken_at(&[(2, 20), (3, 30), (1, 40)]))], 7).await;
        assert_eq!(from_the_first(&list), [2, 3, 1], "another save waits: {another_waits}");
        assert_eq!(device.told().await, Some(vec![1]), "its host is told, though no value is another");
        assert_eq!(device.as_they_were_taken().await, [2, 3, 1], "another save waits: {another_waits}");
        device.durable.close().await;

        let device = Device::offline(&path).await;
        let list = device.reactor.subscribe(every()).await;
        assert_eq!(from_the_first(&list), [2, 3, 1], "at the next launch");
        assert_eq!(device.as_they_were_taken().await, [2, 3, 1], "at the next launch");
        device.durable.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A note that this device makes stands where its own clock puts it, at the
/// end, until the server says when it took the note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_made_here_stands_at_the_end_until_the_server_says_when_it_took_it() {
    let device = Device::new().await;
    let list = device.reactor.subscribe(every()).await;
    device.answers(&every(), taken_at(&[(1, 10), (2, 20)]), 5).await;
    device.saves(makes(3), 7).await;
    assert_eq!(from_the_first(&list), [1, 2, 3]);
    assert_eq!(device.as_they_were_taken().await, [1, 2, 3]);
    // Another device made note 4 after the server took note 3, and before
    // this one heard of either.
    device.goes_on(vec![(&every(), taken_at(&[(1, 10), (3, 15), (2, 20), (4, 30)]))], 8).await;
    assert_eq!(from_the_first(&list), [1, 3, 2, 4]);
    assert_eq!(device.as_they_were_taken().await, [1, 3, 2, 4]);
}
