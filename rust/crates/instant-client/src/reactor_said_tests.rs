//! Which of a row's facts an answer takes away, and which it leaves alone.
//!
//! The server's answer holds every row it came by. Those that are asked for
//! come with the fields that are asked for. Those that a filter looked at on
//! the way come with what it looked at and no more, and a link that a filter
//! was followed across comes where it led to something the filter found.

use serde_json::{json, Value};

use super::by_hand::{answer, board, says, Device};
use super::tests::note;

/// Boards with the notes pinned to them.
fn pinned() -> Value {
    json!({"boards": {"pins": {}}})
}

/// The same, but only my notes.
fn my_pins() -> Value {
    json!({"boards": {"pins": {"$": {"where": {"owner": "me"}}}}})
}

/// All a board says, with links to these notes.
fn a_board(n: u32, pins: &[u32]) -> Vec<Value> {
    let mut facts = vec![("boards/name", json!(format!("board {n}")))];
    facts.extend(pins.iter().map(|pin| ("boards/pins", json!(note(*pin)))));
    says(&board(n), facts)
}

/// All a note of mine says: an answer that names no fields brings the links
/// to one along with them.
fn a_note(n: u32, on: Option<u32>) -> Vec<Value> {
    let mut facts = vec![("notes/owner", json!("me")), ("notes/at", json!(n)), ("notes/text", json!(format!("note {n}")))];
    facts.extend(on.map(|on| ("notes/board", json!(board(on)))));
    says(&note(n), facts)
}

/// A board and the notes pinned to it, as [`pinned`] is answered.
fn with_pins(n: u32, pins: &[u32]) -> Value {
    let mut rows = vec![a_board(n, pins)];
    rows.extend(pins.iter().map(|pin| a_note(*pin, None)));
    answer(rows, None)
}

impl Device {
    /// The values a row says of a field or a link, in order.
    async fn holds(&self, id: &str, label: &str) -> Vec<Value> {
        let mut values = self.row(id).await.remove(label).unwrap_or_default();
        values.sort_by_key(Value::to_string);
        values
    }

    async fn is_pinned(&self, n: u32, notes: &[u32]) -> bool {
        self.holds(&board(n), "pins").await == notes.iter().map(|n| json!(note(*n))).collect::<Vec<_>>()
    }
}

/// The chapters of a book, asked for by the book, must not cost the book its
/// title.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_across_a_link_takes_nothing_from_the_row_it_looks_at() {
    let device = Device::new().await;
    device.answered(&pinned(), with_pins(1, &[1]), 5).await;
    for (upto, filter, looked_at) in [
        (6, json!({"board.id": board(1)}), says(&board(1), vec![])),
        (7, json!({"or": [{"board.name": "board 1"}, {"at": 7}]}), vec![json!([board(1), "boards/name", "board 1", 1])]),
        (8, json!({"and": [{"at": 2}, {"board.pins.at": 1}]}), vec![
            json!([board(1), "boards/pins", note(1), 1]),
            json!([note(1), "notes/at", 1, 1]),
        ]),
    ] {
        let on_it = json!({"notes": {"$": {"where": filter}}});
        device.answered(&on_it, answer(vec![a_note(2, Some(1)), looked_at], None), upto).await;
        assert_eq!(device.holds(&board(1), "name").await, [json!("board 1")], "{on_it}");
        assert!(device.is_pinned(1, &[1]).await, "{on_it}");
        assert_eq!(device.holds(&note(1), "text").await, [json!("note 1")], "{on_it}");
    }

    // The link is held at the far end: the rows looked at are the notes.
    let with_note_2 = json!({"boards": {"$": {"where": {"notes.at": 2}}}});
    let looked_at = vec![json!([note(2), "notes/at", 2, 1]), json!([note(2), "notes/board", board(1), 1])];
    device.answered(&with_note_2, answer(vec![a_board(1, &[]), looked_at], None), 9).await;
    assert_eq!(device.holds(&note(2), "text").await, [json!("note 2")]);
    assert!(device.is_pinned(1, &[1]).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_followed_across_many_links_says_those_it_found_and_not_the_rest() {
    let device = Device::new().await;
    device.answered(&pinned(), with_pins(1, &[1, 2]), 5).await;
    let with_note_1 = json!({"boards": {"$": {"where": {"pins.at": 1}}}});
    let looked_at = vec![json!([note(1), "notes/at", 1, 1])];
    device.answered(&with_note_1, answer(vec![a_board(1, &[1]), looked_at], None), 6).await;
    assert!(device.is_pinned(1, &[1, 2]).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_include_with_a_filter_says_the_links_it_found_and_not_the_rest() {
    let device = Device::new().await;
    device.answered(&pinned(), with_pins(1, &[1, 2]), 5).await;
    device.answered(&my_pins(), with_pins(1, &[1]), 6).await;
    assert!(device.is_pinned(1, &[1, 2]).await);

    // The same of a link to one.
    device.answered(&json!({"notes": {}}), answer(vec![a_note(3, Some(1))], None), 7).await;
    let on_another = json!({"notes": {
        "$": {"fields": ["at"]},
        "board": {"$": {"where": {"name": "another"}}},
    }});
    device.answered(&on_another, answer(vec![says(&note(3), vec![("notes/at", json!(3))])], None), 8).await;
    assert_eq!(device.holds(&note(3), "board").await, [json!(board(1))]);
}

/// The boards of the notes pinned to a board are asked for without their own
/// pins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_reached_at_two_places_keeps_the_links_that_one_of_them_follows() {
    let device = Device::new().await;
    device.answered(&pinned(), with_pins(2, &[2]), 5).await;
    let round = json!({"boards": {"$": {"where": {"name": "board 1"}}, "pins": {"board": {}}}});
    let rows = vec![a_board(1, &[1]), a_note(1, Some(2)), a_board(2, &[])];
    device.answered(&round, answer(rows, None), 6).await;
    assert!(device.is_pinned(1, &[1]).await);
    assert!(device.is_pinned(2, &[2]).await);
}

/// An answer that names no fields brings every one there is, and the links to
/// one with them: what a row comes without is gone. One that names some says
/// that of those alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_answer_asks_for_and_a_row_comes_without_is_gone() {
    let device = Device::new().await;
    let on_board_1 = || answer(vec![a_note(1, Some(1))], None);
    let its_place = || answer(vec![says(&note(1), vec![("notes/at", json!(1))])], None);
    let one = json!({"notes": {"$": {"where": {"id": note(1)}}}});
    device.answered(&one, on_board_1(), 5).await;
    device.closes(&one).await;

    device.answered(&json!({"notes": {"$": {"fields": ["at"]}}}), its_place(), 6).await;
    assert_eq!(device.holds(&note(1), "board").await, [json!(board(1))]);
    assert_eq!(device.holds(&note(1), "text").await, [json!("note 1")]);

    device.answered(&json!({"notes": {"$": {"fields": ["at", "text"]}}}), its_place(), 7).await;
    assert_eq!(device.holds(&note(1), "board").await, [json!(board(1))]);
    assert!(device.holds(&note(1), "text").await.is_empty());

    // Another device took it off its board.
    device.answered(&json!({"notes": {}}), answer(vec![a_note(1, None)], None), 8).await;
    assert!(device.holds(&note(1), "board").await.is_empty());
}

/// A page cuts the rows that are asked for, and none of what is asked for
/// across their links.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_of_rows_says_all_of_each_rows_links() {
    let device = Device::new().await;
    device.answered(&pinned(), with_pins(1, &[1, 2]), 5).await;
    device.closes(&pinned()).await;
    let a_page = json!({"boards": {"$": {"limit": 1}, "pins": {}}});
    device.answered(&a_page, with_pins(1, &[1]), 6).await;
    assert!(device.is_pinned(1, &[1]).await);
}

/// An answer that says some of a row's links has let go of one. Whether the
/// link is gone, or only leads to something this question does not ask for
/// any more, is for the other answers to say. When none has it, nobody here
/// knows of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_goes_with_the_last_answer_that_said_it() {
    let device = Device::new().await;
    device.answered(&my_pins(), with_pins(1, &[1, 2, 3]), 5).await;
    device.goes_on(vec![(&my_pins(), with_pins(1, &[1, 3]))], 6).await;
    assert!(device.is_pinned(1, &[1, 3]).await, "nobody says note 2 is pinned");

    device.answered(&pinned(), with_pins(1, &[1, 3]), 7).await;
    device.closes(&pinned()).await;
    device.goes_on(vec![(&my_pins(), with_pins(1, &[1]))], 8).await;
    assert!(device.is_pinned(1, &[1, 3]).await, "another answer, kept from before, has note 3 on it");

    // The same when it was closed meanwhile, and is asked again.
    device.closes(&my_pins()).await;
    device.answered(&my_pins(), with_pins(1, &[1, 4]), 9).await;
    device.closes(&my_pins()).await;
    assert!(device.is_pinned(1, &[1, 3, 4]).await);
    device.answered(&my_pins(), with_pins(1, &[1]), 10).await;
    assert!(device.is_pinned(1, &[1, 3]).await);
}
