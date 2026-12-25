//! Since when the device has each fact of a row.
//!
//! A row is numbered by the server's transaction that last changed anything
//! of it. A list that leaves the row out asks for the facts that its
//! conditions look at: a new title is no news of whose the note is.

use serde_json::{json, Value};

use super::by_hand::{answer, board, of_mine, says, whole, Device};
use super::tests::note;
use crate::persist::device::eid;

const ALL: [&str; 4] = ["notes/at", "notes/id", "notes/owner", "notes/text"];

fn every_note() -> Value {
    json!({"notes": {}})
}

fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}}}})
}

/// A note of mine at the place of its number, that says `text`.
fn saying(n: u32, text: &str) -> Vec<Value> {
    let mut all = of_mine(n);
    all.push(json!([note(n), "notes/text", text, 2]));
    all
}

impl Device {
    /// The number of a row, and since when the device has what it says of
    /// each of `attrs`.
    async fn since(&self, id: &str, attrs: &[&'static str]) -> (i64, Vec<Option<i64>>) {
        let (id, attrs) = (eid(id), attrs.to_vec());
        self.durable.read(move |tx| tx.device_told(&id, &attrs)).await.expect("read")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_answer_says_again_is_no_newer_for_it() {
    let device = Device::new().await;
    device.answered(&every_note(), answer(vec![whole(1)], None), 5).await;
    assert_eq!(device.since(&note(1), &ALL).await, (5, vec![Some(5); 4]));

    // Another answer says all of it again, and a new text.
    let anew = || answer(vec![saying(1, "new")], None);
    device.answered(&mine(), anew(), 8).await;
    let told = (8, vec![Some(5), Some(5), Some(5), Some(8)]);
    assert_eq!(device.since(&note(1), &ALL).await, told);
    assert_eq!(device.row(&note(1)).await["text"], [json!("new")]);

    // The first one says so too by now.
    device.goes_on(vec![(&every_note(), anew())], 9).await;
    assert_eq!(device.since(&note(1), &ALL).await, told);
}

/// The server has what a write sets since it took the write, though the
/// device held the same before. What the write does not set is as old as it
/// was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_is_news_of_what_it_sets() {
    let device = Device::new().await;
    device.answered(&every_note(), answer(vec![whole(1)], None), 5).await;
    device.writes(json!([["add-triple", note(1), "notes/text", "note 1"]])).await;
    device.takes(Some(9)).await;
    assert_eq!(device.since(&note(1), &ALL).await, (9, vec![Some(5), Some(5), Some(5), Some(9)]));

    // An answer worked out before the server took it. The write stands over
    // it, and is no older for it.
    let mut given_away = says(&note(1), vec![("notes/owner", json!("you")), ("notes/at", json!(1))]);
    given_away.push(json!([note(1), "notes/text", "in between", 2]));
    device.goes_on(vec![(&every_note(), answer(vec![given_away], None))], 7).await;
    assert_eq!(device.since(&note(1), &ALL).await, (9, vec![Some(5), Some(5), Some(7), Some(9)]));
    let row = device.row(&note(1)).await;
    assert_eq!((&row["owner"][..], &row["text"][..]), (&[json!("you")][..], &[json!("note 1")][..]));
}

/// Where one of several values went, the others say something new: that they
/// are all there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_that_goes_is_news_of_those_that_stay() {
    let device = Device::new().await;
    let pinned = json!({"boards": {"pins": {}}});
    let with = |pins: &[u32]| {
        let mut facts = vec![("boards/name", json!("a board"))];
        facts.extend(pins.iter().map(|pin| ("boards/pins", json!(note(*pin)))));
        answer(std::iter::once(says(&board(1), facts)).chain(pins.iter().map(|pin| whole(*pin))).collect(), None)
    };
    device.answered(&pinned, with(&[1, 2, 3]), 5).await;
    let one = board(1);
    let told = || device.since(&one, &["boards/name", "boards/pins"]);
    assert_eq!(told().await, (5, vec![Some(5), Some(5)]));

    device.goes_on(vec![(&pinned, with(&[1, 2]))], 8).await;
    assert_eq!(told().await, (8, vec![Some(5), Some(8)]));

    device.writes(json!([["retract-triple", one, "boards/pins", note(2)]])).await;
    device.takes(Some(11)).await;
    assert_eq!(told().await, (11, vec![Some(5), Some(11)]));

    // Of what is not there nothing says since when.
    device.writes(json!([["retract-triple", one, "boards/pins", note(1)]])).await;
    device.takes(Some(12)).await;
    assert_eq!(told().await, (12, vec![Some(5), None]));
    assert_eq!(device.since(&board(2), &["boards/name"]).await, (i64::MIN, vec![None]));
}
