//! What an edit made here brings into a list that is open and never had it.
//!
//! The server says which notes a list has, and knows nothing of an edit that
//! has still to reach it. The note itself lies on the device: another list
//! brought it, which is closed by now.
//!
//! ```text
//!   the server's answer     1     3     these are mine
//!   the device                 2        somebody else's, and all it says
//!   the edit                   2        it is mine now
//!   ───────────────────────────────
//!   the list                1  2  3     each of them whole
//! ```

use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::watch;

use super::by_hand::{answer, board, number_of, says, whole, Device};
use super::tests::{note, temp_dir};
use crate::protocol::ServerMessage;
use crate::reactor::tests::{deliver_over, session_of};
use crate::reactor::QueryState;

fn every() -> Value {
    json!({"notes": {}})
}

/// My notes by their place, with all there is of each.
fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}}}})
}

/// The two that stand last.
fn last_two() -> Value {
    json!({"notes": {"$": {"order": {"at": "desc"}, "limit": 2}}})
}

/// Those on no board.
fn loose() -> Value {
    json!({"notes": {"$": {"where": {"board": {"$isNull": true}}, "order": {"at": "asc"}}}})
}

fn one(n: u32) -> Value {
    json!({"notes": {"$": {"where": {"id": note(n)}}}})
}

/// Somebody else's note, with all there is of it.
fn theirs(n: u32, text: &str) -> Vec<Value> {
    says(&note(n), vec![("notes/owner", json!("you")), ("notes/at", json!(n)), ("notes/text", json!(text))])
}

fn mine_are(notes: &[u32]) -> Value {
    answer(notes.iter().map(|n| whole(*n)).collect(), None)
}

fn sets(n: u32, label: &str, value: Value) -> Value {
    json!([["add-triple", note(n), format!("notes/{label}"), value]])
}

fn gives(n: u32, owner: &str) -> Value {
    sets(n, "owner", json!(owner))
}

/// A list that is open, as whoever opened it is shown it.
struct Screen(watch::Receiver<QueryState>);

fn notes_of(state: &QueryState) -> Vec<Value> {
    let notes = state.query_data().and_then(|data| data.json().get("notes")?.as_array().cloned());
    notes.unwrap_or_default()
}

fn numbers_of(state: &QueryState) -> Vec<u32> {
    notes_of(state).iter().map(|note| number_of(note["id"].as_str().expect("its id"))).collect()
}

impl Screen {
    /// The notes it lists, in its order.
    fn lists(&self) -> Vec<u32> {
        numbers_of(&self.0.borrow())
    }

    /// What a note it lists says of a field: nothing, when the note is not
    /// listed or does not say.
    fn says(&self, n: u32, label: &str) -> Value {
        let notes = notes_of(&self.0.borrow());
        let listed = notes.into_iter().find(|listed| listed["id"] == json!(note(n)));
        listed.map_or(Value::Null, |listed| listed[label].clone())
    }

    /// Reads on until what it shows `is` so.
    async fn comes_to(&mut self, what: &str, is: impl Fn(&Screen) -> bool) {
        let patience = tokio::time::Instant::now() + Duration::from_secs(20);
        while !is(self) {
            let news = tokio::time::timeout_at(patience, self.0.changed()).await;
            assert!(matches!(news, Ok(Ok(()))), "{what}: it lists {:?}", self.lists());
        }
    }
}

impl Device {
    /// Notes 1 and 3 are mine, 2 and 4 are not. A list of them all had them
    /// here, and is closed.
    async fn that_had_them_all() -> Device {
        let device = Device::new().await;
        device.has_had_them_all().await;
        device
    }

    async fn has_had_them_all(&self) {
        let all = vec![whole(1), theirs(2, "note 2"), whole(3), theirs(4, "note 4")];
        self.answered(&every(), answer(all, None), 5).await;
        self.closes(&every()).await;
    }

    /// Opens a list, and the server answers it.
    async fn shows(&self, question: &Value, result: Value, upto: i64) -> Screen {
        let screen = Screen(self.reactor.subscribe(question.clone()).await);
        self.answers(question, result, upto).await;
        screen
    }

    /// The server refuses a write, by its name.
    async fn is_refused(&self, write: &str) {
        let error = ServerMessage::Error {
            message: Some("it is not yours to give".into()),
            hint: None,
            original_event: None,
            status: Some(400),
            kind: Some("permission-denied".into()),
            trace_id: None,
        };
        deliver_over(&session_of(&self.reactor).await, Some(write), error).await;
    }
}

// ---------------------------------------------------------------------------
// It comes in with the edit
// ---------------------------------------------------------------------------

/// Whoever made the edit finds the note in the list when the edit is made,
/// whole: nothing has to come from the server first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_given_to_me_comes_into_my_list_with_the_edit() {
    let device = Device::that_had_them_all().await;
    let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    assert_eq!(mine.lists(), [1, 3]);

    device.writes(gives(2, "me")).await;
    assert_eq!(mine.lists(), [1, 2, 3], "it is mine");
    assert_eq!(mine.says(2, "text"), json!("note 2"), "and all of it is here");

    device.writes(gives(2, "you")).await;
    assert_eq!(mine.lists(), [1, 3], "it is not mine any more");
}

/// A list that is cut holds what stands last, and an edit moves a note there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_note_that_is_made_the_newest_leads_a_list_that_is_cut() {
    let device = Device::that_had_them_all().await;
    let newest = device.shows(&last_two(), answer(vec![theirs(4, "note 4"), whole(3)], None), 6).await;
    assert_eq!(newest.lists(), [4, 3]);

    device.writes(sets(1, "at", json!(9))).await;
    assert_eq!(newest.lists(), [1, 4], "1 stands last");
    assert_eq!(newest.says(1, "text"), json!("note 1"));

    device.writes(sets(1, "at", json!(1))).await;
    assert_eq!(newest.lists(), [4, 3], "and first again");
}

/// An edit that brought nothing in waits already. The one that does shows
/// the note as both leave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_comes_in_as_all_the_edits_that_wait_leave_it() {
    let device = Device::that_had_them_all().await;
    let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;

    device.writes(sets(2, "text", json!("another text"))).await;
    assert_eq!(mine.lists(), [1, 3], "it is as little mine as it was");
    device.writes(gives(2, "me")).await;
    assert_eq!(mine.lists(), [1, 2, 3]);
    assert_eq!(mine.says(2, "text"), json!("another text"));
    assert_eq!(mine.says(2, "at"), json!(2));
}

/// A host may say a note again by its id, and not all of it. What it does
/// not say, the device knows: here, that the note is on a board.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_said_again_in_part_is_what_the_device_holds_of_it() {
    let device = Device::new().await;
    let mut on_a_board = theirs(2, "note 2");
    on_a_board.push(json!([note(2), "notes/board", board(1), 1]));
    device.answered(&every(), answer(vec![whole(1), on_a_board, whole(3)], None), 5).await;
    device.closes(&every()).await;
    let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    let loose = device.shows(&loose(), mine_are(&[1, 3]), 6).await;

    let by_its_id = json!(["add-triple", note(2), "notes/id", note(2)]);
    device.writes(json!([by_its_id, ["add-triple", note(2), "notes/text", "another text"]])).await;
    assert_eq!(loose.lists(), [1, 3], "it is on a board");
    device.writes(json!([by_its_id, ["add-triple", note(2), "notes/owner", "me"]])).await;
    assert_eq!(mine.lists(), [1, 2, 3]);
    assert_eq!(mine.says(2, "at"), json!(2), "it stands where it stood");

    device.writes(json!([["retract-triple", note(2), "notes/board", board(1)]])).await;
    assert_eq!(loose.lists(), [1, 2, 3], "and is on none now");
    assert_eq!(loose.says(2, "text"), json!("another text"));
}

// ---------------------------------------------------------------------------
// It comes in for an edit that waits already
// ---------------------------------------------------------------------------

/// The app went with the edit still to be sent, and is opened again with no
/// network.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edit_of_an_earlier_launch_brings_its_note_in() {
    let file = temp_dir("beneath-launch").join("rust.sqlite");
    let first = Device::online(&file).await;
    first.has_had_them_all().await;
    first.answered(&mine(), mine_are(&[1, 3]), 6).await;
    first.writes(gives(2, "me")).await;
    first.settles().await;
    first.durable.close().await;

    let device = Device::offline(&file).await;
    let mut mine = Screen(device.reactor.subscribe(mine()).await);
    mine.comes_to("the edit is still to be sent", |mine| mine.lists() == [1, 2, 3]).await;
    assert_eq!(mine.says(2, "text"), json!("note 2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_opens_while_an_edit_waits_has_its_note() {
    let device = Device::that_had_them_all().await;
    device.writes(gives(2, "me")).await;
    let mut mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    mine.comes_to("the server knows nothing of the edit", |mine| mine.lists() == [1, 2, 3]).await;
    assert_eq!(mine.says(2, "text"), json!("note 2"));
}

/// I give a note away, and take it back at once. The server has the first
/// edit and not yet the second when it says what is mine: the note does not
/// go from the list for that moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_an_answer_lets_go_of_stays_when_an_edit_brings_it_back() {
    let device = Device::new().await;
    let mine_now = device.shows(&mine(), mine_are(&[1, 2, 3]), 5).await;
    device.writes(gives(2, "you")).await;
    device.writes(gives(2, "me")).await;
    assert_eq!(mine_now.lists(), [1, 2, 3]);

    device.takes(Some(6)).await;
    device.goes_on(vec![(&mine(), mine_are(&[1, 3]))], 6).await;
    assert_eq!(mine_now.lists(), [1, 2, 3], "the second edit still waits");
    assert_eq!(mine_now.says(2, "text"), json!("note 2"));

    device.takes(Some(7)).await;
    device.goes_on(vec![(&mine(), mine_are(&[1, 2, 3]))], 7).await;
    assert_eq!(mine_now.lists(), [1, 2, 3], "and is taken");
}

/// The note is in the list for an edit of mine. What somebody else says of
/// it meanwhile comes with another list, and is seen in this one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_another_device_changes_meanwhile_is_seen_in_the_list() {
    let device = Device::that_had_them_all().await;
    let mut mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    let _second = device.shows(&one(2), answer(vec![theirs(2, "note 2")], None), 6).await;
    device.writes(gives(2, "me")).await;
    assert_eq!(mine.says(2, "text"), json!("note 2"));

    device.goes_on(vec![(&one(2), answer(vec![theirs(2, "their word")], None))], 7).await;
    mine.comes_to("it says another thing", |mine| mine.says(2, "text") == json!("their word")).await;
    assert_eq!(mine.lists(), [1, 2, 3]);
}

// ---------------------------------------------------------------------------
// It goes with the edit
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_leaves_with_the_edit_that_brought_it() {
    let device = Device::that_had_them_all().await;
    let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    let edit = device.writes(gives(2, "me")).await;
    assert_eq!(mine.lists(), [1, 2, 3]);
    device.reactor.discard_waiting(&[edit]).await.expect("it is taken back");
    assert_eq!(mine.lists(), [1, 3], "it is taken back");

    let edit = device.writes(gives(4, "me")).await;
    assert_eq!(mine.lists(), [1, 3, 4]);
    device.is_refused(&edit).await;
    assert_eq!(mine.lists(), [1, 3], "it is refused");
}

/// Once the server has the edit, its own answers say what the list holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_takes_the_edit_and_its_answers_stand() {
    let device = Device::that_had_them_all().await;
    let mine_now = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    device.writes(gives(2, "me")).await;
    device.takes(Some(7)).await;
    assert_eq!(mine_now.lists(), [1, 2, 3], "it is taken, and in no answer yet");
    let mut given = whole(2);
    given.push(json!([note(2), "notes/board", board(1), 1]));
    device.goes_on(vec![(&mine(), answer(vec![whole(1), given, whole(3)], None))], 7).await;
    assert_eq!(mine_now.lists(), [1, 2, 3], "it is in this one");

    // Somebody gave note 4 away before the server had said that it is mine:
    // it goes on past the edit, and has nothing new to say of the list.
    device.writes(gives(4, "me")).await;
    device.takes(Some(8)).await;
    assert_eq!(mine_now.lists(), [1, 2, 3, 4]);
    device.goes_on(vec![], 9).await;
    assert_eq!(mine_now.lists(), [1, 2, 3]);
}

// ---------------------------------------------------------------------------
// It does not come in
// ---------------------------------------------------------------------------

/// As far as the device knows, note 2 is mine. The server's answer knows
/// better, and nothing an edit says of the text makes it mine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edit_that_says_nothing_a_list_asks_for_brings_nothing_in() {
    let device = Device::new().await;
    device.answered(&every(), answer(vec![whole(1), whole(2), whole(3)], None), 5).await;
    device.closes(&every()).await;
    let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
    device.writes(sets(2, "text", json!("another text"))).await;
    device.writes(sets(2, "at", json!(9))).await;
    device.settles().await;
    assert_eq!(mine.lists(), [1, 3], "the server's answer leaves it out");
}

/// A note deleted here is gone, whatever an edit says of it after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_deleted_here_is_brought_in_by_nothing() {
    for delete in [json!(["delete-entity", note(2), "notes"]), json!(["delete-entity", note(2)])] {
        let device = Device::that_had_them_all().await;
        let mine = device.shows(&mine(), mine_are(&[1, 3]), 6).await;
        device.writes(json!([delete])).await;
        device.writes(gives(2, "me")).await;
        device.settles().await;
        assert_eq!(mine.lists(), [1, 3], "{delete}");

        // It is made again, and says what it says now.
        let again = [("id", json!(note(2))), ("owner", json!("me")), ("at", json!(2))];
        let again = again.map(|(label, value)| json!(["add-triple", note(2), format!("notes/{label}"), value]));
        device.writes(json!(again)).await;
        device.settles().await;
        assert_eq!(mine.lists(), [1, 2, 3], "{delete}");
        assert_eq!(mine.says(2, "text"), Value::Null, "its text went with the delete");
    }
}

/// A question by its ids, and one that shows what lies across a link, are
/// left as the server answered them: no edit brings another note into the
/// first, and the second would show it with no board.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_an_edit_cannot_answer_is_left_to_the_server() {
    let device = Device::that_had_them_all().await;
    let with_boards = json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}}, "board": {}}});
    let first = device.shows(&one(1), mine_are(&[1]), 6).await;
    let with_boards = device.shows(&with_boards, mine_are(&[1, 3]), 6).await;
    device.writes(gives(2, "me")).await;
    device.settles().await;
    assert_eq!(first.lists(), [1]);
    assert_eq!(with_boards.lists(), [1, 3]);
}
