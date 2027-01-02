//! A push note against what the device holds: what it changes, what it must
//! not, and which lists it wakes.
//!
//! The server is the test ([`super::by_hand`]), so every answer has the
//! transaction that the test gives it. A server's fact is as old as 1 there.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::watch;

use super::by_hand::{answer, board, number_of, says, whole, Device};
use super::tests::{note, temp_dir};
use crate::push::{PushMark, PushOutcome};
use crate::reactor::QueryState;

const DAY: i64 = 86_400_000;
/// When the tests' notes come: 14 November 2023.
const NOW: i64 = 1_700_000_000_000;

const NEW: PushOutcome = PushOutcome::NewData { entity_count: 1 };

fn every() -> Value {
    json!({"notes": {}})
}

fn boards() -> Value {
    json!({"boards": {}})
}

fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}}}})
}

/// What a note says of one row: its `text`, as of `at`.
fn text(n: u32, text: &str, at: i64) -> Value {
    json!({"op": "patch", "entity": "notes", "id": note(n), "attrs": {"text": text}, "updatedAtMs": at})
}

fn upsert(n: u32, attrs: Value, at: i64) -> Value {
    json!({"op": "upsert", "entity": "notes", "id": note(n), "attrs": attrs, "updatedAtMs": at})
}

fn delete(n: u32, at: i64) -> Value {
    json!({"op": "delete", "entity": "notes", "id": note(n), "updatedAtMs": at})
}

/// A push note: the `seq`th of its sender's.
struct Push {
    seq: i64,
    tx_id: Option<i64>,
    ops: Vec<Value>,
}

fn push(seq: i64, ops: Vec<Value>) -> Push {
    Push { seq, tx_id: None, ops }
}

impl Push {
    fn at_transaction(self, tx_id: i64) -> Push {
        Push { tx_id: Some(tx_id), ..self }
    }

    fn payload(&self) -> Value {
        let mut delta = json!({
            "v": 1, "deltaId": format!("d-{}", self.seq), "originDeviceId": "server-a", "seq": self.seq,
            "sentAtMs": NOW, "ops": self.ops,
        });
        if let Some(tx_id) = self.tx_id {
            delta["txId"] = json!(tx_id.to_string());
        }
        json!({"aps": {"content-available": 1}, "instant_delta": delta})
    }
}

struct Screen(watch::Receiver<QueryState>);

impl Screen {
    fn rows(&self, of: &str) -> Vec<Value> {
        let state = self.0.borrow();
        let rows = state.query_data().and_then(|data| data.json().get(of)?.as_array().cloned());
        rows.unwrap_or_default()
    }

    /// The notes it lists, in its order.
    fn lists(&self) -> Vec<u32> {
        self.rows("notes").iter().map(|row| number_of(row["id"].as_str().expect("its id"))).collect()
    }

    fn says(&self, n: u32, label: &str) -> Value {
        let listed = self.rows("notes").into_iter().find(|row| row["id"] == json!(note(n)));
        listed.map_or(Value::Null, |row| row[label].clone())
    }

    fn was_woken(&mut self) -> bool {
        let woken = self.0.has_changed().expect("an open list");
        self.0.mark_unchanged();
        woken
    }
}

impl Device {
    async fn screen(&self, question: &Value, rows: Vec<Vec<Value>>, upto: i64) -> Screen {
        let screen = Screen(self.reactor.subscribe(question.clone()).await);
        self.answers(question, answer(rows, None), upto).await;
        screen
    }

    async fn hears(&self, push: &Push) -> PushOutcome {
        self.hears_at(push, NOW).await
    }

    async fn hears_at(&self, push: &Push, at: i64) -> PushOutcome {
        self.reactor.apply_push_delta(push.payload().to_string().as_bytes(), Some(at)).await
    }

    async fn text_on_disk(&self, n: u32) -> Value {
        json!(self.row(&note(n)).await.get("text"))
    }

    async fn mark(&self, n: u32) -> Option<PushMark> {
        self.settles().await;
        let marks = self.reactor.push_marks().await.expect("the marks");
        marks.into_iter().find(|mark| mark.id == note(n))
    }

    async fn notes_on_disk(&self) -> i64 {
        self.settles().await;
        self.durable.read(|tx| Ok(tx.row("SELECT COUNT(*) FROM push_notes", (), |r| r.get(0))?.unwrap_or(0))).await.unwrap()
    }
}

fn store_in(name: &str) -> PathBuf {
    temp_dir(&format!("push-{name}")).join("store.sqlite")
}

/// Another process on the same file, with no connection.
async fn launched(path: &Path) -> Device {
    Device::offline(path).await
}

// ---------------------------------------------------------------------------
// Something new
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_row_a_changed_one_and_a_deleted_one_are_on_disk_and_shown() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![whole(1), whole(2)], 5).await;

    let attrs = json!({"owner": "me", "at": 3, "text": "three", "unheard of": 1, "id": "not its id"});
    let three = push(1, vec![upsert(3, attrs, NOW), text(1, "changed", NOW), delete(2, NOW)]).at_transaction(6);
    assert_eq!(device.hears(&three).await, PushOutcome::NewData { entity_count: 3 });

    // No wait: both are so when the call returns.
    assert_eq!(list.lists(), [1, 3]);
    assert_eq!(list.says(1, "text"), "changed");
    assert_eq!(list.says(1, "owner"), "me", "what it is silent about stays");
    assert_eq!(list.says(3, "text"), "three");
    assert_eq!(device.text_on_disk(1).await, json!(["changed"]));
    assert_eq!(device.text_on_disk(3).await, json!(["three"]));
    assert!(device.row(&note(2)).await.is_empty());
    assert_eq!(device.told().await, Some(vec![1, 2, 3]), "a host that reads the rows itself is told");

    let mark = device.mark(3).await.expect("a mark");
    assert!(mark.is_push_hydrated && !mark.needs_full_hydration && !mark.is_deleted);
    assert_eq!((mark.updated_at_ms, mark.tx_id.as_deref(), mark.applied_at_ms), (NOW, Some("6"), NOW));
    assert!(device.mark(2).await.expect("a mark").is_deleted);
    // It is the server's: not among the writes that wait, and never sent.
    assert_eq!(*device.reactor.subscribe_unanswered_writes().await.borrow(), 0);
    assert!(device.reactor.waiting(&[]).await.is_empty());
}

/// The field goes, also when the open list was told another value of it than
/// the device's row holds, and one that the same note gave first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_is_taken_off_by_null_and_by_unset() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![whole(1), whole(2), whole(3)], 5).await;
    let unset = |n: u32, attrs: Value| {
        json!({"op": "patch", "entity": "notes", "id": note(n), "attrs": attrs, "unset": ["text", "id"], "updatedAtMs": NOW})
    };
    let off = push(1, vec![upsert(1, json!({"text": null}), NOW), unset(2, json!({})), unset(3, json!({"text": "given"}))]);
    assert_eq!(device.hears(&off).await, PushOutcome::NewData { entity_count: 3 });
    assert_eq!((list.says(1, "text"), list.says(2, "text")), (Value::Null, Value::Null));
    assert_eq!(list.says(3, "text"), "given", "what is given is not taken off");
    assert_eq!(list.lists(), [1, 2, 3]);
    assert_eq!(device.text_on_disk(1).await, Value::Null);

    let both = push(2, vec![text(2, "for a moment", NOW + 1), json!({"op": "patch", "entity": "notes", "id": note(2), "unset": ["text"], "updatedAtMs": NOW + 1})]);
    assert_eq!(device.hears(&both).await, NEW);
    assert_eq!(list.says(2, "text"), Value::Null);
    assert_eq!(device.text_on_disk(2).await, Value::Null);
}

/// A list that is closed is opened by a process that has no connection yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_process_that_starts_later_shows_it_before_it_has_a_connection() {
    let path = store_in("launch");
    {
        let device = Device::online(&path).await;
        device.screen(&every(), vec![whole(1)], 5).await;
        device.settles().await;
    }
    {
        // Woken for the note alone: nothing is open.
        let woken = launched(&path).await;
        let new = push(1, vec![text(1, "changed", NOW), upsert(2, json!({"at": 2}), NOW)]).at_transaction(6);
        assert_eq!(woken.hears(&new).await, PushOutcome::NewData { entity_count: 2 });
    }
    let device = launched(&path).await;
    let list = Screen(device.reactor.subscribe(every()).await);
    assert_eq!((list.lists(), list.says(1, "text")), (vec![1, 2], json!("changed")));

    // The server's answer, which holds it, is what is shown from then on.
    device.opens_a_session().await;
    device.answers(&every(), answer(vec![whole(1)], None), 7).await;
    assert_eq!((list.lists(), list.says(1, "text")), (vec![1], json!("note 1")));
    assert_eq!(device.notes_on_disk().await, 0, "and what the note wrote is done with");
}

/// A list shows a row it was never told of whole, when the note makes it one
/// of its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_a_note_brings_into_a_list_is_there_with_all_the_device_holds_of_it() {
    let device = Device::new().await;
    let theirs = says(&note(2), vec![("notes/owner", json!("you")), ("notes/at", json!(2)), ("notes/text", json!("two"))]);
    device.answered(&every(), answer(vec![whole(1), theirs], None), 5).await;
    device.closes(&every()).await;
    let list = device.screen(&mine(), vec![whole(1)], 6).await;
    let mine_now = push(1, vec![upsert(2, json!({"owner": "me"}), NOW)]).at_transaction(7);
    assert_eq!(device.hears(&mine_now).await, NEW);
    assert_eq!((list.lists(), list.says(2, "text")), (vec![1, 2], json!("two")));
}

// ---------------------------------------------------------------------------
// Nothing new
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_that_comes_twice_changes_nothing_the_second_time_nor_after_a_launch() {
    let path = store_in("twice");
    let first = push(1, vec![text(1, "one", NOW)]);
    {
        let device = Device::online(&path).await;
        device.screen(&every(), vec![whole(1)], 5).await;
        assert_eq!(device.hears(&first).await, NEW);
        assert_eq!(device.hears(&first).await, PushOutcome::Duplicate);
        device.settles().await;
    }
    let device = launched(&path).await;
    assert_eq!(device.hears(&first).await, PushOutcome::Duplicate);
    // The same number under another name is that note too, and a lower number
    // is an older note of its sender.
    let renamed = |seq: i64| {
        let mut payload = push(seq, vec![text(1, "two", NOW + 1)]).payload();
        payload["instant_delta"]["deltaId"] = json!("another");
        payload.to_string().into_bytes()
    };
    assert_eq!(device.reactor.apply_push_delta(&renamed(1), Some(NOW)).await, PushOutcome::Duplicate);
    assert_eq!(device.hears(&push(5, vec![text(1, "five", NOW + 5)])).await, NEW);
    assert_eq!(device.reactor.apply_push_delta(&renamed(4), Some(NOW)).await, PushOutcome::StaleWatermark);
    assert_eq!(device.text_on_disk(1).await, json!(["five"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_older_than_what_is_known_of_a_row_is_passed_over_and_its_others_are_not() {
    let device = Device::new().await;
    let mut late = whole(2);
    late.push(json!([note(2), "notes/text", "the server's", NOW + 50]));
    let list = device.screen(&every(), vec![whole(1), late], 5).await;
    assert_eq!(device.hears(&push(1, vec![text(1, "new", NOW)]).at_transaction(8)).await, NEW);
    let mark = device.mark(1).await;

    assert_eq!(device.hears(&push(2, vec![text(1, "older", NOW - 1)])).await, PushOutcome::StaleWatermark);
    let as_old = |seq: i64, tx_id: i64| push(seq, vec![text(1, "as old", NOW)]).at_transaction(tx_id);
    assert_eq!(device.hears(&as_old(3, 8)).await, PushOutcome::StaleWatermark, "the same transaction");
    assert_eq!(device.hears(&push(4, vec![text(2, "older", NOW + 49)])).await, PushOutcome::StaleWatermark, "a fact is newer");
    assert_eq!((list.says(1, "text"), list.says(2, "text")), (json!("new"), json!("the server's")));
    assert_eq!(device.mark(1).await, mark);
    assert_eq!(device.mark(2).await, None, "nothing is kept of a note that said nothing new");

    // What is not taken in is not remembered either: the same note with
    // something new in it is.
    assert_eq!(device.hears(&push(4, vec![text(2, "older", NOW), text(1, "newer", NOW + 1)])).await, NEW);
    assert_eq!((list.says(1, "text"), list.says(2, "text")), (json!("newer"), json!("the server's")));
    assert_eq!(device.hears(&as_old(5, 9)).await, PushOutcome::StaleWatermark);
    assert_eq!(device.hears(&push(6, vec![text(1, "a later transaction", NOW + 1)]).at_transaction(9)).await, NEW);
}

/// A mark that an answer closed is kept for the 30 days a note can be on its
/// way. One that waits for an answer stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mark_is_forgotten_after_thirty_days_once_an_answer_named_its_row() {
    let device = Device::new().await;
    device.screen(&every(), vec![], 5).await;
    let both = push(1, vec![upsert(1, json!({"at": 1}), NOW), upsert(2, json!({"at": 2}), NOW)]);
    assert_eq!(device.hears(&both).await, PushOutcome::NewData { entity_count: 2 });
    device.goes_on(vec![(&every(), answer(vec![whole(1)], None))], 9).await;
    assert!(device.mark(1).await.expect("kept").is_closed());
    assert!(device.mark(2).await.expect("kept").is_push_hydrated, "no answer has named it");

    let other = |seq: i64| push(seq, vec![upsert(3, json!({"at": seq}), NOW + seq)]);
    assert_eq!(device.hears_at(&other(2), NOW + 30 * DAY - 1).await, NEW);
    assert!(device.mark(1).await.is_some());
    assert_eq!(device.hears(&push(3, vec![text(1, "late", NOW - 1)])).await, PushOutcome::StaleWatermark);
    assert_eq!(device.hears_at(&other(4), NOW + 30 * DAY).await, NEW);
    assert_eq!(device.mark(1).await, None);
    assert!(device.mark(2).await.is_some());
    // Nothing says any more that this one is late, but the row's own facts.
    assert_eq!(device.hears(&push(5, vec![text(1, "late", NOW - 1)])).await, NEW);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_names_and_the_marks_kept_have_their_limits() {
    let device = Device::new().await;
    device
        .durable
        .run(|tx| {
            for n in 1..=512 {
                tx.exec("INSERT INTO push_deltas (name) VALUES (?1)", [format!("old-{n}")])?;
            }
            for n in 1..=2_048 {
                // The oldest waits for an answer; the others do not.
                tx.exec(
                    "INSERT INTO push_marks VALUES (?1, 'notes', 5, NULL, ?2, 0, 0, ?3)",
                    rusqlite::params![format!("row-{n:04}"), n == 1, NOW - 10_000 + n],
                )?;
            }
            Ok(())
        })
        .await
        .expect("a full store");
    assert_eq!(device.hears(&push(1, vec![upsert(1, json!({"at": 1}), NOW)])).await, NEW);
    let marks = device.reactor.push_marks().await.expect("the marks");
    assert_eq!(marks.len(), 2_048);
    let is_kept = |id: &str| marks.iter().any(|mark| mark.id == id);
    assert!(is_kept("row-0001") && !is_kept("row-0002") && is_kept("row-0003") && is_kept(&note(1)));
    let names: Vec<String> = device
        .durable
        .read(|tx| {
            let mut names = Vec::new();
            for name in ["old-1", "old-2", "d-1"] {
                names.extend(tx.row("SELECT name FROM push_deltas WHERE name = ?1", [name], |r| r.get(0))?);
            }
            Ok(names)
        })
        .await
        .expect("the names");
    assert_eq!(names, ["old-2", "d-1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_that_does_not_read_changes_nothing_at_all() {
    let device = Device::new().await;
    let mut list = device.screen(&every(), vec![whole(1)], 5).await;
    list.was_woken();
    let fine = text(1, "new", NOW);
    let broken = |change: &dyn Fn(&mut Value)| {
        let mut payload = push(1, vec![fine.clone()]).payload();
        change(&mut payload["instant_delta"]);
        payload.to_string().into_bytes()
    };
    for payload in [
        b"not JSON".to_vec(),
        broken(&|delta| delta["v"] = json!(2)),
        broken(&|delta| delta["ops"] = json!([])),
        broken(&|delta| delta["seq"] = json!(0)),
        // A good op before the bad one is not taken in by itself.
        broken(&|delta| delta["ops"] = json!([fine, {"op": "rename"}])),
        broken(&|delta| delta["ops"][0]["attrs"]["text"] = json!("x".repeat(4_096))),
        broken(&|delta| delta["ops"][0]["entity"] = json!("unheard of")),
    ] {
        let outcome = device.reactor.apply_push_delta(&payload, Some(NOW)).await;
        assert!(matches!(outcome, PushOutcome::Failed { .. }), "{outcome:?}: {}", String::from_utf8_lossy(&payload));
    }
    assert_eq!(device.reactor.apply_push_delta(br#"{"aps":{"alert":"hello"}}"#, Some(NOW)).await, PushOutcome::NoData);
    assert!(!list.was_woken());
    assert_eq!(device.text_on_disk(1).await, json!(["note 1"]));
    assert!(device.reactor.push_marks().await.unwrap().is_empty());
    assert_eq!(device.hears(&push(1, vec![fine.clone()])).await, NEW, "the same number, in good order");
}

/// Should the disk not take it in, nothing is shown, and the next delivery
/// of the same note is the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_the_disk_refuses_is_not_shown() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![whole(1)], 5).await;
    let refuse = "CREATE TEMP TRIGGER no BEFORE INSERT ON main.push_deltas BEGIN SELECT RAISE(ABORT, 'no'); END";
    device.durable.run(move |tx| tx.exec(refuse, ()).map(|_| ())).await.expect("a trigger");
    let new = push(1, vec![text(1, "new", NOW)]);
    assert!(matches!(device.hears(&new).await, PushOutcome::Failed { .. }));
    assert_eq!(list.says(1, "text"), "note 1");
    assert_eq!(device.text_on_disk(1).await, json!(["note 1"]), "the whole of it is undone");
    device.disk_takes_all_again().await;
    assert_eq!(device.hears(&new).await, NEW);
    assert_eq!(list.says(1, "text"), "new");
}

// ---------------------------------------------------------------------------
// This device's own writes
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_waits_stays_on_top_and_is_sent_all_the_same() {
    let path = store_in("own");
    let own = json!([["add-triple", note(1), "notes/text", "mine"]]);
    {
        let device = Device::online(&path).await;
        let list = device.screen(&every(), vec![whole(1)], 5).await;
        device.writes(own).await;
        // Made now, and the note is of years ago: it says nothing new.
        assert_eq!(device.hears(&push(1, vec![text(1, "older", NOW)])).await, PushOutcome::StaleWatermark);
        // A newer one is taken in, beneath what the server was not given.
        let later = crate::persist::now_ms() + DAY;
        let newer = upsert(1, json!({"text": "theirs", "owner": "you"}), later);
        assert_eq!(device.hears(&push(2, vec![newer]).at_transaction(6)).await, NEW);
        assert_eq!((list.says(1, "text"), list.says(1, "owner")), (json!("mine"), json!("you")));
        device.settles().await;
    }
    // Another process, before any server: both, and the write still waits.
    let device = launched(&path).await;
    let list = Screen(device.reactor.subscribe(every()).await);
    assert_eq!((list.says(1, "text"), list.says(1, "owner")), (json!("mine"), json!("you")));
    device.opens_a_session().await;
    let waiting = device.reactor.waiting(&[]).await;
    assert_eq!(waiting.len(), 1, "a note is not taken for the write having arrived");
    device.is_refused(&waiting[0].event_id).await;
    assert_eq!(list.says(1, "text"), "theirs", "without it, the note shows");
}

// ---------------------------------------------------------------------------
// The server's next answers
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_note_told_is_shown_until_an_answer_comes_as_far() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![whole(1), whole(2)], 5).await;
    let told = push(1, vec![text(1, "told", NOW), delete(2, NOW)]).at_transaction(8);
    assert_eq!(device.hears(&told).await, PushOutcome::NewData { entity_count: 2 });

    // An answer from before it: another row changed.
    device.goes_on(vec![(&every(), answer(vec![whole(1), whole(2), whole(3)], None))], 7).await;
    assert_eq!((list.lists(), list.says(1, "text")), (vec![1, 3], json!("told")));
    assert!(device.mark(1).await.expect("a mark").is_push_hydrated, "that answer could not know");
    // One that holds it, and a later change.
    device.goes_on(vec![(&every(), answer(vec![whole(1), whole(3)], None))], 9).await;
    assert_eq!((list.lists(), list.says(1, "text")), (vec![1, 3], json!("note 1")));
    assert_eq!(device.text_on_disk(1).await, json!(["note 1"]));
    assert!(device.mark(1).await.expect("a mark").is_closed());
    assert_eq!(device.notes_on_disk().await, 0);

    // A note the answer had come past before it was delivered shows nothing.
    assert_eq!(device.hears(&push(2, vec![text(1, "late", NOW + 1)]).at_transaction(8)).await, NEW);
    assert_eq!(list.says(1, "text"), "note 1");
    assert_eq!(device.text_on_disk(1).await, json!(["note 1"]), "the newer answer stands in the rows too");
    assert_eq!(device.notes_on_disk().await, 0);
}

/// A row that was named and that no answer holds now was left out by one: a
/// late note does not bring it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_note_brings_back_no_row_that_the_server_let_go_of() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![], 5).await;
    assert_eq!(device.hears(&push(1, vec![upsert(1, json!({"at": 1}), NOW)])).await, NEW);
    device.goes_on(vec![(&every(), answer(vec![whole(1)], None))], 9).await;
    device.goes_on(vec![(&every(), answer(vec![], None))], 10).await;
    assert!(device.row(&note(1)).await.is_empty());
    assert_eq!(device.hears(&push(2, vec![text(1, "late", NOW + 1)])).await, PushOutcome::StaleWatermark);
    assert!(list.lists().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_whose_change_did_not_fit_is_marked_and_stays_as_it_is() {
    let device = Device::new().await;
    let mut list = device.screen(&every(), vec![whole(1)], 5).await;
    list.was_woken();
    let changed = json!({"op": "invalidate", "entity": "notes", "id": note(1), "updatedAtMs": NOW, "reason": "payload_too_large"});
    assert_eq!(device.hears(&push(1, vec![changed])).await, NEW);
    assert_eq!(list.says(1, "text"), "note 1");
    let mark = device.mark(1).await.expect("a mark");
    assert!(mark.needs_full_hydration && !mark.is_push_hydrated && !mark.is_deleted);
    assert_eq!(device.hears(&push(2, vec![text(1, "a part", NOW + 1)])).await, NEW);
    let mark = device.mark(1).await.expect("a mark");
    assert!(mark.needs_full_hydration && mark.is_push_hydrated, "a part is not all of it");
    let mut all = whole(1);
    all.push(json!([note(1), "notes/board", board(1), 1]));
    device.goes_on(vec![(&every(), answer(vec![all], None))], 9).await;
    assert!(device.mark(1).await.expect("a mark").is_closed());
}

// ---------------------------------------------------------------------------
// Who is woken
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_lists_that_read_what_a_note_changes_are_woken() {
    let device = Device::new().await;
    let mut notes = device.screen(&every(), vec![whole(1)], 5).await;
    let mut others = device.screen(&boards(), vec![says(&board(1), vec![("boards/name", json!("one"))])], 5).await;
    notes.was_woken();
    others.was_woken();
    let waits = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), notes.0.changed()).await.expect("a wakeup").expect("open");
        notes
    });
    assert_eq!(device.hears(&push(1, vec![text(1, "new", NOW)])).await, NEW);
    let mut notes = waits.await.expect("the list");
    assert_eq!(notes.says(1, "text"), "new");
    assert!(!others.was_woken());

    notes.was_woken();
    let name = json!({"op": "patch", "entity": "boards", "id": board(1), "attrs": {"name": "two"}, "updatedAtMs": NOW});
    assert_eq!(device.hears(&push(2, vec![name])).await, NEW);
    assert_eq!(others.rows("boards")[0]["name"], "two");
    assert!(!notes.was_woken());
}

/// Notes that come at once are taken in one after the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn notes_that_come_at_once_end_as_the_newest_says() {
    let device = Device::new().await;
    let list = device.screen(&every(), vec![whole(1)], 5).await;
    let all = (1..=40).map(|n| {
        let payload = push(1, vec![text(1, &format!("{n}"), NOW + n)]).payload();
        let mut payload = payload;
        payload["instant_delta"]["originDeviceId"] = json!(format!("server-{n}"));
        payload["instant_delta"]["deltaId"] = Value::Null;
        let reactor = device.reactor.clone();
        tokio::spawn(async move { reactor.apply_push_delta(payload.to_string().as_bytes(), Some(NOW)).await })
    });
    for taken in all.collect::<Vec<_>>() {
        let outcome = taken.await.expect("taken in");
        assert!(matches!(outcome, PushOutcome::NewData { .. } | PushOutcome::StaleWatermark), "{outcome:?}");
    }
    assert_eq!(list.says(1, "text"), "40");
    assert_eq!(device.text_on_disk(1).await, json!(["40"]));
}
