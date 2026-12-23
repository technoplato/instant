//! The line of waiting writes: its order, and which write takes another's
//! place in it.
//!
//! ```text
//!   given   given   10:01   10:04            and one made at 10:02
//!   given   given   10:01   10:02   10:04
//!
//!   10:01 t1 {id, title "a"}   and   10:02 t1 {id, title "b"}   no server given either
//!   10:02 t1 {id, title "b"}
//! ```
//!
//! Of two that were made at one moment, as their host says, the one it made
//! last is the later.
//!
//! What is shown is in this order, and so is what a server is sent, in this
//! process and the next.

#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;
mod support;

use instant_client::persist::{OpenOptions, Store};
use instant_client::{Answer, QueuedWrite, Reactor};
use line::*;
use serde_json::{json, Value};
use std::path::Path;
use std::time::Duration;
use support::*;

/// Ten o'clock on some day, in milliseconds since 1970.
const TEN: i64 = 1_790_000_000_000;

fn minutes(after: i64) -> i64 {
    TEN + after * 60_000
}

/// Hold a write as a host does: under its own id, made when it says.
async fn made(reactor: &Reactor, id: &str, steps: Value, at: i64) -> QueuedWrite {
    reactor.enqueue_named_as(id.to_string(), steps, None, Some(at)).await.expect("held")
}

/// A todo's title and one more field of it: no write of the title alone says
/// all of this again.
fn titled_and_done(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, "todos/id", id],
        ["add-triple", id, "todos/title", title],
        ["add-triple", id, "todos/status", "done"],
    ])
}

/// Later than any write made now.
fn now_and_a_day() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    since.as_millis() as i64 + 86_400_000
}

/// What came of a write its maker waits for.
async fn answer(write: QueuedWrite) -> std::result::Result<Option<i64>, String> {
    tokio::time::timeout(SOON, write.confirmed())
        .await
        .expect("answered in time")
        .map_err(|why| why.to_string())
}

/// The ids of the writes a store on disk holds, in the order of the line.
fn on_disk(path: &Path) -> Vec<String> {
    let mut store = Store::open(path, OpenOptions::default()).expect("open the store");
    let rows = store.read(|tx| tx.load_outbox()).expect("read the line");
    rows.into_iter().map(|row| row.event_id).collect()
}

// ---------------------------------------------------------------------------
// The order
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_dated_earlier_goes_before_the_later_ones_on_the_screen_and_to_the_server() {
    let home = Home::used("dated-earlier").await;
    let (reactor, _durable) = home.started().await;
    let mut rows = todos(&reactor).await;

    // Said last, and made between the two. The last sets another field too,
    // so that it does not take the first one's place.
    made(&reactor, "first", titled("t1", "one past"), minutes(1)).await;
    made(&reactor, "last", titled_and_done("t1", "four past"), minutes(4)).await;
    made(&reactor, "between", titled("t1", "two past"), minutes(2)).await;
    assert_eq!(waiting(&reactor).await, ["first", "between", "last"]);
    shows(&mut rows, &[("t1", "four past")]).await;

    // One made with no time is made now: after them all.
    let now = write(&reactor, "t2", "now").await;
    assert_eq!(waiting(&reactor).await, ["first", "between", "last", &now]);

    let mock = home.serve(Opts::default()).await;
    wait_until(5_000, || sent(&mock).len() == 4).await.expect("all are sent");
    assert_eq!(sent(&mock), ["first", "between", "last", &now]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waits_behind_one_a_server_was_given_whenever_it_was_made() {
    let home = Home::new("behind-given").await;
    let mock = home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, _durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    made(&reactor, "given", titled("t1", "given"), minutes(5)).await;
    wait_until(5_000, || sent(&mock) == ["given"]).await.expect("the first is sent");

    made(&reactor, "dated before it", titled("t1", "said after"), minutes(1)).await;
    assert_eq!(waiting(&reactor).await, ["given", "dated before it"]);
    // What the server will hold in the end is what the screen shows now.
    shows(&mut rows, &[("t1", "said after")]).await;

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    wait_until(5_000, || sent(&mock).len() == 2).await.expect("the second is sent");
    assert_eq!(sent(&mock), ["given", "dated before it"]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_launch_finds_the_line_in_the_same_order() {
    let home = Home::used("launch").await;
    let (reactor, durable) = home.started().await;
    for (id, at) in [("three", 3), ("one", 1), ("five", 5), ("two", 2)] {
        made(&reactor, id, titled_and_done(&format!("t-{id}"), id), minutes(at)).await;
    }
    let before = waiting(&reactor).await;
    assert_eq!(before, ["one", "two", "three", "five"]);
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));

    let mock = home.serve(Opts::default()).await;
    let (reactor, _durable) = home.opened().await;
    assert_eq!(waiting(&reactor).await, before);
    reactor.start().await.expect("start");
    wait_until(5_000, || sent(&mock).len() == 4).await.expect("all are sent");
    assert_eq!(sent(&mock), before);
    reactor.stop().await;
}

/// Their ids say nothing of which was made last: a host's are random.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_writes_dated_alike_the_one_made_last_is_the_last() {
    let home = Home::used("dated-alike").await;
    let (reactor, durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    let before = ["m", "z", "a"];
    // Neighbors set other fields, so that none takes the place of another.
    made(&reactor, before[0], titled("t1", "said first"), minutes(1)).await;
    made(&reactor, before[1], titled_and_done("t1", "said next"), minutes(1)).await;
    made(&reactor, before[2], titled("t1", "said last"), minutes(1)).await;
    assert_eq!(waiting(&reactor).await, before);
    shows(&mut rows, &[("t1", "said last")]).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((rows, reactor, durable));

    let mock = home.serve(Opts::default()).await;
    let (reactor, _durable) = home.opened().await;
    assert_eq!(waiting(&reactor).await, before, "at the next launch");
    reactor.start().await.expect("start");
    wait_until(5_000, || sent(&mock).len() == 3).await.expect("all are sent");
    assert_eq!(sent(&mock), before);
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// A write in the place of another
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_typed_in_a_hundred_times_with_no_connection_is_one_write_to_send() {
    let home = Home::used("typed-in").await;
    let (reactor, durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    let mut typed = Vec::new();
    for n in 0..100 {
        typed.push(reactor.enqueue_write(titled("t1", &format!("draft {n}"))).await.expect("held"));
    }
    shows(&mut rows, &[("t1", "draft 99")]).await;
    let last = typed[99].event_id().to_string();
    assert_eq!(waiting(&reactor).await, [last.clone()]);
    durable.flush().await.expect("flush");
    let next = home.as_it_is("typed-in-next");
    assert_eq!(on_disk(&next.path), [last.clone()], "one row for the hundred");

    // Whoever waits for any of them is told what came of the last.
    let mock = home.serve(Opts::default()).await;
    let mut answers = Vec::new();
    for write in typed {
        answers.push(answer(write).await.expect("taken"));
    }
    assert!(answers.iter().all(|tx| tx.is_some() && *tx == answers[0]), "{answers:?}");
    assert_eq!(sent(&mock), [last]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoever_waits_for_a_replaced_write_is_told_when_the_later_one_is_refused() {
    let home = Home::used("replaced-refused").await;
    let (reactor, _durable) = home.started().await;
    let first = reactor.enqueue_write(titled("t1", "one")).await.expect("held");
    let second = reactor.enqueue_write(titled("t1", "two")).await.expect("held");
    let _mock = home.serve(Opts { refuse_writes_touching: Some("t1".into()), ..Opts::default() }).await;
    let (first, second) = (answer(first).await, answer(second).await);
    assert!(first.is_err());
    assert_eq!(first, second);
    assert!(waiting(&reactor).await.is_empty());
    reactor.stop().await;
}

/// What a write must be to take the place of the last one: each of these is
/// one thing short of it, and both writes go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_says_anything_less_or_more_leaves_the_one_before_it() {
    let set = |id: &str, field: &str, value: &str| json!(["add-triple", id, attr_id("todos", field), value]);
    let first = titled("t1", "one");
    let after: [(&str, Value); 8] = [
        ("another row", titled("t2", "one")),
        ("fewer fields", json!([set("t1", "id", "t1")])),
        ("more fields", json!([set("t1", "id", "t1"), set("t1", "title", "two"), set("t1", "status", "done")])),
        ("other fields", json!([set("t1", "id", "t1"), set("t1", "status", "done")])),
        ("no id of its own", json!([set("t1", "title", "two"), set("t1", "title", "three")])),
        (
            "merged, not set",
            json!([set("t1", "id", "t1"), ["deep-merge-triple", "t1", attr_id("todos", "title"), {"a": 1}]]),
        ),
        (
            "only if the row is there",
            json!([
                ["add-triple", "t1", attr_id("todos", "id"), "t1", {"mode": "update"}],
                ["add-triple", "t1", attr_id("todos", "title"), "two", {"mode": "update"}],
            ]),
        ),
        ("a row taken out", json!([["delete-entity", "t1", "todos"]])),
    ];
    for (at, (what, steps)) in after.into_iter().enumerate() {
        // Each has a file of its own: the last client may still be closing.
        let (reactor, _durable) = Home::used(&format!("one-thing-short-{at}")).await.started().await;
        let kept = reactor.enqueue_write(first.clone()).await.expect("held").event_id().to_string();
        let second = reactor.enqueue_write(steps).await.expect("held").event_id().to_string();
        assert_eq!(waiting(&reactor).await, [kept, second], "{what}");
        reactor.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_last_write_is_replaced_and_only_by_one_made_after_it() {
    let (reactor, _durable) = Home::used("only-the-last").await.started().await;
    made(&reactor, "a", titled("t1", "a"), minutes(1)).await;
    made(&reactor, "between", titled("t2", "between"), minutes(2)).await;
    // The write of the same fields is not the last: what came between stands
    // between.
    made(&reactor, "b", titled("t1", "b"), minutes(3)).await;
    assert_eq!(waiting(&reactor).await, ["a", "between", "b"]);
    // Made before the last: the last says it all again, later.
    made(&reactor, "late to say", titled("t1", "older"), minutes(2)).await;
    assert_eq!(waiting(&reactor).await, ["a", "between", "late to say", "b"]);
    // Made after it.
    made(&reactor, "c", titled("t1", "c"), minutes(4)).await;
    assert_eq!(waiting(&reactor).await, ["a", "between", "late to say", "c"]);
    // Made after it as well, in the moment its host gave the last.
    made(&reactor, "again", titled("t1", "again"), minutes(4)).await;
    assert_eq!(waiting(&reactor).await, ["a", "between", "late to say", "again"]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_the_wire_is_not_replaced_and_the_one_behind_it_is() {
    let home = Home::new("wire").await;
    let mock = home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, _durable) = home.started().await;
    let on_the_wire = write(&reactor, "t1", "one").await;
    wait_until(5_000, || !sent(&mock).is_empty()).await.expect("the first is sent");
    write(&reactor, "t1", "two").await;
    let last = write(&reactor, "t1", "three").await;
    assert_eq!(waiting(&reactor).await, texts(&[&on_the_wire, &last]));

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    wait_until(5_000, || sent(&mock).len() == 2).await.expect("the last is sent");
    assert_eq!(sent(&mock), texts(&[&on_the_wire, &last]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_given_up_on_as_it_takes_a_place_leaves_the_place_as_it_was() {
    let home = Home::new("given-up").await;
    let mock = home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, durable) = home.started().await;
    let on_the_wire = write(&reactor, "t1", "one").await;
    wait_until(5_000, || !sent(&mock).is_empty()).await.expect("the first is sent");
    let behind = write(&reactor, "t1", "two").await;

    // The store is busy, so the write that would take the place of the one
    // behind waits for its commit; its caller stops waiting there.
    let (go_on, held) = std::sync::mpsc::channel::<()>();
    let busy = durable.begin(move |_| {
        let _ = held.recv();
        Ok(())
    });
    let third = made(&reactor, "third", titled("t1", "three"), now_and_a_day());
    let given_up = tokio::time::timeout(Duration::from_millis(100), third).await;
    assert!(given_up.is_err(), "the store held it");
    go_on.send(()).unwrap();
    busy.await.expect("the store goes on");
    durable.flush().await.expect("flush");
    let next = home.as_it_is("given-up-next");
    assert_eq!(on_disk(&next.path), [on_the_wire.as_str(), "third"], "it had the place on disk");

    assert_eq!(waiting(&reactor).await, texts(&[&on_the_wire, &behind]));
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    wait_until(5_000, || sent(&mock).len() == 2).await.expect("the one behind is sent");
    assert_eq!(sent(&mock), texts(&[&on_the_wire, &behind]));
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// What a launch leaves to the next
// ---------------------------------------------------------------------------

/// The write is made before the server's catalog is here, by name, and is on
/// disk only after it came: it is sent by the server's ids all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_made_as_the_first_catalog_comes_is_sent_by_the_servers_ids() {
    let home = Home::new("first-catalog").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, durable) = home.opened().await;
    let (go_on, held) = std::sync::mpsc::channel::<()>();
    let busy = durable.begin(move |_| {
        let _ = held.recv();
        Ok(())
    });
    // Its steps are built, with no catalog, and its row waits for the store:
    // the first of the two runs until it waits, and then the second starts.
    let (write, ()) = tokio::join!(made(&reactor, "w", titled_and_done("t1", "one"), minutes(0)), async {
        reactor.start().await.expect("start");
        connected(&reactor).await;
        go_on.send(()).unwrap();
        busy.await.expect("the store goes on");
    });
    answer(write).await.expect("taken");

    let (_, frame) = mock.frames_with_op("transact").pop().expect("sent");
    let attributes: Vec<&Value> = frame["tx-steps"].as_array().unwrap().iter().map(|step| &step[2]).collect();
    assert_eq!(attributes, [&attr_id("todos", "id"), &attr_id("todos", "title"), &attr_id("todos", "status")]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_comes_of_an_earlier_processs_writes_is_told_by_their_ids() {
    let home = Home::new("earlier").await;
    {
        let (reactor, durable) = home.started().await;
        made(&reactor, "taken", titled("t1", "one"), minutes(1)).await;
        made(&reactor, "refused", titled("not-yours", "two"), minutes(2)).await;
        made(&reactor, "taken back", titled("t3", "three"), minutes(3)).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
    }

    let _mock = home.serve(Opts { refuse_writes_touching: Some("not-yours".into()), ..Opts::default() }).await;
    let (reactor, _durable) = home.opened().await;
    let mut answers = reactor.earlier_answers().await;
    reactor.discard_waiting(&["taken back".to_string()]).await.expect("discard");
    reactor.start().await.expect("start");
    // This process's own write is told to its caller, and nobody else.
    let own = reactor.enqueue_write(titled("t4", "four")).await.expect("held");
    answer(own).await.expect("taken");

    let mut told = Vec::new();
    for _ in 0..3 {
        let Answer { event_id, outcome } =
            tokio::time::timeout(SOON, answers.recv()).await.expect("told in time").expect("the client lives");
        told.push((event_id, outcome.map(|tx| tx.is_some()).map_err(|why| why.to_string())));
    }
    assert_eq!(told[0].0, "taken back");
    assert!(told[0].1.is_err());
    assert_eq!(told[1], ("taken".to_string(), Ok(true)));
    assert_eq!(told[2].0, "refused");
    assert!(told[2].1.as_ref().is_err_and(|why| why.contains("Permission denied")), "{told:?}");
    assert!(answers.try_recv().is_err(), "nothing else is told here");
    reactor.stop().await;
}

/// What waits for the server's answer must not keep the store of a client
/// that is gone open: the last to close it puts the log into the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_stopped_lets_go_of_its_store_with_a_write_unanswered() {
    let home = Home::new("let-go").await;
    let mock = home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, durable) = home.started().await;
    connected(&reactor).await;
    write(&reactor, "t1", "never answered").await;
    eventually("the server has it", async || sent(&mock).len() == 1).await;
    reactor.stop().await;
    drop((reactor, durable));
    home.closed().await;
}
