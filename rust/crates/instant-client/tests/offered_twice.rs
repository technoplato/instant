//! A write that is offered to the server a second time, because the
//! connection ended, or the server failed, before it was answered.
//!
//! ```text
//!   this client          the server
//!   write ─────────────▶ takes it
//!            ╳ ◀──────── its answer
//!   write again ───────▶ knows no write it has seen before: "that row is there already"
//! ```
//!
//! What was taken is told as taken, whatever the second answer. What was not
//! is told as refused. And a write never goes over a later one of this
//! device that the server has taken meanwhile.
//!
//! The server here answers no query and no write by itself: each test gives
//! the answer it is about.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
#[path = "support/said.rs"]
#[allow(dead_code)]
mod said;
mod support;

use by_hand::*;
use instant_client::durable::Durable;
use instant_client::{ClientOptions, QueuedWrite, Reactor};
use said::Said;
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use support::*;

/// One write a frame, so that each is offered, and answered, by itself.
fn one_by_one() -> ClientOptions {
    let mut options = quick();
    options.max_batch_writes = 1;
    options
}

/// What came of a write its maker waits for: its transaction, or the reason.
async fn outcome(write: QueuedWrite) -> Result<Option<i64>, String> {
    tokio::time::timeout(Duration::from_secs(5), write.confirmed())
        .await
        .expect("answered in time")
        .map_err(|why| why.to_string())
}

fn steps(id: &str, fields: &[(&str, &str)]) -> Value {
    let field = |(name, value): &(&str, &str)| json!(["add-triple", id, attr_id("todos", name), value]);
    let its_own = json!(["add-triple", id, attr_id("todos", "id"), id]);
    Value::Array(std::iter::once(its_own).chain(fields.iter().map(field)).collect())
}

/// The server refuses the write it was offered as the `n`th.
async fn refuse(mock: &Mock, n: usize) {
    let (_, _, sent) = request(mock, "transact", n).await;
    fail(mock, &sent, 400, "permission-denied", "not for you", Value::Null);
}

/// The server's answer to the list over the connection it was asked for on as
/// the `n`th, and the client has it.
async fn answers(reactor: &Reactor, mock: &Mock, n: usize, tx_id: i64) {
    answer(mock, &asking(mock, "todos", n).await, tx_id);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !reactor.liveness().await.queries.iter().any(|query| query.processed_tx_id == Some(tx_id)) {
        assert!(Instant::now() < deadline, "the list never came to transaction {tx_id}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Nobody is told anything of a write for a while: it waits, and shows.
async fn nobody_is_told(reactor: &Reactor, todos: &Rows, shown: &[&str]) {
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0, "told as refused");
    assert!(!reactor.waiting(&[]).await.is_empty(), "not waiting any more");
    assert_eq!(rows_of(&todos.borrow(), "todos"), shown);
}

/// No write waits, none was refused, and none is left on disk.
async fn all_is_settled(reactor: &Reactor, durable: &Durable) {
    eventually("the disk keeps no write", || durable.metrics().commits > 0).await;
    assert!(reactor.waiting(&[]).await.is_empty(), "a write still waits");
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0, "a write was refused");
}

/// How often each of these things was said of a write.
fn times(said: &Said, write: &str) -> [usize; 4] {
    ["refusal-superseded", "refusal-parked", "refusal-awaiting-server-result", "superseded"]
        .map(|what| said.of(&format!("outbox.mutation.{what}"), write).len())
}

/// A client whose list the server answered once with no row, and whose write
/// `t1` was offered over that connection. It ended before the answer: the
/// list is asked for, and the write offered, over a second one.
async fn offered_again(name: &str, mock: &Mock, taken: bool) -> (Reactor, Durable, Rows, QueuedWrite) {
    let (reactor, durable) = open(name, mock, one_by_one()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    answers(&reactor, mock, 0, 1).await;
    let write = reactor.enqueue_write(todo("t1", "mine")).await.expect("held");
    sees(&mut todos, "the write shows", |state| rows_of(state, "todos") == ["t1"]).await;
    request(mock, "transact", 0).await;
    if taken {
        mock.put("todos", "t1", json!({"title": "mine"}));
    }
    mock.send(Ctl::DropAll);
    let (conn, _, _) = request(mock, "transact", 1).await;
    assert_eq!(conn, 1);
    (reactor, durable, todos, write)
}

// ---------------------------------------------------------------------------
// Refused the second time
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_holds_already_is_taken_whatever_it_says_of_a_second_one() {
    let said = Said::by_anyone();
    for rows_first in [true, false] {
        let mock = Mock::start(waiting_for_the_test()).await;
        let (reactor, durable, todos, write) = offered_again(&format!("held-{rows_first}"), &mock, true).await;
        let id = write.event_id().to_string();
        if rows_first {
            answers(&reactor, &mock, 1, 7).await;
            refuse(&mock, 1).await;
        } else {
            refuse(&mock, 1).await;
            nobody_is_told(&reactor, &todos, &["t1"]).await;
            answers(&reactor, &mock, 1, 7).await;
        }
        assert_eq!(outcome(write).await, Ok(Some(7)), "rows first: {rows_first}");
        assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1"]);
        all_is_settled(&reactor, &durable).await;
        // No failure, and still for whoever reads the log to find.
        assert_eq!(times(&said, &id), [1, 0, usize::from(!rows_first), 0], "rows first: {rows_first}");
        let line = &said.of("outbox.mutation.refusal-superseded", &id)[0];
        assert_eq!(line.fields["error_message"], "not for you");
        assert_eq!(line.fields["notice"], "true");
        reactor.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_never_had_is_refused_when_it_comes_again() {
    for rows_first in [true, false] {
        let mock = Mock::start(waiting_for_the_test()).await;
        let (reactor, _durable, mut todos, write) = offered_again(&format!("never-{rows_first}"), &mock, false).await;
        if rows_first {
            answers(&reactor, &mock, 1, 7).await;
            refuse(&mock, 1).await;
        } else {
            refuse(&mock, 1).await;
            nobody_is_told(&reactor, &todos, &["t1"]).await;
            answers(&reactor, &mock, 1, 7).await;
        }
        let why = outcome(write).await.expect_err("refused");
        assert!(why.contains("not for you"), "{why}");
        sees(&mut todos, "the row goes", |state| rows_of(state, "todos").is_empty()).await;
        assert_eq!(reactor.refused_counts().await.unwrap().total, 1);
        reactor.stop().await;
    }
}

/// Several writes go in one frame, and a refusal of the frame says nothing of
/// which one it is about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_a_frame_that_was_taken_every_write_is() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable) = open("a-frame", &mock, quick()).await;
    let _todos = reactor.subscribe(json!({"todos": {}})).await;
    answers(&reactor, &mock, 0, 1).await;
    // The first goes alone; the three behind it, together.
    let first = reactor.enqueue_write(todo("t0", "first")).await.expect("held");
    request(&mock, "transact", 0).await;
    let mut writes = Vec::new();
    for id in ["t1", "t2", "t3"] {
        writes.push(reactor.enqueue_write(todo(id, "mine")).await.expect("held"));
    }
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    assert!(outcome(first).await.is_ok());
    let (_, _, frame) = request(&mock, "transact", 1).await;
    assert_eq!(frame["tx-steps"].as_array().map(Vec::len), Some(6), "three writes in one frame");
    for id in ["t0", "t1", "t2", "t3"] {
        mock.put("todos", id, json!({"title": if id == "t0" { "first" } else { "mine" }}));
    }
    mock.send(Ctl::DropAll);
    answers(&reactor, &mock, 1, 7).await;

    // However often it is asked, the server says no.
    let failing = mock.clone();
    let refusing = tokio::spawn(async move {
        for n in 2.. {
            refuse(&failing, n).await;
        }
    });
    for write in writes {
        assert_eq!(outcome(write).await, Ok(Some(7)));
    }
    refusing.abort();
    all_is_settled(&reactor, &durable).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_was_never_had_in_is_refused_at_once() {
    for limited_first in [false, true] {
        let mock = Mock::start(waiting_for_the_test()).await;
        let (reactor, _durable) = open(&format!("at-once-{limited_first}"), &mock, one_by_one()).await;
        // Nobody has answered the list: rows may still come.
        let _todos = reactor.subscribe(json!({"todos": {}})).await;
        asking(&mock, "todos", 0).await;
        let write = reactor.enqueue_write(todo("t1", "mine")).await.expect("held");
        if limited_first {
            // A limit is said before a write is looked at.
            let (_, _, sent) = request(&mock, "transact", 0).await;
            fail(&mock, &sent, 429, "rate-limited", "too many requests", json!({"retry-after": 0}));
            refuse(&mock, 1).await;
        } else {
            refuse(&mock, 0).await;
        }
        let why = tokio::time::timeout(Duration::from_secs(2), write.confirmed()).await.expect("told at once");
        assert!(why.expect_err("refused").to_string().contains("not for you"));
        reactor.stop().await;
    }
}

/// The server can fail after it has the write in: its answer is as lost as
/// one a dead connection carried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_failed_after_it_had_it_in_is_taken() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable) = open("failed-late", &mock, one_by_one()).await;
    let todos = reactor.subscribe(json!({"todos": {}})).await;
    let write = reactor.enqueue_write(todo("t1", "mine")).await.expect("held");
    let (_, _, sent) = request(&mock, "transact", 0).await;
    mock.put("todos", "t1", json!({"title": "mine"}));
    fail(&mock, &sent, 500, "timeout", "the answer took too long", Value::Null);
    refuse(&mock, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0, "told as refused");
    answers(&reactor, &mock, 0, 7).await;
    assert_eq!(outcome(write).await, Ok(Some(7)));
    assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1"]);
    all_is_settled(&reactor, &durable).await;
    reactor.stop().await;
}

/// The server took what this write says, another device then said something
/// else, and this one says something new, which waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_waits_for_the_later_write_that_says_all_of_it() {
    let said = Said::by_anyone();
    for later_is_taken in [true, false] {
        let mock = Mock::start(waiting_for_the_test()).await;
        let (reactor, _durable, mut todos, older) =
            offered_again(&format!("later-{later_is_taken}"), &mock, false).await;
        let id = older.event_id().to_string();
        let newer = reactor.enqueue_write(todo("t1", "newer")).await.expect("held");
        mock.put("todos", "t1", json!({"title": "another device's"}));
        answers(&reactor, &mock, 1, 7).await;
        refuse(&mock, 1).await;
        // The line goes on: the later write is offered meanwhile.
        request(&mock, "transact", 2).await;
        nobody_is_told(&reactor, &todos, &["t1"]).await;
        assert_eq!(reactor.waiting(&[]).await.len(), 2);

        if later_is_taken {
            // Each connection counts its own writes: the older, the newer.
            mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
            let taken = outcome(newer).await.expect("taken");
            assert!(taken.is_some());
            assert_eq!(outcome(older).await, Ok(taken), "all it says was taken with the later one");
            assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
        } else {
            refuse(&mock, 2).await;
            assert!(outcome(newer).await.is_err());
            assert!(outcome(older).await.is_err(), "nothing says it any more");
            assert_eq!(reactor.refused_counts().await.unwrap().total, 2);
            sees(&mut todos, "what the server holds", |state| {
                state.data().is_some_and(|data| data["todos"][0]["title"] == "another device's")
            })
            .await;
        }
        assert_eq!(times(&said, &id), [0, 1, 0, usize::from(later_is_taken)], "later is taken: {later_is_taken}");
        reactor.stop().await;
    }
}

// ---------------------------------------------------------------------------
// A later write was taken meanwhile
// ---------------------------------------------------------------------------

/// A client that does not wait long for an answer before the next write goes:
/// `earlier` is unanswered, `later` was taken, and the connection ended.
async fn overtaken(name: &str, mock: &Mock, earlier: Value, later: Value) -> (Reactor, Durable, [QueuedWrite; 2]) {
    let options = one_by_one().with_write_answer_timeout(Duration::from_millis(50));
    let (reactor, durable) = open(name, mock, options).await;
    let earlier = reactor.enqueue_write(earlier).await.expect("held");
    request(mock, "transact", 0).await;
    let later = reactor.enqueue_write(later).await.expect("held");
    request(mock, "transact", 1).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    (reactor, durable, [earlier, later])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_value_is_never_offered_again_after_a_newer_one_was_taken() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable, [earlier, later]) = overtaken(
        "overtaken",
        &mock,
        steps("t1", &[("title", "older"), ("status", "open")]),
        steps("t1", &[("title", "newer")]),
    )
    .await;
    assert!(outcome(later).await.is_ok());
    mock.send(Ctl::DropAll);
    let (conn, _, sent) = request(&mock, "transact", 2).await;
    assert_eq!(conn, 1);
    assert_eq!(sent["tx-steps"], steps("t1", &[("status", "open")]), "only what the later one did not say");
    // The same is on disk, for a process after this one.
    let id = earlier.event_id().to_string();
    let kept = durable.read(move |tx| tx.held_write(&id)).await.expect("read").expect("held");
    let kept: Value = serde_json::from_str(&kept.steps).expect("steps");
    assert_eq!(kept, steps("t1", &[("status", "open")]));

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    assert!(outcome(earlier).await.is_ok());
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_with_nothing_left_to_say_is_taken_with_the_later_one() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable, [earlier, later]) =
        overtaken("nothing-left", &mock, todo("t1", "older"), steps("t1", &[("title", "newer"), ("status", "done")])).await;
    let taken = outcome(later).await.expect("taken");
    assert_eq!(outcome(earlier).await, Ok(taken));
    all_is_settled(&reactor, &durable).await;
    mock.send(Ctl::DropAll);
    eventually("a second connection", || mock.conn_count() == 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(heard(&mock, "transact").len(), 2, "offered again after all");
    reactor.stop().await;
}

/// It is on the screen as it is with the server: the newer value, and what
/// the earlier write said beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_shows_is_the_newer_value_all_along() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let options = one_by_one().with_write_answer_timeout(Duration::from_millis(50));
    let (reactor, _durable) = open("shows-newer", &mock, options).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    answers(&reactor, &mock, 0, 1).await;
    let _earlier = reactor.enqueue_write(steps("t1", &[("title", "older"), ("status", "open")])).await.expect("held");
    request(&mock, "transact", 0).await;
    let later = reactor.enqueue_write(steps("t1", &[("title", "newer")])).await.expect("held");
    request(&mock, "transact", 1).await;
    let both = |state: &instant_client::QueryState| {
        state.data().is_some_and(|data| {
            let row = &data["todos"][0];
            row["title"] == "newer" && row["status"] == "open"
        })
    };
    sees(&mut todos, "both writes", both).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    assert!(outcome(later).await.is_ok());
    assert!(both(&todos.borrow()), "once the later one was taken: {:?}", todos.borrow().data());

    // The server's row has the newer title and not the status.
    mock.put("todos", "t1", json!({"title": "newer"}));
    mock.send(Ctl::DropAll);
    answers(&reactor, &mock, 1, 200).await;
    assert!(both(&todos.borrow()), "over the server's own row: {:?}", todos.borrow().data());
    reactor.stop().await;
}

/// A maker that waits for its write takes it back by no longer waiting. It
/// still does once a later write has said part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_said_in_part_is_still_its_makers_to_take_back() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let options = one_by_one().with_write_answer_timeout(Duration::from_millis(50));
    let (reactor, durable) = open("taken-back-in-part", &mock, options).await;
    let reactor = std::sync::Arc::new(reactor);
    let maker = tokio::spawn({
        let reactor = reactor.clone();
        async move { reactor.transact(steps("t1", &[("title", "older"), ("status", "open")])).await }
    });
    request(&mock, "transact", 0).await;
    let later = reactor.enqueue_write(steps("t1", &[("title", "newer")])).await.expect("held");
    request(&mock, "transact", 1).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    assert!(outcome(later).await.is_ok());
    let waiting = reactor.waiting(&[]).await;
    assert_eq!(waiting.len(), 1, "the earlier one still has its status to say");

    maker.abort();
    assert!(maker.await.is_err_and(|ended| ended.is_cancelled()));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !reactor.waiting(&[]).await.is_empty() {
        assert!(Instant::now() < deadline, "it waits though its maker does not");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    all_is_settled(&reactor, &durable).await;
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Another process, and no answer at all
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_an_earlier_process_offered_is_taken_when_the_server_holds_it() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable) = open("earlier-process", &mock, one_by_one()).await;
    let made = reactor.enqueue_write(todo("t1", "mine")).await.expect("held").event_id().to_string();
    request(&mock, "transact", 0).await;
    mock.put("todos", "t1", json!({"title": "mine"}));
    reactor.stop().await;
    drop(reactor);

    let config = instant_client::ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let next = Reactor::open(config, one_by_one(), durable).await.expect("open the client");
    let mut told = next.earlier_answers().await;
    let _todos = next.subscribe(json!({"todos": {}})).await;
    next.start().await.expect("start");
    refuse(&mock, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(next.refused_counts().await.unwrap().total, 0, "told as refused");
    answers(&next, &mock, 0, 7).await;
    let answer = tokio::time::timeout(Duration::from_secs(5), told.recv()).await.expect("told in time").expect("told");
    assert_eq!(answer.event_id, made);
    assert_eq!(answer.outcome.expect("taken"), Some(7));
    next.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_nobody_answers_is_offered_again_over_a_new_connection() {
    let said = Said::by_anyone();
    let mock = Mock::start(waiting_for_the_test()).await;
    // Longer than a busy machine may be with this test's answers.
    let limit = Duration::from_secs(2);
    let options =
        one_by_one().with_write_answer_timeout(Duration::from_millis(50)).with_write_answer_limit(limit);
    let (reactor, _durable) = open("no-answer", &mock, options).await;
    // The limit counts from when the client sends, which a busy server reads
    // a little later.
    let made = Instant::now();
    let write = reactor.enqueue_write(todo("t1", "mine")).await.expect("held");
    let (conn, again, _) = request(&mock, "transact", 1).await;
    assert_eq!(conn, 1, "the first connection had its chance");
    assert!(again - made >= limit, "offered again {:?} after it was made", again - made);
    let late = |write: &QueuedWrite| said.of("outbox.mutation.ack-timeout-batch", &write.event_id().to_string());
    assert_eq!(late(&write).len(), 1, "said once: {:?}", late(&write));
    assert_eq!(late(&write)[0].level, tracing::Level::WARN);
    assert_eq!(late(&write)[0].fields["expired_count"], "1");
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    assert!(outcome(write).await.is_ok());

    // One that is answered late, and in time, costs no connection.
    let slow = reactor.enqueue_write(todo("t2", "slow")).await.expect("held");
    request(&mock, "transact", 2).await;
    tokio::time::sleep(limit / 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    let id = slow.event_id().to_string();
    assert!(outcome(slow).await.is_ok());
    tokio::time::sleep(limit).await;
    assert_eq!(mock.conn_count(), 2);
    assert!(said.of("outbox.mutation.ack-timeout-batch", &id).is_empty());
    reactor.stop().await;
}
