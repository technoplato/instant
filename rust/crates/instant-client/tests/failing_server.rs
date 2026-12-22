//! A server that is up and cannot, or will not, do what it is asked: a write
//! it fails for a while, a limit on how often it may be asked, a query it
//! cannot run just now, a query it refuses, a query it has not come to yet.
//!
//! What passes is tried again on the connection that is open, for as long as
//! it takes, and nothing is given up or taken off the screen for it. What is
//! refused is told to whoever asked, beside the rows they already hold.
//!
//! The server here answers no query by itself: each test gives the answer it
//! is about, to the request it is about.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
mod support;

use by_hand::*;
use instant_client::{ClientError, Failure, MutationError, Reactor};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use support::*;

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_cannot_take_now_is_offered_until_it_takes_it() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable) = open("offered", &mock, quick()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    // The answer is kept on disk too: its commit stands before the write's.
    answer(&mock, &asking(&mock, "todos", 0).await, 1);
    sees(&mut todos, "the server's answer", |state| state.data().is_some()).await;

    let write = reactor.enqueue_write(todo("t1", "kept")).await.expect("held");
    sees(&mut todos, "the write shows", |state| rows_of(state, "todos") == ["t1"]).await;
    let (_, _, first) = request(&mock, "transact", 0).await;
    let before = durable.metrics();
    for attempt in 0..8 {
        let (_, _, sent) = request(&mock, "transact", attempt).await;
        assert_eq!(sent, first, "the same write under the same id");
        fail(&mock, &sent, 500, "sql-exception", "the database is restarting", Value::Null);
    }

    // A ninth time, over the connection it was first sent over. Nothing was
    // made of the eight: no refusal, no word on disk, and the row stands.
    let (conn, _, _) = request(&mock, "transact", 8).await;
    assert_eq!(conn, 0);
    assert_eq!(durable.metrics().since(&before).commits, 0, "a failure in passing is not written down");
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
    assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1"]);

    mock.send(Ctl::ReplyTransact { idx: 8, ok: true });
    let taken = tokio::time::timeout(Duration::from_secs(5), write.confirmed()).await.expect("answered in time");
    assert!(taken.expect("taken").is_some());
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waits_as_long_as_the_server_says_also_over_a_new_connection() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, _durable) = open("limited", &mock, quick()).await;
    let _write = reactor.enqueue_write(todo("t1", "kept")).await.expect("held");
    let a_second = json!({"retry-after": 1});

    let (_, _, sent) = request(&mock, "transact", 0).await;
    let limited_at = Instant::now();
    fail(&mock, &sent, 400, "rate-limited", "too many requests", a_second.clone());
    let (_, again_at, sent) = request(&mock, "transact", 1).await;
    let waited = again_at - limited_at;
    assert!(waited >= Duration::from_millis(990), "sent again {waited:?} after a limit of a second");

    let limited_at = Instant::now();
    fail(&mock, &sent, 400, "rate-limited", "too many requests", a_second);
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.send(Ctl::DropAll);
    let (conn, again_at, _) = request(&mock, "transact", 2).await;
    let waited = again_at - limited_at;
    assert_eq!(conn, 1);
    assert!(waited >= Duration::from_millis(990), "sent again {waited:?} after a limit of a second");
    reactor.stop().await;
}

/// Which rule, which record, and what to look for in the server's own
/// records: a refusal says it once, and an app's log is where it is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_is_told_in_all_the_servers_words() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, _durable) = open("all-its-words", &mock, quick()).await;
    let mut listens = reactor.subscribe_mutation_errors().await.expect("nobody listens yet");
    let hint = json!({"expected": "perms-pass?", "input": ["add-triple", "t1", "a-todos-title", "no"]});
    let mut offers = 0;
    // The first time it is offered, and after the server failed it once and
    // may have had it in.
    for offered_before in [false, true] {
        let write = reactor.enqueue_write(todo("t1", "no")).await.expect("held");
        let id = write.event_id().to_string();
        if offered_before {
            let (_, _, sent) = request(&mock, "transact", offers).await;
            fail(&mock, &sent, 500, "sql-exception", "the database is restarting", Value::Null);
            offers += 1;
        }
        let (_, _, sent) = request(&mock, "transact", offers).await;
        offers += 1;
        mock.send(Ctl::SendRaw(json!({
            "op": "error",
            "client-event-id": sent["client-event-id"],
            "original-event": sent,
            "status": 400,
            "type": "permission-denied",
            "message": "Permission denied: not perms-pass?",
            "hint": hint,
            "trace-id": "4bf92f3577b34da6a3ce929d0e0e4736",
        })));

        let limit = Duration::from_secs(5);
        let heard = tokio::time::timeout(limit, listens.recv()).await.expect("told in time").expect("a refusal");
        let told = tokio::time::timeout(limit, write.confirmed()).await.expect("answered in time");
        let all_of_it = MutationError {
            event_id: heard.event_id,
            client_event_id: id,
            failure: Failure::PermissionDenied,
            status: Some(400),
            server_type: Some("permission-denied".into()),
            message: "Permission denied: not perms-pass?".into(),
            hint: Some(hint.clone()),
            trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
            offered_before,
        };
        assert_eq!(heard, all_of_it);
        let Err(ClientError::Refused(refusal)) = told else { panic!("its maker is told {told:?}") };
        assert_eq!(*refusal, all_of_it, "its maker is told the same");
    }
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

/// A client that holds the server's answer to the query on `todos` (one row,
/// `t1`), and has just been asked for it again over a second connection.
async fn asked_again(name: &str, mock: &Mock) -> (Reactor, Rows) {
    mock.put("todos", "t1", json!({"title": "one"}));
    let (reactor, _durable) = open(name, mock, quick()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    answer(mock, &asking(mock, "todos", 0).await, 1);
    sees(&mut todos, "the server's row", |state| rows_of(state, "todos") == ["t1"]).await;
    mock.send(Ctl::DropAll);
    asking(mock, "todos", 1).await;
    (reactor, todos)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_the_server_cannot_run_now_keeps_its_rows_and_is_asked_for_again() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, mut todos) = asked_again("query-fails-for-now", &mock).await;

    for attempt in 1..=3 {
        let (conn, asked) = asking(&mock, "todos", attempt).await;
        assert_eq!(conn, 1, "asked again over the connection that is open");
        fail(&mock, &asked, 503, "sql-exception", "the database is restarting", Value::Null);
        sees(&mut todos, "the failure is told", |state| {
            told(state).is_some_and(|why| why.contains("the database is restarting"))
        })
        .await;
        assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1"], "the rows stand beside the failure");
    }

    mock.put("todos", "t2", json!({"title": "two"}));
    answer(&mock, &asking(&mock, "todos", 4).await, 2);
    sees(&mut todos, "the answer, and no failure any more", |state| {
        rows_of(state, "todos") == ["t1", "t2"] && told(state).is_none()
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_the_server_refuses_keeps_its_rows_and_waits_for_a_new_connection() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, mut todos) = asked_again("query-refused", &mock).await;

    let (_, asked_for) = asking(&mock, "todos", 1).await;
    fail(&mock, &asked_for, 400, "permission-denied", "not for you", Value::Null);
    sees(&mut todos, "the refusal is told", |state| told(state).is_some_and(|why| why.contains("not for you"))).await;
    assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1"]);
    // Many times the longest pause between two attempts: the same question
    // would get the same answer.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(asked(&mock, "todos").len(), 2);

    mock.send(Ctl::DropAll);
    answer(&mock, &asking(&mock, "todos", 2).await, 2);
    sees(&mut todos, "the answer, and no refusal any more", |state| {
        rows_of(state, "todos") == ["t1"] && told(state).is_none()
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_this_device_writes_shows_in_a_query_the_server_failed() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, mut todos) = asked_again("write-under-a-failure", &mock).await;
    let (_, asked_for) = asking(&mock, "todos", 1).await;
    fail(&mock, &asked_for, 400, "permission-denied", "not for you", Value::Null);
    sees(&mut todos, "the refusal is told", |state| told(state).is_some()).await;

    let _write = reactor.enqueue_write(todo("t2", "mine")).await.expect("held");
    sees(&mut todos, "the write beside the rows", |state| rows_of(state, "todos") == ["t1", "t2"]).await;
    assert!(
        told(&todos.borrow()).is_some_and(|why| why.contains("not for you")),
        "a write made here says nothing of the server's refusal: {:?}",
        told(&todos.borrow())
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_refused_from_the_start_shows_what_this_device_writes() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, _durable) = open("refused-from-the-start", &mock, quick().with_local_answers(true)).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    let (_, asked_for) = asking(&mock, "todos", 0).await;
    fail(&mock, &asked_for, 400, "permission-denied", "not for you", Value::Null);
    sees(&mut todos, "the refusal is told", |state| told(state).is_some()).await;

    let _write = reactor.enqueue_write(todo("t2", "mine")).await.expect("held");
    sees(&mut todos, "the write, and the refusal beside it", |state| {
        rows_of(state, "todos") == ["t2"] && told(state).is_some_and(|why| why.contains("not for you"))
    })
    .await;
    reactor.stop().await;
}

/// The server says how far through its transactions it has come once for the
/// whole session. That says something of the queries it has answered over
/// this connection, and nothing of one it has failed or not come to: such a
/// query's rows are older, and a write they lack stays on top of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_took_stays_in_a_list_it_has_not_answered_yet() {
    for failed in [false, true] {
        let mock = Mock::start(Opts { drop_add_query_ok: true, ..Opts::default() }).await;
        let (reactor, mut todos) = asked_again(&format!("not-answered-yet-{failed}"), &mock).await;
        let mut notes = reactor.subscribe(json!({"notes": {}})).await;
        answer(&mock, &asking(&mock, "notes", 0).await, 1);
        sees(&mut notes, "the other query is answered", |state| state.query_data().is_some_and(|data| data.from_server())).await;
        if failed {
            let (_, asked_for) = asking(&mock, "todos", 1).await;
            fail(&mock, &asked_for, 400, "permission-denied", "not for you", Value::Null);
            sees(&mut todos, "the refusal is told", |state| told(state).is_some()).await;
        }

        let write = reactor.enqueue_write(todo("t2", "taken")).await.expect("held");
        let taken = tokio::time::timeout(Duration::from_secs(5), write.confirmed()).await.expect("answered in time");
        let tx_id = taken.expect("taken").expect("the transaction's number");
        assert_eq!(rows_of(&todos.borrow(), "todos"), ["t1", "t2"]);

        mock.send(Ctl::RefreshWithTx { only: vec!["notes".into()], tx_id });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let live = reactor.liveness().await;
            let of_notes = live.queries.iter().find(|query| query.query.get("notes").is_some()).expect("the query");
            if of_notes.processed_tx_id == Some(tx_id) {
                break;
            }
            assert!(Instant::now() < deadline, "the other query never came to transaction {tx_id}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            rows_of(&todos.borrow(), "todos"),
            ["t1", "t2"],
            "a row the server took is gone from a list it has not answered (failed: {failed})"
        );
        reactor.stop().await;
    }
}
