//! ┌───────────────────────────────────────────────────────────────────────────────┐
//! │  REQUEST IDS                                                                  │
//! ├───────────────────────────────────────────────────────────────────────────────┤
//! │  Errors and write results reach their own callers.                            │
//! │                                                                               │
//! │  Probes t09 and t10 against the fake server, which                          │
//! │  echoes a request's `client-event-id` on its reply as the real server does.   │
//! │                                                                               │
//! │  WHY: the client put no id on any message. Any `error` failed the newest      │
//! │  pending write, and results were handed out newest-first: a write the server  │
//! │  refused came back Ok, and the one it accepted came back Err (audit M3, M4).  │
//! │                                                                               │
//! │  HISTORY: git log --oneline --follow --                                       │
//! │    crates/instant-client/tests/request_ids.rs                                 │
//! └───────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ClientOptions, ConnectionConfig, InstantAsync, Reactor};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

type WriteResult = Result<Result<instant_client::Result<Option<i64>>, tokio::task::JoinError>, tokio::time::error::Elapsed>;

fn shown(r: &WriteResult) -> String {
    match r {
        Ok(Ok(Ok(v))) => format!("Ok({v:?})"),
        Ok(Ok(Err(e))) => format!("Err({e})"),
        Ok(Err(e)) => format!("join error {e}"),
        Err(_) => "still waiting".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t09_refused_query_fails_no_unrelated_write() {
    let mock = Mock::start(Opts {
        error_for_ns: Some("bad".into()),
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let client = Arc::new(connect(&mock).await);
    let c = client.clone();
    let write = tokio::spawn(async move {
        c.transact(&json!([["add-triple", "x1", attr_id("todos", "title"), "A"]])).await
    });
    tokio::time::sleep(ms(300)).await;
    let mut bad = client.subscribe(&json!({"bad": {}})).await;
    let bad_result = tokio::time::timeout(ms(2000), bad.next()).await;
    let write_result: WriteResult = tokio::time::timeout(Duration::from_secs(3), write).await;
    println!(
        "MEASURED t09 the_write_the_server_never_answered_resolved_as={} refused_query_subscriber_got={bad_result:?}",
        shown(&write_result)
    );
    assert!(
        write_result.is_err(),
        "a refused query resolved an unrelated, unanswered write as {}",
        shown(&write_result)
    );
    assert!(
        matches!(&bad_result, Ok(Some(Err(e))) if e.to_string().contains("bad query on bad")),
        "the refused query's subscriber should get an error item carrying the server's reason, got {bad_result:?}"
    );
}

/// A refused one-shot query returns Err immediately, and an unrouted reply
/// fails no pending write and increments the unrouted counter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_oneshot_query_and_unrouted_reply_are_handled_cleanly() {
    let mock = Mock::start(Opts {
        error_for_ns: Some("bad".into()),
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let client = Arc::new(connect(&mock).await);

    // One-shot query refusal returns Err carrying the server's message.
    let err = tokio::time::timeout(Duration::from_secs(3), client.query(&json!({"bad": {}})))
        .await
        .expect("refused one-shot query should not hang")
        .expect_err("refused query must return Err");
    assert!(
        err.to_string().contains("bad query on bad"),
        "unexpected error: {err}"
    );

    // An unrouted error or transact-ok never steals a pending write and is counted.
    let c = client.clone();
    let write = tokio::spawn(async move {
        c.transact(&json!([["add-triple", "x2", attr_id("todos", "title"), "stay"]])).await
    });
    tokio::time::sleep(ms(200)).await;
    mock.send(Ctl::SendRaw(json!({
        "op": "error",
        "status": 400,
        "client-event-id": "unknown-event-id",
        "message": "belongs to nobody"
    })));
    mock.send(Ctl::SendRaw(json!({
        "op": "transact-ok",
        "client-event-id": "unknown-tx-id",
        "tx-id": 999
    })));
    tokio::time::sleep(ms(300)).await;
    assert!(!write.is_finished(), "an unrouted reply must never resolve an unrelated pending write");
    let live = client.liveness().await;
    assert_eq!(live.counters.unrouted_replies, 2, "both unrouted replies should be counted");

    // Now accept the real write and confirm it completes normally.
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    let res = tokio::time::timeout(Duration::from_secs(3), write).await;
    assert!(matches!(res, Ok(Ok(Ok(Some(_))))), "real write should succeed: {res:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t10_write_results_go_to_their_own_callers() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let client = Arc::new(connect(&mock).await);
    let c = client.clone();
    let a = tokio::spawn(async move {
        c.transact(&json!([["add-triple", "xa", attr_id("todos", "title"), "A"]])).await
    });
    tokio::time::sleep(ms(300)).await;
    let c = client.clone();
    let b = tokio::spawn(async move {
        c.transact(&json!([["add-triple", "xb", attr_id("todos", "title"), "B"]])).await
    });
    tokio::time::sleep(ms(300)).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false }); // the server refuses A
    tokio::time::sleep(ms(500)).await;
    let a_done = a.is_finished();
    let b_done = b.is_finished();
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true }); // and accepts B
    let a_res: WriteResult = tokio::time::timeout(Duration::from_secs(3), a).await;
    let b_res: WriteResult = tokio::time::timeout(Duration::from_secs(3), b).await;
    println!(
        "MEASURED t10 after_refusing_A: A_finished={a_done} B_finished={b_done}; A(refused)={} B(accepted)={}",
        shown(&a_res),
        shown(&b_res)
    );
    assert!(a_done && !b_done, "refusing A must end A and leave B waiting");
    assert!(
        matches!(&a_res, Ok(Ok(Err(e))) if e.to_string().contains("transact #0 refused")),
        "the refused write A was reported as {}",
        shown(&a_res)
    );
    assert!(matches!(b_res, Ok(Ok(Ok(Some(_))))), "the accepted write B was reported as {}", shown(&b_res));
}

/// Every message the client sends carries its own `client-event-id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_message_carries_its_own_client_event_id() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;
    let _todos = client.subscribe(&json!({"todos": {}})).await;
    let _room = client.join_room_with_presence("daemon", "mac", Some(json!({"status": "up"}))).await;
    client.publish_presence("daemon", "mac", &json!({"status": "busy"})).await;
    let _ = client.transact(&json!([["add-triple", "x1", attr_id("todos", "title"), "A"]])).await;
    client.leave_room("daemon", "mac").await;
    tokio::time::sleep(ms(300)).await;
    let frames: Vec<Value> = mock.conns()[0].frames.iter().map(|(_, f)| f.clone()).collect();
    let ops: Vec<&str> = frames.iter().map(|f| f["op"].as_str().unwrap_or("?")).collect();
    let ids: Vec<Option<&str>> = frames.iter().map(|f| f.get("client-event-id").and_then(|i| i.as_str())).collect();
    println!("MEASURED ops={ops:?} ids_present={:?}", ids.iter().map(|i| i.is_some()).collect::<Vec<_>>());
    // Each of the six once, `init` first. A write made while the session opens may go out ahead of a question asked
    // before it: the writes held till then take their place in the queue at that moment.
    assert_eq!(ops[0], "init");
    let mut each = ops.clone();
    each.sort_unstable();
    assert_eq!(each, vec!["add-query", "init", "join-room", "leave-room", "set-presence", "transact"]);
    for (op, id) in ops.iter().zip(&ids) {
        assert!(id.is_some_and(|i| !i.is_empty()), "the {op} message carries no client-event-id");
    }
    let mut unique: Vec<&str> = ids.iter().flatten().copied().collect();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), frames.len(), "two messages shared an id");
}

/// A write and a subscription made while the server is down are each sent
/// once when it comes up, not once from the queue and once more from what the
/// client holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_asked_while_offline_is_sent_once() {
    let addr = Mock::free_addr().await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{addr}/runtime/session"));
    let options = ClientOptions::default().with_backoff(ms(50), ms(100));
    let reactor = Arc::new(Reactor::with_options(cfg, options));
    reactor.start().await.expect("start");
    tokio::time::sleep(ms(200)).await;
    let _todos = reactor.subscribe(json!({"todos": {}})).await;
    let r = reactor.clone();
    let write = tokio::spawn(async move {
        r.transact(json!([["add-triple", "x1", attr_id("todos", "title"), "A"]])).await
    });
    tokio::time::sleep(ms(200)).await;

    let mock = Mock::start_at(addr, Opts::default()).await;
    let result = tokio::time::timeout(Duration::from_secs(5), write).await;
    tokio::time::sleep(ms(300)).await;
    let transacts = mock.frames_with_op("transact").len();
    let add_queries = mock.frames_with_op("add-query").len();
    println!("MEASURED after the server came up: transact_frames={transacts} add_query_frames={add_queries} write={result:?}");
    assert_eq!(transacts, 1, "the write was sent {transacts} times");
    assert_eq!(add_queries, 1, "the subscription was asked for {add_queries} times");
    assert!(matches!(result, Ok(Ok(Ok(Some(_))))), "the write should be confirmed: {result:?}");
    reactor.stop().await;
}
