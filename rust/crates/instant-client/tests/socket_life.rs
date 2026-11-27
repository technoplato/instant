//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  THE SOCKET'S LIFE                                                          │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The socket's life: a drop, a close frame, a hung peer, a refused init.     │
//! │                                                                             │
//! │  Probes t01 to t04 against the fake server. A tool                          │
//! │  that depends on a subscription must get it back after every one of these,  │
//! │  and must be able to tell that it is offline while it is.                   │
//! │                                                                             │
//! │  WHY: the client never reconnected. After a drop it read Authenticated      │
//! │  forever and its subscribers heard nothing more (audit M1, M5).             │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/socket_life.rs                               │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::reactor::ConnectionStatus;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next()).await.ok().flatten()
}

/// Wait up to `ms` for a condition, polling every 20 ms; returns when it held.
async fn wait_until(ms: u64, mut f: impl FnMut() -> bool) -> Option<Duration> {
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_millis(ms) {
        if f() {
            return Some(t0.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t01_dropped_socket_reconnects() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut s, 5000).await.expect("first result");
    let before = client.connection_status();
    mock.send(Ctl::DropAll);
    let m2 = mock.clone();
    let reconnect = wait_until(10_000, move || m2.conn_count() >= 2).await;
    // The subscription is asked for again on the new socket.
    let m3 = mock.clone();
    wait_until(3000, move || m3.frames_with_op("add-query").iter().any(|(c, _)| *c == 1)).await;
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let mut after_change = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match next_within(&mut s, 500).await {
            Some(v) if row_ids(&v, "todos") == vec!["t1", "t2"] => {
                after_change = Some(v);
                break;
            }
            _ => {}
        }
    }
    println!(
        "MEASURED t01 first={:?} status_before={:?} status_after={:?} connections={} reconnect_after={:?} server_saw={:?} result_after_change={:?}",
        row_ids(&first, "todos"),
        before,
        client.connection_status(),
        mock.conn_count(),
        reconnect,
        mock.conns()[0].ended.as_ref().map(|e| e.1.clone()),
        after_change.as_ref().map(|v| row_ids(v, "todos"))
    );
    assert!(reconnect.is_some(), "no reconnect within 10 s of the server dropping the socket");
    assert!(
        after_change.is_some(),
        "after the reconnect the subscriber never got the row added on the server"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t02_server_close_frame_reconnects() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first result");
    mock.send(Ctl::CloseAll);
    let m2 = mock.clone();
    let reconnect = wait_until(10_000, move || m2.conn_count() >= 2).await;
    println!(
        "MEASURED t02 status_after_close_frame={:?} connections={} reconnect_after={:?}",
        client.connection_status(),
        mock.conn_count(),
        reconnect
    );
    assert!(reconnect.is_some(), "no reconnect within 10 s of a server close frame");
}

/// With the default timing (a ping every 5 s, dead after 15 s without a
/// frame), a peer that goes silent must be noticed by 17 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t03_hung_peer_is_noticed() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first result");
    mock.send(Ctl::HangAll);
    tokio::time::sleep(Duration::from_secs(17)).await;
    let st = client.connection_status();
    println!(
        "MEASURED t03 status_17s_after_peer_hung={:?} connections={}",
        st,
        mock.conn_count()
    );
    assert!(
        mock.conn_count() >= 2 || !matches!(st, ConnectionStatus::Authenticated),
        "a peer silent for 17 s still reads Authenticated and nothing reconnects"
    );
}

/// `change_current_user` forces a reconnect: each connection asks for the
/// subscription once, and the subscriber is not told its rows are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t04_forced_reconnect_asks_for_each_subscription_once() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut s, 5000).await.expect("first result");
    client.change_current_user(None).await.expect("reconnect");
    let m2 = mock.clone();
    wait_until(3000, move || m2.frames_with_op("add-query").iter().any(|(c, _)| *c == 1)).await;
    let after = next_within(&mut s, 1000).await;
    let per_conn: Vec<usize> = (0..mock.conn_count())
        .map(|c| mock.frames_with_op("add-query").iter().filter(|(i, _)| *i == c).count())
        .collect();
    println!(
        "MEASURED t04 first={:?} after_reconnect={:?} add_query_per_connection={:?}",
        row_ids(&first, "todos"),
        after.as_ref().map(|v| row_ids(v, "todos")),
        per_conn
    );
    assert_eq!(per_conn, vec![1, 1], "one add-query on each connection");
    if let Some(v) = after {
        assert_eq!(row_ids(&v, "todos"), vec!["t1"], "the subscriber was told its row is gone");
    }
}

/// A refused init (a bad or revoked admin token) is an answer, not a timeout:
/// the caller is told within seconds, in the server's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_init_is_reported_at_once() {
    let mock = Mock::start(Opts {
        refuse_init: Some("Record not found: app-admin-token".into()),
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let t0 = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), InstantAsync::new(cfg)).await;
    println!(
        "MEASURED refused_init answered_in={:?} result={}",
        t0.elapsed(),
        match &result {
            Ok(Ok(_)) => "connected".to_string(),
            Ok(Err(e)) => format!("Err({e})"),
            Err(_) => "still waiting after 5 s".to_string(),
        }
    );
    let err = match result {
        Ok(Err(e)) => e.to_string(),
        Ok(Ok(_)) => panic!("a refused init connected"),
        Err(_) => panic!("a refused init was not reported within 5 s"),
    };
    assert!(
        err.contains("app-admin-token"),
        "the error does not carry the server's reason: {err}"
    );
}
