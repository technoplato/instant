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
use instant_client::{Carried, ClientOptions, ConnectionConfig, ConnectionEvent, InstantAsync, Reactor};
use instant_core::instatx::tx;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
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

/// What the client says of its traffic is what the server saw: the same
/// messages by their kind, over both connections, and every byte of their
/// text, which is what the client's socket counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_traffic_is_what_the_server_saw_over_every_connection() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let page = json!({"todos": {"$": {"limit": 5, "where": {"title": "a"}}}});
    let mut s = client.subscribe(&page).await;
    next_within(&mut s, 5000).await.expect("first result");
    let write = tx("todos", "t2").update(instant_core::value::Value::from(json!({"title": "a"})));
    client.transact_chunks(std::slice::from_ref(&write)).await.expect("the write is taken");
    mock.send(Ctl::Refresh { only: vec![] });
    let answers = || client.reactor().traffic().answers["todos/5[title]"].messages;
    wait_until(3000, || answers() == 2).await.expect("a first answer and a refresh");
    client.change_current_user(None).await.expect("reconnect");
    wait_until(3000, || answers() == 3).await.expect("the first answer on the second connection");

    let traffic = client.reactor().traffic();
    let mut heard = BTreeMap::<String, u64>::new();
    for (_, frame) in mock.conns().iter().flat_map(|c| &c.frames) {
        *heard.entry(frame["op"].as_str().unwrap().to_owned()).or_default() += 1;
    }
    let messages = |counts: &BTreeMap<String, Carried>| {
        counts.iter().map(|(op, carried)| (op.clone(), carried.messages)).collect::<Vec<_>>()
    };
    assert_eq!(messages(&traffic.sent), heard.into_iter().collect::<Vec<_>>());
    let came = [("add-query-ok", 2), ("init-ok", 2), ("refresh-ok", 1), ("transact-ok", 1)];
    assert_eq!(messages(&traffic.received), came.map(|(op, n)| (op.to_owned(), n)));

    let bytes =
        |counts: &BTreeMap<String, Carried>| counts.values().map(|carried| carried.bytes).sum::<u64>();
    let socket = client.liveness().await.socket;
    assert_eq!(bytes(&traffic.sent), socket.text_bytes_out);
    assert_eq!(bytes(&traffic.received), socket.text_bytes_in);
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

// ------------------------------------------------ a caller's own timing

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Fast timing for tests: ping every 100 ms, dead after 400 ms of silence,
/// retry after 50 ms doubling to 200 ms.
fn fast() -> ClientOptions {
    ClientOptions::default()
        .with_liveness(ms(100), ms(400))
        .with_backoff(ms(50), ms(200))
}

async fn connect_fast(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::with_options(cfg, fast()).await.expect("connect to the fake server")
}

/// Everything a status receiver shows from now until `until` holds or `ms`
/// pass, in order (a watch keeps only the latest, so fast changes can merge).
async fn statuses_until(
    rx: &mut tokio::sync::watch::Receiver<ConnectionStatus>,
    ms: u64,
    until: impl Fn(&ConnectionStatus) -> bool,
) -> Vec<ConnectionStatus> {
    let mut seen = vec![rx.borrow_and_update().clone()];
    let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
    while !until(seen.last().unwrap()) {
        match tokio::time::timeout_at(deadline, rx.changed()).await {
            Ok(Ok(())) => seen.push(rx.borrow_and_update().clone()),
            _ => break,
        }
    }
    seen
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hung_peer_is_noticed_by_silence_and_the_status_says_so() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect_fast(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first result");
    let mut status = client.subscribe_connection_status();
    let t0 = Instant::now();
    mock.send(Ctl::HangAll);
    let seen = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    let noticed_after = t0.elapsed();
    let errored = seen.last().cloned();
    let back = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    println!(
        "MEASURED hung peer (silence timeout 400 ms): noticed_after={noticed_after:?} status={errored:?} then={back:?} connections={}",
        mock.conn_count()
    );
    match errored {
        Some(ConnectionStatus::Errored(reason)) => {
            assert!(reason.detail.contains("no frame"), "the reason should name the silence: {reason}")
        }
        other => panic!("a hung peer was not reported as Errored within 3 s: {other:?}"),
    }
    assert!(noticed_after >= ms(350), "declared dead before the silence timeout: {noticed_after:?}");
    assert_eq!(back.last(), Some(&ConnectionStatus::Authenticated), "it reconnects after a hang");
    // Errored until it succeeds: nothing but Errored and Authenticated in between.
    assert!(
        back.iter().all(|s| matches!(s, ConnectionStatus::Errored(_) | ConnectionStatus::Authenticated)),
        "the status left Errored before the reconnect succeeded: {back:?}"
    );
    assert_eq!(mock.conn_count(), 2);
}

/// A fake server on a thread of its own: it goes on while the test's own
/// thread stands still.
fn server_on_its_own_thread(opts: Opts) -> Mock {
    let (told, mock) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            told.send(Mock::start(opts).await).unwrap();
            std::future::pending::<()>().await
        })
    });
    mock.recv().expect("the fake server started")
}

/// The whole program stands still for longer than a silent server is waited
/// for: an app in the background, or one with a long piece of work to do. The
/// server answered all the while, and what it said waits unread. That is no
/// silence of the server's: the connection is kept.
#[tokio::test]
async fn a_client_that_stood_still_keeps_a_server_that_did_not() {
    let mock = server_on_its_own_thread(Opts::default());
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect_fast(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first result");
    // Which of several things that are due it does first is chance: more than
    // one try.
    for time in 1..=12 {
        std::thread::sleep(ms(600));
        tokio::time::sleep(ms(60)).await;
        assert_eq!(
            mock.conn_count(),
            1,
            "given up after the client stood still for the {time}. time: {:?}",
            client.connection_status()
        );
    }
    // And it is the connection the lists hear from.
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let after = next_within(&mut s, 5000).await.expect("a refresh over the connection it kept");
    assert_eq!(row_ids(&after, "todos"), vec!["t1", "t2"]);
}

/// The same while the server's answer to the hello is on its way.
#[tokio::test]
async fn a_client_that_stood_still_after_its_hello_takes_the_answer() {
    for time in 1..=12 {
        let mock = server_on_its_own_thread(Opts::default());
        let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
        // As long as a connect may take, the answer to the hello may.
        let options = ClientOptions { connect_timeout: ms(400), ..fast() };
        let reactor = Reactor::with_options(cfg, options);
        let mut status = reactor.subscribe_connection_status();
        reactor.start().await.expect("start");
        let opened = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Opened).await;
        assert_eq!(opened.last(), Some(&ConnectionStatus::Opened), "{opened:?}");
        std::thread::sleep(ms(600));
        let then = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
        assert_eq!(then.last(), Some(&ConnectionStatus::Authenticated), "{then:?}");
        assert_eq!(mock.conn_count(), 1, "the {time}. client went to it again: {then:?}");
    }
}

/// A server that went silent while the client stood still is given up soon
/// after the client goes on: it is asked, and has one ping interval to answer.
#[tokio::test]
async fn a_server_that_hung_while_the_client_stood_still_is_noticed_at_once() {
    let mock = server_on_its_own_thread(Opts::default());
    let client = connect_fast(&mock).await;
    let mut status = client.subscribe_connection_status();
    mock.send(Ctl::HangAll);
    std::thread::sleep(ms(600));
    let goes_on = Instant::now();
    let seen = statuses_until(&mut status, 5000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    let noticed_after = goes_on.elapsed();
    println!("MEASURED hung while the client stood still for 600 ms: noticed {noticed_after:?} after it went on");
    assert!(matches!(seen.last(), Some(ConnectionStatus::Errored(_))), "{seen:?}");
    assert!(noticed_after < ms(400), "it waited for the whole silence again: {noticed_after:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_client_pings_and_a_quiet_but_live_server_stays_connected() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect_fast(&mock).await;
    // The fake server sends nothing by itself. Only its Pongs keep the
    // connection alive past the 400 ms silence timeout.
    tokio::time::sleep(ms(1200)).await;
    let pings = mock.conns()[0].pings;
    let live = client.liveness().await;
    println!(
        "MEASURED quiet server for 1.2 s (ping 100 ms, silence 400 ms): client_pings_seen={pings} status={:?} connections={} last_frame_age={:?}",
        live.status, live.connections, live.last_frame_age
    );
    assert!(pings >= 8, "the client should ping every 100 ms; the server saw {pings} in 1.2 s");
    assert_eq!(live.status, ConnectionStatus::Authenticated);
    assert_eq!(live.connections, 1, "a live server must not be reconnected");
    assert!(live.last_frame_age.is_some_and(|a| a < ms(400)), "{:?}", live.last_frame_age);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_is_down_reads_errored_and_is_retried_until_it_is_up() {
    let addr = Mock::free_addr().await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{addr}/runtime/session"));
    let reactor = Reactor::with_options(cfg, fast());
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let down = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    assert!(
        matches!(down.last(), Some(ConnectionStatus::Errored(r)) if r.detail.contains("connect failed")),
        "a refused connection should read Errored(connect failed ..): {down:?}"
    );
    tokio::time::sleep(ms(600)).await; // several failed attempts, 50 to 200 ms apart
    let while_down = reactor.liveness().await;
    assert!(matches!(while_down.status, ConnectionStatus::Errored(_)), "{:?}", while_down.status);
    assert_eq!(while_down.connections, 0);
    assert!(while_down.last_error.as_deref().is_some_and(|e| e.contains("connect failed")));

    let mock = Mock::start_at(addr, Opts::default()).await;
    let up = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    println!("MEASURED server down then up: while_down={down:?} then={up:?}");
    assert_eq!(up.last(), Some(&ConnectionStatus::Authenticated), "it connects once the server is up");
    assert!(
        up.iter().all(|s| matches!(s, ConnectionStatus::Errored(_) | ConnectionStatus::Authenticated)),
        "Errored until it succeeds: {up:?}"
    );
    assert_eq!(mock.conn_count(), 1);
    let after = reactor.liveness().await;
    assert_eq!(after.last_error, None, "the error is cleared once authenticated");
    reactor.stop().await;
    let closed = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Closed).await;
    assert_eq!(closed.last(), Some(&ConnectionStatus::Closed), "stop() ends as Closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_init_reads_errored_and_is_retried_with_backoff() {
    let mock = Mock::start(Opts {
        refuse_init: Some("Record not found: app-admin-token".into()),
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_options(cfg, fast());
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let seen = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    assert!(
        matches!(seen.last(), Some(ConnectionStatus::Errored(r)) if r.detail.contains("init refused") && r.detail.contains("app-admin-token")),
        "{seen:?}"
    );
    tokio::time::sleep(ms(1000)).await;
    let attempts = mock.conn_count();
    println!("MEASURED refused init: attempts_in_about_1s={attempts} (backoff 50, 100, 200, 200 ms ...)");
    // With a backoff of 50 ms doubling to 200 ms, about 6 attempts fit in a second.
    // Without one, there would be hundreds.
    assert!((2..=12).contains(&attempts), "attempts in 1 s: {attempts}");
    assert!(matches!(reactor.connection_status(), ConnectionStatus::Errored(_)));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liveness_reports_each_querys_last_refresh() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect_fast(&mock).await;
    let before = client.liveness().await;
    assert!(before.queries.is_empty());
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let _notes = client.subscribe(&json!({"notes": {}})).await;
    next_within(&mut todos, 5000).await.expect("first result");
    tokio::time::sleep(ms(300)).await;
    mock.send(Ctl::Refresh { only: vec!["todos".into()] });
    tokio::time::sleep(ms(200)).await;
    let live = client.liveness().await;
    println!("MEASURED liveness queries={:?}", live.queries);
    assert_eq!(live.queries.len(), 2);
    let of = |ns: &str| live.queries.iter().find(|q| q.query.get(ns).is_some()).expect("query");
    assert_eq!(of("todos").refreshes, 2, "its first result and one refresh");
    assert_eq!(of("notes").refreshes, 1, "its first result only");
    let (t, n) = (of("todos").last_refresh_age.unwrap(), of("notes").last_refresh_age.unwrap());
    assert!(t < n, "todos was refreshed more recently than notes: {t:?} vs {n:?}");
    assert!(n >= ms(400), "notes last heard from the server about 500 ms ago: {n:?}");
}

/// A close frame is a clean end: `Closed`, then the client is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_close_frame_reads_closed_then_authenticated_again() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect_fast(&mock).await;
    let mut status = client.subscribe_connection_status();
    mock.send(Ctl::CloseAll);
    let seen = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Closed).await;
    assert_eq!(seen.last(), Some(&ConnectionStatus::Closed), "a close frame reads Closed: {seen:?}");
    let back = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(back.last(), Some(&ConnectionStatus::Authenticated), "{back:?}");
    assert_eq!(client.liveness().await.connections, 2);
}

/// A TCP connection that drops without a close frame is an error, and the
/// status carries the socket's own words until the client is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_reads_errored_then_authenticated_again() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect_fast(&mock).await;
    let mut status = client.subscribe_connection_status();
    mock.send(Ctl::DropAll);
    let seen = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    assert!(
        matches!(seen.last(), Some(ConnectionStatus::Errored(r)) if r.detail.contains("socket error")),
        "a dropped socket reads Errored(socket error ..): {seen:?}"
    );
    let back = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(back.last(), Some(&ConnectionStatus::Authenticated), "{back:?}");
    assert_eq!(client.liveness().await.connections, 2);
}

// ------------------------------------------------ the device's own network

/// A reactor whose failed attempts are half a minute apart, so that whatever
/// happens sooner was not the wait running out.
fn slow_to_retry(url: &str) -> Reactor {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let options = ClientOptions::default().with_backoff(Duration::from_secs(30), Duration::from_secs(30));
    Reactor::with_options(cfg, options)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_route_no_attempt_is_made_and_one_is_the_moment_it_returns() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    reactor.set_route(false);
    reactor.start().await.expect("start");
    tokio::time::sleep(ms(300)).await;
    assert_eq!(mock.conn_count(), 0, "an attempt was made with no network to make it over");
    // A pause still answers, and does not start what waits for the network.
    reactor.pause().await;
    assert_eq!(reactor.connection_status(), ConnectionStatus::Closed);
    reactor.resume();
    tokio::time::sleep(ms(100)).await;
    assert_eq!(mock.conn_count(), 0);

    reactor.set_route(true);
    let seen = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(seen.last(), Some(&ConnectionStatus::Authenticated), "{seen:?}");
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_that_returns_ends_the_wait_after_a_failure() {
    let addr = Mock::free_addr().await;
    let reactor = slow_to_retry(&format!("ws://{addr}/runtime/session"));
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let down = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    assert!(matches!(down.last(), Some(ConnectionStatus::Errored(_))), "{down:?}");

    // Half a minute is left to wait. The network goes and comes back at once,
    // too quickly for anyone to have seen it gone.
    let mock = Mock::start_at(addr, Opts::default()).await;
    reactor.set_route(false);
    reactor.set_route(true);
    let up = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(up.last(), Some(&ConnectionStatus::Authenticated), "{up:?}");
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

/// The socket is open, and its server has yet to say that the session is.
/// Over a route that is gone it never will, so the attempt begins again. It
/// waited out its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_socket_that_nobody_answered_is_made_again_once_the_route_returns() {
    let mock = Mock::start(Opts { drop_init_ok: true, ..Opts::default() }).await;
    let reactor = slow_to_retry(&mock.url());
    let mut told = reactor.connection_events().expect("nobody listens yet");
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let open = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Opened).await;
    assert_eq!(open.last(), Some(&ConnectionStatus::Opened), "{open:?}");

    // Without a network there is no other one to make it over.
    reactor.set_route(false);
    reactor.reroute();
    tokio::time::sleep(ms(200)).await;
    assert_eq!(mock.conn_count(), 1, "an attempt was made with no network to make it over");
    assert_eq!(reactor.connection_status(), ConnectionStatus::Opened, "it was let go of for nothing");
    reactor.set_route(true);
    let m = mock.clone();
    let again = wait_until(2000, move || m.conn_count() == 2).await;
    assert!(again.is_some(), "it waits for an answer over a route that is gone");
    // Nothing failed, so nothing is waited for and nobody is told of a failure.
    assert_eq!(told.recv().await, Some(ConnectionEvent::Opening { again: false }));
    assert_eq!(told.recv().await, Some(ConnectionEvent::Opening { again: true }));
    reactor.stop().await;
}

/// What the server answered over an open session says that its route is
/// there, whatever the host was told meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_session_outlives_a_route_that_went_and_came_back() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    reactor.set_route(false);
    reactor.set_route(true);
    tokio::time::sleep(ms(300)).await;
    assert_eq!(reactor.connection_status(), ConnectionStatus::Authenticated);
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_socket_outlives_the_route_and_is_not_replaced_until_it_returns() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    reactor.set_route(false);
    tokio::time::sleep(ms(200)).await;
    assert_eq!(reactor.connection_status(), ConnectionStatus::Authenticated, "the open socket was let go of");
    assert_eq!(mock.conn_count(), 1);

    // It ends by itself; there is nothing to make another over.
    mock.send(Ctl::DropAll);
    let ended = statuses_until(&mut status, 3000, |s| *s != ConnectionStatus::Authenticated).await;
    assert_ne!(ended.last(), Some(&ConnectionStatus::Authenticated));
    tokio::time::sleep(ms(300)).await;
    assert_eq!(mock.conn_count(), 1, "an attempt was made with no network to make it over");
    reactor.set_route(true);
    let back = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(back.last(), Some(&ConnectionStatus::Authenticated), "{back:?}");
    assert_eq!(mock.conn_count(), 2);
    reactor.stop().await;
}

/// A phone leaves its Wi-Fi and goes on over cellular: there is a network all
/// the while, and nothing that was under way over the one before may ever
/// hear that it is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_route_has_a_socket_that_is_being_made_made_again() {
    // It takes the connection and answers no handshake.
    let deaf = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let reactor = slow_to_retry(&format!("ws://{}/runtime/session", deaf.local_addr().expect("its address")));
    let mut told = reactor.connection_events().expect("nobody listens yet");
    reactor.start().await.expect("start");
    let _first = tokio::time::timeout(ms(2000), deaf.accept()).await.expect("an attempt").expect("a connection");
    reactor.reroute();
    let second = tokio::time::timeout(ms(2000), deaf.accept()).await;
    assert!(second.is_ok(), "it waits for a handshake over a route that is gone");
    assert_eq!(told.recv().await, Some(ConnectionEvent::Opening { again: false }));
    assert_eq!(told.recv().await, Some(ConnectionEvent::Opening { again: true }), "nothing failed");
    reactor.stop().await;

    // It answers the handshake and not the init.
    let mock = Mock::start(Opts { drop_init_ok: true, ..Opts::default() }).await;
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let open = statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Opened).await;
    assert_eq!(open.last(), Some(&ConnectionStatus::Opened), "{open:?}");
    reactor.reroute();
    let m = mock.clone();
    let again = wait_until(2000, move || m.conn_count() == 2).await;
    assert!(again.is_some(), "it waits for an answer over a route that is gone");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_route_ends_the_wait_after_a_failure() {
    let addr = Mock::free_addr().await;
    let reactor = slow_to_retry(&format!("ws://{addr}/runtime/session"));
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let down = statuses_until(&mut status, 3000, |s| matches!(s, ConnectionStatus::Errored(_))).await;
    assert!(matches!(down.last(), Some(ConnectionStatus::Errored(_))), "{down:?}");

    let mock = Mock::start_at(addr, Opts::default()).await;
    reactor.reroute();
    let up = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(up.last(), Some(&ConnectionStatus::Authenticated), "{up:?}");
    assert_eq!(mock.conn_count(), 1);

    // The session is open: whether it goes on is its own socket's to say.
    reactor.reroute();
    tokio::time::sleep(ms(300)).await;
    assert_eq!(reactor.connection_status(), ConnectionStatus::Authenticated);
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

/// How often attempts failed over the route before says nothing of this one:
/// the next that fails is followed by the shortest wait again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn over_another_route_the_waits_begin_anew() {
    let addr = Mock::free_addr().await;
    let config = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{addr}/runtime/session"));
    let options = ClientOptions::default().with_backoff(ms(20), Duration::from_secs(60));
    let reactor = Reactor::with_options(config, options);
    let mut told = reactor.connection_events().expect("nobody listens yet");
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");
    let mut failed = 0;
    while failed < 7 {
        let event = tokio::time::timeout(ms(5000), told.recv()).await.expect("an attempt in time");
        failed += usize::from(matches!(event, Some(ConnectionEvent::Failed { .. })));
    }

    // 1.3 seconds later comes the next. It is made again over another route,
    // and fails there: 2.6 seconds is what the one before would have waited.
    let deaf = tokio::net::TcpListener::bind(addr).await.expect("the port is free");
    let first = tokio::time::timeout(ms(5000), deaf.accept()).await.expect("an attempt").expect("a connection");
    reactor.reroute();
    let second = tokio::time::timeout(ms(2000), deaf.accept()).await.expect("another").expect("a connection");
    drop((deaf, first, second));
    let mock = Mock::start_at(addr, Opts::default()).await;
    let up = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(up.last(), Some(&ConnectionStatus::Authenticated), "{up:?}");
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

/// Told of another way to the network when it was last told that there is
/// none, the client goes by that: it is told once there is one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_route_there_is_no_other_one() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    reactor.set_route(false);
    reactor.start().await.expect("start");
    reactor.reroute();
    tokio::time::sleep(ms(300)).await;
    assert_eq!(mock.conn_count(), 0, "an attempt was made with no network to make it over");
    reactor.set_route(true);
    let up = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(up.last(), Some(&ConnectionStatus::Authenticated), "{up:?}");
    assert_eq!(mock.conn_count(), 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_knows_a_better_route_has_the_socket_made_again() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let reactor = slow_to_retry(&mock.url());
    let mut status = reactor.subscribe_connection_status();
    // Nothing is open yet, so there is nothing to replace.
    reactor.reconnect();
    reactor.start().await.expect("start");
    statuses_until(&mut status, 3000, |s| *s == ConnectionStatus::Authenticated).await;
    tokio::time::sleep(ms(100)).await;
    assert_eq!(mock.conn_count(), 1, "asked for with no socket open, it is not kept for the first one");

    reactor.reconnect();
    let m = mock.clone();
    let again = wait_until(2000, move || m.conn_count() == 2).await;
    assert!(again.is_some(), "no other socket was made");
    let back = statuses_until(&mut status, 2000, |s| *s == ConnectionStatus::Authenticated).await;
    assert_eq!(back.last(), Some(&ConnectionStatus::Authenticated), "{back:?}");
    reactor.stop().await;
}
