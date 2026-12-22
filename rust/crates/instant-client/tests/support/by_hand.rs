//! A server that answers no write and no query by itself: a test gives each
//! answer it is about, to the request it is about. And a client of it that
//! keeps its writes in a store.

use crate::support::*;
use instant_client::durable::{Durable, DurableOptions};
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::watch;

pub(crate) type Rows = watch::Receiver<QueryState>;

/// Quick to try again, so that a test that fails a request eight times is
/// over in a moment.
pub(crate) fn quick() -> ClientOptions {
    ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_retry(Duration::from_millis(10), Duration::from_millis(40))
}

/// A server that leaves writes and queries for the test to answer.
pub(crate) fn waiting_for_the_test() -> Opts {
    Opts {
        hold_transacts: true,
        drop_add_query_ok: true,
        ..Opts::default()
    }
}

pub(crate) async fn open(name: &str, mock: &Mock, options: ClientOptions) -> (Reactor, Durable) {
    let dir: PathBuf = std::env::temp_dir().join(format!("instant-client-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let durable = Durable::open(dir.join("store.sqlite"), DurableOptions::default()).expect("open the store");
    let config = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::open(config, options, durable.clone()).await.expect("open the client");
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(5)).await.expect("a session");
    (reactor, durable)
}

pub(crate) fn todo(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

/// The ids of the rows of `ns` a subscriber holds.
pub(crate) fn rows_of(state: &QueryState, ns: &str) -> Vec<String> {
    state.data().map(|data| row_ids(data, ns)).unwrap_or_default()
}

/// What a subscriber is told is wrong with its query, if anything is.
pub(crate) fn told(state: &QueryState) -> Option<String> {
    match state.clone().into_shared_result() {
        Some(Err(why)) => Some(why.to_string()),
        _ => None,
    }
}

/// Wait until what a subscriber sees is as `right` says.
pub(crate) async fn sees(rows: &mut Rows, what: &str, right: impl Fn(&QueryState) -> bool) {
    let seen = tokio::time::timeout(Duration::from_secs(5), rows.wait_for(|state| right(state)))
        .await
        .is_ok();
    assert!(seen, "never: {what}; the subscriber sees {:?}", rows.borrow());
}

pub(crate) async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(Instant::now() < deadline, "never true within 5 s: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Every request of this kind the server has had, each with the number of
/// the connection it came over and when it came.
pub(crate) fn heard(mock: &Mock, op: &str) -> Vec<(usize, Instant, Value)> {
    let conns = mock.conns();
    let of = |(conn, record): (usize, &ConnRecord)| {
        record
            .frames
            .iter()
            .filter(|(_, frame)| frame["op"] == op)
            .map(|(at, frame)| (conn, *at, frame.clone()))
            .collect::<Vec<_>>()
    };
    conns.iter().enumerate().flat_map(of).collect()
}

/// The `n`th request of this kind, once it has come. Requests of one
/// connection stand together, a later connection's after them.
pub(crate) async fn request(mock: &Mock, op: &str, n: usize) -> (usize, Instant, Value) {
    eventually(&format!("{op} number {n} reaches the server"), || heard(mock, op).len() > n).await;
    heard(mock, op)[n].clone()
}

/// Every request to run the query on `ns`, in the order they came.
pub(crate) fn asked(mock: &Mock, ns: &str) -> Vec<(usize, Value)> {
    heard(mock, "add-query")
        .into_iter()
        .filter(|(_, _, frame)| frame["q"].get(ns).is_some())
        .map(|(conn, _, frame)| (conn, frame))
        .collect()
}

/// The `n`th time the server was asked for the query on `ns`, once it was.
pub(crate) async fn asking(mock: &Mock, ns: &str, n: usize) -> (usize, Value) {
    eventually(&format!("the server is asked for {ns} {} times", n + 1), || asked(mock, ns).len() > n).await;
    asked(mock, ns)[n].clone()
}

/// The server's answer to a query: what it holds now, which includes
/// everything up to transaction `tx_id`.
pub(crate) fn answer(mock: &Mock, (_, asked): &(usize, Value), tx_id: i64) {
    let result = result_for_db(&mock.state.lock().unwrap().db, &asked["q"]);
    mock.send(Ctl::SendRaw(json!({
        "op": "add-query-ok",
        "client-event-id": asked["client-event-id"],
        "q": asked["q"],
        "result": result,
        "processed-tx-id": tx_id,
    })));
}

/// The server's error for a request, in the shape it sends one.
pub(crate) fn fail(mock: &Mock, request: &Value, status: i64, kind: &str, message: &str, hint: Value) {
    mock.send(Ctl::SendRaw(json!({
        "op": "error",
        "client-event-id": request["client-event-id"],
        "original-event": request,
        "status": status,
        "type": kind,
        "message": message,
        "hint": hint,
    })));
}
