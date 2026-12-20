//! Refresh deltas, over a socket.
//!
//! A session that asks for `refresh-delta` at `init` is sent, for each changed
//! query, the triples its result gained and lost since the version the client
//! holds, instead of the whole result again. The client patches the rows it
//! has. It asks for the query again only when the delta is for a version it
//! does not hold.

mod support;

use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use serde_json::{json, Value};
use std::time::Duration;
use support::*;

fn todos_query() -> Value {
    json!({"todos": {}})
}

async fn start(mock: &Mock, options: ClientOptions) -> Reactor {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_options(cfg, options);
    reactor.start().await.expect("start");
    reactor
        .wait_for_attrs(Duration::from_secs(10))
        .await
        .expect("attrs");
    reactor
}

/// The rows of `todos` the subscriber holds, as `(id, title)`, sorted.
fn titles(state: &instant_client::QueryState) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = state
        .data()
        .and_then(|d| d.get("todos"))
        .and_then(|t| t.as_array())
        .map(|rows| {
            rows.iter()
                .map(|r| {
                    (
                        r["id"].as_str().unwrap_or_default().to_string(),
                        r["title"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    rows.sort();
    rows
}

fn rows(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(id, title)| (id.to_string(), title.to_string()))
        .collect()
}

async fn wait_for_rows(
    rx: &mut tokio::sync::watch::Receiver<instant_client::QueryState>,
    expected: &[(&str, &str)],
) {
    let expected = rows(expected);
    let timed_out = tokio::time::timeout(
        Duration::from_secs(5),
        rx.wait_for(|state| titles(state) == expected),
    )
    .await
    .is_err();
    if timed_out {
        panic!(
            "the subscriber holds {:?}, not {expected:?}",
            titles(&rx.borrow())
        );
    }
}

/// A `refresh-ok` whose one computation is a delta for `todos`.
fn delta_frame(base: i64, version: i64, added: Value, removed: Value, gone: Value) -> Value {
    json!({
        "op": "refresh-ok",
        "processed-tx-id": 3,
        "computations": [{
            "instaql-query": todos_query(),
            "version": version,
            "instaql-delta": {
                "base-version": base,
                "added": added,
                "removed": removed,
                "removed-entities": gone
            }
        }]
    })
}

fn todo_triples(id: &str, title: &str, at: i64) -> Value {
    json!([
        [id, attr_id("todos", "id"), id, at],
        [id, attr_id("todos", "title"), title, at]
    ])
}

fn versioned() -> Opts {
    Opts {
        send_versions: true,
        ..Opts::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn init_asks_for_refresh_deltas_by_name() {
    let mock = Mock::start(versioned()).await;
    let reactor = start(&mock, ClientOptions::default()).await;
    let inits = mock.frames_with_op("init");
    assert_eq!(inits[0].1["features"], json!(["refresh-delta"]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_can_decline_refresh_deltas() {
    let mock = Mock::start(versioned()).await;
    let reactor = start(&mock, ClientOptions::default().with_refresh_delta(false)).await;
    let inits = mock.frames_with_op("init");
    assert!(
        inits[0].1.get("features").is_none(),
        "no feature is named: {}",
        inits[0].1
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_patches_the_rows_in_place_and_nothing_is_asked_again() {
    let mock = Mock::start(versioned()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let reactor = start(&mock, ClientOptions::default()).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for_rows(&mut todos, &[("t1", "one")]).await;

    // Version 1 to 2: a row arrives.
    mock.send(Ctl::SendRaw(delta_frame(
        1,
        2,
        todo_triples("t2", "two", 20),
        json!([]),
        json!([]),
    )));
    wait_for_rows(&mut todos, &[("t1", "one"), ("t2", "two")]).await;

    // Version 2 to 3: t1's title changes (a single-valued attribute: the old
    // value is not sent), and t2 leaves the result.
    mock.send(Ctl::SendRaw(delta_frame(
        2,
        3,
        json!([["t1", attr_id("todos", "title"), "one, edited", 30]]),
        json!([]),
        json!(["t2"]),
    )));
    wait_for_rows(&mut todos, &[("t1", "one, edited")]).await;

    assert_eq!(mock.frames_with_op("remove-query").len(), 0);
    assert_eq!(mock.frames_with_op("add-query").len(), 1);
    let liveness = reactor.liveness().await;
    assert_eq!(liveness.counters.computations_without_result, 0);
    assert_eq!(liveness.counters.deltas_applied, 2, "both deltas were applied, and counted");
    assert_eq!(liveness.queries[0].version, Some(3), "the query holds the version the last delta led to");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_for_a_version_the_client_does_not_hold_is_not_applied() {
    let mock = Mock::start(versioned()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let reactor = start(&mock, ClientOptions::default()).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for_rows(&mut todos, &[("t1", "one")]).await;

    // The server's rows move on, and the delta that arrives is for version 7,
    // which this client never had. Applying it would mix two results.
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::SendRaw(delta_frame(
        7,
        8,
        todo_triples("wrong", "from another version", 40),
        json!([]),
        json!([]),
    )));

    // The client asks for the query again and holds the server's whole result.
    wait_for_rows(&mut todos, &[("t1", "one"), ("t3", "three")]).await;
    assert_eq!(mock.frames_with_op("add-query").len(), 2);
    assert_eq!(reactor.liveness().await.counters.computations_without_result, 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_result_sets_the_version_the_next_delta_applies_to() {
    let mock = Mock::start(versioned()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let reactor = start(&mock, ClientOptions::default()).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for_rows(&mut todos, &[("t1", "one")]).await;

    // The server sends a whole result when a delta would be no smaller.
    mock.put("todos", "t5", json!({"title": "five"}));
    let whole = {
        let state = mock.state.lock().unwrap();
        result_for_db(&state.db, &todos_query())
    };
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 4,
        "computations": [{"instaql-query": todos_query(), "version": 5, "instaql-result": whole}]
    })));
    wait_for_rows(&mut todos, &[("t1", "one"), ("t5", "five")]).await;

    mock.send(Ctl::SendRaw(delta_frame(
        5,
        6,
        todo_triples("t6", "six", 60),
        json!([]),
        json!(["t1"]),
    )));
    wait_for_rows(&mut todos, &[("t5", "five"), ("t6", "six")]).await;
    assert_eq!(mock.frames_with_op("add-query").len(), 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_has_not_answered_stays_on_top_of_a_delta() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..versioned()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let reactor = std::sync::Arc::new(start(&mock, ClientOptions::default()).await);
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for_rows(&mut todos, &[("t1", "one")]).await;

    // A local write, shown at once, that the server holds without answering.
    let writer = reactor.clone();
    let write = tokio::spawn(async move {
        writer
            .transact(json!([
                ["add-triple", "mine", attr_id("todos", "id"), "mine"],
                ["add-triple", "mine", attr_id("todos", "title"), "not sent yet"],
            ]))
            .await
    });
    wait_for_rows(&mut todos, &[("mine", "not sent yet"), ("t1", "one")]).await;

    // The server's rows change under it. The delta patches the server's
    // result; the local write is applied over the patched rows.
    mock.send(Ctl::SendRaw(delta_frame(
        1,
        2,
        todo_triples("t2", "two", 20),
        json!([]),
        json!([]),
    )));
    wait_for_rows(
        &mut todos,
        &[("mine", "not sent yet"), ("t1", "one"), ("t2", "two")],
    )
    .await;

    write.abort();
    reactor.stop().await;
}
