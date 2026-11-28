//! ┌───────────────────────────────────────────────────────────────────────────────┐
//! │  LOUD FRAMES                                                                  │
//! ├───────────────────────────────────────────────────────────────────────────────┤
//! │  Nothing the server sends is dropped in silence: bad JSON, unknown ops,       │
//! │  batch arrays, null-message errors, and computations without a whole result   │
//! │  are all decoded, counted, logged, or recovered by resubscribing.             │
//! │                                                                               │
//! │  Probe t08 against the fake server (malformed & batch frames).                │
//! │                                                                               │
//! │  WHY: the transport threw away frames that failed to parse as Alive, and the  │
//! │  reactor skipped refresh-ok computations without `instaql-result` without     │
//! │  saying a word. A delta-shaped refresh or a new op vanished silently.         │
//! │                                                                               │
//! │  HISTORY: git log --oneline --follow --                                       │
//! │    crates/instant-client/tests/loud_frames.rs                                 │
//! └───────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::time::Duration;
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

/// Probe t08: a delta-shaped refresh-ok (carrying `instaql-delta` instead of
/// `instaql-result`) is counted, logged, and recovered by resubscribing the
/// affected query so the subscriber still gets the server's new row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t08_delta_shaped_refresh_is_not_lost_silently() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut s, 5000).await.expect("first");
    assert_eq!(row_ids(&first, "todos"), vec!["t1"]);

    // The server now holds t2 as well, and sends a delta-shaped computation
    // with no `instaql-result`.
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 3,
        "computations": [{
            "instaql-query": {"todos": {}},
            "version": 2,
            "instaql-delta": {
                "base-version": 1,
                "added": [
                    ["t2", attr_id("todos", "id"), "t2", 1],
                    ["t2", attr_id("todos", "title"), "b", 1]
                ],
                "removed": [],
                "removed-entities": []
            }
        }]
    })));

    let got = next_within(&mut s, 2500).await;
    let live = client.liveness().await;
    let removes = mock.frames_with_op("remove-query").len();
    let adds = mock.frames_with_op("add-query").len();
    println!(
        "MEASURED t08 result_after_delta_frame={:?} computations_without_result={} remove_query={} add_query={}",
        got.as_ref().map(|v| row_ids(v, "todos")),
        live.counters.computations_without_result,
        removes,
        adds
    );
    assert_eq!(
        live.counters.computations_without_result, 1,
        "a computation without instaql-result must be counted"
    );
    assert!(removes >= 1 && adds >= 2, "client should resubscribe the query (remove={removes}, add={adds})");
    let rows = got.map(|v| row_ids(&v, "todos")).unwrap_or_default();
    assert_eq!(
        rows,
        vec!["t1", "t2"],
        "the change in a delta-shaped refresh was lost instead of recovered by resubscribing"
    );
}

/// Invalid JSON, non-object JSON, malformed known ops, unknown ops, and
/// null-message errors are counted loudly without breaking the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_json_and_unknown_ops_are_counted_and_session_stays_healthy() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first");

    // 1. Not JSON at all -> unparsed_frames + 1
    mock.send(Ctl::SendText("{not valid json".to_string()));
    // 2. Valid JSON, not an object or array -> unparsed_frames + 1
    mock.send(Ctl::SendText("42".to_string()));
    // 3. Known op ("add-query-ok"), missing required `result` -> unparsed_frames + 1
    mock.send(Ctl::SendRaw(json!({"op": "add-query-ok", "q": {"todos": {}}})));
    // 4. Unknown op from the future -> unknown_ops + 1
    mock.send(Ctl::SendRaw(json!({"op": "future-server-op", "payload": 123})));
    // 5. Error with null message and no matching request -> parsed cleanly, unrouted_replies + 1
    mock.send(Ctl::SendRaw(json!({
        "op": "error",
        "status": 500,
        "message": null,
        "original-event": {"op": "something-else"}
    })));

    tokio::time::sleep(Duration::from_millis(400)).await;
    let live = client.liveness().await;
    println!("MEASURED counters={:?}", live.counters);
    assert_eq!(live.counters.unparsed_frames, 3, "three malformed frames must be counted");
    assert_eq!(live.counters.unknown_ops, 1, "one unknown op must be counted");
    assert_eq!(live.counters.unrouted_replies, 1, "null-message error must parse and count as unrouted");

    // Session stays healthy and still delivers subsequent changes.
    mock.put("todos", "t2", json!({"title": "still alive"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let after = next_within(&mut s, 2000).await.expect("session should still deliver updates");
    assert_eq!(row_ids(&after, "todos"), vec!["t1", "t2"]);
}

/// JSON array batch frames are unpacked frame-by-frame instead of silently dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_array_frames_are_decoded_and_unknown_items_counted() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut s, 5000).await.expect("first");

    mock.put("todos", "t2", json!({"title": "from-batch"}));
    let refresh_result = {
        let state = mock.state.lock().unwrap();
        result_for_db(&state.db, &json!({"todos": {}}))
    };
    mock.send(Ctl::SendRaw(json!([
        {
            "op": "refresh-ok",
            "processed-tx-id": 5,
            "computations": [{
                "instaql-query": {"todos": {}},
                "instaql-result": refresh_result
            }]
        },
        {
            "op": "batch-unknown-op",
            "x": 1
        }
    ])));

    let after = next_within(&mut s, 2000).await.expect("refresh inside batch array must be delivered");
    assert_eq!(row_ids(&after, "todos"), vec!["t1", "t2"]);
    // Item 1 (`batch-unknown-op`) is processed on the next reactor loop turn
    // after item 0 wakes `s`; wait briefly for the reactor to drain it.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    let mut live = client.liveness().await;
    while live.counters.unknown_ops < 1 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
        live = client.liveness().await;
    }
    assert_eq!(live.counters.unknown_ops, 1, "unknown op inside batch must be counted");
    assert_eq!(live.counters.unparsed_frames, 0, "valid batch items must not count as unparsed");
}
