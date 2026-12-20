//! ┌──────────────────────────────────────────────────────────────────────────────┐
//! │  FAKE SERVER SMOKE TEST                                                      │
//! ├──────────────────────────────────────────────────────────────────────────────┤
//! │  The fake server answers the way instant-client expects: a client connects,  │
//! │  subscribes and gets its rows, all on 127.0.0.1.                             │
//! │                                                                              │
//! │  HISTORY: git log --oneline --follow --                                      │
//! │    crates/instant-client/tests/fake_server_smoke.rs                          │
//! └──────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::json;
use std::time::Duration;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_connects_and_reads_rows_from_the_fake_server() {
    let mock = Mock::start(Opts::default()).await;
    assert!(mock.addr.ip().is_loopback(), "the fake server must listen on loopback only");
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("todos", "t2", json!({"title": "b"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect to the fake server");
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let first = tokio::time::timeout(Duration::from_secs(5), todos.next())
        .await
        .expect("a first result within 5 s")
        .expect("the stream is open")
        .expect("the query succeeded");
    assert_eq!(row_ids(&first, "todos"), vec!["t1", "t2"]);

    assert_eq!(mock.conn_count(), 1);
    assert_eq!(mock.frames_with_op("init").len(), 1);
    assert_eq!(mock.frames_with_op("add-query").len(), 1);
    client.close().await;
}

#[test]
fn where_filters_rows_in_the_fake_server() {
    let mut db = Db::new();
    let mut pending = std::collections::BTreeMap::new();
    pending.insert("status".to_string(), json!("pending"));
    let mut done = std::collections::BTreeMap::new();
    done.insert("status".to_string(), json!("done"));
    db.entry("todos".into()).or_default().insert("p".into(), pending);
    db.entry("todos".into()).or_default().insert("d".into(), done);
    let all = result_for_db(&db, &json!({"todos": {}}));
    let only = result_for_db(&db, &json!({"todos": {"$": {"where": {"status": "pending"}}}}));
    let count = |v: &serde_json::Value| v[0]["data"]["datalog-result"]["join-rows"][0].as_array().map(|a| a.len()).unwrap_or(0);
    assert_eq!(count(&all), 4, "two rows, an id triple and a status triple each");
    assert_eq!(count(&only), 2, "the where clause keeps the pending row only");
}
