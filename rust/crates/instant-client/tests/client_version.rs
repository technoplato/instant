//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  CLIENT VERSION ADVERTISEMENT ON INIT                                       │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Verifies that `init` advertises `"@instantdb/core": "v0.22.75"` (matching  │
//! │  Swift's `InstantLiveTransport.swift:150-158`):                             │
//! │  • > v0.17.5 enables `patch-presence` (fixed in step 7)                     │
//! │  • > v0.20.4 drops the full attribute catalog from every `refresh-ok`       │
//! │  • <= v0.22.75 keeps batched array frames OFF on the server                 │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/client_version.rs                            │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::time::Duration;
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg)
        .await
        .expect("connect to the fake server")
}

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn init_frame_advertises_core_v0_22_75_and_rust_client_version() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;

    let inits = mock.frames_with_op("init");
    assert_eq!(inits.len(), 1, "expected one init frame");
    let init = &inits[0].1;
    let versions = init.get("versions");
    println!("MEASURED step8a init_versions={versions:?}");

    assert_eq!(
        versions.and_then(|v| v.get("@instantdb/core")).and_then(Value::as_str),
        Some("v0.22.75"),
        "init must advertise \"@instantdb/core\": \"v0.22.75\" so server skips attrs catalog on refresh-ok while keeping batch arrays off"
    );
    let rust_ver = versions
        .and_then(|v| v.get("instant-client-rust"))
        .and_then(Value::as_str)
        .unwrap_or("");
    assert!(
        !rust_ver.is_empty(),
        "init must also advertise instant-client-rust package version"
    );
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_ok_without_attrs_updates_rows_using_init_ok_attrs() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut s = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut s, 3000).await.expect("initial rows");
    assert_eq!(row_ids(&first, "todos"), vec!["t1"]);

    // Add t2 and send a refresh-ok with NO `attrs` key (as the server does
    // once `@instantdb/core` > v0.20.4 is advertised).
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::Refresh {
        only: vec!["todos".into()],
    });
    let updated = next_within(&mut s, 3000).await.expect("updated rows");
    assert_eq!(row_ids(&updated, "todos"), vec!["t1", "t2"]);

    let live = client.liveness().await;
    assert_eq!(live.counters.unparsed_frames, 0);
    assert_eq!(live.counters.unknown_ops, 0);
    assert_eq!(live.counters.computations_without_result, 0);
    client.close().await;
}
