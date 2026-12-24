//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  LARGE FRAMES                                                               │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The server sends a query's whole result as one text frame. A large result  │
//! │  must reach the subscriber, and a message over the client's limit must be   │
//! │  said out loud, not retried in silence.                                     │
//! │                                                                             │
//! │  Against the fake server only: the large rows are made here.                │
//! │                                                                             │
//! │  WHY: the client opened its socket with the WebSocket library's default     │
//! │  limits (16 MiB a frame). A result over that ended the socket; the client   │
//! │  reconnected, asked again and got the same frame, with its last error       │
//! │  cleared by each new session.                                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/large_frames.rs                              │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ClientOptions, ConnectionConfig, ConnectionStatus, InstantAsync};
use serde_json::json;
use std::time::Duration;
use support::*;

const MIB: usize = 1 << 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_over_16_mib_in_one_frame_reaches_the_subscriber() {
    let mock = Mock::start(Opts::default()).await;
    // One row whose text alone is 17 MiB: the first answer is one frame
    // larger than the WebSocket library's default frame limit.
    mock.put("todos", "big", json!({"title": "x".repeat(17 * MIB)}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");
    let mut todos = client.subscribe(&json!({"todos": {}})).await;

    let first = tokio::time::timeout(Duration::from_secs(20), todos.next())
        .await
        .expect("the 17 MiB result arrives")
        .expect("stream open")
        .expect("no query error");
    let title = first["todos"][0]["title"].as_str().expect("title");
    assert_eq!(title.len(), 17 * MIB);

    let live = client.liveness().await;
    assert_eq!(
        live.connections, 1,
        "the socket that asked is the socket that answered"
    );
    assert_eq!(live.counters.messages_over_limit, 0);
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_over_the_limit_is_counted_and_stays_the_last_error_across_reconnects() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "big", json!({"title": "x".repeat(200 * 1024)}));

    // A small limit, so the test's row is over it.
    let options = ClientOptions::default()
        .with_max_message_size(64 * 1024)
        .with_backoff(Duration::from_millis(50), Duration::from_millis(200));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::with_options(cfg, options)
        .await
        .expect("connect");
    let _todos = client.subscribe(&json!({"todos": {}})).await;

    // The answer is refused; the client connects again and is refused again.
    let mut live = client.liveness().await;
    for _ in 0..200 {
        if live.counters.messages_over_limit >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        live = client.liveness().await;
    }
    // From here the answer is a small one, so the next session stays up. One
    // that is refused again lasts less than a look can be sure to meet.
    mock.put("todos", "big", json!({"title": "small"}));
    for _ in 0..200 {
        if live.status == ConnectionStatus::Authenticated {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        live = client.liveness().await;
    }
    println!(
        "MEASURED over-limit: counted={} connections={} status={:?} last_error={:?}",
        live.counters.messages_over_limit, live.connections, live.status, live.last_error
    );
    assert!(
        live.counters.messages_over_limit >= 2,
        "each refused message is counted: {}",
        live.counters.messages_over_limit
    );
    assert_eq!(
        live.status,
        ConnectionStatus::Authenticated,
        "sampled while a new session is up"
    );
    let last_error = live
        .last_error
        .expect("a new session does not clear this error");
    assert!(
        last_error.contains("65536") && last_error.contains("limit"),
        "the error names the limit: {last_error}"
    );
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_message_over_the_limit_the_client_waits_before_it_asks_again() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "big", json!({"title": "x".repeat(200 * 1024)}));

    let mut options = ClientOptions::default()
        .with_max_message_size(64 * 1024)
        .with_backoff(Duration::from_millis(200), Duration::from_millis(400));
    // Every session counts as healthy, as one that has been up for a while
    // does. A healthy session that ends is otherwise reconnected at once.
    options.backoff_reset_after = Duration::ZERO;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::with_options(cfg, options)
        .await
        .expect("connect");
    let _todos = client.subscribe(&json!({"todos": {}})).await;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    let sockets = mock.conn_count();
    let counted = client.liveness().await.counters.messages_over_limit;
    println!("MEASURED over-limit reconnects in 1.5 s: sockets={sockets} refusals={counted}");
    // Waits of 200, 400, 400, 400 ms: about five sockets in 1.5 s.
    assert!(
        sockets <= 8,
        "the client asked for the same over-limit result {sockets} times in 1.5 s"
    );
    assert!(counted >= 2, "it does keep trying: {counted}");
    client.close().await;
}
