//! ┌────────────────────────────────────────────────────────────────────────────┐
//! │  LIVE TESTS (ignored unless a server is named)                             │
//! ├────────────────────────────────────────────────────────────────────────────┤
//! │  Correctness and performance tests against a real Instant server.          │
//! │                                                                            │
//! │  They are `#[ignore]`d and gated: none runs, and none makes a connection,  │
//! │  unless `INSTANT_TEST_API_URI` names the server (see `support/live.rs`).   │
//! │  They never fall back to Instant Cloud.                                    │
//! │                                                                            │
//! │    INSTANT_TEST_API_URI=http://127.0.0.1:28888 \                           │
//! │      cargo test -p instant-client --test upstream_live -- --ignored        │
//! │                                                                            │
//! │  Each test makes its own new small app on that server. Failures here mean  │
//! │  the Rust client diverged from Instant's HTTP auth, WebSocket rooms, or    │
//! │  query/transact protocol.                                                  │
//! │                                                                            │
//! │  WHY: these 8 tests used to create apps on Instant Cloud on every          │
//! │  `cargo test --workspace` (offline-by-default gate).                       │
//! │                                                                            │
//! │  HISTORY: git log --oneline --follow --                                    │
//! │    crates/instant-client/tests/upstream_live.rs                            │
//! └────────────────────────────────────────────────────────────────────────────┘

mod support;

use std::time::{Duration, Instant};

use futures_util::StreamExt;
use instant_admin::AdminClient;
use instant_client::auth::Auth;
use instant_client::{ConnectionConfig, InstantAsync};
use instant_core::instatx::tx;
use instant_core::value::Value as CoreValue;
use serde_json::{json, Value};
use support::live::{self, LiveTarget};

const READY: Duration = Duration::from_secs(30);
const STEP: Duration = Duration::from_secs(20);
const PERF_P50: Duration = Duration::from_secs(5);

/// The named live server and a new app on it. Panics, without touching the
/// network, when `INSTANT_TEST_API_URI` is unset.
async fn ephemeral(label: &str) -> (LiveTarget, String, String) {
    let target = live::require();
    let app = live::make_app(&target, label).await;
    (target, app.id, app.admin_token)
}

async fn connect_admin(target: &LiveTarget, app_id: &str, admin_token: &str) -> InstantAsync {
    let config = ConnectionConfig::admin(app_id, admin_token).with_ws_uri(&target.ws_uri);
    InstantAsync::new(config)
        .await
        .unwrap_or_else(|e| panic!("InstantAsync admin connect: {e}"))
}

async fn connect_user(target: &LiveTarget, app_id: &str, refresh_token: &str) -> InstantAsync {
    let config = ConnectionConfig::user(app_id, refresh_token).with_ws_uri(&target.ws_uri);
    InstantAsync::new(config)
        .await
        .unwrap_or_else(|e| panic!("InstantAsync user connect: {e}"))
}

async fn wait_pred<F>(
    stream: &mut instant_client::async_api::QueryStream,
    timeout: Duration,
    mut pred: F,
) -> Value
where
    F: FnMut(&Value) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(value))) if pred(&value) => return value,
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(e))) => panic!("query stream returned an error: {e}"),
            Ok(None) => panic!("query stream ended before predicate matched"),
            Err(_) => panic!("timed out waiting for query predicate ({timeout:?})"),
        }
    }
}

async fn wait_presence<F>(
    stream: &mut instant_client::async_api::PresenceStream,
    timeout: Duration,
    mut pred: F,
) -> Value
where
    F: FnMut(&Value) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(value)) if pred(&value) => return value,
            Ok(Some(_)) => continue,
            Ok(None) => panic!("presence stream ended before predicate matched"),
            Err(_) => panic!("timed out waiting for presence predicate ({timeout:?})"),
        }
    }
}

fn presence_occupancy(value: &Value) -> usize {
    if let Some(peers) = value.get("peers").and_then(|p| p.as_object()) {
        return peers.len();
    }
    value.as_object().map(|o| o.len()).unwrap_or(0)
}

fn json_contains(value: &Value, needle: &str) -> bool {
    value.to_string().contains(needle)
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn guest_sign_in_connects_as_user() {
    let (target, app_id, _) = ephemeral("upstream-guest").await;
    let auth = Auth::with_api_uri(&app_id, &target.api_uri);
    let user = auth
        .sign_in_as_guest()
        .await
        .expect("sign_in_as_guest against Instant");
    assert!(!user.id.is_empty());
    assert!(!user.refresh_token.is_empty());

    let client = connect_user(&target, &app_id, &user.refresh_token).await;
    let session = tokio::time::timeout(READY, async {
        loop {
            if let Some(id) = client.session_id().await {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("session_id after guest connect");
    assert!(!session.is_empty());

    let auth_user = client.get_auth().await;
    assert!(
        auth_user.is_some(),
        "getAuth() should yield the guest user after WS InitOk"
    );
    client.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn magic_code_roundtrip_without_email() {
    let (target, app_id, admin_token) = ephemeral("upstream-magic").await;
    let admin = AdminClient::with_api_uri(&app_id, &admin_token, &target.api_uri);
    let email = format!("alice-{}@example.com", &new_id()[..8]);
    let magic = admin
        .create_magic_code(&email)
        .await
        .expect("admin create_magic_code");
    assert!(!magic.code.is_empty());

    let auth = Auth::with_api_uri(&app_id, &target.api_uri);
    let result = auth
        .sign_in_with_magic_code(&email, &magic.code)
        .await
        .expect("client sign_in_with_magic_code");
    assert!(!result.user.id.is_empty());
    assert_eq!(result.user.email.as_deref(), Some(email.as_str()));

    let via_custom = auth
        .sign_in_with_custom_token(&result.user.refresh_token)
        .await
        .expect("sign_in_with_custom_token");
    assert_eq!(via_custom.id, result.user.id);

    let client = connect_user(&target, &app_id, &result.user.refresh_token).await;
    let user = client.user().await.expect("WS user after magic-code login");
    assert!(json_contains(&user, &result.user.id));
    client.close().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn transact_is_visible_on_subscribe() {
    let (target, app_id, admin_token) = ephemeral("upstream-crud").await;
    let writer = connect_admin(&target, &app_id, &admin_token).await;
    let reader = connect_admin(&target, &app_id, &admin_token).await;

    let q = json!({"todos": {}});
    let mut stream = reader.subscribe(&q).await;
    let id = new_id();
    writer
        .transact_chunks(&[tx("todos", id.as_str()).update(CoreValue::from(json!({
            "text": "from rust",
            "done": false
        })))])
        .await
        .expect("transact_chunks");

    let seen = wait_pred(&mut stream, STEP, |v| {
        v["todos"]
            .as_array()
            .map(|todos| todos.iter().any(|t| t["text"] == "from rust" || t["id"] == id))
            .unwrap_or(false)
            || json_contains(v, "from rust")
    })
    .await;
    assert!(json_contains(&seen, "from rust") || json_contains(&seen, &id));

    let once = reader.query_once(&q).await.expect("queryOnce");
    assert!(json_contains(&once, "from rust") || json_contains(&once, &id));

    writer.shutdown().await;
    reader.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn two_clients_share_presence_and_publish() {
    let (target, app_id, admin_token) = ephemeral("upstream-presence").await;
    let a = connect_admin(&target, &app_id, &admin_token).await;
    let b = connect_admin(&target, &app_id, &admin_token).await;

    let room_a = a.room("chat", "lobby");
    let room_b = b.room("chat", "lobby");
    let mut presence_b = room_b
        .subscribe_presence_with(json!({"name": "bob"}))
        .await;
    let mut presence_a = room_a
        .subscribe_presence_with(json!({"name": "ada"}))
        .await;

    wait_presence(&mut presence_a, STEP, |v| presence_occupancy(v) >= 1).await;
    wait_presence(&mut presence_b, STEP, |v| {
        presence_occupancy(v) >= 1 && json_contains(v, "ada")
    })
    .await;

    room_a
        .publish_presence(&json!({"name": "ada", "cursor": 42}))
        .await;
    wait_presence(&mut presence_b, STEP, |v| json_contains(v, "cursor")).await;

    let snap = room_b.get_presence().await;
    assert!(snap.is_some(), "getPresence() after join");

    a.leave_room("chat", "lobby").await;
    b.leave_room("chat", "lobby").await;
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn topic_broadcast_roundtrip() {
    let (target, app_id, admin_token) = ephemeral("upstream-topic").await;
    let a = connect_admin(&target, &app_id, &admin_token).await;
    let b = connect_admin(&target, &app_id, &admin_token).await;

    let _pa = a.join_room("chat", "lobby").await;
    let _pb = b.join_room("chat", "lobby").await;
    let mut topics = b.subscribe_topic("chat", "lobby", "typing").await;

    // Join-room must land before broadcast.
    tokio::time::sleep(Duration::from_millis(400)).await;

    a.publish_topic("chat", "lobby", "typing", &json!({"from": "ada", "text": "hello"}))
        .await
        .expect("publish_topic");

    let msg = tokio::time::timeout(STEP, topics.next())
        .await
        .expect("topic message within timeout")
        .expect("topic stream yielded");
    assert!(
        json_contains(&msg, "hello") || json_contains(&msg, "ada"),
        "unexpected topic payload: {msg}"
    );

    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn change_current_user_reconnects_as_guest() {
    let (target, app_id, admin_token) = ephemeral("upstream-change-user").await;
    let client = connect_admin(&target, &app_id, &admin_token).await;
    let admin_session = client.session_id().await;

    let guest = Auth::with_api_uri(&app_id, &target.api_uri)
        .sign_in_as_guest()
        .await
        .expect("guest");
    client
        .change_current_user(Some(&guest.refresh_token))
        .await
        .expect("changeCurrentUser");

    let new_session = client.session_id().await;
    assert!(new_session.is_some());
    if let (Some(before), Some(after)) = (admin_session, new_session.clone()) {
        assert_ne!(before, after, "reconnect should mint a new session");
    }
    let auth = client.get_auth().await;
    assert!(
        auth.is_some(),
        "user should be present after changeCurrentUser"
    );
    client.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn perf_transact_visible_p50() {
    let (target, app_id, admin_token) = ephemeral("upstream-perf-crud").await;
    let writer = connect_admin(&target, &app_id, &admin_token).await;
    let reader = connect_admin(&target, &app_id, &admin_token).await;
    let q = json!({"notes": {}});
    let mut stream = reader.subscribe(&q).await;
    let _ = tokio::time::timeout(STEP, stream.next()).await;

    let mut samples = Vec::new();
    for i in 0..5 {
        let id = new_id();
        let marker = format!("perf-{i}");
        let started = Instant::now();
        writer
            .transact_chunks(&[tx("notes", id.as_str()).update(CoreValue::from(json!({
                "text": marker,
            })))])
            .await
            .expect("perf transact");
        wait_pred(&mut stream, STEP, |v| json_contains(v, &marker)).await;
        samples.push(started.elapsed());
    }

    let p50 = median(samples.clone());
    assert!(
        p50 < PERF_P50,
        "transact-visible p50 {p50:?} exceeded {PERF_P50:?} (samples {samples:?})"
    );

    writer.close().await;
    reader.close().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn perf_presence_p50() {
    let (target, app_id, admin_token) = ephemeral("upstream-perf-presence").await;
    let a = connect_admin(&target, &app_id, &admin_token).await;
    let b = connect_admin(&target, &app_id, &admin_token).await;
    let mut presence = b.join_room("chat", "lobby").await;
    let _ = a.join_room("chat", "lobby").await;
    let _ = tokio::time::timeout(STEP, presence.next()).await;

    let mut samples = Vec::new();
    for i in 0..5 {
        let marker = format!("tick-{i}");
        let started = Instant::now();
        a.publish_presence("chat", "lobby", &json!({ "tick": marker }))
            .await;
        wait_presence(&mut presence, STEP, |v| json_contains(v, &marker)).await;
        samples.push(started.elapsed());
    }

    let p50 = median(samples.clone());
    assert!(
        p50 < PERF_P50,
        "presence p50 {p50:?} exceeded {PERF_P50:?} (samples {samples:?})"
    );

    a.close().await;
    b.close().await;
}
