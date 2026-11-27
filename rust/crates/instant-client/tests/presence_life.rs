//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  PRESENCE, ROOM LIFECYCLE, AND FAILURE REPORTING                            │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Probes t16, t17, t18 and Rust presence reconnect/leave lifecycle           │
//! │  bugs against the fake server:                                              │
//! │  • Rejoin with LATEST presence after forced reconnect AND server TCP drop   │
//! │  • Clojure editscript `patch-presence` (`+`, `r`, 2-element `-`, nested)    │
//! │  • Exact room matching without `:room_id` suffix collision                  │
//! │  • `leave_room()` and `close()` send `leave-room` and wait (bounded) for    │
//! │    `leave-room-ok` BEFORE closing the socket (0 instant-close ghosts)       │
//! │  • ConnectionConfig Debug redacts tokens (S8)                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/presence_life.rs                             │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ClientOptions, ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::time::Duration;
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let opts = ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(100));
    InstantAsync::with_options(cfg, opts)
        .await
        .expect("connect to the fake server")
}

async fn next_presence(
    s: &mut instant_client::async_api::PresenceStream,
    ms: u64,
) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t16_forced_reconnect_rejoins_with_latest_presence() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "starting"})))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    client
        .publish_presence("daemon", "mac", &json!({"status": "available", "beat": 3}))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("set-presence").is_empty()).await.is_some());

    client
        .change_current_user(None)
        .await
        .expect("forced reconnect");
    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || {
            m2.frames_with_op("join-room").iter().any(|(c, _)| *c == 1)
        })
        .await
        .is_some(),
        "must rejoin room on connection 1"
    );

    let rejoin = mock
        .frames_with_op("join-room")
        .into_iter()
        .find(|(c, _)| *c == 1)
        .map(|(_, f)| f["data"].clone());
    println!("MEASURED t16 rejoin_data={rejoin:?}");
    assert_eq!(
        rejoin,
        Some(json!({"status": "available", "beat": 3})),
        "forced reconnect must rejoin with the latest published presence, not initial"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_server_drop_rejoins_room_with_latest_presence() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;
    let mut stream = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "starting"})))
        .await;
    let _ = next_presence(&mut stream, 2000).await.expect("initial presence");

    client
        .publish_presence("daemon", "mac", &json!({"status": "available", "beat": 7}))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("set-presence").is_empty()).await.is_some());

    // Simulate the server dropping the TCP connection.
    mock.send(Ctl::DropAll);

    let m2 = mock.clone();
    let rejoined = wait_until(3000, move || {
        m2.frames_with_op("join-room").iter().any(|(c, _)| *c == 1)
    })
    .await;
    assert!(rejoined.is_some(), "must automatically rejoin room after server drop");

    let rejoin_data = mock
        .frames_with_op("join-room")
        .into_iter()
        .find(|(c, _)| *c == 1)
        .map(|(_, f)| f["data"].clone());
    println!("MEASURED presence_drop rejoin_after={rejoined:?} data={rejoin_data:?}");
    assert_eq!(
        rejoin_data,
        Some(json!({"status": "available", "beat": 7})),
        "rejoin after server drop must carry the latest published presence"
    );

    // Presence stream must still receive updates after the drop + rejoin.
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-presence",
        "room-id": "mac",
        "data": {"peer-2": {"peer-id": "peer-2", "data": {"status": "watching"}}}
    })));
    let after = next_presence(&mut stream, 2000).await;
    assert!(
        after.as_ref().and_then(|v| v.get("peer-2")).is_some(),
        "presence stream must continue delivering updates after drop + rejoin (got {after:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn patch_presence_applies_editscript_add_replace_and_two_element_delete() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;
    let mut stream = client.join_room("daemon", "mac").await;
    let _ = next_presence(&mut stream, 2000).await.expect("initial");

    // Seed two peers via refresh-presence.
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-presence",
        "room-id": "mac",
        "data": {
            "peer-a": {"peer-id": "peer-a", "data": {"status": "starting", "temp": 1}},
            "peer-b": {"peer-id": "peer-b", "data": {"status": "online"}}
        }
    })));
    let seeded = next_presence(&mut stream, 2000).await.expect("seeded");
    assert!(seeded.get("peer-a").is_some() && seeded.get("peer-b").is_some());

    // Apply real Clojure editscript patch-presence:
    // + add peer-c
    // r replace nested field on peer-a
    // - 2-element delete nested field on peer-a
    // + array append on peer-c
    // - 2-element delete removing peer-b completely (peer left!)
    mock.send(Ctl::SendRaw(json!({
        "op": "patch-presence",
        "room-id": "mac",
        "edits": [
            [["peer-c"], "+", {"peer-id": "peer-c", "data": {"status": "ok", "tags": ["x"]}}],
            [["peer-a", "data", "status"], "r", "busy"],
            [["peer-a", "data", "temp"], "-"],
            [["peer-c", "data", "tags", 1], "+", "y"],
            [["peer-b"], "-"]
        ]
    })));

    let patched = next_presence(&mut stream, 2000).await.expect("patched");
    println!("MEASURED patch_presence={patched}");
    assert!(
        patched.get("peer-b").is_none(),
        "2-element delete [[\"peer-b\"], \"-\"] must remove peer-b"
    );
    assert_eq!(
        patched["peer-a"]["data"]["status"],
        json!("busy"),
        "nested replace edit must update peer-a status"
    );
    assert!(
        patched["peer-a"]["data"].get("temp").is_none(),
        "2-element delete must remove nested key `temp`"
    );
    assert_eq!(
        patched["peer-c"]["data"]["tags"],
        json!(["x", "y"]),
        "array insert edit must append to tags"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_matching_does_not_collide_on_suffix() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;

    // Join ONLY ("a", "foo:bar") first. Its internal key is "a:foo:bar", which
    // ends with ":bar" — a suffix matcher falsely routes room_id="bar" here.
    let mut foo_bar = client.join_room("a", "foo:bar").await;
    let _ = next_presence(&mut foo_bar, 2000).await.expect("initial foo:bar");

    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-presence",
        "room-id": "bar",
        "data": {"stranger": {"peer-id": "stranger", "data": {"who": "bar-only"}}}
    })));
    let leaked = next_presence(&mut foo_bar, 300).await;
    println!("MEASURED suffix_collision_leaked={leaked:?}");
    assert!(
        leaked.is_none(),
        "refresh-presence for room-id `bar` must NOT route to room `foo:bar` (got {leaked:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t17_close_leaves_active_rooms_and_waits_for_leave_room_ok_before_closing() {
    let mock = Mock::start(Opts {
        leave_delay: Duration::from_millis(80),
        ..Opts::default()
    })
    .await;
    let client = connect(&mock).await;
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available"})))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    client.close().await;

    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || m2.conns()[0].ended.is_some()).await.is_some(),
        "server must observe socket close"
    );
    let leaves = mock.frames_with_op("leave-room");
    let conn = &mock.conns()[0];
    println!(
        "MEASURED t17 leaves={} leave_ok_sent={:?} ended={:?}",
        leaves.len(),
        conn.leave_ok_sent_at.is_some(),
        conn.ended.as_ref().map(|e| &e.1)
    );
    assert_eq!(leaves.len(), 1, "close() must send leave-room for every active room");
    let ok_at = conn
        .leave_ok_sent_at
        .expect("server must finish sending leave-room-ok before client closes socket");
    let end_at = conn.ended.as_ref().expect("socket closed").0;
    assert!(
        end_at >= ok_at,
        "client closed socket BEFORE receiving leave-room-ok (causes ghost members)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_leave_room_followed_immediately_by_close_waits_for_leave_room_ok() {
    let mock = Mock::start(Opts {
        leave_delay: Duration::from_millis(80),
        ..Opts::default()
    })
    .await;
    let client = connect(&mock).await;
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available"})))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    // Ghost-member trigger: leave_room immediately followed by close().
    client.leave_room("daemon", "mac").await;
    client.close().await;

    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || m2.conns()[0].ended.is_some()).await.is_some(),
        "server must observe socket close"
    );
    let conn = &mock.conns()[0];
    let ok_at = conn
        .leave_ok_sent_at
        .expect("leave_room + close must wait for leave-room-ok before closing socket");
    let end_at = conn.ended.as_ref().expect("socket closed").0;
    assert!(
        end_at >= ok_at,
        "socket closed before leave-room-ok arrived"
    );
}

#[test]
fn s8_connection_config_debug_redacts_tokens() {
    let admin = ConnectionConfig::admin("app-1", "super-secret-admin-token")
        .with_ws_uri("ws://127.0.0.1:1/runtime/session");
    let user = ConnectionConfig::user("app-1", "super-secret-refresh-token")
        .with_ws_uri("ws://127.0.0.1:1/runtime/session");

    let admin_dbg = format!("{admin:?}");
    let user_dbg = format!("{user:?}");
    assert!(
        !admin_dbg.contains("super-secret-admin-token"),
        "ConnectionConfig Debug must redact admin_token (got {admin_dbg})"
    );
    assert!(
        !user_dbg.contains("super-secret-refresh-token"),
        "ConnectionConfig Debug must redact refresh_token (got {user_dbg})"
    );
}
