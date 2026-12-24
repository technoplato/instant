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

/// How long a test waits for a word or the end of a program it started. On a
/// busy machine one takes seconds to come up.
const OF_A_CHILD: Duration = Duration::from_secs(30);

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

    // Wait for the rejoin's own refresh-presence, then verify subsequent live
    // updates from the server also arrive on the existing PresenceStream.
    let _ = next_presence(&mut stream, 1000).await;
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-presence",
        "room-id": "mac",
        "data": {"peer-2": {"peer-id": "peer-2", "data": {"status": "watching"}}}
    })));
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut saw_peer_2 = false;
    while std::time::Instant::now() < deadline {
        if let Some(v) = next_presence(&mut stream, 500).await {
            if v.get("peer-2").is_some() {
                saw_peer_2 = true;
                break;
            }
        }
    }
    assert!(
        saw_peer_2,
        "presence stream must continue delivering updates after drop + rejoin"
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_timeout_bounds_close_when_server_never_sends_leave_room_ok() {
    let mock = Mock::start(Opts {
        drop_leave_ok: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let opts = ClientOptions::default().with_leave_timeout(Duration::from_millis(120));
    let client = InstantAsync::with_options(cfg, opts).await.expect("connect");
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available"})))
        .await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    let t0 = std::time::Instant::now();
    client.close().await;
    let elapsed = t0.elapsed();
    println!("MEASURED drop_leave_ok close_elapsed={elapsed:?}");
    assert!(
        elapsed >= Duration::from_millis(100) && elapsed < Duration::from_secs(2),
        "close() must wait up to leave_timeout (120ms) then close cleanly without hanging (took {elapsed:?})"
    );
    assert_eq!(mock.frames_with_op("leave-room").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_loop_heartbeat_advances_only_when_work_loop_beats() {
    use instant_client::PresenceHeartbeat;
    use std::sync::Arc;

    let mock = Mock::start(Opts::default()).await;
    let client = Arc::new(connect(&mock).await);
    let _p = client.join_room("daemon", "mac").await;

    let mut base = serde_json::Map::new();
    base.insert("role".into(), json!("daemon"));
    let mut hb = PresenceHeartbeat::new(client.clone(), "daemon", "mac", base);

    assert_eq!(hb.beat().await, 1);
    assert_eq!(hb.beat().await, 2);
    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || m2.frames_with_op("set-presence").len() >= 2)
            .await
            .is_some()
    );

    // Pause the work loop while the socket keeps answering server pings.
    mock.send(Ctl::Ping);
    mock.send(Ctl::Ping);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let frames = mock.frames_with_op("set-presence");
    let beats: Vec<u64> = frames
        .iter()
        .filter_map(|(_, f)| f["data"]["beat"].as_u64())
        .collect();
    let has_ts = frames
        .iter()
        .all(|(_, f)| f["data"]["beatAtMs"].as_u64().unwrap_or(0) > 0);
    println!("MEASURED heartbeat beats={beats:?} pongs={}", mock.conns()[0].pongs);
    assert_eq!(beats, vec![1, 2], "paused work loop must not advance heartbeat even while pings answer");
    assert!(has_ts, "heartbeat frames must include beatAtMs");
    assert!(mock.conns()[0].pongs >= 2, "socket task still answers server pings");
    client.close().await;
}

/// Hidden child entry point invoked by the `t18_*` subprocess tests via
/// `current_exe() --exact __presence_child_entry --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "subprocess helper invoked by t18_* tests"]
async fn __presence_child_entry() {
    use instant_client::{
        install_presence_panic_hook, shutdown_with_presence, wait_for_shutdown_signal,
    };
    use std::io::Write;
    use std::sync::Arc;

    let Ok(url) = std::env::var("INSTANT_T18_WS_URL") else {
        return;
    };
    let mode = std::env::var("INSTANT_T18_MODE").unwrap_or_else(|_| "sigterm".into());
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&url);
    let client = Arc::new(InstantAsync::new(cfg).await.expect("child connect"));
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available"})))
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut base = serde_json::Map::new();
    base.insert("role".into(), json!("daemon"));
    match mode.as_str() {
        "double_install" => {
            let mut base1 = base.clone();
            base1.insert("generation".into(), json!(1));
            install_presence_panic_hook(
                client.clone(),
                "daemon",
                "mac",
                base1,
                tokio::runtime::Handle::current(),
                Duration::from_millis(300),
            );
            let mut base2 = base;
            base2.insert("generation".into(), json!(2));
            install_presence_panic_hook(
                client.clone(),
                "daemon",
                "mac",
                base2,
                tokio::runtime::Handle::current(),
                Duration::from_millis(300),
            );
        }
        "duration_max" => {
            install_presence_panic_hook(
                client.clone(),
                "daemon",
                "mac",
                base,
                tokio::runtime::Handle::current(),
                Duration::MAX,
            );
        }
        _ => {
            install_presence_panic_hook(
                client.clone(),
                "daemon",
                "mac",
                base,
                tokio::runtime::Handle::current(),
                Duration::from_millis(300),
            );
        }
    }

    println!("READY {}", std::process::id());
    let _ = std::io::stdout().flush();

    match mode.as_str() {
        "panic" | "double_install" => {
            let h = tokio::spawn(async {
                panic!("the work loop died");
            });
            let _ = h.await;
            println!("PANICKED-BUT-ALIVE");
            let _ = std::io::stdout().flush();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        "concurrent_panic" | "duration_max" => {
            // Thread 1 panics first and begins the delayed failed-presence flush.
            // Thread 2 panics 15ms later; it must NOT abort the process before
            // Thread 1 finishes flushing `status: "failed"` to the server.
            let t1 = std::thread::spawn(|| {
                panic!("primary worker panicked first");
            });
            std::thread::sleep(Duration::from_millis(15));
            let t2 = std::thread::spawn(|| {
                panic!("secondary worker panicked concurrently");
            });
            let _ = t1.join();
            let _ = t2.join();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        _ => {
            let sig = wait_for_shutdown_signal().await;
            shutdown_with_presence(
                &client,
                "daemon",
                "mac",
                Some(&json!({"status": "stopping", "reason": sig})),
            )
            .await;
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t18_sigterm_publishes_stopping_leaves_room_waits_for_ok_and_exits_cleanly() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mock = Mock::start(Opts {
        leave_delay: Duration::from_millis(60),
        ..Opts::default()
    })
    .await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args(["--exact", "__presence_child_entry", "--ignored", "--nocapture"])
        .env("INSTANT_T18_WS_URL", mock.url())
        .env("INSTANT_T18_MODE", "sigterm")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let mut ready = false;
    while let Ok(Ok(Some(line))) = tokio::time::timeout(OF_A_CHILD, lines.next_line()).await {
        if line.starts_with("READY ") {
            ready = true;
            break;
        }
    }
    assert!(ready, "child never printed READY");

    let pid = child.id().expect("child pid");
    let t0 = std::time::Instant::now();
    let status = std::process::Command::new("/bin/kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success());

    let exit = tokio::time::timeout(OF_A_CHILD, child.wait())
        .await
        .expect("child exited on SIGTERM")
        .expect("wait child");
    let elapsed = t0.elapsed();

    let m2 = mock.clone();
    assert!(wait_until(2000, move || m2.conns()[0].ended.is_some()).await.is_some());

    let sets = mock.frames_with_op("set-presence");
    let leaves = mock.frames_with_op("leave-room");
    let conn = &mock.conns()[0];
    println!(
        "MEASURED t18_sigterm exit={exit} elapsed={elapsed:?} sets={} leaves={} leave_ok_before_close={}",
        sets.len(),
        leaves.len(),
        conn.leave_ok_sent_at.is_some_and(|ok| conn.ended.as_ref().is_some_and(|e| e.0 >= ok))
    );
    assert!(exit.success(), "SIGTERM graceful shutdown must exit 0");
    assert!(
        sets.iter().any(|(_, f)| f["data"]["status"] == "stopping" && f["data"]["reason"] == "SIGTERM"),
        "must publish stopping presence on SIGTERM (got {sets:?})"
    );
    assert_eq!(leaves.len(), 1, "must send leave-room on SIGTERM");
    let ok_at = conn.leave_ok_sent_at.expect("must wait for leave-room-ok");
    assert!(conn.ended.as_ref().unwrap().0 >= ok_at, "must not close before leave-room-ok");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t18_panic_in_work_task_reports_failed_presence_and_exits_nonzero_immediately() {
    use instant_client::PANIC_EXIT_CODE;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mock = Mock::start(Opts::default()).await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args(["--exact", "__presence_child_entry", "--ignored", "--nocapture"])
        .env("INSTANT_T18_WS_URL", mock.url())
        .env("INSTANT_T18_MODE", "panic")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let mut saw_zombie = false;
    while let Ok(Ok(Some(line))) = tokio::time::timeout(OF_A_CHILD, lines.next_line()).await {
        if line.starts_with("PANICKED-BUT-ALIVE") {
            saw_zombie = true;
            break;
        }
    }

    let exit = tokio::time::timeout(OF_A_CHILD, child.wait())
        .await
        .expect("panicked child must exit immediately, not live on as zombie")
        .expect("wait child");

    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || m2.conns()[0].ended.is_some()).await.is_some(),
        "server must observe socket close immediately after panic exit"
    );

    let sets = mock.frames_with_op("set-presence");
    println!(
        "MEASURED t18_panic exit={exit:?} saw_zombie={saw_zombie} set_presence_frames={sets:?}"
    );
    assert!(!saw_zombie, "process must NOT survive a task panic as a zombie");
    assert_eq!(
        exit.code(),
        Some(PANIC_EXIT_CODE),
        "panic hook must exit with PANIC_EXIT_CODE (101)"
    );
    assert!(
        sets.iter().any(|(_, f)| {
            f["data"]["status"] == "failed"
                && f["data"]["reason"]
                    .as_str()
                    .unwrap_or("")
                    .contains("the work loop died")
        }),
        "panic hook must report failed status and panic reason before exiting (got {sets:?})"
    );
}

/// Real Instant (`session.clj:1541`) runs `:init` and `:join-room`/`:add-query`
/// on separate receive-q worker groups, so sending `join-room` or `add-query`
/// before `init-ok` fails with `get-auth!` error. On reconnect, the client must
/// wait for `init-ok` before re-sending rooms, queries, and pending writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_waits_for_init_ok_before_rejoining_rooms_and_queries() {
    let mock = Mock::start(Opts {
        init_delay: Duration::from_millis(40),
        ..Opts::default()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut sub = client.subscribe(&json!({"todos": {}})).await;
    let first = tokio::time::timeout(Duration::from_secs(2), sub.next())
        .await
        .expect("initial query")
        .expect("stream")
        .expect("ok");
    assert_eq!(row_ids(&first, "todos"), vec!["t1"]);

    let mut pres = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available", "beat": 5})))
        .await;
    let _ = next_presence(&mut pres, 2000).await.expect("initial presence");

    // Drop connection -> client reconnects against server with 40ms init_delay.
    mock.send(Ctl::DropAll);
    let m2 = mock.clone();
    assert!(
        wait_until(3000, move || {
            m2.frames_with_op("join-room").iter().any(|(c, _)| *c == 1)
        })
        .await
        .is_some(),
        "must rejoin on connection 1"
    );
    tokio::time::sleep(Duration::from_millis(120)).await;

    // On real Instant, if join-room or add-query raced ahead of init-ok, the
    // server returned an error frame (counted as unrouted_replies or query error)
    // and never delivered the rejoined room's refresh-presence.
    let live = client.liveness().await;
    let after = next_presence(&mut pres, 1000).await;
    println!(
        "MEASURED init_ordering counters={:?} presence_after_rejoin={:?}",
        live.counters, after
    );
    assert_eq!(
        live.counters.unrouted_replies, 0,
        "join-room raced ahead of init-ok and was rejected by server"
    );
    assert!(
        after.is_some(),
        "rejoined room must receive refresh-presence after init-ok"
    );
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf4_concurrent_panic_does_not_abort_before_first_thread_flushes_presence() {
    use instant_client::PANIC_EXIT_CODE;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mock = Mock::start(Opts {
        set_presence_delay: Duration::from_millis(140),
        ..Opts::default()
    })
    .await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args(["--exact", "__presence_child_entry", "--ignored", "--nocapture"])
        .env("INSTANT_T18_WS_URL", mock.url())
        .env("INSTANT_T18_MODE", "concurrent_panic")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let mut ready = false;
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(OF_A_CHILD, lines.next_line()).await
    {
        if line.starts_with("READY ") {
            ready = true;
            break;
        }
    }
    assert!(ready, "child never printed READY");
    let panic_start = std::time::Instant::now();

    let exit = tokio::time::timeout(OF_A_CHILD, child.wait())
        .await
        .expect("concurrent-panic child must exit")
        .expect("wait child");
    let elapsed = panic_start.elapsed();

    let sets = mock.frames_with_op("set-presence");
    println!(
        "MEASURED sf4_concurrent_panic exit={exit:?} elapsed={elapsed:?} sets={sets:?}"
    );
    assert_eq!(exit.code(), Some(PANIC_EXIT_CODE));
    assert!(
        sets.iter().any(|(_, f)| {
            f["data"]["status"] == "failed"
                && f["data"]["reason"]
                    .as_str()
                    .unwrap_or("")
                    .contains("primary worker panicked first")
        }),
        "primary panicking thread must flush failed presence (got {sets:?})"
    );
    assert!(
        elapsed >= Duration::from_millis(120),
        "secondary panicking thread aborted the process after {elapsed:?} BEFORE the primary thread's 140ms presence flush completed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf4_r2_double_install_replaces_target_and_flushes_without_premature_exit() {
    use instant_client::PANIC_EXIT_CODE;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mock = Mock::start(Opts::default()).await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args(["--exact", "__presence_child_entry", "--ignored", "--nocapture"])
        .env("INSTANT_T18_WS_URL", mock.url())
        .env("INSTANT_T18_MODE", "double_install")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let mut ready = false;
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(OF_A_CHILD, lines.next_line()).await
    {
        if line.starts_with("READY ") {
            ready = true;
            break;
        }
    }
    assert!(ready, "child never printed READY");

    let exit = tokio::time::timeout(OF_A_CHILD, child.wait())
        .await
        .expect("double-install child must exit")
        .expect("wait child");

    let sets = mock.frames_with_op("set-presence");
    println!(
        "MEASURED sf4_r2_double_install exit={exit:?} sets={sets:?}"
    );
    assert_eq!(exit.code(), Some(PANIC_EXIT_CODE));
    assert!(
        sets.iter().any(|(_, f)| {
            f["data"]["status"] == "failed"
                && f["data"]["generation"] == 2
                && f["data"]["reason"]
                    .as_str()
                    .unwrap_or("")
                    .contains("the work loop died")
        }),
        "double-installed presence panic hook must flush failed presence with the latest target (generation=2) instead of colliding on IN_PANIC_HOOK and exiting early (got {sets:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf4_r2_duration_max_flush_timeout_does_not_overflow() {
    use instant_client::PANIC_EXIT_CODE;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    let mock = Mock::start(Opts {
        set_presence_delay: Duration::from_millis(120),
        ..Opts::default()
    })
    .await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args(["--exact", "__presence_child_entry", "--ignored", "--nocapture"])
        .env("INSTANT_T18_WS_URL", mock.url())
        .env("INSTANT_T18_MODE", "duration_max")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let stderr_task = tokio::spawn(async move {
        let mut buf = String::new();
        let _ = stderr.read_to_string(&mut buf).await;
        buf
    });
    let mut lines = BufReader::new(stdout).lines();
    let mut ready = false;
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(OF_A_CHILD, lines.next_line()).await
    {
        if line.starts_with("READY ") {
            ready = true;
            break;
        }
    }
    assert!(ready, "child never printed READY");
    let panic_start = std::time::Instant::now();

    let exit = tokio::time::timeout(OF_A_CHILD, child.wait())
        .await
        .expect("duration_max child must exit")
        .expect("wait child");
    let elapsed = panic_start.elapsed();
    let stderr_text = stderr_task.await.unwrap_or_default();

    let sets = mock.frames_with_op("set-presence");
    println!(
        "MEASURED sf4_r2_duration_max exit={exit:?} elapsed={elapsed:?} sets={sets:?}"
    );
    assert_eq!(exit.code(), Some(PANIC_EXIT_CODE));
    assert!(
        !stderr_text.contains("overflow when adding durations"),
        "Duration::MAX flush_timeout must not overflow when adding slack (stderr: {stderr_text})"
    );
    assert!(
        sets.iter().any(|(_, f)| {
            f["data"]["status"] == "failed"
                && f["data"]["reason"]
                    .as_str()
                    .unwrap_or("")
                    .contains("primary worker panicked first")
        }),
        "Duration::MAX flush_timeout must still flush failed presence (got {sets:?}, stderr: {stderr_text})"
    );
    assert!(
        elapsed >= Duration::from_millis(100),
        "Duration::MAX overflowed and aborted after {elapsed:?} before the 120ms flush completed (stderr: {stderr_text})"
    );
}

/// Asks until `room_joined` answers `want`, for at most `ms`.
async fn joined_becomes(reactor: &instant_client::Reactor, want: bool, ms: u64) -> bool {
    let until = std::time::Instant::now() + Duration::from_millis(ms);
    while std::time::Instant::now() < until {
        if reactor.room_joined("daemon", "mac").await == want {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_is_joined_once_the_server_says_so_and_not_while_the_socket_is_down() {
    // A session takes 400 ms to open, so a dropped socket stays down that long.
    let mock = Mock::start(Opts { init_delay: Duration::from_millis(400), ..Opts::default() }).await;
    let client = connect(&mock).await;
    let reactor = client.reactor().clone();
    assert!(!reactor.room_joined("daemon", "mac").await, "a room nobody joined");

    let mut told = reactor.join_room("daemon", "mac").await;
    assert!(joined_becomes(&reactor, true, 3_000).await, "the server answered the join");

    // The join's presence frame has come too: nothing more is owed the watcher.
    for _ in 0..400 {
        if reactor.get_presence("daemon", "mac").await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(reactor.get_presence("daemon", "mac").await.is_some(), "the room's presence came");

    // The socket drops: whoever watches the room is told, and it is not joined.
    told.borrow_and_update();
    mock.send(Ctl::DropAll);
    assert!(
        tokio::time::timeout(Duration::from_millis(350), told.changed()).await.is_ok(),
        "the room's watchers are told when the socket drops"
    );
    assert!(!reactor.room_joined("daemon", "mac").await, "not joined while the socket is down");

    // The next session joins it again.
    assert!(joined_becomes(&reactor, true, 3_000).await, "joined again by the next session");

    reactor.leave_room("daemon", "mac").await;
    assert!(!reactor.room_joined("daemon", "mac").await, "a room that was left");
}

/// Every presence the server was sent in frames of its own, in their order.
fn told(mock: &Mock) -> Vec<Value> {
    mock.frames_with_op("set-presence").into_iter().map(|(_, frame)| frame["data"].clone()).collect()
}

/// A host says its presence as often as it likes. A frame that says nothing
/// new would wake the radio, and every peer's, for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_presence_that_is_the_same_is_not_sent_again() {
    let mock = Mock::start(Opts::default()).await;
    let client = connect(&mock).await;
    let _room = client.join_room("daemon", "mac").await;
    let (on, off) = (json!({"status": "on", "n": 1}), json!({"status": "off", "n": 1}));
    let says = async |said: &Value| client.publish_presence("daemon", "mac", said).await;
    for said in [&on, &on, &on, &off, &off, &on] {
        says(said).await;
    }
    let is_told = |expected: Vec<Value>| {
        let mock = mock.clone();
        async move { wait_until(2000, move || told(&mock) == expected).await.is_some() }
    };
    let mut expected = vec![on.clone(), off.clone(), on.clone()];
    assert!(is_told(expected.clone()).await, "each change once: {:?}", told(&mock));

    // The next connection's join says it.
    mock.send(Ctl::DropAll);
    let joins = mock.clone();
    let joined = wait_until(2000, move || joins.frames_with_op("join-room").len() == 2).await;
    assert!(joined.is_some(), "the room is joined again");
    assert_eq!(mock.frames_with_op("join-room")[1].1["data"], on);
    says(&on).await;
    says(&off).await;
    expected.push(off.clone());
    assert!(is_told(expected.clone()).await, "{:?}", told(&mock));

    // Whoever left is nobody there, and says it anew.
    client.leave_room("daemon", "mac").await;
    let _room = client.join_room("daemon", "mac").await;
    says(&off).await;
    expected.push(off);
    assert!(is_told(expected.clone()).await, "{:?}", told(&mock));

    // One that a second screen joins with is known here, and not to the
    // server.
    let _other = client.join_room("daemon", "watch").await;
    let _second = client.join_room_with_presence("daemon", "watch", Some(on.clone())).await;
    client.publish_presence("daemon", "watch", &on).await;
    expected.push(on);
    assert!(is_told(expected).await, "{:?}", told(&mock));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_presence_the_server_refused_is_sent_when_it_is_said_again() {
    let mock = Mock::start(Opts { error_on_set_presence: true, ..Opts::default() }).await;
    let client = connect(&mock).await;
    let _room = client.join_room("daemon", "mac").await;
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    while told(&mock).len() < 2 {
        assert!(tokio::time::Instant::now() < until, "it was sent once, and refused");
        client.publish_presence("daemon", "mac", &json!({"status": "on"})).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The last user's connection is still open when the user changes. What the
/// new user says to a room goes out over their own, never over that one.
/// (On one thread the client finds the change and the message waiting
/// together, and takes either first.)
#[tokio::test]
async fn what_a_new_user_says_is_not_said_over_the_last_users_session() {
    let mock = Mock::start(Opts::default()).await;
    let token = |n: usize| format!("token-{n}");
    let cfg = ConnectionConfig::user("app", &token(0)).with_ws_uri(&mock.url());
    let opts = ClientOptions::default().with_backoff(Duration::from_millis(1), Duration::from_millis(5));
    let client = InstantAsync::with_options(cfg, opts).await.expect("connect to the fake server");
    client.wait_until_ready().await.expect("a session");
    for n in 1..=20 {
        let (user, said) = (token(n), json!(token(n)));
        let (changed, sent) = tokio::join!(
            client.change_current_user(Some(&user)),
            client.publish_topic("daemon", "mac", "who", &said),
        );
        changed.expect("another user");
        sent.expect("taken to be sent");
        let server = mock.clone();
        let came = wait_until(2000, move || server.frames_with_op("client-broadcast").len() == n).await;
        assert!(came.is_some(), "what user {n} said never came");
    }
    let opened_by: Vec<Value> =
        mock.frames_with_op("init").into_iter().map(|(_, init)| init["refresh-token"].clone()).collect();
    for (over, frame) in mock.frames_with_op("client-broadcast") {
        assert_eq!(opened_by[over], frame["data"], "said over another user's session");
    }
}
