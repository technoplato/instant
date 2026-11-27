//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  LIVE VERIFICATION: VERSION CATALOG DROP & PRESENCE (ignored)               │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  `#[ignore]`d and gated by `support::live`: never runs on plain `cargo test`│
//! │  and never contacts Instant Cloud.                                          │
//! │                                                                             │
//! │  Run ONLY against our local Instant (under its lock) with cleanup:          │
//! │    INSTANT_TEST_API_URI=http://127.0.0.1:28888 \                            │
//! │    INSTANT_TEST_OWNER_TOKEN_FILE=/path/to/instant-owner-token.json \        │
//! │      cargo test -p instant-client --test live_version_and_presence \        │
//! │        -- --ignored --nocapture                                             │
//! │                                                                             │
//! │  Every test deletes its temporary app via `DELETE /dash/apps/<id>` and      │
//! │  asserts HTTP 200 even if the inner check fails.                            │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/live_version_and_presence.rs                 │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::{SinkExt, StreamExt};
use instant_admin::AdminClient;
use instant_client::connection::frame_with_id;
use instant_client::{ClientOptions, ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::live;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;

fn json_len(v: &Value) -> usize {
    serde_json::to_string(v).map(|s| s.len()).unwrap_or(0)
}

#[derive(Debug, Clone)]
struct RefreshMeasure {
    raw_bytes: usize,
    attrs_bytes: usize,
    result_bytes: usize,
    is_array_batch: bool,
}

async fn measure_raw_refresh(
    ws_uri: String,
    init_text: String,
    ready: Arc<tokio::sync::Barrier>,
    changed: Arc<tokio::sync::Barrier>,
) -> RefreshMeasure {
    let (ws, _) = tokio_tungstenite::connect_async(&ws_uri)
        .await
        .expect("raw ws connect");
    let (mut w, mut r) = ws.split();
    w.send(Message::Text(init_text.into())).await.unwrap();

    loop {
        if let Some(Ok(Message::Text(t))) = r.next().await {
            let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
            let op = v.get("op").and_then(Value::as_str).unwrap_or("");
            if op == "init-ok" {
                break;
            }
            if op == "error" {
                panic!("raw init refused: {t}");
            }
        }
    }

    w.send(Message::Text(
        json!({"op": "add-query", "q": {"items": {}}, "client-event-id": "q-1"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    loop {
        if let Some(Ok(Message::Text(t))) = r.next().await {
            let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
            let op = v.get("op").and_then(Value::as_str).unwrap_or("");
            if op == "add-query-ok" {
                break;
            }
            if op == "error" {
                panic!("raw add-query refused: {t}");
            }
        }
    }

    ready.wait().await;
    changed.wait().await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, r.next()).await {
        if let Message::Text(t) = msg {
            let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
            let is_array = v.is_array();
            let frame = if is_array {
                v.as_array()
                    .and_then(|a| {
                        a.iter()
                            .find(|item| item.get("op").and_then(Value::as_str) == Some("refresh-ok"))
                    })
                    .cloned()
                    .unwrap_or(Value::Null)
            } else {
                v.clone()
            };
            if frame.get("op").and_then(Value::as_str) == Some("refresh-ok") {
                let comps = frame
                    .get("computations")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let attrs_bytes = frame.get("attrs").map(json_len).unwrap_or(0);
                let result_bytes: usize = comps
                    .iter()
                    .map(|c| c.get("instaql-result").map(json_len).unwrap_or(0))
                    .sum();
                let _ = w.send(Message::Close(None)).await;
                return RefreshMeasure {
                    raw_bytes: t.len(),
                    attrs_bytes,
                    result_bytes,
                    is_array_batch: is_array,
                };
            }
        }
    }
    panic!("no refresh-ok arrived within 8 s");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_step8a_version_drops_attribute_catalog_on_refresh() {
    let target = live::require();
    let app = live::make_app(&target, "rust-instantdb test: client version").await;

    let target_b = target.clone();
    let app_b = app.clone();
    let body = async move {
        let target = target_b;
        let app = app_b;
        let admin = AdminClient::with_api_uri(&app.id, &app.admin_token, &target.api_uri);

        // Seed 50 ~200B rows to measure refresh-ok payload size.
        let filler = "x".repeat(180);
        let mut steps = Vec::with_capacity(50);
        let mut ids = Vec::with_capacity(50);
        for i in 0..50 {
            let id = uuid::Uuid::new_v4().to_string();
            steps.push(json!([
                "update",
                "items",
                id,
                {"title": format!("item {i}"), "body": filler, "n": i}
            ]));
            ids.push(id);
        }
        admin
            .transact(&Value::Array(steps))
            .await
            .expect("seed 50 rows");

        // Live Rust client using ConnectionConfig::init_message() (v0.22.75).
        let client_cfg =
            ConnectionConfig::admin(&app.id, &app.admin_token).with_ws_uri(&target.ws_uri);
        let versioned_init_text =
            frame_with_id("init-v", &client_cfg.init_message()).expect("serialize init");
        let unversioned_init_text = json!({
            "op": "init",
            "app-id": app.id,
            "__admin-token": app.admin_token,
            "client-event-id": "init-u",
        })
        .to_string();

        let client = InstantAsync::new(client_cfg)
            .await
            .expect("connect live InstantAsync");
        let mut sub = client.subscribe(&json!({"items": {}})).await;
        let initial = tokio::time::timeout(Duration::from_secs(8), sub.next())
            .await
            .expect("initial snapshot timeout")
            .expect("stream open")
            .expect("initial ok");
        assert_eq!(
            initial["items"].as_array().map(|a| a.len()),
            Some(50),
            "initial snapshot should carry 50 seeded rows"
        );

        let ready = Arc::new(tokio::sync::Barrier::new(3));
        let changed = Arc::new(tokio::sync::Barrier::new(3));
        let h_unver = tokio::spawn(measure_raw_refresh(
            target.ws_uri.clone(),
            unversioned_init_text,
            ready.clone(),
            changed.clone(),
        ));
        let h_ver = tokio::spawn(measure_raw_refresh(
            target.ws_uri.clone(),
            versioned_init_text,
            ready.clone(),
            changed.clone(),
        ));

        ready.wait().await;
        admin
            .transact(&json!([["update", "items", ids[7], {"title": "item 7, changed"}]]))
            .await
            .expect("update one row");
        changed.wait().await;

        let unver = h_unver.await.unwrap();
        let ver = h_ver.await.unwrap();

        // Confirm the live Rust client received the changed title cleanly.
        let mut saw_change = false;
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            if let Ok(Some(Ok(val))) =
                tokio::time::timeout(Duration::from_secs(2), sub.next()).await
            {
                if val["items"].as_array().is_some_and(|rows| {
                    rows.iter()
                        .any(|r| r.get("title").and_then(Value::as_str) == Some("item 7, changed"))
                }) {
                    saw_change = true;
                    break;
                }
            }
        }
        let liveness = client.liveness().await;
        client.close().await;

        let saved = unver.raw_bytes.saturating_sub(ver.raw_bytes);
        let pct = if unver.raw_bytes > 0 {
            (saved as f64 / unver.raw_bytes as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "MEASURED LIVE step8a unversioned_refresh_bytes={} (attrs={} B, result={} B) -> versioned_v0.22.75_refresh_bytes={} (attrs={} B, result={} B, array_batch={}) saved={} B ({:.1}%) counters={:?}",
            unver.raw_bytes,
            unver.attrs_bytes,
            unver.result_bytes,
            ver.raw_bytes,
            ver.attrs_bytes,
            ver.result_bytes,
            ver.is_array_batch,
            saved,
            pct,
            liveness.counters
        );

        assert!(
            unver.attrs_bytes > 0,
            "unversioned baseline must carry the attribute catalog on refresh-ok"
        );
        assert_eq!(
            ver.attrs_bytes, 0,
            "v0.22.75 must drop the attribute catalog from refresh-ok"
        );
        assert!(
            ver.raw_bytes < unver.raw_bytes,
            "versioned refresh-ok ({}) must be strictly smaller than unversioned ({})",
            ver.raw_bytes,
            unver.raw_bytes
        );
        assert!(
            !ver.is_array_batch,
            "v0.22.75 must keep batched array frames OFF"
        );
        assert!(
            saw_change,
            "live InstantAsync must receive the updated row title cleanly"
        );
        assert_eq!(liveness.counters.unparsed_frames, 0);
        assert_eq!(liveness.counters.unknown_ops, 0);
        assert_eq!(liveness.counters.computations_without_result, 0);
    };

    let res = tokio::spawn(body).await;
    let del_status = live::delete_app(&target, &app).await;
    println!("CLEANUP live_step8a app={} delete_http={del_status:?}", app.id);
    if let Some(code) = del_status {
        assert_eq!(code, 200, "temp app deletion must return HTTP 200");
    }
    res.expect("live_step8a_version_drops_attribute_catalog_on_refresh failed");
}

/// Minimal loopback TCP proxy that can abruptly drop the active connection
/// (simulating a server TCP drop without touching the Instant server).
async fn start_drop_proxy(upstream: String) -> (String, Arc<Notify>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let addr = listener.local_addr().unwrap();
    let drop_now = Arc::new(Notify::new());
    let drop_clone = drop_now.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut client_tcp, _)) = listener.accept().await else {
                return;
            };
            let upstream = upstream.clone();
            let drop_sig = drop_clone.clone();
            tokio::spawn(async move {
                let Ok(mut server_tcp) = TcpStream::connect(&upstream).await else {
                    return;
                };
                tokio::select! {
                    _ = copy_bidirectional(&mut client_tcp, &mut server_tcp) => {}
                    _ = drop_sig.notified() => {
                        drop(client_tcp);
                        drop(server_tcp);
                    }
                }
            });
        }
    });
    (format!("ws://{addr}/runtime/session"), drop_now)
}

fn host_port_of_ws(ws_uri: &str) -> String {
    let rest = ws_uri
        .strip_prefix("ws://")
        .or_else(|| ws_uri.strip_prefix("wss://"))
        .expect("ws uri");
    rest.split('/').next().expect("host:port").to_string()
}

/// Find a peer with matching `tag` in a presence snapshot map.
fn find_peer_by_tag(presence: &Value, tag: &str) -> Option<(String, Value)> {
    let obj = presence.as_object()?;
    for (sess_id, env) in obj {
        let data = env.get("data").unwrap_or(env);
        if data.get("tag").and_then(Value::as_str) == Some(tag) {
            return Some((sess_id.clone(), data.clone()));
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_presence_room_rejoin_after_drop_and_clean_leave_zero_ghosts() {
    let target = live::require();
    let app = live::make_app(&target, "rust-instantdb test: live presence").await;

    let target_b = target.clone();
    let app_b = app.clone();
    let body = async move {
        let target = target_b;
        let app = app_b;
        let room_id = format!("live-presence-{}", &app.id[..8]);

        // Observer runs with our v0.22.75 client, exercising live editscript
        // `patch-presence` (+ / r / 2-element -) from the real Instant server!
        let obs_cfg =
            ConnectionConfig::admin(&app.id, &app.admin_token).with_ws_uri(&target.ws_uri);
        let observer = InstantAsync::new(obs_cfg).await.expect("connect observer");
        let mut obs_stream = observer
            .join_room_with_presence("daemon", &room_id, Some(json!({"role": "observer"})))
            .await;

        // -----------------------------------------------------------------
        // Part A (presence rejoin): Server/proxy TCP drop -> automatic room
        // rejoin with LATEST published presence (not initial presence).
        // -----------------------------------------------------------------
        let upstream = host_port_of_ws(&target.ws_uri);
        let (proxy_ws, drop_now) = start_drop_proxy(upstream).await;
        let peer_cfg = ConnectionConfig::admin(&app.id, &app.admin_token).with_ws_uri(&proxy_ws);
        let peer_opts = ClientOptions::default()
            .with_backoff(Duration::from_millis(50), Duration::from_millis(200));
        let peer = InstantAsync::with_options(peer_cfg, peer_opts)
            .await
            .expect("connect peer via proxy");
        let _peer_rx = peer
            .join_room_with_presence(
                "daemon",
                &room_id,
                Some(json!({"tag": "drop-peer", "status": "starting", "beat": 1})),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        peer.publish_presence(
            "daemon",
            &room_id,
            &json!({"tag": "drop-peer", "status": "available", "beat": 2}),
        )
        .await;

        // Wait for observer to see initial session with status="available", beat=2.
        let mut first_sess_id: Option<String> = None;
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            if let Some(p) = observer.get_presence("daemon", &room_id).await {
                if let Some((sid, data)) = find_peer_by_tag(&p, "drop-peer") {
                    if data["status"] == "available" && data["beat"] == 2 {
                        first_sess_id = Some(sid);
                        break;
                    }
                }
            }
            let _ = tokio::time::timeout(Duration::from_millis(200), obs_stream.next()).await;
        }
        let first_sid = first_sess_id.expect("observer must see drop-peer before drop");

        // Abruptly sever the peer's TCP connection via the proxy.
        let t_drop = Instant::now();
        drop_now.notify_waiters();

        // Wait for observer to see the peer rejoin under a NEW session id with
        // its LATEST presence (`status: "available", beat: 2`).
        let mut rejoined_data: Option<Value> = None;
        let mut rejoined_elapsed: Option<Duration> = None;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(p) = observer.get_presence("daemon", &room_id).await {
                if let Some((sid, data)) = find_peer_by_tag(&p, "drop-peer") {
                    if sid != first_sid {
                        rejoined_data = Some(data);
                        rejoined_elapsed = Some(t_drop.elapsed());
                        break;
                    }
                }
            }
            let _ = tokio::time::timeout(Duration::from_millis(150), obs_stream.next()).await;
        }
        let peer_conns = peer.liveness().await.connections;
        peer.close().await;

        println!(
            "MEASURED LIVE presence_rejoin elapsed={rejoined_elapsed:?} peer_conns={peer_conns} rejoined_data={rejoined_data:?}"
        );
        assert!(
            peer_conns >= 2,
            "peer must reconnect after TCP drop (connections={peer_conns})"
        );
        assert_eq!(
            rejoined_data.as_ref().and_then(|d| d.get("status")).and_then(Value::as_str),
            Some("available"),
            "rejoined peer must advertise latest status `available`, not initial `starting`"
        );
        assert_eq!(
            rejoined_data.as_ref().and_then(|d| d.get("beat")).and_then(Value::as_i64),
            Some(2),
            "rejoined peer must advertise latest beat=2"
        );

        // -----------------------------------------------------------------
        // Part B (presence leave): Clean leave + immediate close -> 0 ghosts
        // across 6 consecutive cycles (3x leave_room+close, 3x close).
        // -----------------------------------------------------------------
        let mut leave_ms_list = Vec::new();
        for cycle in 0..6 {
            let tag = format!("ghost-check-{cycle}");
            let cfg =
                ConnectionConfig::admin(&app.id, &app.admin_token).with_ws_uri(&target.ws_uri);
            let p = InstantAsync::new(cfg).await.expect("connect cycle peer");
            let _rx = p
                .join_room_with_presence("daemon", &room_id, Some(json!({"tag": tag, "cycle": cycle})))
                .await;

            // Wait until observer sees this cycle's peer.
            let mut appeared = false;
            let dl = Instant::now() + Duration::from_secs(6);
            while Instant::now() < dl {
                if let Some(pres) = observer.get_presence("daemon", &room_id).await {
                    if find_peer_by_tag(&pres, &tag).is_some() {
                        appeared = true;
                        break;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(150), obs_stream.next()).await;
            }
            assert!(appeared, "observer must see cycle {cycle} peer join");

            // Immediate clean leave / close.
            let t_leave = Instant::now();
            if cycle % 2 == 0 {
                p.leave_room("daemon", &room_id).await;
                p.close().await;
            } else {
                p.close().await;
            }

            // Observer must see the peer vanish via `patch-presence` 2-element
            // delete well under 2 s (ghosts linger 9.5–56.9 s).
            let mut vanished_at: Option<Duration> = None;
            let dl = Instant::now() + Duration::from_secs(3);
            while Instant::now() < dl {
                if let Some(pres) = observer.get_presence("daemon", &room_id).await {
                    if find_peer_by_tag(&pres, &tag).is_none() {
                        vanished_at = Some(t_leave.elapsed());
                        break;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(100), obs_stream.next()).await;
            }
            let elapsed = vanished_at
                .unwrap_or_else(|| panic!("cycle {cycle} left a ghost member (>3 s)"));
            leave_ms_list.push(elapsed.as_millis());
            assert!(
                elapsed < Duration::from_secs(2),
                "cycle {cycle} took {elapsed:?} to vanish (possible ghost)"
            );
        }

        let obs_liveness = observer.liveness().await;
        observer.close().await;
        println!(
            "MEASURED LIVE presence_clean_leave cycles=6 ghosts=0 vanish_ms={leave_ms_list:?} observer_counters={:?}",
            obs_liveness.counters
        );
        assert_eq!(obs_liveness.counters.unparsed_frames, 0);
        assert_eq!(obs_liveness.counters.unknown_ops, 0);
    };

    let res = tokio::spawn(body).await;
    let del_status = live::delete_app(&target, &app).await;
    println!("CLEANUP live_presence app={} delete_http={del_status:?}", app.id);
    if let Some(code) = del_status {
        assert_eq!(code, 200, "temp app deletion must return HTTP 200");
    }
    res.expect("live_presence_room_rejoin_after_drop_and_clean_leave_zero_ghosts failed");
}
