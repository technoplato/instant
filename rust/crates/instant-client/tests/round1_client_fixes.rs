//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  ROUND 1 CLIENT FIXES (MF1-MF6, SF1, SF2, SF5)                              │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Regression tests for every instant-client protocol, transport, presence,   │
//! │  ref-count, and shutdown bug from the client reliability audit.             │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::connection::{NativeTransport, Transport};
use instant_client::error::ClientError;
use instant_client::reactor::ConnectionStatus;
use instant_client::{ClientOptions, ConnectionConfig, InstantAsync, InstantSync, Reactor};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
}

/// MF1: Confirmed mutations must not replay past processed_tx_id, and RefreshOk
/// on one query must advance processed_tx_id on quiet queries without inflating
/// their `refreshes` count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf1_refresh_on_one_query_does_not_replay_confirmed_tx_or_inflate_quiet_query() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "initial"}));
    mock.put("notes", "n1", json!({"title": "quiet-note"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let mut notes = client.subscribe(&json!({"notes": {}})).await;
    let _ = next_within(&mut todos, 3000).await.expect("todos initial");
    let _ = next_within(&mut notes, 3000).await.expect("notes initial");

    // Local write confirmed at tx_id = 101.
    let tx_id = client
        .transact(&json!([["add-triple", "t1", attr_id("todos", "title"), "optimistic-v1"]]))
        .await
        .expect("transact")
        .expect("tx_id");
    assert_eq!(tx_id, 101);
    let after_opt = next_within(&mut todos, 2000).await.expect("optimistic update");
    assert_eq!(after_opt["todos"][0]["title"], "optimistic-v1");

    // Another client overwrites t1 on the server at tx_id = 102, and only `todos`
    // appears in refresh-ok (`notes` stays quiet).
    mock.put("todos", "t1", json!({"title": "server-v2"}));
    mock.send(Ctl::RefreshWithTx {
        only: vec!["todos".into()],
        tx_id: 102,
    });

    let after_refresh = next_within(&mut todos, 2000)
        .await
        .expect("todos must update to server-v2");
    assert_eq!(
        after_refresh["todos"][0]["title"], "server-v2",
        "confirmed mutation (tx_id 101 <= processed_tx_id 102) must NOT replay over server-v2"
    );

    // Quiet `notes` query must still report only its 1 initial refresh.
    let live = client.liveness().await;
    let notes_live = live
        .queries
        .iter()
        .find(|q| q.query.get("notes").is_some())
        .expect("notes liveness");
    assert_eq!(
        notes_live.refreshes, 1,
        "advancing processed_tx_id on unchanged query must not inflate refreshes count"
    );

    // Even if `todos` receives a follow-up refresh with a lower/missing tx_id or
    // another update, the confirmed mutation must already have been cleaned up.
    mock.put("todos", "t1", json!({"title": "server-v3"}));
    mock.send(Ctl::Refresh {
        only: vec!["todos".into()],
    });
    let after_v3 = next_within(&mut todos, 2000)
        .await
        .expect("todos v3 refresh");
    assert_eq!(
        after_v3["todos"][0]["title"], "server-v3",
        "confirmed mutation must have been freed when quiet query advanced processed_tx_id"
    );
    client.close().await;
}

/// MF2: Closing/dropping NativeTransport against a hung peer must be bounded
/// and abort the read task instead of leaking it forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf2_hung_transport_close_aborts_read_task_promptly() {
    let mock = Mock::start(Opts::default()).await;
    // Let the server accept task settle.
    tokio::time::sleep(Duration::from_millis(30)).await;

    let (transport, rx) = NativeTransport::connect(&mock.url())
        .await
        .expect("connect transport");
    let m2 = mock.clone();
    assert!(wait_until(2000, move || m2.conn_count() >= 1).await.is_some());

    // Hang the server socket (keeps TCP open, never sends EOF or Close).
    mock.send(Ctl::HangAll);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let alive_before_close = tokio::runtime::Handle::current().metrics().num_alive_tasks();
    let t0 = Instant::now();
    let _ = tokio::time::timeout(Duration::from_secs(2), transport.close())
        .await
        .expect("transport.close() must be bounded against a hung peer");
    let close_elapsed = t0.elapsed();
    drop(transport);
    drop(rx);

    let dropped = wait_until(1500, || {
        tokio::runtime::Handle::current().metrics().num_alive_tasks() < alive_before_close
    })
    .await;
    assert!(
        close_elapsed < Duration::from_secs(1),
        "close took too long: {close_elapsed:?}"
    );
    assert!(
        dropped.is_some(),
        "NativeTransport read task leaked after close()+drop() against a hung peer (alive stayed >= {alive_before_close})"
    );
}

/// MF3: An earlier set-presence-ok with a different client-event-id must never
/// prematurely resolve a later publish_presence_confirmed for the same room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf3_unrelated_set_presence_ok_event_id_does_not_resolve_confirmed_publish() {
    let mock = Mock::start(Opts {
        set_presence_delay: Duration::from_millis(260),
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = Arc::new(InstantAsync::new(cfg).await.expect("connect"));
    let _p = client.join_room("daemon", "mac").await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    // Inject an earlier heartbeat's set-presence-ok (different client-event-id)
    // 30ms after publish_presence_confirmed starts.
    let m_inject = mock.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        m_inject.send(Ctl::SendRaw(json!({
            "op": "set-presence-ok",
            "room-id": "mac",
            "client-event-id": "earlier-heartbeat-id"
        })));
    });

    // Timeout (120ms) is shorter than the real delayed ack (260ms) but longer
    // than the stray heartbeat ack (30ms). Must return false (timed out), NOT true!
    let acked_early = client
        .publish_presence_confirmed(
            "daemon",
            "mac",
            &json!({"status": "failed"}),
            Duration::from_millis(120),
        )
        .await;
    assert!(
        !acked_early,
        "set-presence-ok with a different client-event-id must NOT resolve publish_presence_confirmed"
    );

    // Wait for the previous delayed ack to flush, then confirm a real matching ack succeeds.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let acked_real = client
        .publish_presence_confirmed(
            "daemon",
            "mac",
            &json!({"status": "stopping"}),
            Duration::from_millis(600),
        )
        .await;
    assert!(acked_real, "matching set-presence-ok must still resolve true");
    client.close().await;
}

/// MF4: A server/proxy that accepts WS and answers Pings while `:init` is wedged
/// must time out at `connect_timeout` instead of staying stuck in Opened forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf4_wedged_init_answering_pings_times_out_at_connect_timeout() {
    let mock = Mock::start(Opts {
        drop_init_ok: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let mut opts = ClientOptions::default()
        .with_liveness(Duration::from_millis(40), Duration::from_secs(5))
        .with_backoff(Duration::from_millis(30), Duration::from_millis(80));
    opts.connect_timeout = Duration::from_millis(220);

    let reactor = Reactor::with_options(cfg, opts);
    let mut status = reactor.subscribe_connection_status();
    reactor.start().await.expect("start");

    let deadline = tokio::time::Instant::now() + Duration::from_millis(1500);
    let mut saw_errored = None;
    while tokio::time::Instant::now() < deadline {
        let cur = status.borrow_and_update().clone();
        if let ConnectionStatus::Errored(reason) = cur {
            saw_errored = Some(reason);
            break;
        }
        if tokio::time::timeout_at(deadline, status.changed()).await.is_err() {
            break;
        }
    }
    reactor.stop().await;

    assert!(
        saw_errored.is_some(),
        "wedged :init answering Pings stayed stuck in {:?} instead of timing out at connect_timeout",
        reactor.connection_status()
    );
}

/// MF4: While pre-init-ok (ConnectionStatus::Opened), leave_room,
/// set_presence_confirmed, and stop must NOT block waiting for acks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf4_pre_init_ok_opened_does_not_wait_for_room_acks() {
    let mock = Mock::start(Opts {
        drop_init_ok: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let mut opts = ClientOptions::default()
        .with_leave_timeout(Duration::from_secs(3));
    opts.connect_timeout = Duration::from_secs(10);

    let reactor = Reactor::with_options(cfg, opts);
    reactor.start().await.expect("start");
    assert!(
        wait_until(2000, || reactor.connection_status() == ConnectionStatus::Opened)
            .await
            .is_some(),
        "reactor should reach Opened"
    );

    let _ = reactor.join_room("daemon", "mac").await;

    let t0 = Instant::now();
    let acked = reactor
        .set_presence_confirmed("daemon", "mac", json!({"status": "ok"}), Duration::from_secs(3))
        .await;
    assert!(!acked, "cannot be acked while Opened");
    assert!(
        t0.elapsed() < Duration::from_millis(300),
        "set_presence_confirmed stalled while Opened ({:?})",
        t0.elapsed()
    );

    let t1 = Instant::now();
    reactor.leave_room("daemon", "mac").await;
    assert!(
        t1.elapsed() < Duration::from_millis(300),
        "leave_room stalled while Opened ({:?})",
        t1.elapsed()
    );

    let _ = reactor.join_room("daemon", "mac").await;
    let t2 = Instant::now();
    reactor.stop().await;
    assert!(
        t2.elapsed() < Duration::from_millis(800),
        "stop() stalled on leave_timeout while Opened ({:?})",
        t2.elapsed()
    );
}

/// MF4: Dropping the socket while a leave_room ack is pending must unblock the
/// caller immediately instead of stalling for the full leave_timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf4_session_exit_unblocks_pending_leave_waiters_immediately() {
    let mock = Mock::start(Opts {
        drop_leave_ok: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let opts = ClientOptions::default()
        .with_leave_timeout(Duration::from_secs(4))
        .with_backoff(Duration::from_secs(2), Duration::from_secs(2));
    let client = Arc::new(InstantAsync::with_options(cfg, opts).await.expect("connect"));
    let _p = client.join_room("daemon", "mac").await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    let m_drop = mock.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        m_drop.send(Ctl::DropAll);
    });

    let t0 = Instant::now();
    client.leave_room("daemon", "mac").await;
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "leave_room should unblock immediately on disconnect instead of waiting 4s (took {elapsed:?})"
    );
    client.close().await;
}

/// MF5: refresh-ok carrying `"instaql-result": null` must NOT wipe existing rows,
/// and of back-to-back resultless refreshes only the first asks for them again:
/// the others speak of the asking that is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf5_null_instaql_result_does_not_wipe_rows_and_a_storm_asks_once() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "keep-me"}));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let mut sub = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut sub, 3000).await.expect("initial");
    assert_eq!(row_ids(&first, "todos"), vec!["t1"]);

    // Server sends explicit `"instaql-result": null` while t2 is added on server.
    mock.put("todos", "t2", json!({"title": "added"}));
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 5,
        "computations": [{
            "instaql-query": {"todos": {}},
            "instaql-result": null
        }]
    })));

    let next = next_within(&mut sub, 2500).await.expect("recovered snapshot");
    assert_eq!(
        row_ids(&next, "todos"),
        vec!["t1", "t2"],
        "instaql-result: null must NOT wipe rows to []; must count and recover"
    );
    assert_eq!(client.liveness().await.counters.computations_without_result, 1);

    // Now fire a storm of 15 back-to-back resultless refresh-ok frames, for the
    // text the server follows the query under by now.
    mock.put("todos", "t3", json!({"title": "added in the storm"}));
    let asked = mock.frames_with_op("add-query");
    assert_eq!(asked.len(), 2);
    for i in 0..15 {
        mock.send(Ctl::SendRaw(json!({
            "op": "refresh-ok",
            "processed-tx-id": 10 + i,
            "computations": [{
                "instaql-query": asked[1].1["q"],
                "instaql-result": null
            }]
        })));
    }
    let next = next_within(&mut sub, 5000).await.expect("asked for again");
    assert_eq!(row_ids(&next, "todos"), vec!["t1", "t2", "t3"]);

    // What the server says next comes behind all of them.
    mock.put("todos", "t4", json!({"title": "added after it"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let next = next_within(&mut sub, 5000).await.expect("followed on");
    assert_eq!(row_ids(&next, "todos"), vec!["t1", "t2", "t3", "t4"]);

    let removes = mock.frames_with_op("remove-query").len();
    assert_eq!(removes, 2, "one for the first refresh without rows, one for the whole storm");
    client.close().await;
}

/// MF6: Dropping QueryStream or InfiniteQueryStream on a non-Tokio OS thread
/// must still unsubscribe via its captured runtime Handle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf6_dropping_query_streams_on_non_tokio_thread_still_unsubscribes() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("notes", "n1", json!({"title": "b"}));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let mut q_stream = client.subscribe(&json!({"todos": {}})).await;
    let _ = next_within(&mut q_stream, 3000).await.expect("todos");
    let mut inf_stream = client.subscribe_infinite_query(&json!({"notes": {}}), 10).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), inf_stream.next_page())
        .await
        .expect("notes");

    // Drop BOTH streams on a plain std::thread (no Tokio runtime entered!).
    std::thread::spawn(move || {
        drop(q_stream);
        drop(inf_stream);
    })
    .join()
    .expect("join drop thread");

    let m2 = mock.clone();
    let removed = wait_until(2000, move || m2.frames_with_op("remove-query").len() >= 2).await;
    assert!(
        removed.is_some(),
        "dropping QueryStream & InfiniteQueryStream on a non-Tokio thread must send remove-query for both (saw {})",
        mock.frames_with_op("remove-query").len()
    );
    client.close().await;
}

/// MF6: Dropping an InstantSync::subscribe() handle immediately must NEVER
/// decrement another live subscriber's ref_count to 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf6_instant_sync_immediate_drop_does_not_kill_live_subscriber() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let sync = InstantSync::new(cfg).expect("sync client");
    let m2 = mock.clone();
    assert!(wait_until(3000, move || !m2.frames_with_op("init").is_empty()).await.is_some());

    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(vec![]));
    let s_cb = seen.clone();
    let q = json!({"todos": {}});
    let live_sub = sync.subscribe(&q, move |res| {
        if let Some(d) = res.data {
            s_cb.lock().unwrap().push(d);
        }
    });

    let s_wait = seen.clone();
    assert!(
        wait_until(3000, move || !s_wait.lock().unwrap().is_empty())
            .await
            .is_some(),
        "live InstantSync subscriber should receive initial rows"
    );

    // Hammer subscribe + immediate drop on the same query while live_sub is held.
    for _ in 0..25 {
        let ephemeral = sync.subscribe(&q, |_| {});
        drop(ephemeral);
    }
    tokio::time::sleep(Duration::from_millis(250)).await;

    assert_eq!(
        mock.frames_with_op("remove-query").len(),
        0,
        "immediate drop of ephemeral InstantSync::subscribe must never remove a live shared subscription"
    );

    // Live subscriber must still receive subsequent refreshes.
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let s_wait2 = seen.clone();
    assert!(
        wait_until(2000, move || {
            s_wait2
                .lock()
                .unwrap()
                .iter()
                .any(|v| row_ids(v, "todos") == vec!["t1", "t2"])
        })
        .await
        .is_some(),
        "live InstantSync subscriber must keep receiving updates"
    );

    drop(live_sub);
    let m3 = mock.clone();
    assert!(
        wait_until(2000, move || m3.frames_with_op("remove-query").len() == 1)
            .await
            .is_some(),
        "dropping the last InstantSync subscriber must send remove-query"
    );
    sync.close();
}

/// SF1: client.close() must end QueryStreams, fail pending transact() and
/// start_write_stream() immediately, and cancelled transact() must revert its
/// optimistic mutation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf1_close_ends_streams_and_pending_ops_and_cancelled_tx_reverts() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "original"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = Arc::new(InstantAsync::new(cfg).await.expect("connect"));
    let mut sub = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut sub, 3000).await.expect("initial");
    assert_eq!(first["todos"][0]["title"], "original");

    // 1. Start a transact and cancel it mid-await -> optimistic update must revert.
    let cancelled = tokio::time::timeout(
        Duration::from_millis(60),
        client.transact(&json!([["add-triple", "t1", attr_id("todos", "title"), "cancelled-opt"]])),
    )
    .await;
    assert!(cancelled.is_err(), "held transact should time out outer timeout");

    // Drain any optimistic transition and verify state reverts back to "original".
    let mut last_title = String::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Some(v) = next_within(&mut sub, 200).await {
            if let Some(t) = v["todos"][0]["title"].as_str() {
                last_title = t.to_string();
                if last_title == "original" {
                    break;
                }
            }
        }
    }
    assert_eq!(
        last_title, "original",
        "cancelling transact() must remove unconfirmed pending_mutation and revert optimistic view"
    );

    // 2. Start a held transact and pending write stream, then call client.close().
    let c_tx = client.clone();
    let tx_task = tokio::spawn(async move {
        c_tx.transact(&json!([["add-triple", "t1", attr_id("todos", "title"), "will-close"]]))
            .await
    });
    let c_stream = client.clone();
    let stream_task = tokio::spawn(async move {
        c_stream.streams.create_write_stream("ws-client-1", None).await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    client.close().await;

    // QueryStream must terminate with None promptly after close() (draining at
    // most the already-buffered optimistic snapshot from `tx_task`).
    let mut terminated = false;
    for _ in 0..4 {
        let next = tokio::time::timeout(Duration::from_secs(2), sub.next())
            .await
            .expect("QueryStream must end promptly after close()");
        if next.is_none() {
            terminated = true;
            break;
        }
    }
    assert!(terminated, "QueryStream must yield None on close()");

    // Pending transact must fail promptly with ConnectionClosed.
    let tx_res = tokio::time::timeout(Duration::from_secs(2), tx_task)
        .await
        .expect("transact must not hang 30s after close()")
        .expect("join tx_task");
    assert!(
        matches!(tx_res, Err(ClientError::ConnectionClosed)),
        "expected ConnectionClosed for pending transact after close(), got {tx_res:?}"
    );

    // Pending start_write_stream must fail promptly with ConnectionClosed.
    let st_err = tokio::time::timeout(Duration::from_secs(2), stream_task)
        .await
        .expect("create_write_stream must not hang after close()")
        .expect("join stream_task")
        .err();
    assert!(
        matches!(st_err, Some(ClientError::ConnectionClosed)),
        "expected ConnectionClosed for pending write stream after close(), got {st_err:?}"
    );
}

/// SF5: ping_interval == Duration::ZERO must not panic, and server `error`
/// replying to `set-presence` must unblock publish_presence_confirmed immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf5_zero_ping_interval_and_set_presence_error_routing() {
    let mock = Mock::start(Opts {
        error_on_set_presence: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let opts = ClientOptions::default().with_liveness(Duration::ZERO, Duration::from_secs(5));

    let client = InstantAsync::with_options(cfg, opts)
        .await
        .expect("Duration::ZERO ping_interval must not panic");
    let _p = client.join_room("daemon", "mac").await;
    let m2 = mock.clone();
    assert!(wait_until(2000, move || !m2.frames_with_op("join-room").is_empty()).await.is_some());

    let t0 = Instant::now();
    let acked = client
        .publish_presence_confirmed(
            "daemon",
            "mac",
            &json!({"status": "ok"}),
            Duration::from_secs(3),
        )
        .await;
    let elapsed = t0.elapsed();
    assert!(!acked, "refused set-presence must return false");
    assert!(
        elapsed < Duration::from_millis(800),
        "error reply to set-presence must unblock publish_presence_confirmed immediately (took {elapsed:?})"
    );
    assert_eq!(
        client.liveness().await.counters.unrouted_replies,
        0,
        "routed set-presence error must not increment unrouted_replies"
    );
    client.close().await;
}
