//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  ROUND 2 CLIENT FIXES (MF1, MF6)                                            │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Regression tests for client & admin reliability round 2:                   │
//! │  • MF1: out-of-order RefreshOk(102) before TransactOk(101) with lagging Q2  │
//! │  • MF1: TransactOk { tx_id: None } recomputes queries immediately           │
//! │  • MF1: quiet query advancing processed_tx_id drops stale overlay w/o bump  │
//! │  • MF1: RefreshOk with processed_tx_id: None never regresses Some(102)      │
//! │  • MF6: panicking callback in InstantSync::subscribe still releases ref     │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync, InstantSync};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
}

/// MF1 Repro #1: Out-of-order `RefreshOk(102)` before `TransactOk(101)` while
/// sibling query Q2 lags (`instaql-result: null` at tx 50) — Q1 must drop the
/// resurrected deleted row as soon as `TransactOk(101)` arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf1_r2_out_of_order_refresh_before_transact_ok_drops_resurrected_row_when_sibling_lags() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "keep"}));
    mock.put("notes", "n1", json!({"title": "note-1"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = Arc::new(InstantAsync::new(cfg).await.expect("connect"));

    let q_todos = json!({"todos": {}});
    let q_notes = json!({"notes": {}});
    let mut todos = client.subscribe(&q_todos).await;
    let mut notes = client.subscribe(&q_notes).await;
    let first_t = next_within(&mut todos, 3000).await.expect("todos initial");
    let _first_n = next_within(&mut notes, 3000).await.expect("notes initial");
    assert_eq!(row_ids(&first_t, "todos"), vec!["t1"]);

    // Advance sibling query Q2 (`notes`) to tx 50.
    mock.put("notes", "n1", json!({"title": "note-50"}));
    mock.send(Ctl::RefreshWithTx {
        only: vec!["notes".into()],
        tx_id: 50,
    });
    let notes_50 = next_within(&mut notes, 2000).await.expect("notes tx 50");
    assert_eq!(notes_50["notes"][0]["title"], "note-50");

    // Start a local transaction that creates `t_del` (held so TransactOk(101)
    // arrives AFTER RefreshOk(102)).
    let c_tx = client.clone();
    let tx_task = tokio::spawn(async move {
        c_tx.transact(&json!([
            ["add-triple", "t_del", attr_id("todos", "id"), "t_del"],
            ["add-triple", "t_del", attr_id("todos", "title"), "ephemeral"]
        ]))
        .await
    });

    // Optimistic view now contains both `t1` and `t_del`.
    let opt = next_within(&mut todos, 2000).await.expect("optimistic insert");
    assert_eq!(row_ids(&opt, "todos"), vec!["t1", "t_del"]);

    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || !m2.frames_with_op("transact").is_empty())
            .await
            .is_some(),
        "transact frame must reach mock"
    );

    // Out-of-order RefreshOk(102) arrives BEFORE TransactOk(101):
    // - Server already deleted `t_del` by tx 102 and updated `t1` to "after-102".
    // - Sibling Q2 (`notes`) gets `"instaql-result": null` so it stays lagging at tx 50.
    mock.put("todos", "t1", json!({"title": "after-102"}));
    let todos_result = {
        let s = mock.state.lock().unwrap();
        result_for_db(&s.db, &q_todos)
    };
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 102,
        "computations": [
            {
                "instaql-query": q_todos,
                "instaql-result": todos_result
            },
            {
                "instaql-query": q_notes,
                "instaql-result": null
            }
        ]
    })));

    // Because TransactOk(101) has not arrived yet, the unconfirmed mutation is
    // still overlaid on top of tx 102's snapshot (resurrecting `t_del` briefly).
    let during_ooo = next_within(&mut todos, 2000)
        .await
        .expect("todos must observe RefreshOk(102)");
    assert_eq!(during_ooo["todos"].as_array().unwrap().len(), 2);

    // Now TransactOk(101) arrives! Q2 is still lagging at tx <= 50 so
    // cleanup_confirmed_mutations cannot drop the mutation globally, but Q1
    // already has processed_tx_id == 102 >= 101 and MUST recompute and drop `t_del`.
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    let tx_id = tokio::time::timeout(Duration::from_secs(2), tx_task)
        .await
        .expect("transact completes")
        .expect("join tx_task")
        .expect("transact ok");
    assert_eq!(tx_id, Some(101));

    let after_tok = next_within(&mut todos, 2000)
        .await
        .expect("Q1 must recompute on TransactOk(101) and drop resurrected deleted row `t_del`");
    assert_eq!(
        row_ids(&after_tok, "todos"),
        vec!["t1"],
        "Q1 kept resurrected deleted row after TransactOk(101) <= processed_tx_id(102)"
    );
    client.close().await;
}

/// MF1 Repro #2: `TransactOk { tx_id: None }` removes the pending mutation
/// directly and must recompute queries immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf1_r2_transact_ok_without_tx_id_recomputes_queries_immediately() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "server-original"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = Arc::new(InstantAsync::new(cfg).await.expect("connect"));

    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let first = next_within(&mut todos, 3000).await.expect("initial");
    assert_eq!(first["todos"][0]["title"], "server-original");

    let c_tx = client.clone();
    let tx_task = tokio::spawn(async move {
        c_tx.transact(&json!([
            ["add-triple", "t1", attr_id("todos", "title"), "optimistic-no-tx-id"]
        ]))
        .await
    });

    let opt = next_within(&mut todos, 2000).await.expect("optimistic view");
    assert_eq!(opt["todos"][0]["title"], "optimistic-no-tx-id");

    let m2 = mock.clone();
    assert!(
        wait_until(2000, move || !m2.frames_with_op("transact").is_empty())
            .await
            .is_some(),
        "transact frame must arrive"
    );
    let ceid = mock.frames_with_op("transact")[0]
        .1
        .get("client-event-id")
        .cloned()
        .expect("client-event-id on transact");

    // Confirm with `transact-ok` carrying NO `tx-id` (tx_id: None).
    mock.send(Ctl::SendRaw(json!({
        "op": "transact-ok",
        "client-event-id": ceid
    })));

    let res = tokio::time::timeout(Duration::from_secs(2), tx_task)
        .await
        .expect("transact completes")
        .expect("join tx_task")
        .expect("transact ok");
    assert_eq!(res, None);

    let after = next_within(&mut todos, 2000)
        .await
        .expect("TransactOk with tx_id: None must recompute queries immediately");
    assert_eq!(
        after["todos"][0]["title"], "server-original",
        "query remained stuck on optimistic value after TransactOk {{ tx_id: None }}"
    );
    client.close().await;
}

/// MF1 Repro #3: Quiet query Q2 advancing `processed_tx_id` past a confirmed
/// mutation while sibling Q3 lags (`missing_result_hashes`) must drop Q2's
/// stale optimistic overlay without bumping Q2's `refreshes` count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf1_r2_quiet_query_advancing_processed_tx_id_drops_stale_overlay_without_bumping_refreshes()
{
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "t-initial", "status": "active"}));
    mock.put("notes", "n1", json!({"title": "n-initial"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let q1_todos = json!({"todos": {}});
    let q2_notes = json!({"notes": {}});
    let q3_lagging = json!({"todos": {"$": {"where": {"status": "lagging"}}}});

    let mut s1 = client.subscribe(&q1_todos).await;
    let mut s2 = client.subscribe(&q2_notes).await;
    let mut s3 = client.subscribe(&q3_lagging).await;

    let _ = next_within(&mut s1, 3000).await.expect("q1 initial");
    let n_init = next_within(&mut s2, 3000).await.expect("q2 initial");
    let _ = next_within(&mut s3, 3000).await.expect("q3 initial");
    assert_eq!(n_init["notes"][0]["title"], "n-initial");

    // Local mutation on Q2 (`notes`) confirmed at tx_id = 101. Server DB still
    // holds "n-initial" (e.g., reverted/unchanged by tx 102, so Q2 stays quiet).
    let tx_id = client
        .transact(&json!([
            ["add-triple", "n1", attr_id("notes", "title"), "stale-optimistic"]
        ]))
        .await
        .expect("transact")
        .expect("tx_id");
    assert_eq!(tx_id, 101);

    let n_opt = next_within(&mut s2, 2000).await.expect("q2 optimistic");
    assert_eq!(n_opt["notes"][0]["title"], "stale-optimistic");

    // RefreshOk(102) updates Q1 (`todos`), reports `"instaql-result": null` for
    // Q3 (putting Q3 into `missing_result_hashes` so Q3 stays at tx 1 and blocks
    // global cleanup), and OMITS Q2 (`notes`) because Q2 is quiet.
    mock.put("todos", "t1", json!({"title": "t-102", "status": "active"}));
    let q1_result = {
        let s = mock.state.lock().unwrap();
        result_for_db(&s.db, &q1_todos)
    };
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 102,
        "computations": [
            {
                "instaql-query": q1_todos,
                "instaql-result": q1_result
            },
            {
                "instaql-query": q3_lagging,
                "instaql-result": null
            }
        ]
    })));

    let t_102 = next_within(&mut s1, 2000).await.expect("q1 refreshed");
    assert_eq!(t_102["todos"][0]["title"], "t-102");

    // Q2 advanced processed_tx_id to 102 >= 101, so it MUST drop its stale
    // optimistic overlay even though Q3 lags and global cleanup didn't fire.
    let n_clean = next_within(&mut s2, 2000)
        .await
        .expect("quiet Q2 must recompute and drop stale optimistic overlay when processed_tx_id advances");
    assert_eq!(
        n_clean["notes"][0]["title"], "n-initial",
        "quiet Q2 kept stale optimistic overlay after processed_tx_id advanced past tx 101"
    );

    // Quiet Q2's `refreshes` counter must NOT be bumped.
    let live = client.liveness().await;
    let notes_live = live
        .queries
        .iter()
        .find(|q| q.query == q2_notes)
        .expect("q2 liveness");
    assert_eq!(
        notes_live.refreshes, 1,
        "recomputing quiet Q2 to drop stale optimistic overlay must not bump refreshes"
    );
    client.close().await;
}

/// MF1 Repro #4: A `RefreshOk` with `processed_tx_id: None` must NOT regress
/// `Q1.processed_tx_id` from `Some(102)` to `None` (which would cause a still-
/// pending confirmed mutation with `tx_id = 101` to replay over newer data).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf1_r2_refresh_ok_without_processed_tx_id_does_not_regress_or_replay_confirmed_tx() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "v0"}));
    mock.put("notes", "n1", json!({"title": "n0"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let q_todos = json!({"todos": {}});
    let q_notes = json!({"notes": {}});
    let mut todos = client.subscribe(&q_todos).await;
    let mut notes = client.subscribe(&q_notes).await;
    let _ = next_within(&mut todos, 3000).await.expect("todos initial");
    let _ = next_within(&mut notes, 3000).await.expect("notes initial");

    // Local write confirmed at tx_id = 101.
    let tx_id = client
        .transact(&json!([
            ["add-triple", "t1", attr_id("todos", "title"), "stale-v1"]
        ]))
        .await
        .expect("transact")
        .expect("tx_id");
    assert_eq!(tx_id, 101);
    let opt = next_within(&mut todos, 2000).await.expect("optimistic");
    assert_eq!(opt["todos"][0]["title"], "stale-v1");

    // RefreshOk(102) updates Q1 to "v2" while Q2 gets `"instaql-result": null`
    // so Q2 lags at tx 1 and keeps the confirmed tx 101 in `pending_mutations`.
    mock.put("todos", "t1", json!({"title": "v2"}));
    let v2_result = {
        let s = mock.state.lock().unwrap();
        result_for_db(&s.db, &q_todos)
    };
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 102,
        "computations": [
            {
                "instaql-query": q_todos,
                "instaql-result": v2_result
            },
            {
                "instaql-query": q_notes,
                "instaql-result": null
            }
        ]
    })));
    let after_v2 = next_within(&mut todos, 2000).await.expect("todos v2");
    assert_eq!(after_v2["todos"][0]["title"], "v2");

    // Now send a RefreshOk with NO `processed-tx-id` (`None`) updating Q1 to "v3".
    // If `mark_refreshed` regresses `Q1.processed_tx_id` from `Some(102)` to `None`,
    // the confirmed tx 101 will replay over "v3" and overwrite it with "stale-v1".
    mock.put("todos", "t1", json!({"title": "v3"}));
    let v3_result = {
        let s = mock.state.lock().unwrap();
        result_for_db(&s.db, &q_todos)
    };
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "computations": [
            {
                "instaql-query": q_todos,
                "instaql-result": v3_result
            }
        ]
    })));
    let after_v3 = next_within(&mut todos, 2000).await.expect("todos v3");
    assert_eq!(
        after_v3["todos"][0]["title"], "v3",
        "RefreshOk without processed-tx-id regressed Q1.processed_tx_id to None and replayed stale tx 101"
    );
    client.close().await;
}

/// MF6: A panicking user callback in `InstantSync::subscribe()` must still
/// release its `ref_count` and send `remove-query` via its `UnsubGuard`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf6_r2_instant_sync_panicking_callback_still_releases_ref_count_and_unsubscribes() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("notes", "n1", json!({"title": "b"}));

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let sync = InstantSync::new(cfg).expect("sync client");
    let m2 = mock.clone();
    assert!(wait_until(3000, move || !m2.frames_with_op("init").is_empty())
        .await
        .is_some());

    // 1. Single subscriber whose callback panics on first result: ref_count
    // must still drop to 0 and send `remove-query`.
    let q_notes = json!({"notes": {}});
    let panicking_single = sync.subscribe(&q_notes, |res| {
        if res.data.is_some() {
            panic!("intentional callback panic (single)");
        }
    });
    let m_notes = mock.clone();
    assert!(
        wait_until(2000, move || {
            m_notes
                .frames_with_op("remove-query")
                .iter()
                .any(|(_, f)| f.get("q") == Some(&json!({"notes": {}})))
        })
        .await
        .is_some(),
        "panicking InstantSync::subscribe callback leaked ref_count and never sent remove-query"
    );
    drop(panicking_single);

    // 2. Shared subscription: live subscriber + panicking subscriber.
    // The panicking callback must release exactly 1 ref (keeping live alive),
    // and dropping the live subscriber must then send remove-query.
    let q_todos = json!({"todos": {}});
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(vec![]));
    let s_cb = seen.clone();
    let live_sub = sync.subscribe(&q_todos, move |res| {
        if let Some(d) = res.data {
            s_cb.lock().unwrap().push(d);
        }
    });
    let s_wait = seen.clone();
    assert!(
        wait_until(3000, move || !s_wait.lock().unwrap().is_empty())
            .await
            .is_some(),
        "live subscriber should receive initial rows"
    );

    let panicking_shared = sync.subscribe(&q_todos, |res| {
        if res.data.is_some() {
            panic!("intentional callback panic (shared)");
        }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Live subscriber still holds ref_count == 1 -> no remove-query for todos yet.
    assert!(
        !mock
            .frames_with_op("remove-query")
            .iter()
            .any(|(_, f)| f.get("q") == Some(&q_todos)),
        "panicking shared callback must release only its own ref_count"
    );

    // Dropping live_sub brings ref_count 1 -> 0 and sends remove-query for todos.
    drop(live_sub);
    let m_todos = mock.clone();
    assert!(
        wait_until(2000, move || {
            m_todos
                .frames_with_op("remove-query")
                .iter()
                .any(|(_, f)| f.get("q") == Some(&json!({"todos": {}})))
        })
        .await
        .is_some(),
        "after panicking sibling released its ref_count, dropping live_sub must send remove-query"
    );
    drop(panicking_shared);
    sync.close();
}
