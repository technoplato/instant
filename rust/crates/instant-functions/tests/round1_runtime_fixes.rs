//! ┌─────────────────────────────────────────────────────────────────────────────────┐
//! │  ROUND 1 RUNTIME FIXES (MF8, MF9, SF1+run, SF4, SF5)                            │
//! ├─────────────────────────────────────────────────────────────────────────────────┤
//! │  Regression tests for instant-functions reliability round 1:                    │
//! │  • MF8: zero AB-BA deadlock with max_concurrency=1 during retry backoff         │
//! │  • MF9: failed rows never silently committed by in-flight updates;              │
//! │         DecodeFailed recovery; stale-retry supersession; sibling isolation      │
//! │  • SF1: client.close() lets runtime::run() reach drain() and exit cleanly       │
//! │  • SF4: install_presence_panic_hook does not exit(101) on caught handler panics │
//! │  • SF5: retry_base=ZERO guarded; on_error panic never wedges drain()            │
//! └─────────────────────────────────────────────────────────────────────────────────┘

#[path = "../../instant-client/tests/support/mod.rs"]
mod support;

use instant_client::{ConnectionConfig, InstantAsync};
use instant_core::schema::{attr_string, EntityDef};
use instant_core::typed::InstantEntity;
use instant_core::value::Value as CoreValue;
use instant_functions::registry::HandlerRegistry;
use instant_functions::runtime::{run, CollectionDispatcher, RuntimeConfig, RuntimeError};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;
use tokio::sync::Semaphore;

#[derive(Debug, Clone)]
struct Todo {
    title: String,
    #[allow(dead_code)]
    status: String,
}

impl InstantEntity for Todo {
    const COLLECTION_NAME: &'static str = "todos";
    fn entity_def() -> EntityDef {
        let mut attrs = HashMap::new();
        attrs.insert("title".into(), attr_string());
        attrs.insert("status".into(), attr_string());
        EntityDef { attrs }
    }
    fn to_value(&self) -> CoreValue {
        let mut m = BTreeMap::new();
        m.insert("title".to_string(), CoreValue::from(self.title.as_str()));
        m.insert("status".to_string(), CoreValue::from(self.status.as_str()));
        CoreValue::Object(m)
    }
    fn from_value(v: &CoreValue) -> Result<Self, String> {
        let o = v.as_object().ok_or("expected object")?;
        Ok(Todo {
            title: o
                .get("title")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            status: o
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
        })
    }
}

#[derive(Debug, Clone)]
struct StrictTodo {
    title: String,
    #[allow(dead_code)]
    status: String,
}

impl InstantEntity for StrictTodo {
    const COLLECTION_NAME: &'static str = "todos";
    fn entity_def() -> EntityDef {
        Todo::entity_def()
    }
    fn to_value(&self) -> CoreValue {
        let mut m = BTreeMap::new();
        m.insert("title".to_string(), CoreValue::from(self.title.as_str()));
        m.insert("status".to_string(), CoreValue::from(self.status.as_str()));
        CoreValue::Object(m)
    }
    fn from_value(v: &CoreValue) -> Result<Self, String> {
        let o = v.as_object().ok_or("expected object")?;
        let status = o
            .get("status")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "missing required field: status".to_string())?
            .to_string();
        let title = o
            .get("title")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Ok(StrictTodo { title, status })
    }
}

/// MF8: With `max_concurrency = 1`, a failing row entering retry backoff while
/// a second snapshot updates the same row must NOT AB-BA deadlock on the
/// semaphore vs per-row FIFO wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf8_no_ab_ba_deadlock_with_max_concurrency_1_and_update_during_backoff() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let completed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));

    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let a = attempts.clone();
    let c = completed.clone();
    reg.on_create::<Todo, _, _>(q.clone(), move |ctx| {
        let a = a.clone();
        let c = c.clone();
        async move {
            let n = a.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                return Err("transient fail on attempt 1".into());
            }
            c.lock()
                .unwrap()
                .push(format!("create:{}:{}", ctx.data.id, ctx.data.entity.title));
            Ok(())
        }
    });
    let c = completed.clone();
    reg.on_update::<Todo, _, _>(q.clone(), move |ctx| {
        let c = c.clone();
        async move {
            c.lock()
                .unwrap()
                .push(format!("update:{}:{}", ctx.data.id, ctx.data.entity.title));
            Ok(())
        }
    });

    let sem = Arc::new(Semaphore::new(1));
    let config = RuntimeConfig::default()
        .with_max_concurrency(1)
        .with_retry_backoff(Duration::from_millis(80), Duration::from_millis(160));
    let dispatcher = CollectionDispatcher::new("todos", &q, &reg, config, sem.clone(), None);

    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "v1"}]}))
        .await;
    // Wait until attempt 1 has failed and entered its 80ms backoff (dropping the 1 permit).
    let a2 = attempts.clone();
    assert!(
        wait_until(1000, move || a2.load(Ordering::SeqCst) >= 1)
            .await
            .is_some()
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Concurrent update for row "a" during backoff must NOT deadlock!
    let res = tokio::time::timeout(Duration::from_secs(2), async {
        dispatcher
            .dispatch(&json!({"todos": [{"id": "a", "title": "v2"}]}))
            .await;
        dispatcher.drain().await;
    })
    .await;

    assert!(
        res.is_ok(),
        "AB-BA deadlock with max_concurrency=1 when row updates during retry backoff!"
    );
    assert_eq!(dispatcher.committed_len(), 1);
    assert_eq!(sem.available_permits(), 1);
    assert!(
        completed
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.ends_with(":a:v2")),
        "row a=v2 must be delivered cleanly (got {:?})",
        completed.lock().unwrap()
    );
}

/// MF9: A no-handler `Updated` arriving while `on_create` is failing must NEVER
/// silently commit the row over the failed uncommitted `on_create`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf9_no_handler_update_never_commits_over_failed_uncommitted_create() {
    let created_titles: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let log = created_titles.clone();
    // Register ONLY on_create (NO on_update handler!).
    reg.on_create::<Todo, _, _>(q.clone(), move |ctx| {
        let log = log.clone();
        async move {
            log.lock().unwrap().push(ctx.data.entity.title.clone());
            if ctx.data.entity.title == "v1" {
                tokio::time::sleep(Duration::from_millis(80)).await;
                return Err("v1 failed".into());
            }
            Ok(())
        }
    });

    let sem = Arc::new(Semaphore::new(4));
    let config = RuntimeConfig::default().with_max_attempts(Some(1));
    let dispatcher = CollectionDispatcher::new("todos", &q, &reg, config, sem, None);

    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "v1"}]}))
        .await;
    // While v1 is still in flight (about to fail), v2 arrives.
    tokio::time::sleep(Duration::from_millis(20)).await;
    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "v2"}]}))
        .await;
    dispatcher.drain().await;

    let seen = created_titles.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec!["v1", "v2"],
        "v2 must run on_create (never be silently committed as a no-handler Updated over failed v1)"
    );
    assert_eq!(dispatcher.committed_len(), 1);

    // Also verify: if v2 ALSO fails, the row stays completely uncommitted (len == 0).
    let mut reg2 = HandlerRegistry::new();
    reg2.on_create::<Todo, _, _>(q.clone(), |_| async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        Err("always fails".into())
    });
    let dispatcher2 = CollectionDispatcher::new(
        "todos",
        &q,
        &reg2,
        RuntimeConfig::default().with_max_attempts(Some(1)),
        Arc::new(Semaphore::new(4)),
        None,
    );
    dispatcher2
        .dispatch(&json!({"todos": [{"id": "b", "title": "v1"}]}))
        .await;
    tokio::time::sleep(Duration::from_millis(15)).await;
    dispatcher2
        .dispatch(&json!({"todos": [{"id": "b", "title": "v2"}]}))
        .await;
    dispatcher2.drain().await;
    assert_eq!(
        dispatcher2.committed_len(),
        0,
        "failed row must NEVER be silently committed by an in-flight update"
    );
}

/// MF9: If v1 fails DecodeFailed while v2 fixes the row in flight, re-diffing
/// against committed (None) must deliver Created(v2) rather than Updated(corrupt v1 -> v2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf9_decode_failed_v1_fixed_by_v2_in_flight_delivers_created_not_corrupt_update() {
    let strict_creates: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let strict_updates: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let errors: Arc<Mutex<Vec<RuntimeError>>> = Arc::new(Mutex::new(vec![]));

    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    // Slow sibling on_create keeps row in flight for 80ms while StrictTodo hits DecodeFailed.
    reg.on_create::<Todo, _, _>(q.clone(), |_| async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        Ok(())
    });
    let sc = strict_creates.clone();
    reg.on_create::<StrictTodo, _, _>(q.clone(), move |ctx| {
        let sc = sc.clone();
        async move {
            sc.lock().unwrap().push(ctx.data.entity.title);
            Ok(())
        }
    });
    let su = strict_updates.clone();
    reg.on_update::<StrictTodo, _, _>(q.clone(), move |ctx| {
        let su = su.clone();
        async move {
            su.lock().unwrap().push(ctx.data.entity.title);
            Ok(())
        }
    });

    let err_sink = errors.clone();
    let config = RuntimeConfig::default().with_error_reporter(move |e| {
        err_sink.lock().unwrap().push(e);
    });
    let dispatcher =
        CollectionDispatcher::new("todos", &q, &reg, config, Arc::new(Semaphore::new(4)), None);

    // v1 is missing `status` -> StrictTodo DecodeFailed.
    dispatcher
        .dispatch(&json!({"todos": [{"id": "s1", "title": "corrupt-v1"}]}))
        .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    // v2 fixes `status` while v1 is still in flight.
    dispatcher
        .dispatch(&json!({"todos": [{"id": "s1", "title": "fixed-v2", "status": "ok"}]}))
        .await;
    dispatcher.drain().await;

    assert_eq!(
        *strict_creates.lock().unwrap(),
        vec!["fixed-v2"],
        "v2 fixing an uncommitted DecodeFailed v1 must deliver Created(v2)"
    );
    assert!(
        strict_updates.lock().unwrap().is_empty(),
        "must not emit Updated with corrupt v1 as previous"
    );
    let update_decode_errs: Vec<_> = errors
        .lock()
        .unwrap()
        .iter()
        .filter(|e| {
            matches!(
                e,
                RuntimeError::DecodeFailed {
                    kind: instant_functions::registry::EventKind::Update,
                    ..
                }
            )
        })
        .cloned()
        .collect();
    assert!(
        update_decode_errs.is_empty(),
        "must not attempt on_update with corrupt previous v1: {update_decode_errs:?}"
    );
    assert_eq!(dispatcher.committed_len(), 1);
}

/// MF9: A retrying stale payload v1 must be superseded when a newer v2 or a
/// Delete arrives, preventing infinite head-of-line blocking on stale v1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf9_retrying_stale_v1_is_superseded_by_v2_and_delete() {
    let v1_calls = Arc::new(AtomicUsize::new(0));
    let v2_done = Arc::new(AtomicBool::new(false));
    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let c1 = v1_calls.clone();
    let d2 = v2_done.clone();
    reg.on_create::<Todo, _, _>(q.clone(), move |ctx| {
        let c1 = c1.clone();
        let d2 = d2.clone();
        async move {
            if ctx.data.entity.title == "poison-v1" {
                c1.fetch_add(1, Ordering::SeqCst);
                return Err("poison v1 always fails".into());
            }
            if ctx.data.entity.title == "good-v2" {
                d2.store(true, Ordering::SeqCst);
            }
            Ok(())
        }
    });

    let config = RuntimeConfig::default()
        .with_retry_backoff(Duration::from_millis(600), Duration::from_secs(2));
    let dispatcher = CollectionDispatcher::new(
        "todos",
        &q,
        &reg,
        config,
        Arc::new(Semaphore::new(4)),
        None,
    );

    // 1. Row "a" starts retrying poison-v1 (infinite retries, 600ms backoff).
    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "poison-v1"}]}))
        .await;
    let c1_w = v1_calls.clone();
    assert!(wait_until(1000, move || c1_w.load(Ordering::SeqCst) >= 1).await.is_some());
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Newer snapshot updates "a" to good-v2 -> must supersede stale v1 immediately!
    let t0 = Instant::now();
    tokio::time::timeout(Duration::from_secs(2), async {
        dispatcher
            .dispatch(&json!({"todos": [{"id": "a", "title": "good-v2"}]}))
            .await;
        dispatcher.drain().await;
    })
    .await
    .expect("v2 must supersede retrying stale v1 without head-of-line blocking");
    assert!(v2_done.load(Ordering::SeqCst));
    assert_eq!(dispatcher.committed_len(), 1);
    assert!(
        t0.elapsed() < Duration::from_millis(450),
        "supersession should wake backoff immediately (took {:?})",
        t0.elapsed()
    );

    // 2. Row "b" starts retrying poison-v1, then disappears (deleted before commit).
    let before_b = v1_calls.load(Ordering::SeqCst);
    dispatcher
        .dispatch(&json!({"todos": [
            {"id": "a", "title": "good-v2"},
            {"id": "b", "title": "poison-v1"}
        ]}))
        .await;
    let c1_w2 = v1_calls.clone();
    assert!(wait_until(1000, move || c1_w2.load(Ordering::SeqCst) > before_b).await.is_some());
    tokio::time::sleep(Duration::from_millis(20)).await;

    tokio::time::timeout(Duration::from_secs(2), async {
        dispatcher
            .dispatch(&json!({"todos": [{"id": "a", "title": "good-v2"}]}))
            .await;
        dispatcher.drain().await;
    })
    .await
    .expect("deleting an uncommitted retrying row must cancel retries cleanly");
    assert_eq!(dispatcher.committed_len(), 1);
}

/// MF9: Multi-handler sibling isolation — if handler 1 fails, panics, or hits
/// DecodeFailed, handler 2 MUST STILL run, and the row commits only when ALL
/// matching handlers succeed (without re-running an already-succeeded sibling).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf9_multi_handler_sibling_isolation() {
    let q = json!({"todos": {}});

    // Case A: Handler 1 hits DecodeFailed -> Handler 2 still runs, row stays uncommitted.
    let h2_calls = Arc::new(AtomicUsize::new(0));
    let mut reg_a = HandlerRegistry::new();
    reg_a.on_create::<StrictTodo, _, _>(q.clone(), |_| async { Ok(()) });
    let h2 = h2_calls.clone();
    reg_a.on_create::<Todo, _, _>(q.clone(), move |_| {
        let h2 = h2.clone();
        async move {
            h2.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let disp_a = CollectionDispatcher::new(
        "todos",
        &q,
        &reg_a,
        RuntimeConfig::default(),
        Arc::new(Semaphore::new(4)),
        None,
    );
    disp_a
        .dispatch(&json!({"todos": [{"id": "r1", "title": "no-status"}]}))
        .await;
    disp_a.drain().await;
    assert_eq!(
        h2_calls.load(Ordering::SeqCst),
        1,
        "sibling handler 2 must still run when handler 1 fails DecodeFailed"
    );
    assert_eq!(
        disp_a.committed_len(),
        0,
        "row must NOT commit when handler 1 failed"
    );

    // Case B: Handler 1 panics on attempt 1 and succeeds on attempt 2;
    // Handler 2 succeeds on attempt 1 -> Handler 2 runs ONCE, Handler 1 runs TWICE,
    // and row commits once both succeed.
    let h1_b = Arc::new(AtomicUsize::new(0));
    let h2_b = Arc::new(AtomicUsize::new(0));
    let mut reg_b = HandlerRegistry::new();
    let c1 = h1_b.clone();
    reg_b.on_create::<Todo, _, _>(q.clone(), move |_| {
        let c1 = c1.clone();
        async move {
            if c1.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("sibling 1 transient panic");
            }
            Ok(())
        }
    });
    let c2 = h2_b.clone();
    reg_b.on_create::<Todo, _, _>(q.clone(), move |_| {
        let c2 = c2.clone();
        async move {
            c2.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let disp_b = CollectionDispatcher::new(
        "todos",
        &q,
        &reg_b,
        RuntimeConfig::default()
            .with_retry_backoff(Duration::from_millis(20), Duration::from_millis(60)),
        Arc::new(Semaphore::new(4)),
        None,
    );
    disp_b
        .dispatch(&json!({"todos": [{"id": "r2", "title": "ok"}]}))
        .await;
    disp_b.drain().await;
    assert_eq!(h1_b.load(Ordering::SeqCst), 2);
    assert_eq!(
        h2_b.load(Ordering::SeqCst),
        1,
        "sibling handler 2 already succeeded on round 1 and must not be re-run on sibling 1 retry"
    );
    assert_eq!(disp_b.committed_len(), 1);
}

/// SF1: Calling `client.close()` ends QueryStreams so `runtime::run()` reaches
/// `dispatcher.drain().await` and returns cleanly after in-flight handlers finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf1_client_close_lets_runtime_run_drain_and_return_cleanly() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "drain-me", "status": "open"}));

    let finished = Arc::new(AtomicBool::new(false));
    let f = finished.clone();
    let mut reg = HandlerRegistry::new();
    reg.on_create::<Todo, _, _>(json!({"todos": {}}), move |ctx| {
        let f = f.clone();
        async move {
            let db = ctx.db.expect("db handle");
            // Trigger client.close() while this handler is still running.
            tokio::spawn(async move {
                db.close().await;
            });
            tokio::time::sleep(Duration::from_millis(120)).await;
            f.store(true, Ordering::SeqCst);
            Ok(())
        }
    });

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    tokio::time::timeout(
        Duration::from_secs(3),
        run(client, reg, RuntimeConfig::default()),
    )
    .await
    .expect("runtime::run must return cleanly once client.close() ends streams");

    assert!(
        finished.load(Ordering::SeqCst),
        "runtime::run must drain in-flight handlers before returning"
    );
}

/// SF5: `retry_base == Duration::ZERO` must not busy-spin, and a panic inside
/// `on_error` must not wedge `active` / `drain()` or leak permits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf5_zero_retry_base_clamped_and_on_error_panic_does_not_wedge_drain() {
    let q = json!({"todos": {}});

    // 1. retry_base = Duration::ZERO must be clamped to >= 1ms so 4 attempts
    // sleep at least 1 + 2 + 4 = 7ms instead of 0ms busy-spinning.
    let mut reg1 = HandlerRegistry::new();
    reg1.on_create::<Todo, _, _>(q.clone(), |_| async { Err("boom".into()) });
    let config1 = RuntimeConfig {
        max_concurrency: 1,
        retry_base: Duration::ZERO,
        retry_max: Duration::from_millis(50),
        max_attempts: Some(4),
        on_error: None,
    };
    let disp1 = CollectionDispatcher::new("todos", &q, &reg1, config1, Arc::new(Semaphore::new(1)), None);
    let t0 = Instant::now();
    disp1
        .dispatch(&json!({"todos": [{"id": "z1", "title": "spin"}]}))
        .await;
    disp1.drain().await;
    assert!(
        t0.elapsed() >= Duration::from_millis(5),
        "retry_base=ZERO busy-spun through 4 attempts in {:?} instead of backing off",
        t0.elapsed()
    );

    // 2. Panic inside on_error must NOT wedge drain() or leak semaphore permits.
    let sem2 = Arc::new(Semaphore::new(1));
    let mut reg2 = HandlerRegistry::new();
    reg2.on_create::<Todo, _, _>(q.clone(), |_| async { Err("trigger reporter".into()) });
    let config2 = RuntimeConfig::default()
        .with_max_attempts(Some(1))
        .with_error_reporter(|_| {
            panic!("buggy on_error callback panicked!");
        });
    let disp2 = CollectionDispatcher::new("todos", &q, &reg2, config2, sem2.clone(), None);
    disp2
        .dispatch(&json!({"todos": [{"id": "p1", "title": "panic-reporter"}]}))
        .await;
    tokio::time::timeout(Duration::from_secs(2), disp2.drain())
        .await
        .expect("panic inside on_error must NOT wedge drain()");
    assert_eq!(
        sem2.available_permits(),
        1,
        "panic inside on_error must not leak semaphore permit"
    );
}

/// Hidden subprocess entry point for SF4: installs `install_presence_panic_hook`
/// AND runs an `instant-functions` handler that panics on attempt 1 and succeeds
/// on attempt 2. The process must survive the caught handler panic and exit 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "subprocess helper invoked by sf4_presence_panic_hook_allows_caught_handler_panic"]
async fn __functions_panic_hook_child() {
    use instant_client::install_presence_panic_hook;
    use std::io::Write;

    let Ok(url) = std::env::var("INSTANT_SF4_WS_URL") else {
        return;
    };
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&url);
    let client = Arc::new(InstantAsync::new(cfg).await.expect("child connect"));
    let _p = client
        .join_room_with_presence("daemon", "mac", Some(json!({"status": "available"})))
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut base = serde_json::Map::new();
    base.insert("role".into(), json!("functions"));
    install_presence_panic_hook(
        client.clone(),
        "daemon",
        "mac",
        base,
        tokio::runtime::Handle::current(),
        Duration::from_millis(200),
    );

    let attempts = Arc::new(AtomicUsize::new(0));
    let a = attempts.clone();
    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    reg.on_create::<Todo, _, _>(q.clone(), move |_| {
        let a = a.clone();
        async move {
            if a.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("caught handler panic on attempt 1");
            }
            Ok(())
        }
    });

    let config = RuntimeConfig::default()
        .with_retry_backoff(Duration::from_millis(20), Duration::from_millis(50));
    let disp = CollectionDispatcher::new(
        "todos",
        &q,
        &reg,
        config,
        Arc::new(Semaphore::new(2)),
        Some(client.clone()),
    );
    disp.dispatch(&json!({"todos": [{"id": "t1", "title": "survive"}]}))
        .await;
    disp.drain().await;

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(disp.committed_len(), 1);
    println!("RECOVERED-OK");
    let _ = std::io::stdout().flush();
    client.close().await;
}

/// SF4: Installing `install_presence_panic_hook` in a daemon running
/// `instant-functions` must NOT exit(101) when a supervised handler panics;
/// the handler panic must be caught, retried, and recover cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sf4_presence_panic_hook_allows_caught_handler_panic() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mock = Mock::start(Opts::default()).await;
    let exe = std::env::current_exe().expect("test binary path");
    let mut child = tokio::process::Command::new(exe)
        .args([
            "--exact",
            "__functions_panic_hook_child",
            "--ignored",
            "--nocapture",
        ])
        .env("INSTANT_SF4_WS_URL", mock.url())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn child");

    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let mut recovered = false;
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(Duration::from_secs(5), lines.next_line()).await
    {
        if line.trim() == "RECOVERED-OK" {
            recovered = true;
            break;
        }
    }

    let exit = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("child must finish")
        .expect("wait child");

    assert!(
        exit.success() && recovered,
        "caught instant-functions handler panic must NOT trigger install_presence_panic_hook exit(101) (exit={exit:?}, recovered={recovered})"
    );
}
