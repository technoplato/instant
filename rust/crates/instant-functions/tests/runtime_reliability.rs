//! ┌─────────────────────────────────────────────────────────────────────────────────┐
//! │  RUNTIME RELIABILITY TESTS                                                      │
//! ├─────────────────────────────────────────────────────────────────────────────────┤
//! │  Probes t07, t11, t12, t13, t14, t15g, S11, and refused queries:                │
//! │  • M7: distinct queries on the same collection each get their own subscription  │
//! │  • S1: backpressure acquires semaphore permits before spawning handler tasks    │
//! │  • S2: events for one row run strictly in order                                 │
//! │  • M6: handler errors, panics, and decode failures are reported & retried,      │
//! │        and a row counts as seen only when its handlers succeed                  │
//! │  • S11: handlers receive a typed `Arc<InstantAsync>` handle and can transact    │
//! │  • N2: differ event order within one refresh is deterministic                   │
//! │                                                                                 │
//! │  HISTORY: git log --oneline --follow --                                         │
//! │    crates/instant-functions/tests/runtime_reliability.rs                        │
//! └─────────────────────────────────────────────────────────────────────────────────┘

#[path = "../../instant-client/tests/support/mod.rs"]
mod support;

use instant_client::{ConnectionConfig, InstantAsync};
use instant_core::schema::{attr_string, EntityDef};
use instant_core::typed::InstantEntity;
use instant_core::value::Value as CoreValue;
use instant_functions::differ::{SnapshotDiffer, TriggerEvent};
use instant_functions::registry::{EventKind, HandlerRegistry};
use instant_functions::runtime::{run, CollectionDispatcher, RuntimeConfig, RuntimeError};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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

/// Entity whose `from_value` strictly requires a `status` string field.
#[derive(Debug, Clone)]
struct StrictTodo {
    #[allow(dead_code)]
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

#[derive(Debug, Clone)]
struct BadCollection;

impl InstantEntity for BadCollection {
    const COLLECTION_NAME: &'static str = "bad";
    fn entity_def() -> EntityDef {
        EntityDef {
            attrs: HashMap::new(),
        }
    }
    fn to_value(&self) -> CoreValue {
        CoreValue::Object(BTreeMap::new())
    }
    fn from_value(_: &CoreValue) -> Result<Self, String> {
        Ok(BadCollection)
    }
}

type Log = Arc<Mutex<Vec<String>>>;

fn log_new() -> Log {
    Arc::new(Mutex::new(vec![]))
}

fn snapshot(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg)
        .await
        .expect("connect to the fake server")
}

fn rows_json(ids: impl Iterator<Item = String>) -> Value {
    let rows: Vec<Value> = ids.map(|id| json!({"id": id, "title": "t"})).collect();
    json!({ "todos": rows })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t07_distinct_queries_on_same_collection_each_get_their_own_subscription() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a", "status": "pending"}));
    mock.put("todos", "t2", json!({"title": "b", "status": "done"}));

    let log = log_new();
    let mut reg = HandlerRegistry::new();
    let l = log.clone();
    reg.on_create::<Todo, _, _>(
        json!({"todos": {"$": {"where": {"status": "pending"}}}}),
        move |ctx| {
            let l = l.clone();
            async move {
                l.lock()
                    .unwrap()
                    .push(format!("pending:create:{}", ctx.data.id));
                Ok(())
            }
        },
    );
    let l = log.clone();
    reg.on_create::<Todo, _, _>(json!({"todos": {}}), move |ctx| {
        let l = l.clone();
        async move {
            l.lock()
                .unwrap()
                .push(format!("all:create:{}", ctx.data.id));
            Ok(())
        }
    });

    let client = connect(&mock).await;
    let h = tokio::spawn(run(client, reg, RuntimeConfig::default()));
    let l2 = log.clone();
    let _ = wait_until(2000, move || l2.lock().unwrap().len() >= 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    h.abort();

    let sent: Vec<Value> = mock
        .frames_with_op("add-query")
        .into_iter()
        .map(|(_, f)| f["q"].clone())
        .collect();
    let mut events = snapshot(&log);
    events.sort();
    println!("MEASURED t07 add_queries_sent={sent:?} events={events:?}");
    assert_eq!(sent.len(), 2, "two distinct queries must send two add-query frames");
    assert_eq!(
        events,
        vec!["all:create:t1", "all:create:t2", "pending:create:t1"],
        "each handler must see only the rows matching its own query"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t11_backpressure_acquires_permit_before_spawning() {
    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    reg.on_create::<Todo, _, _>(q.clone(), |_| async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    });

    let sem = Arc::new(Semaphore::new(4));
    let dispatcher =
        CollectionDispatcher::new("todos", &q, &reg, RuntimeConfig::default(), sem, None);
    let base = tokio::runtime::Handle::current().metrics().num_alive_tasks();
    let data = rows_json((0..2000).map(|i| format!("r{i}")));

    let handle = tokio::spawn(async move {
        dispatcher.dispatch(&data).await;
    });

    let mut peak_alive = 0usize;
    for _ in 0..7 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let alive = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
            .saturating_sub(base);
        peak_alive = peak_alive.max(alive);
    }
    handle.abort();
    let _ = handle.await;

    println!("MEASURED t11 events=2000 max_concurrency=4 peak_alive_tasks={peak_alive}");
    assert!(
        peak_alive <= 16,
        "backpressure must bound live spawned tasks (saw {peak_alive})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t12_events_for_one_row_run_in_order() {
    let log = log_new();
    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let l = log.clone();
    reg.on_create::<Todo, _, _>(q.clone(), move |ctx| {
        let l = l.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            l.lock()
                .unwrap()
                .push(format!("create-finished:{}", ctx.data.id));
            Ok(())
        }
    });
    let l = log.clone();
    reg.on_update::<Todo, _, _>(q.clone(), move |ctx| {
        let l = l.clone();
        async move {
            l.lock()
                .unwrap()
                .push(format!("update-finished:{}", ctx.data.id));
            Ok(())
        }
    });

    let sem = Arc::new(Semaphore::new(16));
    let dispatcher =
        CollectionDispatcher::new("todos", &q, &reg, RuntimeConfig::default(), sem, None);
    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "v1"}]}))
        .await;
    dispatcher
        .dispatch(&json!({"todos": [{"id": "a", "title": "v2"}]}))
        .await;
    dispatcher.drain().await;

    let order = snapshot(&log);
    println!("MEASURED t12 order_of_handler_completion={order:?}");
    assert_eq!(
        order,
        vec!["create-finished:a", "update-finished:a"],
        "events for one row must complete in order"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t13_handler_error_and_panic_are_reported_retried_and_commit_on_success() {
    let calls = Arc::new(AtomicUsize::new(0));
    let errors: Arc<Mutex<Vec<RuntimeError>>> = Arc::new(Mutex::new(vec![]));

    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let c = calls.clone();
    reg.on_create::<Todo, _, _>(q.clone(), move |ctx| {
        let c = c.clone();
        async move {
            if ctx.data.id == "boom" {
                let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    return Err("transient downstream error".into());
                }
                if n == 2 {
                    panic!("transient panic for boom");
                }
            }
            Ok(())
        }
    });

    let sem = Arc::new(Semaphore::new(1));
    let e_sink = errors.clone();
    let config = RuntimeConfig::default()
        .with_max_concurrency(1)
        .with_retry_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_error_reporter(move |err| {
            e_sink.lock().unwrap().push(err);
        });

    let dispatcher =
        CollectionDispatcher::new("todos", &q, &reg, config, sem.clone(), None);
    dispatcher
        .dispatch(&json!({"todos": [{"id": "boom", "title": "x"}]}))
        .await;
    dispatcher.drain().await;

    // Restated snapshot after success must NOT re-fire the handler.
    dispatcher
        .dispatch(&json!({"todos": [{"id": "boom", "title": "x"}]}))
        .await;
    dispatcher.drain().await;

    let count = calls.load(Ordering::SeqCst);
    let permits = sem.available_permits();
    let reported = errors.lock().unwrap().clone();
    println!(
        "MEASURED t13 calls={count} permits_available={permits} committed={} reported={reported:?}",
        dispatcher.committed_len()
    );
    assert_eq!(count, 3, "attempt 1 Err + attempt 2 panic + attempt 3 Ok = 3 calls");
    assert_eq!(permits, 1, "error/panic must not leak the semaphore permit");
    assert_eq!(dispatcher.committed_len(), 1, "row must be committed once it succeeds");
    assert_eq!(reported.len(), 2, "both attempt 1 error and attempt 2 panic must be reported");
    assert!(matches!(
        &reported[0],
        RuntimeError::HandlerFailed { row_id, attempt: 1, message, .. }
            if row_id == "boom" && message.contains("transient downstream error")
    ));
    assert!(matches!(
        &reported[1],
        RuntimeError::HandlerPanicked { row_id, attempt: 2, message, .. }
            if row_id == "boom" && message.contains("transient panic for boom")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t14_undecodable_row_is_reported_left_uncommitted_and_recovers_when_valid() {
    let calls = Arc::new(AtomicUsize::new(0));
    let errors: Arc<Mutex<Vec<RuntimeError>>> = Arc::new(Mutex::new(vec![]));

    let q = json!({"todos": {}});
    let mut reg = HandlerRegistry::new();
    let c = calls.clone();
    reg.on_create::<StrictTodo, _, _>(q.clone(), move |_| {
        let c = c.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let sem = Arc::new(Semaphore::new(1));
    let e_sink = errors.clone();
    let config = RuntimeConfig::default().with_error_reporter(move |err| {
        e_sink.lock().unwrap().push(err);
    });
    let dispatcher = CollectionDispatcher::new("todos", &q, &reg, config, sem, None);

    // First snapshot has a row missing `status` -> decode fails.
    dispatcher
        .dispatch(&json!({"todos": [{"id": "s1", "title": "no status"}]}))
        .await;
    dispatcher.drain().await;
    let len_after_bad = dispatcher.committed_len();

    // Second snapshot supplies the missing `status` -> must trigger on_create now.
    dispatcher
        .dispatch(&json!({"todos": [{"id": "s1", "title": "now valid", "status": "ok"}]}))
        .await;
    dispatcher.drain().await;

    let count = calls.load(Ordering::SeqCst);
    let reported = errors.lock().unwrap().clone();
    println!(
        "MEASURED t14 committed_after_bad={len_after_bad} handler_calls_after_fix={count} reported={reported:?}"
    );
    assert_eq!(len_after_bad, 0, "undecodable row must not be marked seen");
    assert_eq!(dispatcher.committed_len(), 1, "valid row must be committed after handler succeeds");
    assert_eq!(count, 1, "once valid, the previously undecodable row must fire on_create");
    assert_eq!(reported.len(), 1);
    assert!(matches!(
        &reported[0],
        RuntimeError::DecodeFailed { row_id, kind: EventKind::Create, message, .. }
            if row_id == "s1" && message.contains("missing required field: status")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s11_handler_receives_typed_client_handle_and_can_transact() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "trigger me", "status": "pending"}));

    let wrote_tx: Arc<Mutex<Option<Option<i64>>>> = Arc::new(Mutex::new(None));
    let w = wrote_tx.clone();
    let mut reg = HandlerRegistry::new();
    reg.on_create::<Todo, _, _>(json!({"todos": {}}), move |ctx| {
        let w = w.clone();
        async move {
            let db = ctx.db.expect("live runtime must pass typed db handle");
            let tx_id = db
                .transact(&json!([["add-triple", ctx.data.id, attr_id("todos", "status"), "done"]]))
                .await?;
            *w.lock().unwrap() = Some(tx_id);
            Ok(())
        }
    });

    let client = connect(&mock).await;
    let h = tokio::spawn(run(client, reg, RuntimeConfig::default()));
    let w2 = wrote_tx.clone();
    let done = wait_until(3000, move || w2.lock().unwrap().is_some()).await;
    h.abort();

    assert!(done.is_some(), "handler using ctx.db.transact() must complete");
    assert!(
        wrote_tx.lock().unwrap().flatten().is_some(),
        "handler transact must return server tx-id"
    );
    assert_eq!(mock.frames_with_op("transact").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_subscription_query_is_reported_via_on_error() {
    let mock = Mock::start(Opts {
        error_for_ns: Some("bad".into()),
        ..Opts::default()
    })
    .await;

    let errors: Arc<Mutex<Vec<RuntimeError>>> = Arc::new(Mutex::new(vec![]));
    let e_sink = errors.clone();
    let mut reg = HandlerRegistry::new();
    reg.on_create::<BadCollection, _, _>(json!({"bad": {}}), |_| async { Ok(()) });

    let config = RuntimeConfig::default().with_error_reporter(move |err| {
        e_sink.lock().unwrap().push(err);
    });
    let client = connect(&mock).await;
    let h = tokio::spawn(run(client, reg, config));
    let e2 = errors.clone();
    let got = wait_until(3000, move || !e2.lock().unwrap().is_empty()).await;
    h.abort();

    assert!(got.is_some(), "refused subscription query must invoke on_error");
    let reported = errors.lock().unwrap().clone();
    assert!(matches!(
        &reported[0],
        RuntimeError::QueryFailed { collection, message, .. }
            if collection == "bad" && message.contains("bad query on bad")
    ));
}

#[test]
fn t15g_differ_event_order_is_deterministic() {
    let input: Vec<(String, CoreValue)> = (0..16)
        .rev()
        .map(|i| {
            let mut m = BTreeMap::new();
            m.insert("title".to_string(), CoreValue::from("v"));
            (format!("k{i:02}"), CoreValue::Object(m))
        })
        .collect();
    let expected: Vec<String> = (0..16).map(|i| format!("k{i:02}")).collect();

    let order1: Vec<String> = SnapshotDiffer::<CoreValue>::new()
        .diff(input.clone())
        .into_iter()
        .map(|e| match e {
            TriggerEvent::Created { id, .. } => id,
            _ => String::new(),
        })
        .collect();
    let order2: Vec<String> = SnapshotDiffer::<CoreValue>::new()
        .diff(input)
        .into_iter()
        .map(|e| match e {
            TriggerEvent::Created { id, .. } => id,
            _ => String::new(),
        })
        .collect();

    assert_eq!(
        order1, expected,
        "events within a refresh should be deterministically sorted by id"
    );
    assert_eq!(
        order1, order2,
        "two differs given the same input must emit the same order"
    );
}
