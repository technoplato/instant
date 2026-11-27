//! ┌─────────────────────────────────────────────────────────┐
//! │  RUNTIME                                                │
//! │  Subscription multiplexer + reliable trigger dispatcher │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  ┌───────────────┐  WebSocket   ┌─────────────────┐     │
//! │  │ InstantAsync  │◄════════════│ InstantDB Server │     │
//! │  │ (one client)  │  1 sub per  │                  │     │
//! │  └───────┬───────┘  distinct q └─────────────────┘      │
//! │          │                                              │
//! │          │ QueryStream per (collection, query)          │
//! │          ▼                                              │
//! │  ┌──────────────────────┐                               │
//! │  │ CollectionDispatcher │ per distinct query            │
//! │  │  • SnapshotDiffer    │ commit row only on success    │
//! │  │  • Per-row FIFO chain│ one row's events run in order │
//! │  │  • Backpressure sem  │ permit taken BEFORE spawn     │
//! │  │  • Panic/Err retry   │ exponential backoff + report  │
//! │  └──────────────────────┘                               │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: One event loop for all triggers over one socket,  │
//! │  with one subscription per distinct query, bounded      │
//! │  spawned tasks, per-row ordering, visible failures,     │
//! │  backoff retries, and commit-only-on-success semantics. │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)], tests/runtime_socket,  │
//! │             tests/runtime_reliability,                  │
//! │             tests/live_own_instant                      │
//! │  EDGE CASES: Distinct queries on same collection,       │
//! │              backpressure on 2000-row bursts, per-row   │
//! │              create→update ordering, handler errors &   │
//! │              panics, undecodable rows, duplicate/missing│
//! │              ids, refused subscription queries          │
//! └─────────────────────────────────────────────────────────┘

use crate::differ::{SnapshotDiffer, TriggerEvent};
use crate::registry::{EventKind, HandlerEntry, HandlerOutcome, HandlerRegistry};
use futures_util::StreamExt;
use instant_client::InstantAsync;
use instant_core::value::Value as CoreValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Semaphore};

/// Default initial delay before retrying a failed or panicked handler.
pub const DEFAULT_RETRY_BASE: Duration = Duration::from_millis(100);

/// Default cap on exponential backoff between handler retries.
pub const DEFAULT_RETRY_MAX: Duration = Duration::from_secs(30);

/// Any failure observed by the function runtime.
///
/// Every failure is logged via `tracing::error!` and, if configured, delivered
/// to [`RuntimeConfig::on_error`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    /// The server refused a subscription query.
    QueryFailed {
        collection: String,
        query: serde_json::Value,
        message: String,
    },
    /// A row could not be decoded into the handler's entity type. The row is
    /// not marked seen in the differ.
    DecodeFailed {
        collection: String,
        kind: EventKind,
        row_id: String,
        message: String,
    },
    /// A handler returned `Err(...)`.
    HandlerFailed {
        collection: String,
        kind: EventKind,
        row_id: String,
        attempt: u32,
        message: String,
    },
    /// A handler panicked.
    HandlerPanicked {
        collection: String,
        kind: EventKind,
        row_id: String,
        attempt: u32,
        message: String,
    },
}

/// Callback invoked whenever the runtime encounters a [`RuntimeError`].
pub type ErrorReporter = Arc<dyn Fn(RuntimeError) + Send + Sync>;

/// Configuration for the function runtime.
#[derive(Clone)]
pub struct RuntimeConfig {
    /// Maximum concurrent trigger executions across all handlers.
    pub max_concurrency: usize,
    /// Initial backoff delay before retrying a failed or panicked handler.
    pub retry_base: Duration,
    /// Maximum backoff delay between handler retries.
    pub retry_max: Duration,
    /// Optional cap on attempts per event (`None` = retry with backoff until
    /// the handler succeeds or the dispatcher shuts down).
    pub max_attempts: Option<u32>,
    /// Optional callback invoked on every [`RuntimeError`].
    pub on_error: Option<ErrorReporter>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 16,
            retry_base: DEFAULT_RETRY_BASE,
            retry_max: DEFAULT_RETRY_MAX,
            max_attempts: None,
            on_error: None,
        }
    }
}

impl RuntimeConfig {
    /// Set the maximum number of concurrently executing handler tasks.
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency.max(1);
        self
    }

    /// Set the initial and maximum backoff delays for handler retries.
    pub fn with_retry_backoff(mut self, base: Duration, max: Duration) -> Self {
        self.retry_base = base;
        self.retry_max = max.max(base);
        self
    }

    /// Limit how many attempts a failing handler gets before giving up for
    /// this snapshot (leaving the row uncommitted so a later snapshot can try
    /// again). `None` retries with backoff until it succeeds.
    pub fn with_max_attempts(mut self, max_attempts: Option<u32>) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Attach an error reporter callback invoked for every [`RuntimeError`].
    pub fn with_error_reporter(
        mut self,
        reporter: impl Fn(RuntimeError) + Send + Sync + 'static,
    ) -> Self {
        self.on_error = Some(Arc::new(reporter));
        self
    }

    fn report(&self, err: RuntimeError) {
        match &err {
            RuntimeError::QueryFailed {
                collection,
                query,
                message,
            } => {
                tracing::error!(
                    collection = %collection,
                    query = %query,
                    "instant-functions: subscription query refused: {message}"
                );
            }
            RuntimeError::DecodeFailed {
                collection,
                kind,
                row_id,
                message,
            } => {
                tracing::error!(
                    collection = %collection,
                    kind = ?kind,
                    row_id = %row_id,
                    "instant-functions: row decode failed (row left uncommitted): {message}"
                );
            }
            RuntimeError::HandlerFailed {
                collection,
                kind,
                row_id,
                attempt,
                message,
            } => {
                tracing::error!(
                    collection = %collection,
                    kind = ?kind,
                    row_id = %row_id,
                    attempt = attempt,
                    "instant-functions: handler failed: {message}"
                );
            }
            RuntimeError::HandlerPanicked {
                collection,
                kind,
                row_id,
                attempt,
                message,
            } => {
                tracing::error!(
                    collection = %collection,
                    kind = ?kind,
                    row_id = %row_id,
                    attempt = attempt,
                    "instant-functions: handler panicked: {message}"
                );
            }
        }
        if let Some(ref cb) = self.on_error {
            cb(err);
        }
    }
}

/// Deterministic canonical string key for a JSON query, independent of object
/// key insertion order.
pub(crate) fn canonical_query_key(value: &serde_json::Value) -> String {
    fn write_canon(v: &serde_json::Value, out: &mut String) {
        match v {
            serde_json::Value::Object(map) => {
                out.push('{');
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(k).unwrap_or_default());
                    out.push(':');
                    write_canon(&map[*k], out);
                }
                out.push('}');
            }
            serde_json::Value::Array(arr) => {
                out.push('[');
                for (i, item) in arr.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_canon(item, out);
                }
                out.push(']');
            }
            other => {
                out.push_str(&serde_json::to_string(other).unwrap_or_default());
            }
        }
    }
    let mut out = String::new();
    write_canon(value, &mut out);
    out
}

/// Extracts rows from an InstaQL query result for a given collection.
///
/// The query result shape is: `{ "collection_name": [ { "id": "...", ...fields }, ... ] }`
/// Returns `(id, core_value)` pairs for the differ. Logs warnings if any row
/// lacks a string `"id"` or if duplicate ids appear in the same snapshot.
pub fn extract_rows(data: &serde_json::Value, collection: &str) -> Vec<(String, CoreValue)> {
    let rows = match data.get(collection).and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => return Vec::new(),
    };

    let mut seen = HashSet::with_capacity(rows.len());
    let mut out = Vec::with_capacity(rows.len());
    for (idx, row) in rows.iter().enumerate() {
        let Some(id) = row.get("id").and_then(|v| v.as_str()) else {
            tracing::warn!(
                collection = %collection,
                row_index = idx,
                row = %row,
                "instant-functions: dropping row without a string `id`"
            );
            continue;
        };
        if !seen.insert(id.to_string()) {
            tracing::warn!(
                collection = %collection,
                row_id = %id,
                "instant-functions: duplicate row id in one snapshot; later entry overrides earlier"
            );
        }
        out.push((id.to_string(), json_to_core(row)));
    }
    out
}

struct InFlightRow {
    seq: u64,
    scheduled: Option<CoreValue>,
    done: watch::Receiver<bool>,
}

struct DispatcherState {
    committed: SnapshotDiffer<CoreValue>,
    in_flight: HashMap<String, InFlightRow>,
    next_seq: u64,
}

/// Stateful dispatcher for one `(collection, query)` subscription.
///
/// Owns the subscription's [`SnapshotDiffer`] and per-row in-flight chain:
/// - Acquires a concurrency permit **before** spawning each handler task (S1).
/// - Chains events for the same row ID so they run strictly in order (S2).
/// - Catches handler errors and panics, reports every failure, and retries with
///   exponential backoff (M6).
/// - Commits a row into the differ **only** after all matching handlers for
///   that event succeed (M6).
pub struct CollectionDispatcher {
    collection: String,
    handlers: Arc<Vec<HandlerEntry>>,
    state: Arc<Mutex<DispatcherState>>,
    semaphore: Arc<Semaphore>,
    config: RuntimeConfig,
    db: Option<Arc<InstantAsync>>,
    shutdown_tx: watch::Sender<bool>,
}

impl Drop for CollectionDispatcher {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl CollectionDispatcher {
    /// Build a dispatcher for the handlers in `registry` whose `(collection, query)`
    /// match the given collection and query.
    pub fn new(
        collection: impl Into<String>,
        query: &serde_json::Value,
        registry: &HandlerRegistry,
        config: RuntimeConfig,
        semaphore: Arc<Semaphore>,
        db: Option<Arc<InstantAsync>>,
    ) -> Self {
        let collection = collection.into();
        let target_key = canonical_query_key(query);
        let entries: Vec<HandlerEntry> = registry
            .entries
            .iter()
            .filter(|e| e.collection == collection && canonical_query_key(&e.query) == target_key)
            .cloned()
            .collect();
        Self::from_entries(collection, entries, config, semaphore, db)
    }

    pub(crate) fn from_entries(
        collection: String,
        entries: Vec<HandlerEntry>,
        config: RuntimeConfig,
        semaphore: Arc<Semaphore>,
        db: Option<Arc<InstantAsync>>,
    ) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            collection,
            handlers: Arc::new(entries),
            state: Arc::new(Mutex::new(DispatcherState {
                committed: SnapshotDiffer::new(),
                in_flight: HashMap::new(),
                next_seq: 1,
            })),
            semaphore,
            config,
            db,
            shutdown_tx,
        }
    }

    /// How many rows are currently committed as seen in this subscription's differ.
    pub fn committed_len(&self) -> usize {
        self.state.lock().unwrap().committed.len()
    }

    /// Wait until all currently in-flight handler tasks have finished.
    pub async fn drain(&self) {
        loop {
            let waiters: Vec<watch::Receiver<bool>> = {
                let st = self.state.lock().unwrap();
                if st.in_flight.is_empty() {
                    return;
                }
                st.in_flight.values().map(|r| r.done.clone()).collect()
            };
            for mut rx in waiters {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            }
        }
    }

    /// Diff one snapshot against committed + in-flight state and dispatch every
    /// resulting event with backpressure, per-row ordering, and retries.
    pub async fn dispatch(&self, data: &serde_json::Value) {
        let rows = extract_rows(data, &self.collection);

        let events = {
            let st = self.state.lock().unwrap();
            let overlay: HashMap<String, Option<CoreValue>> = st
                .in_flight
                .iter()
                .map(|(id, r)| (id.clone(), r.scheduled.clone()))
                .collect();
            st.committed.diff_against_overlay(rows, &overlay)
        };

        for event in events {
            let (kind, id, new_val, prev_val, target_state) = match event {
                TriggerEvent::Created { id, data } => {
                    let target = Some(data.clone());
                    (EventKind::Create, id, data, None, target)
                }
                TriggerEvent::Updated { id, data, previous } => {
                    let target = Some(data.clone());
                    (EventKind::Update, id, data, Some(previous), target)
                }
                TriggerEvent::Deleted { id, data } => (EventKind::Delete, id, data, None, None),
            };

            let matching: Vec<HandlerEntry> = self
                .handlers
                .iter()
                .filter(|e| e.kind == kind)
                .cloned()
                .collect();

            if matching.is_empty() {
                // No handler listens for this event kind: commit immediately if
                // nothing is in flight for this row, or right after the row's
                // in-flight chain finishes so ordering stays exact.
                let prev_done = {
                    let mut st = self.state.lock().unwrap();
                    if let Some(prev) = st.in_flight.get(&id) {
                        let prev_rx = prev.done.clone();
                        let seq = st.next_seq;
                        st.next_seq += 1;
                        let (done_tx, done_rx) = watch::channel(false);
                        st.in_flight.insert(
                            id.clone(),
                            InFlightRow {
                                seq,
                                scheduled: target_state.clone(),
                                done: done_rx,
                            },
                        );
                        Some((prev_rx, seq, done_tx))
                    } else {
                        st.committed.commit(id.clone(), target_state.clone());
                        None
                    }
                };
                if let Some((mut prev_rx, seq, done_tx)) = prev_done {
                    let state = self.state.clone();
                    tokio::spawn(async move {
                        while !*prev_rx.borrow() {
                            if prev_rx.changed().await.is_err() {
                                break;
                            }
                        }
                        {
                            let mut st = state.lock().unwrap();
                            st.committed.commit(id.clone(), target_state);
                            if st.in_flight.get(&id).is_some_and(|r| r.seq == seq) {
                                st.in_flight.remove(&id);
                            }
                        }
                        let _ = done_tx.send(true);
                    });
                }
                continue;
            }

            // Backpressure (S1): acquire a concurrency permit BEFORE spawning.
            let permit = match self.semaphore.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => return,
            };

            let (prev_done, seq, done_tx) = {
                let mut st = self.state.lock().unwrap();
                let prev_rx = st.in_flight.get(&id).map(|r| r.done.clone());
                let seq = st.next_seq;
                st.next_seq += 1;
                let (done_tx, done_rx) = watch::channel(false);
                st.in_flight.insert(
                    id.clone(),
                    InFlightRow {
                        seq,
                        scheduled: target_state.clone(),
                        done: done_rx,
                    },
                );
                (prev_rx, seq, done_tx)
            };

            let collection = self.collection.clone();
            let state = self.state.clone();
            let semaphore = self.semaphore.clone();
            let config = self.config.clone();
            let db = self.db.clone();
            let mut shutdown_rx = self.shutdown_tx.subscribe();

            tokio::spawn(async move {
                // Per-row FIFO ordering (S2): wait for any earlier transition
                // on this row to finish before running this event.
                if let Some(mut rx) = prev_done {
                    while !*rx.borrow() {
                        tokio::select! {
                            res = rx.changed() => {
                                if res.is_err() {
                                    break;
                                }
                            }
                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    drop(permit);
                                    let mut st = state.lock().unwrap();
                                    if st.in_flight.get(&id).is_some_and(|r| r.seq == seq) {
                                        st.in_flight.remove(&id);
                                    }
                                    let _ = done_tx.send(true);
                                    return;
                                }
                            }
                        }
                    }
                }

                let mut held_permit = Some(permit);
                let mut all_succeeded = true;

                'handlers: for entry in matching {
                    let mut attempt: u32 = 0;
                    let mut delay = config.retry_base;

                    loop {
                        if *shutdown_rx.borrow() {
                            all_succeeded = false;
                            break 'handlers;
                        }
                        if held_permit.is_none() {
                            match semaphore.clone().acquire_owned().await {
                                Ok(p) => held_permit = Some(p),
                                Err(_) => {
                                    all_succeeded = false;
                                    break 'handlers;
                                }
                            }
                        }

                        attempt = attempt.saturating_add(1);
                        let handler = entry.handler.clone();
                        let fut = handler(
                            id.clone(),
                            new_val.clone(),
                            prev_val.clone(),
                            db.clone(),
                        );

                        // Spawn inner task to isolate and catch panics without
                        // losing our permit or outer bookkeeping.
                        let outcome = tokio::spawn(fut).await;
                        match outcome {
                            Ok(HandlerOutcome::Ok) => break,
                            Ok(HandlerOutcome::DecodeFailed(message)) => {
                                config.report(RuntimeError::DecodeFailed {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    message,
                                });
                                all_succeeded = false;
                                break 'handlers;
                            }
                            Ok(HandlerOutcome::Failed(message)) => {
                                config.report(RuntimeError::HandlerFailed {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    attempt,
                                    message,
                                });
                            }
                            Err(join_err) => {
                                let message = format_join_error(join_err);
                                config.report(RuntimeError::HandlerPanicked {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    attempt,
                                    message,
                                });
                            }
                        }

                        if let Some(max) = config.max_attempts {
                            if attempt >= max {
                                all_succeeded = false;
                                break 'handlers;
                            }
                        }

                        // Release the concurrency permit while backing off so
                        // other rows aren't starved behind a retrying row.
                        held_permit = None;
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    all_succeeded = false;
                                    break 'handlers;
                                }
                            }
                        }
                        delay = delay.saturating_mul(2).min(config.retry_max);
                    }
                }

                drop(held_permit);

                {
                    let mut st = state.lock().unwrap();
                    if all_succeeded {
                        st.committed.commit(id.clone(), target_state);
                    }
                    if st.in_flight.get(&id).is_some_and(|r| r.seq == seq) {
                        st.in_flight.remove(&id);
                    }
                }
                let _ = done_tx.send(true);
            });
        }
    }
}

fn format_join_error(err: tokio::task::JoinError) -> String {
    if err.is_panic() {
        let payload = err.into_panic();
        if let Some(s) = payload.downcast_ref::<&str>() {
            return (*s).to_string();
        }
        if let Some(s) = payload.downcast_ref::<String>() {
            return s.clone();
        }
        return "handler panicked (non-string payload)".to_string();
    }
    err.to_string()
}

/// The live event loop. Connects to InstantDB, opens one subscription per
/// distinct `(collection, query)` pair, and dispatches CRUD events to handlers.
///
/// Runs until every subscription stream ends (typically when `client.close()`
/// is called) or the task is aborted; reconnects are handled transparently by
/// `InstantAsync` without ending the streams.
///
/// ```ignore
/// use instant_client::{ConnectionConfig, InstantAsync};
///
/// let config = ConnectionConfig::admin(&app_id, &admin_token);
/// let client = InstantAsync::new(config).await?;
/// let registry = build_my_handlers();
///
/// run(client, registry, RuntimeConfig::default()).await;
/// ```
pub async fn run(client: InstantAsync, registry: HandlerRegistry, config: RuntimeConfig) {
    let client = Arc::new(client);
    let semaphore = Arc::new(Semaphore::new(config.max_concurrency.max(1)));

    // Group entries by (collection, canonical query) so every distinct query
    // gets its own subscription and SnapshotDiffer (audit M7).
    let mut groups: BTreeMap<(String, String), (serde_json::Value, Vec<HandlerEntry>)> =
        BTreeMap::new();
    for entry in registry.entries {
        let key = (
            entry.collection.to_string(),
            canonical_query_key(&entry.query),
        );
        groups
            .entry(key)
            .or_insert_with(|| (entry.query.clone(), Vec::new()))
            .1
            .push(entry);
    }

    if groups.is_empty() {
        tracing::warn!("instant-functions: no handlers registered, nothing to subscribe to");
        return;
    }

    // One subscription loop per distinct (collection, query), all running concurrently.
    let mut join_set = tokio::task::JoinSet::new();

    for ((collection, _qkey), (query, entries)) in groups {
        let client = client.clone();
        let semaphore = semaphore.clone();
        let config = config.clone();

        join_set.spawn(async move {
            let mut stream = client.subscribe(&query).await;
            let dispatcher = CollectionDispatcher::from_entries(
                collection.clone(),
                entries,
                config.clone(),
                semaphore,
                Some(client.clone()),
            );

            tracing::info!(
                collection = %collection,
                query = %query,
                "instant-functions: subscribed"
            );

            while let Some(item) = stream.next().await {
                match item {
                    Ok(data) => {
                        dispatcher.dispatch(&data).await;
                    }
                    Err(err) => {
                        config.report(RuntimeError::QueryFailed {
                            collection: collection.clone(),
                            query: query.clone(),
                            message: err.to_string(),
                        });
                    }
                }
            }

            dispatcher.drain().await;
            tracing::warn!(
                collection = %collection,
                "instant-functions: subscription stream ended"
            );
        });
    }

    while let Some(result) = join_set.join_next().await {
        if let Err(e) = result {
            tracing::error!("instant-functions: subscription task panicked: {e}");
        }
    }
}

/// Convert serde_json::Value → instant_core::value::Value.
fn json_to_core(v: &serde_json::Value) -> CoreValue {
    match v {
        serde_json::Value::Null => CoreValue::Null,
        serde_json::Value::Bool(b) => CoreValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CoreValue::Int(i)
            } else if let Some(f) = n.as_f64() {
                CoreValue::Float(instant_core::value::OrderedFloat(f))
            } else {
                CoreValue::Null
            }
        }
        serde_json::Value::String(s) => CoreValue::String(s.clone()),
        serde_json::Value::Array(arr) => CoreValue::Array(arr.iter().map(json_to_core).collect()),
        serde_json::Value::Object(obj) => {
            let mut map = std::collections::BTreeMap::new();
            for (k, v) in obj {
                map.insert(k.clone(), json_to_core(v));
            }
            CoreValue::Object(map)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::HandlerRegistry;
    use instant_core::schema::{attr_boolean, attr_string, EntityDef};
    use instant_core::typed::InstantEntity;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Clone)]
    struct Todo {
        title: String,
        done: bool,
    }

    impl InstantEntity for Todo {
        const COLLECTION_NAME: &'static str = "todos";
        fn entity_def() -> EntityDef {
            let mut attrs = HashMap::new();
            attrs.insert("title".into(), attr_string());
            attrs.insert("done".into(), attr_boolean());
            EntityDef { attrs }
        }
        fn to_value(&self) -> CoreValue {
            let mut map = BTreeMap::new();
            map.insert("title".to_string(), CoreValue::from(self.title.as_str()));
            map.insert("done".to_string(), CoreValue::Bool(self.done));
            CoreValue::Object(map)
        }
        fn from_value(v: &CoreValue) -> Result<Self, String> {
            let obj = v.as_object().ok_or("expected object")?;
            Ok(Todo {
                title: obj
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                done: obj.get("done").and_then(|v| v.as_bool()).unwrap_or(false),
            })
        }
    }

    #[test]
    fn extract_rows_from_query_result() {
        let data = serde_json::json!({
            "todos": [
                {"id": "a", "title": "Buy milk", "done": false},
                {"id": "b", "title": "Walk dog", "done": true},
            ]
        });
        let rows = extract_rows(&data, "todos");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "a");
        assert_eq!(rows[1].0, "b");
    }

    #[test]
    fn extract_rows_missing_collection() {
        let data = serde_json::json!({});
        let rows = extract_rows(&data, "todos");
        assert!(rows.is_empty());
    }

    #[test]
    fn canonical_query_key_ignores_key_order_and_distinguishes_filters() {
        let a = serde_json::json!({"todos": {"$": {"where": {"b": 2, "a": 1}}}});
        let b = serde_json::json!({"todos": {"$": {"where": {"a": 1, "b": 2}}}});
        let c = serde_json::json!({"todos": {}});
        assert_eq!(canonical_query_key(&a), canonical_query_key(&b));
        assert_ne!(canonical_query_key(&a), canonical_query_key(&c));
    }

    #[tokio::test]
    async fn dispatch_fires_on_create_for_new_rows() {
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();

        let q = serde_json::json!({"todos": {}});
        let mut registry = HandlerRegistry::new();
        registry.on_create::<Todo, _, _>(q.clone(), move |ctx| {
            let c = c.clone();
            async move {
                assert_eq!(ctx.data.entity.title, "Buy milk");
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let sem = Arc::new(Semaphore::new(16));
        let dispatcher =
            CollectionDispatcher::new("todos", &q, &registry, RuntimeConfig::default(), sem, None);

        let data = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatcher.dispatch(&data).await;
        dispatcher.drain().await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert_eq!(dispatcher.committed_len(), 1);
    }

    #[tokio::test]
    async fn dispatch_fires_on_update_when_value_changes() {
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();

        let q = serde_json::json!({"todos": {}});
        let mut registry = HandlerRegistry::new();
        registry.on_update::<Todo, _, _>(q.clone(), move |ctx| {
            let c = c.clone();
            async move {
                assert!(!ctx.previous.entity.done);
                assert!(ctx.data.entity.done);
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let sem = Arc::new(Semaphore::new(16));
        let dispatcher =
            CollectionDispatcher::new("todos", &q, &registry, RuntimeConfig::default(), sem, None);

        let data1 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatcher.dispatch(&data1).await;

        let data2 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": true}]
        });
        dispatcher.dispatch(&data2).await;
        dispatcher.drain().await;

        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dispatch_fires_on_delete_when_row_disappears() {
        let count = Arc::new(AtomicUsize::new(0));
        let c = count.clone();

        let q = serde_json::json!({"todos": {}});
        let mut registry = HandlerRegistry::new();
        registry.on_delete::<Todo, _, _>(q.clone(), move |ctx| {
            let c = c.clone();
            async move {
                assert_eq!(ctx.data.entity.title, "Buy milk");
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let sem = Arc::new(Semaphore::new(16));
        let dispatcher =
            CollectionDispatcher::new("todos", &q, &registry, RuntimeConfig::default(), sem, None);

        let data1 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatcher.dispatch(&data1).await;

        let data2 = serde_json::json!({"todos": []});
        dispatcher.dispatch(&data2).await;
        dispatcher.drain().await;

        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert_eq!(dispatcher.committed_len(), 0);
    }

    #[tokio::test]
    async fn no_events_when_snapshot_unchanged() {
        let count = Arc::new(AtomicUsize::new(0));
        let c1 = count.clone();
        let c2 = count.clone();

        let q = serde_json::json!({"todos": {}});
        let mut registry = HandlerRegistry::new();
        registry.on_create::<Todo, _, _>(q.clone(), move |_| {
            let c1 = c1.clone();
            async move {
                c1.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });
        registry.on_update::<Todo, _, _>(q.clone(), move |_| {
            let c2 = c2.clone();
            async move {
                c2.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let sem = Arc::new(Semaphore::new(16));
        let dispatcher =
            CollectionDispatcher::new("todos", &q, &registry, RuntimeConfig::default(), sem, None);

        let data = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatcher.dispatch(&data).await;
        dispatcher.drain().await;
        let after_first = count.load(Ordering::SeqCst);

        dispatcher.dispatch(&data).await;
        dispatcher.drain().await;
        assert_eq!(count.load(Ordering::SeqCst), after_first);
    }
}
