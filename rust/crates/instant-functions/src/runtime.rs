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
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};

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
    /// Clamps `base` to at least 1 ms so retries never busy-spin.
    pub fn with_retry_backoff(mut self, base: Duration, max: Duration) -> Self {
        let base = base.max(Duration::from_millis(1));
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
            let keys: Vec<&str> = row
                .as_object()
                .map(|m| {
                    let mut ks: Vec<&str> = m.keys().map(String::as_str).collect();
                    ks.sort_unstable();
                    ks
                })
                .unwrap_or_default();
            tracing::warn!(
                collection = %collection,
                row_index = idx,
                keys = ?keys,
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

struct ActiveRow {
    seq: u64,
    version: u64,
    version_tx: watch::Sender<u64>,
    done: watch::Receiver<bool>,
}

struct DispatcherState {
    committed: SnapshotDiffer<CoreValue>,
    /// Latest snapshot value seen for each row id (absent = not present in the
    /// latest snapshot).
    latest: BTreeMap<String, CoreValue>,
    /// Rows with a single active per-row worker currently executing or backing off.
    active: HashMap<String, ActiveRow>,
    next_seq: u64,
}

/// Drop guard ensuring `active` cleanup and `done_tx` signaling even if a user
/// `on_error` callback panics or the worker task is cancelled.
struct ActiveRowGuard {
    state: Arc<Mutex<DispatcherState>>,
    id: String,
    seq: u64,
    armed: bool,
    done_tx: Option<watch::Sender<bool>>,
}

impl ActiveRowGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ActiveRowGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.active.get(&self.id).is_some_and(|r| r.seq == self.seq) {
                st.active.remove(&self.id);
            }
        }
        if let Some(tx) = self.done_tx.take() {
            let _ = tx.send(true);
        }
    }
}

/// Acquire a global concurrency permit while remaining responsive to dispatcher
/// shutdown (checking `*shutdown_rx.borrow()` both before and after acquiring).
async fn acquire_permit(
    semaphore: &Arc<Semaphore>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<OwnedSemaphorePermit> {
    if *shutdown_rx.borrow() {
        return None;
    }
    loop {
        tokio::select! {
            biased;
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    return None;
                }
            }
            res = semaphore.clone().acquire_owned() => {
                let permit = res.ok()?;
                if *shutdown_rx.borrow() {
                    drop(permit);
                    return None;
                }
                return Some(permit);
            }
        }
    }
}

fn trigger_event_kind(event: &TriggerEvent<CoreValue>) -> EventKind {
    match event {
        TriggerEvent::Created { .. } => EventKind::Create,
        TriggerEvent::Updated { .. } => EventKind::Update,
        TriggerEvent::Deleted { .. } => EventKind::Delete,
    }
}

/// Stateful dispatcher for one `(collection, query)` subscription.
///
/// Owns the subscription's [`SnapshotDiffer`] and single-worker-per-row mailbox:
/// - Acquires a concurrency permit **before** spawning each active row worker (S1),
///   and NEVER holds a permit while waiting on another task or sleeping in backoff.
/// - Runs at most one worker per row ID so transitions for one row execute
///   strictly in order (S2) without AB-BA deadlocks (MF8).
/// - Always diffs `latest` strictly against `committed` (never against an
///   uncommitted optimistic overlay), so failed rows are never silently
///   committed and newer snapshots cleanly supersede stale retrying payloads (MF9).
/// - Isolates multi-handler siblings so every matching handler runs even if a
///   sibling fails, panics, or hits `DecodeFailed`, committing only when ALL
///   matching handlers have succeeded (MF9).
/// - Catches handler errors and panics (suppressing `install_presence_panic_hook`
///   fatal exit inside supervised handler polls), reports every failure, and
///   retries with exponential backoff (M6, SF4).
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
                latest: BTreeMap::new(),
                active: HashMap::new(),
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
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed
            .len()
    }

    /// Wait until all currently active per-row worker tasks have finished.
    pub async fn drain(&self) {
        loop {
            let waiters: Vec<watch::Receiver<bool>> = {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.active.is_empty() {
                    return;
                }
                st.active.values().map(|r| r.done.clone()).collect()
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

    fn has_matching_handler(&self, kind: EventKind) -> bool {
        self.handlers.iter().any(|e| e.kind == kind)
    }

    /// Record a new snapshot in per-row mailboxes, wake any already-active row
    /// workers whose snapshot changed, commit no-handler transitions on idle
    /// rows, and spawn bounded single-row workers for idle rows with matching
    /// handlers.
    pub async fn dispatch(&self, data: &serde_json::Value) {
        let current: BTreeMap<String, CoreValue> =
            extract_rows(data, &self.collection).into_iter().collect();

        let to_start: Vec<String> = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut all_ids: BTreeSet<String> = BTreeSet::new();
            for id in current.keys() {
                all_ids.insert(id.clone());
            }
            for id in st.latest.keys() {
                all_ids.insert(id.clone());
            }
            for id in st.committed.keys() {
                all_ids.insert(id.clone());
            }

            let mut to_start = Vec::new();
            for id in all_ids {
                let new_val = current.get(&id);
                let changed = st.latest.get(&id) != new_val;
                if changed {
                    match new_val {
                        Some(v) => {
                            st.latest.insert(id.clone(), v.clone());
                        }
                        None => {
                            st.latest.remove(&id);
                        }
                    }
                    if let Some(active) = st.active.get_mut(&id) {
                        active.version = active.version.saturating_add(1);
                        let _ = active.version_tx.send(active.version);
                    }
                }

                // Rows with an active worker re-diff `latest` vs `committed`
                // inside that single worker — no second task and no permit
                // contention.
                if st.active.contains_key(&id) {
                    continue;
                }

                if let Some(event) = st.committed.diff_row(&id, st.latest.get(&id)) {
                    let kind = trigger_event_kind(&event);
                    if self.has_matching_handler(kind) {
                        to_start.push(id);
                    } else {
                        // Safe to commit: row is idle, and `event` was diffed
                        // strictly against `st.committed`.
                        let target = st.latest.get(&id).cloned();
                        st.committed.commit(id, target);
                    }
                }
            }
            to_start
        };

        let mut shutdown_rx = self.shutdown_tx.subscribe();
        for id in to_start {
            // Backpressure (S1): acquire a concurrency permit BEFORE spawning
            // the per-row worker task. Never races with an already-active worker
            // for `id` because active rows are NOT in `to_start`.
            let Some(initial_permit) = acquire_permit(&self.semaphore, &mut shutdown_rx).await else {
                return;
            };

            let (seq, initial_target, version_rx, done_tx) = {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.active.contains_key(&id) {
                    drop(initial_permit);
                    continue;
                }
                let latest = st.latest.get(&id).cloned();
                let Some(event) = st.committed.diff_row(&id, latest.as_ref()) else {
                    drop(initial_permit);
                    continue;
                };
                if !self.has_matching_handler(trigger_event_kind(&event)) {
                    st.committed.commit(id, latest);
                    drop(initial_permit);
                    continue;
                }

                let seq = st.next_seq;
                st.next_seq = st.next_seq.saturating_add(1);
                let (version_tx, version_rx) = watch::channel(0u64);
                let (done_tx, done_rx) = watch::channel(false);
                st.active.insert(
                    id.clone(),
                    ActiveRow {
                        seq,
                        version: 0,
                        version_tx,
                        done: done_rx,
                    },
                );
                (seq, latest, version_rx, done_tx)
            };

            self.spawn_row_worker(id, seq, initial_target, initial_permit, version_rx, done_tx);
        }
    }

    fn spawn_row_worker(
        &self,
        id: String,
        seq: u64,
        initial_target: Option<CoreValue>,
        initial_permit: OwnedSemaphorePermit,
        mut version_rx: watch::Receiver<u64>,
        done_tx: watch::Sender<bool>,
    ) {
        let collection = self.collection.clone();
        let handlers = self.handlers.clone();
        let state = self.state.clone();
        let semaphore = self.semaphore.clone();
        let config = self.config.clone();
        let db = self.db.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tokio::spawn(async move {
            #[derive(Clone, Copy, PartialEq, Eq)]
            enum SiblingState {
                Pending,
                Done,
                TerminalFailed,
            }

            let mut guard = ActiveRowGuard {
                state: state.clone(),
                id: id.clone(),
                seq,
                armed: true,
                done_tx: Some(done_tx),
            };
            let mut held_permit = Some(initial_permit);
            // Carry the exact target snapshot that spawned this worker for its
            // first iteration so a rapid follow-up `dispatch(v2)` before this
            // worker's first poll still delivers `v1` then `v1 -> v2` in order.
            let mut pending_initial = Some(initial_target);
            // Tracks a target snapshot on which all non-Done siblings hit a
            // terminal failure (DecodeFailed or max_attempts exhausted) so this
            // worker exits cleanly instead of spinning on the same snapshot,
            // while still re-running immediately if a newer snapshot arrived.
            let mut failed_on_target: Option<Option<CoreValue>> = None;
            let retry_base = config.retry_base.max(Duration::from_millis(1));
            let retry_max = config.retry_max.max(retry_base);

            'row: loop {
                if *shutdown_rx.borrow() {
                    break 'row;
                }

                let (kind, new_val, prev_val, target_state, matching) = {
                    let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                    let target = match pending_initial.take() {
                        Some(first) => first,
                        None => {
                            let latest = st.latest.get(&id).cloned();
                            if failed_on_target.as_ref() == Some(&latest) {
                                if st.active.get(&id).is_some_and(|r| r.seq == seq) {
                                    st.active.remove(&id);
                                }
                                guard.disarm();
                                break 'row;
                            }
                            failed_on_target = None;
                            latest
                        }
                    };

                    let Some(event) = st.committed.diff_row(&id, target.as_ref()) else {
                        // If we checked `pending_initial` and it matched committed,
                        // loop once more to check `st.latest` before exiting.
                        let latest = st.latest.get(&id).cloned();
                        if latest != target {
                            continue 'row;
                        }
                        if st.active.get(&id).is_some_and(|r| r.seq == seq) {
                            st.active.remove(&id);
                        }
                        guard.disarm();
                        break 'row;
                    };

                    let (kind, new_val, prev_val, target_state) = match event {
                        TriggerEvent::Created { data, .. } => {
                            let target = Some(data.clone());
                            (EventKind::Create, data, None, target)
                        }
                        TriggerEvent::Updated { data, previous, .. } => {
                            let target = Some(data.clone());
                            (EventKind::Update, data, Some(previous), target)
                        }
                        TriggerEvent::Deleted { data, .. } => {
                            (EventKind::Delete, data, None, None)
                        }
                    };

                    let matching: Vec<HandlerEntry> = handlers
                        .iter()
                        .filter(|e| e.kind == kind)
                        .cloned()
                        .collect();

                    if matching.is_empty() {
                        // Safe: `event` was diffed strictly against `st.committed`.
                        st.committed.commit(id.clone(), target_state);
                        continue 'row;
                    }

                    let _ = version_rx.borrow_and_update();
                    (kind, new_val, prev_val, target_state, matching)
                };

                let mut sibling_states = vec![SiblingState::Pending; matching.len()];
                let mut attempt: u32 = 0;
                let mut delay = retry_base;
                let mut superseded = false;

                'retry: loop {
                    if *shutdown_rx.borrow() {
                        break 'row;
                    }
                    attempt = attempt.saturating_add(1);

                    for (idx, entry) in matching.iter().enumerate() {
                        if sibling_states[idx] != SiblingState::Pending {
                            continue;
                        }
                        if *shutdown_rx.borrow() {
                            break 'row;
                        }
                        if held_permit.is_none() {
                            match acquire_permit(&semaphore, &mut shutdown_rx).await {
                                Some(p) => held_permit = Some(p),
                                None => break 'row,
                            }
                        }

                        let handler = entry.handler.clone();
                        let id_c = id.clone();
                        let new_c = new_val.clone();
                        let prev_c = prev_val.clone();
                        let db_c = db.clone();

                        // Spawn inner task to isolate and catch panics without
                        // losing our permit or outer bookkeeping, and suppress
                        // `install_presence_panic_hook` fatal exit on each poll
                        // so supervised handler panics unwind and retry cleanly.
                        let outcome = tokio::spawn(
                            instant_client::presence::suppress_presence_panic_exit(async move {
                                let fut = handler(id_c, new_c, prev_c, db_c);
                                fut.await
                            }),
                        )
                        .await;

                        match outcome {
                            Ok(HandlerOutcome::Ok) => {
                                sibling_states[idx] = SiblingState::Done;
                            }
                            Ok(HandlerOutcome::DecodeFailed(message)) => {
                                sibling_states[idx] = SiblingState::TerminalFailed;
                                // Release permit before calling user `on_error`
                                // in case `on_error` blocks or panics.
                                let _ = held_permit.take();
                                config.report(RuntimeError::DecodeFailed {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    message,
                                });
                            }
                            Ok(HandlerOutcome::Failed(message)) => {
                                if config.max_attempts.is_some_and(|max| attempt >= max) {
                                    sibling_states[idx] = SiblingState::TerminalFailed;
                                }
                                let _ = held_permit.take();
                                config.report(RuntimeError::HandlerFailed {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    attempt,
                                    message,
                                });
                            }
                            Err(join_err) => {
                                if config.max_attempts.is_some_and(|max| attempt >= max) {
                                    sibling_states[idx] = SiblingState::TerminalFailed;
                                }
                                let message = format_join_error(join_err);
                                let _ = held_permit.take();
                                config.report(RuntimeError::HandlerPanicked {
                                    collection: collection.clone(),
                                    kind,
                                    row_id: id.clone(),
                                    attempt,
                                    message,
                                });
                            }
                        }
                    }

                    // Commit ONLY once ALL matching handlers succeeded.
                    if sibling_states.iter().all(|&s| s == SiblingState::Done) {
                        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                        st.committed.commit(id.clone(), target_state);
                        break 'retry;
                    }

                    // If a newer snapshot arrived while this attempt ran, do not
                    // keep retrying the stale payload — re-diff `latest` against
                    // `committed` immediately.
                    let latest_changed = {
                        let st = state.lock().unwrap_or_else(|e| e.into_inner());
                        st.latest.get(&id).cloned() != target_state
                    };
                    if latest_changed {
                        superseded = true;
                        break 'retry;
                    }

                    // If no sibling is retryable anymore, leave uncommitted and
                    // mark this exact target as terminally failed so the worker
                    // exits cleanly (until a later snapshot arrives).
                    if !sibling_states.iter().any(|&s| s == SiblingState::Pending) {
                        failed_on_target = Some(target_state);
                        break 'retry;
                    }

                    // Release concurrency permit during backoff so other rows
                    // are never starved and AB-BA deadlock is impossible.
                    held_permit = None;
                    let backoff_deadline = tokio::time::Instant::now() + delay;
                    loop {
                        tokio::select! {
                            biased;
                            res = shutdown_rx.changed() => {
                                if res.is_err() || *shutdown_rx.borrow() {
                                    break 'row;
                                }
                            }
                            res = version_rx.changed() => {
                                if res.is_ok() {
                                    let _ = version_rx.borrow_and_update();
                                    let changed = {
                                        let st = state.lock().unwrap_or_else(|e| e.into_inner());
                                        st.latest.get(&id).cloned() != target_state
                                    };
                                    if changed {
                                        superseded = true;
                                        break 'retry;
                                    }
                                }
                            }
                            _ = tokio::time::sleep_until(backoff_deadline) => {
                                break;
                            }
                        }
                    }
                    delay = delay.saturating_mul(2).min(retry_max);
                }

                if !superseded {
                    // Release permit between transitions for fair scheduling.
                    held_permit = None;
                }
            }

            drop(held_permit);
            drop(guard);
        });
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
