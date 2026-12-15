//! ┌─────────────────────────────────────────────────────────────┐
//! │  REACTOR                                                    │
//! │  Heart of the system: WebSocket event loop, query subs,     │
//! │  optimistic mutations, triple store, and room state          │
//! ├─────────────────────────────────────────────────────────────┤
//! │                                                             │
//! │  ┌─────────────────── Event Loop ─────────────────────┐     │
//! │  │                                                     │     │
//! │  │  tokio::select! {                                   │     │
//! │  │    server_msg = rx.recv() => handle_server_message() │    │
//! │  │    out_msg = outgoing_rx.recv() => transport.send()  │    │
//! │  │    _ = shutdown_rx.recv() => close & return          │    │
//! │  │  }                                                   │    │
//! │  │                                                     │     │
//! │  └─────────────────────────────────────────────────────┘     │
//! │                                                             │
//! │  Query Processing Pipeline (on AddQueryOk / RefreshOk):     │
//! │                                                             │
//! │  Server result ──▶ extract_triples() ──▶ [e, a, v, t]       │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  store::create_store() ──▶ EAV/AEV/VAE indexes              │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  apply_pending_mutations() ──▶ optimistic overlay            │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  instaql::query() ──▶ user-facing JSON                      │
//! │       │               {"todos": [{id, text, done}]}         │
//! │       ▼                                                     │
//! │  watch::Sender ──▶ QueryStream / subscriber                 │
//! │                                                             │
//! │  Optimistic Mutation Flow:                                  │
//! │                                                             │
//! │  transact() ──▶ store pending mutation ──▶ apply to store   │
//! │       │         (event_id, tx_steps)       (re-eval queries)│
//! │       ▼                                                     │
//! │  send Transact msg ──▶ await TransactOk ──▶ confirm/discard │
//! │                                                             │
//! │  Connection Lifecycle:                                      │
//! │                                                             │
//! │  Connecting ──▶ Opened ──▶ Authenticated ──▶ ... ──▶ Closed │
//! │       ▲              │                                      │
//! │       │              ▼ (disconnect)                          │
//! │       └── Backoff ◀──┘                                      │
//! │           (500ms..30s, re-subscribe queries + rooms)         │
//! │                                                             │
//! │  Room State:                                                │
//! │  • JoinRoom/LeaveRoom ──▶ presence watch channels           │
//! │  • SetPresence ──▶ RefreshPresence/PatchPresence             │
//! │  • ClientBroadcast ──▶ ServerBroadcast (topic mpsc)          │
//! │                                                             │
//! ├─────────────────────────────────────────────────────────────┤
//! │  WHY: Central coordinator that owns the connection and all  │
//! │  client state. Mirrors the JS Reactor class so behavior     │
//! │  stays 1:1 with the reference SDK. Keeping it as one struct │
//! │  with interior mutability (RwLock<ReactorState>) avoids     │
//! │  complex cross-channel coordination.                        │
//! │                                                             │
//! │  ALTERNATIVES: Actor model (each concern as a separate      │
//! │  task with message passing) was considered but adds latency │
//! │  and complexity for a single-connection client.             │
//! │                                                             │
//! │  TESTED BY: reactor::tests (inline) — extract_triples,     │
//! │  process_query_result, value conversion, optimistic apply   │
//! │  EDGE CASES:                                                │
//! │  • Reconnect replays unconfirmed mutations + re-subscribes  │
//! │  • Pending mutations applied in FIFO order on store overlay │
//! │  • attrs_store must exist before queries can be processed   │
//! │  • FNV hash for query dedup (not cryptographic)             │
//! │                                                             │
//! │  CHANGELOG:                                                 │
//! │  • v0.1.0 — Initial port from JS SDK Reactor.js            │
//! │  • v0.1.1 — Added optimistic mutations + pending replay    │
//! │  • v0.1.2 — Added stream + sync-table protocol handling    │
//! │                                                             │
//! │  HISTORY: git log --oneline --follow -- reactor.rs          │
//! └─────────────────────────────────────────────────────────────┘

use crate::connection::{
    Backoff, ClientOptions, ConnectionConfig, Incoming, NativeTransport, ServerFrame, Transport,
};
use crate::error::{ClientError, Result};
use crate::protocol::{ClientMessage, ServerMessage};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::instaml::{self, TransformCtx};
use instant_core::instaql::{self, QueryCtx};
use instant_core::instatx::TransactionChunk;
use instant_core::store;
use instant_core::value::OrderedFloat;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex, RwLock};

// ---------------------------------------------------------------------------
// Query subscription state
// ---------------------------------------------------------------------------

/// What a query's subscribers see: nothing yet, its rows, or the server's
/// refusal of the query.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryState {
    /// The server has not answered yet.
    Loading,
    /// The query's result, in user-facing shape: `{"todos": [{..}, ..]}`.
    Data(Value),
    /// The server refused or failed this query, in its words. A later result
    /// (after a reconnect or a resubscribe) replaces it.
    Error(String),
}

impl QueryState {
    /// The result, if there is one.
    pub fn data(&self) -> Option<&Value> {
        match self {
            QueryState::Data(v) => Some(v),
            _ => None,
        }
    }

    /// The result, if there is one, by value.
    pub fn into_data(self) -> Option<Value> {
        match self {
            QueryState::Data(v) => Some(v),
            _ => None,
        }
    }

    /// As a caller's result: `None` while loading, then the rows or the error.
    pub fn into_result(self) -> Option<Result<Value>> {
        match self {
            QueryState::Loading => None,
            QueryState::Data(v) => Some(Ok(v)),
            QueryState::Error(e) => Some(Err(ClientError::ServerError(e))),
        }
    }
}

/// A registered query subscription.
struct QuerySub {
    /// The original query (e.g. `{"todos": {}}`).
    query: Value,
    /// Channel to send processed, user-facing results to subscribers.
    result: watch::Sender<QueryState>,
    /// The last processedTxId from the server for this query.
    processed_tx_id: Option<i64>,
    /// This query's own store, built from the server's last result for it and
    /// nothing else. Keyed as the TypeScript client keys it: by the query's
    /// hash (`ReactorState::queries`). One query's result never touches
    /// another's rows.
    server_store: Option<store::Store>,
    /// The version the server gave that result, if it numbers them. A refresh
    /// delta names the version it applies to, so the two are kept together.
    version: Option<i64>,
    /// When the server last answered or refreshed this query.
    last_refresh_at: Option<Instant>,
    /// How many results the server has sent for this query.
    refreshes: u64,
    /// Number of active subscribers sharing this query. The query is removed
    /// and `remove-query` sent only when this drops to 0.
    ref_count: usize,
    /// Whether a missing-result recovery resubscribe (`remove-query` + `add-query`)
    /// is currently awaiting `add-query-ok` for this query.
    resubscribe_in_flight: bool,
    /// Consecutive missing-result recovery resubscribes without an intervening
    /// valid `refresh-ok` (capped to avoid unbounded storms).
    resubscribe_attempts: u32,
    /// When the last missing-result recovery resubscribe was sent.
    last_resubscribe_at: Option<Instant>,
}

/// Cap on consecutive missing-result recovery resubscribes per query without an
/// intervening valid `refresh-ok` (or reconnect).
const MAX_RESUBSCRIBE_ATTEMPTS: u32 = 5;

/// Base backoff between repeated missing-result recovery resubscribes after the
/// first immediate recovery attempt.
const RESUBSCRIBE_BACKOFF_BASE: Duration = Duration::from_millis(200);

impl QuerySub {
    fn new(query: Value, result: watch::Sender<QueryState>) -> Self {
        Self {
            query,
            result,
            processed_tx_id: None,
            server_store: None,
            version: None,
            last_refresh_at: None,
            refreshes: 0,
            ref_count: 1,
            resubscribe_in_flight: false,
            resubscribe_attempts: 0,
            last_resubscribe_at: None,
        }
    }

    /// Replace this query's store with the server's new result for it.
    fn set_server_result(
        &mut self,
        attrs_store: &AttrsStore,
        result: &Value,
        version: Option<i64>,
        processed_tx_id: Option<i64>,
    ) {
        let triples = extract_triples(result);
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        self.server_store = Some(store::create_store(attrs_store, &core_triples, None, None));
        self.version = version;
        self.mark_refreshed(processed_tx_id);
    }

    /// Send a result to this query's subscribers, unless it is the one they
    /// already have: a result restated without a change wakes nobody.
    fn publish(&self, data: Value) {
        self.result.send_if_modified(|current| {
            if current.data() == Some(&data) {
                false
            } else {
                *current = QueryState::Data(data);
                true
            }
        });
    }

    /// Tell this query's subscribers the server refused it.
    fn publish_error(&self, message: String) {
        let _ = self.result.send(QueryState::Error(message));
    }

    /// Record that the server just sent a result for this query.
    fn mark_refreshed(&mut self, processed_tx_id: Option<i64>) {
        if let Some(ptx) = processed_tx_id {
            if self.processed_tx_id.is_none_or(|cur| ptx > cur) {
                self.processed_tx_id = Some(ptx);
            }
        }
        self.last_refresh_at = Some(Instant::now());
        self.refreshes += 1;
    }
}

/// Where the reactor reads the time from. The system's clock unless a test
/// puts its own in ([`Reactor::with_clock`]), so that rules about elapsed
/// time can be tested without waiting.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> Instant + Send + Sync>);

impl Clock {
    /// The system's monotonic clock.
    pub fn system() -> Self {
        Clock(Arc::new(Instant::now))
    }

    /// A clock that answers with whatever `now` returns.
    pub fn new(now: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Clock(Arc::new(now))
    }

    fn now(&self) -> Instant {
        (self.0)()
    }
}

impl Default for Clock {
    fn default() -> Self {
        Clock::system()
    }
}

/// State of a pending transaction awaiting server confirmation.
struct PendingTx {
    result_sender: tokio::sync::oneshot::Sender<Result<Option<i64>>>,
}

/// A mutation that has been applied optimistically but not yet confirmed
/// by the server. Stored in order so they can be replayed on reconnect.
struct PendingMutation {
    /// Unique event ID for this mutation.
    event_id: u64,
    /// The `client-event-id` this write carries on the wire, on every send
    /// (a reconnect re-sends it with the same id). The server's transact-ok or
    /// error names it, so the answer reaches this write and no other.
    client_event_id: String,
    /// The low-level tx steps (add-triple, retract-triple, etc.) in core Value format.
    tx_steps: Vec<Vec<instant_core::value::Value>>,
    /// The JSON tx steps sent to the server (for re-sending on reconnect).
    tx_steps_json: Value,
    /// Server-assigned tx-id, set when TransactOk arrives.
    tx_id: Option<i64>,
    /// When the server confirmed this write, by the reactor's clock. `None`
    /// until it does.
    confirmed_at: Option<Instant>,
    /// Ordering key for FIFO replay.
    #[allow(dead_code)]
    order: u64,
}

// ---------------------------------------------------------------------------
// ReactorState
// ---------------------------------------------------------------------------

/// Internal reactor state, protected by locks.
pub struct ReactorState {
    config: ConnectionConfig,
    session_id: Option<String>,
    client_id: Option<String>,
    user: Option<Value>,
    /// Attribute catalog from the server. Required for triple → store → instaql
    /// processing. Updated on InitOk and RefreshOk.
    attrs_store: Option<AttrsStore>,
    queries: HashMap<String, QuerySub>,
    /// Callers waiting for a write's result, by the write's event id.
    pending_txs: HashMap<u64, PendingTx>,
    /// Requests of this connection whose reply needs routing, by the
    /// `client-event-id` they were sent with. Cleared on each new connection.
    requests: HashMap<String, Request>,
    rooms: HashMap<String, RoomState>,
    /// Callers waiting for `leave-room-ok` before closing or continuing.
    pending_leaves: Vec<PendingRoomAck>,
    /// Callers waiting for `set-presence-ok` (e.g. graceful shutdown or panic flush).
    pending_presence_acks: Vec<PendingRoomAck>,
    /// Pending mutations applied optimistically but not yet confirmed.
    pending_mutations: Vec<PendingMutation>,
    /// Counter for assigning unique event IDs and ordering.
    next_event_id: u64,
    /// Active write streams awaiting start-stream-ok.
    pending_streams: HashMap<String, tokio::sync::oneshot::Sender<String>>,
    /// Active read stream subscriptions.
    stream_subs: HashMap<String, mpsc::UnboundedSender<StreamEvent>>,
    /// Device-local IDs (persisted in-memory for the session).
    local_ids: HashMap<String, String>,
    /// The server's words when it refused this client's init (a bad or revoked
    /// token). Cleared by the next init-ok.
    init_refused: Option<String>,
    /// The time, for rules about how long ago something happened.
    clock: Clock,
    /// How long a confirmed write is held for queries that have not shown it
    /// ([`ClientOptions::confirmed_write_keep`]).
    confirmed_write_keep: Duration,
    /// From how many held writes that limit applies
    /// ([`ClientOptions::confirmed_write_threshold`]).
    confirmed_write_threshold: usize,
}

/// A request whose reply the reactor must hand to someone.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Request {
    /// The init of this connection.
    Init,
    /// An add-query for the query with this hash.
    AddQuery(String),
}

/// A message on its way to the server, with the id it will carry.
struct Outgoing {
    id: String,
    msg: ClientMessage,
}

/// A new `client-event-id`.
fn new_event_id() -> String {
    instant_core::utils::id::uuid_v4()
}

/// Messages the client sends again from what it holds when a connection
/// opens (its queries, its rooms, its unconfirmed writes). A copy still in the
/// queue from before the connection would be a second send.
fn resent_from_state(msg: &ClientMessage) -> bool {
    matches!(
        msg,
        ClientMessage::AddQuery { .. }
            | ClientMessage::RemoveQuery { .. }
            | ClientMessage::Transact { .. }
            | ClientMessage::JoinRoom { .. }
            | ClientMessage::LeaveRoom { .. }
            | ClientMessage::SubscribeStream { .. }
    )
}

struct PendingRoomAck {
    event_id: String,
    room_id: String,
    tx: tokio::sync::oneshot::Sender<bool>,
}

struct RoomState {
    room_type: String,
    room_id: String,
    presence: Option<Value>,
    presence_sender: watch::Sender<Option<Value>>,
    topic_senders: HashMap<String, mpsc::UnboundedSender<Value>>,
    /// The latest presence published by this client in this room (initialized
    /// from `initial_presence` on join and updated by every `set_presence`).
    /// Re-sent on `join-room` after reconnect so a reconnected daemon advertises
    /// its latest state rather than its initial state.
    latest_presence: Option<Value>,
}

impl ReactorState {
    /// A state with the default options and the system's clock.
    #[cfg_attr(not(test), allow(dead_code))]
    fn new(config: ConnectionConfig) -> Self {
        Self::with_options(config, &ClientOptions::default(), Clock::system())
    }

    fn with_options(config: ConnectionConfig, options: &ClientOptions, clock: Clock) -> Self {
        Self {
            config,
            session_id: None,
            client_id: None,
            user: None,
            attrs_store: None,
            queries: HashMap::new(),
            pending_txs: HashMap::new(),
            requests: HashMap::new(),
            rooms: HashMap::new(),
            pending_leaves: Vec::new(),
            pending_presence_acks: Vec::new(),
            pending_mutations: Vec::new(),
            next_event_id: 1,
            pending_streams: HashMap::new(),
            stream_subs: HashMap::new(),
            local_ids: HashMap::new(),
            init_refused: None,
            clock,
            confirmed_write_keep: options.confirmed_write_keep,
            confirmed_write_threshold: options.confirmed_write_threshold,
        }
    }

    fn query_hash(q: &Value) -> String {
        let s = canonical_json(q);
        format!("{:x}", fnv_hash(s.as_bytes()))
    }
}

/// Deterministic canonical JSON string independent of object key insertion order
/// (remains canonical even if `serde_json/preserve_order` is enabled anywhere in
/// the workspace).
fn canonical_json(value: &Value) -> String {
    fn write_canon(v: &Value, out: &mut String) {
        match v {
            Value::Object(map) => {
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
            Value::Array(arr) => {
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

/// FNV-1a hash for query dedup (not cryptographic, just for keying).
fn fnv_hash(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ---------------------------------------------------------------------------
// Triple extraction
// ---------------------------------------------------------------------------

/// Walk the server's instaql-result tree and collect all triples.
///
/// The server returns a tree of `idNode` objects:
/// ```json
/// [{ "data": { "datalog-result": { "join-rows": [[[e, a, v, t], ...]] } },
///    "child-nodes": [...] }]
/// ```
///
/// We recursively flatten all `join-rows` into a single `Vec<Vec<Value>>` of
/// `[eid, aid, value, created_at]` triples that `store::create_store` expects.
fn extract_triples(result: &Value) -> Vec<Vec<Value>> {
    let mut triples = Vec::new();
    if let Some(nodes) = result.as_array() {
        extract_triples_inner(nodes, &mut triples);
    }
    triples
}

fn extract_triples_inner(nodes: &[Value], acc: &mut Vec<Vec<Value>>) {
    for node in nodes {
        // Each node has data.datalog-result.join-rows
        if let Some(join_rows) = node
            .get("data")
            .and_then(|d| d.get("datalog-result"))
            .and_then(|dr| dr.get("join-rows"))
            .and_then(|jr| jr.as_array())
        {
            for row in join_rows {
                if let Some(triples_in_row) = row.as_array() {
                    for triple in triples_in_row {
                        if let Some(arr) = triple.as_array() {
                            // Convert serde_json::Value array to Vec<Value>
                            // for store::create_store (which expects Vec<instant_core::value::Value>).
                            // Since store.rs uses serde_json::Value via the crate's Value alias,
                            // we can pass these directly.
                            acc.push(arr.clone());
                        }
                    }
                }
            }
        }

        // Recurse into child nodes
        if let Some(children) = node.get("child-nodes").and_then(|c| c.as_array()) {
            extract_triples_inner(children, acc);
        }
    }
}

/// Parse the server's attrs array into an AttrsStore.
///
/// The server sends attrs as `[{ id, forward-identity, value-type, ... }, ...]`.
fn parse_attrs(attrs_value: &Value) -> Option<AttrsStore> {
    let arr = attrs_value.as_array()?;
    let mut attrs_map = HashMap::new();
    for attr_val in arr {
        if let Ok(attr) = serde_json::from_value::<InstantDBAttr>(attr_val.clone()) {
            attrs_map.insert(attr.id.clone(), attr);
        }
    }
    if attrs_map.is_empty() && arr.is_empty() {
        return Some(AttrsStore::new(HashMap::new(), None));
    }
    if attrs_map.is_empty() {
        return None;
    }
    Some(AttrsStore::new(attrs_map, None))
}

/// Fold auto-schema `add-attr` steps into the local catalog.
///
/// Clear `isUnsynced` so the next transform does not re-emit `add-attr`
/// for an identity that this client already sent (`id already exists on …`).
fn absorb_add_attr_steps(
    store: &mut AttrsStore,
    steps: &[Vec<instant_core::value::Value>],
) {
    for step in steps {
        if step.first().and_then(|v| v.as_str()) != Some("add-attr") {
            continue;
        }
        let Some(def) = step.get(1) else { continue };
        let json = core_value_to_json(def);
        let Ok(mut attr) = serde_json::from_value::<InstantDBAttr>(json) else {
            continue;
        };
        let ident_exists = store.attrs.values().any(|existing| {
            existing.forward_identity.1 == attr.forward_identity.1
                && existing.forward_identity.2 == attr.forward_identity.2
        });
        if ident_exists || store.attrs.contains_key(&attr.id) {
            continue;
        }
        attr.is_unsynced = None;
        store.add_attr(attr);
    }
}

/// Process a raw server result into user-facing JSON.
///
/// Pipeline: extract triples → create store → run instaql query.
/// Returns `{"todos": [{ id, text, done }, ...]}` shape.
#[allow(dead_code)]
fn process_query_result(
    attrs_store: &mut AttrsStore,
    query: &Value,
    result: &Value,
    page_info: Option<&Value>,
) -> Value {
    let triples = extract_triples(result);

    // Convert serde_json triples to instant_core::value::Value.
    let core_triples: Vec<Vec<instant_core::value::Value>> = triples
        .into_iter()
        .map(|t| t.into_iter().map(json_to_core_value).collect())
        .collect();

    let triple_store = store::create_store(attrs_store, &core_triples, None, None);

    // Convert the query and page_info from serde_json to core Value.
    let core_query = json_to_core_value(query.clone());
    let core_page_info = page_info.map(|pi| json_to_core_value(pi.clone()));

    let mut ctx = QueryCtx {
        store: triple_store,
        attrs_store: attrs_store.clone(),
        page_info: core_page_info,
    };

    let result = instaql::query(&mut ctx, &core_query);

    // Convert the core Value back to serde_json::Value for subscribers.
    core_value_to_json(&result.data)
}

// ---------------------------------------------------------------------------
// Value conversion helpers
// ---------------------------------------------------------------------------

/// Convert serde_json::Value → instant_core::value::Value.
fn json_to_core_value(v: serde_json::Value) -> instant_core::value::Value {
    match v {
        serde_json::Value::Null => instant_core::value::Value::Null,
        serde_json::Value::Bool(b) => instant_core::value::Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                instant_core::value::Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                instant_core::value::Value::Float(OrderedFloat(f))
            } else {
                instant_core::value::Value::Null
            }
        }
        serde_json::Value::String(s) => instant_core::value::Value::String(s),
        serde_json::Value::Array(arr) => {
            instant_core::value::Value::Array(arr.into_iter().map(json_to_core_value).collect())
        }
        serde_json::Value::Object(obj) => {
            let mut map = std::collections::BTreeMap::new();
            for (k, v) in obj {
                map.insert(k, json_to_core_value(v));
            }
            instant_core::value::Value::Object(map)
        }
    }
}

fn user_from_init_ok(user: Option<Value>, auth: Option<Value>) -> Option<Value> {
    if user.as_ref().is_some_and(|u| !u.is_null()) {
        return user;
    }
    auth.and_then(|a| a.get("user").cloned())
        .filter(|u| !u.is_null())
}

/// Convert instant_core::value::Value → serde_json::Value.
fn core_value_to_json(v: &instant_core::value::Value) -> serde_json::Value {
    match v {
        instant_core::value::Value::Null => serde_json::Value::Null,
        instant_core::value::Value::Bool(b) => serde_json::Value::Bool(*b),
        instant_core::value::Value::Int(i) => serde_json::json!(*i),
        instant_core::value::Value::Float(f) => serde_json::json!(f.0),
        instant_core::value::Value::String(s) => serde_json::Value::String(s.clone()),
        instant_core::value::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(core_value_to_json).collect())
        }
        instant_core::value::Value::Object(obj) => {
            let mut map = serde_json::Map::new();
            for (k, v) in obj {
                map.insert(k.clone(), core_value_to_json(v));
            }
            serde_json::Value::Object(map)
        }
    }
}

// ---------------------------------------------------------------------------
// Reactor
// ---------------------------------------------------------------------------

/// The Reactor manages the WebSocket connection lifecycle, query subscriptions,
/// pending transactions, and room state.
///
/// Based on the JS Reactor.js implementation. The key processing pipeline for
/// query results is:
///
/// 1. Server sends `add-query-ok` with raw datalog triples
/// 2. `extract_triples()` walks the result tree into flat `[e, a, v, t]` tuples
/// 3. `store::create_store()` builds EAV/AEV/VAE indexes
/// 4. `instaql::query()` runs the original query against the store
/// 5. User-facing JSON like `{"todos": [{id, text, done}]}` is sent to subscribers
/// An event from a read stream subscription.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// A chunk of content from the stream.
    Data(String),
    /// The stream is complete (no more data).
    Done,
    /// An error occurred on the stream.
    Error(String),
}

/// Connection status, matching the JS SDK's status values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionStatus {
    Connecting,
    Opened,
    Authenticated,
    Closed,
    Errored(String),
}

/// What the socket has done lately, for a caller that must know whether its
/// subscriptions are alive. See [`Reactor::liveness`].
#[derive(Debug, Clone)]
pub struct Liveness {
    /// The connection status right now.
    pub status: ConnectionStatus,
    /// How long ago the last frame of any kind arrived (a message, a Ping or a
    /// Pong). `None` until the first frame of the first connection.
    pub last_frame_age: Option<Duration>,
    /// How many sockets this client has opened so far. 1 means it never had
    /// to reconnect.
    pub connections: u64,
    /// Why the last connection ended or could not be made, if one did.
    pub last_error: Option<String>,
    /// One entry per subscribed query.
    pub queries: Vec<QueryLiveness>,
    /// What the client could not use, counted. Each is also a log line.
    pub counters: Counters,
    /// How many local writes the client still holds: those the server has
    /// not confirmed, and confirmed ones a query has not shown yet.
    pub pending_writes: usize,
}

/// Things the server sent that the client could not hand to anyone. None of
/// them is dropped in silence: each adds one here and writes a `tracing` line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    /// Replies (an ok or an error) that named no request the client knows.
    /// Such a reply is never given to some other caller.
    pub unrouted_replies: u64,
    /// Frames that were not JSON the client could read.
    pub unparsed_frames: u64,
    /// Frames with an `op` the client does not know.
    pub unknown_ops: u64,
    /// Refresh computations that carried no whole result (a delta, for
    /// example). The client asks for that query again.
    pub computations_without_result: u64,
    /// Messages larger than [`ClientOptions::max_message_size`]. Each one
    /// ended its socket.
    pub messages_over_limit: u64,
}

/// One subscribed query's liveness. A socket can answer pings while a query
/// has stopped refreshing, so each query is reported on its own.
#[derive(Debug, Clone)]
pub struct QueryLiveness {
    /// The query as it was subscribed.
    pub query: Value,
    /// How long ago the server last sent a result for it. `None` before the
    /// first one.
    pub last_refresh_age: Option<Duration>,
    /// How many results the server has sent for it, over every connection.
    pub refreshes: u64,
}

/// Facts about the socket that the connection task writes and
/// [`Reactor::liveness`] reads without taking the state lock.
#[derive(Debug, Default)]
struct LinkStats {
    last_frame_at: Option<Instant>,
    connections: u64,
    last_error: Option<String>,
    /// The last error is a message over the size limit. A new session does
    /// not clear it (the same message is on its way again); a session that
    /// stays healthy does.
    last_error_is_size_refusal: bool,
    counters: Counters,
}

/// How one connection ended, and so what the connection task does next.
enum SessionEnd {
    /// `stop()` was called: publish `Closed` and end the task.
    Shutdown,
    /// `change_current_user` asked for a new session: reconnect at once.
    Forced,
    /// The socket ended without an error (a close frame, or it dropped).
    Closed { reason: String, stable: bool },
    /// The socket failed, went silent, or the server refused the init.
    Failed { reason: String, stable: bool },
    /// The server sent a message over the client's size limit. Asking again
    /// brings the same message, so this end is kept as the last error across
    /// the sessions that follow, and the next attempt always waits.
    TooLarge { reason: String },
}

/// What handling one server message means for the connection.
enum Handled {
    /// Nothing special: keep reading.
    Continue,
    /// The server accepted the init: the session is authenticated.
    InitOk,
    /// The server refused the init, in these words.
    InitRefused(String),
}

/// Mutation error reported to subscribers.
#[derive(Debug, Clone)]
pub struct MutationError {
    pub event_id: u64,
    pub message: String,
}

/// Central coordinator that owns the WebSocket connection, query subscriptions,
/// optimistic mutations, and room state.
pub struct Reactor {
    state: Arc<RwLock<ReactorState>>,
    shutdown_tx: Mutex<Option<mpsc::Sender<()>>>,
    /// Channel for sending outgoing messages to the server. The connection loop
    /// reads from this and writes to the WebSocket.
    outgoing_tx: mpsc::UnboundedSender<Outgoing>,
    outgoing_rx: Mutex<Option<mpsc::UnboundedReceiver<Outgoing>>>,
    /// Connection status for subscribers.
    status_tx: watch::Sender<ConnectionStatus>,
    status_rx: watch::Receiver<ConnectionStatus>,
    /// Auth state for subscribers (None = loading, Some(Value) = user or Null).
    auth_tx: watch::Sender<Option<Value>>,
    auth_rx: watch::Receiver<Option<Value>>,
    /// Mutation error broadcast.
    mutation_error_tx: mpsc::UnboundedSender<MutationError>,
    mutation_error_rx: Mutex<Option<mpsc::UnboundedReceiver<MutationError>>>,
    /// Force the connection loop to drop the socket and reconnect (JS `changeCurrentUser`).
    reconnect_tx: mpsc::UnboundedSender<()>,
    reconnect_rx: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    /// Liveness and reconnect timing.
    options: ClientOptions,
    /// What the socket has done lately (last frame, sockets opened, last error).
    link: Arc<std::sync::Mutex<LinkStats>>,
}

/// What one connection needs from the reactor, borrowed for its lifetime.
struct SessionCtx<'a> {
    state: &'a Arc<RwLock<ReactorState>>,
    status_tx: &'a watch::Sender<ConnectionStatus>,
    auth_tx: &'a watch::Sender<Option<Value>>,
    mutation_error_tx: &'a mpsc::UnboundedSender<MutationError>,
    outgoing_tx: &'a mpsc::UnboundedSender<Outgoing>,
    options: &'a ClientOptions,
    link: &'a Arc<std::sync::Mutex<LinkStats>>,
}

impl Reactor {
    /// Create a new Reactor with the given connection config and the default
    /// timing ([`ClientOptions::default`]).
    pub fn new(config: ConnectionConfig) -> Self {
        Self::with_options(config, ClientOptions::default())
    }

    /// Create a new Reactor with a caller's own liveness and reconnect timing.
    pub fn with_options(config: ConnectionConfig, options: ClientOptions) -> Self {
        Self::with_clock(config, options, Clock::system())
    }

    /// Create a new Reactor that reads the time from `clock`. For tests of
    /// rules about elapsed time (how long a confirmed write is held).
    pub fn with_clock(config: ConnectionConfig, options: ClientOptions, clock: Clock) -> Self {
        let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
        let (status_tx, status_rx) = watch::channel(ConnectionStatus::Connecting);
        let (auth_tx, auth_rx) = watch::channel(None);
        let (mutation_error_tx, mutation_error_rx) = mpsc::unbounded_channel();
        let (reconnect_tx, reconnect_rx) = mpsc::unbounded_channel();
        Self {
            state: Arc::new(RwLock::new(ReactorState::with_options(
                config, &options, clock,
            ))),
            shutdown_tx: Mutex::new(None),
            outgoing_tx,
            outgoing_rx: Mutex::new(Some(outgoing_rx)),
            status_tx,
            status_rx,
            auth_tx,
            auth_rx,
            mutation_error_tx,
            mutation_error_rx: Mutex::new(Some(mutation_error_rx)),
            reconnect_tx,
            reconnect_rx: Mutex::new(Some(reconnect_rx)),
            options,
            link: Arc::new(std::sync::Mutex::new(LinkStats::default())),
        }
    }

    /// Start the reactor: connect to InstantDB and begin processing messages.
    pub async fn start(&self) -> Result<()> {
        let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
        *self.shutdown_tx.lock().await = Some(shutdown_tx);

        // Take the outgoing rx — it can only be consumed once.
        let mut outgoing_rx = self
            .outgoing_rx
            .lock()
            .await
            .take()
            .expect("start() called more than once");
        let mut reconnect_rx = self
            .reconnect_rx
            .lock()
            .await
            .take()
            .expect("start() called more than once");

        let state = self.state.clone();
        let status_tx = self.status_tx.clone();
        let auth_tx = self.auth_tx.clone();
        let mutation_error_tx = self.mutation_error_tx.clone();
        let outgoing_tx = self.outgoing_tx.clone();
        let options = self.options.clone();
        let link = self.link.clone();
        tokio::spawn(async move {
            let mut backoff = Backoff::with(options.backoff_base, options.backoff_max);
            // Once a connection has failed, the status reads `Errored` until a
            // later one is authenticated: no `Connecting` or `Opened` between.
            let mut errored = false;
            loop {
                if !errored {
                    let _ = status_tx.send(ConnectionStatus::Connecting);
                }
                let config = {
                    let s = state.read().await;
                    s.config.clone()
                };

                let connect = tokio::time::timeout(
                    options.connect_timeout,
                    NativeTransport::connect_with_limit(&config.ws_uri, options.max_message_size),
                );
                let end = tokio::select! {
                    connected = connect => match connected {
                        Ok(Ok((transport, rx))) => {
                            if let Ok(mut l) = link.lock() {
                                l.connections += 1;
                            }
                            Self::run_session(
                                SessionCtx {
                                    state: &state,
                                    status_tx: &status_tx,
                                    auth_tx: &auth_tx,
                                    mutation_error_tx: &mutation_error_tx,
                                    outgoing_tx: &outgoing_tx,
                                    options: &options,
                                    link: &link,
                                },
                                &config,
                                transport,
                                rx,
                                &mut outgoing_rx,
                                &mut reconnect_rx,
                                &mut shutdown_rx,
                                &mut errored,
                            )
                            .await
                        }
                        Ok(Err(e)) => SessionEnd::Failed {
                            reason: format!("connect failed: {e}"),
                            stable: false,
                        },
                        Err(_) => SessionEnd::Failed {
                            reason: format!(
                                "connect timed out after {:?}",
                                options.connect_timeout
                            ),
                            stable: false,
                        },
                    },
                    _ = shutdown_rx.recv() => SessionEnd::Shutdown,
                };

                // What the end means for the status and for the next attempt.
                let delay = match end {
                    SessionEnd::Shutdown => {
                        let _ = status_tx.send(ConnectionStatus::Closed);
                        return;
                    }
                    SessionEnd::Forced => {
                        backoff.reset();
                        errored = false;
                        Duration::ZERO
                    }
                    SessionEnd::Closed { reason, stable } => {
                        if let Ok(mut l) = link.lock() {
                            l.last_error = Some(reason);
                            l.last_error_is_size_refusal = false;
                        }
                        if !errored {
                            let _ = status_tx.send(ConnectionStatus::Closed);
                        }
                        if stable {
                            backoff.reset();
                            Duration::ZERO
                        } else {
                            backoff.next_delay()
                        }
                    }
                    SessionEnd::Failed { reason, stable } => {
                        if let Ok(mut l) = link.lock() {
                            l.last_error = Some(reason.clone());
                            l.last_error_is_size_refusal = false;
                        }
                        errored = true;
                        let _ = status_tx.send(ConnectionStatus::Errored(reason));
                        if stable {
                            backoff.reset();
                            Duration::ZERO
                        } else {
                            backoff.next_delay()
                        }
                    }
                    SessionEnd::TooLarge { reason, .. } => {
                        if let Ok(mut l) = link.lock() {
                            l.last_error = Some(reason.clone());
                            l.last_error_is_size_refusal = true;
                        }
                        errored = true;
                        let _ = status_tx.send(ConnectionStatus::Errored(reason));
                        // However healthy the session was, the next one will
                        // be sent the same message: always wait, and longer
                        // each time, up to the backoff's cap.
                        backoff.next_delay()
                    }
                };

                if !delay.is_zero() {
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        // A forced reconnect cuts the wait short.
                        Some(()) = reconnect_rx.recv() => {}
                        _ = shutdown_rx.recv() => {
                            let _ = status_tx.send(ConnectionStatus::Closed);
                            return;
                        }
                    }
                }
            }
        });

        Ok(())
    }

    /// One connection, from the open socket to its end.
    ///
    /// Sends the init, asks again for everything the client holds (queries,
    /// rooms, unconfirmed writes, read streams), then reads and writes until
    /// the socket ends, goes silent, is refused, or the client asks to stop or
    /// reconnect. Says how it ended. Always clears per-session request and room
    /// ack waiters on exit so callers never stall behind a dead socket.
    #[allow(clippy::too_many_arguments)]
    async fn run_session(
        cx: SessionCtx<'_>,
        config: &ConnectionConfig,
        transport: NativeTransport,
        rx: mpsc::UnboundedReceiver<Incoming>,
        outgoing_rx: &mut mpsc::UnboundedReceiver<Outgoing>,
        reconnect_rx: &mut mpsc::UnboundedReceiver<()>,
        shutdown_rx: &mut mpsc::Receiver<()>,
        errored: &mut bool,
    ) -> SessionEnd {
        let end = Self::run_session_inner(
            &cx,
            config,
            transport,
            rx,
            outgoing_rx,
            reconnect_rx,
            shutdown_rx,
            errored,
        )
        .await;
        {
            let mut s = cx.state.write().await;
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();
        }
        end
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_session_inner(
        cx: &SessionCtx<'_>,
        config: &ConnectionConfig,
        transport: NativeTransport,
        mut rx: mpsc::UnboundedReceiver<Incoming>,
        outgoing_rx: &mut mpsc::UnboundedReceiver<Outgoing>,
        reconnect_rx: &mut mpsc::UnboundedReceiver<()>,
        shutdown_rx: &mut mpsc::Receiver<()>,
        errored: &mut bool,
    ) -> SessionEnd {
        if !*errored {
            let _ = cx.status_tx.send(ConnectionStatus::Opened);
        }

        // Open the session with ONLY `init`. Real Instant servers (`session.clj`)
        // dispatch `:init` and `:join-room`/`:add-query`/`:transact` onto
        // separate receive-q worker groups, so sending rooms, queries, or writes
        // before `init-ok` arrives races against authentication and fails.
        // Everything held (queries, rooms, unconfirmed writes, read streams) and
        // queued is flushed immediately once `init-ok` arrives below.
        //
        // Release `cx.state.write()` BEFORE network I/O so a stalled socket
        // never blocks state readers/writers.
        let init_id = {
            let mut s = cx.state.write().await;
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();

            let init_id = new_event_id();
            s.requests.insert(init_id.clone(), Request::Init);
            init_id
        };
        let send_init = tokio::time::timeout(
            cx.options.connect_timeout,
            transport.send_with_id(&init_id, config.init_message()),
        );
        let init_sent = tokio::select! {
            res = send_init => res,
            _ = shutdown_rx.recv() => {
                let _ = transport.close().await;
                return SessionEnd::Shutdown;
            }
            Some(()) = reconnect_rx.recv() => {
                let _ = transport.close().await;
                return SessionEnd::Forced;
            }
        };
        match init_sent {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let _ = transport.close().await;
                return SessionEnd::Failed {
                    reason: format!("could not send init: {e}"),
                    stable: false,
                };
            }
            Err(_) => {
                let _ = transport.close().await;
                return SessionEnd::Failed {
                    reason: format!(
                        "the server took nothing for {:?} after the socket opened",
                        cx.options.connect_timeout
                    ),
                    stable: false,
                };
            }
        }

        // Liveness: the socket just opened, which counts as a frame.
        let mut last_frame = Instant::now();
        if let Ok(mut l) = cx.link.lock() {
            l.last_frame_at = Some(last_frame);
        }
        let mut authenticated_at: Option<Instant> = None;
        // Explicit init deadline: a server/proxy that answers WebSocket Pings
        // while `:init` is wedged must still time out at `connect_timeout`.
        let init_deadline = tokio::time::Instant::now() + cx.options.connect_timeout;
        let stable = |since: Option<Instant>| {
            since.is_some_and(|t| t.elapsed() >= cx.options.backoff_reset_after)
        };
        let ping_interval = cx.options.ping_interval.max(Duration::from_millis(1));
        let mut ping = tokio::time::interval_at(
            tokio::time::Instant::now() + ping_interval,
            ping_interval,
        );
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // Message processing loop
        loop {
            let silence_deadline =
                tokio::time::Instant::from_std(last_frame + cx.options.silence_timeout);
            tokio::select! {
                incoming = rx.recv() => {
                    let incoming = match incoming {
                        Some(i) => i,
                        // The read task ended without saying why.
                        None => {
                            let _ = transport.close().await;
                            return SessionEnd::Closed {
                                reason: "the socket ended".to_string(),
                                stable: stable(authenticated_at),
                            };
                        }
                    };
                    last_frame = Instant::now();
                    if let Ok(mut l) = cx.link.lock() {
                        l.last_frame_at = Some(last_frame);
                    }
                    match incoming {
                        Incoming::Alive => {}
                        Incoming::UnparsedFrame { error, op, len, keys } => {
                            if let Ok(mut l) = cx.link.lock() {
                                l.counters.unparsed_frames += 1;
                            }
                            tracing::warn!(
                                error = %error,
                                op = ?op,
                                len = len,
                                keys = ?keys,
                                "instant-client: unparsed server frame"
                            );
                        }
                        Incoming::UnknownOp { op, len, keys } => {
                            if let Ok(mut l) = cx.link.lock() {
                                l.counters.unknown_ops += 1;
                            }
                            tracing::warn!(
                                op = %op,
                                len = len,
                                keys = ?keys,
                                "instant-client: unknown server op"
                            );
                        }
                        Incoming::Closed(reason) => {
                            let _ = transport.close().await;
                            let stable = stable(authenticated_at);
                            return match reason {
                                crate::connection::CloseReason::TooLarge { size, limit } => {
                                    if let Ok(mut l) = cx.link.lock() {
                                        l.counters.messages_over_limit += 1;
                                    }
                                    tracing::warn!(
                                        size = size,
                                        limit = limit,
                                        "instant-client: the server sent a message over the size limit; the socket ended"
                                    );
                                    SessionEnd::TooLarge {
                                        reason: reason.to_string(),
                                    }
                                }
                                crate::connection::CloseReason::Error(_) => SessionEnd::Failed {
                                    reason: reason.to_string(),
                                    stable,
                                },
                                _ => SessionEnd::Closed {
                                    reason: reason.to_string(),
                                    stable,
                                },
                            };
                        }
                        Incoming::Message(frame) => {
                            let handled = Self::handle_server_message(
                                cx,
                                &transport,
                                authenticated_at.is_some(),
                                frame,
                            )
                            .await;
                            match handled {
                                Handled::Continue => {}
                                Handled::InitOk => {
                                    // Snapshot everything held (queries, rooms with
                                    // latest presence, unconfirmed writes, read
                                    // streams) and non-state-backed queued frames
                                    // under `cx.state.write()`, then RELEASE the
                                    // lock BEFORE sending over the network so a
                                    // stalled socket never holds the state lock.
                                    let to_send: Vec<Outgoing> = {
                                        let mut s = cx.state.write().await;
                                        let s = &mut *s;

                                        let mut queued: Vec<Outgoing> = Vec::new();
                                        while let Ok(out) = outgoing_rx.try_recv() {
                                            if resent_from_state(&out.msg) {
                                                // Clean up any pre-init-ok request entry
                                                // (e.g. AddQuery) for the discarded frame.
                                                s.requests.remove(&out.id);
                                                continue;
                                            }
                                            if let ClientMessage::SetPresence {
                                                room_type,
                                                room_id,
                                                ..
                                            } = &out.msg
                                            {
                                                if s.rooms.contains_key(&format!(
                                                    "{room_type}:{room_id}"
                                                )) {
                                                    continue;
                                                }
                                            }
                                            queued.push(out);
                                        }
                                        // Remove any stale AddQuery entries before registering
                                        // fresh ids for the resumed session.
                                        s.requests.retain(|_, r| !matches!(r, Request::AddQuery(_)));

                                        let mut frames: Vec<Outgoing> = Vec::new();
                                        for (hash, sub) in s.queries.iter_mut() {
                                            sub.resubscribe_in_flight = false;
                                            sub.resubscribe_attempts = 0;
                                            sub.last_resubscribe_at = None;
                                            let id = new_event_id();
                                            s.requests
                                                .insert(id.clone(), Request::AddQuery(hash.clone()));
                                            frames.push(Outgoing {
                                                id,
                                                msg: ClientMessage::AddQuery {
                                                    q: sub.query.clone(),
                                                    return_type: None,
                                                },
                                            });
                                        }
                                        for room in s.rooms.values() {
                                            frames.push(Outgoing {
                                                id: new_event_id(),
                                                msg: ClientMessage::JoinRoom {
                                                    room_type: room.room_type.clone(),
                                                    room_id: room.room_id.clone(),
                                                    data: room.latest_presence.clone(),
                                                },
                                            });
                                        }
                                        for mutation in &s.pending_mutations {
                                            if mutation.tx_id.is_none() {
                                                frames.push(Outgoing {
                                                    id: mutation.client_event_id.clone(),
                                                    msg: ClientMessage::Transact {
                                                        tx_steps: mutation.tx_steps_json.clone(),
                                                    },
                                                });
                                            }
                                        }
                                        for key in s.stream_subs.keys() {
                                            frames.push(Outgoing {
                                                id: new_event_id(),
                                                msg: ClientMessage::SubscribeStream {
                                                    stream_id: Some(key.clone()),
                                                    client_id: None,
                                                    offset: None,
                                                },
                                            });
                                        }
                                        frames.extend(queued);
                                        frames
                                    };

                                    let send_resume = tokio::time::timeout(
                                        cx.options.connect_timeout,
                                        async {
                                            for out in to_send {
                                                transport
                                                    .send_with_id(&out.id, out.msg)
                                                    .await
                                                    .map_err(|e| {
                                                        format!("could not send resume frame: {e}")
                                                    })?;
                                            }
                                            Ok::<(), String>(())
                                        },
                                    );
                                    let resumed = tokio::select! {
                                        res = send_resume => res,
                                        _ = shutdown_rx.recv() => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Shutdown;
                                        }
                                        Some(()) = reconnect_rx.recv() => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Forced;
                                        }
                                    };
                                    match resumed {
                                        Ok(Ok(())) => {
                                            authenticated_at = Some(Instant::now());
                                            *errored = false;
                                            if let Ok(mut l) = cx.link.lock() {
                                                // A message over the size
                                                // limit is on its way again:
                                                // that error stays.
                                                if !l.last_error_is_size_refusal {
                                                    l.last_error = None;
                                                }
                                            }
                                            let _ = cx
                                                .status_tx
                                                .send(ConnectionStatus::Authenticated);
                                        }
                                        Ok(Err(reason)) => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Failed {
                                                reason,
                                                stable: false,
                                            };
                                        }
                                        Err(_) => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Failed {
                                                reason: format!(
                                                    "session resume did not finish in {:?}",
                                                    cx.options.connect_timeout
                                                ),
                                                stable: false,
                                            };
                                        }
                                    }
                                }
                                Handled::InitRefused(message) => {
                                    let _ = transport.close().await;
                                    return SessionEnd::Failed {
                                        reason: format!("init refused: {message}"),
                                        stable: false,
                                    };
                                }
                            }
                        }
                    }
                }
                Some(out) = outgoing_rx.recv(), if authenticated_at.is_some() => {
                    // A peer that stops reading must not stall this loop past
                    // the silence timeout: the send has the same limit.
                    let sent = tokio::time::timeout(
                        cx.options.silence_timeout,
                        transport.send_with_id(&out.id, out.msg),
                    )
                    .await;
                    let failure = match sent {
                        Ok(Ok(())) => None,
                        Ok(Err(e)) => Some(format!("could not send: {e}")),
                        Err(_) => Some(format!(
                            "a send did not finish in {:?}",
                            cx.options.silence_timeout
                        )),
                    };
                    if let Some(reason) = failure {
                        let _ = transport.close().await;
                        return SessionEnd::Failed {
                            reason,
                            stable: stable(authenticated_at),
                        };
                    }
                }
                Some(()) = reconnect_rx.recv() => {
                    let _ = transport.close().await;
                    return SessionEnd::Forced;
                }
                _ = shutdown_rx.recv() => {
                    let _ = transport.close().await;
                    return SessionEnd::Shutdown;
                }
                _ = ping.tick() => {
                    // A session that has stayed healthy has outlived an
                    // earlier message over the size limit: the error is old.
                    if stable(authenticated_at) {
                        if let Ok(mut l) = cx.link.lock() {
                            if l.last_error_is_size_refusal {
                                l.last_error_is_size_refusal = false;
                                l.last_error = None;
                            }
                        }
                    }
                    // Bound ping sends so a peer with a full TCP receive window
                    // cannot hang the session loop; treat failure/timeout as dead.
                    let ping_timeout = cx.options.silence_timeout.max(Duration::from_millis(1));
                    let pinged = tokio::time::timeout(ping_timeout, transport.ping()).await;
                    let failure = match pinged {
                        Ok(Ok(())) => None,
                        Ok(Err(e)) => Some(format!("could not send ping: {e}")),
                        Err(_) => Some(format!("ping did not finish in {ping_timeout:?}")),
                    };
                    if let Some(reason) = failure {
                        let _ = transport.close().await;
                        return SessionEnd::Failed {
                            reason,
                            stable: stable(authenticated_at),
                        };
                    }
                }
                _ = tokio::time::sleep_until(init_deadline), if authenticated_at.is_none() => {
                    let _ = transport.close().await;
                    return SessionEnd::Failed {
                        reason: format!(
                            "no init-ok from the server for {:?}",
                            cx.options.connect_timeout
                        ),
                        stable: false,
                    };
                }
                _ = tokio::time::sleep_until(silence_deadline) => {
                    let _ = transport.close().await;
                    return SessionEnd::Failed {
                        reason: format!(
                            "no frame from the server for {:?}",
                            cx.options.silence_timeout
                        ),
                        stable: stable(authenticated_at),
                    };
                }
            }
        }
    }

    /// Stop the reactor and close the connection.
    ///
    /// Leaves every active room first and waits up to
    /// [`ClientOptions::leave_timeout`] for the server's `leave-room-ok` before
    /// closing the socket, preventing instant-close ghost members.
    /// Also drains active queries, pending transactions, and pending write
    /// streams so downstream `QueryStream`s end cleanly and waiters fail
    /// immediately with [`ClientError::ConnectionClosed`].
    pub async fn stop(&self) {
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;

        let mut leave_waiters: Vec<(String, tokio::sync::oneshot::Receiver<bool>)> = Vec::new();
        {
            let mut s = self.state.write().await;
            let rooms: Vec<RoomState> = s.rooms.drain().map(|(_, r)| r).collect();
            for room in rooms {
                if is_live {
                    let id = new_event_id();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    s.pending_leaves.push(PendingRoomAck {
                        event_id: id.clone(),
                        room_id: room.room_id.clone(),
                        tx,
                    });
                    leave_waiters.push((id.clone(), rx));
                    let _ = self.outgoing_tx.send(Outgoing {
                        id,
                        msg: ClientMessage::LeaveRoom {
                            room_type: room.room_type,
                            room_id: room.room_id,
                        },
                    });
                }
            }
        }

        if is_live && !leave_waiters.is_empty() {
            let deadline = tokio::time::Instant::now() + self.options.leave_timeout;
            for (event_id, rx) in leave_waiters {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() || tokio::time::timeout(remaining, rx).await.is_err() {
                    let mut s = self.state.write().await;
                    s.pending_leaves.retain(|p| p.event_id != event_id);
                }
            }
        }

        let mut status_rx = self.status_rx.clone();
        let sent_shutdown = {
            let mut guard = self.shutdown_tx.lock().await;
            if let Some(tx) = guard.take() {
                tx.send(()).await.is_ok()
            } else {
                false
            }
        };
        if sent_shutdown {
            // Wait briefly for the connection loop to send its Close frame and
            // settle to Closed so callers don't race the socket teardown.
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
                while *status_rx.borrow() != ConnectionStatus::Closed {
                    if status_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }

        // End active QueryStreams and immediately fail any pending transactions
        // or write streams instead of leaving callers waiting for timeouts.
        {
            let mut s = self.state.write().await;
            s.queries.clear();
            for (_, pending) in s.pending_txs.drain() {
                let _ = pending
                    .result_sender
                    .send(Err(ClientError::ConnectionClosed));
            }
            s.pending_streams.clear();
            s.stream_subs.clear();
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();
        }
    }

    /// Subscribe to a query. Returns a watch receiver that updates when results change.
    ///
    /// If this is a new query, an `add-query` message is sent to the server so it
    /// begins streaming results for this query.
    pub async fn subscribe(&self, query: Value) -> watch::Receiver<QueryState> {
        let hash = ReactorState::query_hash(&query);
        let mut s = self.state.write().await;

        if let Some(sub) = s.queries.get_mut(&hash) {
            sub.ref_count += 1;
            // A later subscriber to the same query gets what it already
            // holds (its rows, or its error) at once, not only the next change.
            let mut rx = sub.result.subscribe();
            if *rx.borrow() != QueryState::Loading {
                rx.mark_changed();
            }
            return rx;
        }

        let (tx, rx) = watch::channel(QueryState::Loading);
        s.queries.insert(hash.clone(), QuerySub::new(query.clone(), tx));

        // Tell the server we want results for this query. Queued under the
        // state lock (see `run_session`), with an id so its answer, or its
        // refusal, comes back to this query.
        let id = new_event_id();
        s.requests.insert(id.clone(), Request::AddQuery(hash));
        let _ = self.outgoing_tx.send(Outgoing {
            id,
            msg: ClientMessage::AddQuery {
                q: query,
                return_type: None,
            },
        });

        rx
    }

    /// Unsubscribe from a query.
    ///
    /// Decrements the query's reference count and removes it (sending
    /// `remove-query`) only when the last subscriber leaves.
    pub async fn unsubscribe(&self, query: &Value) {
        let hash = ReactorState::query_hash(query);
        let mut s = self.state.write().await;
        let remove = match s.queries.get_mut(&hash) {
            Some(sub) => {
                sub.ref_count = sub.ref_count.saturating_sub(1);
                sub.ref_count == 0
            }
            None => false,
        };
        if remove {
            s.queries.remove(&hash);
            s.requests
                .retain(|_, r| !matches!(r, Request::AddQuery(h) if h == &hash));
            self.enqueue(ClientMessage::RemoveQuery { q: query.clone() });
        }
    }

    /// Queue a message for the server with a new `client-event-id`.
    fn enqueue(&self, msg: ClientMessage) {
        let _ = self.outgoing_tx.send(Outgoing {
            id: new_event_id(),
            msg,
        });
    }

    /// Get a clone of the current attrs store, if the server has sent InitOk.
    pub async fn attrs_store(&self) -> Option<AttrsStore> {
        self.state.read().await.attrs_store.clone()
    }

    /// Wait until the session is authenticated (attrs catalog loaded AND resume
    /// finished) or `timeout`.
    ///
    /// `transact_chunks` needs this catalog. Call after `start()` instead of
    /// sleeping a guessed number of milliseconds.
    pub async fn wait_for_attrs(&self, timeout: std::time::Duration) -> Result<AttrsStore> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut status_rx = self.status_rx.clone();
        loop {
            if *status_rx.borrow_and_update() == ConnectionStatus::Authenticated {
                if let Some(attrs) = self.attrs_store().await {
                    return Ok(attrs);
                }
            }
            // A refused init is an answer: say so now, in the server's words.
            if let Some(reason) = self.state.read().await.init_refused.clone() {
                return Err(ClientError::AuthFailed(reason));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(ClientError::AttrsNotReady);
            }
            let wait = (deadline - now).min(std::time::Duration::from_millis(25));
            let _ = tokio::time::timeout(wait, status_rx.changed()).await;
        }
    }

    /// Send pre-transformed tx steps (low-level `add-triple`, `retract-triple`,
    /// etc.) directly to the server. Applies optimistically to the local store
    /// before server confirmation, then updates all query subscribers.
    ///
    /// Use [`transact_chunks`](Self::transact_chunks) for high-level ops
    /// (`update`, `create`, `delete`, `link`, `unlink`).
    pub async fn transact(&self, tx_steps: Value) -> Result<Option<i64>> {
        struct TxCancelGuard {
            state: Arc<RwLock<ReactorState>>,
            handle: Option<tokio::runtime::Handle>,
            event_id: u64,
            active: bool,
        }

        impl Drop for TxCancelGuard {
            fn drop(&mut self) {
                if !self.active {
                    return;
                }
                if let Ok(mut s) = self.state.try_write() {
                    s.pending_txs.remove(&self.event_id);
                    let before = s.pending_mutations.len();
                    s.pending_mutations
                        .retain(|m| !(m.event_id == self.event_id && m.tx_id.is_none()));
                    if s.pending_mutations.len() != before {
                        Reactor::recompute_queries_with_optimistic(&mut s);
                    }
                } else {
                    let handle = self
                        .handle
                        .clone()
                        .or_else(|| tokio::runtime::Handle::try_current().ok());
                    if let Some(handle) = handle {
                        let state = self.state.clone();
                        let event_id = self.event_id;
                        handle.spawn(async move {
                            let mut s = state.write().await;
                            s.pending_txs.remove(&event_id);
                            let before = s.pending_mutations.len();
                            s.pending_mutations
                                .retain(|m| !(m.event_id == event_id && m.tx_id.is_none()));
                            if s.pending_mutations.len() != before {
                                Reactor::recompute_queries_with_optimistic(&mut s);
                            }
                        });
                    }
                }
            }
        }

        let (result_tx, result_rx) = tokio::sync::oneshot::channel();

        // Convert JSON tx steps to core Value for optimistic application.
        let core_steps: Vec<Vec<instant_core::value::Value>> = tx_steps
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|step| {
                        step.as_array()
                            .map(|s| s.iter().map(|v| json_to_core_value(v.clone())).collect())
                    })
                    .collect()
            })
            .unwrap_or_default();

        let event_id = {
            let mut s = self.state.write().await;
            let event_id = s.next_event_id;
            s.next_event_id += 1;
            let client_event_id = new_event_id();

            // Store the pending mutation for optimistic application.
            s.pending_mutations.push(PendingMutation {
                event_id,
                client_event_id: client_event_id.clone(),
                tx_steps: core_steps,
                tx_steps_json: tx_steps.clone(),
                tx_id: None,
                confirmed_at: None,
                order: event_id,
            });

            s.pending_txs.insert(
                event_id,
                PendingTx {
                    result_sender: result_tx,
                },
            );

            // Re-evaluate all queries with optimistic updates applied.
            Self::recompute_queries_with_optimistic(&mut s);

            // Send the transact message to the server via the outgoing
            // channel, under the state lock (see `run_session`).
            let _ = self.outgoing_tx.send(Outgoing {
                id: client_event_id,
                msg: ClientMessage::Transact { tx_steps },
            });
            event_id
        };

        let mut cancel_guard = TxCancelGuard {
            state: self.state.clone(),
            handle: tokio::runtime::Handle::try_current().ok(),
            event_id,
            active: true,
        };

        // Wait for server confirmation with a 30s timeout.
        // The JS SDK uses 6s per inflight mutation; we use a fixed 30s
        // which is generous enough for batched operations.
        match tokio::time::timeout(std::time::Duration::from_secs(30), result_rx).await {
            Ok(Ok(result)) => {
                cancel_guard.active = false;
                result
            }
            Ok(Err(_)) => {
                let mut s = self.state.write().await;
                s.pending_txs.remove(&event_id);
                let before = s.pending_mutations.len();
                s.pending_mutations
                    .retain(|m| !(m.event_id == event_id && m.tx_id.is_none()));
                if s.pending_mutations.len() != before {
                    Self::recompute_queries_with_optimistic(&mut s);
                }
                cancel_guard.active = false;
                Err(ClientError::ConnectionClosed)
            }
            Err(_) => {
                // The caller is told it timed out, so the write must not be
                // sent again by a later reconnect. As the JS client does: an
                // unconfirmed write that timed out is dropped.
                let mut s = self.state.write().await;
                s.pending_txs.remove(&event_id);
                let before = s.pending_mutations.len();
                s.pending_mutations
                    .retain(|m| !(m.event_id == event_id && m.tx_id.is_none()));
                if s.pending_mutations.len() != before {
                    Self::recompute_queries_with_optimistic(&mut s);
                }
                cancel_guard.active = false;
                Err(ClientError::Timeout(
                    "transaction timed out after 30s".into(),
                ))
            }
        }
    }

    /// Transform high-level transaction chunks (`update`, `create`, `delete`,
    /// `link`, `unlink`) into low-level tx steps and send them to the server.
    ///
    /// Applies optimistically to the local store before server confirmation.
    /// Returns `Err(AttrsNotReady)` if the server hasn't sent InitOk yet
    /// (the attrs catalog is required for the transform).
    pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
        let attrs_store = self.attrs_store().await.ok_or(ClientError::AttrsNotReady)?;

        let ctx = TransformCtx {
            attrs_store: &attrs_store,
            schema: None,
            stores: None,
        };

        let steps = instaml::transform(&ctx, chunks);

        // Auto-schema mints identity attrs (`todos.id`) on first write.
        // Keep those UUIDs in the local catalog so the next transact does
        // not mint a second `id` attr (server: "`id` already exists on …").
        {
            let mut s = self.state.write().await;
            if let Some(ref mut store) = s.attrs_store {
                absorb_add_attr_steps(store, &steps);
            }
        }

        // Convert Vec<Vec<instant_core::value::Value>> → serde_json::Value
        let json_steps: Vec<Value> = steps
            .into_iter()
            .map(|step| Value::Array(step.into_iter().map(|v| core_value_to_json(&v)).collect()))
            .collect();

        self.transact(Value::Array(json_steps)).await
    }

    /// JS `changeCurrentUser`: swap refresh token and reconnect the same reactor.
    pub async fn change_current_user(&self, refresh_token: Option<String>) {
        {
            let mut s = self.state.write().await;
            s.config.refresh_token = refresh_token;
            if s.config.refresh_token.is_some() {
                s.config.admin_token = None;
            }
            s.user = None;
            s.session_id = None;
            s.attrs_store = None;
            s.init_refused = None;
        }
        let _ = self.auth_tx.send(None);
        let _ = self.reconnect_tx.send(());
    }

    /// Join a room and subscribe to presence updates.
    pub async fn join_room(
        &self,
        room_type: &str,
        room_id: &str,
    ) -> watch::Receiver<Option<Value>> {
        self.join_room_with_presence(room_type, room_id, None)
            .await
    }

    /// Join a room with JS-compatible initial presence (`joinRoom(type, id, data)`).
    pub async fn join_room_with_presence(
        &self,
        room_type: &str,
        room_id: &str,
        initial_presence: Option<Value>,
    ) -> watch::Receiver<Option<Value>> {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;

        if let Some(room) = s.rooms.get_mut(&key) {
            if initial_presence.is_some() && room.latest_presence.is_none() {
                room.latest_presence = initial_presence.clone();
            }
            let mut rx = room.presence_sender.subscribe();
            if rx.borrow().is_some() {
                rx.mark_changed();
            }
            return rx;
        }

        let (tx, rx) = watch::channel(None);
        s.rooms.insert(
            key,
            RoomState {
                room_type: room_type.to_string(),
                room_id: room_id.to_string(),
                presence: None,
                presence_sender: tx,
                topic_senders: HashMap::new(),
                latest_presence: initial_presence.clone(),
            },
        );

        self.enqueue(ClientMessage::JoinRoom {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            data: initial_presence,
        });

        rx
    }

    /// Leave a room and wait (up to [`ClientOptions::leave_timeout`]) for the
    /// server's `leave-room-ok` when the session is authenticated so an
    /// immediate subsequent `close()` does not cancel the leave on the server.
    pub async fn leave_room(&self, room_type: &str, room_id: &str) {
        let key = format!("{}:{}", room_type, room_id);
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;
        let id = new_event_id();
        let waiter = {
            let mut s = self.state.write().await;
            s.rooms.remove(&key);
            if is_live {
                let (tx, rx) = tokio::sync::oneshot::channel();
                s.pending_leaves.push(PendingRoomAck {
                    event_id: id.clone(),
                    room_id: room_id.to_string(),
                    tx,
                });
                let _ = self.outgoing_tx.send(Outgoing {
                    id: id.clone(),
                    msg: ClientMessage::LeaveRoom {
                        room_type: room_type.to_string(),
                        room_id: room_id.to_string(),
                    },
                });
                Some(rx)
            } else {
                None
            }
        };

        if let Some(rx) = waiter {
            if tokio::time::timeout(self.options.leave_timeout, rx)
                .await
                .is_err()
            {
                let mut s = self.state.write().await;
                s.pending_leaves.retain(|p| p.event_id != id);
            }
        }
    }

    /// Subscribe to a topic within a room.
    pub async fn subscribe_topic(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
    ) -> mpsc::UnboundedReceiver<Value> {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;
        let existed = s.rooms.contains_key(&key);

        let room = s.rooms.entry(key).or_insert_with(|| RoomState {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            presence: None,
            presence_sender: watch::channel(None).0,
            topic_senders: HashMap::new(),
            latest_presence: None,
        });

        let (tx, rx) = mpsc::unbounded_channel();
        room.topic_senders.insert(topic.to_string(), tx);

        if !existed {
            self.enqueue(ClientMessage::JoinRoom {
                room_type: room_type.to_string(),
                room_id: room_id.to_string(),
                data: None,
            });
        }

        rx
    }

    /// Set this client's presence data in a room.
    ///
    /// Records `data` as the room's latest presence so a later reconnect
    /// rejoins with it instead of the room's initial presence.
    pub async fn set_presence(&self, room_type: &str, room_id: &str, data: Value) {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;
        if let Some(room) = s.rooms.get_mut(&key) {
            room.latest_presence = Some(data.clone());
        }
        self.enqueue(ClientMessage::SetPresence {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            data,
        });
    }

    /// Set this client's presence data in a room and wait (up to `timeout`)
    /// for `set-presence-ok`. Returns `true` when acknowledged.
    pub async fn set_presence_confirmed(
        &self,
        room_type: &str,
        room_id: &str,
        data: Value,
        timeout: std::time::Duration,
    ) -> bool {
        let key = format!("{}:{}", room_type, room_id);
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;
        let id = new_event_id();
        let waiter = {
            let mut s = self.state.write().await;
            if let Some(room) = s.rooms.get_mut(&key) {
                room.latest_presence = Some(data.clone());
            }
            if is_live {
                let (tx, rx) = tokio::sync::oneshot::channel();
                s.pending_presence_acks.push(PendingRoomAck {
                    event_id: id.clone(),
                    room_id: room_id.to_string(),
                    tx,
                });
                let _ = self.outgoing_tx.send(Outgoing {
                    id: id.clone(),
                    msg: ClientMessage::SetPresence {
                        room_type: room_type.to_string(),
                        room_id: room_id.to_string(),
                        data,
                    },
                });
                Some(rx)
            } else {
                None
            }
        };

        let Some(rx) = waiter else {
            return false;
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(true)) => true,
            _ => {
                let mut s = self.state.write().await;
                s.pending_presence_acks.retain(|p| p.event_id != id);
                false
            }
        }
    }

    /// Broadcast a message to all peers on a topic within a room.
    pub async fn broadcast(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
        data: Value,
    ) -> Result<()> {
        self.outgoing_tx
            .send(Outgoing {
                id: new_event_id(),
                msg: ClientMessage::ClientBroadcast {
                    room_type: room_type.to_string(),
                    room_id: room_id.to_string(),
                    topic: topic.to_string(),
                    data,
                },
            })
            .map_err(|_| ClientError::Other("failed to send broadcast message".to_string()))
    }

    /// Get the current session ID.
    pub async fn session_id(&self) -> Option<String> {
        self.state.read().await.session_id.clone()
    }

    /// Get the current authenticated user.
    pub async fn user(&self) -> Option<Value> {
        self.state.read().await.user.clone()
    }

    /// Subscribe to connection status changes.
    pub fn subscribe_connection_status(&self) -> watch::Receiver<ConnectionStatus> {
        self.status_rx.clone()
    }

    /// Get the current connection status.
    pub fn connection_status(&self) -> ConnectionStatus {
        self.status_rx.borrow().clone()
    }

    /// What the socket and each query have done lately.
    ///
    /// A daemon reads this to say whether it is really online: the status, the
    /// age of the last frame, how many sockets it has opened, why the last one
    /// ended, and when each query last got a result from the server.
    pub async fn liveness(&self) -> Liveness {
        let (last_frame_age, connections, last_error, counters) = match self.link.lock() {
            Ok(l) => (
                l.last_frame_at.map(|t| t.elapsed()),
                l.connections,
                l.last_error.clone(),
                l.counters,
            ),
            Err(_) => (
                None,
                0,
                Some("liveness lock poisoned".to_string()),
                Counters::default(),
            ),
        };
        let s = self.state.read().await;
        let mut queries: Vec<QueryLiveness> = s
            .queries
            .values()
            .map(|sub| QueryLiveness {
                query: sub.query.clone(),
                last_refresh_age: sub.last_refresh_at.map(|t| t.elapsed()),
                refreshes: sub.refreshes,
            })
            .collect();
        queries.sort_by_key(|q| q.query.to_string());
        let pending_writes = s.pending_mutations.len();
        Liveness {
            status: self.connection_status(),
            last_frame_age,
            connections,
            last_error,
            queries,
            counters,
            pending_writes,
        }
    }

    /// Subscribe to auth state changes.
    pub fn subscribe_auth(&self) -> watch::Receiver<Option<Value>> {
        self.auth_rx.clone()
    }

    /// Subscribe to mutation errors.
    pub async fn subscribe_mutation_errors(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<MutationError>> {
        self.mutation_error_rx.lock().await.take()
    }

    /// Get a stable device-local ID for the given name.
    /// Returns the same ID for the same name within a session.
    pub async fn get_local_id(&self, name: &str) -> String {
        let mut s = self.state.write().await;
        if let Some(id) = s.local_ids.get(name) {
            return id.clone();
        }
        let id = instant_core::utils::id::uuid_v4();
        s.local_ids.insert(name.to_string(), id.clone());
        id
    }

    /// Get a snapshot of presence data for a room.
    pub async fn get_presence(&self, room_type: &str, room_id: &str) -> Option<Value> {
        let key = format!("{}:{}", room_type, room_id);
        let s = self.state.read().await;
        s.rooms.get(&key).and_then(|r| r.presence.clone())
    }

    /// Start a write stream. Returns the server-assigned stream ID.
    pub async fn start_write_stream(
        &self,
        client_id: &str,
        rule_params: Option<Value>,
    ) -> Result<String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut s = self.state.write().await;
            s.pending_streams.insert(client_id.to_string(), tx);
        }

        self.enqueue(ClientMessage::StartStream {
            client_id: client_id.to_string(),
            reconnect_token: None,
            rule_params,
        });

        rx.await.map_err(|_| ClientError::ConnectionClosed)
    }

    /// Append chunks to a write stream.
    pub async fn append_stream(
        &self,
        stream_id: &str,
        chunks: Vec<String>,
        offset: u64,
        done: bool,
    ) {
        self.enqueue(ClientMessage::AppendStream {
            stream_id: stream_id.to_string(),
            chunks,
            offset,
            done: if done { Some(true) } else { None },
        });
    }

    /// Subscribe to a read stream. Returns a receiver for stream events.
    pub async fn subscribe_stream(
        &self,
        stream_id: Option<&str>,
        client_id: Option<&str>,
        offset: Option<u64>,
    ) -> mpsc::UnboundedReceiver<StreamEvent> {
        let (tx, rx) = mpsc::unbounded_channel();

        let sub_key = stream_id.or(client_id).unwrap_or("unknown").to_string();

        {
            let mut s = self.state.write().await;
            s.stream_subs.insert(sub_key, tx);
        }

        self.enqueue(ClientMessage::SubscribeStream {
            stream_id: stream_id.map(|s| s.to_string()),
            client_id: client_id.map(|s| s.to_string()),
            offset,
        });

        rx
    }

    // -----------------------------------------------------------------------
    // Optimistic update helpers
    // -----------------------------------------------------------------------

    /// Re-evaluate every query against its own store with the pending
    /// mutations applied on top. Called after a local mutation is added or
    /// removed, which can change any query's optimistic result.
    fn recompute_queries_with_optimistic(s: &mut ReactorState) {
        let hashes: Vec<String> = s.queries.keys().cloned().collect();
        Self::recompute_queries(s, &hashes);
    }

    /// Re-evaluate the named queries, each against its own store with the
    /// pending mutations applied on top. A server result for one query
    /// recomputes that query and no other.
    ///
    /// What this costs follows what is pending, not what is held:
    /// - a query with no write pending reads the server's store where it is;
    /// - a query with writes pending gets one working copy of its store,
    ///   however many writes there are;
    /// - the attribute catalog is shared, and copied only for a query whose
    ///   pending writes add or change an attribute.
    fn recompute_queries(s: &mut ReactorState, hashes: &[String]) {
        let ReactorState {
            attrs_store,
            queries,
            pending_mutations,
            ..
        } = s;
        let Some(attrs_store) = attrs_store.as_mut() else {
            return;
        };
        for hash in hashes {
            let Some(sub) = queries.get(hash) else { continue };
            let Some(server_store) = sub.server_store.as_ref() else { continue };

            // The writes this query's result does not hold yet. One already
            // in the server's snapshot (`tx_id <= processed_tx_id`) is
            // skipped, matching Instant's Reactor.js, so a confirmed write
            // never overwrites newer server data.
            let pending: Vec<&PendingMutation> = pending_mutations
                .iter()
                .filter(|mutation| {
                    !matches!(
                        (mutation.tx_id, sub.processed_tx_id),
                        (Some(tx), Some(p)) if tx <= p
                    )
                })
                .collect();

            let core_query = json_to_core_value(sub.query.clone());
            let result = if pending.is_empty() {
                instaql::query_with(server_store, attrs_store, None, &core_query)
            } else {
                let mut optimistic_store = server_store.working_copy();
                let changes_attrs = pending.iter().any(|m| {
                    m.tx_steps
                        .iter()
                        .any(|step| store::step_changes_attrs(step))
                });
                if changes_attrs {
                    let mut optimistic_attrs = attrs_store.clone();
                    for mutation in &pending {
                        store::transact_in_place(
                            &mut optimistic_store,
                            &mut optimistic_attrs,
                            &mutation.tx_steps,
                        );
                    }
                    instaql::query_with(&optimistic_store, &mut optimistic_attrs, None, &core_query)
                } else {
                    for mutation in &pending {
                        store::transact_in_place(
                            &mut optimistic_store,
                            attrs_store,
                            &mutation.tx_steps,
                        );
                    }
                    instaql::query_with(&optimistic_store, attrs_store, None, &core_query)
                }
            };
            sub.publish(core_value_to_json(&result.data));
        }
    }

    /// Rewrite pending mutations to use canonical server attr IDs.
    /// Removes add-attr steps for attrs that already exist on the server.
    /// Remaps attr IDs in add-triple/retract-triple steps.
    fn rewrite_pending_mutations(
        mutations: &mut Vec<PendingMutation>,
        server_attrs: &mut AttrsStore,
    ) {
        use instant_core::value::Value as CoreValue;

        for mutation in mutations.iter_mut() {
            // Build a mapping from optimistic attr IDs to server attr IDs.
            let mut id_mapping: HashMap<String, String> = HashMap::new();
            let mut steps_to_keep = Vec::new();

            for step in &mutation.tx_steps {
                let action = match step.first().and_then(|v| v.as_str()) {
                    Some(a) => a,
                    None => {
                        steps_to_keep.push(step.clone());
                        continue;
                    }
                };

                if action == "add-attr" {
                    // Check if this attr already exists on the server.
                    // If so, skip it and record the ID mapping.
                    if let Some(attr_obj) = step.get(1).and_then(|v| v.as_object()) {
                        let opt_id = attr_obj.get("id").and_then(|v| v.as_str());
                        let fwd = attr_obj.get("forward-identity").and_then(|v| v.as_array());

                        if let (Some(optimistic_id), Some(fwd_arr)) = (opt_id, fwd) {
                            let etype = fwd_arr.get(1).and_then(|v| v.as_str()).unwrap_or("");
                            let label = fwd_arr.get(2).and_then(|v| v.as_str()).unwrap_or("");

                            if let Some(server_attr) =
                                server_attrs.get_attr_by_fwd_ident(etype, label)
                            {
                                // Server already has this attr — map the ID.
                                id_mapping
                                    .insert(optimistic_id.to_string(), server_attr.id.clone());
                                continue; // Skip the add-attr step.
                            }
                        }
                    }
                    steps_to_keep.push(step.clone());
                } else {
                    steps_to_keep.push(step.clone());
                }
            }

            // Apply ID mappings to remaining steps.
            if !id_mapping.is_empty() {
                for step in &mut steps_to_keep {
                    // step[2] is typically the attr_id in add-triple/retract-triple.
                    if step.len() >= 3 {
                        if let Some(attr_id_str) = step[2].as_str() {
                            if let Some(server_id) = id_mapping.get(attr_id_str) {
                                step[2] = CoreValue::String(server_id.clone());
                            }
                        }
                    }
                }
            }

            mutation.tx_steps = steps_to_keep;

            // Also rewrite the JSON version for re-sending on reconnect.
            let json_steps: Vec<Value> = mutation
                .tx_steps
                .iter()
                .map(|step| Value::Array(step.iter().map(|v| core_value_to_json(v)).collect()))
                .collect();
            mutation.tx_steps_json = Value::Array(json_steps);
        }
    }

    /// Remove confirmed writes the client no longer needs to hold. Returns
    /// `true` if any was removed.
    ///
    /// Two rules, both the TypeScript client's (`Reactor.js`):
    /// 1. A confirmed write that every query's result has passed is done
    ///    (`_cleanupPendingMutationsQueries`).
    /// 2. A write confirmed longer ago than `confirmed_write_keep` is taken
    ///    not to affect the queries that still have not passed it, once at
    ///    least `confirmed_write_threshold` writes are held
    ///    (`_cleanupPendingMutationsTimeout`). Without this, a client whose
    ///    writes its own queries do not select would hold every write it
    ///    ever made, since no refresh comes to move those queries on.
    ///
    /// A write the server has not confirmed is never removed here.
    fn cleanup_confirmed_mutations(s: &mut ReactorState) -> bool {
        if s.pending_mutations.is_empty() {
            return false;
        }
        let before = s.pending_mutations.len();

        // With no query subscribed there is nothing to show a write on: a
        // confirmed one is done. (A client that only writes would otherwise
        // keep every write it ever made.)
        if s.queries.is_empty() {
            s.pending_mutations.retain(|m| m.tx_id.is_none());
            return s.pending_mutations.len() != before;
        }

        // Rule 1: the minimum processedTxId across all queries.
        let min_processed = s
            .queries
            .values()
            .filter_map(|sub| sub.processed_tx_id)
            .min();

        if let Some(min_tx_id) = min_processed {
            s.pending_mutations.retain(|m| {
                // Keep mutations that haven't been confirmed yet,
                // or whose tx_id is above the min processed.
                match m.tx_id {
                    Some(tx_id) => tx_id > min_tx_id,
                    None => true, // Unconfirmed — keep.
                }
            });
        }

        // Rule 2: confirmed longer ago than the keep time.
        if s.pending_mutations.len() >= s.confirmed_write_threshold {
            let now = s.clock.now();
            let keep = s.confirmed_write_keep;
            s.pending_mutations.retain(|m| match m.confirmed_at {
                Some(at) => now.saturating_duration_since(at) <= keep,
                None => true, // Unconfirmed — keep.
            });
        }
        s.pending_mutations.len() != before
    }

    // -----------------------------------------------------------------------
    // Internal message handling
    // -----------------------------------------------------------------------

    async fn handle_server_message(
        cx: &SessionCtx<'_>,
        _transport: &NativeTransport,
        authenticated: bool,
        frame: ServerFrame,
    ) -> Handled {
        let SessionCtx {
            state,
            auth_tx,
            mutation_error_tx,
            outgoing_tx,
            link,
            ..
        } = cx;
        let ServerFrame {
            client_event_id,
            message: msg,
        } = frame;
        match msg {
            ServerMessage::InitOk {
                session_id,
                client_id,
                user,
                auth,
                attrs,
            } => {
                let user = user_from_init_ok(user, auth);
                let mut s = state.write().await;
                s.session_id = Some(session_id);
                s.client_id = client_id;
                s.user = user;

                // Store the attribute catalog so we can process query results.
                s.attrs_store = Some(
                    attrs
                        .as_ref()
                        .and_then(parse_attrs)
                        .unwrap_or_else(|| AttrsStore::new(HashMap::new(), None)),
                );

                // Rewrite pending mutations: remove add-attr steps for attrs
                // that now exist on the server, and remap attr IDs.
                if let Some(ref attrs_store) = s.attrs_store {
                    let mut attrs_clone = attrs_store.clone();
                    Self::rewrite_pending_mutations(&mut s.pending_mutations, &mut attrs_clone);
                }

                s.init_refused = None;
                s.requests.retain(|_, r| *r != Request::Init);

                // Broadcast auth state to subscribers. `ConnectionStatus::Authenticated`
                // is announced by `run_session` right after held queries/rooms/writes
                // finish flushing so callers see an authenticated, resumed session.
                let _ = auth_tx.send(s.user.clone());

                return Handled::InitOk;
            }

            ServerMessage::AddQueryOk {
                q,
                result,
                processed_tx_id,
                version,
            } => {
                let mut s = state.write().await;
                let s = &mut *s;
                let requested_hash = client_event_id
                    .as_ref()
                    .and_then(|id| s.requests.remove(id))
                    .and_then(|req| match req {
                        Request::AddQuery(h) => Some(h),
                        _ => None,
                    });
                let hash = requested_hash
                    .filter(|h| s.queries.contains_key(h))
                    .unwrap_or_else(|| ReactorState::query_hash(&q));

                // Extract page-info from the first result node if present.
                let _page_info = result
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|node| node.get("data"))
                    .and_then(|data| data.get("page-info"))
                    .cloned();

                if let Some(ref attrs_store) = s.attrs_store {
                    // This query's store, from this query's triples only.
                    if let Some(sub) = s.queries.get_mut(&hash) {
                        sub.set_server_result(attrs_store, &result, version, processed_tx_id);
                        sub.resubscribe_in_flight = false;
                    }

                    // Clean up confirmed mutations.
                    let cleaned = Self::cleanup_confirmed_mutations(s);

                    // Recompute this query (or all queries if confirmed
                    // mutations were just cleaned up), with optimistic updates
                    // on top.
                    if cleaned {
                        Self::recompute_queries_with_optimistic(s);
                    } else {
                        Self::recompute_queries(s, std::slice::from_ref(&hash));
                    }
                } else {
                    // No attrs yet — pass raw result as fallback.
                    if let Some(sub) = s.queries.get_mut(&hash) {
                        sub.mark_refreshed(processed_tx_id);
                        sub.resubscribe_in_flight = false;
                        sub.publish(result);
                    }
                }
            }

            ServerMessage::RefreshOk {
                computations,
                attrs,
                processed_tx_id,
            } => {
                let mut s = state.write().await;
                let s = &mut *s;

                // Update attrs if the server sent new ones.
                if let Some(attrs_val) = attrs {
                    if let Some(parsed) = parse_attrs(&attrs_val) {
                        s.attrs_store = Some(parsed);
                    }
                }

                // Each computation is one query's new result: it replaces
                // that query's store, and only that query is recomputed.
                // The server sends an array; an object keyed by the query's
                // hash is accepted too.
                let comps: Vec<(Option<String>, Value)> = match computations {
                    Some(Value::Array(arr)) => arr.into_iter().map(|c| (None, c)).collect(),
                    Some(Value::Object(obj)) => {
                        obj.into_iter().map(|(k, c)| (Some(k), c)).collect()
                    }
                    _ => Vec::new(),
                };
                let mut updated: Vec<String> = Vec::new();
                let mut resubscribe: Vec<(String, Value)> = Vec::new();
                let mut missing_result_hashes: std::collections::HashSet<String> =
                    std::collections::HashSet::new();
                let now = Instant::now();
                for (key, comp) in &comps {
                    let query = comp.get("instaql-query");
                    let hash = match (key, query) {
                        (Some(k), _) if s.queries.contains_key(k) => Some(k.clone()),
                        (_, Some(q)) => Some(ReactorState::query_hash(q)),
                        _ => None,
                    };
                    let result = match comp.get("instaql-result").filter(|v| v.is_array()) {
                        Some(r) => r,
                        None => {
                            if let Ok(mut l) = link.lock() {
                                l.counters.computations_without_result += 1;
                            }
                            if let Some(h) = hash {
                                missing_result_hashes.insert(h.clone());
                                if let Some(sub) = s.queries.get_mut(&h) {
                                    let should_resub = if sub.resubscribe_in_flight {
                                        tracing::debug!(
                                            query = %sub.query,
                                            "instant-client: refresh-ok computation carried no array instaql-result; resubscribe already in flight"
                                        );
                                        false
                                    } else if sub.resubscribe_attempts >= MAX_RESUBSCRIBE_ATTEMPTS {
                                        tracing::warn!(
                                            query = %sub.query,
                                            attempts = sub.resubscribe_attempts,
                                            "instant-client: missing-result resubscribe cap reached; skipping resubscribe"
                                        );
                                        false
                                    } else if sub.resubscribe_attempts > 0 {
                                        let backoff = RESUBSCRIBE_BACKOFF_BASE.saturating_mul(
                                            1u32.checked_shl(sub.resubscribe_attempts - 1)
                                                .unwrap_or(u32::MAX),
                                        );
                                        let ready = sub
                                            .last_resubscribe_at
                                            .is_none_or(|t| now.saturating_duration_since(t) >= backoff);
                                        if !ready {
                                            tracing::debug!(
                                                query = %sub.query,
                                                attempts = sub.resubscribe_attempts,
                                                "instant-client: backing off missing-result resubscribe"
                                            );
                                        }
                                        ready
                                    } else {
                                        true
                                    };
                                    if should_resub {
                                        tracing::warn!(
                                            query = %sub.query,
                                            attempt = sub.resubscribe_attempts + 1,
                                            "instant-client: refresh-ok computation carried no array instaql-result; resubscribing query"
                                        );
                                        sub.resubscribe_in_flight = true;
                                        sub.resubscribe_attempts =
                                            sub.resubscribe_attempts.saturating_add(1);
                                        sub.last_resubscribe_at = Some(now);
                                        resubscribe.push((h, sub.query.clone()));
                                    }
                                } else {
                                    tracing::warn!(
                                        query = ?query,
                                        "instant-client: refresh-ok computation carried no array instaql-result for unsubscribed query"
                                    );
                                }
                            } else {
                                tracing::warn!(
                                    computation_keys = ?comp.as_object().map(|m| m.keys().collect::<Vec<_>>()),
                                    "instant-client: refresh-ok computation carried neither instaql-query nor array instaql-result"
                                );
                            }
                            continue;
                        }
                    };
                    let Some(hash) = hash else {
                        if let Ok(mut l) = link.lock() {
                            l.counters.computations_without_result += 1;
                        }
                        tracing::warn!(
                            computation_keys = ?comp.as_object().map(|m| m.keys().collect::<Vec<_>>()),
                            "instant-client: refresh-ok computation carried no instaql-query"
                        );
                        continue;
                    };
                    let version = comp.get("version").and_then(|v| v.as_i64());
                    if let Some(ref attrs_store) = s.attrs_store {
                        if let Some(sub) = s.queries.get_mut(&hash) {
                            sub.set_server_result(attrs_store, result, version, processed_tx_id);
                            sub.resubscribe_in_flight = false;
                            sub.resubscribe_attempts = 0;
                            sub.last_resubscribe_at = None;
                            updated.push(hash);
                        }
                    }
                }

                // Instant's `refresh-ok` carries a session-wide `processed-tx-id`
                // covering every active subscription (session.clj:560-611).
                // Advance `processed_tx_id` monotonically on unchanged queries
                // that already have a server store (without touching `refreshes`
                // or `last_refresh_at`) so confirmed mutations are freed
                // promptly even when a second query stays quiet. If any pending
                // mutations exist, include advancing quiet queries in `updated`
                // so stale optimistic overlays drop even while another query lags.
                if let Some(ptx) = processed_tx_id {
                    let has_pending = !s.pending_mutations.is_empty();
                    for (hash, sub) in s.queries.iter_mut() {
                        if missing_result_hashes.contains(hash) || sub.server_store.is_none() {
                            continue;
                        }
                        if sub.processed_tx_id.is_none_or(|cur| ptx > cur) {
                            sub.processed_tx_id = Some(ptx);
                            if has_pending && !updated.contains(hash) {
                                updated.push(hash.clone());
                            }
                        }
                    }
                }

                for (hash, q) in resubscribe {
                    s.requests
                        .retain(|_, r| !matches!(r, Request::AddQuery(existing) if existing == &hash));
                    let _ = outgoing_tx.send(Outgoing {
                        id: new_event_id(),
                        msg: ClientMessage::RemoveQuery { q: q.clone() },
                    });
                    let add_id = new_event_id();
                    s.requests.insert(add_id.clone(), Request::AddQuery(hash));
                    let _ = outgoing_tx.send(Outgoing {
                        id: add_id,
                        msg: ClientMessage::AddQuery {
                            q,
                            return_type: None,
                        },
                    });
                }

                // Clean up confirmed mutations and recompute what changed.
                let cleaned = Self::cleanup_confirmed_mutations(s);
                if cleaned {
                    Self::recompute_queries_with_optimistic(s);
                } else {
                    Self::recompute_queries(s, &updated);
                }
            }

            ServerMessage::TransactOk { tx_id } => {
                let mut s = state.write().await;

                // Which write this confirms: the one sent with this id. A
                // frame without an id (not what the server sends) falls back
                // to the oldest unconfirmed write, never the newest.
                let position = match &client_event_id {
                    Some(id) => s
                        .pending_mutations
                        .iter()
                        .position(|m| &m.client_event_id == id),
                    None => s.pending_mutations.iter().position(|m| m.tx_id.is_none()),
                };
                let mut removed_directly = false;
                let mut affected_hashes: Vec<String> = Vec::new();
                match position {
                    Some(i) => {
                        let event_id = s.pending_mutations[i].event_id;
                        if let Some(tx) = tx_id {
                            s.pending_mutations[i].tx_id = Some(tx);
                            s.pending_mutations[i].confirmed_at = Some(s.clock.now());
                            // Recompute queries already at or past `tx` (e.g., an
                            // out-of-order `RefreshOk(102)` before `TransactOk(101)`)
                            // even if a lagging sibling keeps the mutation in
                            // `pending_mutations`.
                            affected_hashes = s
                                .queries
                                .iter()
                                .filter_map(|(h, sub)| {
                                    sub.processed_tx_id
                                        .filter(|&p| p >= tx)
                                        .map(|_| h.clone())
                                })
                                .collect();
                        } else {
                            // Confirmed without a tx-id: nothing to wait for.
                            s.pending_mutations.remove(i);
                            removed_directly = true;
                        }
                        // Resolve this write's caller, if it still waits.
                        if let Some(pending) = s.pending_txs.remove(&event_id) {
                            let _ = pending.result_sender.send(Ok(tx_id));
                        }
                    }
                    None => {
                        // A second answer to a write already answered, or to
                        // one that timed out. It belongs to nobody.
                        Self::unrouted(
                            link,
                            &format!(
                                "transact-ok (tx-id {tx_id:?}) for client-event-id {client_event_id:?}, which is not a pending write"
                            ),
                        );
                    }
                }

                // Clean up mutations that have been processed by all queries.
                let cleaned = Self::cleanup_confirmed_mutations(&mut s);
                if removed_directly || cleaned {
                    Self::recompute_queries_with_optimistic(&mut s);
                } else if !affected_hashes.is_empty() {
                    Self::recompute_queries(&mut s, &affected_hashes);
                }
            }

            ServerMessage::RefreshPresence {
                room_type,
                room_id,
                data,
            } => {
                let mut s = state.write().await;
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                for key in keys {
                    if let Some(room) = s.rooms.get_mut(&key) {
                        room.presence = Some(data.clone());
                        let _ = room.presence_sender.send(Some(data.clone()));
                    }
                }
            }

            ServerMessage::PatchPresence {
                room_type,
                room_id,
                edits,
            } => {
                let mut s = state.write().await;
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                let mut malformed_total = 0usize;
                for key in keys {
                    if let Some(room) = s.rooms.get_mut(&key) {
                        let mut current = room
                            .presence
                            .clone()
                            .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                        malformed_total += apply_presence_edits(&mut current, &edits);
                        room.presence = Some(current.clone());
                        let _ = room.presence_sender.send(Some(current));
                    }
                }
                if malformed_total > 0 {
                    if let Ok(mut l) = link.lock() {
                        l.counters.unparsed_frames += malformed_total as u64;
                    }
                }
            }

            ServerMessage::ServerBroadcast {
                room_type,
                room_id,
                topic,
                data,
            } => {
                let s = state.read().await;
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                for key in keys {
                    if let Some(room) = s.rooms.get(&key) {
                        if let Some(tx) = room.topic_senders.get(&topic) {
                            let _ = tx.send(data.clone());
                        }
                    }
                }
            }

            ServerMessage::LeaveRoomOk { room_id } => {
                let mut s = state.write().await;
                resolve_room_ack(&mut s.pending_leaves, client_event_id.as_deref(), &room_id);
            }

            ServerMessage::SetPresenceOk { room_id } => {
                let mut s = state.write().await;
                resolve_room_ack(
                    &mut s.pending_presence_acks,
                    client_event_id.as_deref(),
                    &room_id,
                );
            }

            // Acknowledgement messages — no action needed.
            ServerMessage::AddQueryExists { .. }
            | ServerMessage::RemoveQueryOk { .. }
            | ServerMessage::ClientBroadcastOk { .. }
            | ServerMessage::AppStatusChanged { .. }
            | ServerMessage::JoinRoomOk { .. }
            | ServerMessage::StartSyncOk { .. }
            | ServerMessage::SyncLoadBatch { .. }
            | ServerMessage::SyncInitFinish { .. }
            | ServerMessage::SyncUpdateTriples { .. } => {}

            // Stream messages.
            ServerMessage::StartStreamOk {
                stream_id,
                client_event_id,
                ..
            } => {
                let mut s = state.write().await;
                // Find the pending stream by client_event_id or first available.
                let key = client_event_id.clone().unwrap_or_default();
                if let Some(sender) = s.pending_streams.remove(&key) {
                    let _ = sender.send(stream_id.clone());
                }
                // Also try matching on any pending stream (fallback).
                if !s.pending_streams.is_empty() {
                    if let Some((k, sender)) = s.pending_streams.drain().next() {
                        let _ = sender.send(stream_id);
                        drop(k);
                    }
                }
            }

            ServerMessage::StreamAppend {
                stream_id,
                content,
                done,
                error,
                ..
            } => {
                let s = state.read().await;
                if let Some(tx) = s.stream_subs.get(&stream_id) {
                    if let Some(err) = error {
                        let _ = tx.send(StreamEvent::Error(err));
                    } else if let Some(text) = content {
                        let _ = tx.send(StreamEvent::Data(text));
                    }
                    if done == Some(true) {
                        let _ = tx.send(StreamEvent::Done);
                    }
                }
            }

            ServerMessage::StreamFlushed {
                stream_id, done, ..
            } => {
                if done {
                    let s = state.read().await;
                    if let Some(tx) = s.stream_subs.get(&stream_id) {
                        let _ = tx.send(StreamEvent::Done);
                    }
                }
            }

            ServerMessage::AppendFailed { stream_id } => {
                let s = state.read().await;
                if let Some(tx) = s.stream_subs.get(&stream_id) {
                    let _ = tx.send(StreamEvent::Error("append failed".to_string()));
                }
            }

            ServerMessage::JoinRoomError { room_id, error } => {
                // Remove the room state on error.
                let mut s = state.write().await;
                s.rooms.retain(|_, room| room.room_id != room_id);
                drop(s);
                tracing::warn!(room_id = %room_id, error = %error, "instant-client: join-room-error");
            }

            ServerMessage::Error {
                message,
                original_event,
                status,
                kind,
                ..
            } => {
                let mut s = state.write().await;
                let s = &mut *s;
                let message = message.unwrap_or_else(|| {
                    format!(
                        "the server sent an error without a message (status {status:?}, type {kind:?})"
                    )
                });
                // The request this error answers: the id on the frame, or the
                // one inside the request the server sent back.
                let event_id = client_event_id.or_else(|| {
                    original_event
                        .as_ref()
                        .and_then(|e| e.get("client-event-id"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                });
                let original_op = original_event
                    .as_ref()
                    .and_then(|e| e.get("op"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let request = event_id.as_ref().and_then(|id| s.requests.remove(id));

                // 1. The init. Before the init is accepted, an error with no
                //    other owner is the server's answer to it.
                let is_init = request == Some(Request::Init)
                    || original_op.as_deref() == Some("init")
                    || (!authenticated && request.is_none() && original_op.is_none());
                if is_init {
                    s.init_refused = Some(message.clone());
                    return Handled::InitRefused(message);
                }

                // 2. A write: only the one that was sent with this id.
                let write = event_id.as_ref().and_then(|id| {
                    s.pending_mutations
                        .iter()
                        .position(|m| &m.client_event_id == id)
                });
                if let Some(i) = write {
                    let removed = s.pending_mutations.remove(i);
                    let _ = mutation_error_tx.send(MutationError {
                        event_id: removed.event_id,
                        message: message.clone(),
                    });
                    // Recompute queries without the failed mutation.
                    Self::recompute_queries_with_optimistic(s);
                    if let Some(pending) = s.pending_txs.remove(&removed.event_id) {
                        let _ = pending
                            .result_sender
                            .send(Err(ClientError::ServerError(message)));
                    }
                    return Handled::Continue;
                }

                // 3. A query: its subscribers get the error as an item.
                let query_hash = match request {
                    Some(Request::AddQuery(hash)) => Some(hash),
                    _ if original_op.as_deref() == Some("add-query") => original_event
                        .as_ref()
                        .and_then(|e| e.get("q"))
                        .map(ReactorState::query_hash),
                    _ => None,
                };
                if let Some(sub) = query_hash.as_ref().and_then(|h| s.queries.get(h)) {
                    tracing::warn!(
                        query = %sub.query,
                        "instant-client: the server refused a query: {message}"
                    );
                    sub.publish_error(message);
                    return Handled::Continue;
                }

                // 4. A room presence or leave request: unblock its waiter
                //    immediately with `false` instead of stalling for timeout.
                if let Some(id) = event_id.as_deref() {
                    if let Some(pos) = s
                        .pending_presence_acks
                        .iter()
                        .position(|p| p.event_id == id)
                    {
                        let ack = s.pending_presence_acks.remove(pos);
                        tracing::warn!(
                            room_id = %ack.room_id,
                            "instant-client: set-presence refused by server: {message}"
                        );
                        let _ = ack.tx.send(false);
                        return Handled::Continue;
                    }
                    if let Some(pos) = s.pending_leaves.iter().position(|p| p.event_id == id) {
                        let ack = s.pending_leaves.remove(pos);
                        tracing::warn!(
                            room_id = %ack.room_id,
                            "instant-client: leave-room refused by server: {message}"
                        );
                        let _ = ack.tx.send(false);
                        return Handled::Continue;
                    }
                }

                // 5. Nobody's. It fails no write and no query; it is counted
                //    and logged.
                Self::unrouted(
                    link,
                    &format!(
                        "error for client-event-id {event_id:?} (op {original_op:?}, status {status:?}, type {kind:?}): {message}"
                    ),
                );
            }
        }
        Handled::Continue
    }

    /// A reply that names no request this client knows: count it and log it.
    /// It is never handed to another caller.
    fn unrouted(link: &Arc<std::sync::Mutex<LinkStats>>, what: &str) {
        if let Ok(mut l) = link.lock() {
            l.counters.unrouted_replies += 1;
        }
        tracing::warn!("instant-client: a reply with no owner: {what}");
    }
}

/// Find the room map keys that match an incoming room frame.
///
/// When `room_type` is present, matches only the exact `(room_type, room_id)`
/// room. When `room_type` is absent (as on real Instant servers), matches rooms
/// whose `room_id` field equals `room_id` exactly — never by `:room_id` suffix,
/// so `"foo:bar"` never collides with `"bar"`.
fn matching_room_keys(
    rooms: &HashMap<String, RoomState>,
    room_type: Option<&str>,
    room_id: &str,
) -> Vec<String> {
    if let Some(rt) = room_type {
        let exact = format!("{rt}:{room_id}");
        return if rooms.contains_key(&exact) {
            vec![exact]
        } else {
            vec![]
        };
    }
    let mut keys: Vec<String> = rooms
        .iter()
        .filter(|(_, room)| room.room_id == room_id)
        .map(|(k, _)| k.clone())
        .collect();
    keys.sort();
    keys
}

/// Resolve one pending `leave-room-ok` or `set-presence-ok` waiter.
///
/// When `client_event_id` is `Some(id)`, matches strictly by `event_id` so an
/// earlier unconfirmed heartbeat ack can never prematurely resolve a later
/// confirmed publish/leave for the same room. Falls back to oldest matching
/// `room_id` ONLY when `client_event_id` is `None`.
fn resolve_room_ack(
    pending: &mut Vec<PendingRoomAck>,
    client_event_id: Option<&str>,
    room_id: &str,
) {
    let pos = match client_event_id {
        Some(id) => pending.iter().position(|p| p.event_id == id),
        None => pending.iter().position(|p| p.room_id == room_id),
    };
    if let Some(idx) = pos {
        let ack = pending.remove(idx);
        let _ = ack.tx.send(true);
    }
}

/// Upper bound on array indices accepted by Clojure editscript presence patches
/// so a malformed/adversarial server index cannot OOM the client by padding.
const MAX_PRESENCE_ARRAY_INDEX: usize = 10_000;

fn parse_array_index(seg: &Value) -> Option<usize> {
    let idx = seg.as_u64().and_then(|n| usize::try_from(n).ok())?;
    if idx <= MAX_PRESENCE_ARRAY_INDEX {
        Some(idx)
    } else {
        None
    }
}

fn json_value_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Apply Clojure editscript `patch-presence` edits (`+`, `r`, `-`) in-place.
///
/// Returns the number of malformed edits encountered (each is logged via
/// `tracing::warn!` with structural metadata only, never raw presence values).
fn apply_presence_edits(root: &mut Value, edits: &Value) -> usize {
    let Some(edit_list) = edits.as_array() else {
        tracing::warn!(
            edits_kind = json_value_kind(edits),
            "instant-client: patch-presence edits is not an array"
        );
        return 1;
    };
    let mut malformed = 0usize;
    for edit in edit_list {
        let Some(parts) = edit.as_array() else {
            tracing::warn!(
                edit_kind = json_value_kind(edit),
                "instant-client: malformed patch-presence edit (expected array)"
            );
            malformed += 1;
            continue;
        };
        let (Some(path), Some(op)) = (
            parts.first().and_then(|v| v.as_array()),
            parts.get(1).and_then(|v| v.as_str()),
        ) else {
            tracing::warn!(
                parts_len = parts.len(),
                "instant-client: malformed patch-presence edit (missing path or op)"
            );
            malformed += 1;
            continue;
        };
        match op {
            "+" => match parts.get(2) {
                Some(val) => {
                    if !editscript_insert(root, path, val.clone()) {
                        tracing::warn!(
                            path_len = path.len(),
                            "instant-client: malformed path in patch-presence `+` edit"
                        );
                        malformed += 1;
                    }
                }
                None => {
                    tracing::warn!(
                        path_len = path.len(),
                        parts_len = parts.len(),
                        "instant-client: patch-presence `+` edit missing value"
                    );
                    malformed += 1;
                }
            },
            "r" => match parts.get(2) {
                Some(val) => {
                    if !editscript_replace(root, path, val.clone()) {
                        tracing::warn!(
                            path_len = path.len(),
                            "instant-client: malformed path in patch-presence `r` edit"
                        );
                        malformed += 1;
                    }
                }
                None => {
                    tracing::warn!(
                        path_len = path.len(),
                        parts_len = parts.len(),
                        "instant-client: patch-presence `r` edit missing value"
                    );
                    malformed += 1;
                }
            },
            "-" => {
                if !editscript_delete(root, path) {
                    tracing::warn!(
                        path_len = path.len(),
                        "instant-client: malformed path in patch-presence `-` edit"
                    );
                    malformed += 1;
                }
            }
            other => {
                tracing::warn!(
                    op = %other,
                    path_len = path.len(),
                    "instant-client: unknown patch-presence edit op"
                );
                malformed += 1;
            }
        }
    }
    malformed
}

fn ensure_container_for_next(slot: &mut Value, next_segment: &Value) {
    if parse_array_index(next_segment).is_some() {
        if !slot.is_array() {
            *slot = Value::Array(Vec::new());
        }
    } else if !slot.is_object() {
        *slot = Value::Object(serde_json::Map::new());
    }
}

fn validate_editscript_path(path: &[Value]) -> bool {
    path.iter()
        .all(|seg| seg.is_string() || parse_array_index(seg).is_some())
}

fn walk_to_parent_mut<'a>(root: &'a mut Value, path: &[Value]) -> Option<&'a mut Value> {
    if !validate_editscript_path(path) {
        return None;
    }
    let mut cur = root;
    for i in 0..path.len().saturating_sub(1) {
        let seg = &path[i];
        let next = &path[i + 1];
        if let Some(key) = seg.as_str() {
            if !cur.is_object() {
                *cur = Value::Object(serde_json::Map::new());
            }
            let obj = cur.as_object_mut()?;
            let entry = obj.entry(key.to_string()).or_insert_with(|| {
                if parse_array_index(next).is_some() {
                    Value::Array(Vec::new())
                } else {
                    Value::Object(serde_json::Map::new())
                }
            });
            ensure_container_for_next(entry, next);
            cur = entry;
        } else if let Some(idx) = parse_array_index(seg) {
            if !cur.is_array() {
                *cur = Value::Array(Vec::new());
            }
            let arr = cur.as_array_mut()?;
            while arr.len() <= idx {
                arr.push(Value::Null);
            }
            ensure_container_for_next(&mut arr[idx], next);
            cur = &mut arr[idx];
        } else {
            return None;
        }
    }
    Some(cur)
}

fn editscript_insert(root: &mut Value, path: &[Value], value: Value) -> bool {
    if path.is_empty() {
        *root = value;
        return true;
    }
    let Some(parent) = walk_to_parent_mut(root, path) else {
        return false;
    };
    let last = &path[path.len() - 1];
    if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = parent.as_array_mut() {
            let pos = idx.min(arr.len());
            arr.insert(pos, value);
            return true;
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(idx.to_string(), value);
            return true;
        }
        false
    } else if let Some(key) = last.as_str() {
        if !parent.is_object() {
            *parent = Value::Object(serde_json::Map::new());
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(key.to_string(), value);
            return true;
        }
        false
    } else {
        false
    }
}

fn editscript_replace(root: &mut Value, path: &[Value], value: Value) -> bool {
    if path.is_empty() {
        *root = value;
        return true;
    }
    let Some(parent) = walk_to_parent_mut(root, path) else {
        return false;
    };
    let last = &path[path.len() - 1];
    if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = parent.as_array_mut() {
            if idx < arr.len() {
                arr[idx] = value;
            } else if idx == arr.len() {
                arr.push(value);
            }
            return true;
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(idx.to_string(), value);
            return true;
        }
        false
    } else if let Some(key) = last.as_str() {
        if !parent.is_object() {
            *parent = Value::Object(serde_json::Map::new());
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(key.to_string(), value);
            return true;
        }
        false
    } else {
        false
    }
}

fn editscript_delete(root: &mut Value, path: &[Value]) -> bool {
    if !validate_editscript_path(path) {
        return false;
    }
    if path.is_empty() {
        *root = Value::Object(serde_json::Map::new());
        return true;
    }
    let mut cur = root;
    for seg in &path[..path.len() - 1] {
        if let Some(key) = seg.as_str() {
            match cur.as_object_mut().and_then(|o| o.get_mut(key)) {
                Some(next) => cur = next,
                None => return true,
            }
        } else if let Some(idx) = parse_array_index(seg) {
            match cur.as_array_mut().and_then(|a| a.get_mut(idx)) {
                Some(next) => cur = next,
                None => return true,
            }
        } else {
            return false;
        }
    }
    let last = &path[path.len() - 1];
    if let Some(key) = last.as_str() {
        if let Some(obj) = cur.as_object_mut() {
            obj.remove(key);
        }
        true
    } else if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = cur.as_array_mut() {
            if idx < arr.len() {
                arr.remove(idx);
            }
        } else if let Some(obj) = cur.as_object_mut() {
            obj.remove(&idx.to_string());
        }
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_hash_deterministic() {
        let q = serde_json::json!({"users": {}});
        let h1 = ReactorState::query_hash(&q);
        let h2 = ReactorState::query_hash(&q);
        assert_eq!(h1, h2);
    }

    #[test]
    fn query_hash_different_for_different_queries() {
        let q1 = serde_json::json!({"users": {}});
        let q2 = serde_json::json!({"posts": {}});
        let h1 = ReactorState::query_hash(&q1);
        let h2 = ReactorState::query_hash(&q2);
        assert_ne!(h1, h2);
    }

    #[test]
    fn extract_triples_from_result() {
        let result = serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [
                            ["eid-1", "aid-1", "hello", 1000],
                            ["eid-1", "aid-2", true, 1001]
                        ]
                    ]
                }
            },
            "child-nodes": [{
                "data": {
                    "datalog-result": {
                        "join-rows": [
                            [["eid-2", "aid-3", 42, 1002]]
                        ]
                    }
                },
                "child-nodes": []
            }]
        }]);

        let triples = extract_triples(&result);
        assert_eq!(triples.len(), 3);
        assert_eq!(triples[0][0], serde_json::json!("eid-1"));
        assert_eq!(triples[0][2], serde_json::json!("hello"));
        assert_eq!(triples[2][2], serde_json::json!(42));
    }

    #[test]
    fn extract_triples_empty_result() {
        let result = serde_json::json!([]);
        let triples = extract_triples(&result);
        assert!(triples.is_empty());
    }

    #[test]
    fn parse_attrs_basic() {
        let attrs_val = serde_json::json!([{
            "id": "attr-1",
            "value-type": "blob",
            "cardinality": "one",
            "forward-identity": ["fwd-1", "todos", "text"],
            "primary?": false
        }]);
        let store = parse_attrs(&attrs_val);
        assert!(store.is_some());
        let store = store.expect("should parse");
        assert!(store.get_attr("attr-1").is_some());
    }

    // -----------------------------------------------------------------------
    // Helpers for behavioral tests
    // -----------------------------------------------------------------------

    /// Load the zeneca attrs fixture into an AttrsStore.
    fn load_zeneca_attrs() -> AttrsStore {
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/attrs.json");
        let attrs: Vec<InstantDBAttr> =
            serde_json::from_str(json_str).expect("zeneca attrs.json should parse");
        let mut map = HashMap::new();
        for attr in attrs {
            map.insert(attr.id.clone(), attr);
        }
        AttrsStore::new(map, None)
    }

    /// Wrap flat `[e, a, v, t]` triples into the server idNode tree format
    /// that `extract_triples` expects:
    /// `[{ "data": { "datalog-result": { "join-rows": [[triple, ...]] } }, "child-nodes": children }]`
    fn wrap_triples(triples: Vec<Value>, children: Vec<Value>) -> Value {
        serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [ triples ]
                }
            },
            "child-nodes": children
        }])
    }

    // -----------------------------------------------------------------------
    // Behavioral tests
    // -----------------------------------------------------------------------

    /// End-to-end: server result with real zeneca triples through the full
    /// processing pipeline should produce user-facing JSON with actual field
    /// values (handle, email, fullName, etc.).
    #[test]
    fn process_query_result_produces_user_facing_json() {
        let mut attrs_store = load_zeneca_attrs();

        // Attr IDs from zeneca attrs.json for the "users" entity:
        let aid_id = "5a4f5a6d-ba83-4bf0-ae78-27a863300224";
        let aid_handle = "6a089759-2a2f-4898-9bb8-a7bc9f6f791a";
        let aid_full_name = "6aa0c9c1-24f3-469d-9f73-e7c2d058f16b";
        let aid_email = "20b65ea3-faad-4e80-863e-87468ff7792f";
        let aid_created_at = "2ffdf0fc-1561-4fc5-96db-2210a41adfa6";

        // Two user entities from the fixture: joe and stopa.
        let joe_eid = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";
        let stopa_eid = "a55a5231-5c4d-4033-b859-7790c45c22d5";
        let ts: i64 = 1718117800976;

        let triples = vec![
            // Joe's blob triples
            serde_json::json!([joe_eid, aid_id, joe_eid, ts]),
            serde_json::json!([joe_eid, aid_handle, "joe", ts]),
            serde_json::json!([joe_eid, aid_full_name, "Joe Averbukh", ts]),
            serde_json::json!([joe_eid, aid_email, "joe@instantdb.com", ts]),
            serde_json::json!([joe_eid, aid_created_at, "2021-01-07 18:51:23.742637", ts]),
            // Stopa's blob triples
            serde_json::json!([stopa_eid, aid_id, stopa_eid, ts]),
            serde_json::json!([stopa_eid, aid_handle, "stopa", ts]),
            serde_json::json!([stopa_eid, aid_full_name, "Stepan Parunashvili", ts]),
            serde_json::json!([stopa_eid, aid_email, "stopa@instantdb.com", ts]),
            serde_json::json!([stopa_eid, aid_created_at, "2021-01-07 18:50:43.447955", ts]),
        ];

        let server_result = wrap_triples(triples, vec![]);
        let query = serde_json::json!({"users": {}});

        let output = process_query_result(&mut attrs_store, &query, &server_result, None);

        // The output should be an object with a "users" key containing an array.
        let users = output
            .get("users")
            .expect("output should have 'users' key")
            .as_array()
            .expect("'users' should be an array");

        assert_eq!(users.len(), 2, "should contain exactly 2 users");

        // Collect handles for deterministic assertions (order may vary).
        let mut handles: Vec<&str> = users
            .iter()
            .filter_map(|u| u.get("handle").and_then(|h| h.as_str()))
            .collect();
        handles.sort();
        assert_eq!(handles, vec!["joe", "stopa"]);

        // Verify all blob fields are present on each user object.
        for user in users {
            let handle = user
                .get("handle")
                .and_then(|h| h.as_str())
                .expect("user should have 'handle'");

            assert!(
                user.get("id").is_some(),
                "user '{}' should have 'id' field",
                handle
            );
            assert!(
                user.get("email").is_some(),
                "user '{}' should have 'email' field",
                handle
            );
            assert!(
                user.get("fullName").is_some(),
                "user '{}' should have 'fullName' field",
                handle
            );
            assert!(
                user.get("createdAt").is_some(),
                "user '{}' should have 'createdAt' field",
                handle
            );

            // Spot-check actual values.
            if handle == "joe" {
                assert_eq!(
                    user.get("email").and_then(|v| v.as_str()),
                    Some("joe@instantdb.com")
                );
                assert_eq!(
                    user.get("fullName").and_then(|v| v.as_str()),
                    Some("Joe Averbukh")
                );
            } else if handle == "stopa" {
                assert_eq!(
                    user.get("email").and_then(|v| v.as_str()),
                    Some("stopa@instantdb.com")
                );
                assert_eq!(
                    user.get("fullName").and_then(|v| v.as_str()),
                    Some("Stepan Parunashvili")
                );
            }
        }
    }

    /// Verify that `extract_triples` recurses through 3 levels of nesting:
    /// root → child → grandchild, collecting triples from every level.
    #[test]
    fn extract_triples_deeply_nested() {
        let grandchild = serde_json::json!({
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [["gc-e1", "gc-a1", "grandchild-val", 3000]]
                    ]
                }
            },
            "child-nodes": []
        });

        let child = serde_json::json!({
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [
                            ["c-e1", "c-a1", "child-val-1", 2000],
                            ["c-e1", "c-a2", "child-val-2", 2001]
                        ]
                    ]
                }
            },
            "child-nodes": [grandchild]
        });

        let root = serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [["r-e1", "r-a1", "root-val", 1000]]
                    ]
                }
            },
            "child-nodes": [child]
        }]);

        let triples = extract_triples(&root);

        // 1 from root + 2 from child + 1 from grandchild = 4
        assert_eq!(triples.len(), 4, "should collect triples from all 3 levels");

        // Verify values from each level are present.
        let values: Vec<&str> = triples
            .iter()
            .filter_map(|t| t.get(2).and_then(|v| v.as_str()))
            .collect();
        assert!(
            values.contains(&"root-val"),
            "should contain root-level triple"
        );
        assert!(
            values.contains(&"child-val-1"),
            "should contain child-level triple"
        );
        assert!(
            values.contains(&"child-val-2"),
            "should contain second child-level triple"
        );
        assert!(
            values.contains(&"grandchild-val"),
            "should contain grandchild-level triple"
        );

        // Verify ordering: root first, then child, then grandchild (depth-first).
        assert_eq!(triples[0][2], serde_json::json!("root-val"));
        assert_eq!(triples[1][2], serde_json::json!("child-val-1"));
        assert_eq!(triples[2][2], serde_json::json!("child-val-2"));
        assert_eq!(triples[3][2], serde_json::json!("grandchild-val"));
    }

    /// Verify `parse_attrs` correctly handles all field types: refs, blobs,
    /// unique, indexed, and checked-data-type.
    #[test]
    fn parse_attrs_handles_all_field_types() {
        let attrs_val = serde_json::json!([
            {
                "id": "blob-plain",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-1", "users", "name"],
                "unique?": false,
                "index?": false
            },
            {
                "id": "blob-unique-indexed",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-2", "users", "email"],
                "unique?": true,
                "index?": true
            },
            {
                "id": "ref-many",
                "value-type": "ref",
                "cardinality": "many",
                "forward-identity": ["fwd-3", "users", "posts"],
                "reverse-identity": ["rev-3", "posts", "author"],
                "unique?": false,
                "index?": false
            },
            {
                "id": "blob-checked-type",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-4", "events", "startDate"],
                "unique?": false,
                "index?": false,
                "checked-data-type": "date"
            },
            {
                "id": "ref-with-cascade",
                "value-type": "ref",
                "cardinality": "one",
                "forward-identity": ["fwd-5", "books", "prequel"],
                "reverse-identity": ["rev-5", "books", "sequels"],
                "unique?": false,
                "index?": false,
                "on-delete": "cascade"
            }
        ]);

        let store = parse_attrs(&attrs_val).expect("should parse all attr types");

        // Plain blob attr
        let blob_plain = store
            .get_attr("blob-plain")
            .expect("should have blob-plain");
        assert!(blob_plain.is_blob());
        assert!(!blob_plain.unique);
        assert!(!blob_plain.index);
        assert_eq!(blob_plain.fwd_etype(), "users");
        assert_eq!(blob_plain.fwd_label(), "name");
        assert!(blob_plain.reverse_identity.is_none());
        assert!(blob_plain.checked_data_type.is_none());

        // Unique + indexed blob attr
        let blob_ui = store
            .get_attr("blob-unique-indexed")
            .expect("should have blob-unique-indexed");
        assert!(blob_ui.is_blob());
        assert!(blob_ui.unique);
        assert!(blob_ui.index);
        assert_eq!(blob_ui.fwd_etype(), "users");
        assert_eq!(blob_ui.fwd_label(), "email");

        // Ref attr with reverse identity
        let ref_many = store.get_attr("ref-many").expect("should have ref-many");
        assert!(ref_many.is_ref());
        assert!(!ref_many.is_blob());
        assert_eq!(ref_many.cardinality, "many");
        assert_eq!(ref_many.fwd_etype(), "users");
        assert_eq!(ref_many.fwd_label(), "posts");
        assert_eq!(ref_many.rev_etype(), Some("posts"));
        assert_eq!(ref_many.rev_label(), Some("author"));

        // Blob attr with checked-data-type
        let blob_checked = store
            .get_attr("blob-checked-type")
            .expect("should have blob-checked-type");
        assert!(blob_checked.is_blob());
        assert_eq!(
            blob_checked.checked_data_type.as_deref(),
            Some("date"),
            "should preserve checked-data-type"
        );
        assert_eq!(blob_checked.fwd_etype(), "events");
        assert_eq!(blob_checked.fwd_label(), "startDate");

        // Ref attr with on-delete cascade
        let ref_cascade = store
            .get_attr("ref-with-cascade")
            .expect("should have ref-with-cascade");
        assert!(ref_cascade.is_ref());
        assert_eq!(ref_cascade.cardinality, "one");
        assert_eq!(
            ref_cascade.on_delete.as_deref(),
            Some("cascade"),
            "should preserve on-delete"
        );
        assert_eq!(ref_cascade.fwd_etype(), "books");
        assert_eq!(ref_cascade.fwd_label(), "prequel");
        assert_eq!(ref_cascade.rev_etype(), Some("books"));
        assert_eq!(ref_cascade.rev_label(), Some("sequels"));
    }

    // -----------------------------------------------------------------------
    // transact_chunks tests
    // -----------------------------------------------------------------------

    /// Build an update TransactionChunk, run `instaml::transform` through
    /// the same path as `transact_chunks`, and verify the output contains
    /// `add-triple` steps (not high-level "update" ops).
    #[test]
    fn transact_chunks_transforms_update_op() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();
        let chunks = vec![tx("todos", "todo-1").update(val!({"title": "Buy milk"}))];

        let ctx = TransformCtx {
            attrs_store: &attrs_store,
            schema: None,
            stores: None,
        };
        let steps = instaml::transform(&ctx, &chunks);

        // The transform should produce at least one step.
        assert!(!steps.is_empty(), "transform should produce tx steps");

        // All steps should be low-level ops (add-attr or add-triple),
        // never the high-level "update".
        for step in &steps {
            let action = step[0]
                .as_str()
                .expect("first element of tx step should be a string");
            assert!(
                matches!(
                    action,
                    "add-attr"
                        | "add-triple"
                        | "retract-triple"
                        | "deep-merge-triple"
                        | "delete-entity"
                ),
                "expected low-level op, got '{}'",
                action
            );
        }

        // Verify we see an add-triple for the "title" value.
        let has_title_triple = steps.iter().any(|step| {
            step[0].as_str() == Some("add-triple")
                && step
                    .last()
                    .map(|v| v.as_str() == Some("Buy milk"))
                    .unwrap_or(false)
        });
        assert!(
            has_title_triple,
            "should contain add-triple for title value"
        );
    }

    /// Verify that `transact_chunks` returns `AttrsNotReady` when the
    /// reactor has no attrs_store (server hasn't sent InitOk).
    #[tokio::test]
    async fn transact_chunks_errors_without_attrs() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        // Don't call start() — attrs_store will be None.

        let chunks = vec![tx("todos", "todo-1").update(val!({"title": "test"}))];
        let result = reactor.transact_chunks(&chunks).await;

        assert!(result.is_err(), "should error without attrs");
        let err = result.unwrap_err();
        assert!(
            matches!(err, ClientError::AttrsNotReady),
            "expected AttrsNotReady, got: {}",
            err
        );
    }

    #[tokio::test]
    async fn wait_for_attrs_times_out_without_init() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        let result = reactor
            .wait_for_attrs(std::time::Duration::from_millis(50))
            .await;
        assert!(
            matches!(result, Err(ClientError::AttrsNotReady)),
            "expected AttrsNotReady, got: {:?}",
            result.err().map(|e| e.to_string())
        );
    }

    #[test]
    fn absorb_add_attr_reuses_identity_attr_across_transforms() {
        use instant_core::instaml::{self, TransformCtx};
        use instant_core::instatx::tx;
        use instant_core::val;

        let mut store = AttrsStore::new(HashMap::new(), None);
        let first = instaml::transform(
            &TransformCtx {
                attrs_store: &store,
                schema: None,
                stores: None,
            },
            &[tx("todos", "t1").update(val!({"text": "one"}))],
        );
        let add_attrs: Vec<_> = first
            .iter()
            .filter(|s| s.first().and_then(|v| v.as_str()) == Some("add-attr"))
            .collect();
        assert!(
            !add_attrs.is_empty(),
            "first write on an unknown etype should mint attrs"
        );
        absorb_add_attr_steps(&mut store, &first);
        assert!(
            !store.attrs.is_empty(),
            "absorb should parse add-attr steps"
        );

        let second = instaml::transform(
            &TransformCtx {
                attrs_store: &store,
                schema: None,
                stores: None,
            },
            &[tx("todos", "t2").update(val!({"text": "two"}))],
        );
        let second_add_attrs: Vec<_> = second
            .iter()
            .filter(|s| s.first().and_then(|v| v.as_str()) == Some("add-attr"))
            .collect();
        assert!(
            second_add_attrs.is_empty(),
            "second write must reuse absorbed identity attrs, got: {second_add_attrs:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Ported from upstream Reactor.test.js
    // -----------------------------------------------------------------------

    /// Ported from JS: "rewrite mutations"
    /// Mutations created without server attrs get rewritten when server
    /// attrs arrive. The rewritten steps should match what transform()
    /// would produce with the server attrs directly.
    #[test]
    fn rewrite_mutations_remaps_attr_ids() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let empty_attrs = instant_core::attrs::AttrsStore::new(HashMap::new(), None);
        let mut zeneca_attrs = load_zeneca_attrs();

        // Create a transaction with empty attrs (optimistic — will create add-attr steps).
        let chunks = vec![tx("books", "book-1").update(val!({"title": "test"}))];
        let optimistic_ctx = TransformCtx {
            attrs_store: &empty_attrs,
            schema: None,
            stores: None,
        };
        let optimistic_steps = instaml::transform(&optimistic_ctx, &chunks);

        // Create the same transaction with zeneca attrs (what server would produce).
        let server_ctx = TransformCtx {
            attrs_store: &zeneca_attrs,
            schema: None,
            stores: None,
        };
        let server_steps = instaml::transform(&server_ctx, &chunks);

        // Build a PendingMutation with the optimistic steps.
        let mut mutations = vec![PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: optimistic_steps.clone(),
            tx_steps_json: Value::Null, // Not used in this test.
            tx_id: None,
            confirmed_at: None,
            order: 1,
        }];

        // Rewrite with server attrs.
        Reactor::rewrite_pending_mutations(&mut mutations, &mut zeneca_attrs);

        // The rewritten steps should remove add-attr steps for attrs that
        // exist on the server, and remap attr IDs in add-triple steps.
        let rewritten = &mutations[0].tx_steps;

        // Both should have the same number of add-triple steps (add-attr removed).
        let rewritten_triples: Vec<_> = rewritten
            .iter()
            .filter(|s| s[0].as_str() == Some("add-triple"))
            .collect();
        let server_triples: Vec<_> = server_steps
            .iter()
            .filter(|s| s[0].as_str() == Some("add-triple"))
            .collect();
        assert_eq!(
            rewritten_triples.len(),
            server_triples.len(),
            "rewritten should have same number of add-triple steps as server"
        );
    }

    /// Ported from JS: "optimisticTx is not overwritten by refresh-ok"
    /// After an optimistic mutation, a server refresh-ok with the OLD data
    /// should NOT clobber the optimistic result. The pending mutation's
    /// changes should remain visible.
    #[test]
    fn optimistic_tx_not_overwritten_by_refresh() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();

        // Build initial server store from zeneca triples.
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        let server_store = store::create_store(&attrs_store, &core_triples, None, None);

        // Set up reactor state with the server store.
        let (result_tx, _result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        let q = serde_json::json!({"users": {}});
        let hash = ReactorState::query_hash(&q);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.attrs_store = Some(attrs_store.clone());

        state.queries.insert(
            hash.clone(),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(server_store),
                ..QuerySub::new(q.clone(), result_tx)
            },
        );

        // Verify initial state has joe's handle as "joe".
        Reactor::recompute_queries_with_optimistic(&mut state);
        let initial = state
            .queries
            .get(&hash)
            .expect("query should exist")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("should have data");
        let handles: Vec<&str> = initial
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users array")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(handles.contains(&"joe"), "initial state should have joe");

        // Apply optimistic mutation: change joe's handle to "joe2".
        let joe_id = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";
        let chunks = vec![tx("users", joe_id).update(val!({"handle": "joe2"}))];
        let ctx = TransformCtx {
            attrs_store: &attrs_store,
            schema: None,
            stores: None,
        };
        let steps = instaml::transform(&ctx, &chunks);

        state.pending_mutations.push(PendingMutation {
            event_id: state.next_event_id,
            client_event_id: "e-1".to_string(),
            tx_steps: steps,
            tx_steps_json: Value::Null,
            tx_id: None,
            confirmed_at: None,
            order: state.next_event_id,
        });
        state.next_event_id += 1;

        // Recompute — should show "joe2".
        Reactor::recompute_queries_with_optimistic(&mut state);
        let after_optimistic = state
            .queries
            .get(&hash)
            .expect("query")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("data");
        let handles2: Vec<&str> = after_optimistic
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(
            handles2.contains(&"joe2"),
            "after optimistic update, should have joe2, got: {:?}",
            handles2
        );
        assert!(!handles2.contains(&"joe"), "joe should be replaced by joe2");

        // Now simulate server refresh-ok with the OLD data (before our mutation).
        // The server store gets reset to original, but the pending mutation
        // should still be applied on top.
        let triples_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples2: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(triples_str).expect("triples should parse");
        let core_triples2: Vec<Vec<instant_core::value::Value>> = triples2
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        state
            .queries
            .get_mut(&hash)
            .expect("query")
            .server_store = Some(store::create_store(
            &attrs_store,
            &core_triples2,
            None,
            None,
        ));

        // Recompute — should STILL show "joe2" because mutation is pending.
        Reactor::recompute_queries_with_optimistic(&mut state);
        let after_refresh = state
            .queries
            .get(&hash)
            .expect("query")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("data");
        let handles3: Vec<&str> = after_refresh
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(
            handles3.contains(&"joe2"),
            "after server refresh, optimistic joe2 should still be visible, got: {:?}",
            handles3
        );
    }

    /// Ported from JS: "we don't cleanup mutations we're still waiting on"
    /// Confirmed mutations are cleaned up, but unconfirmed ones must stay.
    #[test]
    fn cleanup_respects_unconfirmed_mutations() {
        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.attrs_store = None;

        // Add a query with processedTxId = 100.
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            "q1".to_string(),
            QuerySub {
                processed_tx_id: Some(100),
                ..QuerySub::new(serde_json::json!({"users": {}}), tx)
            },
        );

        // Mutation 1: confirmed with tx_id = 100 (should be cleaned up).
        state.pending_mutations.push(PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: vec![],
            tx_steps_json: Value::Null,
            tx_id: Some(100),
            confirmed_at: None,
            order: 1,
        });

        // Mutation 2: not yet confirmed (should be kept).
        state.pending_mutations.push(PendingMutation {
            event_id: 2,
            client_event_id: "e-2".to_string(),
            tx_steps: vec![],
            tx_steps_json: Value::Null,
            tx_id: None,
            confirmed_at: None,
            order: 2,
        });

        Reactor::cleanup_confirmed_mutations(&mut state);

        assert_eq!(
            state.pending_mutations.len(),
            1,
            "should keep only the unconfirmed mutation"
        );
        assert_eq!(
            state.pending_mutations[0].event_id, 2,
            "the remaining mutation should be event_id=2 (unconfirmed)"
        );
    }

    /// Ported from JS: "getLocalId always returns the same id"
    #[tokio::test]
    async fn get_local_id_returns_same_id() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);

        let id1 = reactor.get_local_id("test-name").await;
        let id2 = reactor.get_local_id("test-name").await;
        let id3 = reactor.get_local_id("test-name").await;

        assert_eq!(id1, id2, "same name should return same id");
        assert_eq!(id2, id3, "same name should return same id");

        // Different name should return different id.
        let id_other = reactor.get_local_id("other-name").await;
        assert_ne!(id1, id_other, "different name should return different id");
    }

    /// Connection status starts as Connecting before start() is called.
    #[test]
    fn connection_status_initial() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        assert_eq!(reactor.connection_status(), ConnectionStatus::Connecting);
    }

    /// Auth subscription starts as None (loading).
    #[test]
    fn auth_subscription_initial_none() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        let rx = reactor.subscribe_auth();
        assert!(rx.borrow().is_none(), "auth should start as None (loading)");
    }

    /// Stream event types cover data, done, and error.
    #[test]
    fn stream_event_variants() {
        let data = StreamEvent::Data("hello".to_string());
        let done = StreamEvent::Done;
        let err = StreamEvent::Error("oops".to_string());
        assert!(matches!(data, StreamEvent::Data(s) if s == "hello"));
        assert!(matches!(done, StreamEvent::Done));
        assert!(matches!(err, StreamEvent::Error(s) if s == "oops"));
    }

    /// MutationError carries event_id and message.
    #[test]
    fn mutation_error_fields() {
        let err = MutationError {
            event_id: 42,
            message: "forbidden".to_string(),
        };
        assert_eq!(err.event_id, 42);
        assert_eq!(err.message, "forbidden");
    }

    // -----------------------------------------------------------------------
    // Helper: build a Reactor with a dummy config (no real connection)
    // -----------------------------------------------------------------------

    fn dummy_reactor() -> Reactor {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        Reactor::new(config)
    }

    // -----------------------------------------------------------------------
    // Trinity-required tests for public Reactor methods
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn stop_completes_without_start() {
        let reactor = dummy_reactor();
        // stop() on a reactor that was never started should not panic.
        reactor.stop().await;
    }

    #[tokio::test]
    async fn unsubscribe_removes_query() {
        let reactor = dummy_reactor();
        let query = serde_json::json!({"todos": {}});
        // Subscribe first, then unsubscribe.
        let _rx = reactor.subscribe(query.clone()).await;
        reactor.unsubscribe(&query).await;
        // After unsubscribe, the query is removed from internal state.
        // Subscribing again should create a fresh subscription.
        let rx2 = reactor.subscribe(query).await;
        assert_eq!(
            *rx2.borrow(),
            QueryState::Loading,
            "fresh subscription should start as Loading"
        );
    }

    #[tokio::test]
    async fn ref_counted_unsubscribe_keeps_query_until_last_subscriber_leaves() {
        let reactor = dummy_reactor();
        let query = serde_json::json!({"todos": {}});
        let hash = ReactorState::query_hash(&query);

        let _rx1 = reactor.subscribe(query.clone()).await;
        let _rx2 = reactor.subscribe(query.clone()).await;
        assert_eq!(reactor.state.read().await.queries[&hash].ref_count, 2);

        // First unsubscribe only drops the count to 1 — query stays alive.
        reactor.unsubscribe(&query).await;
        assert_eq!(reactor.state.read().await.queries[&hash].ref_count, 1);

        // Second unsubscribe removes the query.
        reactor.unsubscribe(&query).await;
        assert!(!reactor.state.read().await.queries.contains_key(&hash));
    }

    #[tokio::test]
    async fn attrs_store_initially_none() {
        let reactor = dummy_reactor();
        assert!(
            reactor.attrs_store().await.is_none(),
            "attrs_store should be None before InitOk"
        );
    }

    #[tokio::test]
    async fn subscribe_topic_returns_receiver() {
        let reactor = dummy_reactor();
        let _rx = reactor.subscribe_topic("chat", "room-1", "typing").await;
        // The receiver should exist and be empty (no messages sent yet).
    }

    #[tokio::test]
    async fn session_id_initially_none() {
        let reactor = dummy_reactor();
        assert!(
            reactor.session_id().await.is_none(),
            "session_id should be None before InitOk"
        );
    }

    #[test]
    fn subscribe_connection_status_returns_receiver() {
        let reactor = dummy_reactor();
        let rx = reactor.subscribe_connection_status();
        assert_eq!(*rx.borrow(), ConnectionStatus::Connecting);
    }

    #[test]
    fn subscribe_auth_returns_receiver() {
        let reactor = dummy_reactor();
        let rx = reactor.subscribe_auth();
        assert!(rx.borrow().is_none(), "auth should start as None");
    }

    #[tokio::test]
    async fn subscribe_mutation_errors_returns_receiver_once() {
        let reactor = dummy_reactor();
        let rx1 = reactor.subscribe_mutation_errors().await;
        assert!(rx1.is_some(), "first call should return Some");
        let rx2 = reactor.subscribe_mutation_errors().await;
        assert!(
            rx2.is_none(),
            "second call should return None (already taken)"
        );
    }

    #[tokio::test]
    async fn get_presence_returns_none_without_data() {
        let reactor = dummy_reactor();
        let presence = reactor.get_presence("chat", "room-1").await;
        assert!(
            presence.is_none(),
            "presence should be None for unknown room"
        );
    }

    #[tokio::test]
    async fn start_write_stream_sends_message() {
        let reactor = dummy_reactor();
        // Without a running connection loop, the oneshot will never resolve.
        // We verify it does not panic and returns an error (channel closed).
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            reactor.start_write_stream("c-1", None),
        )
        .await;
        // Timeout is expected since no connection loop is draining the channel.
        assert!(result.is_err(), "should timeout without a running reactor");
    }

    #[tokio::test]
    async fn change_current_user_without_start_does_not_panic() {
        let reactor = dummy_reactor();
        reactor
            .change_current_user(Some("refresh-tok".into()))
            .await;
        assert!(reactor.session_id().await.is_none());
        assert!(reactor.attrs_store().await.is_none());
    }

    #[tokio::test]
    async fn join_room_with_presence_is_idempotent() {
        let reactor = dummy_reactor();
        let _rx = reactor
            .join_room_with_presence("chat", "r1", Some(serde_json::json!({"n": 1})))
            .await;
        let _rx2 = reactor.join_room("chat", "r1").await;
        assert!(reactor.get_presence("chat", "r1").await.is_none());
    }

    #[test]
    fn user_from_init_ok_prefers_auth_user() {
        let auth = serde_json::json!({"user": {"id": "u1"}, "admin?": false});
        let user = super::user_from_init_ok(None, Some(auth));
        assert_eq!(user.unwrap()["id"], "u1");
        assert!(super::user_from_init_ok(None, Some(serde_json::json!({"user": null}))).is_none());
    }

    #[test]
    fn apply_presence_edits_handles_add_replace_delete_arrays_and_malformed() {
        let mut doc = serde_json::json!({
            "p1": {"data": {"status": "ok", "items": ["a", "c"], "extra": 1}},
            "p2": {"data": {"status": "leaving"}}
        });
        let malformed = super::apply_presence_edits(
            &mut doc,
            &serde_json::json!([
                [["p1", "data", "items", 1], "+", "b"],
                [["p1", "data", "status"], "r", "busy"],
                [["p1", "data", "extra"], "-"],
                [["p1", "data", "items", 2], "-"],
                [["p2"], "-"],
                [["p3"], "+", {"data": {"status": "new"}}],
                [["p1"], "unknown-op", 1]
            ]),
        );
        assert_eq!(malformed, 1);
        assert_eq!(doc["p1"]["data"]["status"], "busy");
        assert_eq!(doc["p1"]["data"]["items"], serde_json::json!(["a", "b"]));
        assert!(doc["p1"]["data"].get("extra").is_none());
        assert!(doc.get("p2").is_none());
        assert_eq!(doc["p3"]["data"]["status"], "new");
    }

    #[test]
    fn mf1_recompute_skips_confirmed_mutation_at_or_below_processed_tx_id() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();
        let aid_id = "5a4f5a6d-ba83-4bf0-ae78-27a863300224";
        let aid_handle = "6a089759-2a2f-4898-9bb8-a7bc9f6f791a";
        let joe_id = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";

        // Server already processed tx 11, where another client overwrote joe's handle to "server-v2".
        let server_triples = vec![
            vec![
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(aid_id)),
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(2000)),
            ],
            vec![
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(aid_handle)),
                json_to_core_value(serde_json::json!("server-v2")),
                json_to_core_value(serde_json::json!(2000)),
            ],
        ];
        let server_store = store::create_store(&attrs_store, &server_triples, None, None);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.attrs_store = Some(attrs_store.clone());

        let q1 = serde_json::json!({"users": {}});
        let h1 = ReactorState::query_hash(&q1);
        let (tx1, _rx1) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            h1.clone(),
            QuerySub {
                processed_tx_id: Some(11),
                server_store: Some(server_store),
                ..QuerySub::new(q1, tx1)
            },
        );

        // Confirmed older mutation (tx_id = 10 <= processed_tx_id 11) still sitting in
        // pending_mutations (e.g. because another query lagged). It must NOT replay over v2.
        let steps = instaml::transform(
            &TransformCtx {
                attrs_store: &attrs_store,
                schema: None,
                stores: None,
            },
            &[tx("users", joe_id).update(val!({"handle": "stale-optimistic-v1"}))],
        );
        state.pending_mutations.push(PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: steps,
            tx_steps_json: Value::Null,
            tx_id: Some(10),
            confirmed_at: None,
            order: 1,
        });

        Reactor::recompute_queries_with_optimistic(&mut state);
        let data = state.queries[&h1]
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("query data");
        let handle = data["users"][0]["handle"].as_str().unwrap_or("");
        assert_eq!(
            handle, "server-v2",
            "confirmed mutation with tx_id <= processed_tx_id must not overwrite newer server data"
        );
    }

    // -----------------------------------------------------------------------
    // Cost of a recompute: counted, not timed
    // -----------------------------------------------------------------------

    const JOE_ID: &str = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";

    /// A state with the fixture's attribute catalog and one subscribed query,
    /// `{"users": {}}`, holding the fixture's rows as the server's result.
    fn state_with_users_query() -> (ReactorState, String, AttrsStore) {
        let attrs_store = load_zeneca_attrs();
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        let server_store = store::create_store(&attrs_store, &core_triples, None, None);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.attrs_store = Some(attrs_store.clone());

        let q = serde_json::json!({"users": {}});
        let hash = ReactorState::query_hash(&q);
        let (result_tx, _result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            hash.clone(),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(server_store),
                ..QuerySub::new(q, result_tx)
            },
        );
        (state, hash, attrs_store)
    }

    /// Queue a local write that sets fields on the fixture's user "joe".
    fn push_pending_update(
        state: &mut ReactorState,
        attrs_store: &AttrsStore,
        fields: instant_core::value::Value,
        tx_id: Option<i64>,
    ) {
        use instant_core::instatx::tx;
        let steps = instaml::transform(
            &TransformCtx {
                attrs_store,
                schema: None,
                stores: None,
            },
            &[tx("users", JOE_ID).update(fields)],
        );
        let event_id = state.next_event_id;
        state.next_event_id += 1;
        state.pending_mutations.push(PendingMutation {
            event_id,
            client_event_id: format!("e-{event_id}"),
            tx_steps: steps,
            tx_steps_json: Value::Null,
            tx_id,
            confirmed_at: None,
            order: event_id,
        });
    }

    /// `{name: text}`, the fields of one update.
    fn one_field(name: &str, text: &str) -> instant_core::value::Value {
        let mut map = std::collections::BTreeMap::new();
        map.insert(name.to_string(), instant_core::value::Value::from(text));
        instant_core::value::Value::Object(map)
    }

    /// The fixture user "joe" as the query's subscribers see him now.
    fn published_joe(state: &ReactorState, hash: &str) -> Value {
        let data = state.queries[hash]
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("query data");
        data["users"]
            .as_array()
            .expect("users")
            .iter()
            .find(|u| u["id"] == JOE_ID)
            .cloned()
            .expect("joe is in the result")
    }

    #[test]
    fn recompute_copies_the_store_once_however_many_writes_are_pending() {
        let (mut state, hash, attrs_store) = state_with_users_query();
        for i in 0..10 {
            let handle = format!("joe-{i}");
            push_pending_update(&mut state, &attrs_store, one_field("handle", &handle), None);
        }

        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);

        assert_eq!(
            instant_core::probe::store_copies(),
            1,
            "ten pending writes on one query: one working copy of its store"
        );
        assert_eq!(
            published_joe(&state, &hash)["handle"],
            "joe-9",
            "the writes apply in order"
        );
    }

    #[test]
    fn a_recompute_with_nothing_pending_borrows_the_servers_store() {
        use instant_core::val;
        let (mut state, hash, attrs_store) = state_with_users_query();

        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::store_copies(),
            0,
            "no pending write: the query reads the server's store where it is"
        );
        assert_eq!(published_joe(&state, &hash)["handle"], "joe");

        // A confirmed write the query's result already holds is not pending
        // for that query.
        state.queries.get_mut(&hash).expect("query").processed_tx_id = Some(7);
        push_pending_update(&mut state, &attrs_store, val!({"handle": "stale"}), Some(7));
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(instant_core::probe::store_copies(), 0);
        assert_eq!(published_joe(&state, &hash)["handle"], "joe");
    }

    #[test]
    fn recompute_copies_the_catalog_only_when_a_pending_write_changes_it() {
        use instant_core::val;
        let (mut state, hash, attrs_store) = state_with_users_query();

        // Nothing pending.
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(instant_core::probe::catalog_copies(), 0, "nothing pending");

        // Ten writes to attributes the catalog already has.
        for i in 0..10 {
            let handle = format!("joe-{i}");
            push_pending_update(&mut state, &attrs_store, one_field("handle", &handle), None);
        }
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::catalog_copies(),
            0,
            "pending writes that add no attribute"
        );

        // One write that adds an attribute: the query sees it on a copy of
        // the catalog, and the catalog the client holds is left as it was.
        push_pending_update(&mut state, &attrs_store, val!({"nickname": "jj"}), None);
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::catalog_copies(),
            1,
            "a pending write that adds an attribute"
        );
        let joe = published_joe(&state, &hash);
        assert_eq!(joe["nickname"], "jj");
        assert_eq!(joe["handle"], "joe-9");
        assert!(
            state
                .attrs_store
                .as_mut()
                .expect("catalog")
                .get_attr_by_fwd_ident("users", "nickname")
                .is_none(),
            "the client's catalog does not gain an attribute the server has not confirmed"
        );
    }

    // -----------------------------------------------------------------------
    // Confirmed writes that no refresh follows
    // -----------------------------------------------------------------------

    /// A clock a test moves by hand, and the hand.
    fn hand_clock() -> (Clock, Arc<std::sync::Mutex<Instant>>) {
        let now = Arc::new(std::sync::Mutex::new(Instant::now()));
        let read = now.clone();
        (Clock::new(move || *read.lock().unwrap()), now)
    }

    fn advance(now: &Arc<std::sync::Mutex<Instant>>, by: Duration) {
        *now.lock().unwrap() += by;
    }

    /// A state with one subscribed query whose result stays at tx 1, so no
    /// later write is ever "seen" by it: the case of a client that writes
    /// rows its own queries do not select.
    fn state_with_a_query_no_refresh_follows(
        options: &ClientOptions,
        clock: Clock,
    ) -> ReactorState {
        let mut state = ReactorState::with_options(
            ConnectionConfig {
                app_id: "test".to_string(),
                ws_uri: "ws://localhost:0".to_string(),
                refresh_token: None,
                admin_token: None,
            },
            options,
            clock,
        );
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            "q1".to_string(),
            QuerySub {
                processed_tx_id: Some(1),
                ..QuerySub::new(serde_json::json!({"users": {}}), tx)
            },
        );
        state
    }

    /// Hold one write; `confirmed_tx` is the tx-id the server confirmed it
    /// with just now, or `None` while it is still unconfirmed.
    fn hold_write(state: &mut ReactorState, confirmed_tx: Option<i64>) {
        let event_id = state.next_event_id;
        state.next_event_id += 1;
        let confirmed_at = confirmed_tx.map(|_| state.clock.now());
        state.pending_mutations.push(PendingMutation {
            event_id,
            client_event_id: format!("e-{event_id}"),
            tx_steps: vec![],
            tx_steps_json: Value::Null,
            tx_id: confirmed_tx,
            confirmed_at,
            order: event_id,
        });
    }

    /// Ported from JS `_cleanupPendingMutationsTimeout`, with the threshold
    /// at 0 as the JS tests set it.
    #[test]
    fn a_confirmed_write_is_dropped_after_the_keep_time_with_no_refresh() {
        let (clock, now) = hand_clock();
        let options =
            ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
        let mut state = state_with_a_query_no_refresh_follows(&options, clock);
        hold_write(&mut state, Some(100));

        advance(&now, Duration::from_secs(29));
        assert!(!Reactor::cleanup_confirmed_mutations(&mut state));
        assert_eq!(
            state.pending_mutations.len(),
            1,
            "29 s after confirmation: still held"
        );

        advance(&now, Duration::from_secs(2));
        assert!(Reactor::cleanup_confirmed_mutations(&mut state));
        assert!(
            state.pending_mutations.is_empty(),
            "31 s after confirmation and no refresh: the query is taken to be unaffected"
        );
    }

    /// Ported from JS: "we don't cleanup mutations we're still waiting on",
    /// for the keep-time rule.
    #[test]
    fn the_keep_time_never_drops_a_write_the_server_has_not_confirmed() {
        let (clock, now) = hand_clock();
        let options =
            ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
        let mut state = state_with_a_query_no_refresh_follows(&options, clock);
        hold_write(&mut state, Some(100));
        hold_write(&mut state, None);

        advance(&now, Duration::from_secs(3600));
        Reactor::cleanup_confirmed_mutations(&mut state);

        assert_eq!(state.pending_mutations.len(), 1);
        assert_eq!(
            state.pending_mutations[0].tx_id, None,
            "the unconfirmed write stays"
        );
    }

    /// With the default options the rule applies from 200 held writes, as in
    /// the TypeScript client, so the list cannot grow without limit.
    #[test]
    fn the_keep_time_applies_from_the_threshold_of_held_writes() {
        let (clock, now) = hand_clock();
        let mut state = state_with_a_query_no_refresh_follows(&ClientOptions::default(), clock);
        for i in 0..199 {
            hold_write(&mut state, Some(100 + i));
        }
        advance(&now, Duration::from_secs(31));

        Reactor::cleanup_confirmed_mutations(&mut state);
        assert_eq!(
            state.pending_mutations.len(),
            199,
            "below the threshold: held"
        );

        hold_write(&mut state, Some(1000));
        Reactor::cleanup_confirmed_mutations(&mut state);
        assert_eq!(
            state.pending_mutations.len(),
            1,
            "at the threshold: every write confirmed more than 30 s ago is dropped"
        );
        assert_eq!(state.pending_mutations[0].tx_id, Some(1000));
    }

    // -----------------------------------------------------------------------
    // Known gaps, recorded as tests that fail today. Each is ignored with
    // its reason; none is a statement of intended behavior.
    // -----------------------------------------------------------------------

    /// Hand one server message to the real handler. On a current-thread
    /// runtime it runs on the test's own thread, so the thread's counters in
    /// `instant_core::probe` see what it does.
    async fn deliver(reactor: &Reactor, message: ServerMessage) {
        let cx = SessionCtx {
            state: &reactor.state,
            status_tx: &reactor.status_tx,
            auth_tx: &reactor.auth_tx,
            mutation_error_tx: &reactor.mutation_error_tx,
            outgoing_tx: &reactor.outgoing_tx,
            options: &reactor.options,
            link: &reactor.link,
        };
        let transport = NativeTransport::never_connected();
        let frame = ServerFrame {
            client_event_id: None,
            message,
        };
        Reactor::handle_server_message(&cx, &transport, true, frame).await;
    }

    /// A reactor holding the fixture's rows for two queries, `{"users": {}}`
    /// and `{"bookshelves": {}}`, and one write to a user that the server
    /// confirmed as tx 101. Returns it with the server's whole result for
    /// the users query, as a refresh would carry it.
    async fn reactor_with_two_queries_and_a_confirmed_write() -> (Reactor, Value) {
        let (mut state, _users_hash, attrs_store) = state_with_users_query();
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Value> = serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .iter()
            .map(|t| {
                t.as_array()
                    .expect("triple")
                    .iter()
                    .cloned()
                    .map(json_to_core_value)
                    .collect()
            })
            .collect();
        let shelves = serde_json::json!({"bookshelves": {}});
        let (shelves_tx, _shelves_rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            ReactorState::query_hash(&shelves),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(store::create_store(&attrs_store, &core_triples, None, None)),
                ..QuerySub::new(shelves, shelves_tx)
            },
        );
        push_pending_update(
            &mut state,
            &attrs_store,
            one_field("handle", "joe2"),
            Some(101),
        );

        let reactor = dummy_reactor();
        *reactor.state.write().await = state;
        (reactor, wrap_triples(triples, vec![]))
    }

    fn refresh_of_users(result: Value) -> ServerMessage {
        ServerMessage::RefreshOk {
            computations: Some(serde_json::json!([{
                "instaql-query": {"users": {}},
                "instaql-result": result,
            }])),
            attrs: None,
            processed_tx_id: Some(101),
        }
    }

    #[tokio::test]
    #[ignore = "known cost: a refresh that follows a confirmed write runs every subscribed query again, because dropping the write's overlay may change any of them; running only the refreshed query needs a rule for which queries a write can change"]
    async fn a_refresh_after_a_confirmed_write_runs_only_the_query_it_refreshed() {
        let (reactor, users_result) = reactor_with_two_queries_and_a_confirmed_write().await;

        instant_core::probe::reset();
        deliver(&reactor, refresh_of_users(users_result)).await;

        assert_eq!(
            instant_core::probe::query_runs(),
            1,
            "the write touched users only, and only the users query was refreshed"
        );
    }

    #[tokio::test]
    #[ignore = "known cost: a refreshed query is rebuilt and run while the reactor's state lock is held for writing, so subscribe, transact and liveness wait for it; moving it out needs query stores that can be shared without a copy"]
    async fn the_state_lock_is_free_while_a_refreshed_query_runs() {
        let (reactor, users_result) = reactor_with_two_queries_and_a_confirmed_write().await;

        let lock_was_free = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = lock_was_free.clone();
        let state = reactor.state.clone();
        instant_core::probe::set_query_run_hook(Some(Box::new(move || {
            seen.lock().unwrap().push(state.try_read().is_ok());
        })));
        deliver(&reactor, refresh_of_users(users_result)).await;
        instant_core::probe::set_query_run_hook(None);

        let lock_was_free = lock_was_free.lock().unwrap().clone();
        assert!(!lock_was_free.is_empty(), "the refresh ran a query");
        assert!(
            lock_was_free.iter().all(|free| *free),
            "a reader could not take the state lock while a query ran: {lock_was_free:?}"
        );
    }

    #[tokio::test]
    #[ignore = "known gap: the server's page info is not kept, so a query with an `after` or `before` cursor resolves to no rows"]
    async fn a_query_with_an_after_cursor_returns_the_rows_the_server_sent_for_it() {
        let attrs = parse_attrs(&serde_json::json!([
            {"id": "a-notes-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f-notes-id", "notes", "id"], "unique?": true, "index?": true},
            {"id": "a-notes-title", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f-notes-title", "notes", "title"], "unique?": false, "index?": false},
        ]))
        .expect("attrs parse");

        // The page after note n2, two rows long.
        let q = serde_json::json!({"notes": {"$": {
            "first": 2,
            "after": ["n2", "a-notes-id", "n2", 1001],
        }}});
        let (result_tx, result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        let reactor = dummy_reactor();
        {
            let mut s = reactor.state.write().await;
            s.attrs_store = Some(attrs);
            s.queries.insert(
                ReactorState::query_hash(&q),
                QuerySub::new(q.clone(), result_tx),
            );
        }

        deliver(
            &reactor,
            ServerMessage::AddQueryOk {
                q: q.clone(),
                result: serde_json::json!([{
                    "data": {
                        "datalog-result": {"join-rows": [[
                            ["n3", "a-notes-id", "n3", 1002],
                            ["n3", "a-notes-title", "third", 1002],
                            ["n4", "a-notes-id", "n4", 1003],
                            ["n4", "a-notes-title", "fourth", 1003],
                        ]]},
                        "page-info": {"notes": {
                            "start-cursor": ["n3", "a-notes-id", "n3", 1002],
                            "end-cursor": ["n4", "a-notes-id", "n4", 1003],
                            "has-next-page?": false,
                            "has-previous-page?": true,
                        }},
                    },
                    "child-nodes": [],
                }]),
                processed_tx_id: Some(1),
                version: None,
            },
        )
        .await;

        let data = result_rx.borrow().clone().into_data().expect("query data");
        let titles: Vec<&str> = data["notes"]
            .as_array()
            .expect("notes")
            .iter()
            .filter_map(|n| n["title"].as_str())
            .collect();
        assert_eq!(titles, vec!["third", "fourth"]);
    }

    #[tokio::test]
    #[ignore = "known gap, open design question (takes 30 s of real time): a write the server has not confirmed within 30 s is dropped, connected or not; the TypeScript client keeps a write made while offline and reports it as enqueued"]
    async fn a_write_made_while_disconnected_is_still_held_after_30_s() {
        // Never started: there is no connection to confirm the write.
        let reactor = dummy_reactor();

        let _ = reactor
            .transact(serde_json::json!([[
                "add-triple",
                "n1",
                "a-notes-title",
                "x"
            ]]))
            .await;

        assert_eq!(
            reactor.liveness().await.pending_writes,
            1,
            "the write is kept to be sent when a connection opens"
        );
    }

    #[test]
    fn mf3_resolve_room_ack_does_not_fallback_to_room_id_when_event_id_present() {
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let mut pending = vec![PendingRoomAck {
            event_id: "final-2".to_string(),
            room_id: "mac".to_string(),
            tx,
        }];

        // Earlier unconfirmed heartbeat ack arrives with a DIFFERENT client-event-id.
        // Must NOT prematurely resolve "final-2".
        super::resolve_room_ack(&mut pending, Some("earlier-heartbeat-1"), "mac");
        assert_eq!(
            pending.len(),
            1,
            "mismatched client-event-id must not resolve another waiter for the same room"
        );
        assert!(rx.try_recv().is_err());

        // Matching client-event-id resolves it.
        super::resolve_room_ack(&mut pending, Some("final-2"), "mac");
        assert!(pending.is_empty());
        assert!(rx.try_recv().is_ok());

        // When client-event-id is None, fallback to room_id still works.
        let (tx2, mut rx2) = tokio::sync::oneshot::channel();
        pending.push(PendingRoomAck {
            event_id: "ev-3".to_string(),
            room_id: "mac".to_string(),
            tx: tx2,
        });
        super::resolve_room_ack(&mut pending, None, "mac");
        assert!(pending.is_empty());
        assert!(rx2.try_recv().is_ok());
    }

    #[test]
    fn sf5_apply_presence_edits_caps_array_padding_and_counts_invalid_segments() {
        let mut doc = serde_json::json!({});
        let malformed = super::apply_presence_edits(
            &mut doc,
            &serde_json::json!([
                [["p1", 10_001, "x"], "+", 1],
                [[true], "+", 1],
                [[null], "r", 1],
                [[{"bad": 1}], "-"]
            ]),
        );
        assert_eq!(
            malformed, 4,
            "oversized array index (>10_000) and invalid path segments must all count as malformed"
        );
        assert!(
            doc.get("p1").is_none() || doc["p1"].as_array().is_none_or(|a| a.len() <= 10_000),
            "oversized array index must not pad array past cap"
        );
    }

    #[tokio::test]
    async fn mf4_wait_for_attrs_waits_until_authenticated_not_just_attrs_present() {
        let reactor = dummy_reactor();
        {
            let mut s = reactor.state.write().await;
            s.attrs_store = Some(AttrsStore::new(HashMap::new(), None));
        }
        let _ = reactor.status_tx.send(ConnectionStatus::Opened);

        // Status is Opened (resume not finished yet): wait_for_attrs must NOT return Ok yet.
        let res = reactor
            .wait_for_attrs(std::time::Duration::from_millis(60))
            .await;
        assert!(
            matches!(res, Err(ClientError::AttrsNotReady)),
            "wait_for_attrs returned early while status was Opened"
        );

        // Once Authenticated is published, wait_for_attrs succeeds immediately.
        let _ = reactor.status_tx.send(ConnectionStatus::Authenticated);
        let ok = reactor
            .wait_for_attrs(std::time::Duration::from_millis(200))
            .await;
        assert!(ok.is_ok(), "wait_for_attrs should succeed once Authenticated");
    }

    #[test]
    fn sf5_canonical_json_sorts_object_keys_recursively() {
        let a = serde_json::json!({"todos": {"$": {"where": {"b": 2, "a": 1}}}});
        let b = serde_json::json!({"todos": {"$": {"where": {"a": 1, "b": 2}}}});
        assert_eq!(super::canonical_json(&a), super::canonical_json(&b));
        assert_eq!(ReactorState::query_hash(&a), ReactorState::query_hash(&b));
        assert_eq!(
            super::canonical_json(&a),
            r#"{"todos":{"$":{"where":{"a":1,"b":2}}}}"#
        );
    }

    #[test]
    fn mf1_r2_mark_refreshed_preserves_and_advances_processed_tx_id_monotonically() {
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        let mut sub = QuerySub::new(serde_json::json!({"todos": {}}), tx);
        assert_eq!(sub.processed_tx_id, None);

        sub.mark_refreshed(Some(102));
        assert_eq!(sub.processed_tx_id, Some(102));
        assert_eq!(sub.refreshes, 1);

        // A RefreshOk lacking `processed_tx_id` must NOT regress `Some(102)` back to `None`.
        sub.mark_refreshed(None);
        assert_eq!(
            sub.processed_tx_id,
            Some(102),
            "mark_refreshed(None) regressed processed_tx_id from Some(102) to None"
        );
        assert_eq!(sub.refreshes, 2);

        // An older `processed_tx_id` must NOT regress `Some(102)` backwards either.
        sub.mark_refreshed(Some(50));
        assert_eq!(
            sub.processed_tx_id,
            Some(102),
            "mark_refreshed(Some(50)) regressed processed_tx_id from Some(102)"
        );

        // A higher `processed_tx_id` advances monotonically.
        sub.mark_refreshed(Some(105));
        assert_eq!(sub.processed_tx_id, Some(105));
    }

    #[test]
    fn mf7_r2_malformed_patch_presence_warn_does_not_log_raw_payload_values() {
        use std::sync::{Arc, Mutex};

        struct FieldCollector(String);
        impl tracing::field::Visit for FieldCollector {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={:?} ", field.name(), value));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.push_str(&format!("{}={} ", field.name(), value));
            }
        }

        struct CaptureSubscriber(Arc<Mutex<Vec<String>>>);
        impl tracing::Subscriber for CaptureSubscriber {
            fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut collector = FieldCollector(String::new());
                event.record(&mut collector);
                self.0.lock().unwrap().push(collector.0);
            }
            fn enter(&self, _span: &tracing::span::Id) {}
            fn exit(&self, _span: &tracing::span::Id) {}
        }

        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let subscriber = CaptureSubscriber(captured.clone());
        let mut doc = serde_json::json!({});

        tracing::subscriber::with_default(subscriber, || {
            let malformed = super::apply_presence_edits(
                &mut doc,
                &serde_json::json!([
                    [["peer-1", 10_001], "+", {"secret_note": "PRIVATE-PRESENCE-VALUE-1"}],
                    [["peer-1", "data"], "bogus-op", {"secret_note": "PRIVATE-PRESENCE-VALUE-2"}],
                    {"not_an_array": "PRIVATE-PRESENCE-VALUE-3"}
                ]),
            );
            assert_eq!(malformed, 3);
            let malformed_root = super::apply_presence_edits(
                &mut doc,
                &serde_json::json!({"not_an_array": "PRIVATE-PRESENCE-VALUE-4"}),
            );
            assert_eq!(malformed_root, 1);
        });

        let joined = captured.lock().unwrap().join("\n");
        for needle in [
            "PRIVATE-PRESENCE-VALUE-1",
            "PRIVATE-PRESENCE-VALUE-2",
            "PRIVATE-PRESENCE-VALUE-3",
            "PRIVATE-PRESENCE-VALUE-4",
        ] {
            assert!(
                !joined.contains(needle),
                "malformed patch-presence warn leaked raw user presence payload `{needle}`: {joined}"
            );
        }
    }
}
