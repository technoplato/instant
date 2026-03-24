use crate::connection::{Backoff, ConnectionConfig, NativeTransport, Transport};
use crate::error::{ClientError, Result};
use crate::protocol::{ClientMessage, ServerMessage};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::instaql::{self, QueryCtx};
use instant_core::store;
use instant_core::value::OrderedFloat;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex, RwLock};

// ---------------------------------------------------------------------------
// Query subscription state
// ---------------------------------------------------------------------------

/// A registered query subscription.
struct QuerySub {
    /// The original query (e.g. `{"todos": {}}`).
    query: Value,
    /// Channel to send processed, user-facing results to subscribers.
    result: watch::Sender<Option<Value>>,
}

/// State of a pending transaction.
struct PendingTx {
    result_sender: tokio::sync::oneshot::Sender<Result<Option<i64>>>,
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
    pending_txs: Vec<PendingTx>,
    rooms: HashMap<String, RoomState>,
}

struct RoomState {
    room_type: String,
    room_id: String,
    presence: Option<Value>,
    presence_sender: watch::Sender<Option<Value>>,
    topic_senders: HashMap<String, mpsc::UnboundedSender<Value>>,
}

impl ReactorState {
    fn query_hash(q: &Value) -> String {
        let s = serde_json::to_string(q).unwrap_or_default();
        format!("{:x}", fnv_hash(s.as_bytes()))
    }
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
    if attrs_map.is_empty() {
        return None;
    }
    Some(AttrsStore::new(attrs_map, None))
}

/// Process a raw server result into user-facing JSON.
///
/// Pipeline: extract triples → create store → run instaql query.
/// Returns `{"todos": [{ id, text, done }, ...]}` shape.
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
pub struct Reactor {
    state: Arc<RwLock<ReactorState>>,
    shutdown_tx: Mutex<Option<mpsc::Sender<()>>>,
    /// Channel for sending outgoing messages to the server. The connection loop
    /// reads from this and writes to the WebSocket.
    outgoing_tx: mpsc::UnboundedSender<ClientMessage>,
    outgoing_rx: Mutex<Option<mpsc::UnboundedReceiver<ClientMessage>>>,
}

impl Reactor {
    /// Create a new Reactor with the given connection config.
    pub fn new(config: ConnectionConfig) -> Self {
        let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
        Self {
            state: Arc::new(RwLock::new(ReactorState {
                config,
                session_id: None,
                client_id: None,
                user: None,
                attrs_store: None,
                queries: HashMap::new(),
                pending_txs: Vec::new(),
                rooms: HashMap::new(),
            })),
            shutdown_tx: Mutex::new(None),
            outgoing_tx,
            outgoing_rx: Mutex::new(Some(outgoing_rx)),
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

        let state = self.state.clone();
        tokio::spawn(async move {
            let mut backoff = Backoff::new();
            loop {
                let config = {
                    let s = state.read().await;
                    s.config.clone()
                };

                match NativeTransport::connect(&config.ws_uri).await {
                    Ok((transport, mut rx)) => {
                        backoff.reset();

                        // Send init message
                        if let Err(_e) = transport.send(config.init_message()).await {
                            continue;
                        }

                        // Re-subscribe existing queries
                        {
                            let s = state.read().await;
                            for sub in s.queries.values() {
                                let msg = ClientMessage::AddQuery {
                                    q: sub.query.clone(),
                                    return_type: None,
                                };
                                let _ = transport.send(msg).await;
                            }
                            // Re-join rooms
                            for room in s.rooms.values() {
                                let msg = ClientMessage::JoinRoom {
                                    room_type: room.room_type.clone(),
                                    room_id: room.room_id.clone(),
                                };
                                let _ = transport.send(msg).await;
                            }
                        }

                        // Message processing loop
                        loop {
                            tokio::select! {
                                Some(server_msg) = rx.recv() => {
                                    Self::handle_server_message(&state, &transport, server_msg).await;
                                }
                                Some(out_msg) = outgoing_rx.recv() => {
                                    let _ = transport.send(out_msg).await;
                                }
                                _ = shutdown_rx.recv() => {
                                    let _ = transport.close().await;
                                    return;
                                }
                            }
                        }
                    }
                    Err(_e) => {
                        let delay = backoff.next_delay();
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = shutdown_rx.recv() => { return; }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    /// Stop the reactor and close the connection.
    pub async fn stop(&self) {
        let mut guard = self.shutdown_tx.lock().await;
        if let Some(tx) = guard.take() {
            let _ = tx.send(()).await;
        }
    }

    /// Subscribe to a query. Returns a watch receiver that updates when results change.
    ///
    /// If this is a new query, an `add-query` message is sent to the server so it
    /// begins streaming results for this query.
    pub async fn subscribe(&self, query: Value) -> watch::Receiver<Option<Value>> {
        let hash = ReactorState::query_hash(&query);
        let mut s = self.state.write().await;

        if let Some(sub) = s.queries.get(&hash) {
            return sub.result.subscribe();
        }

        let (tx, rx) = watch::channel(None);
        s.queries.insert(
            hash,
            QuerySub {
                query: query.clone(),
                result: tx,
            },
        );

        // Drop the lock before sending to avoid deadlock.
        drop(s);

        // Tell the server we want results for this query.
        let _ = self.outgoing_tx.send(ClientMessage::AddQuery {
            q: query,
            return_type: None,
        });

        rx
    }

    /// Unsubscribe from a query.
    pub async fn unsubscribe(&self, query: &Value) {
        let hash = ReactorState::query_hash(query);
        let mut s = self.state.write().await;
        s.queries.remove(&hash);

        drop(s);

        let _ = self.outgoing_tx.send(ClientMessage::RemoveQuery {
            q: query.clone(),
        });
    }

    /// Send a transaction and wait for the result.
    pub async fn transact(&self, tx_steps: Value) -> Result<Option<i64>> {
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        {
            let mut s = self.state.write().await;
            s.pending_txs.push(PendingTx {
                result_sender: result_tx,
            });
        }

        // Send the transact message to the server via the outgoing channel.
        let _ = self.outgoing_tx.send(ClientMessage::Transact {
            tx_steps,
        });

        result_rx
            .await
            .map_err(|_| ClientError::ConnectionClosed)?
    }

    /// Join a room and subscribe to presence updates.
    pub async fn join_room(
        &self,
        room_type: &str,
        room_id: &str,
    ) -> watch::Receiver<Option<Value>> {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;

        if let Some(room) = s.rooms.get(&key) {
            return room.presence_sender.subscribe();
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
            },
        );

        drop(s);

        let _ = self.outgoing_tx.send(ClientMessage::JoinRoom {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
        });

        rx
    }

    /// Leave a room.
    pub async fn leave_room(&self, room_type: &str, room_id: &str) {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;
        s.rooms.remove(&key);

        drop(s);

        let _ = self.outgoing_tx.send(ClientMessage::LeaveRoom {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
        });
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

        let room = s.rooms.entry(key).or_insert_with(|| RoomState {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            presence: None,
            presence_sender: watch::channel(None).0,
            topic_senders: HashMap::new(),
        });

        let (tx, rx) = mpsc::unbounded_channel();
        room.topic_senders.insert(topic.to_string(), tx);
        rx
    }

    /// Get the current session ID.
    pub async fn session_id(&self) -> Option<String> {
        self.state.read().await.session_id.clone()
    }

    /// Get the current authenticated user.
    pub async fn user(&self) -> Option<Value> {
        self.state.read().await.user.clone()
    }

    // -----------------------------------------------------------------------
    // Internal message handling
    // -----------------------------------------------------------------------

    async fn handle_server_message(
        state: &Arc<RwLock<ReactorState>>,
        _transport: &NativeTransport,
        msg: ServerMessage,
    ) {
        match msg {
            ServerMessage::InitOk {
                session_id,
                client_id,
                user,
                attrs,
            } => {
                let mut s = state.write().await;
                s.session_id = Some(session_id);
                s.client_id = client_id;
                s.user = user;

                // Store the attribute catalog so we can process query results.
                if let Some(attrs_val) = attrs {
                    if let Some(parsed) = parse_attrs(&attrs_val) {
                        s.attrs_store = Some(parsed);
                    }
                }
            }

            ServerMessage::AddQueryOk { q, result, .. } => {
                let hash = ReactorState::query_hash(&q);
                let mut s = state.write().await;

                // Extract page-info from the first result node if present.
                let page_info = result
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|node| node.get("data"))
                    .and_then(|data| data.get("page-info"))
                    .cloned();

                if let Some(ref mut attrs_store) = s.attrs_store {
                    // Full processing: triples → store → instaql → user-facing JSON
                    let processed = process_query_result(
                        attrs_store,
                        &q,
                        &result,
                        page_info.as_ref(),
                    );
                    if let Some(sub) = s.queries.get(&hash) {
                        let _ = sub.result.send(Some(processed));
                    }
                } else {
                    // No attrs yet — pass raw result as fallback.
                    // This shouldn't happen in normal operation since InitOk
                    // arrives before AddQueryOk.
                    if let Some(sub) = s.queries.get(&hash) {
                        let _ = sub.result.send(Some(result));
                    }
                }
            }

            ServerMessage::RefreshOk {
                computations,
                attrs,
                ..
            } => {
                let mut s = state.write().await;

                // Update attrs if the server sent new ones.
                if let Some(attrs_val) = attrs {
                    if let Some(parsed) = parse_attrs(&attrs_val) {
                        s.attrs_store = Some(parsed);
                    }
                }

                // Process each computation.
                if let Some(comps) = computations.and_then(|c| {
                    // computations can be an array or an object keyed by query hash
                    if c.is_array() {
                        Some(c)
                    } else if c.is_object() {
                        Some(c)
                    } else {
                        None
                    }
                }) {
                    if let Some(arr) = comps.as_array() {
                        // Array of {instaql-query, instaql-result, ...}
                        for comp in arr {
                            let query = match comp.get("instaql-query") {
                                Some(q) => q,
                                None => continue,
                            };
                            let result = match comp.get("instaql-result") {
                                Some(r) => r,
                                None => continue,
                            };

                            let hash = ReactorState::query_hash(query);

                            if let Some(ref mut attrs_store) = s.attrs_store {
                                let processed =
                                    process_query_result(attrs_store, query, result, None);
                                if let Some(sub) = s.queries.get(&hash) {
                                    let _ = sub.result.send(Some(processed));
                                }
                            }
                        }
                    } else if let Some(obj) = comps.as_object() {
                        // Object keyed by query hash → result
                        // (older protocol format, handle for compatibility)
                        for (hash, comp) in obj {
                            let query = match comp.get("instaql-query") {
                                Some(q) => q,
                                None => continue,
                            };
                            let result = match comp.get("instaql-result") {
                                Some(r) => r,
                                None => continue,
                            };

                            if let Some(ref mut attrs_store) = s.attrs_store {
                                let processed =
                                    process_query_result(attrs_store, query, result, None);
                                if let Some(sub) = s.queries.get(hash) {
                                    let _ = sub.result.send(Some(processed));
                                }
                            }
                        }
                    }
                }
            }

            ServerMessage::TransactOk { tx_id } => {
                let mut s = state.write().await;
                if let Some(pending) = s.pending_txs.pop() {
                    let _ = pending.result_sender.send(Ok(tx_id));
                }
            }

            ServerMessage::RefreshPresence {
                room_type,
                room_id,
                data,
            }
            | ServerMessage::PatchPresence {
                room_type,
                room_id,
                data,
            } => {
                let key = format!("{}:{}", room_type, room_id);
                let mut s = state.write().await;
                if let Some(room) = s.rooms.get_mut(&key) {
                    room.presence = Some(data.clone());
                    let _ = room.presence_sender.send(Some(data));
                }
            }

            ServerMessage::ServerBroadcast {
                room_type,
                room_id,
                topic,
                data,
            } => {
                let key = format!("{}:{}", room_type, room_id);
                let s = state.read().await;
                if let Some(room) = s.rooms.get(&key) {
                    if let Some(tx) = room.topic_senders.get(&topic) {
                        let _ = tx.send(data);
                    }
                }
            }

            ServerMessage::Error { message, .. } => {
                // Resolve any pending transactions with error
                let mut s = state.write().await;
                if let Some(pending) = s.pending_txs.pop() {
                    let _ = pending
                        .result_sender
                        .send(Err(ClientError::ServerError(message)));
                }
            }
        }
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
}
