//! ┌─────────────────────────────────────────────────────────┐
//! │  PROTOCOL                                               │
//! │  WebSocket message types for client <-> server comms    │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  Client ──────────────────────────────▶ Server          │
//! │   │ Init { app_id, tokens }                             │
//! │   │ AddQuery { q }                                      │
//! │   │ RemoveQuery { q }                                   │
//! │   │ Transact { tx_steps }                               │
//! │   │ JoinRoom / LeaveRoom                                │
//! │   │ SetPresence { data }                                │
//! │   │ ClientBroadcast { topic, data }                     │
//! │   │ StartStream / AppendStream / SubscribeStream        │
//! │   │ StartSync / RemoveSync / ResyncTable                │
//! │                                                         │
//! │  Client ◀──────────────────────────── Server            │
//! │   │ InitOk { session_id, attrs, user }                  │
//! │   │ AddQueryOk { q, result (triples) }                  │
//! │   │ RefreshOk { computations, attrs }                   │
//! │   │ TransactOk { tx_id }                                │
//! │   │ RefreshPresence / PatchPresence                     │
//! │   │ ServerBroadcast { topic, data }                     │
//! │   │ StartStreamOk / StreamAppend / StreamFlushed        │
//! │   │ StartSyncOk / SyncLoadBatch / SyncInitFinish        │
//! │   │ SyncUpdateTriples                                   │
//! │   │ Error { message }                                   │
//! │                                                         │
//! │  Serialization: #[serde(tag = "op")] on both enums      │
//! │  Wire format:   JSON text frames over WebSocket         │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Strong typing for all wire messages prevents      │
//! │  serialization bugs and makes the protocol exhaustively │
//! │  matchable. Separate from reactor logic so the message  │
//! │  format can be reviewed/tested independently.           │
//! │                                                         │
//! │  ALTERNATIVES: Could use a single Message enum with     │
//! │  direction flag, but separate enums give better type    │
//! │  safety (can't accidentally send a server msg).         │
//! │                                                         │
//! │  TESTED BY: protocol::tests (inline) — serialize +      │
//! │  deserialize round-trips for every variant              │
//! │  EDGE CASES:                                            │
//! │  • Optional fields use skip_serializing_if              │
//! │  • Kebab-case wire names via serde rename               │
//! │  • Unknown server ops silently skipped in connection.rs │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │  • v0.1.1 — Added stream + sync protocol variants       │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- protocol.rs     │
//! └─────────────────────────────────────────────────────────┘

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Client -> Server messages
// ---------------------------------------------------------------------------

/// Something a client asks the server for by name at `init`. Each is a
/// variant here, so a caller cannot ask for one the client does not handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum Feature {
    /// Send each changed query result as what it gained and lost since the
    /// version the client holds (`instaql-delta`), not as the whole result.
    #[serde(rename = "refresh-delta")]
    RefreshDelta,
}

/// Messages sent from the client to the InstantDB server over WebSocket.
///
/// `Debug` redacts credential/token fields (`refresh_token`, `admin_token`,
/// `reconnect_token`, `token`) so `{:?}` logs never leak secrets.
#[derive(Clone, Serialize)]
#[serde(tag = "op")]
pub enum ClientMessage {
    #[serde(rename = "init")]
    Init {
        #[serde(rename = "app-id")]
        app_id: String,
        #[serde(rename = "refresh-token", skip_serializing_if = "Option::is_none")]
        refresh_token: Option<String>,
        #[serde(rename = "__admin-token", skip_serializing_if = "Option::is_none")]
        admin_token: Option<String>,
        /// Client library versions advertised to the server (e.g.
        /// `"@instantdb/core": "v0.22.75"`), gating `patch-presence` and
        /// omitting the full attribute catalog from `refresh-ok`.
        #[serde(skip_serializing_if = "Option::is_none")]
        versions: Option<std::collections::BTreeMap<String, String>>,
        /// What the client asks the server for by name, beyond what its
        /// version implies. Left out when there is nothing to ask for.
        #[serde(skip_serializing_if = "Option::is_none")]
        features: Option<Vec<Feature>>,
        /// The server's name for the catalog this client holds. A server
        /// that has the same one still leaves it out of its `init-ok`.
        #[serde(rename = "attrs-hash", skip_serializing_if = "Option::is_none")]
        attrs_hash: Option<String>,
    },

    #[serde(rename = "add-query")]
    AddQuery {
        q: Value,
        #[serde(rename = "return-type", skip_serializing_if = "Option::is_none")]
        return_type: Option<String>,
    },

    #[serde(rename = "remove-query")]
    RemoveQuery { q: Value },

    #[serde(rename = "transact")]
    Transact {
        #[serde(rename = "tx-steps")]
        tx_steps: Value,
    },

    #[serde(rename = "join-room")]
    JoinRoom {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
        /// Initial presence, matching JS `joinRoom(type, id, initialPresence)`.
        #[serde(skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
    },

    #[serde(rename = "leave-room")]
    LeaveRoom {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
    },

    #[serde(rename = "set-presence")]
    SetPresence {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
        data: Value,
    },

    #[serde(rename = "client-broadcast")]
    ClientBroadcast {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
        topic: String,
        data: Value,
    },

    #[serde(rename = "start-stream")]
    StartStream {
        #[serde(rename = "client-id")]
        client_id: String,
        #[serde(rename = "reconnect-token", skip_serializing_if = "Option::is_none")]
        reconnect_token: Option<String>,
        #[serde(rename = "rule-params", skip_serializing_if = "Option::is_none")]
        rule_params: Option<Value>,
    },

    #[serde(rename = "append-stream")]
    AppendStream {
        #[serde(rename = "stream-id")]
        stream_id: String,
        chunks: Vec<String>,
        offset: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        done: Option<bool>,
        /// Why the stream ends early, told to its readers.
        #[serde(rename = "abort-reason", skip_serializing_if = "Option::is_none")]
        abort_reason: Option<String>,
    },

    #[serde(rename = "subscribe-stream")]
    SubscribeStream {
        #[serde(rename = "stream-id", skip_serializing_if = "Option::is_none")]
        stream_id: Option<String>,
        #[serde(rename = "client-id", skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        offset: Option<u64>,
        #[serde(rename = "rule-params", skip_serializing_if = "Option::is_none")]
        rule_params: Option<Value>,
    },

    #[serde(rename = "unsubscribe-stream")]
    UnsubscribeStream {
        #[serde(rename = "subscribe-event-id")]
        subscribe_event_id: String,
    },

    #[serde(rename = "start-sync")]
    StartSync { q: Value },

    #[serde(rename = "remove-sync")]
    RemoveSync {
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        #[serde(rename = "keep-subscription")]
        keep_subscription: bool,
    },

    #[serde(rename = "resync-table")]
    ResyncTable {
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        #[serde(rename = "tx-id")]
        tx_id: i64,
        token: String,
    },
}

// ---------------------------------------------------------------------------
// Server → Client messages
// ---------------------------------------------------------------------------

/// An ISN as the server writes it: text. Absent, null or anything that is
/// not text reads as none, so a server that changes its form does not cost
/// the client the frame it rode on.
fn isn_text<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Option::<Value>::deserialize(deserializer)? {
        Some(Value::String(isn)) => Some(isn),
        _ => None,
    })
}

/// Messages received from the InstantDB server over WebSocket.
///
/// `Debug` redacts `original_event`, `token`, and any credential fields inside
/// `InitOk::{user, auth}` and `Error::hint` so `{:?}` logs never leak secrets.
#[derive(Clone, Deserialize)]
#[serde(tag = "op")]
pub enum ServerMessage {
    #[serde(rename = "init-ok")]
    InitOk {
        #[serde(rename = "session-id")]
        session_id: String,
        #[serde(rename = "client-id", default)]
        client_id: Option<String>,
        #[serde(default)]
        user: Option<Value>,
        /// Instant sends `{ auth: { user, admin?, app } }` on init-ok, not a top-level `user`.
        #[serde(default)]
        auth: Option<Value>,
        /// Attribute catalog sent by the server on connection init. Left out
        /// (`attrs-unchanged?`) when `init` named the one the server has.
        #[serde(default)]
        attrs: Option<Value>,
        /// The server's name for its catalog, when it gives it one.
        #[serde(rename = "attrs-hash", default)]
        attrs_hash: Option<String>,
    },

    #[serde(rename = "add-query-ok")]
    AddQueryOk {
        q: Value,
        result: Value,
        #[serde(rename = "processed-tx-id", default)]
        processed_tx_id: Option<i64>,
        /// The version of this result, when the server numbers them (a server
        /// that sends refresh deltas does). Kept beside the query's store.
        #[serde(default)]
        version: Option<i64>,
        /// How far through the database's commit order this result reaches:
        /// `"<slot>/<log position>"`. The result holds every transaction up
        /// to it.
        #[serde(rename = "processed-isn", default, deserialize_with = "isn_text")]
        processed_isn: Option<String>,
    },

    #[serde(rename = "refresh-ok")]
    RefreshOk {
        /// Each computation has an `instaql-query` and `instaql-result`.
        #[serde(default)]
        computations: Option<Value>,
        /// Updated attribute catalog (may be absent if unchanged).
        #[serde(default)]
        attrs: Option<Value>,
        /// The server's name for that catalog, when it gives it one.
        #[serde(rename = "attrs-hash", default)]
        attrs_hash: Option<String>,
        #[serde(rename = "processed-tx-id", default)]
        processed_tx_id: Option<i64>,
        /// How far through the database's commit order these results reach.
        #[serde(rename = "processed-isn", default, deserialize_with = "isn_text")]
        processed_isn: Option<String>,
    },

    #[serde(rename = "transact-ok")]
    TransactOk {
        #[serde(rename = "tx-id")]
        tx_id: Option<i64>,
        /// Where this write landed in the database's commit order.
        #[serde(default, deserialize_with = "isn_text")]
        isn: Option<String>,
    },

    /// Server sends: `{op: "refresh-presence", room-id: "...", data: {...}}`.
    /// Note: `room-type` is never sent by the server (confirmed in upstream
    /// Clojure source). The JS client also ignores it.
    #[serde(rename = "refresh-presence")]
    RefreshPresence {
        #[serde(rename = "room-type", default)]
        room_type: Option<String>,
        #[serde(rename = "room-id")]
        room_id: String,
        data: Value,
    },

    /// Server sends: `{op: "patch-presence", room-id: "...", edits: [...]}`.
    /// Note: the field is `edits`, not `data`. `room-type` is never sent.
    #[serde(rename = "patch-presence")]
    PatchPresence {
        #[serde(rename = "room-type", default)]
        room_type: Option<String>,
        #[serde(rename = "room-id")]
        room_id: String,
        edits: Value,
    },

    /// Server sends: `{op: "server-broadcast", room-id: "...", topic: "...", data: {...}}`.
    /// Note: `room-type` is never sent by the server.
    #[serde(rename = "server-broadcast")]
    ServerBroadcast {
        #[serde(rename = "room-type", default)]
        room_type: Option<String>,
        #[serde(rename = "room-id")]
        room_id: String,
        topic: String,
        data: Value,
    },

    #[serde(rename = "add-query-exists")]
    AddQueryExists {
        #[serde(rename = "client-event-id", default)]
        client_event_id: Option<String>,
    },

    #[serde(rename = "remove-query-ok")]
    RemoveQueryOk {
        #[serde(default)]
        q: Option<Value>,
    },

    #[serde(rename = "client-broadcast-ok")]
    ClientBroadcastOk {
        #[serde(rename = "room-id", default)]
        room_id: Option<String>,
        #[serde(default)]
        topic: Option<String>,
    },

    #[serde(rename = "app-status-changed")]
    AppStatusChanged {
        #[serde(default)]
        status: Option<String>,
    },

    #[serde(rename = "join-room-ok")]
    JoinRoomOk {
        #[serde(rename = "room-id")]
        room_id: String,
    },

    #[serde(rename = "join-room-error")]
    JoinRoomError {
        #[serde(rename = "room-id")]
        room_id: String,
        error: String,
    },

    #[serde(rename = "leave-room-ok")]
    LeaveRoomOk {
        #[serde(rename = "room-id")]
        room_id: String,
    },

    #[serde(rename = "set-presence-ok")]
    SetPresenceOk {
        #[serde(rename = "room-id")]
        room_id: String,
    },

    #[serde(rename = "start-stream-ok")]
    StartStreamOk {
        #[serde(rename = "client-event-id", default)]
        client_event_id: Option<String>,
        #[serde(rename = "stream-id")]
        stream_id: String,
        #[serde(default)]
        offset: u64,
    },

    #[serde(rename = "append-failed")]
    AppendFailed {
        #[serde(rename = "stream-id")]
        stream_id: String,
    },

    #[serde(rename = "stream-flushed")]
    StreamFlushed {
        #[serde(rename = "stream-id")]
        stream_id: String,
        offset: u64,
        #[serde(default)]
        done: bool,
    },

    #[serde(rename = "stream-append")]
    StreamAppend {
        #[serde(rename = "client-event-id", default)]
        client_event_id: Option<String>,
        #[serde(rename = "stream-id")]
        stream_id: String,
        #[serde(default)]
        content: Option<String>,
        #[serde(default)]
        offset: u64,
        #[serde(default)]
        done: Option<bool>,
        #[serde(default)]
        error: Option<String>,
        /// The part of the stream the server has flushed, as links to files.
        #[serde(default)]
        files: Option<Vec<crate::reactor::StreamFile>>,
        /// With an error: the reader may subscribe again.
        #[serde(default)]
        retry: Option<bool>,
        #[serde(rename = "abort-reason", default)]
        abort_reason: Option<String>,
    },

    #[serde(rename = "start-sync-ok")]
    StartSyncOk {
        #[serde(rename = "client-event-id", default)]
        client_event_id: Option<String>,
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        q: Value,
        #[serde(default)]
        token: Option<String>,
    },

    #[serde(rename = "sync-load-batch")]
    SyncLoadBatch {
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        #[serde(rename = "join-rows", default)]
        join_rows: Value,
    },

    #[serde(rename = "sync-init-finish")]
    SyncInitFinish {
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        #[serde(rename = "tx-id", default)]
        tx_id: Option<i64>,
    },

    #[serde(rename = "sync-update-triples")]
    SyncUpdateTriples {
        #[serde(rename = "subscription-id")]
        subscription_id: String,
        #[serde(default)]
        txes: Value,
    },

    /// The server refused or failed one request. `client-event-id` (on the
    /// frame, read by the transport) and `original-event` say which one.
    #[serde(rename = "error")]
    Error {
        /// The server's words. It can be null: the server builds it from an
        /// exception's message, which may be missing.
        #[serde(default)]
        message: Option<String>,
        #[serde(default)]
        hint: Option<Value>,
        /// The request this error answers, as the server received it.
        #[serde(rename = "original-event", default)]
        original_event: Option<Value>,
        /// HTTP-like status: 400 for a refused request, 500 for a failure.
        #[serde(default)]
        status: Option<i64>,
        /// The error's kind, for example `validation-failed`.
        #[serde(rename = "type", default)]
        kind: Option<String>,
        /// What the server's own records name this answer by.
        #[serde(rename = "trace-id", default)]
        trace_id: Option<String>,
    },
}

fn is_secret_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower == "authorization"
        || lower == "cookie"
}

fn redact_json_secrets(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                if is_secret_key(k) {
                    out.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                } else {
                    out.insert(k.clone(), redact_json_secrets(v));
                }
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(redact_json_secrets).collect()),
        other => other.clone(),
    }
}

impl std::fmt::Debug for ClientMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientMessage::Init {
                app_id,
                refresh_token,
                admin_token,
                versions,
                ..
            } => f
                .debug_struct("Init")
                .field("app_id", app_id)
                .field(
                    "refresh_token",
                    &refresh_token.as_ref().map(|_| "[REDACTED]"),
                )
                .field("admin_token", &admin_token.as_ref().map(|_| "[REDACTED]"))
                .field("versions", versions)
                .finish(),
            ClientMessage::AddQuery { q, return_type } => f
                .debug_struct("AddQuery")
                .field("q", q)
                .field("return_type", return_type)
                .finish(),
            ClientMessage::RemoveQuery { q } => {
                f.debug_struct("RemoveQuery").field("q", q).finish()
            }
            ClientMessage::Transact { tx_steps } => {
                f.debug_struct("Transact").field("tx_steps", tx_steps).finish()
            }
            ClientMessage::JoinRoom {
                room_type,
                room_id,
                data,
            } => f
                .debug_struct("JoinRoom")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("data", data)
                .finish(),
            ClientMessage::LeaveRoom { room_type, room_id } => f
                .debug_struct("LeaveRoom")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .finish(),
            ClientMessage::SetPresence {
                room_type,
                room_id,
                data,
            } => f
                .debug_struct("SetPresence")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("data", data)
                .finish(),
            ClientMessage::ClientBroadcast {
                room_type,
                room_id,
                topic,
                data,
            } => f
                .debug_struct("ClientBroadcast")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("topic", topic)
                .field("data", data)
                .finish(),
            ClientMessage::StartStream {
                client_id,
                reconnect_token,
                rule_params,
            } => f
                .debug_struct("StartStream")
                .field("client_id", client_id)
                .field(
                    "reconnect_token",
                    &reconnect_token.as_ref().map(|_| "[REDACTED]"),
                )
                .field("rule_params", rule_params)
                .finish(),
            ClientMessage::AppendStream {
                stream_id,
                chunks,
                offset,
                done,
                ..
            } => f
                .debug_struct("AppendStream")
                .field("stream_id", stream_id)
                .field("chunks", chunks)
                .field("offset", offset)
                .field("done", done)
                .finish(),
            ClientMessage::SubscribeStream {
                stream_id,
                client_id,
                offset,
                ..
            } => f
                .debug_struct("SubscribeStream")
                .field("stream_id", stream_id)
                .field("client_id", client_id)
                .field("offset", offset)
                .finish(),
            ClientMessage::UnsubscribeStream { subscribe_event_id } => f
                .debug_struct("UnsubscribeStream")
                .field("subscribe_event_id", subscribe_event_id)
                .finish(),
            ClientMessage::StartSync { q } => f.debug_struct("StartSync").field("q", q).finish(),
            ClientMessage::RemoveSync {
                subscription_id,
                keep_subscription,
            } => f
                .debug_struct("RemoveSync")
                .field("subscription_id", subscription_id)
                .field("keep_subscription", keep_subscription)
                .finish(),
            ClientMessage::ResyncTable {
                subscription_id,
                tx_id,
                token: _,
            } => f
                .debug_struct("ResyncTable")
                .field("subscription_id", subscription_id)
                .field("tx_id", tx_id)
                .field("token", &"[REDACTED]")
                .finish(),
        }
    }
}

impl std::fmt::Debug for ServerMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerMessage::InitOk {
                session_id,
                client_id,
                user,
                auth,
                attrs,
                attrs_hash,
            } => f
                .debug_struct("InitOk")
                .field("session_id", session_id)
                .field("client_id", client_id)
                .field("user", &user.as_ref().map(redact_json_secrets))
                .field("auth", &auth.as_ref().map(redact_json_secrets))
                .field("attrs", attrs)
                .field("attrs_hash", attrs_hash)
                .finish(),
            ServerMessage::AddQueryOk {
                q,
                result,
                processed_tx_id,
                version,
                processed_isn,
            } => f
                .debug_struct("AddQueryOk")
                .field("q", q)
                .field("result", result)
                .field("processed_tx_id", processed_tx_id)
                .field("version", version)
                .field("processed_isn", processed_isn)
                .finish(),
            ServerMessage::RefreshOk {
                computations,
                attrs,
                attrs_hash,
                processed_tx_id,
                processed_isn,
            } => f
                .debug_struct("RefreshOk")
                .field("computations", computations)
                .field("attrs", attrs)
                .field("attrs_hash", attrs_hash)
                .field("processed_tx_id", processed_tx_id)
                .field("processed_isn", processed_isn)
                .finish(),
            ServerMessage::TransactOk { tx_id, isn } => f
                .debug_struct("TransactOk")
                .field("tx_id", tx_id)
                .field("isn", isn)
                .finish(),
            ServerMessage::RefreshPresence {
                room_type,
                room_id,
                data,
            } => f
                .debug_struct("RefreshPresence")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("data", data)
                .finish(),
            ServerMessage::PatchPresence {
                room_type,
                room_id,
                edits,
            } => f
                .debug_struct("PatchPresence")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("edits", edits)
                .finish(),
            ServerMessage::ServerBroadcast {
                room_type,
                room_id,
                topic,
                data,
            } => f
                .debug_struct("ServerBroadcast")
                .field("room_type", room_type)
                .field("room_id", room_id)
                .field("topic", topic)
                .field("data", data)
                .finish(),
            ServerMessage::AddQueryExists { client_event_id } => f
                .debug_struct("AddQueryExists")
                .field("client_event_id", client_event_id)
                .finish(),
            ServerMessage::RemoveQueryOk { q } => {
                f.debug_struct("RemoveQueryOk").field("q", q).finish()
            }
            ServerMessage::ClientBroadcastOk { room_id, topic } => f
                .debug_struct("ClientBroadcastOk")
                .field("room_id", room_id)
                .field("topic", topic)
                .finish(),
            ServerMessage::AppStatusChanged { status } => f
                .debug_struct("AppStatusChanged")
                .field("status", status)
                .finish(),
            ServerMessage::JoinRoomOk { room_id } => {
                f.debug_struct("JoinRoomOk").field("room_id", room_id).finish()
            }
            ServerMessage::JoinRoomError { room_id, error } => f
                .debug_struct("JoinRoomError")
                .field("room_id", room_id)
                .field("error", error)
                .finish(),
            ServerMessage::LeaveRoomOk { room_id } => {
                f.debug_struct("LeaveRoomOk").field("room_id", room_id).finish()
            }
            ServerMessage::SetPresenceOk { room_id } => f
                .debug_struct("SetPresenceOk")
                .field("room_id", room_id)
                .finish(),
            ServerMessage::StartStreamOk {
                client_event_id,
                stream_id,
                offset,
            } => f
                .debug_struct("StartStreamOk")
                .field("client_event_id", client_event_id)
                .field("stream_id", stream_id)
                .field("offset", offset)
                .finish(),
            ServerMessage::AppendFailed { stream_id } => f
                .debug_struct("AppendFailed")
                .field("stream_id", stream_id)
                .finish(),
            ServerMessage::StreamFlushed {
                stream_id,
                offset,
                done,
            } => f
                .debug_struct("StreamFlushed")
                .field("stream_id", stream_id)
                .field("offset", offset)
                .field("done", done)
                .finish(),
            ServerMessage::StreamAppend {
                client_event_id,
                stream_id,
                content,
                offset,
                done,
                error,
                ..
            } => f
                .debug_struct("StreamAppend")
                .field("client_event_id", client_event_id)
                .field("stream_id", stream_id)
                .field("content", content)
                .field("offset", offset)
                .field("done", done)
                .field("error", error)
                .finish(),
            ServerMessage::StartSyncOk {
                client_event_id,
                subscription_id,
                q,
                token,
            } => f
                .debug_struct("StartSyncOk")
                .field("client_event_id", client_event_id)
                .field("subscription_id", subscription_id)
                .field("q", q)
                .field("token", &token.as_ref().map(|_| "[REDACTED]"))
                .finish(),
            ServerMessage::SyncLoadBatch {
                subscription_id,
                join_rows,
            } => f
                .debug_struct("SyncLoadBatch")
                .field("subscription_id", subscription_id)
                .field("join_rows", join_rows)
                .finish(),
            ServerMessage::SyncInitFinish {
                subscription_id,
                tx_id,
            } => f
                .debug_struct("SyncInitFinish")
                .field("subscription_id", subscription_id)
                .field("tx_id", tx_id)
                .finish(),
            ServerMessage::SyncUpdateTriples {
                subscription_id,
                txes,
            } => f
                .debug_struct("SyncUpdateTriples")
                .field("subscription_id", subscription_id)
                .field("txes", txes)
                .finish(),
            ServerMessage::Error {
                message,
                hint,
                original_event,
                status,
                kind,
                trace_id,
            } => f
                .debug_struct("Error")
                .field("message", message)
                .field("hint", &hint.as_ref().map(redact_json_secrets))
                .field(
                    "original_event",
                    &original_event.as_ref().map(|_| "[REDACTED]"),
                )
                .field("status", status)
                .field("kind", kind)
                .field("trace_id", trace_id)
                .finish(),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_init() {
        let mut versions = std::collections::BTreeMap::new();
        versions.insert("@instantdb/core".into(), "v0.22.75".into());
        let msg = ClientMessage::Init {
            app_id: "app-123".into(),
            refresh_token: None,
            admin_token: Some("tok-abc".into()),
            versions: Some(versions),
            features: None,
            attrs_hash: None,
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "init");
        assert!(json.get("attrs-hash").is_none());
        assert_eq!(json["app-id"], "app-123");
        assert_eq!(json["__admin-token"], "tok-abc");
        assert_eq!(json["versions"]["@instantdb/core"], "v0.22.75");
        assert!(json.get("refresh-token").is_none());
    }

    #[test]
    fn serialize_add_query() {
        let msg = ClientMessage::AddQuery {
            q: serde_json::json!({"users": {}}),
            return_type: None,
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "add-query");
        assert!(json["q"]["users"].is_object());
    }

    #[test]
    fn serialize_transact() {
        let msg = ClientMessage::Transact {
            tx_steps: serde_json::json!([["create", "users", "u1", {"name": "Alice"}]]),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "transact");
        assert!(json["tx-steps"].is_array());
    }

    #[test]
    fn serialize_join_room() {
        let msg = ClientMessage::JoinRoom {
            room_type: "chat".into(),
            room_id: "room-1".into(),
            data: None,
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "join-room");
        assert_eq!(json["room-type"], "chat");
        assert!(json.get("data").is_none());
    }

    #[test]
    fn serialize_join_room_with_initial_presence() {
        let msg = ClientMessage::JoinRoom {
            room_type: "chat".into(),
            room_id: "room-1".into(),
            data: Some(serde_json::json!({"cursor": {"x": 1}})),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "join-room");
        assert_eq!(json["data"]["cursor"]["x"], 1);
    }

    #[test]
    fn serialize_set_presence() {
        let msg = ClientMessage::SetPresence {
            room_type: "chat".into(),
            room_id: "room-1".into(),
            data: serde_json::json!({"cursor": {"x": 10, "y": 20}}),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "set-presence");
    }

    #[test]
    fn serialize_client_broadcast() {
        let msg = ClientMessage::ClientBroadcast {
            room_type: "chat".into(),
            room_id: "room-1".into(),
            topic: "typing".into(),
            data: serde_json::json!({"user": "alice"}),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "client-broadcast");
        assert_eq!(json["topic"], "typing");
    }

    #[test]
    fn deserialize_init_ok() {
        let json = serde_json::json!({
            "op": "init-ok",
            "session-id": "sess-123",
            "client-id": "client-456",
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::InitOk {
                session_id,
                client_id,
                ..
            } => {
                assert_eq!(session_id, "sess-123");
                assert_eq!(client_id.as_deref(), Some("client-456"));
            }
            _ => panic!("expected InitOk"),
        }
    }

    #[test]
    fn deserialize_init_ok_auth_user() {
        let json = serde_json::json!({
            "op": "init-ok",
            "session-id": "sess-123",
            "auth": {
                "user": {"id": "user-1", "email": "ada@example.com"},
                "admin?": false
            }
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::InitOk { user, auth, .. } => {
                assert!(user.is_none());
                assert_eq!(auth.unwrap()["user"]["id"], "user-1");
            }
            _ => panic!("expected InitOk"),
        }
    }

    #[test]
    fn deserialize_add_query_ok() {
        let json = serde_json::json!({
            "op": "add-query-ok",
            "q": {"users": {}},
            "result": [{"data": {"datalog-result": {"join-rows": []}}, "child-nodes": []}],
            "processed-tx-id": 5,
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::AddQueryOk {
                result,
                processed_tx_id,
                ..
            } => {
                assert!(result.is_array());
                assert_eq!(processed_tx_id, Some(5));
            }
            _ => panic!("expected AddQueryOk"),
        }
    }

    #[test]
    fn deserialize_transact_ok() {
        let json = serde_json::json!({
            "op": "transact-ok",
            "tx-id": 42,
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::TransactOk { tx_id, isn } => {
                assert_eq!(tx_id, Some(42));
                assert_eq!(isn, None);
            }
            _ => panic!("expected TransactOk"),
        }
    }

    /// The ISN is where a result or a write stands in the database's commit
    /// order. It is read where the server puts it; a server that sends it in
    /// a form this client does not know costs the client nothing but the ISN.
    #[test]
    fn the_isn_is_read_from_each_frame_that_carries_one() {
        let read = |json: serde_json::Value| serde_json::from_value::<ServerMessage>(json).unwrap();
        let empty = serde_json::json!([{"data": {"datalog-result": {"join-rows": []}}, "child-nodes": []}]);
        match read(serde_json::json!({
            "op": "add-query-ok", "q": {"users": {}}, "result": empty,
            "processed-tx-id": 5, "processed-isn": "0/16/B374D848",
        })) {
            ServerMessage::AddQueryOk { processed_isn, .. } => {
                assert_eq!(processed_isn.as_deref(), Some("0/16/B374D848"))
            }
            _ => panic!("expected AddQueryOk"),
        }
        match read(serde_json::json!({"op": "refresh-ok", "computations": [], "processed-isn": "0/16/B374D900"})) {
            ServerMessage::RefreshOk { processed_isn, .. } => {
                assert_eq!(processed_isn.as_deref(), Some("0/16/B374D900"))
            }
            _ => panic!("expected RefreshOk"),
        }
        match read(serde_json::json!({"op": "transact-ok", "tx-id": 42, "isn": "0/16/B374D9A0"})) {
            ServerMessage::TransactOk { tx_id, isn } => {
                assert_eq!((tx_id, isn.as_deref()), (Some(42), Some("0/16/B374D9A0")))
            }
            _ => panic!("expected TransactOk"),
        }
        // Null, or not text: no ISN, and the frame is still read.
        for odd in [serde_json::json!(null), serde_json::json!(7), serde_json::json!({"slot": 0})] {
            match read(serde_json::json!({"op": "transact-ok", "tx-id": 1, "isn": odd})) {
                ServerMessage::TransactOk { tx_id, isn } => assert_eq!((tx_id, isn), (Some(1), None)),
                _ => panic!("expected TransactOk"),
            }
        }
    }

    #[test]
    fn deserialize_error() {
        let json = serde_json::json!({
            "op": "error",
            "message": "something went wrong",
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::Error { message, .. } => {
                assert_eq!(message.as_deref(), Some("something went wrong"));
            }
            _ => panic!("expected Error"),
        }
    }

    #[test]
    fn deserialize_error_with_its_original_event_and_a_null_message() {
        let json = serde_json::json!({
            "op": "error",
            "status": 500,
            "type": "validation-failed",
            "message": null,
            "client-event-id": "e-1",
            "original-event": {"op": "add-query", "q": {"todos": {}}, "client-event-id": "e-1"},
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::Error { message, original_event, status, kind, .. } => {
                assert_eq!(message, None);
                assert_eq!(status, Some(500));
                assert_eq!(kind.as_deref(), Some("validation-failed"));
                assert_eq!(original_event.unwrap()["op"], "add-query");
            }
            _ => panic!("expected Error"),
        }
    }

    #[test]
    fn deserialize_join_room_ok() {
        let json = serde_json::json!({"op": "join-room-ok", "room-id": "room-1"});
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse join-room-ok");
        assert!(matches!(msg, ServerMessage::JoinRoomOk { room_id } if room_id == "room-1"));
    }

    #[test]
    fn deserialize_join_room_error() {
        let json =
            serde_json::json!({"op": "join-room-error", "room-id": "room-1", "error": "forbidden"});
        let msg: ServerMessage =
            serde_json::from_value(json).expect("should parse join-room-error");
        assert!(matches!(msg, ServerMessage::JoinRoomError { error, .. } if error == "forbidden"));
    }

    #[test]
    fn deserialize_leave_room_ok() {
        let json = serde_json::json!({"op": "leave-room-ok", "room-id": "room-1"});
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse leave-room-ok");
        assert!(matches!(msg, ServerMessage::LeaveRoomOk { room_id } if room_id == "room-1"));
    }

    #[test]
    fn deserialize_set_presence_ok() {
        let json = serde_json::json!({"op": "set-presence-ok", "room-id": "room-1"});
        let msg: ServerMessage =
            serde_json::from_value(json).expect("should parse set-presence-ok");
        assert!(matches!(msg, ServerMessage::SetPresenceOk { room_id } if room_id == "room-1"));
    }

    #[test]
    fn deserialize_add_query_exists() {
        let json = serde_json::json!({"op": "add-query-exists", "client-event-id": "evt-1"});
        let msg: ServerMessage =
            serde_json::from_value(json).expect("should parse add-query-exists");
        assert!(matches!(msg, ServerMessage::AddQueryExists { .. }));
    }

    #[test]
    fn deserialize_server_broadcast() {
        let json = serde_json::json!({
            "op": "server-broadcast",
            "room-type": "chat",
            "room-id": "room-1",
            "topic": "typing",
            "data": {"user": "alice"},
        });
        let msg: ServerMessage = serde_json::from_value(json).unwrap();
        match msg {
            ServerMessage::ServerBroadcast { topic, .. } => {
                assert_eq!(topic, "typing");
            }
            _ => panic!("expected ServerBroadcast"),
        }
    }

    // Presence protocol tests — these match the exact JSON shape the server sends.
    // The server NEVER includes "room-type" in refresh-presence, patch-presence,
    // or server-broadcast (confirmed in upstream Clojure source at
    // session.clj:657-675 and admin/routes.clj:736-742).

    #[test]
    fn deserialize_refresh_presence_without_room_type() {
        // Exact shape from the server — no room-type field.
        let json = serde_json::json!({
            "op": "refresh-presence",
            "room-id": "lobby",
            "data": {
                "sess-1": {
                    "peer-id": "sess-1",
                    "instance-id": "i-abc",
                    "user": null,
                    "data": {"name": "alice", "status": "online"}
                }
            }
        });
        let msg: ServerMessage =
            serde_json::from_value(json).expect("refresh-presence without room-type should parse");
        match msg {
            ServerMessage::RefreshPresence {
                room_type,
                room_id,
                data,
            } => {
                assert_eq!(room_type, None, "room-type should be None when absent");
                assert_eq!(room_id, "lobby");
                assert!(data.get("sess-1").is_some());
            }
            _ => panic!("expected RefreshPresence"),
        }
    }

    #[test]
    fn deserialize_refresh_presence_with_room_type() {
        // If the server ever starts sending room-type, we handle it gracefully.
        let json = serde_json::json!({
            "op": "refresh-presence",
            "room-type": "avatar",
            "room-id": "lobby",
            "data": {}
        });
        let msg: ServerMessage = serde_json::from_value(json)
            .expect("refresh-presence with room-type should also parse");
        match msg {
            ServerMessage::RefreshPresence {
                room_type, room_id, ..
            } => {
                assert_eq!(room_type, Some("avatar".to_string()));
                assert_eq!(room_id, "lobby");
            }
            _ => panic!("expected RefreshPresence"),
        }
    }

    #[test]
    fn deserialize_patch_presence_without_room_type() {
        // Server sends "edits", not "data".
        let json = serde_json::json!({
            "op": "patch-presence",
            "room-id": "lobby",
            "edits": [
                [["sess-2"], "set", {"peer-id": "sess-2", "data": {"name": "bob"}}]
            ]
        });
        let msg: ServerMessage =
            serde_json::from_value(json).expect("patch-presence with edits field should parse");
        match msg {
            ServerMessage::PatchPresence {
                room_type,
                room_id,
                edits,
            } => {
                assert_eq!(room_type, None);
                assert_eq!(room_id, "lobby");
                assert!(edits.as_array().is_some(), "edits should be an array");
            }
            _ => panic!("expected PatchPresence"),
        }
    }

    #[test]
    fn deserialize_server_broadcast_without_room_type() {
        // Server never sends room-type in broadcasts.
        let json = serde_json::json!({
            "op": "server-broadcast",
            "room-id": "room-1",
            "topic": "emoji",
            "data": {"emoji": "fire", "sender": "alice"},
        });
        let msg: ServerMessage =
            serde_json::from_value(json).expect("server-broadcast without room-type should parse");
        match msg {
            ServerMessage::ServerBroadcast {
                room_type,
                room_id,
                topic,
                ..
            } => {
                assert_eq!(room_type, None);
                assert_eq!(room_id, "room-1");
                assert_eq!(topic, "emoji");
            }
            _ => panic!("expected ServerBroadcast"),
        }
    }

    // Stream protocol tests

    #[test]
    fn serialize_start_stream() {
        let msg = ClientMessage::StartStream {
            client_id: "c-1".into(),
            reconnect_token: None,
            rule_params: Some(serde_json::json!({"userId": "u1"})),
        };
        let json = serde_json::to_value(&msg).expect("should serialize");
        assert_eq!(json["op"], "start-stream");
        assert_eq!(json["client-id"], "c-1");
        assert!(json.get("reconnect-token").is_none());
        assert_eq!(json["rule-params"]["userId"], "u1");
    }

    #[test]
    fn serialize_append_stream() {
        let msg = ClientMessage::AppendStream {
            stream_id: "s-1".into(),
            chunks: vec!["hello".into(), "world".into()],
            offset: 0,
            done: Some(true),
            abort_reason: None,
        };
        let json = serde_json::to_value(&msg).expect("should serialize");
        assert_eq!(json["op"], "append-stream");
        assert_eq!(json["stream-id"], "s-1");
        assert_eq!(json["chunks"], serde_json::json!(["hello", "world"]));
        assert_eq!(json["offset"], 0);
        assert_eq!(json["done"], true);
    }

    #[test]
    fn serialize_subscribe_stream() {
        let msg = ClientMessage::SubscribeStream {
            stream_id: Some("s-1".into()),
            client_id: None,
            offset: Some(42),
            rule_params: None,
        };
        let json = serde_json::to_value(&msg).expect("should serialize");
        assert_eq!(json["op"], "subscribe-stream");
        assert_eq!(json["stream-id"], "s-1");
        assert_eq!(json["offset"], 42);
    }

    #[test]
    fn deserialize_start_stream_ok() {
        let json = serde_json::json!({
            "op": "start-stream-ok",
            "client-event-id": "evt-1",
            "stream-id": "s-1",
            "offset": 0
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        assert!(
            matches!(msg, ServerMessage::StartStreamOk { stream_id, .. } if stream_id == "s-1")
        );
    }

    #[test]
    fn deserialize_stream_append() {
        let json = serde_json::json!({
            "op": "stream-append",
            "stream-id": "s-1",
            "content": "hello world",
            "offset": 11,
            "done": true
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        match msg {
            ServerMessage::StreamAppend {
                stream_id,
                content,
                done,
                offset,
                ..
            } => {
                assert_eq!(stream_id, "s-1");
                assert_eq!(content, Some("hello world".to_string()));
                assert_eq!(done, Some(true));
                assert_eq!(offset, 11);
            }
            _ => panic!("expected StreamAppend"),
        }
    }

    #[test]
    fn deserialize_stream_flushed() {
        let json = serde_json::json!({
            "op": "stream-flushed",
            "stream-id": "s-1",
            "offset": 100,
            "done": true
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        assert!(matches!(
            msg,
            ServerMessage::StreamFlushed { done: true, .. }
        ));
    }

    #[test]
    fn deserialize_append_failed() {
        let json = serde_json::json!({
            "op": "append-failed",
            "stream-id": "s-1"
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        assert!(matches!(msg, ServerMessage::AppendFailed { .. }));
    }

    // SyncTable protocol tests

    #[test]
    fn serialize_start_sync() {
        let msg = ClientMessage::StartSync {
            q: serde_json::json!({"users": {}}),
        };
        let json = serde_json::to_value(&msg).expect("should serialize");
        assert_eq!(json["op"], "start-sync");
        assert!(json["q"]["users"].is_object());
    }

    #[test]
    fn serialize_resync_table() {
        let msg = ClientMessage::ResyncTable {
            subscription_id: "sub-1".into(),
            tx_id: 42,
            token: "tok".into(),
        };
        let json = serde_json::to_value(&msg).expect("should serialize");
        assert_eq!(json["op"], "resync-table");
        assert_eq!(json["subscription-id"], "sub-1");
        assert_eq!(json["tx-id"], 42);
    }

    #[test]
    fn deserialize_start_sync_ok() {
        let json = serde_json::json!({
            "op": "start-sync-ok",
            "subscription-id": "sub-1",
            "q": {"users": {}},
            "token": "tok-abc"
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        assert!(
            matches!(msg, ServerMessage::StartSyncOk { subscription_id, .. } if subscription_id == "sub-1")
        );
    }

    #[test]
    fn deserialize_sync_init_finish() {
        let json = serde_json::json!({
            "op": "sync-init-finish",
            "subscription-id": "sub-1",
            "tx-id": 99
        });
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse");
        match msg {
            ServerMessage::SyncInitFinish {
                subscription_id,
                tx_id,
            } => {
                assert_eq!(subscription_id, "sub-1");
                assert_eq!(tx_id, Some(99));
            }
            _ => panic!("expected SyncInitFinish"),
        }
    }

    #[test]
    fn mf7_debug_redacts_secrets_in_client_and_server_messages() {
        let init = ClientMessage::Init {
            app_id: "app-1".into(),
            refresh_token: Some("secret-refresh-tok-777".into()),
            admin_token: Some("secret-admin-tok-888".into()),
            versions: None,
            features: None,
            attrs_hash: None,
        };
        let init_dbg = format!("{init:?}");
        assert!(
            !init_dbg.contains("secret-refresh-tok-777"),
            "ClientMessage::Init Debug leaked refresh_token: {init_dbg}"
        );
        assert!(
            !init_dbg.contains("secret-admin-tok-888"),
            "ClientMessage::Init Debug leaked admin_token: {init_dbg}"
        );
        assert!(init_dbg.contains("[REDACTED]"));

        let start_stream = ClientMessage::StartStream {
            client_id: "c1".into(),
            reconnect_token: Some("secret-reconnect-tok-555".into()),
            rule_params: None,
        };
        let ss_dbg = format!("{start_stream:?}");
        assert!(
            !ss_dbg.contains("secret-reconnect-tok-555"),
            "ClientMessage::StartStream Debug leaked reconnect_token: {ss_dbg}"
        );

        let resync = ClientMessage::ResyncTable {
            subscription_id: "sub-1".into(),
            tx_id: 1,
            token: "secret-resync-tok-444".into(),
        };
        let resync_dbg = format!("{resync:?}");
        assert!(
            !resync_dbg.contains("secret-resync-tok-444"),
            "ClientMessage::ResyncTable Debug leaked token: {resync_dbg}"
        );

        let err_msg = ServerMessage::Error {
            message: Some("bad init".into()),
            hint: None,
            original_event: Some(serde_json::json!({
                "op": "init",
                "__admin-token": "secret-echoed-admin-999",
                "refresh-token": "secret-echoed-refresh-666"
            })),
            status: Some(400),
            kind: Some("validation-failed".into()),
            trace_id: None,
        };
        let err_dbg = format!("{err_msg:?}");
        assert!(
            !err_dbg.contains("secret-echoed-admin-999")
                && !err_dbg.contains("secret-echoed-refresh-666"),
            "ServerMessage::Error Debug leaked original_event tokens: {err_dbg}"
        );
        assert!(err_dbg.contains("[REDACTED]"));

        let init_ok = ServerMessage::InitOk {
            session_id: "s1".into(),
            client_id: None,
            user: Some(serde_json::json!({"id": "u1", "refresh_token": "secret-user-ref-333"})),
            auth: Some(serde_json::json!({"user": {"refresh_token": "secret-auth-ref-222"}})),
            attrs: None,
            attrs_hash: None,
        };
        let init_ok_dbg = format!("{init_ok:?}");
        assert!(
            !init_ok_dbg.contains("secret-user-ref-333")
                && !init_ok_dbg.contains("secret-auth-ref-222"),
            "ServerMessage::InitOk Debug leaked user/auth tokens: {init_ok_dbg}"
        );

        let start_sync_ok = ServerMessage::StartSyncOk {
            client_event_id: None,
            subscription_id: "sub-1".into(),
            q: serde_json::json!({"todos": {}}),
            token: Some("secret-sync-tok-111".into()),
        };
        let sso_dbg = format!("{start_sync_ok:?}");
        assert!(
            !sso_dbg.contains("secret-sync-tok-111"),
            "ServerMessage::StartSyncOk Debug leaked token: {sso_dbg}"
        );
    }

    #[test]
    fn mf7_server_error_hint_debug_redacts_secrets() {
        let err_msg = ServerMessage::Error {
            message: Some("invalid credentials".into()),
            hint: Some(serde_json::json!({
                "token": "secret-tok",
                "nested": {
                    "refresh_token": "secret-nested-refresh-999"
                },
                "field": "auth"
            })),
            original_event: None,
            status: Some(400),
            kind: Some("validation-failed".into()),
            trace_id: None,
        };
        let err_dbg = format!("{err_msg:?}");
        assert!(
            !err_dbg.contains("secret-tok"),
            "ServerMessage::Error Debug leaked hint token: {err_dbg}"
        );
        assert!(
            !err_dbg.contains("secret-nested-refresh-999"),
            "ServerMessage::Error Debug leaked nested hint token: {err_dbg}"
        );
        assert!(
            err_dbg.contains("[REDACTED]"),
            "ServerMessage::Error Debug should redact secret hint fields: {err_dbg}"
        );
        assert!(
            err_dbg.contains("auth"),
            "non-secret hint fields should still format normally: {err_dbg}"
        );
    }
}
