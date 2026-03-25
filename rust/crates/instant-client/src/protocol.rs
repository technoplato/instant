//! WebSocket protocol message types (client <-> server).
//!
//! Defines [`ClientMessage`] (init, add-query, transact, join-room, etc.)
//! and [`ServerMessage`] (init-ok, add-query-ok, refresh, error, etc.)
//! as serde-tagged enums that serialize to the JSON format expected by
//! the InstantDB WebSocket runtime.

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Client -> Server messages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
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
    },

    #[serde(rename = "subscribe-stream")]
    SubscribeStream {
        #[serde(rename = "stream-id", skip_serializing_if = "Option::is_none")]
        stream_id: Option<String>,
        #[serde(rename = "client-id", skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        offset: Option<u64>,
    },

    #[serde(rename = "unsubscribe-stream")]
    UnsubscribeStream {
        #[serde(rename = "subscribe-event-id")]
        subscribe_event_id: String,
    },

    #[serde(rename = "start-sync")]
    StartSync {
        q: Value,
    },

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

#[derive(Debug, Clone, Deserialize)]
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
        /// Attribute catalog sent by the server on connection init.
        #[serde(default)]
        attrs: Option<Value>,
    },

    #[serde(rename = "add-query-ok")]
    AddQueryOk {
        q: Value,
        result: Value,
        #[serde(rename = "processed-tx-id", default)]
        processed_tx_id: Option<i64>,
    },

    #[serde(rename = "refresh-ok")]
    RefreshOk {
        /// Each computation has an `instaql-query` and `instaql-result`.
        #[serde(default)]
        computations: Option<Value>,
        /// Updated attribute catalog (may be absent if unchanged).
        #[serde(default)]
        attrs: Option<Value>,
        #[serde(rename = "processed-tx-id", default)]
        processed_tx_id: Option<i64>,
    },

    #[serde(rename = "transact-ok")]
    TransactOk {
        #[serde(rename = "tx-id")]
        tx_id: Option<i64>,
    },

    #[serde(rename = "refresh-presence")]
    RefreshPresence {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
        data: Value,
    },

    #[serde(rename = "patch-presence")]
    PatchPresence {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
        data: Value,
    },

    #[serde(rename = "server-broadcast")]
    ServerBroadcast {
        #[serde(rename = "room-type")]
        room_type: String,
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

    #[serde(rename = "error")]
    Error {
        message: String,
        #[serde(default)]
        hint: Option<Value>,
    },
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_init() {
        let msg = ClientMessage::Init {
            app_id: "app-123".into(),
            refresh_token: None,
            admin_token: Some("tok-abc".into()),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "init");
        assert_eq!(json["app-id"], "app-123");
        assert_eq!(json["__admin-token"], "tok-abc");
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
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["op"], "join-room");
        assert_eq!(json["room-type"], "chat");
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
            ServerMessage::TransactOk { tx_id } => {
                assert_eq!(tx_id, Some(42));
            }
            _ => panic!("expected TransactOk"),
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
                assert_eq!(message, "something went wrong");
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
        let json = serde_json::json!({"op": "join-room-error", "room-id": "room-1", "error": "forbidden"});
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse join-room-error");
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
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse set-presence-ok");
        assert!(matches!(msg, ServerMessage::SetPresenceOk { room_id } if room_id == "room-1"));
    }

    #[test]
    fn deserialize_add_query_exists() {
        let json = serde_json::json!({"op": "add-query-exists", "client-event-id": "evt-1"});
        let msg: ServerMessage = serde_json::from_value(json).expect("should parse add-query-exists");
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
        assert!(matches!(msg, ServerMessage::StartStreamOk { stream_id, .. } if stream_id == "s-1"));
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
            ServerMessage::StreamAppend { stream_id, content, done, offset, .. } => {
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
        assert!(matches!(msg, ServerMessage::StreamFlushed { done: true, .. }));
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
        assert!(matches!(msg, ServerMessage::StartSyncOk { subscription_id, .. } if subscription_id == "sub-1"));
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
            ServerMessage::SyncInitFinish { subscription_id, tx_id } => {
                assert_eq!(subscription_id, "sub-1");
                assert_eq!(tx_id, Some(99));
            }
            _ => panic!("expected SyncInitFinish"),
        }
    }
}
