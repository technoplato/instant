//! ┌─────────────────────────────────────────────────┐
//! │  ROOMS                                           │
//! │  Room abstraction for presence and topics        │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   Room<'a>                                       │
//! │   ├── subscribe_presence() -> PresenceStream     │
//! │   ├── subscribe_topic(t) -> TopicStream          │
//! │   └── leave()                                    │
//! │                                                  │
//! │   RoomConfig { room_type, room_id }              │
//! │   PeerPresence { peer_id, data }                 │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Mirrors the JS SDK room() API so Rust      │
//! │       clients get presence + topic messaging.     │
//! │  ALTERNATIVES: Raw WS frames (too low-level)     │
//! │  TESTED BY: tui_rooms example, rooms tests       │
//! │  EDGE CASES: Leave before subscribe; room with   │
//! │              no peers; reconnect after drop       │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-client/src/rooms.rs             │
//! └─────────────────────────────────────────────────┘
//!
//! Room abstraction for presence and topic-based messaging.
//!
//! Mirrors the `room` API from the InstantDB JS SDK. A [`Room`] handle
//! provides methods for subscribing to presence updates and topic messages.
//! [`RoomConfig`] and [`PeerPresence`] carry room metadata and per-peer
//! presence data.

use crate::async_api::InstantAsync;
use serde_json::Value;

/// A handle to an InstantDB room for presence and topic messaging.
pub struct Room<'a> {
    client: &'a InstantAsync,
    room_type: String,
    room_id: String,
}

impl<'a> Room<'a> {
    /// Create a new room handle. Does not join the room until a method is called.
    pub fn new(client: &'a InstantAsync, room_type: &str, room_id: &str) -> Self {
        Self {
            client,
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
        }
    }

    /// Subscribe to presence updates in this room.
    pub async fn subscribe_presence(&self) -> crate::async_api::PresenceStream {
        self.client.join_room(&self.room_type, &self.room_id).await
    }

    /// Join with initial presence (JS `subscribePresence({ initialPresence })`).
    pub async fn subscribe_presence_with(
        &self,
        initial_presence: Value,
    ) -> crate::async_api::PresenceStream {
        self.client
            .join_room_with_presence(&self.room_type, &self.room_id, Some(initial_presence))
            .await
    }

    /// Publish this client's presence (JS `publishPresence`).
    pub async fn publish_presence(&self, data: &Value) {
        self.client
            .publish_presence(&self.room_type, &self.room_id, data)
            .await;
    }

    /// Snapshot of current presence (JS `getPresence`).
    pub async fn get_presence(&self) -> Option<Value> {
        self.client
            .get_presence(&self.room_type, &self.room_id)
            .await
    }

    /// Subscribe to a topic in this room.
    pub async fn subscribe_topic(&self, topic: &str) -> crate::async_api::TopicStream {
        self.client
            .subscribe_topic(&self.room_type, &self.room_id, topic)
            .await
    }

    /// Broadcast a topic message (JS `publishTopic`).
    pub async fn publish_topic(&self, topic: &str, data: &Value) -> crate::error::Result<()> {
        self.client
            .publish_topic(&self.room_type, &self.room_id, topic, data)
            .await
    }

    /// Leave this room.
    pub async fn leave(&self) {
        self.client.leave_room(&self.room_type, &self.room_id).await;
    }
}

/// Typed room configuration.
#[derive(Debug, Clone)]
pub struct RoomConfig {
    pub room_type: String,
    pub room_id: String,
}

impl RoomConfig {
    pub fn new(room_type: &str, room_id: &str) -> Self {
        Self {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
        }
    }
}

/// Presence data for a single peer in a room.
#[derive(Debug, Clone)]
pub struct PeerPresence {
    pub peer_id: String,
    pub data: Value,
}
