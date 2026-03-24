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
        self.client
            .join_room(&self.room_type, &self.room_id)
            .await
    }

    /// Subscribe to a topic in this room.
    pub async fn subscribe_topic(&self, topic: &str) -> crate::async_api::TopicStream {
        self.client
            .subscribe_topic(&self.room_type, &self.room_id, topic)
            .await
    }

    /// Leave this room.
    pub async fn leave(&self) {
        self.client
            .leave_room(&self.room_type, &self.room_id)
            .await;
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
