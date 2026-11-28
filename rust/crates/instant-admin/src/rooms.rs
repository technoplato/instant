//! ┌─────────────────────────────────────────────────────────┐
//! │  ROOMS                                                  │
//! │  Admin endpoints for room presence state                │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.get_presence("chat", "room-123")                │
//! │     └──▶ GET /admin/rooms/presence                      │
//! │              ?room-type=chat&room-id=room-123           │
//! │          Returns: { sessions, user presence data }       │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Server-side code needs to inspect who's in a      │
//! │  room without joining via WebSocket. Useful for         │
//! │  analytics, moderation, and presence-aware APIs.        │
//! │                                                         │
//! │  ALTERNATIVES: Could subscribe via WebSocket rooms,     │
//! │  but REST is simpler for one-shot presence checks.      │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Non-existent rooms (returns empty),        │
//! │              special characters in room IDs              │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/rooms.rs             │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use serde_json::Value;

impl AdminClient {
    /// Get the current presence state for a room.
    pub async fn get_presence(&self, room_type: &str, room_id: &str) -> Result<Value> {
        let path = format!(
            "/admin/rooms/presence?room-type={}&room-id={}",
            room_type, room_id
        );
        self.get(&path).await
    }
}
