//! Admin rooms methods for fetching presence state.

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
