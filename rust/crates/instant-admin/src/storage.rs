//! ┌─────────────────────────────────────────────────────────┐
//! │  STORAGE                                                │
//! │  File upload, delete, and management via admin API      │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.upload_file(path, data, content_type)           │
//! │     └──▶ POST /admin/storage/upload                     │
//! │          If presigned URL returned → PUT data there     │
//! │                                                         │
//! │   admin.delete_file(path)                               │
//! │     └──▶ POST /admin/storage/delete                     │
//! │                                                         │
//! │   admin.delete_files([paths])                           │
//! │     └──▶ POST /admin/storage/delete-many                │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Server-side code needs to manage user uploads     │
//! │  (profile images, attachments) without going through    │
//! │  the client SDK's browser-oriented upload flow.         │
//! │                                                         │
//! │  ALTERNATIVES: Could use the client SDK upload, but     │
//! │  admin endpoints skip permission checks for server      │
//! │  use cases like bulk import and cleanup.                │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Presigned URL failures, zero-byte files,   │
//! │              paths with special characters               │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/storage.rs           │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use serde_json::{json, Value};

impl AdminClient {
    /// Upload a file via the admin API.
    pub async fn upload_file(
        &self,
        path: &str,
        data: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<Value> {
        let ct = content_type.unwrap_or("application/octet-stream");
        let body = json!({
            "path": path,
            "content-type": ct,
            "file-size": data.len(),
        });

        let result = self.post("/admin/storage/upload", &body).await?;

        // If the server returns a presigned URL, upload the file there.
        if let Some(presigned_url) = result.get("presigned-url").and_then(|u| u.as_str()) {
            let resp = reqwest::Client::new()
                .put(presigned_url)
                .header("Content-Type", ct)
                .body(data)
                .send()
                .await
                .map_err(|e| {
                    crate::error::AdminError::Other(format!("presigned upload failed: {}", e))
                })?;

            if !resp.status().is_success() {
                return Err(crate::error::AdminError::Other(format!(
                    "presigned upload returned status {}",
                    resp.status()
                )));
            }
        }

        Ok(result)
    }

    /// Delete a file by path via the admin API.
    pub async fn delete_file(&self, path: &str) -> Result<Value> {
        let body = json!({ "path": path });
        self.post("/admin/storage/delete", &body).await
    }

    /// Delete multiple files by path via the admin API.
    pub async fn delete_files(&self, paths: &[&str]) -> Result<Value> {
        let body = json!({ "paths": paths });
        self.post("/admin/storage/delete-many", &body).await
    }
}
