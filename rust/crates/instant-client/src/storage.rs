//! ┌─────────────────────────────────────────────────────────┐
//! │  STORAGE                                                │
//! │  Client-side file upload/delete via InstantDB storage.   │
//! │  Rust equivalent of `db.storage` in the JS SDK          │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   Upload Flow (two-step presigned URL):                 │
//! │                                                         │
//! │   upload_file(path, data, opts)                         │
//! │       │                                                 │
//! │       ▼  Step 1: POST /runtime/storage/upload           │
//! │   ┌────────────────────────────┐                        │
//! │   │ API returns presigned-url  │                        │
//! │   │ + file metadata            │                        │
//! │   └────────────┬───────────────┘                        │
//! │                │                                        │
//! │                ▼  Step 2: PUT presigned-url              │
//! │   ┌────────────────────────────┐                        │
//! │   │ Upload bytes directly to   │                        │
//! │   │ storage backend (S3/GCS)   │                        │
//! │   └────────────┬───────────────┘                        │
//! │                │                                        │
//! │                ▼                                        │
//! │   UploadResult { file_id, download_url, path }          │
//! │                                                         │
//! │   Delete Flow:                                          │
//! │   delete(path) ──▶ POST /runtime/storage/delete         │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: File storage is an HTTP concern (large binary     │
//! │  uploads), not a WebSocket one. Separate module keeps   │
//! │  the reactor focused on real-time data.                 │
//! │                                                         │
//! │  ALTERNATIVES: Could use multipart over WS, but HTTP    │
//! │  presigned URLs are standard and match the JS SDK.      │
//! │                                                         │
//! │  TESTED BY: No inline tests — requires live server.     │
//! │  Tested manually via examples.                          │
//! │  EDGE CASES:                                            │
//! │  • Presigned URL may be absent (direct upload mode)     │
//! │  • Content-type defaults to application/octet-stream    │
//! │  • file_id field aliased (kebab-case and camelCase)     │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- storage.rs      │
//! └─────────────────────────────────────────────────────────┘

use crate::error::{ClientError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const DEFAULT_API_URI: &str = "https://api.instantdb.com";

/// Client-side storage handle for file upload/download.
pub struct Storage {
    app_id: String,
    api_uri: String,
    http: reqwest::Client,
    /// Refresh token for authenticated uploads.
    refresh_token: Option<String>,
}

/// Options for file upload.
pub struct UploadOpts {
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
}

/// Result of a successful file upload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadResult {
    /// The unique file ID (can be used to query `$files` entity).
    #[serde(rename = "file-id", alias = "fileId", default)]
    pub file_id: Option<String>,
    /// The download URL.
    #[serde(rename = "download-url", alias = "downloadUrl", default)]
    pub download_url: Option<String>,
    /// The storage path.
    #[serde(default)]
    pub path: Option<String>,
}

impl Storage {
    /// Create a new storage handle.
    pub fn new(app_id: &str, refresh_token: Option<&str>) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: DEFAULT_API_URI.to_string(),
            http: reqwest::Client::new(),
            refresh_token: refresh_token.map(|s| s.to_string()),
        }
    }

    /// Create with a custom API URI.
    pub fn with_api_uri(app_id: &str, api_uri: &str, refresh_token: Option<&str>) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: api_uri.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
            refresh_token: refresh_token.map(|s| s.to_string()),
        }
    }

    /// Upload a file to the given path.
    pub async fn upload_file(
        &self,
        path: &str,
        data: Vec<u8>,
        opts: Option<UploadOpts>,
    ) -> Result<UploadResult> {
        // Step 1: Get a presigned upload URL from the API.
        let content_type = opts
            .as_ref()
            .and_then(|o| o.content_type.clone())
            .unwrap_or_else(|| "application/octet-stream".to_string());

        let mut body = serde_json::json!({
            "app-id": self.app_id,
            "path": path,
            "content-type": content_type,
            "file-size": data.len(),
        });
        if let Some(ref token) = self.refresh_token {
            body.as_object_mut()
                .expect("body should be an object")
                .insert("refresh-token".to_string(), Value::String(token.clone()));
        }
        if let Some(ref o) = opts {
            if let Some(ref cd) = o.content_disposition {
                body.as_object_mut()
                    .expect("body should be an object")
                    .insert("content-disposition".to_string(), Value::String(cd.clone()));
            }
        }

        let url = format!("{}/runtime/storage/upload", self.api_uri);
        let resp = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| ClientError::Other(format!("storage upload request failed: {}", e)))?;

        let status = resp.status();
        let resp_body: Value = resp.json().await.map_err(|e| {
            ClientError::Other(format!("storage upload response parse failed: {}", e))
        })?;

        if !status.is_success() {
            let msg = resp_body
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("upload failed");
            return Err(ClientError::Other(format!(
                "storage upload: {} (status {})",
                msg, status
            )));
        }

        // Step 2: Upload to the presigned URL if one is returned.
        if let Some(presigned_url) = resp_body.get("presigned-url").and_then(|u| u.as_str()) {
            let upload_resp = self
                .http
                .put(presigned_url)
                .header("Content-Type", &content_type)
                .body(data)
                .send()
                .await
                .map_err(|e| ClientError::Other(format!("presigned upload failed: {}", e)))?;

            if !upload_resp.status().is_success() {
                return Err(ClientError::Other(format!(
                    "presigned upload returned status {}",
                    upload_resp.status()
                )));
            }
        }

        let result: UploadResult =
            serde_json::from_value(resp_body.clone()).unwrap_or(UploadResult {
                file_id: resp_body
                    .get("file-id")
                    .or_else(|| resp_body.get("fileId"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                download_url: resp_body
                    .get("download-url")
                    .or_else(|| resp_body.get("downloadUrl"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                path: Some(path.to_string()),
            });

        Ok(result)
    }

    /// Delete a file by path.
    pub async fn delete(&self, path: &str) -> Result<()> {
        let mut body = serde_json::json!({
            "app-id": self.app_id,
            "path": path,
        });
        if let Some(ref token) = self.refresh_token {
            body.as_object_mut()
                .expect("body should be an object")
                .insert("refresh-token".to_string(), Value::String(token.clone()));
        }

        let url = format!("{}/runtime/storage/delete", self.api_uri);
        let resp = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| ClientError::Other(format!("storage delete request failed: {}", e)))?;

        if !resp.status().is_success() {
            let resp_body: Value = resp.json().await.unwrap_or(Value::Null);
            let msg = resp_body
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("delete failed");
            return Err(ClientError::Other(format!("storage delete: {}", msg)));
        }

        Ok(())
    }
}
