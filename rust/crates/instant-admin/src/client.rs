//! ┌─────────────────────────────────────────────────────────┐
//! │  CLIENT                                                 │
//! │  Core AdminClient struct and HTTP transport layer       │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   AdminClient { app_id, admin_token, api_uri, http }    │
//! │   ┌─────────────────────────────────────────────┐       │
//! │   │  post(path, body)  ── Bearer + app-id ──▶ API│      │
//! │   │  get(path)         ── Bearer + app-id ──▶ API│      │
//! │   │  delete(path)      ── Bearer + app-id ──▶ API│      │
//! │   │  post_unauthed()   ── no auth ──────────▶ API│      │
//! │   └─────────────────────────────────────────────┘       │
//! │                                                         │
//! │   All other modules extend AdminClient via              │
//! │   `impl AdminClient { ... }` in their own files.        │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Single HTTP transport layer so auth headers,      │
//! │  error handling, and base URL are consistent across     │
//! │  all admin endpoints.                                   │
//! │                                                         │
//! │  ALTERNATIVES: Each module could own its own reqwest    │
//! │  client, but that duplicates auth/error logic.          │
//! │                                                         │
//! │  TESTED BY: Indirectly via all integration tests        │
//! │  EDGE CASES: Trailing slashes in api_uri, non-JSON      │
//! │              error responses, empty response bodies      │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/client.rs            │
//! └─────────────────────────────────────────────────────────┘

use crate::error::{AdminError, Result};
use reqwest::Client;
use serde_json::Value;

/// Default InstantDB API base URL.
pub const DEFAULT_API_URI: &str = "https://api.instantdb.com";

/// HTTP client for the InstantDB admin API.
///
/// Provides authenticated access to query, transact, auth, and schema
/// management endpoints. `Debug` redacts `admin_token`.
#[derive(Clone)]
pub struct AdminClient {
    pub app_id: String,
    pub admin_token: String,
    pub api_uri: String,
    http: Client,
}

impl std::fmt::Debug for AdminClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminClient")
            .field("app_id", &self.app_id)
            .field("admin_token", &"[REDACTED]")
            .field("api_uri", &self.api_uri)
            .finish()
    }
}

impl AdminClient {
    /// Create a new admin client.
    pub fn new(app_id: &str, admin_token: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            admin_token: admin_token.to_string(),
            api_uri: DEFAULT_API_URI.to_string(),
            http: Client::new(),
        }
    }

    /// Create a new admin client with a custom API URI.
    pub fn with_api_uri(app_id: &str, admin_token: &str, api_uri: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            admin_token: admin_token.to_string(),
            api_uri: api_uri.trim_end_matches('/').to_string(),
            http: Client::new(),
        }
    }

    /// Make an authenticated POST request to an admin endpoint.
    pub(crate) async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{}", self.api_uri, path);
        let resp = self
            .http
            .post(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token)
            .json(body)
            .send()
            .await?;

        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;

        if status >= 400 {
            let message = body
                .get("message")
                .or_else(|| body.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error")
                .to_string();
            return Err(AdminError::Api { status, message });
        }

        Ok(body)
    }

    /// Make an authenticated GET request to an admin endpoint.
    pub(crate) async fn get(&self, path: &str) -> Result<Value> {
        let url = format!("{}{}", self.api_uri, path);
        let resp = self
            .http
            .get(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token)
            .send()
            .await?;

        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;

        if status >= 400 {
            let message = body
                .get("message")
                .or_else(|| body.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error")
                .to_string();
            return Err(AdminError::Api { status, message });
        }

        Ok(body)
    }

    /// Make an authenticated DELETE request to an admin endpoint.
    pub(crate) async fn delete(&self, path: &str) -> Result<Value> {
        let url = format!("{}{}", self.api_uri, path);
        let resp = self
            .http
            .delete(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token)
            .send()
            .await?;

        let status = resp.status().as_u16();
        let text = resp.text().await?;

        if status >= 400 {
            let body: Value = serde_json::from_str(&text).unwrap_or(Value::String(text.clone()));
            let message = body
                .get("message")
                .or_else(|| body.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or(&text)
                .to_string();
            return Err(AdminError::Api { status, message });
        }

        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Object(Default::default()));
        Ok(body)
    }

    /// Make an unauthenticated POST request (for endpoints like ephemeral app creation).
    pub(crate) async fn post_unauthed(api_uri: &str, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{}", api_uri, path);
        let http = Client::new();
        let resp = http.post(&url).json(body).send().await?;

        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;

        if status >= 400 {
            let message = body
                .get("message")
                .or_else(|| body.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error")
                .to_string();
            return Err(AdminError::Api { status, message });
        }

        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AppUser;
    use crate::ephemeral::EphemeralApp;
    use crate::query::Impersonate;

    #[test]
    fn mf7_admin_types_debug_redact_secrets() {
        let client = AdminClient::with_api_uri(
            "app-1",
            "secret-admin-client-tok-111",
            "http://127.0.0.1:1",
        );
        let client_dbg = format!("{client:?}");
        assert!(
            !client_dbg.contains("secret-admin-client-tok-111"),
            "AdminClient Debug leaked admin_token: {client_dbg}"
        );
        assert!(client_dbg.contains("[REDACTED]"));

        let user = AppUser {
            id: "u1".into(),
            email: "ada@example.test".into(),
            refresh_token: Some("secret-appuser-refresh-222".into()),
        };
        let user_dbg = format!("{user:?}");
        assert!(
            !user_dbg.contains("secret-appuser-refresh-222"),
            "AppUser Debug leaked refresh_token: {user_dbg}"
        );
        assert!(user_dbg.contains("[REDACTED]"));

        let eph = EphemeralApp {
            id: "app-2".into(),
            admin_token: "secret-ephemeral-admin-333".into(),
            title: "test".into(),
        };
        let eph_dbg = format!("{eph:?}");
        assert!(
            !eph_dbg.contains("secret-ephemeral-admin-333"),
            "EphemeralApp Debug leaked admin_token: {eph_dbg}"
        );
        assert!(eph_dbg.contains("[REDACTED]"));

        let imp = Impersonate::Token("secret-impersonate-tok-444".into());
        let imp_dbg = format!("{imp:?}");
        assert!(
            !imp_dbg.contains("secret-impersonate-tok-444"),
            "Impersonate::Token Debug leaked token: {imp_dbg}"
        );
        assert!(imp_dbg.contains("[REDACTED]"));

        // Non-secret variants still format normally.
        let imp_email = Impersonate::Email("ada@example.test".into());
        assert!(format!("{imp_email:?}").contains("ada@example.test"));
    }
}
