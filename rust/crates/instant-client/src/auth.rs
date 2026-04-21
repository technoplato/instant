//! ┌─────────────────────────────────────────────────────────┐
//! │  AUTH                                                    │
//! │  Client-side authentication: magic codes, tokens, OAuth, │
//! │  guest sign-in. Rust equivalent of `db.auth` in JS SDK  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   Auth Flows (all HTTP POST to api.instantdb.com):      │
//! │                                                         │
//! │   Magic Code:                                           │
//! │   send_magic_code(email)                                │
//! │       │                                                 │
//! │       ▼  user receives email                            │
//! │   sign_in_with_magic_code(email, code)                  │
//! │       │                                                 │
//! │       ▼                                                 │
//! │   AuthResult { user: User, created: bool }              │
//! │                                                         │
//! │   Token:                                                │
//! │   sign_in_with_token(refresh_token) ──▶ User            │
//! │                                                         │
//! │   Guest:                                                │
//! │   sign_in_as_guest() ──▶ User (anonymous)               │
//! │                                                         │
//! │   OAuth:                                                │
//! │   create_authorization_url(client, redirect)            │
//! │       │                                                 │
//! │       ▼  browser redirect                               │
//! │   exchange_oauth_code(code) ──▶ AuthResult              │
//! │                                                         │
//! │   ID Token:                                             │
//! │   sign_in_with_id_token(client, token) ──▶ AuthResult   │
//! │                                                         │
//! │   Sign Out:                                             │
//! │   sign_out(refresh_token) ──▶ invalidate                │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Separate from the WebSocket reactor because auth  │
//! │  uses HTTP REST calls, not the WS connection. Keeps     │
//! │  concerns clean: auth = HTTP, reactor = WebSocket.      │
//! │                                                         │
//! │  ALTERNATIVES: Could embed auth into the reactor and    │
//! │  send auth over the WS, but InstantDB's server expects  │
//! │  HTTP for auth flows (matching the JS SDK).             │
//! │                                                         │
//! │  TESTED BY: auth::tests (inline) — URL encoding, User   │
//! │  deserialization, config defaults                        │
//! │  EDGE CASES:                                            │
//! │  • URL params percent-encoded manually (no dep)         │
//! │  • API URI trailing slash trimmed                        │
//! │  • Response parsing falls back to root object if no     │
//! │    "user" key present                                   │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │  • v0.1.1 — Fixed sign_in_as_guest, sign_out endpoints  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- auth.rs         │
//! └─────────────────────────────────────────────────────────┘

use crate::error::{ClientError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const DEFAULT_API_URI: &str = "https://api.instantdb.com";

/// Client-side auth handle. Communicates with the InstantDB API over HTTP
/// to manage authentication flows (magic codes, tokens, guests).
pub struct Auth {
    app_id: String,
    api_uri: String,
    http: reqwest::Client,
}

/// A user returned from auth operations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: String,
    pub email: Option<String>,
    pub refresh_token: String,
}

/// Result of magic code verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthResult {
    pub user: User,
    /// Whether the user was newly created (true) or already existed (false).
    #[serde(default)]
    pub created: bool,
}

impl Auth {
    /// Create a new auth handle for the given app.
    pub fn new(app_id: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: DEFAULT_API_URI.to_string(),
            http: reqwest::Client::new(),
        }
    }

    /// Create with a custom API URI.
    pub fn with_api_uri(app_id: &str, api_uri: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: api_uri.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
        }
    }

    /// Send a magic code to the given email address.
    pub async fn send_magic_code(&self, email: &str) -> Result<()> {
        let body = serde_json::json!({
            "app-id": self.app_id,
            "email": email,
        });
        self.post("/runtime/auth/send_magic_code", &body).await?;
        Ok(())
    }

    /// Verify a magic code and sign in. Returns the authenticated user.
    pub async fn sign_in_with_magic_code(&self, email: &str, code: &str) -> Result<AuthResult> {
        let body = serde_json::json!({
            "app-id": self.app_id,
            "email": email,
            "code": code,
        });
        let resp = self.post("/runtime/auth/verify_magic_code", &body).await?;
        let user: User = serde_json::from_value(resp.get("user").cloned().unwrap_or(resp.clone()))
            .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
        let created = resp
            .get("created")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        Ok(AuthResult { user, created })
    }

    /// Sign in with a refresh token (e.g., one created by the admin SDK).
    pub async fn sign_in_with_token(&self, refresh_token: &str) -> Result<User> {
        let body = serde_json::json!({
            "app-id": self.app_id,
            "refresh-token": refresh_token,
        });
        let resp = self
            .post("/runtime/auth/verify_refresh_token", &body)
            .await?;
        let user: User = serde_json::from_value(resp.get("user").cloned().unwrap_or(resp.clone()))
            .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
        Ok(user)
    }

    /// Sign in as a guest (anonymous user).
    pub async fn sign_in_as_guest(&self) -> Result<User> {
        let body = serde_json::json!({
            "app-id": self.app_id,
        });
        let resp = self.post("/runtime/auth/sign_in_guest", &body).await?;
        let user: User = serde_json::from_value(resp.get("user").cloned().unwrap_or(resp.clone()))
            .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
        Ok(user)
    }

    /// Sign out the current user by invalidating the refresh token.
    pub async fn sign_out(&self, refresh_token: &str) -> Result<()> {
        let body = serde_json::json!({
            "app-id": self.app_id,
            "refresh-token": refresh_token,
        });
        self.post("/runtime/signout", &body).await?;
        Ok(())
    }

    /// Create an OAuth authorization URL for the given client.
    pub fn create_authorization_url(&self, client_name: &str, redirect_url: &str) -> String {
        // Simple percent-encoding for URL query params.
        fn encode(s: &str) -> String {
            s.replace('%', "%25")
                .replace(' ', "%20")
                .replace('&', "%26")
                .replace('=', "%3D")
                .replace('+', "%2B")
                .replace('#', "%23")
        }
        format!(
            "{}/runtime/oauth/start?app_id={}&client_name={}&redirect_uri={}",
            self.api_uri,
            encode(&self.app_id),
            encode(client_name),
            encode(redirect_url),
        )
    }

    /// Exchange an OAuth code for a token and sign in.
    pub async fn exchange_oauth_code(
        &self,
        code: &str,
        code_verifier: Option<&str>,
    ) -> Result<AuthResult> {
        let mut body = serde_json::json!({
            "app-id": self.app_id,
            "code": code,
        });
        if let Some(verifier) = code_verifier {
            body.as_object_mut()
                .expect("body should be an object")
                .insert(
                    "code-verifier".to_string(),
                    Value::String(verifier.to_string()),
                );
        }
        let resp = self.post("/runtime/oauth/token", &body).await?;
        let user: User = serde_json::from_value(resp.get("user").cloned().unwrap_or(resp.clone()))
            .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
        let created = resp
            .get("created")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        Ok(AuthResult { user, created })
    }

    /// Sign in with an external provider's ID token.
    pub async fn sign_in_with_id_token(
        &self,
        client_name: &str,
        id_token: &str,
        nonce: Option<&str>,
    ) -> Result<AuthResult> {
        let mut body = serde_json::json!({
            "app-id": self.app_id,
            "client-name": client_name,
            "id-token": id_token,
        });
        if let Some(n) = nonce {
            body.as_object_mut()
                .expect("body should be an object")
                .insert("nonce".to_string(), Value::String(n.to_string()));
        }
        let resp = self.post("/runtime/oauth/id_token", &body).await?;
        let user: User = serde_json::from_value(resp.get("user").cloned().unwrap_or(resp.clone()))
            .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
        let created = resp
            .get("created")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        Ok(AuthResult { user, created })
    }

    /// Get the OpenID Connect issuer URI for this app.
    pub fn issuer_uri(&self) -> String {
        format!(
            "{}/runtime/oauth/issuer?app_id={}",
            self.api_uri, self.app_id
        )
    }

    // -----------------------------------------------------------------------
    // Internal HTTP helper
    // -----------------------------------------------------------------------

    async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{}", self.api_uri, path);
        let resp = self
            .http
            .post(&url)
            .json(body)
            .send()
            .await
            .map_err(|e| ClientError::Other(format!("HTTP request failed: {}", e)))?;

        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|e| ClientError::Other(format!("failed to read response body: {}", e)))?;

        if !status.is_success() {
            let message = body
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("unknown error");
            return Err(ClientError::AuthFailed(format!(
                "{} (status {})",
                message, status
            )));
        }

        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_new_uses_default_api_uri() {
        let auth = Auth::new("my-app");
        assert_eq!(auth.app_id, "my-app");
        assert_eq!(auth.api_uri, "https://api.instantdb.com");
    }

    #[test]
    fn auth_with_api_uri_trims_trailing_slash() {
        let auth = Auth::with_api_uri("my-app", "http://localhost:8080/");
        assert_eq!(auth.api_uri, "http://localhost:8080");
    }

    #[test]
    fn create_authorization_url_encodes_params() {
        let auth = Auth::new("app with spaces");
        let url = auth.create_authorization_url("google", "https://example.com/callback");
        assert!(url.starts_with("https://api.instantdb.com/runtime/oauth/start?"));
        assert!(url.contains("app_id=app%20with%20spaces"));
        assert!(url.contains("client_name=google"));
        assert!(url.contains("redirect_uri=https://example.com/callback"));

        // Special chars in redirect URL
        let url2 = auth.create_authorization_url("google", "https://example.com/cb&x=1");
        assert!(url2.contains("redirect_uri=https://example.com/cb%26x%3D1"));
    }

    #[test]
    fn issuer_uri_format() {
        let auth = Auth::new("test-app");
        let uri = auth.issuer_uri();
        assert_eq!(
            uri,
            "https://api.instantdb.com/runtime/oauth/issuer?app_id=test-app"
        );
    }

    #[test]
    fn user_deserializes() {
        let json = serde_json::json!({
            "id": "user-123",
            "email": "test@test.com",
            "refresh_token": "tok-abc"
        });
        let user: User = serde_json::from_value(json).expect("should deserialize");
        assert_eq!(user.id, "user-123");
        assert_eq!(user.email, Some("test@test.com".to_string()));
        assert_eq!(user.refresh_token, "tok-abc");
    }

    #[test]
    fn auth_result_deserializes_with_created() {
        let json = serde_json::json!({
            "user": {"id": "u1", "refresh_token": "tok"},
            "created": true
        });
        let result: AuthResult = serde_json::from_value(json).expect("should deserialize");
        assert!(result.created);
        assert_eq!(result.user.id, "u1");
    }
}
