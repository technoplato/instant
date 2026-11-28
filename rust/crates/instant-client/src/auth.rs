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
///
/// `Debug` redacts `refresh_token` so `{:?}` logs never leak credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct User {
    pub id: String,
    pub email: Option<String>,
    pub refresh_token: String,
}

impl std::fmt::Debug for User {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("User")
            .field("id", &self.id)
            .field("email", &self.email)
            .field("refresh_token", &"[REDACTED]")
            .finish()
    }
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
        self.sign_in_with_magic_code_extra(email, code, None).await
    }

    /// JS `signInWithMagicCode` with `extraFields` written to `$users` on create.
    pub async fn sign_in_with_magic_code_extra(
        &self,
        email: &str,
        code: &str,
        extra_fields: Option<&Value>,
    ) -> Result<AuthResult> {
        let mut body = serde_json::json!({
            "app-id": self.app_id,
            "email": email,
            "code": code,
        });
        insert_extra_fields(&mut body, extra_fields, "extra-fields");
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

    /// JS `signInWithCustomToken` — alias for [`sign_in_with_token`].
    pub async fn sign_in_with_custom_token(&self, refresh_token: &str) -> Result<User> {
        self.sign_in_with_token(refresh_token).await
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
        let body = signout_body(&self.app_id, refresh_token);
        self.post("/runtime/signout", &body).await?;
        Ok(())
    }

    /// Create an OAuth authorization URL for the given client.
    pub fn create_authorization_url(&self, client_name: &str, redirect_url: &str) -> String {
        format!(
            "{}/runtime/oauth/start?app_id={}&client_name={}&redirect_uri={}",
            self.api_uri,
            encode_query(&self.app_id),
            encode_query(client_name),
            encode_query(redirect_url),
        )
    }

    /// JS `createAuthorizationURL({ extraFields })` — stashes extra fields on the redirect.
    pub fn create_authorization_url_with_extra_fields(
        &self,
        client_name: &str,
        redirect_url: &str,
        extra_fields: &Value,
    ) -> String {
        let extra = extra_fields.to_string();
        let sep = if redirect_url.contains('?') { '&' } else { '?' };
        let redirect = format!("{redirect_url}{sep}_instant_extra_fields={extra}");
        self.create_authorization_url(client_name, &redirect)
    }

    /// Exchange an OAuth code for a token and sign in.
    pub async fn exchange_oauth_code(
        &self,
        code: &str,
        code_verifier: Option<&str>,
    ) -> Result<AuthResult> {
        self.exchange_oauth_code_extra(code, code_verifier, None)
            .await
    }

    /// JS `exchangeCodeForToken` with `extraFields`.
    pub async fn exchange_oauth_code_extra(
        &self,
        code: &str,
        code_verifier: Option<&str>,
        extra_fields: Option<&Value>,
    ) -> Result<AuthResult> {
        self.exchange_oauth_code_with_refresh(code, code_verifier, None, extra_fields)
            .await
    }

    /// JS `exchangeCodeForToken` including an existing refresh token (guest upgrade).
    pub async fn exchange_oauth_code_with_refresh(
        &self,
        code: &str,
        code_verifier: Option<&str>,
        refresh_token: Option<&str>,
        extra_fields: Option<&Value>,
    ) -> Result<AuthResult> {
        let body = oauth_token_body(
            &self.app_id,
            code,
            code_verifier,
            refresh_token,
            extra_fields,
        );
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
        self.sign_in_with_id_token_extra(client_name, id_token, nonce, None)
            .await
    }

    /// JS `signInWithIdToken` with `extraFields`.
    pub async fn sign_in_with_id_token_extra(
        &self,
        client_name: &str,
        id_token: &str,
        nonce: Option<&str>,
        extra_fields: Option<&Value>,
    ) -> Result<AuthResult> {
        self.sign_in_with_id_token_with_refresh(client_name, id_token, nonce, None, extra_fields)
            .await
    }

    /// JS `signInWithIdToken` including an existing refresh token (guest upgrade).
    pub async fn sign_in_with_id_token_with_refresh(
        &self,
        client_name: &str,
        id_token: &str,
        nonce: Option<&str>,
        refresh_token: Option<&str>,
        extra_fields: Option<&Value>,
    ) -> Result<AuthResult> {
        let body = id_token_body(
            &self.app_id,
            client_name,
            id_token,
            nonce,
            refresh_token,
            extra_fields,
        );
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

/// Instant `/runtime/oauth/id_token` — same keys as JS `signInWithIdToken`.
fn id_token_body(
    app_id: &str,
    client_name: &str,
    id_token: &str,
    nonce: Option<&str>,
    refresh_token: Option<&str>,
    extra_fields: Option<&Value>,
) -> Value {
    let mut body = serde_json::json!({
        "app_id": app_id,
        "client_name": client_name,
        "id_token": id_token,
    });
    insert_optional_str(&mut body, "nonce", nonce);
    insert_optional_str(&mut body, "refresh_token", refresh_token);
    insert_extra_fields(&mut body, extra_fields, "extra_fields");
    body
}

/// Instant `/runtime/oauth/token` — same keys as JS `exchangeCodeForToken`.
fn oauth_token_body(
    app_id: &str,
    code: &str,
    code_verifier: Option<&str>,
    refresh_token: Option<&str>,
    extra_fields: Option<&Value>,
) -> Value {
    let mut body = serde_json::json!({
        "app_id": app_id,
        "code": code,
    });
    insert_optional_str(&mut body, "code_verifier", code_verifier);
    insert_optional_str(&mut body, "refresh_token", refresh_token);
    insert_extra_fields(&mut body, extra_fields, "extra_fields");
    body
}

/// Instant `/runtime/signout` — same keys as JS `signOut`.
fn signout_body(app_id: &str, refresh_token: &str) -> Value {
    serde_json::json!({
        "app_id": app_id,
        "refresh_token": refresh_token,
    })
}

fn encode_query(s: &str) -> String {
    s.replace('%', "%25")
        .replace(' ', "%20")
        .replace('&', "%26")
        .replace('=', "%3D")
        .replace('+', "%2B")
        .replace('#', "%23")
        .replace('{', "%7B")
        .replace('}', "%7D")
        .replace('"', "%22")
}

fn insert_optional_str(body: &mut Value, key: &str, value: Option<&str>) {
    if let Some(value) = value {
        body.as_object_mut()
            .expect("body should be an object")
            .insert(key.to_string(), Value::String(value.to_string()));
    }
}

fn insert_extra_fields(body: &mut Value, extra_fields: Option<&Value>, key: &str) {
    if let Some(extra) = extra_fields {
        body.as_object_mut()
            .expect("body should be an object")
            .insert(key.to_string(), extra.clone());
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
    fn create_authorization_url_with_extra_fields_appends_to_redirect() {
        let auth = Auth::new("app");
        let extra = serde_json::json!({"handle": "ada"});
        let url = auth.create_authorization_url_with_extra_fields(
            "google",
            "https://example.com/cb",
            &extra,
        );
        assert!(
            url.contains("_instant_extra_fields"),
            "expected extra fields in url: {url}"
        );
        assert!(
            url.contains("%22handle%22"),
            "expected encoded handle in url: {url}"
        );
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

    #[test]
    fn id_token_body_matches_instant_oauth_route() {
        let extra = serde_json::json!({"handle": "ada"});
        let body = id_token_body(
            "app-1",
            "google",
            "jwt-token",
            Some("nonce-1"),
            Some("refresh-1"),
            Some(&extra),
        );
        assert_eq!(body["app_id"], "app-1");
        assert_eq!(body["client_name"], "google");
        assert_eq!(body["id_token"], "jwt-token");
        assert_eq!(body["nonce"], "nonce-1");
        assert_eq!(body["refresh_token"], "refresh-1");
        assert_eq!(body["extra_fields"]["handle"], "ada");
        assert!(body.get("app-id").is_none());
        assert!(body.get("id-token").is_none());
        assert!(body.get("client-name").is_none());
    }

    #[test]
    fn id_token_body_omits_optional_fields() {
        let body = id_token_body("app-1", "apple", "jwt-token", None, None, None);
        assert_eq!(
            body.as_object().expect("object").keys().len(),
            3,
            "expected only required Instant keys, got {body}"
        );
        assert!(body.get("nonce").is_none());
        assert!(body.get("refresh_token").is_none());
        assert!(body.get("extra_fields").is_none());
    }

    #[test]
    fn oauth_token_body_matches_instant_oauth_route() {
        let body = oauth_token_body(
            "app-1",
            "code-1",
            Some("verifier"),
            Some("refresh-1"),
            None,
        );
        assert_eq!(body["app_id"], "app-1");
        assert_eq!(body["code"], "code-1");
        assert_eq!(body["code_verifier"], "verifier");
        assert_eq!(body["refresh_token"], "refresh-1");
        assert!(body.get("app-id").is_none());
        assert!(body.get("code-verifier").is_none());
    }

    #[test]
    fn signout_body_matches_instant_signout_route() {
        let body = signout_body("app-1", "refresh-1");
        assert_eq!(body["app_id"], "app-1");
        assert_eq!(body["refresh_token"], "refresh-1");
        assert!(body.get("app-id").is_none());
        assert!(body.get("refresh-token").is_none());
    }

    #[test]
    fn mf7_user_debug_redacts_refresh_token() {
        let user = User {
            id: "u1".into(),
            email: Some("ada@example.test".into()),
            refresh_token: "secret-user-refresh-tok-999".into(),
        };
        let dbg = format!("{user:?}");
        assert!(
            !dbg.contains("secret-user-refresh-tok-999"),
            "User Debug leaked refresh_token: {dbg}"
        );
        assert!(dbg.contains("[REDACTED]"));

        let res = AuthResult {
            user,
            created: true,
        };
        let res_dbg = format!("{res:?}");
        assert!(
            !res_dbg.contains("secret-user-refresh-tok-999"),
            "AuthResult Debug leaked refresh_token: {res_dbg}"
        );
    }
}
