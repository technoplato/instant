//! ┌─────────────────────────────────────────────────────────┐
//! │  EPHEMERAL                                              │
//! │  Throwaway test apps with 14-day TTL                    │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   create_ephemeral_app("my-test")                       │
//! │     └──▶ POST /dash/apps/ephemeral  (no auth needed)    │
//! │          Returns: EphemeralApp { id, admin_token }       │
//! │                                                         │
//! │   create_ephemeral_client("my-test")                    │
//! │     └──▶ creates app + returns ready AdminClient         │
//! │                                                         │
//! │   ┌──────────────┐  14 days  ┌─────────┐               │
//! │   │ EphemeralApp │──────────▶│ deleted │               │
//! │   └──────────────┘   TTL     └─────────┘               │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Integration tests need isolated apps that don't   │
//! │  require real credentials or manual cleanup. Ephemeral  │
//! │  apps auto-expire so CI never leaks state.              │
//! │                                                         │
//! │  ALTERNATIVES: Could reuse a shared test app, but       │
//! │  parallel test runs would interfere with each other.    │
//! │                                                         │
//! │  TESTED BY: Used by all integration tests as setup      │
//! │  EDGE CASES: Network failures during creation, title    │
//! │              collisions (server handles dedup)           │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/ephemeral.rs         │
//! └─────────────────────────────────────────────────────────┘

use crate::client::{AdminClient, DEFAULT_API_URI};
use crate::error::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// An ephemeral InstantDB app (14-day TTL, no auth needed to create).
///
/// `Debug` redacts `admin_token` so `{:?}` logs never leak credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct EphemeralApp {
    pub id: String,
    pub admin_token: String,
    pub title: String,
}

impl std::fmt::Debug for EphemeralApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EphemeralApp")
            .field("id", &self.id)
            .field("admin_token", &"[REDACTED]")
            .field("title", &self.title)
            .finish()
    }
}

/// Response from creating an ephemeral app.
#[derive(Clone, Serialize, Deserialize)]
struct EphemeralResponse {
    app: EphemeralAppData,
    #[serde(default)]
    expires_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct EphemeralAppData {
    id: String,
    #[serde(rename = "admin-token", alias = "admin_token", alias = "adminToken")]
    admin_token: String,
    title: String,
}

/// Create an ephemeral InstantDB app.
///
/// No authentication required. The app has a 14-day TTL.
/// Returns an `EphemeralApp` with app_id and admin_token for subsequent API calls.
pub async fn create_ephemeral_app(title: &str) -> Result<EphemeralApp> {
    create_ephemeral_app_with_uri(DEFAULT_API_URI, title).await
}

/// Create an ephemeral app with a custom API URI.
pub async fn create_ephemeral_app_with_uri(api_uri: &str, title: &str) -> Result<EphemeralApp> {
    let body = json!({ "title": title });
    let resp = AdminClient::post_unauthed(api_uri, "/dash/apps/ephemeral", &body).await?;

    let app_data: EphemeralResponse = serde_json::from_value(resp)?;
    Ok(EphemeralApp {
        id: app_data.app.id,
        admin_token: app_data.app.admin_token,
        title: app_data.app.title,
    })
}

/// Create an ephemeral app and return a configured `AdminClient`.
pub async fn create_ephemeral_client(title: &str) -> Result<AdminClient> {
    let app = create_ephemeral_app(title).await?;
    Ok(AdminClient::new(&app.id, &app.admin_token))
}

/// Create an ephemeral app with a custom API URI and return a configured `AdminClient`.
pub async fn create_ephemeral_client_with_uri(api_uri: &str, title: &str) -> Result<AdminClient> {
    let app = create_ephemeral_app_with_uri(api_uri, title).await?;
    Ok(AdminClient::with_api_uri(&app.id, &app.admin_token, api_uri))
}
