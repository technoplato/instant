//! Ephemeral app creation for testing and development.
//!
//! Creates short-lived InstantDB apps (14-day TTL) with no authentication
//! required. Useful for integration tests and CI pipelines. Returns an
//! [`EphemeralApp`] containing the app id and admin token, or a ready-to-use
//! [`AdminClient`] via [`create_ephemeral_client`].

use crate::client::{AdminClient, DEFAULT_API_URI};
use crate::error::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// An ephemeral InstantDB app (14-day TTL, no auth needed to create).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EphemeralApp {
    pub id: String,
    pub admin_token: String,
    pub title: String,
}

/// Response from creating an ephemeral app.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct EphemeralResponse {
    app: EphemeralAppData,
    #[serde(default)]
    expires_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
