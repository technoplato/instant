//! Core [`AdminClient`] struct and HTTP transport.
//!
//! Holds the app id, admin token, and base URL for the InstantDB admin API.
//! Provides authenticated `post` and `get` helpers that other modules
//! (query, transact, auth, schema_deploy) extend via `impl AdminClient`.

use crate::error::{AdminError, Result};
use reqwest::Client;
use serde_json::Value;

/// Default InstantDB API base URL.
pub const DEFAULT_API_URI: &str = "https://api.instantdb.com";

/// HTTP client for the InstantDB admin API.
///
/// Provides authenticated access to query, transact, auth, and schema
/// management endpoints.
#[derive(Debug, Clone)]
pub struct AdminClient {
    pub app_id: String,
    pub admin_token: String,
    pub api_uri: String,
    http: Client,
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
