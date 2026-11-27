//! ┌─────────────────────────────────────────────────────────┐
//! │  QUERY                                                  │
//! │  InstaQL query execution via the admin REST API         │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.query({ "products": {} })                       │
//! │     └──▶ POST /admin/query                              │
//! │          Body: { "query": ... }                          │
//! │          Returns: { "products": [...] }                  │
//! │                                                         │
//! │   admin.query_as(query, Impersonate::Guest)             │
//! │     └──▶ POST /admin/query  + as-guest: true header     │
//! │                                                         │
//! │   Impersonate enum:                                     │
//! │   ├── Email(String)  → as-email header                  │
//! │   ├── Token(String)  → as-token header                  │
//! │   └── Guest          → as-guest header                  │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Queries are the primary read path. Admin query    │
//! │  bypasses permission rules unless impersonation is      │
//! │  used, making it the go-to for server-side reads.       │
//! │                                                         │
//! │  ALTERNATIVES: Could use the WebSocket reactor for      │
//! │  reads, but REST is simpler for one-shot queries.       │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Empty result sets, deeply nested queries,  │
//! │              impersonating non-existent users            │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/query.rs             │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use serde_json::{json, Value};

/// Impersonation mode for queries/transactions.
///
/// `Debug` redacts [`Impersonate::Token`] so `{:?}` logs never leak credentials.
#[derive(Clone)]
pub enum Impersonate {
    /// Query as a specific user by email.
    Email(String),
    /// Query as a specific user by refresh token.
    Token(String),
    /// Query as guest.
    Guest,
}

impl std::fmt::Debug for Impersonate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Impersonate::Email(email) => f.debug_tuple("Email").field(email).finish(),
            Impersonate::Token(_) => f.debug_tuple("Token").field(&"[REDACTED]").finish(),
            Impersonate::Guest => f.write_str("Guest"),
        }
    }
}

impl AdminClient {
    /// Execute a query against the InstantDB admin API.
    ///
    /// The query should be in InstaQL format, e.g.:
    /// ```json
    /// { "products": {} }
    /// ```
    pub async fn query(&self, query: &Value) -> Result<Value> {
        let body = json!({ "query": query });
        self.post("/admin/query", &body).await
    }

    /// Execute a query with impersonation.
    pub async fn query_as(&self, query: &Value, impersonate: &Impersonate) -> Result<Value> {
        let body = json!({ "query": query });
        let url = format!("{}/admin/query", self.api_uri);
        let mut req = reqwest::Client::new()
            .post(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token);

        match impersonate {
            Impersonate::Email(email) => {
                req = req.header("as-email", email);
            }
            Impersonate::Token(token) => {
                req = req.header("as-token", token);
            }
            Impersonate::Guest => {
                req = req.header("as-guest", "true");
            }
        }

        let resp = req.json(&body).send().await?;
        let status = resp.status().as_u16();
        let result: Value = resp.json().await?;

        if status >= 400 {
            let message = result
                .get("message")
                .or_else(|| result.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error")
                .to_string();
            return Err(crate::error::AdminError::Api { status, message });
        }

        Ok(result)
    }
}
