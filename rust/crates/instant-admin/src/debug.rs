//! ┌─────────────────────────────────────────────────────────┐
//! │  DEBUG                                                  │
//! │  Permission-check dry runs for queries and transactions │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   debug_query(query, impersonate)                       │
//! │     └──▶ POST /admin/query_perms_check                  │
//! │          Returns: result + per-record check results     │
//! │                                                         │
//! │   debug_transact(tx_steps, impersonate)                 │
//! │     └──▶ POST /admin/transact_perms_check               │
//! │          Returns: { tx-id, all-checks-ok? }             │
//! │          Does NOT commit the transaction                 │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Lets developers test permission rules without     │
//! │  side effects. Essential for iterating on CEL rules     │
//! │  before deploying them to production.                   │
//! │                                                         │
//! │  ALTERNATIVES: Could run real queries and roll back,    │
//! │  but dry-run is safer and shows per-record details.     │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Impersonating non-existent users,          │
//! │              queries referencing undefined entities      │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/debug.rs             │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use crate::query::Impersonate;
use serde_json::{json, Value};

impl AdminClient {
    /// Debug a query: runs it with permission checks and returns both the
    /// result and per-record check results. Requires impersonation context.
    pub async fn debug_query(
        &self,
        query: &Value,
        impersonate: &Impersonate,
    ) -> Result<Value> {
        let body = json!({ "query": query });
        let url = format!("{}/admin/query_perms_check", self.api_uri);
        let mut req = reqwest::Client::new()
            .post(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token);

        match impersonate {
            Impersonate::Email(email) => req = req.header("as-email", email),
            Impersonate::Token(token) => req = req.header("as-token", token),
            Impersonate::Guest => req = req.header("as-guest", "true"),
        }

        let resp = req.json(&body).send().await?;
        let status = resp.status().as_u16();
        let result: Value = resp.json().await?;

        if status >= 400 {
            let message = result
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("debug query failed")
                .to_string();
            return Err(crate::error::AdminError::Api { status, message });
        }

        Ok(result)
    }

    /// Debug a transaction: dry-run with permission checks, does NOT commit.
    /// Returns `{ "tx-id": N, "all-checks-ok?": bool }`.
    pub async fn debug_transact(
        &self,
        tx_steps: &Value,
        impersonate: &Impersonate,
    ) -> Result<Value> {
        let body = json!({ "tx-steps": tx_steps });
        let url = format!("{}/admin/transact_perms_check", self.api_uri);
        let mut req = reqwest::Client::new()
            .post(&url)
            .header("app-id", &self.app_id)
            .bearer_auth(&self.admin_token);

        match impersonate {
            Impersonate::Email(email) => req = req.header("as-email", email),
            Impersonate::Token(token) => req = req.header("as-token", token),
            Impersonate::Guest => req = req.header("as-guest", "true"),
        }

        let resp = req.json(&body).send().await?;
        let status = resp.status().as_u16();
        let result: Value = resp.json().await?;

        if status >= 400 {
            let message = result
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("debug transact failed")
                .to_string();
            return Err(crate::error::AdminError::Api { status, message });
        }

        Ok(result)
    }
}
