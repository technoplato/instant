//! ┌─────────────────────────────────────────────────────────┐
//! │  IMPERSONATE                                            │
//! │  Chainable user impersonation for admin operations      │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.as_user(Impersonate::Email("alice@.."))         │
//! │     └──▶ ImpersonatedClient { admin, impersonate }      │
//! │          ├── .query(q)         as-email header           │
//! │          ├── .debug_query(q)   as-email header           │
//! │          └── .debug_transact() as-email header           │
//! │                                                         │
//! │   admin.get_user_from_request(headers)                  │
//! │     └──▶ extracts __instant_auth cookie → verify_token  │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Permission rules depend on who's making the       │
//! │  request. Impersonation lets admins test and debug      │
//! │  queries from any user's perspective.                   │
//! │                                                         │
//! │  ALTERNATIVES: Could pass impersonation params to       │
//! │  each method, but a scoped client is more ergonomic.    │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Missing cookies, expired tokens,           │
//! │              impersonating deleted users                 │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/impersonate.rs       │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use crate::query::Impersonate;
use serde_json::Value;

/// An admin client scoped to a specific user's permission context.
/// Created by [`AdminClient::as_user`].
pub struct ImpersonatedClient<'a> {
    admin: &'a AdminClient,
    impersonate: Impersonate,
}

impl AdminClient {
    /// Create an impersonated context. Returns an [`ImpersonatedClient`]
    /// where all queries and transactions run as the specified user.
    pub fn as_user(&self, impersonate: Impersonate) -> ImpersonatedClient<'_> {
        ImpersonatedClient {
            admin: self,
            impersonate,
        }
    }

    /// Extract a user from an HTTP request's cookies/headers.
    /// Looks for an `__instant_auth` cookie containing the refresh token.
    pub async fn get_user_from_request(
        &self,
        headers: &[(String, String)],
    ) -> Result<Option<Value>> {
        // Look for the __instant_auth cookie.
        let cookie_header = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
            .map(|(_, v)| v.as_str());

        let token = cookie_header.and_then(|cookies| {
            cookies.split(';').find_map(|c| {
                let c = c.trim();
                if c.starts_with("__instant_auth=") {
                    Some(c.trim_start_matches("__instant_auth=").to_string())
                } else {
                    None
                }
            })
        });

        match token {
            Some(t) => {
                match self.verify_token(&t).await {
                    Ok(user) => Ok(Some(serde_json::to_value(user).unwrap_or(Value::Null))),
                    Err(_) => Ok(None),
                }
            }
            None => Ok(None),
        }
    }
}

impl<'a> ImpersonatedClient<'a> {
    /// Execute a query as the impersonated user.
    pub async fn query(&self, query: &Value) -> Result<Value> {
        self.admin.query_as(query, &self.impersonate).await
    }

    /// Execute a debug query as the impersonated user.
    pub async fn debug_query(&self, query: &Value) -> Result<Value> {
        self.admin.debug_query(query, &self.impersonate).await
    }

    /// Execute a debug transaction as the impersonated user.
    pub async fn debug_transact(&self, tx_steps: &Value) -> Result<Value> {
        self.admin.debug_transact(tx_steps, &self.impersonate).await
    }
}
