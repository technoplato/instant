//! ┌─────────────────────────────────────────────────────────┐
//! │  AUTH                                                   │
//! │  Magic codes, tokens, and user management               │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   Client                      Server                    │
//! │   ┌──────────────┐    POST   ┌──────────────────┐      │
//! │   │ create_magic │──────────▶│ /admin/magic_code│      │
//! │   │ verify_magic │──────────▶│ /admin/verify_.. │      │
//! │   │ create_token │──────────▶│ /admin/refresh.. │      │
//! │   │ get_user     │──────────▶│ /admin/users     │      │
//! │   │ delete_user  │──DELETE──▶│ /admin/users     │      │
//! │   │ sign_out     │──────────▶│ /admin/sign_out  │      │
//! │   │ verify_token │──────────▶│ /runtime/auth/.. │      │
//! │   └──────────────┘           └──────────────────┘      │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Centralizes all auth operations behind typed      │
//! │  methods instead of raw HTTP calls scattered across     │
//! │  consumer code.                                         │
//! │                                                         │
//! │  ALTERNATIVES: Could use the runtime WebSocket auth     │
//! │  flow, but admin REST is simpler for server-to-server.  │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: URL-encoding emails with +/@, missing      │
//! │              refresh tokens, expired magic codes         │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/auth.rs              │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// A user in the InstantDB auth system.
///
/// `Debug` redacts `refresh_token` so `{:?}` logs never leak credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct AppUser {
    pub id: String,
    pub email: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
}

impl std::fmt::Debug for AppUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppUser")
            .field("id", &self.id)
            .field("email", &self.email)
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

/// Response from magic code generation.
///
/// `Debug` redacts `code` so `{:?}` logs never leak one-time auth codes.
#[derive(Clone, Serialize, Deserialize)]
pub struct MagicCode {
    pub code: String,
}

impl std::fmt::Debug for MagicCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MagicCode")
            .field("code", &"[REDACTED]")
            .finish()
    }
}

/// Response from magic code verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyResult {
    pub user: AppUser,
}

impl AdminClient {
    /// Generate a magic code for the given email (does not send email).
    ///
    /// Useful for testing: get the code directly without email delivery.
    pub async fn create_magic_code(&self, email: &str) -> Result<MagicCode> {
        let body = json!({ "email": email });
        let resp = self.post("/admin/magic_code", &body).await?;
        Ok(serde_json::from_value(resp)?)
    }

    /// Send a magic code to the given email address.
    pub async fn send_magic_code(&self, email: &str) -> Result<()> {
        let body = json!({ "email": email });
        self.post("/admin/send_magic_code", &body).await?;
        Ok(())
    }

    /// Verify a magic code and return the authenticated user.
    pub async fn verify_magic_code(&self, email: &str, code: &str) -> Result<VerifyResult> {
        let body = json!({ "email": email, "code": code });
        let resp = self.post("/admin/verify_magic_code", &body).await?;
        Ok(serde_json::from_value(resp)?)
    }

    /// Create or get a refresh token for a user identified by email.
    pub async fn create_token_by_email(&self, email: &str) -> Result<AppUser> {
        let body = json!({ "email": email });
        let resp = self.post("/admin/refresh_tokens", &body).await?;
        let user = resp.get("user").cloned().unwrap_or(resp);
        Ok(serde_json::from_value(user)?)
    }

    /// Create or get a refresh token for a user identified by ID.
    pub async fn create_token_by_id(&self, user_id: &str) -> Result<AppUser> {
        let body = json!({ "id": user_id });
        let resp = self.post("/admin/refresh_tokens", &body).await?;
        let user = resp.get("user").cloned().unwrap_or(resp);
        Ok(serde_json::from_value(user)?)
    }

    /// Get a user by email.
    pub async fn get_user_by_email(&self, email: &str) -> Result<AppUser> {
        let resp = self
            .get(&format!("/admin/users?email={}", urlencoded(email)))
            .await?;
        let user = resp.get("user").cloned().unwrap_or(resp);
        Ok(serde_json::from_value(user)?)
    }

    /// Get a user by ID.
    pub async fn get_user_by_id(&self, user_id: &str) -> Result<AppUser> {
        let resp = self
            .get(&format!("/admin/users?id={}", urlencoded(user_id)))
            .await?;
        let user = resp.get("user").cloned().unwrap_or(resp);
        Ok(serde_json::from_value(user)?)
    }

    /// Delete a user by email.
    pub async fn delete_user_by_email(&self, email: &str) -> Result<()> {
        self.delete(&format!("/admin/users?email={}", urlencoded(email)))
            .await?;
        Ok(())
    }

    /// Delete a user by ID.
    pub async fn delete_user_by_id(&self, user_id: &str) -> Result<()> {
        self.delete(&format!("/admin/users?id={}", urlencoded(user_id)))
            .await?;
        Ok(())
    }

    /// Sign out a user by email.
    pub async fn sign_out_by_email(&self, email: &str) -> Result<()> {
        let body = json!({ "email": email });
        self.post("/admin/sign_out", &body).await?;
        Ok(())
    }

    /// Sign out a user by ID.
    pub async fn sign_out_by_id(&self, user_id: &str) -> Result<()> {
        let body = json!({ "id": user_id });
        self.post("/admin/sign_out", &body).await?;
        Ok(())
    }

    /// Verify a refresh token and return the associated user.
    ///
    /// This validates the token against the InstantDB server and returns
    /// the user if valid. Equivalent to the JS SDK's `auth.verifyToken()`.
    pub async fn verify_token(&self, refresh_token: &str) -> Result<AppUser> {
        let body = json!({ "app-id": self.app_id, "refresh-token": refresh_token });
        let resp: serde_json::Value =
            crate::client::AdminClient::post_unauthed(
                &self.api_uri, "/runtime/auth/verify_refresh_token", &body
            ).await?;
        serde_json::from_value(resp["user"].clone())
            .map_err(|e| crate::error::AdminError::Api {
                status: 0,
                message: format!("Failed to parse user: {}", e),
            })
    }

    /// Look up a user by their refresh token.
    pub async fn get_user_by_refresh_token(&self, token: &str) -> Result<AppUser> {
        let encoded = urlencoded(token);
        let resp = self
            .get(&format!(
                "/admin/users?app_id={}&refresh_token={}",
                self.app_id, encoded
            ))
            .await?;
        let user = resp.get("user").cloned().unwrap_or(resp);
        Ok(serde_json::from_value(user)?)
    }

    /// Delete a user by their refresh token.
    pub async fn delete_user_by_refresh_token(&self, token: &str) -> Result<()> {
        let encoded = urlencoded(token);
        self.delete(&format!(
            "/admin/users?app_id={}&refresh_token={}",
            self.app_id, encoded
        ))
        .await?;
        Ok(())
    }

    /// Sign out a user by their refresh token.
    pub async fn sign_out_by_refresh_token(&self, token: &str) -> Result<()> {
        let body = json!({ "refresh_token": token });
        self.post("/admin/sign_out", &body).await?;
        Ok(())
    }
}

fn urlencoded(s: &str) -> String {
    s.replace('%', "%25")
        .replace(' ', "%20")
        .replace('+', "%2B")
        .replace('@', "%40")
        .replace('&', "%26")
        .replace('=', "%3D")
        .replace('?', "%3F")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mf7_magic_code_debug_redacts_code() {
        let code = MagicCode {
            code: "123456".into(),
        };
        let dbg = format!("{code:?}");
        assert!(
            !dbg.contains("123456"),
            "MagicCode Debug leaked code: {dbg}"
        );
        assert!(
            dbg.contains("[REDACTED]"),
            "MagicCode Debug should format code as [REDACTED]: {dbg}"
        );
    }
}
