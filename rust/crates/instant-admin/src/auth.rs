use crate::client::AdminClient;
use crate::error::Result;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// A user in the InstantDB auth system.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppUser {
    pub id: String,
    pub email: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
}

/// Response from magic code generation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MagicCode {
    pub code: String,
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
