//! Error types for the admin client.
//!
//! [`AdminError`] covers HTTP transport failures, API-level errors (with
//! status code and message), JSON serialization issues, and missing fields.
//! All public methods in this crate return `Result<T>` which is an alias
//! for `std::result::Result<T, AdminError>`.

use thiserror::Error;

#[derive(Error, Debug)]
pub enum AdminError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("API error ({status}): {message}")]
    Api { status: u16, message: String },

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Missing required field: {0}")]
    MissingField(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, AdminError>;
