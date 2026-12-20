//! ┌─────────────────────────────────────────────────────────┐
//! │  ERROR                                                  │
//! │  Error types and Result alias for the admin client      │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   AdminError                                            │
//! │   ├── Http(reqwest::Error)     transport failures       │
//! │   ├── Api { status, message }  server error responses   │
//! │   ├── Json(serde_json::Error)  de/serialization         │
//! │   ├── MissingField(String)     absent required fields   │
//! │   └── Other(String)            catch-all                │
//! │                                                         │
//! │   type Result<T> = std::result::Result<T, AdminError>;  │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Unified error type so callers can match on the    │
//! │  failure category (network vs server vs parsing) and    │
//! │  every public method returns the same Result type.      │
//! │                                                         │
//! │  ALTERNATIVES: Could use anyhow for simplicity, but     │
//! │  typed errors let consumers handle specific cases.      │
//! │                                                         │
//! │  TESTED BY: Exercised by all integration tests that     │
//! │             trigger error paths                         │
//! │  EDGE CASES: Non-JSON error bodies from server,         │
//! │              status 0 from connection failures           │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/error.rs             │
//! └─────────────────────────────────────────────────────────┘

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
