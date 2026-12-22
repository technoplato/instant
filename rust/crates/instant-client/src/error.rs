//! ┌─────────────────────────────────────────────────┐
//! │  CLIENT ERROR                                    │
//! │  Error types for the WebSocket client            │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   ClientError                                    │
//! │   ├── WebSocket(tungstenite::Error)               │
//! │   ├── ConnectionClosed                           │
//! │   ├── NotConnected                               │
//! │   ├── AttrsNotReady                              │
//! │   ├── AuthFailed(String)                         │
//! │   ├── ServerError(String)                        │
//! │   ├── Refused(Box<MutationError>)                │
//! │   ├── Json(serde_json::Error)                    │
//! │   ├── Timeout(String)                            │
//! │   ├── Interrupted { cause, detail }              │
//! │   └── Other(String)                              │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Central error enum so callers get one      │
//! │       Result type for all client operations.      │
//! │  ALTERNATIVES: anyhow (too opaque for lib code)  │
//! │  TESTED BY: all integration tests implicitly     │
//! │  EDGE CASES: AttrsNotReady before InitOk;        │
//! │              ConnectionClosed mid-request         │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-client/src/error.rs             │
//! └─────────────────────────────────────────────────┘
//!
//! Error types for the WebSocket client.
//!
//! [`ClientError`] covers WebSocket transport failures, connection lifecycle
//! events (closed, not connected), authentication errors, server-reported
//! errors, and timeouts. All public methods in this crate return `Result<T>`
//! which is an alias for `std::result::Result<T, ClientError>`.

use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClientError {
    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tungstenite::Error),

    #[error("Connection closed")]
    ConnectionClosed,

    #[error("Not connected")]
    NotConnected,

    #[error("Attrs not ready: server has not sent InitOk yet")]
    AttrsNotReady,

    #[error("Authentication failed: {0}")]
    AuthFailed(String),

    #[error("Server error: {0}")]
    ServerError(String),

    /// The server refused a write for good, in all its words.
    #[error("Server error: {}", .0.message)]
    Refused(Box<crate::reactor::MutationError>),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Timeout: {0}")]
    Timeout(String),

    /// A socket that could not be opened, in the words of the host that owns
    /// it ([`crate::host::HostSockets::closed`]).
    #[error("{detail}")]
    Interrupted {
        cause: crate::failing::Cause,
        detail: String,
    },

    /// The write's host took it back before a server was given it
    /// ([`crate::Reactor::discard_waiting`]), or the one that had taken its
    /// place.
    #[error("the write was taken back")]
    TakenBack,

    /// The client's store on disk refused or failed.
    #[error("Store: {0}")]
    Persistence(String),

    /// An HTTP request the server refused, with its status and error type
    /// (`permission-denied`, `validation-failed`, ...).
    #[error("HTTP {status}: {message}")]
    Http {
        status: u16,
        server_type: Option<String>,
        message: String,
    },

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, ClientError>;
