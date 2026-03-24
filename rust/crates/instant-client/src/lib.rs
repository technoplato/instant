//! WebSocket client for real-time InstantDB subscriptions.
//!
//! Provides both async ([`InstantAsync`]) and blocking ([`InstantSync`]) APIs
//! for subscribing to InstaQL queries, executing transactions, and using
//! rooms (presence + topics). The [`Reactor`] manages the WebSocket connection,
//! applies server deltas to a local triple store, and re-evaluates queries.
//!
//! Corresponds to the `@instantdb/core` Reactor in the JS SDK.

pub mod auth;
pub mod error;
pub mod persistence;
pub mod protocol;
pub mod connection;
pub mod reactor;
pub mod storage;
pub mod streams;
pub mod sync_api;
pub mod async_api;
pub mod rooms;

pub use auth::Auth;
pub use async_api::InstantAsync;
pub use connection::ConnectionConfig;
pub use error::{ClientError, Result};
pub use protocol::{ClientMessage, ServerMessage};
pub use reactor::Reactor;
pub use rooms::Room;
pub use sync_api::InstantSync;
