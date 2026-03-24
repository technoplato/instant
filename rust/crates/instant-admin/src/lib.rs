//! HTTP admin client for InstantDB server operations.
//!
//! Wraps the InstantDB REST admin API (`/admin/*` and `/dash/*` endpoints)
//! with typed Rust methods for querying, transacting, auth (magic codes and
//! tokens), schema deployment, and ephemeral app management.
//!
//! Corresponds to the `@instantdb/admin` npm package in the JS SDK.

pub mod error;
pub mod client;
pub mod debug;
pub mod ephemeral;
pub mod impersonate;
pub mod query;
pub mod rooms;
pub mod storage;
pub mod subscribe;
pub mod transact;
pub mod auth;
pub mod schema_deploy;

pub use client::AdminClient;
pub use ephemeral::{create_ephemeral_app, create_ephemeral_client, EphemeralApp};
pub use error::{AdminError, Result};
pub use query::Impersonate;
