//! Core data engine for the InstantDB Rust SDK.
//!
//! This crate ports the client-side data layer from the InstantDB JavaScript SDK.
//! It provides a triple store with EAV/AEV/VAE indexes, a datalog query engine,
//! the InstaQL query compiler, transaction building (instatx) and mutation
//! transforms (instaml), schema definitions, permission rules, and validation.
//!
//! No network I/O lives here -- see `instant-client` for WebSocket subscriptions
//! and `instant-admin` for the HTTP admin API.

pub mod value;
pub mod utils;
pub mod schema;
pub mod attrs;
pub mod triple;
pub mod store;
pub mod datalog;
pub mod instatx;
pub mod instaml;
pub mod instaql;
pub mod query_validation;
pub mod tx_validation;
pub mod typed;
pub mod rules;
