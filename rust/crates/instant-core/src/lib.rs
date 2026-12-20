//! ┌─────────────────────────────────────────────────────┐
//! │  LIB.RS — CRATE ROOT                               │
//! │  Re-exports all modules in the instant-core crate   │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  instant-core                                       │
//! │  ├── value        (Value type & val! macro)         │
//! │  ├── attrs        (attribute catalog)               │
//! │  ├── schema       (entity/link definitions)         │
//! │  ├── store        (EAV/AEV/VAE triple store)        │
//! │  ├── datalog      (pattern matching engine)         │
//! │  ├── instaql      (JSON query compiler)             │
//! │  ├── instatx      (transaction builder)             │
//! │  ├── instaml      (mutation transforms)             │
//! │  ├── query_validation (query schema checks)         │
//! │  ├── tx_validation    (tx schema checks)            │
//! │  ├── typed        (derive-macro trait layer)        │
//! │  ├── rules        (permission rule evaluation)      │
//! │  └── utils        (ids, strings, dates, objects)    │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Single crate root keeps the module tree flat  │
//! │  and lets downstream crates (`instant-client`,      │
//! │  `instant-admin`) depend on one import path.        │
//! │                                                     │
//! │  ALTERNATIVES: Workspace of micro-crates; rejected  │
//! │  because the modules share Value/Store types        │
//! │  tightly and splitting would cause circular deps.   │
//! │                                                     │
//! │  TESTED BY: Each module has inline #[cfg(test)]     │
//! │  plus integration tests in tests/*.rs               │
//! │  EDGE CASES: Module ordering matters for macro      │
//! │  visibility (val! must be in scope before users)    │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow -- src/lib.rs  │
//! └─────────────────────────────────────────────────────┘
//!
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
pub mod compact;
pub mod datalog;
pub mod delta;
pub mod instatx;
pub mod instaml;
pub mod instaql;
pub mod paging;
pub mod probe;
pub mod query_validation;
pub mod tx_validation;
pub mod typed;
pub mod typed_rows;
pub mod rules;
