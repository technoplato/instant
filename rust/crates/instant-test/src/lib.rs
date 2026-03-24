//! Test utilities for InstantDB integration tests.
//!
//! Provides ephemeral database pooling ([`DbPool`]), assertion helpers
//! ([`assertions`]), and a TypeScript cross-language test harness
//! ([`ts_interop`]) for verifying Rust/JS parity.

pub mod pool;
pub mod assertions;
pub mod ts_interop;

pub use pool::{DbPool, EphemeralDb};
