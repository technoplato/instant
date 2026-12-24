//! The compact store: the same triples, queries and answers as `crate::store`
//! and `crate::instaql`, held and computed for a client that keeps thousands
//! of rows and hears them restated many times a minute.
//!
//! - [`val`]: ids and values in 24 bytes, most with no allocation.
//! - [`raw`]: triples as they arrive, compared with what is held before
//!   anything is built.
//! - [`store`]: [`CompactStore`], one shared slice of triples per entity; each
//!   change of what the server confirmed, as the entities it touched
//!   ([`CompactDiff`]); and entities read back from a copy ([`EntityLoader`]).
//! - [`query`]: InstaQL over it, answering with rows that share the store's
//!   memory ([`query::Snapshot`]); and an answer kept in step with the store
//!   by the entities that changed ([`IncrementalQuery`]).
//! - [`wire`]: a server result read straight from a frame's text.
//!
//! `crate::store` and `crate::instaql::query` stay as the reference the
//! parity tests hold this against.

pub mod query;
pub mod raw;
pub mod store;
#[cfg(test)]
mod store_links_tests;
pub mod val;
pub mod wire;

pub use query::{query, IncrementalQuery, Rows, Snapshot};
pub use raw::{RawE, RawT, RawTriple, RawV, TripleSource};
/// The one refresh delta of this crate: the compact store takes the same
/// value the reference store does.
pub use crate::delta::TriplesDelta;
pub use store::{
    apply_catalog_step, step_writes_one_entity, ApplyStats, AttrSym, CompactDiff, CompactStore, Datom, Datoms,
    EntityLoader, CHANGES_KEPT,
};
pub use val::{Eid, EidRef, SVal, Uuid};
