//! ┌─────────────────────────────────────────────────────────┐
//! │  INSTANT-TEST                                          │
//! │  Test utilities for InstantDB integration tests        │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   Test fn               DbPool                         │
//! │   ┌────────┐  checkout  ┌─────────────────────┐       │
//! │   │ #[inst_│───────────▶│ ┌───┐┌───┐┌───┐┌───┐│       │
//! │   │  test] │            │ │DB1││DB2││DB3││DB4││       │
//! │   │        │◄───────────│ └───┘└───┘└───┘└───┘│       │
//! │   └────────┘  checkin   └─────────────────────┘       │
//! │                           ephemeral apps               │
//! │                                                        │
//! │   Modules:                                             │
//! │   ├── pool        DbPool + EphemeralDb lifecycle       │
//! │   ├── assertions  Query/transact assertion helpers     │
//! │   └── ts_interop  TypeScript round-trip test harness   │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Integration tests need real InstantDB apps but   │
//! │  creating one per test is slow. The pool pre-creates   │
//! │  ephemeral apps and recycles them across tests.        │
//! │                                                        │
//! │  ALTERNATIVES: One shared DB (test pollution), mocks   │
//! │  (miss real bugs), Docker per test (too slow).         │
//! │                                                        │
//! │  TESTED BY: Used by all #[instant_test] integration    │
//! │             tests across the workspace                 │
//! │  EDGE CASES: Pool exhaustion, schema deploy failure,   │
//! │              concurrent checkout, cleanup on panic      │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial port from JS SDK test helpers     │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/instant-test/src/lib.rs               │
//! └─────────────────────────────────────────────────────────┘

pub mod pool;
pub mod assertions;
pub mod ts_interop;

pub use pool::{DbPool, EphemeralDb};
