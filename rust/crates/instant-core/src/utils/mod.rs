//! ┌─────────────────────────────────────────────────┐
//! │  UTILS                                          │
//! │  Shared utility modules for the core crate      │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   ┌─────────┐  ┌────────┐  ┌─────────┐          │
//! │   │ object  │  │ dates  │  │   id    │          │
//! │   │ deep    │  │ parse  │  │  uuid   │          │
//! │   │ merge   │  │ coerce │  │  v4     │          │
//! │   └─────────┘  └───┬────┘  └─────────┘          │
//! │                    │                             │
//! │   ┌─────────┐  ┌───┴────┐                        │
//! │   │ strings │  │ pgtime │                        │
//! │   │ compare │  │ tz map │                        │
//! │   └─────────┘  └────────┘                        │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Groups small, focused helpers that don't   │
//! │  belong in any single domain module. Keeps the   │
//! │  crate root clean and lets each utility evolve   │
//! │  independently.                                  │
//! │                                                  │
//! │  ALTERNATIVES: Inline helpers in each consumer   │
//! │  module — rejected because several are reused    │
//! │  across query, store, and transaction layers.    │
//! │                                                  │
//! │  TESTED BY: Each sub-module has inline #[test],  │
//! │  plus crates/instant-core/tests/utils_*_test.rs  │
//! │  EDGE CASES: See individual sub-modules          │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/mod.rs          │
//! └─────────────────────────────────────────────────┘
//!
//! Utility modules shared across the core crate.
//!
//! Provides helpers for object manipulation ([`object`]), date parsing
//! ([`dates`], [`pgtime`]), UUID generation ([`id`]), and string
//! comparison ([`strings`]).

pub mod object;
pub mod dates;
pub mod pgtime;
pub mod id;
pub mod strings;
