//! ┌─────────────────────────────────────────────────────────┐
//! │  INSTANT-FUNCTIONS                                     │
//! │  Type-safe serverless triggers for InstantDB            │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  #[on_create(Action)]                                   │
//! │  async fn handle(ctx: CreateContext<Action>) { ... }     │
//! │                                                         │
//! │  #[on_update(UnlockState)]                              │
//! │  async fn handle(ctx: UpdateContext<UnlockState>) { ... }│
//! │                                                         │
//! │  #[on_delete(Action)]                                   │
//! │  async fn handle(ctx: DeleteContext<Action>) { ... }     │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  Modules:                                               │
//! │  ├── context  — CreateContext, UpdateContext, DeleteContext│
//! │  ├── differ   — SnapshotDiffer, TriggerEvent            │
//! │  ├── registry — HandlerRegistry                         │
//! │  └── runtime  — FunctionRuntime                         │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Firebase/Lambda-style triggers in Rust with       │
//! │  compile-time type safety from InstantDB schema.        │
//! │  The commander's poll loop becomes reactive triggers.   │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)], tests/runtime_socket,  │
//! │             tests/runtime_reliability,                  │
//! │             tests/live_own_instant                      │
//! │  EDGE CASES: Empty snapshots, concurrent triggers,      │
//! │              reconnect + re-diff after connection drop   │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial implementation (differ + contexts)  │
//! └─────────────────────────────────────────────────────────┘

pub mod context;
pub mod differ;
pub mod registry;
pub mod runtime;

pub mod prelude {
    pub use crate::context::*;
    pub use crate::differ::*;
    pub use crate::registry::*;
    pub use crate::runtime::*;
}
