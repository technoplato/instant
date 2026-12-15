//! ┌─────────────────────────────────────────────────────────┐
//! │  LIB                                                    │
//! │  Crate root for instant-client: real-time InstantDB     │
//! │  WebSocket client with async and blocking APIs          │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   ┌──────────┐    ┌──────────┐    ┌──────────────────┐  │
//! │   │ async_api │    │ sync_api │    │     auth         │  │
//! │   │ (public)  │    │ (public) │    │  (magic code,    │  │
//! │   └─────┬─────┘    └─────┬────┘    │   OAuth, guest)  │  │
//! │         │                │         └──────────────────┘  │
//! │         └───────┬────────┘                               │
//! │                 ▼                                        │
//! │          ┌─────────────┐     ┌──────────┐               │
//! │          │   reactor   │────▶│ protocol │               │
//! │          │ (core loop) │     │ (msgs)   │               │
//! │          └──────┬──────┘     └──────────┘               │
//! │                 │                                        │
//! │      ┌──────────┼──────────┐                             │
//! │      ▼          ▼          ▼                             │
//! │ ┌──────────┐ ┌────────┐ ┌───────────┐                   │
//! │ │connection│ │streams │ │persistence│                    │
//! │ │(WS transport)       │ │(local KV) │                   │
//! │ └──────────┘ └────────┘ └───────────┘                   │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Single entry point that re-exports the public     │
//! │  API surface. Consumers only need `use instant_client::` │
//! │  to access InstantAsync, InstantSync, Reactor, etc.     │
//! │                                                         │
//! │  ALTERNATIVES: Could split into separate crates per     │
//! │  API layer, but a single crate with modules keeps the   │
//! │  dependency graph simple for an SDK this size.           │
//! │                                                         │
//! │  TESTED BY: Each submodule has inline #[cfg(test)] mod  │
//! │  EDGE CASES: Feature-gated re-exports (rooms, streams)  │
//! │  only available when the reactor supports them.          │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK @instantdb/core    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- lib.rs          │
//! └─────────────────────────────────────────────────────────┘

pub mod async_api;
pub mod auth;
pub mod connection;
pub mod error;
pub mod persistence;
pub mod presence;
pub mod protocol;
pub mod reactor;
pub mod rooms;
pub mod storage;
pub mod streams;
pub mod sync_api;

pub use async_api::InstantAsync;
pub use auth::Auth;
pub use connection::{ClientOptions, ConnectionConfig};
pub use error::{ClientError, Result};
pub use presence::{
    install_presence_panic_hook, shutdown_with_presence, suppress_presence_panic_exit,
    wait_for_shutdown_signal, PanicExitSuppressGuard, PresenceHeartbeat,
    DEFAULT_PRESENCE_FLUSH_TIMEOUT, PANIC_EXIT_CODE,
};
pub use protocol::{ClientMessage, ServerMessage};
pub use reactor::{
    Clock, ConnectionStatus, Counters, Liveness, QueryLiveness, QueryState, Reactor,
};
pub use rooms::Room;
pub use sync_api::InstantSync;
