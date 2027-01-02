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
//! │ │connection│ │streams │ │  durable  │                   │
//! │ │(WS transport)       │ │ (thread)  │                   │
//! │ └──────────┘ └────────┘ └─────┬─────┘                   │
//! │                               ▼                         │
//! │                         ┌───────────┐                   │
//! │                         │  persist  │                   │
//! │                         │ (SQLite)  │                   │
//! │                         └───────────┘                   │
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

// The `native-socket` feature (on by default) is this crate's own network
// code: its WebSocket, and the HTTP calls of auth, storage and the two
// client APIs built on them. A host that owns the socket (`host`) builds
// without it, and so without a TLS stack: the reactor, the stores and the
// patches are the same either way.
#[cfg(feature = "native-socket")]
pub mod async_api;
#[cfg(feature = "native-socket")]
pub mod auth;
pub mod connection;
mod counts;
pub mod error;
mod failing;
pub mod durable;
pub mod frames;
pub mod host;
mod listener;
mod named_attrs;
pub mod paging;
pub mod patch;
pub mod persist;
#[cfg(feature = "native-socket")]
pub mod presence;
pub mod protocol;
pub mod push;
pub mod query_data;
pub mod reactor;
#[cfg(feature = "native-socket")]
pub mod rooms;
pub mod rows;
#[cfg(feature = "native-socket")]
pub mod storage;
pub mod streams;
#[cfg(feature = "native-socket")]
pub mod sync_api;
mod traffic;
pub mod watch;
#[cfg(feature = "native-socket")]
mod ws;

#[cfg(feature = "native-socket")]
pub use async_api::InstantAsync;
#[cfg(feature = "native-socket")]
pub use auth::Auth;
pub use connection::{ClientOptions, ConnectionConfig, SocketTotals};
pub use durable::{Durable, DurableOptions};
pub use error::{ClientError, Result};
pub use failing::{Cause, Failure, Interruption, QueryFailure};
pub use paging::{CatchUpError, CatchUpState, Cursor, PageInfo, SettledFence};
pub use patch::{CollectionChange, PatchLog, QueryPatch, RowsChange};
pub use host::{HostCommand, HostSocketDriver, HostSockets};
pub use persist::{
    Durability, PageLimit, PersistMetrics, RefusalKind, RefusedCounts, RefusedSummary, Retention,
    WhenFull,
};
#[cfg(feature = "native-socket")]
pub use presence::{
    install_presence_panic_hook, shutdown_with_presence, suppress_presence_panic_exit,
    wait_for_shutdown_signal, PanicExitSuppressGuard, PresenceHeartbeat,
    DEFAULT_PRESENCE_FLUSH_TIMEOUT, PANIC_EXIT_CODE,
};
pub use protocol::{ClientMessage, ServerMessage};
pub use push::{FetchResult, PushDelta, PushError, PushMark, PushOp, PushOutcome};
pub use query_data::{QueryData, ResultInfo};
pub use reactor::{
    query_hash, Answer, Answered, Clock, ConnectionEvent, ConnectionStatus, Counters, Join, Joined, ListChange,
    ListWord, ListsTold, Liveness, MutationError, Progress, QueryLiveness, QueryState, QueuedWrite, Reactor, SavedRow,
    ServerAnswer, TakenBack, Waiting,
};
#[cfg(feature = "native-socket")]
pub use rooms::Room;
pub use rows::{HeldRow, RowChange, RowNews, RowWatch};
#[cfg(feature = "native-socket")]
pub use sync_api::InstantSync;
pub use traffic::{shape_of, Carried, Traffic};
