//! ┌─────────────────────────────────────────────────────────┐
//! │  INSTANT-ADMIN                                         │
//! │  HTTP admin client for InstantDB server operations     │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   Rust Client            InstantDB Server              │
//! │   ┌──────────┐   REST   ┌──────────────┐              │
//! │   │ AdminCli │──────────│ /admin/*     │              │
//! │   │          │  HTTP    │ /dash/*      │              │
//! │   │ .query() │◄────────│              │              │
//! │   │ .transact│  JSON   │ /runtime/*   │              │
//! │   │ .auth()  │──────────│              │              │
//! │   └──────────┘          └──────────────┘              │
//! │                                                        │
//! │   Modules:                                             │
//! │   ├── auth          Magic codes, tokens, guests        │
//! │   ├── query         InstaQL query execution            │
//! │   ├── transact      InstaML transaction submission     │
//! │   ├── schema_deploy Schema push to server              │
//! │   ├── storage       File upload/download               │
//! │   ├── rooms         Presence + cursors                 │
//! │   ├── subscribe     Realtime subscriptions             │
//! │   ├── impersonate   User impersonation                 │
//! │   ├── ephemeral     Throwaway test apps                │
//! │   └── debug         Debug/diagnostic endpoints         │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Separates HTTP transport from core data logic.   │
//! │  Core crate handles InstaQL/InstaML/datalog; this      │
//! │  crate owns the REST API surface and auth flows.       │
//! │                                                        │
//! │  ALTERNATIVES: Could embed HTTP calls inside           │
//! │  instant-core, but that couples transport to logic     │
//! │  and makes offline/mock testing harder.                │
//! │                                                        │
//! │  TESTED BY: crates/instant-admin/src/transact.rs       │
//! │             crates/instant-admin/src/schema_deploy.rs  │
//! │             (integration tests via instant-test pool)  │
//! │  EDGE CASES: Auth token refresh, ephemeral app         │
//! │              cleanup, rate limiting, timeout handling   │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/instant-admin/src/lib.rs              │
//! └─────────────────────────────────────────────────────────┘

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
