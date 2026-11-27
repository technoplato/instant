//! ┌──────────────────────────────────────────────────────────────────────────────┐
//! │  TEST SUPPORT                                                                │
//! ├──────────────────────────────────────────────────────────────────────────────┤
//! │  Shared test support for instant-client and instant-functions.               │
//! │                                                                              │
//! │  - `fake_server`: an in-process Instant server on 127.0.0.1 (no network).    │
//! │  - `live`: the one gate every test that needs a real server goes through.    │
//! │                                                                              │
//! │  instant-functions' tests include this folder by path                        │
//! │  (`#[path = "../../instant-client/tests/support/mod.rs"]`), so there is one  │
//! │  copy of the fake server.                                                    │
//! │                                                                              │
//! │  HISTORY: git log --oneline --follow --                                      │
//! │    crates/instant-client/tests/support/mod.rs                                │
//! └──────────────────────────────────────────────────────────────────────────────┘

#![allow(dead_code)]

pub(crate) mod fake_server;
pub(crate) mod live;

#[allow(unused_imports)]
pub(crate) use fake_server::*;
