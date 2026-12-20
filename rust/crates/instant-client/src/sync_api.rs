//! ┌─────────────────────────────────────────────────────────┐
//! │  SYNC API                                               │
//! │  Blocking client interface (InstantSync) for non-async  │
//! │  code, CLI tools, and TUI applications                  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   Non-async code (CLI, TUI, scripts)                    │
//! │       │                                                 │
//! │       ▼                                                 │
//! │   ┌──────────────┐                                      │
//! │   │ InstantSync   │                                     │
//! │   │  .query()     │── blocks ──▶ QueryResult            │
//! │   │  .transact()  │── blocks ──▶ Result<Option<i64>>    │
//! │   │  .transact_chunks() ── blocks ──▶ Result            │
//! │   │  .subscribe() │── spawns ──▶ Subscription (RAII)    │
//! │   │  .publish_*() │── blocks ──▶ rooms                  │
//! │   └──────┬────────┘                                     │
//! │          │ runtime.block_on(...)                         │
//! │          ▼                                               │
//! │   ┌──────────────────┐                                  │
//! │   │ tokio::runtime   │                                  │
//! │   │   ::Handle       │◀── must exist (caller provides)  │
//! │   │                  │                                   │
//! │   │  ┌─────────────┐ │                                  │
//! │   │  │   Reactor   │ │  (started on background task)    │
//! │   │  └─────────────┘ │                                  │
//! │   └──────────────────┘                                  │
//! │                                                         │
//! │   Subscription (Drop unsubscribes automatically)        │
//! │   ┌──────────────────────────────────────┐              │
//! │   │  Holds: query, Arc<Reactor>, Handle  │              │
//! │   │  Drop -> spawns unsubscribe future   │              │
//! │   └──────────────────────────────────────┘              │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Not all Rust code is async. CLI tools, TUI apps,  │
//! │  and FFI boundaries need blocking APIs. This wraps the  │
//! │  same Reactor with block_on() calls.                    │
//! │                                                         │
//! │  ALTERNATIVES: Could require users to manage their own  │
//! │  runtime + block_on, but this is error-prone and the    │
//! │  wrapper prevents common mistakes (double-runtime).     │
//! │                                                         │
//! │  TESTED BY: No inline tests — tested via tui_realtime   │
//! │  and tui_rooms examples which use InstantSync           │
//! │  EDGE CASES:                                            │
//! │  • Requires an existing tokio runtime (returns error    │
//! │    if none found via Handle::try_current)               │
//! │  • Subscription Drop spawns async cleanup to avoid      │
//! │    blocking the destructor                              │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- sync_api.rs     │
//! └─────────────────────────────────────────────────────────┘

use crate::connection::ConnectionConfig;
use crate::error::{ClientError, Result};
use crate::reactor::{QueryState, Reactor};
use instant_core::instatx::TransactionChunk;
use serde_json::Value;
use std::sync::Arc;

/// Thread-safe synchronous InstantDB client.
///
/// Wraps a Reactor running on a background tokio task. All methods are
/// blocking-safe and can be called from non-async code.
pub struct InstantSync {
    reactor: Arc<Reactor>,
    runtime: tokio::runtime::Handle,
}

/// A subscription handle that can be used to stop watching a query.
pub struct Subscription {
    cancel_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(tx) = self.cancel_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// The result of a query, containing the data or an error.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub data: Option<Value>,
    pub error: Option<String>,
}

impl InstantSync {
    /// Create and start a new synchronous client.
    ///
    /// This spawns a background tokio runtime if one is not already running.
    pub fn new(config: ConnectionConfig) -> Result<Self> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            ClientError::Other(
                "No tokio runtime available. Use InstantAsync or create a tokio runtime.".into(),
            )
        })?;

        let reactor = Arc::new(Reactor::new(config));
        let reactor_clone = reactor.clone();
        runtime.spawn(async move {
            let _ = reactor_clone.start().await;
        });

        Ok(Self { reactor, runtime })
    }

    /// Execute a one-shot query and return the result.
    pub fn query(&self, q: &Value) -> QueryResult {
        let reactor = self.reactor.clone();
        let q = q.clone();
        let result = self.runtime.block_on(async {
            let mut rx = reactor.subscribe(q.clone()).await;
            // Wait for first result or error
            loop {
                match rx.borrow().clone() {
                    QueryState::Data(data) => {
                        reactor.unsubscribe(&q).await;
                        return QueryResult {
                            data: Some(data.into_json()),
                            error: None,
                        };
                    }
                    QueryState::Error(err) => {
                        reactor.unsubscribe(&q).await;
                        return QueryResult {
                            data: None,
                            error: Some(err),
                        };
                    }
                    QueryState::Loading => {}
                }
                if rx.changed().await.is_err() {
                    reactor.unsubscribe(&q).await;
                    return QueryResult {
                        data: None,
                        error: Some("subscription closed".to_string()),
                    };
                }
            }
        });
        result
    }

    /// Execute pre-transformed tx steps synchronously. See
    /// [`transact_chunks`](Self::transact_chunks) for high-level ops.
    pub fn transact(&self, tx_steps: &Value) -> Result<Option<i64>> {
        self.runtime
            .block_on(self.reactor.transact(tx_steps.clone()))
    }

    /// Transform high-level transaction chunks and send to the server (blocking).
    pub fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
        self.runtime.block_on(self.reactor.transact_chunks(chunks))
    }

    /// Subscribe to a query. The callback is called each time results change.
    ///
    /// Returns a `Subscription` handle. Dropping it unsubscribes.
    pub fn subscribe(&self, q: &Value, cb: impl Fn(QueryResult) + Send + 'static) -> Subscription {
        let reactor = self.reactor.clone();
        let q_clone = q.clone();
        let handle = self.runtime.clone();
        let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();

        // Register synchronously when called from a blocking thread (outside a
        // Tokio worker). When called from inside a Tokio worker (where
        // `block_on` would panic), the spawned task strictly serializes
        // `subscribe` before `unsubscribe` and exits without touching ref_count
        // if `Subscription` was already dropped before the task ran.
        let pre_subscribed = if tokio::runtime::Handle::try_current().is_err() {
            Some(self.runtime.block_on(reactor.subscribe(q_clone.clone())))
        } else {
            None
        };

        self.runtime.spawn(async move {
            struct UnsubGuard {
                reactor: Arc<Reactor>,
                query: Value,
                handle: tokio::runtime::Handle,
                active: bool,
            }
            impl Drop for UnsubGuard {
                fn drop(&mut self) {
                    if self.active {
                        let reactor = self.reactor.clone();
                        let query = self.query.clone();
                        self.handle.spawn(async move {
                            reactor.unsubscribe(&query).await;
                        });
                    }
                }
            }

            let mut rx = match pre_subscribed {
                Some(rx) => rx,
                None => {
                    if !matches!(
                        cancel_rx.try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ) {
                        return;
                    }
                    reactor.subscribe(q_clone.clone()).await
                }
            };
            let mut guard = UnsubGuard {
                reactor: reactor.clone(),
                query: q_clone.clone(),
                handle,
                active: true,
            };

            let cancelled = !matches!(
                cancel_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            );
            if !cancelled {
                match rx.borrow_and_update().clone() {
                    QueryState::Loading => {}
                    QueryState::Data(data) => cb(QueryResult {
                        data: Some(data.into_json()),
                        error: None,
                    }),
                    QueryState::Error(err) => cb(QueryResult {
                        data: None,
                        error: Some(err),
                    }),
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut cancel_rx => break,
                        res = rx.changed() => {
                            if res.is_err() {
                                break;
                            }
                            match rx.borrow_and_update().clone() {
                                QueryState::Loading => {}
                                QueryState::Data(data) => cb(QueryResult {
                                    data: Some(data.into_json()),
                                    error: None,
                                }),
                                QueryState::Error(err) => cb(QueryResult {
                                    data: None,
                                    error: Some(err),
                                }),
                            }
                        }
                    }
                }
            }
            reactor.unsubscribe(&q_clone).await;
            guard.active = false;
        });

        Subscription {
            cancel_tx: Some(cancel_tx),
        }
    }

    /// Publish this client's presence data in a room (blocking).
    pub fn publish_presence(&self, room_type: &str, room_id: &str, data: &Value) {
        self.runtime
            .block_on(self.reactor.set_presence(room_type, room_id, data.clone()));
    }

    /// Broadcast a message to all peers on a topic within a room (blocking).
    pub fn publish_topic(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
        data: &Value,
    ) -> Result<()> {
        self.runtime.block_on(
            self.reactor
                .broadcast(room_type, room_id, topic, data.clone()),
        )
    }

    /// Stop the client and close the connection.
    pub fn close(&self) {
        let reactor = self.reactor.clone();
        self.runtime.spawn(async move {
            reactor.stop().await;
        });
    }
}
