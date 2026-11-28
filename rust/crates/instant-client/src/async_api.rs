//! ┌─────────────────────────────────────────────────────────┐
//! │  ASYNC API                                              │
//! │  Primary async client interface (InstantAsync)          │
//! │  Rust equivalent of the JS `db` object                  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   User code                                             │
//! │       │                                                 │
//! │       ▼                                                 │
//! │   ┌─────────────┐                                       │
//! │   │ InstantAsync │                                      │
//! │   │  .query()    │── one-shot ──▶ Value                 │
//! │   │  .subscribe()│── streaming ──▶ QueryStream          │
//! │   │  .transact() │── mutation ──▶ tx_id                 │
//! │   │  .transact_chunks()── high-level ops ──▶ tx_id      │
//! │   │  .join_room()│── presence ──▶ PresenceStream        │
//! │   │  .publish_*()│── rooms ──▶ broadcast                │
//! │   │  .auth       │── Auth handle                        │
//! │   │  .streams    │── Streams handle                     │
//! │   └──────┬───────┘                                      │
//! │          │ delegates to                                  │
//! │          ▼                                               │
//! │   ┌─────────────┐                                       │
//! │   │   Reactor    │ (Arc-wrapped, shared ownership)      │
//! │   └─────────────┘                                       │
//! │                                                         │
//! │   Stream types (impl futures::Stream):                   │
//! │   • QueryStream    — watch::Receiver<Option<Value>>     │
//! │   • PresenceStream — watch::Receiver<Option<Value>>     │
//! │   • TopicStream    — mpsc::UnboundedReceiver<Value>     │
//! │   • InfiniteQueryStream — paginated with load_next()    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Thin ergonomic layer over the Reactor. Users get  │
//! │  idiomatic async Rust (Stream, Future) without touching │
//! │  channels or reactor internals directly.                │
//! │                                                         │
//! │  ALTERNATIVES: Could expose Reactor directly, but the   │
//! │  wrapper provides a stable API even if Reactor internals│
//! │  change, and bundles Auth + Streams for convenience.    │
//! │                                                         │
//! │  TESTED BY: No inline tests — tested via integration    │
//! │  tests and tui_realtime/tui_rooms examples              │
//! │  EDGE CASES:                                            │
//! │  • QueryStream uses pinned futures to avoid busy-loop   │
//! │  • subscribe_auth returns None while loading            │
//! │  • InfiniteQueryStream always reports can_load_next_page│
//! │    (server page_info not yet wired)                     │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- async_api.rs    │
//! └─────────────────────────────────────────────────────────┘

use crate::auth::Auth;
use crate::connection::{ClientOptions, ConnectionConfig};
use crate::error::Result;
use crate::reactor::{QueryState, Reactor};
use crate::streams::Streams;
use futures_util::stream::Stream;
use instant_core::instatx::TransactionChunk;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// Async optimistic local-first InstantDB client.
pub struct InstantAsync {
    reactor: Arc<Reactor>,
    /// Client-side authentication handle.
    pub auth: Auth,
    /// Streaming data handle (read/write streams).
    pub streams: Streams,
}

impl InstantAsync {
    /// Create and start a new async client with the default timing.
    pub async fn new(config: ConnectionConfig) -> Result<Self> {
        Self::with_options(config, ClientOptions::default()).await
    }

    /// Create and start a new async client with a caller's own liveness and
    /// reconnect timing (see [`ClientOptions`]).
    pub async fn with_options(config: ConnectionConfig, options: ClientOptions) -> Result<Self> {
        // Auth calls go to the server the socket names, never to a default.
        let auth = Auth::with_api_uri(&config.app_id, &config.api_uri());
        let reactor = Arc::new(Reactor::with_options(config, options));
        reactor.start().await?;
        if let Err(e) = reactor
            .wait_for_attrs(std::time::Duration::from_secs(30))
            .await
        {
            reactor.stop().await;
            return Err(e);
        }
        let streams = Streams::new(reactor.clone());
        Ok(Self {
            reactor,
            auth,
            streams,
        })
    }

    /// Execute a one-shot query.
    pub async fn query(&self, q: &Value) -> Result<Value> {
        struct UnsubGuard {
            reactor: Arc<Reactor>,
            query: Value,
            handle: Option<tokio::runtime::Handle>,
            active: bool,
        }
        impl Drop for UnsubGuard {
            fn drop(&mut self) {
                if self.active {
                    let handle = self
                        .handle
                        .clone()
                        .or_else(|| tokio::runtime::Handle::try_current().ok());
                    if let Some(handle) = handle {
                        let reactor = self.reactor.clone();
                        let query = self.query.clone();
                        handle.spawn(async move {
                            reactor.unsubscribe(&query).await;
                        });
                    }
                }
            }
        }

        let mut rx = self.reactor.subscribe(q.clone()).await;
        let mut guard = UnsubGuard {
            reactor: self.reactor.clone(),
            query: q.clone(),
            handle: tokio::runtime::Handle::try_current().ok(),
            active: true,
        };
        loop {
            if let Some(res) = rx.borrow().clone().into_result() {
                self.reactor.unsubscribe(q).await;
                guard.active = false;
                return res;
            }
            if rx.changed().await.is_err() {
                self.reactor.unsubscribe(q).await;
                guard.active = false;
                return Err(crate::error::ClientError::ConnectionClosed);
            }
        }
    }

    /// Execute pre-transformed tx steps. See [`transact_chunks`](Self::transact_chunks)
    /// for high-level ops.
    pub async fn transact(&self, tx_steps: &Value) -> Result<Option<i64>> {
        self.reactor.transact(tx_steps.clone()).await
    }

    /// Transform high-level transaction chunks and send to the server.
    pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
        self.reactor.transact_chunks(chunks).await
    }

    /// Subscribe to a query. Returns a Stream of query results.
    pub async fn subscribe(&self, q: &Value) -> QueryStream {
        let rx = self.reactor.subscribe(q.clone()).await;
        QueryStream::new(rx, self.reactor.clone(), q.clone())
    }

    /// Join a room and get a stream of presence updates.
    pub async fn join_room(&self, room_type: &str, room_id: &str) -> PresenceStream {
        self.join_room_with_presence(room_type, room_id, None).await
    }

    /// Join a room with initial presence (JS `db.room().subscribePresence({ initialPresence })`).
    pub async fn join_room_with_presence(
        &self,
        room_type: &str,
        room_id: &str,
        initial_presence: Option<Value>,
    ) -> PresenceStream {
        let rx = self
            .reactor
            .join_room_with_presence(room_type, room_id, initial_presence)
            .await;
        PresenceStream::new(rx)
    }

    /// JS `db.room(type, id)` handle.
    pub fn room(&self, room_type: &str, room_id: &str) -> crate::rooms::Room<'_> {
        crate::rooms::Room::new(self, room_type, room_id)
    }

    /// Leave a room.
    pub async fn leave_room(&self, room_type: &str, room_id: &str) {
        self.reactor.leave_room(room_type, room_id).await;
    }

    /// Subscribe to a topic within a room.
    pub async fn subscribe_topic(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
    ) -> TopicStream {
        let rx = self
            .reactor
            .subscribe_topic(room_type, room_id, topic)
            .await;
        TopicStream { rx }
    }

    /// Publish this client's presence data in a room.
    pub async fn publish_presence(&self, room_type: &str, room_id: &str, data: &Value) {
        self.reactor
            .set_presence(room_type, room_id, data.clone())
            .await;
    }

    /// Publish this client's presence data in a room and wait (up to `timeout`)
    /// for the server's `set-presence-ok` acknowledgement. Returns `true` if
    /// acknowledged before the timeout.
    pub async fn publish_presence_confirmed(
        &self,
        room_type: &str,
        room_id: &str,
        data: &Value,
        timeout: std::time::Duration,
    ) -> bool {
        self.reactor
            .set_presence_confirmed(room_type, room_id, data.clone(), timeout)
            .await
    }

    /// Broadcast a message to all peers on a topic within a room.
    pub async fn publish_topic(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
        data: &Value,
    ) -> crate::error::Result<()> {
        self.reactor
            .broadcast(room_type, room_id, topic, data.clone())
            .await
    }

    /// Subscribe to auth state changes. Yields `None` while loading,
    /// `Some(user_value)` when authenticated, `Some(Value::Null)` when not.
    pub fn subscribe_auth(&self) -> tokio::sync::watch::Receiver<Option<Value>> {
        self.reactor.subscribe_auth()
    }

    /// Get a stable device-local ID for the given name.
    pub async fn get_local_id(&self, name: &str) -> String {
        self.reactor.get_local_id(name).await
    }

    /// Get a snapshot of presence data for a room.
    pub async fn get_presence(&self, room_type: &str, room_id: &str) -> Option<Value> {
        self.reactor.get_presence(room_type, room_id).await
    }

    /// Subscribe to connection status changes.
    pub fn subscribe_connection_status(
        &self,
    ) -> tokio::sync::watch::Receiver<crate::reactor::ConnectionStatus> {
        self.reactor.subscribe_connection_status()
    }

    /// Get the current connection status.
    pub fn connection_status(&self) -> crate::reactor::ConnectionStatus {
        self.reactor.connection_status()
    }

    /// What the socket and each query have done lately: the status, the age of
    /// the last frame, sockets opened so far, the last error, and when each
    /// query last got a result. See [`crate::reactor::Liveness`].
    pub async fn liveness(&self) -> crate::reactor::Liveness {
        self.reactor.liveness().await
    }

    /// Subscribe to an infinite (paginated) query. Returns an [`InfiniteQueryStream`]
    /// that yields pages of results and supports loading more.
    pub async fn subscribe_infinite_query(&self, q: &Value, limit: i64) -> InfiniteQueryStream {
        let rx = self.reactor.subscribe(q.clone()).await;
        InfiniteQueryStream {
            rx,
            reactor: self.reactor.clone(),
            query: q.clone(),
            handle: tokio::runtime::Handle::try_current().ok(),
            limit,
            loaded_pages: 1,
        }
    }

    /// Execute a one-shot query (JS `queryOnce`). Fails if the connection drops.
    pub async fn query_once(&self, q: &Value) -> Result<Value> {
        self.query(q).await
    }

    /// Wait until InitOk attrs are ready (needed before `transact_chunks`).
    pub async fn wait_until_ready(&self) -> Result<()> {
        self.reactor
            .wait_for_attrs(std::time::Duration::from_secs(30))
            .await?;
        Ok(())
    }

    /// JS `changeCurrentUser`: reconnect this client as the given refresh token.
    pub async fn change_current_user(&self, refresh_token: Option<&str>) -> Result<()> {
        self.reactor
            .change_current_user(refresh_token.map(|s| s.to_string()))
            .await;
        self.wait_until_ready().await
    }

    /// Get the session ID.
    pub async fn session_id(&self) -> Option<String> {
        self.reactor.session_id().await
    }

    /// Get the authenticated user.
    pub async fn user(&self) -> Option<Value> {
        self.reactor.user().await
    }

    /// JS `getAuth()`.
    pub async fn get_auth(&self) -> Option<Value> {
        self.user().await.filter(|u| !u.is_null())
    }

    /// Stop the client (JS `shutdown`).
    pub async fn close(&self) {
        self.reactor.stop().await;
    }

    /// JS `shutdown()`.
    pub async fn shutdown(&self) {
        self.close().await;
    }
}

// ---------------------------------------------------------------------------
// Stream types
// ---------------------------------------------------------------------------

/// A stream of query results that updates when the server pushes new data
/// or refuses the query.
///
/// Wraps a `watch::Receiver<QueryState>` and yields `Ok(Value)` on each new
/// snapshot or `Err(ClientError::ServerError(..))` when the server refuses
/// the query. Uses `watch::Receiver::changed()` to register the waker
/// without busy-looping.
pub struct QueryStream {
    rx: tokio::sync::watch::Receiver<QueryState>,
    reactor: Arc<Reactor>,
    query: Value,
    handle: Option<tokio::runtime::Handle>,
    /// Boxed future for the next `changed()` notification. We store it so the
    /// waker stays registered across poll calls.
    pending: Option<
        Pin<
            Box<
                dyn Future<Output = std::result::Result<(), tokio::sync::watch::error::RecvError>>
                    + Send,
            >,
        >,
    >,
}

impl QueryStream {
    pub(crate) fn new(
        rx: tokio::sync::watch::Receiver<QueryState>,
        reactor: Arc<Reactor>,
        query: Value,
    ) -> Self {
        Self {
            rx,
            reactor,
            query,
            handle: tokio::runtime::Handle::try_current().ok(),
            pending: None,
        }
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        let handle = self
            .handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        if let Some(handle) = handle {
            let reactor = self.reactor.clone();
            let query = self.query.clone();
            handle.spawn(async move {
                reactor.unsubscribe(&query).await;
            });
        }
    }
}

impl Stream for QueryStream {
    type Item = Result<Value>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            // Check if a result or error is already available.
            if this.rx.has_changed().unwrap_or(false) {
                this.pending = None; // discard any pending future
                if let Some(item) = this.rx.borrow_and_update().clone().into_result() {
                    return Poll::Ready(Some(item));
                }
            }

            // Still loading — poll the changed() future to register our waker.
            let fut = this.pending.get_or_insert_with(|| {
                let mut rx = this.rx.clone();
                Box::pin(async move { rx.changed().await })
            });

            match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {
                    this.pending = None;
                    if let Some(item) = this.rx.borrow_and_update().clone().into_result() {
                        return Poll::Ready(Some(item));
                    }
                    // Woke up while still Loading; loop to register the next waker.
                }
                Poll::Ready(Err(_)) => {
                    this.pending = None;
                    return Poll::Ready(None); // sender dropped
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// A stream of presence updates for a room.
pub struct PresenceStream {
    rx: tokio::sync::watch::Receiver<Option<Value>>,
    pending: Option<
        Pin<
            Box<
                dyn Future<Output = std::result::Result<(), tokio::sync::watch::error::RecvError>>
                    + Send,
            >,
        >,
    >,
}

impl PresenceStream {
    pub(crate) fn new(rx: tokio::sync::watch::Receiver<Option<Value>>) -> Self {
        Self { rx, pending: None }
    }
}

impl Stream for PresenceStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            if this.rx.has_changed().unwrap_or(false) {
                this.pending = None;
                if let Some(data) = this.rx.borrow_and_update().clone() {
                    return Poll::Ready(Some(data));
                }
            }

            let fut = this.pending.get_or_insert_with(|| {
                let mut rx = this.rx.clone();
                Box::pin(async move { rx.changed().await })
            });

            match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {
                    this.pending = None;
                    if let Some(data) = this.rx.borrow_and_update().clone() {
                        return Poll::Ready(Some(data));
                    }
                    // Woke up with None; loop to re-register waker.
                }
                Poll::Ready(Err(_)) => {
                    this.pending = None;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// A stream of topic messages for a room.
pub struct TopicStream {
    rx: tokio::sync::mpsc::UnboundedReceiver<Value>,
}

impl Stream for TopicStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.rx.poll_recv(cx)
    }
}

/// A paginated query stream that supports loading more pages.
pub struct InfiniteQueryStream {
    rx: tokio::sync::watch::Receiver<QueryState>,
    reactor: Arc<Reactor>,
    query: Value,
    handle: Option<tokio::runtime::Handle>,
    limit: i64,
    loaded_pages: usize,
}

impl Drop for InfiniteQueryStream {
    fn drop(&mut self) {
        let handle = self
            .handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        if let Some(handle) = handle {
            let reactor = self.reactor.clone();
            let query = self.query.clone();
            handle.spawn(async move {
                reactor.unsubscribe(&query).await;
            });
        }
    }
}

impl InfiniteQueryStream {
    /// Get the next page of results. Blocks until data or an error is available.
    pub async fn next_page(&mut self) -> Option<Result<Value>> {
        loop {
            if let Some(res) = self.rx.borrow_and_update().clone().into_result() {
                return Some(res);
            }
            if self.rx.changed().await.is_err() {
                return None;
            }
        }
    }

    /// Load the next page (increment the internal page counter).
    pub fn load_next_page(&mut self) {
        self.loaded_pages += 1;
    }

    /// Whether more pages can be loaded.
    pub fn can_load_next_page(&self) -> bool {
        // In a full implementation this would check page_info from the server.
        // For now, always true until the server returns fewer items than limit.
        true
    }

    /// The current effective limit (limit * loaded_pages).
    pub fn effective_limit(&self) -> i64 {
        self.limit * self.loaded_pages as i64
    }
}
