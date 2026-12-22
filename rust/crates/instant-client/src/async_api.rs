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
//! │  • InfiniteQueryStream reads can_load_next_page from    │
//! │    the server's page info; a query the server does not  │
//! │    page has no next page                                │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- async_api.rs    │
//! └─────────────────────────────────────────────────────────┘

use crate::auth::Auth;
use crate::connection::{ClientOptions, ConnectionConfig};
use crate::durable::Durable;
use crate::error::Result;
use crate::failing::QueryFailure;
use crate::paging::PageInfo;
use crate::query_data::QueryData;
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

    /// Create and start a client that keeps its rows, its writes and the
    /// attribute catalog on disk, in `durable` ([`Reactor::open`]).
    ///
    /// It does not wait for the server: what the store holds is shown as
    /// soon as a query is subscribed, and a write made now is on disk before
    /// it is sent. [`wait_until_ready`](Self::wait_until_ready) waits for the
    /// session when a caller needs one.
    ///
    /// Fails when the store was made for another app or another server.
    pub async fn open(config: ConnectionConfig, options: ClientOptions, durable: Durable) -> Result<Self> {
        let auth = Auth::with_api_uri(&config.app_id, &config.api_uri());
        let reactor = Arc::new(Reactor::open(config, options, durable).await?);
        reactor.start().await?;
        let streams = Streams::new(reactor.clone());
        Ok(Self {
            reactor,
            auth,
            streams,
        })
    }

    /// The reactor under this client, for what is offered there and not
    /// here (held writes, refusals, typed watches).
    pub fn reactor(&self) -> &Arc<Reactor> {
        &self.reactor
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

    /// Subscribe to an infinite (paginated) query: the first `limit` rows of
    /// `q`, live, growing by `limit` rows each time more are loaded.
    ///
    /// `limit` becomes the query's `first` wherever a top-level form names no
    /// window of its own (`limit`, `first` or `last`); a form that names one
    /// keeps it.
    pub async fn subscribe_infinite_query(&self, q: &Value, limit: i64) -> InfiniteQueryStream {
        let query = windowed(q, limit);
        let rx = self.reactor.subscribe(query.clone()).await;
        InfiniteQueryStream {
            rx,
            told: None,
            reactor: self.reactor.clone(),
            base: q.clone(),
            query,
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
/// snapshot, or `Err(ClientError::ServerError(..))` once when the server
/// refuses or fails the query. The rows there are stand meanwhile, and are
/// the next item after the error. Uses `watch::Receiver::changed()` to
/// register the waker without busy-looping.
pub struct QueryStream {
    rx: tokio::sync::watch::Receiver<QueryState>,
    /// The failure last given as an item, while it lasts.
    told: Option<Arc<QueryFailure>>,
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
            told: None,
            reactor,
            query,
            handle: tokio::runtime::Handle::try_current().ok(),
            pending: None,
        }
    }
}

impl QueryStream {
    /// The next result with its rows left shared: nothing is copied and no
    /// JSON is built. Read the rows from [`QueryData::snapshot`], or ask for
    /// the JSON with [`QueryData::json`] when it is wanted.
    ///
    /// The stream's `next()` gives each result as its own JSON value, which
    /// costs a copy of every row; this gives the same results as one pointer
    /// each. `None` when the client has stopped.
    pub async fn next_rows(&mut self) -> Option<Result<QueryData>> {
        self.pending = None;
        loop {
            if !self.rx.has_changed().ok()? {
                self.rx.changed().await.ok()?;
            }
            if let Some(item) = next_item(&mut self.rx, &mut self.told) {
                return Some(item);
            }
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
                if let Some(item) = next_item(&mut this.rx, &mut this.told) {
                    return Poll::Ready(Some(item.map(QueryData::into_json)));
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
                    if let Some(item) = next_item(&mut this.rx, &mut this.told) {
                        return Poll::Ready(Some(item.map(QueryData::into_json)));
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

/// What a stream gives for a query's newest state. A failure is an item once,
/// when it begins (`told` keeps it while it lasts), and the rows that stand
/// beside it are the next.
fn next_item(
    rx: &mut tokio::sync::watch::Receiver<QueryState>,
    told: &mut Option<Arc<QueryFailure>>,
) -> Option<Result<QueryData>> {
    let state = rx.borrow_and_update().clone();
    let failure = state.failure().cloned();
    let begins = failure.is_some() && failure != *told;
    *told = failure;
    if begins {
        if state.query_data().is_some() {
            rx.mark_changed();
        }
        return state.into_shared_result();
    }
    state.query_data().cloned().map(Ok)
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

/// `q` with `first: rows` on every top-level form that names no window of
/// its own.
fn windowed(q: &Value, rows: i64) -> Value {
    let mut q = q.clone();
    let Some(forms) = q.as_object_mut() else { return q };
    for (key, form) in forms.iter_mut() {
        if key.starts_with("$$") {
            continue;
        }
        let Some(form) = form.as_object_mut() else { continue };
        let dollar = form
            .entry("$".to_string())
            .or_insert_with(|| Value::Object(Default::default()));
        let Some(dollar) = dollar.as_object_mut() else { continue };
        if !["limit", "first", "last"].iter().any(|window| dollar.contains_key(*window)) {
            dollar.insert("first".to_string(), Value::from(rows));
        }
    }
    q
}

/// A paginated query stream that supports loading more pages.
///
/// One live query whose window grows: the first `limit` rows, then the first
/// `2 * limit`, and so on. Whether there is more to load is the server's
/// word ([`InfiniteQueryStream::page_info`]), not a guess from row counts.
pub struct InfiniteQueryStream {
    rx: tokio::sync::watch::Receiver<QueryState>,
    /// The failure last given as an item, while it lasts.
    told: Option<Arc<QueryFailure>>,
    reactor: Arc<Reactor>,
    /// The query as the caller gave it.
    base: Value,
    /// The query subscribed to now: `base` with the window loaded so far.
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
            if let Some(res) = next_item(&mut self.rx, &mut self.told) {
                return Some(res.map(QueryData::into_json));
            }
            if self.rx.changed().await.is_err() {
                return None;
            }
        }
    }

    /// What the server says about the rows loaded so far: where they start
    /// and end, and whether there are more. For a query of several top-level
    /// forms it is the first form's. `None` until the server has answered,
    /// and for a query the server does not page.
    pub fn page_info(&self) -> Option<PageInfo> {
        let key = self.query.as_object()?.keys().find(|key| !key.starts_with("$$"))?;
        self.rx.borrow().page_info(key)
    }

    /// Load `limit` more rows: the stream moves to the same query with a
    /// window one page larger, and [`next_page`](Self::next_page) gives its
    /// rows once the server has answered. Returns `false`, changing nothing,
    /// when the server says there are no more.
    pub async fn load_next_page(&mut self) -> bool {
        if !self.can_load_next_page() {
            return false;
        }
        self.loaded_pages += 1;
        let query = windowed(&self.base, self.effective_limit());
        let rx = self.reactor.subscribe(query.clone()).await;
        let before = std::mem::replace(&mut self.query, query);
        self.rx = rx;
        self.told = None;
        self.reactor.unsubscribe(&before).await;
        true
    }

    /// Whether the server has rows after the ones loaded so far.
    pub fn can_load_next_page(&self) -> bool {
        self.page_info().is_some_and(|page| page.has_next_page)
    }

    /// The current effective limit (limit * loaded_pages).
    pub fn effective_limit(&self) -> i64 {
        self.limit * self.loaded_pages as i64
    }
}
