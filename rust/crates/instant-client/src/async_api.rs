//! Async (tokio) API for InstantDB -- the primary client interface.
//!
//! [`InstantAsync`] wraps a [`Reactor`](crate::reactor::Reactor) and
//! exposes async methods for one-shot queries, streaming subscriptions
//! ([`QueryStream`]), transactions, and rooms (presence/topics).
//! This is the Rust equivalent of the JS `db` object from `@instantdb/core`.

use crate::connection::ConnectionConfig;
use crate::error::Result;
use crate::reactor::Reactor;
use futures_util::stream::Stream;
use serde_json::Value;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// Async optimistic local-first InstantDB client.
pub struct InstantAsync {
    reactor: Arc<Reactor>,
}

impl InstantAsync {
    /// Create and start a new async client.
    pub async fn new(config: ConnectionConfig) -> Result<Self> {
        let reactor = Arc::new(Reactor::new(config));
        reactor.start().await?;
        Ok(Self { reactor })
    }

    /// Execute a one-shot query.
    pub async fn query(&self, q: &Value) -> Result<Value> {
        let mut rx = self.reactor.subscribe(q.clone()).await;
        loop {
            if let Some(data) = rx.borrow().clone() {
                self.reactor.unsubscribe(q).await;
                return Ok(data);
            }
            rx.changed()
                .await
                .map_err(|_| crate::error::ClientError::ConnectionClosed)?;
        }
    }

    /// Execute a transaction.
    pub async fn transact(&self, tx_steps: &Value) -> Result<Option<i64>> {
        self.reactor.transact(tx_steps.clone()).await
    }

    /// Subscribe to a query. Returns a Stream of query results.
    pub async fn subscribe(&self, q: &Value) -> QueryStream {
        let rx = self.reactor.subscribe(q.clone()).await;
        QueryStream { rx }
    }

    /// Join a room and get a stream of presence updates.
    pub async fn join_room(&self, room_type: &str, room_id: &str) -> PresenceStream {
        let rx = self.reactor.join_room(room_type, room_id).await;
        PresenceStream { rx }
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

    /// Get the session ID.
    pub async fn session_id(&self) -> Option<String> {
        self.reactor.session_id().await
    }

    /// Get the authenticated user.
    pub async fn user(&self) -> Option<Value> {
        self.reactor.user().await
    }

    /// Stop the client.
    pub async fn close(&self) {
        self.reactor.stop().await;
    }
}

// ---------------------------------------------------------------------------
// Stream types
// ---------------------------------------------------------------------------

/// A stream of query results that updates when the server pushes new data.
pub struct QueryStream {
    rx: tokio::sync::watch::Receiver<Option<Value>>,
}

impl Stream for QueryStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.rx.has_changed() {
            Ok(true) => {
                this.rx.mark_changed();
                match this.rx.borrow().clone() {
                    Some(data) => Poll::Ready(Some(data)),
                    None => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }
            }
            Ok(false) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Err(_) => Poll::Ready(None),
        }
    }
}

/// A stream of presence updates for a room.
pub struct PresenceStream {
    rx: tokio::sync::watch::Receiver<Option<Value>>,
}

impl Stream for PresenceStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.rx.has_changed() {
            Ok(true) => {
                this.rx.mark_changed();
                match this.rx.borrow().clone() {
                    Some(data) => Poll::Ready(Some(data)),
                    None => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }
            }
            Ok(false) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Err(_) => Poll::Ready(None),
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
