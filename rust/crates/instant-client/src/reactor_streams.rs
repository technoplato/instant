//! Streams in the reactor: who is waiting for which stream frame.
//!
//! ```text
//!   start-stream (event id E) ───────▶ start-stream-ok {client-event-id: E}
//!   append-stream {stream-id} ───────▶ stream-flushed / append-failed {stream-id}
//!   subscribe-stream (event id E) ───▶ stream-append {client-event-id: E} ...
//! ```
//!
//! Each kind of answer names its request differently, and the three maps here
//! follow that: a start is found by its request's event id, a writer by its
//! stream's id, a reader by its subscription's event id. An answer goes to
//! exactly the one that asked, or to nobody.
//!
//! The reactor tells this module when a connection ends and when the next is
//! authenticated. Writers and readers hold what they need to carry on (a
//! reconnect token and unflushed chunks; a byte offset) and do so themselves:
//! see `streams.rs`.
//!
//! This file is a child of the reactor's module; the reactor calls it from
//! one-line seams in its handling of the four stream frames, of an error, of
//! a connection's end and start, and of `stop`.

use super::{new_event_id, Outgoing, Reactor, ReactorState};
use crate::durable::Durable;
use crate::protocol::ClientMessage;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot};

/// A file holding a part of a stream the server has flushed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct StreamFile {
    pub url: String,
    #[serde(default)]
    pub size: Option<u64>,
}

/// The answer to a `start-stream`.
#[derive(Debug)]
pub(crate) enum Started {
    /// The stream is open; the server holds `offset` bytes of it.
    Ok { stream_id: String, offset: u64 },
    /// The connection ended before the answer. Ask again on the next one.
    Disconnected,
    /// The client was stopped.
    Closed,
    /// The server refused, in these words.
    Refused(String),
}

/// What a write stream is told.
#[derive(Debug)]
pub(crate) enum WriterSignal {
    /// The server has everything before `offset` on disk.
    Flushed { offset: u64, done: bool },
    /// The server could not take an append: start again from what it holds.
    AppendFailed,
    Disconnected,
    Reconnected,
    Closed,
}

/// What a read stream is told.
#[derive(Debug)]
pub(crate) enum ReadUpdate {
    Append {
        offset: u64,
        files: Vec<StreamFile>,
        content: Option<String>,
        done: bool,
    },
    /// Subscribe again from the byte reached: a new connection, or the
    /// server asked for a retry.
    Reconnect,
    Error(String),
    Closed,
}

#[derive(Default)]
pub(super) struct StreamState {
    starting: HashMap<String, oneshot::Sender<Started>>,
    writers: HashMap<String, mpsc::UnboundedSender<WriterSignal>>,
    readers: HashMap<String, mpsc::UnboundedSender<ReadUpdate>>,
    /// The write streams this process is writing, by the id the client gave
    /// each. A stream has one writer: two would send its chunks twice.
    writing: HashSet<String>,
    /// A session is open, and the writers registered by then were told so.
    open: bool,
    closed: bool,
}

impl Reactor {
    /// The client's store, when it has one. A write stream keeps there what
    /// it needs to carry on in another process: the token that makes it the
    /// stream's writer, and the chunks the server has not flushed.
    pub(crate) async fn stream_store(&self) -> Option<Durable> {
        self.state.read().await.writes.durable.clone()
    }

    /// Make this process the writer of the stream named `client_id`.
    /// `false`, changing nothing, when it already is.
    pub(crate) async fn stream_claim_writer(&self, client_id: &str) -> bool {
        self.state
            .write()
            .await
            .streams
            .writing
            .insert(client_id.to_string())
    }

    /// The stream named `client_id` has no writer in this process any more.
    pub(crate) async fn stream_release_writer(&self, client_id: &str) {
        self.state.write().await.streams.writing.remove(client_id);
    }

    /// Ask the server to open (or reopen) a write stream and wait for its
    /// answer. With no connection the request waits for one.
    pub(crate) async fn stream_start(
        &self,
        client_id: &str,
        reconnect_token: &str,
        rule_params: Option<Value>,
    ) -> Started {
        let (answer, wait) = oneshot::channel();
        {
            let mut s = self.state.write().await;
            if s.streams.closed {
                return Started::Closed;
            }
            let id = new_event_id();
            s.streams.starting.insert(id.clone(), answer);
            let _ = self.outgoing_tx.send(Outgoing {
                id,
                msg: ClientMessage::StartStream {
                    client_id: client_id.to_string(),
                    reconnect_token: Some(reconnect_token.to_string()),
                    rule_params,
                },
            });
        }
        wait.await.unwrap_or(Started::Disconnected)
    }

    /// Route the server's frames for `stream_id` to `signals`.
    pub(crate) async fn stream_register_writer(
        &self,
        stream_id: &str,
        signals: mpsc::UnboundedSender<WriterSignal>,
    ) {
        self.state
            .write()
            .await
            .streams
            .writers
            .insert(stream_id.to_string(), signals);
    }

    /// The same for a writer that has a stream to open again. It is told of
    /// every session, the one that is open now as well, and of each once:
    /// it is registered and told under one lock, as a session that opens is
    /// marked and tells the others under it ([`reconnected`]). Told twice, it
    /// asks for its stream twice, and stands until both are answered.
    pub(crate) async fn stream_carry_on(
        &self,
        stream_id: &str,
        signals: mpsc::UnboundedSender<WriterSignal>,
    ) {
        let mut s = self.state.write().await;
        if s.streams.open {
            let _ = signals.send(WriterSignal::Reconnected);
        }
        s.streams.writers.insert(stream_id.to_string(), signals);
    }

    pub(crate) async fn stream_forget_writer(&self, stream_id: &str) {
        self.state.write().await.streams.writers.remove(stream_id);
    }

    /// Send chunks of a write stream, or its end.
    pub(crate) fn stream_append(
        &self,
        stream_id: &str,
        chunks: Vec<String>,
        offset: u64,
        done: bool,
        abort_reason: Option<String>,
    ) {
        let _ = self.outgoing_tx.send(Outgoing {
            id: new_event_id(),
            msg: ClientMessage::AppendStream {
                stream_id: stream_id.to_string(),
                chunks,
                offset,
                done: Some(done),
                abort_reason,
            },
        });
    }

    /// Subscribe to a stream from `offset`. Its frames go to `updates`.
    /// Returns the subscription's event id, or `None` when the client was
    /// stopped.
    pub(crate) async fn stream_subscribe(
        &self,
        stream_id: Option<&str>,
        client_id: Option<&str>,
        offset: u64,
        rule_params: Option<Value>,
        updates: mpsc::UnboundedSender<ReadUpdate>,
    ) -> Option<String> {
        let mut s = self.state.write().await;
        if s.streams.closed {
            return None;
        }
        let id = new_event_id();
        s.streams.readers.insert(id.clone(), updates);
        let _ = self.outgoing_tx.send(Outgoing {
            id: id.clone(),
            msg: ClientMessage::SubscribeStream {
                stream_id: stream_id.map(String::from),
                client_id: client_id.map(String::from),
                // As the TypeScript client: no offset means from the start.
                offset: (offset > 0).then_some(offset),
                rule_params,
            },
        });
        Some(id)
    }

    /// End a subscription the reader no longer wants.
    pub(crate) async fn stream_unsubscribe(&self, subscribe_event_id: &str) {
        let known = self
            .state
            .write()
            .await
            .streams
            .readers
            .remove(subscribe_event_id)
            .is_some();
        if known {
            let _ = self.outgoing_tx.send(Outgoing {
                id: new_event_id(),
                msg: ClientMessage::UnsubscribeStream {
                    subscribe_event_id: subscribe_event_id.to_string(),
                },
            });
        }
    }
}

// ---------------------------------------------------------------------------
// The server's frames. Each returns whether somebody here took the frame.
// ---------------------------------------------------------------------------

pub(super) fn started(s: &mut ReactorState, event_id: Option<&str>, stream_id: &str, offset: u64) -> bool {
    let Some(waiting) = event_id.and_then(|id| s.streams.starting.remove(id)) else {
        return false;
    };
    let _ = waiting.send(Started::Ok {
        stream_id: stream_id.to_string(),
        offset,
    });
    true
}

/// Whether a reader holds the subscription with this event id.
pub(super) fn has_reader(s: &ReactorState, event_id: &str) -> bool {
    s.streams.readers.contains_key(event_id)
}

pub(super) fn flushed(s: &mut ReactorState, stream_id: &str, offset: u64, done: bool) -> bool {
    let Some(writer) = s.streams.writers.get(stream_id) else {
        return false;
    };
    let _ = writer.send(WriterSignal::Flushed { offset, done });
    if done {
        s.streams.writers.remove(stream_id);
    }
    true
}

pub(super) fn append_failed(s: &mut ReactorState, stream_id: &str) -> bool {
    match s.streams.writers.get(stream_id) {
        Some(writer) => {
            let _ = writer.send(WriterSignal::AppendFailed);
            true
        }
        None => false,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn appended(
    s: &mut ReactorState,
    event_id: Option<&str>,
    offset: u64,
    files: Vec<StreamFile>,
    content: Option<String>,
    done: bool,
    error: Option<String>,
    retry: bool,
) -> bool {
    let Some(id) = event_id else { return false };
    let Some(reader) = s.streams.readers.get(id) else {
        return false;
    };
    let ends = error.is_some() || done;
    let _ = reader.send(match error {
        Some(_) if retry => ReadUpdate::Reconnect,
        Some(why) => ReadUpdate::Error(why),
        None => ReadUpdate::Append {
            offset,
            files,
            content,
            done,
        },
    });
    if ends {
        s.streams.readers.remove(id);
    }
    true
}

/// An `error` frame that answers a stream request.
pub(super) fn refused(
    s: &mut ReactorState,
    event_id: Option<&str>,
    original_event: Option<&Value>,
    message: &str,
) -> bool {
    let op = original_event
        .and_then(|event| event.get("op"))
        .and_then(Value::as_str);
    match op {
        Some("start-stream") => match event_id.and_then(|id| s.streams.starting.remove(id)) {
            Some(waiting) => {
                let _ = waiting.send(Started::Refused(message.to_string()));
                true
            }
            None => false,
        },
        Some("append-stream") => original_event
            .and_then(|event| event.get("stream-id"))
            .and_then(Value::as_str)
            .is_some_and(|stream_id| append_failed(s, stream_id)),
        Some("subscribe-stream") => match event_id.and_then(|id| s.streams.readers.remove(id)) {
            Some(reader) => {
                let _ = reader.send(ReadUpdate::Error(message.to_string()));
                true
            }
            None => false,
        },
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// The connection's life
// ---------------------------------------------------------------------------

/// A connection ended. Nobody will answer what was asked on it.
pub(super) fn disconnected(s: &mut ReactorState) {
    s.streams.open = false;
    for (_, waiting) in s.streams.starting.drain() {
        let _ = waiting.send(Started::Disconnected);
    }
    for writer in s.streams.writers.values() {
        let _ = writer.send(WriterSignal::Disconnected);
    }
}

/// A connection is authenticated: writers reopen their streams, readers
/// subscribe again from where they are.
pub(super) fn reconnected(s: &mut ReactorState) {
    s.streams.open = true;
    for writer in s.streams.writers.values() {
        let _ = writer.send(WriterSignal::Reconnected);
    }
    // A subscription belongs to the connection it was made on.
    for (_, reader) in s.streams.readers.drain() {
        let _ = reader.send(ReadUpdate::Reconnect);
    }
}

/// The client was stopped: everyone waiting is told, and nothing new starts.
pub(super) fn closed(s: &mut ReactorState) {
    s.streams.open = false;
    s.streams.closed = true;
    for (_, waiting) in s.streams.starting.drain() {
        let _ = waiting.send(Started::Closed);
    }
    for (_, writer) in s.streams.writers.drain() {
        let _ = writer.send(WriterSignal::Closed);
    }
    for (_, reader) in s.streams.readers.drain() {
        let _ = reader.send(ReadUpdate::Closed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ConnectionConfig;

    fn told(signals: &mut mpsc::UnboundedReceiver<WriterSignal>) -> Vec<String> {
        std::iter::from_fn(|| signals.try_recv().ok()).map(|signal| format!("{signal:?}")).collect()
    }

    #[tokio::test]
    async fn a_writer_that_carries_a_stream_on_is_told_of_each_session_once() {
        // Never started: the test opens and ends the sessions by hand.
        let nowhere = ConnectionConfig::admin("app", "tok").with_ws_uri("ws://127.0.0.1:9/runtime/session");
        let reactor = Reactor::new(nowhere);
        let ((early_tx, mut early), (late_tx, mut late)) = (mpsc::unbounded_channel(), mpsc::unbounded_channel());

        reactor.stream_carry_on("early", early_tx).await;
        assert!(told(&mut early).is_empty(), "no session is open yet");
        reconnected(&mut *reactor.state.write().await);
        reactor.stream_carry_on("late", late_tx).await;
        assert_eq!(told(&mut early), ["Reconnected"]);
        assert_eq!(told(&mut late), ["Reconnected"]);

        disconnected(&mut *reactor.state.write().await);
        let (between_tx, mut between) = mpsc::unbounded_channel();
        reactor.stream_carry_on("between", between_tx).await;
        assert!(told(&mut between).is_empty(), "the session is over: the next one tells it");
        reconnected(&mut *reactor.state.write().await);
        assert_eq!(told(&mut between), ["Reconnected"]);
        assert_eq!(told(&mut early), ["Disconnected", "Reconnected"]);
    }
}
