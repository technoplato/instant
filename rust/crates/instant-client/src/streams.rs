//! ┌─────────────────────────────────────────────────────────┐
//! │  STREAMS                                                │
//! │  Chunked read/write data streams over WebSocket.        │
//! │  Rust equivalent of `db.streams` in the JS SDK          │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   Write Stream:                                         │
//! │                                                         │
//! │   Streams::create_write_stream(client_id)               │
//! │       │                                                 │
//! │       ▼  reactor.start_write_stream()                   │
//! │   ┌────────────────────┐                                │
//! │   │ WriteStream        │                                │
//! │   │  .write("chunk") ──┼──▶ AppendStream { offset++ }   │
//! │   │  .write("more")  ──┼──▶ AppendStream { offset++ }   │
//! │   │  .close()        ──┼──▶ AppendStream { done: true } │
//! │   │  .stream_id()      │                                │
//! │   └────────────────────┘                                │
//! │                                                         │
//! │   Read Stream:                                          │
//! │                                                         │
//! │   Streams::create_read_stream(stream_id)                │
//! │       │                                                 │
//! │       ▼  reactor.subscribe_stream()                     │
//! │   mpsc::UnboundedReceiver<StreamEvent>                   │
//! │       │                                                 │
//! │       ├──▶ StreamEvent::Data("chunk")                   │
//! │       ├──▶ StreamEvent::Data("more")                    │
//! │       ├──▶ StreamEvent::Done                            │
//! │       └──▶ StreamEvent::Error("...")                    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Streams are a distinct protocol feature (not      │
//! │  queries or transactions) for large/chunked data like   │
//! │  AI responses or file transfer. Separate module keeps   │
//! │  the API surface organized.                             │
//! │                                                         │
//! │  ALTERNATIVES: Could expose raw reactor stream methods  │
//! │  directly, but the WriteStream handle tracks offset     │
//! │  state and provides a cleaner write-then-close API.     │
//! │                                                         │
//! │  TESTED BY: No inline tests — tested via tui_realtime   │
//! │  example which uses transact_chunks with streams        │
//! │  EDGE CASES:                                            │
//! │  • Offset tracking is per-WriteStream instance          │
//! │  • close() consumes self to prevent writes after done   │
//! │  • Read stream can subscribe by stream_id or client_id  │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- streams.rs      │
//! └─────────────────────────────────────────────────────────┘

use crate::error::Result;
use crate::reactor::{Reactor, StreamEvent};
use serde_json::Value;
use std::sync::Arc;

/// High-level streams handle for creating read/write streams.
pub struct Streams {
    reactor: Arc<Reactor>,
}

impl Streams {
    pub(crate) fn new(reactor: Arc<Reactor>) -> Self {
        Self { reactor }
    }

    /// Create a write stream. Returns a [`WriteStream`] handle that can
    /// be used to send chunks of data and close the stream.
    pub async fn create_write_stream(
        &self,
        client_id: &str,
        rule_params: Option<Value>,
    ) -> Result<WriteStream> {
        let stream_id = self
            .reactor
            .start_write_stream(client_id, rule_params)
            .await?;

        Ok(WriteStream {
            reactor: self.reactor.clone(),
            stream_id,
            offset: 0,
        })
    }

    /// Create a read stream by stream ID or client ID. Returns a receiver
    /// that yields [`StreamEvent`]s (data chunks, done, or error).
    pub async fn create_read_stream(
        &self,
        stream_id: Option<&str>,
        client_id: Option<&str>,
        byte_offset: Option<u64>,
    ) -> tokio::sync::mpsc::UnboundedReceiver<StreamEvent> {
        self.reactor
            .subscribe_stream(stream_id, client_id, byte_offset)
            .await
    }
}

/// A handle to an open write stream. Append data chunks and close when done.
pub struct WriteStream {
    reactor: Arc<Reactor>,
    /// The server-assigned stream ID.
    pub stream_id: String,
    /// Current write offset (incremented as chunks are appended).
    offset: u64,
}

impl WriteStream {
    /// Append a chunk of text to the stream.
    pub async fn write(&mut self, data: &str) {
        self.reactor
            .append_stream(&self.stream_id, vec![data.to_string()], self.offset, false)
            .await;
        self.offset += data.len() as u64;
    }

    /// Close the stream (signal that no more data will be written).
    pub async fn close(self) {
        self.reactor
            .append_stream(&self.stream_id, vec![], self.offset, true)
            .await;
    }

    /// Get the stream ID (e.g. to share with a reader).
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }
}
