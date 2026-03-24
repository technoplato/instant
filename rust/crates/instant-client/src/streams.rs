//! Streaming data API for InstantDB.
//!
//! Create read and write streams for sending/receiving chunked data
//! through the InstantDB server. This is the Rust equivalent of
//! `db.streams` in the JS SDK.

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
            .append_stream(
                &self.stream_id,
                vec![data.to_string()],
                self.offset,
                false,
            )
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
