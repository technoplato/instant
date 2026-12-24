//! Streams: text written by one client and read by others as it arrives.
//!
//! ```text
//!   WriteStream                         server                       ReadStream
//!   start-stream {client-id, token} ──▶ start-stream-ok {id, offset}
//!   append-stream {chunks, offset}  ──▶ (kept, then flushed to files)
//!                                   ◀── stream-flushed {offset}
//!                                       stream-append {files, content} ──▶ Data(..)
//!   append-stream {done}            ──▶ stream-append {done}            ──▶ Done
//! ```
//!
//! The protocol and its rules are the TypeScript client's (`Stream.ts`):
//!
//! - **Offsets are bytes** of UTF-8, not characters.
//! - **A writer keeps every chunk until the server says it is flushed**
//!   (`stream-flushed`). After a reconnect, or an append the server failed,
//!   it opens the stream again with the reconnect token it made at first,
//!   which is what makes it the same writer; the server answers with how
//!   many bytes it holds, and the writer sends the rest again.
//! - **A writer takes text at any time:** with no connection, and while the
//!   server has not answered that it is the writer again. The text is kept,
//!   and goes out with what the server lacks.
//! - **A reader is fed by its own subscription's frames.** It counts the
//!   bytes it has delivered. After a reconnect it subscribes again from that
//!   byte, and skips anything the server repeats, so nothing is delivered
//!   twice. The part of a stream the server has flushed arrives as links to
//!   files, which are fetched in order before the rest.
//!
//! **A write stream outlives the process** when the client has a store
//! ([`crate::Reactor::open`]). What a writer needs to carry on is kept
//! there, in [`crate::persist`]'s two tables:
//!
//! ```text
//!   stream_writers   the client's name for the stream, the reconnect token,
//!                    the server's id, and whether it was ended
//!   stream_chunks    each chunk the server has not flushed, at its byte
//!                    offset; the first row's offset is how far the server
//!                    has flushed (an empty chunk holds that place when
//!                    nothing is waiting)
//! ```
//!
//! The token is on disk before the server hears it, and a chunk is on disk
//! before it is sent, so the disk never holds less than the server was told.
//! The next process calls [`Streams::resume_write_streams`]: each writer
//! opens its stream again with its own token, the server says how many bytes
//! it holds, and the writer sends the rest. Nothing is sent twice and
//! nothing is left out.

use crate::durable::Durable;
use crate::error::{ClientError, Result};
use crate::persist::StreamWriter;
use crate::reactor::{ReadUpdate, Reactor, Started, StreamEvent, StreamFile, WriterSignal};
use serde_json::Value;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// The wait before asking again after `attempts` failed tries: none for the
/// first two, then half a second more each time, up to 15 s.
fn retry_delay(attempts: u32) -> Duration {
    Duration::from_millis(500u64.saturating_mul(attempts.saturating_sub(1) as u64).min(15_000))
}

fn closed() -> ClientError {
    ClientError::Other("Stream has been closed.".into())
}

/// High-level streams handle for creating read and write streams.
pub struct Streams {
    reactor: Arc<Reactor>,
}

impl Streams {
    #[cfg(feature = "native-socket")]
    pub(crate) fn new(reactor: Arc<Reactor>) -> Self {
        Self { reactor }
    }

    /// Streams over a reactor a caller holds.
    pub fn for_reactor(reactor: Arc<Reactor>) -> Self {
        Self { reactor }
    }

    /// Open a write stream named `client_id`. Returns once the server has
    /// opened it; with no connection, that is when one opens.
    ///
    /// With a store, the stream is kept there from this call until the
    /// server has all of it: a process that ends first leaves it to be
    /// carried on by [`Streams::resume_write_streams`].
    pub async fn create_write_stream(
        &self,
        client_id: &str,
        rule_params: Option<Value>,
    ) -> Result<WriteStream> {
        if !self.reactor.stream_claim_writer(client_id).await {
            return Err(ClientError::Other(format!(
                "this client is already writing a stream named {client_id}"
            )));
        }
        let created = self.start_new(client_id, rule_params).await;
        if created.is_err() {
            self.reactor.stream_release_writer(client_id).await;
        }
        created
    }

    async fn start_new(&self, client_id: &str, rule_params: Option<Value>) -> Result<WriteStream> {
        let durable = self.reactor.stream_store().await;
        let reconnect_token = instant_core::utils::id::uuid_v4();
        let on_disk = |stream_id: Option<String>| StreamWriter {
            client_id: client_id.to_string(),
            reconnect_token: reconnect_token.clone(),
            stream_id,
            done: false,
            abort_reason: None,
        };
        if let Some(durable) = &durable {
            // The token is on disk before the server hears it: the server
            // lets nobody without it write the stream, so a process that
            // ended between the two would have lost the stream for good.
            let writer = on_disk(None);
            let fresh = durable
                .run(move |tx| {
                    let held = tx.load_stream_writers()?;
                    if held.iter().any(|held| held.client_id == writer.client_id) {
                        return Ok(false);
                    }
                    tx.save_stream_writer(&writer)?;
                    Ok(true)
                })
                .await?;
            if !fresh {
                return Err(ClientError::Other(format!(
                    "this client's store holds an unfinished write stream named {client_id}; carry it on with Streams::resume_write_streams"
                )));
            }
        }

        let mut attempts = 0u32;
        let started = loop {
            match self
                .reactor
                .stream_start(client_id, &reconnect_token, rule_params.clone())
                .await
            {
                // A new stream the server already holds bytes of is not ours.
                Started::Ok { offset, .. } if offset != 0 => {
                    break Err(ClientError::Other("Write stream is corrupted".into()))
                }
                Started::Ok { stream_id, .. } => break Ok(stream_id),
                Started::Disconnected => {
                    attempts += 1;
                    tokio::time::sleep(retry_delay(attempts)).await;
                }
                Started::Closed => break Err(ClientError::ConnectionClosed),
                Started::Refused(why) => break Err(ClientError::ServerError(why)),
            }
        };
        let stream_id = match started {
            Ok(stream_id) => stream_id,
            Err(error) => {
                // Its caller is told there is no stream: none is kept.
                if let Some(durable) = &durable {
                    let id = client_id.to_string();
                    durable.submit("forget a write stream that did not open", move |tx| {
                        tx.remove_stream_writer(&id)
                    });
                }
                return Err(error);
            }
        };
        if let Some(durable) = &durable {
            let writer = on_disk(Some(stream_id.clone()));
            durable.run(move |tx| tx.save_stream_writer(&writer)).await?;
        }

        let (signal_tx, signals) = mpsc::unbounded_channel();
        let (command_tx, commands) = mpsc::unbounded_channel();
        self.reactor
            .stream_register_writer(&stream_id, signal_tx.clone())
            .await;
        let kept = durable.is_some();
        let writer = Writer {
            reactor: self.reactor.clone(),
            client_id: client_id.to_string(),
            reconnect_token,
            rule_params,
            stream_id: stream_id.clone(),
            signal_tx,
            buffer: VecDeque::new(),
            buffer_offset: 0,
            buffer_bytes: 0,
            sent: 0,
            connected: true,
            ending: None,
            waiting_for_end: Vec::new(),
            durable,
        };
        tokio::spawn(writer.run(commands, signals));
        Ok(WriteStream {
            commands: command_tx,
            stream_id,
            client_id: client_id.to_string(),
            kept,
        })
    }

    /// Carry on every write stream the client's store holds: the ones a
    /// process before this one opened and did not finish. Call it once after
    /// the client is opened.
    ///
    /// Returns at once, with or without a connection. Each stream opens
    /// itself again when there is one, as the writer it was (it kept its
    /// reconnect token), learns how many bytes the server holds, and sends
    /// what the server lacks. Text written to a stream before that is kept
    /// and sent then. A stream that was being ended is ended.
    ///
    /// A stream the server will not open again (it finished after all, or
    /// its rules now refuse this client) is dropped from the store, and its
    /// handle's `close` says why.
    pub async fn resume_write_streams(&self) -> Result<Vec<WriteStream>> {
        self.resume_write_streams_with(|_| None).await
    }

    /// [`Streams::resume_write_streams`] for streams whose rules read
    /// `ruleParams`: `rule_params` gives them for the stream with that
    /// client id. They are not kept on disk (they are often a secret that
    /// lets its holder in), so whoever made the stream hands them back.
    pub async fn resume_write_streams_with(
        &self,
        rule_params: impl Fn(&str) -> Option<Value>,
    ) -> Result<Vec<WriteStream>> {
        let durable = self.reactor.stream_store().await.ok_or_else(|| {
            ClientError::Persistence(
                "this client was made without a store; open it with Reactor::open".into(),
            )
        })?;
        let held = durable
            .run(|tx| {
                tx.load_stream_writers()?
                    .into_iter()
                    .map(|writer| Ok((tx.load_stream_chunks(&writer.client_id)?, writer)))
                    .collect::<crate::persist::Result<Vec<_>>>()
            })
            .await?;

        let mut streams = Vec::new();
        for (chunks, held) in held {
            // A stream this process is already writing has its writer.
            if !self.reactor.stream_claim_writer(&held.client_id).await {
                continue;
            }
            // The first row says how far the server has flushed; an empty
            // chunk is only that mark.
            let buffer_offset = chunks.first().map_or(0, |(offset, _)| *offset);
            let buffer: VecDeque<(String, u64)> = chunks
                .into_iter()
                .filter(|(_, chunk)| !chunk.is_empty())
                .map(|(_, chunk)| {
                    let len = chunk.len() as u64;
                    (chunk, len)
                })
                .collect();
            let buffer_bytes = buffer.iter().map(|(_, len)| len).sum();
            let stream_id = held.stream_id.unwrap_or_default();
            let (signal_tx, signals) = mpsc::unbounded_channel();
            let (command_tx, commands) = mpsc::unbounded_channel();
            let writer = Writer {
                reactor: self.reactor.clone(),
                rule_params: rule_params(&held.client_id),
                client_id: held.client_id.clone(),
                reconnect_token: held.reconnect_token,
                stream_id: stream_id.clone(),
                signal_tx: signal_tx.clone(),
                buffer,
                buffer_offset,
                buffer_bytes,
                sent: buffer_offset + buffer_bytes,
                connected: false,
                ending: held.done.then_some(held.abort_reason),
                waiting_for_end: Vec::new(),
                durable: Some(durable.clone()),
            };
            // The writer is told of every connection from here on, and of the
            // one that is open now. With none, it waits for the next, and
            // takes writes meanwhile.
            self.reactor.stream_carry_on(&writer.route(), signal_tx.clone()).await;
            tokio::spawn(writer.run(commands, signals));
            streams.push(WriteStream {
                commands: command_tx,
                stream_id,
                client_id: held.client_id,
                kept: true,
            });
        }
        Ok(streams)
    }

    /// Read a stream, named by the server's id or by its writer's client id,
    /// from `byte_offset` (the start when `None`).
    pub async fn create_read_stream(
        &self,
        stream_id: Option<&str>,
        client_id: Option<&str>,
        byte_offset: Option<u64>,
    ) -> ReadStream {
        let (events_tx, events) = mpsc::unbounded_channel();
        let subscription = Arc::new(Mutex::new(None));
        let reader = Reader {
            reactor: self.reactor.clone(),
            stream_id: stream_id.map(String::from),
            client_id: client_id.map(String::from),
            seen: byte_offset.unwrap_or(0),
            events: events_tx,
            subscription: subscription.clone(),
        };
        let task = tokio::spawn(reader.run());
        ReadStream {
            events,
            task,
            subscription,
            reactor: self.reactor.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

enum Command {
    /// A chunk, and who waits to hear that it is kept.
    Write(String, Option<oneshot::Sender<Result<()>>>),
    End {
        abort_reason: Option<String>,
        done: oneshot::Sender<Result<()>>,
    },
}

/// A handle to an open write stream.
pub struct WriteStream {
    commands: mpsc::UnboundedSender<Command>,
    stream_id: String,
    client_id: String,
    /// Whether the stream is kept in the client's store.
    kept: bool,
}

impl WriteStream {
    /// The id the server gave the stream, to hand to a reader. Empty for a
    /// stream carried on from a process that ended before the server named
    /// it; [`WriteStream::client_id`] names every stream.
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// The name the client gave the stream. A reader can ask for it by this.
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Add text to the stream. It is kept until the server has flushed it,
    /// and sent again if a connection drops before that.
    ///
    /// With a store, this returns once the text is on disk: from then on it
    /// reaches the server even if this process ends first.
    pub async fn write(&mut self, data: &str) -> Result<()> {
        if !self.kept {
            return self
                .commands
                .send(Command::Write(data.to_string(), None))
                .map_err(|_| closed());
        }
        let (kept, wait) = oneshot::channel();
        self.commands
            .send(Command::Write(data.to_string(), Some(kept)))
            .map_err(|_| closed())?;
        wait.await.map_err(|_| closed())?
    }

    /// End the stream, and wait until the server has all of it on disk.
    pub async fn close(self) -> Result<()> {
        self.end(None).await
    }

    /// End the stream early, telling its readers why.
    pub async fn abort(self, reason: &str) -> Result<()> {
        self.end(Some(reason.to_string())).await
    }

    async fn end(self, abort_reason: Option<String>) -> Result<()> {
        let (done, wait) = oneshot::channel();
        self.commands
            .send(Command::End { abort_reason, done })
            .map_err(|_| closed())?;
        wait.await.map_err(|_| ClientError::ConnectionClosed)?
    }
}

/// The server's answer to a stream asked for, when it comes.
type Opening = Pin<Box<dyn Future<Output = Started> + Send>>;

/// Waits for the answer to what was asked; with nothing asked, for ever.
async fn answered(opening: &mut Option<Opening>) -> Started {
    match opening {
        Some(answer) => answer.await,
        None => std::future::pending().await,
    }
}

struct Writer {
    reactor: Arc<Reactor>,
    client_id: String,
    reconnect_token: String,
    rule_params: Option<Value>,
    /// The server's id for the stream. Empty until the server has named it.
    stream_id: String,
    signal_tx: mpsc::UnboundedSender<WriterSignal>,
    /// Chunks the server has not said are flushed, each with its byte length.
    buffer: VecDeque<(String, u64)>,
    /// The byte offset of the first chunk in `buffer`.
    buffer_offset: u64,
    buffer_bytes: u64,
    /// How far the text goes that may have reached the server: all that a
    /// process before this one kept, and what this writer has sent.
    sent: u64,
    connected: bool,
    /// Set once the stream is ending: `Some(reason)` when aborted.
    ending: Option<Option<String>>,
    waiting_for_end: Vec<oneshot::Sender<Result<()>>>,
    /// The client's store, when it has one: this writer is kept there.
    durable: Option<Durable>,
}

impl Writer {
    fn end_offset(&self) -> u64 {
        self.buffer_offset + self.buffer_bytes
    }

    /// What the reactor knows this writer by, to tell it of the server's
    /// frames and of each connection: the stream's id, or, until the server
    /// has given one, a name no stream id can be.
    fn route(&self) -> String {
        if self.stream_id.is_empty() {
            format!("not opened yet: {}", self.client_id)
        } else {
            self.stream_id.clone()
        }
    }

    /// Drop the chunks that end at or before `offset`.
    fn discard_flushed(&mut self, offset: u64) {
        while let Some((_, len)) = self.buffer.front() {
            if self.buffer_offset + len > offset {
                break;
            }
            self.buffer_offset += len;
            self.buffer_bytes -= len;
            self.buffer.pop_front();
        }
    }

    /// This writer as the store keeps it.
    fn on_disk(&self) -> StreamWriter {
        StreamWriter {
            client_id: self.client_id.clone(),
            reconnect_token: self.reconnect_token.clone(),
            stream_id: (!self.stream_id.is_empty()).then(|| self.stream_id.clone()),
            done: self.ending.is_some(),
            abort_reason: self.ending.clone().flatten(),
        }
    }

    /// The stream is over for this client: nothing of it is kept.
    fn forget_on_disk(&self) {
        if let Some(durable) = &self.durable {
            let id = self.client_id.clone();
            durable.submit("forget a finished write stream", move |tx| {
                tx.remove_stream_writer(&id)
            });
        }
    }

    /// The server has everything before `offset` on disk (and, with `done`,
    /// the whole stream): the store lets go of what the server now keeps.
    fn flushed(&mut self, offset: u64, done: bool) {
        self.discard_flushed(offset);
        let Some(durable) = &self.durable else { return };
        if done {
            return self.forget_on_disk();
        }
        let id = self.client_id.clone();
        // With no chunk left, an empty one marks how far the server has
        // flushed, so the next process writes on from the right byte.
        let mark = self.buffer.is_empty().then_some(self.buffer_offset);
        durable.submit("keep how far a write stream is flushed", move |tx| {
            tx.mark_stream_flushed(&id, offset)?;
            match mark {
                Some(at) => tx.append_stream_chunk(&id, at, ""),
                None => Ok(()),
            }
        });
    }

    /// Take a chunk: on disk first when there is a store, then to the
    /// server when there is a connection.
    async fn take_chunk(&mut self, chunk: String) -> Result<()> {
        if self.ending.is_some() {
            return Err(closed());
        }
        let (offset, len) = (self.end_offset(), chunk.len() as u64);
        if let Some(durable) = &self.durable {
            let (id, text) = (self.client_id.clone(), chunk.clone());
            durable
                .run(move |tx| tx.append_stream_chunk(&id, offset, &text))
                .await?;
        }
        self.buffer.push_back((chunk.clone(), len));
        self.buffer_bytes += len;
        if self.connected {
            self.reactor
                .stream_append(&self.stream_id, vec![chunk], offset, false, None);
            self.sent = self.end_offset();
        }
        Ok(())
    }

    fn send_end(&self) {
        if let Some(abort_reason) = &self.ending {
            self.reactor.stream_append(
                &self.stream_id,
                Vec::new(),
                self.end_offset(),
                true,
                abort_reason.clone(),
            );
        }
    }

    fn finish(&mut self, result: impl Fn() -> Result<()>) {
        for waiting in self.waiting_for_end.drain(..) {
            let _ = waiting.send(result());
        }
    }

    /// Ask for the stream again, as the same writer. Text is taken while the
    /// answer is not there, and sent when it is ([`Writer::opened`]).
    fn ask_to_open(&mut self) -> Opening {
        self.connected = false;
        let reactor = self.reactor.clone();
        let (client_id, token) = (self.client_id.clone(), self.reconnect_token.clone());
        let rule_params = self.rule_params.clone();
        Box::pin(async move { reactor.stream_start(&client_id, &token, rule_params).await })
    }

    /// The server's answer: send what it lacks. Returns `false` when the
    /// stream is over for good.
    async fn opened(&mut self, answer: Started) -> bool {
        match answer {
            Started::Ok { stream_id, offset } => {
                if stream_id != self.stream_id {
                    self.reactor.stream_forget_writer(&self.route()).await;
                    self.stream_id = stream_id;
                    if let Some(durable) = &self.durable {
                        let writer = self.on_disk();
                        durable.submit("keep a write stream's id", move |tx| {
                            tx.save_stream_writer(&writer)
                        });
                    }
                }
                self.reactor
                    .stream_register_writer(&self.stream_id, self.signal_tx.clone())
                    .await;
                if offset > self.sent {
                    self.write_on_from(offset);
                } else {
                    self.discard_flushed(offset);
                }
                if !self.buffer.is_empty() {
                    self.reactor.stream_append(
                        &self.stream_id,
                        self.buffer.iter().map(|(chunk, _)| chunk.clone()).collect(),
                        self.buffer_offset,
                        false,
                        None,
                    );
                }
                self.sent = self.end_offset();
                self.connected = true;
                self.send_end();
                true
            }
            // The next authenticated connection tries again.
            Started::Disconnected => true,
            Started::Closed => {
                self.finish(|| Err(ClientError::ConnectionClosed));
                false
            }
            Started::Refused(why) => {
                // The server will not have this writer back: the stream is
                // finished, or no longer this client's to write.
                self.forget_on_disk();
                self.finish(|| Err(ClientError::ServerError(why.clone())));
                false
            }
        }
    }

    /// The server holds `offset` bytes, more than this writer knows of: a
    /// power cut can take the store's last save. The text it has not been
    /// sent goes behind them, and the store keeps it at its new place.
    fn write_on_from(&mut self, offset: u64) {
        let kept_to = self.end_offset();
        self.discard_flushed(self.sent);
        self.buffer_offset = offset;
        let Some(durable) = &self.durable else { return };
        let id = self.client_id.clone();
        let chunks: Vec<String> = self.buffer.iter().map(|(chunk, _)| chunk.clone()).collect();
        durable.submit("move a write stream's text", move |tx| {
            tx.mark_stream_flushed(&id, kept_to)?;
            if chunks.is_empty() {
                return tx.append_stream_chunk(&id, offset, "");
            }
            let mut at = offset;
            for chunk in &chunks {
                tx.append_stream_chunk(&id, at, chunk)?;
                at += chunk.len() as u64;
            }
            Ok(())
        });
    }

    async fn run(
        mut self,
        commands: mpsc::UnboundedReceiver<Command>,
        signals: mpsc::UnboundedReceiver<WriterSignal>,
    ) {
        self.write_until_over(commands, signals).await;
        self.reactor.stream_forget_writer(&self.route()).await;
        self.reactor.stream_release_writer(&self.client_id).await;
    }

    async fn write_until_over(
        &mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut signals: mpsc::UnboundedReceiver<WriterSignal>,
    ) {
        let mut handle_held = true;
        let mut opening: Option<Opening> = None;
        // With its handle dropped, a stream that is ending goes on until the
        // server has all of it, and one that was asked for until it is sent
        // what it was given. Then a stream that was not ended is left open on
        // the server, as an abandoned writer's is; with a store it is still
        // held there, for `resume_write_streams`.
        while handle_held || self.ending.is_some() || opening.is_some() {
            tokio::select! {
                command = commands.recv(), if handle_held => match command {
                    Some(Command::Write(chunk, kept)) => {
                        let taken = self.take_chunk(chunk).await;
                        if let Some(kept) = kept {
                            let _ = kept.send(taken);
                        }
                    }
                    Some(Command::End { abort_reason, done }) => {
                        self.waiting_for_end.push(done);
                        if self.ending.is_none() {
                            self.ending = Some(abort_reason);
                            // Kept before it is sent: a process that ends
                            // here leaves the next one to end the stream.
                            if let Some(durable) = &self.durable {
                                let writer = self.on_disk();
                                let _ = durable.run(move |tx| tx.save_stream_writer(&writer)).await;
                            }
                            if self.connected {
                                self.send_end();
                            }
                        }
                    }
                    None => handle_held = false,
                },
                answer = answered(&mut opening) => {
                    opening = None;
                    if !self.opened(answer).await {
                        return;
                    }
                }
                signal = signals.recv() => match signal {
                    Some(WriterSignal::Flushed { offset, done }) => {
                        self.flushed(offset, done);
                        if done {
                            self.finish(|| Ok(()));
                            return;
                        }
                    }
                    Some(WriterSignal::Disconnected) => self.connected = false,
                    Some(WriterSignal::Reconnected | WriterSignal::AppendFailed) => {
                        opening = Some(self.ask_to_open());
                    }
                    Some(WriterSignal::Closed) | None => {
                        self.finish(|| Err(ClientError::ConnectionClosed));
                        return;
                    }
                },
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// A stream being read. `next` yields its text as it arrives, then
/// [`StreamEvent::Done`] or [`StreamEvent::Error`]. Dropping it ends the
/// subscription.
pub struct ReadStream {
    events: mpsc::UnboundedReceiver<StreamEvent>,
    task: tokio::task::JoinHandle<()>,
    /// The event id of the subscription the reader holds right now.
    subscription: Arc<Mutex<Option<String>>>,
    reactor: Arc<Reactor>,
}

impl ReadStream {
    /// The next piece of the stream. `None` after `Done` or `Error`.
    pub async fn next(&mut self) -> Option<StreamEvent> {
        self.events.recv().await
    }
}

impl Drop for ReadStream {
    fn drop(&mut self) {
        self.task.abort();
        let subscription = self.subscription.lock().ok().and_then(|mut s| s.take());
        if let (Some(id), Ok(handle)) = (subscription, tokio::runtime::Handle::try_current()) {
            let reactor = self.reactor.clone();
            handle.spawn(async move { reactor.stream_unsubscribe(&id).await });
        }
    }
}

struct Reader {
    reactor: Arc<Reactor>,
    stream_id: Option<String>,
    client_id: Option<String>,
    /// How many bytes of the stream have been delivered.
    seen: u64,
    events: mpsc::UnboundedSender<StreamEvent>,
    subscription: Arc<Mutex<Option<String>>>,
}

/// Why one subscription ended.
enum Ended {
    /// The stream is finished, or failed for good.
    Finished,
    /// Subscribe again from the byte reached.
    Again,
}

impl Reader {
    /// Deliver `bytes`, which start at the stream's byte `at`, leaving out
    /// what was delivered before.
    fn deliver(&mut self, at: u64, bytes: &[u8]) {
        let skip = self.seen.saturating_sub(at).min(bytes.len() as u64) as usize;
        let fresh = &bytes[skip..];
        if fresh.is_empty() {
            return;
        }
        self.seen += fresh.len() as u64;
        let _ = self
            .events
            .send(StreamEvent::Data(String::from_utf8_lossy(fresh).into_owned()));
    }

    async fn one_subscription(&mut self, fetch_failures: &mut u32) -> Ended {
        let (updates_tx, mut updates) = mpsc::unbounded_channel();
        let subscribed = self
            .reactor
            .stream_subscribe(
                self.stream_id.as_deref(),
                self.client_id.as_deref(),
                self.seen,
                None,
                updates_tx,
            )
            .await;
        let Some(id) = subscribed else {
            let _ = self.events.send(StreamEvent::Error("the client was stopped".into()));
            return Ended::Finished;
        };
        if let Ok(mut current) = self.subscription.lock() {
            *current = Some(id);
        }
        while let Some(update) = updates.recv().await {
            match update {
                ReadUpdate::Append {
                    offset,
                    files,
                    content,
                    done,
                } => {
                    if offset > self.seen {
                        // Bytes between what was read and what arrived are
                        // missing: passing the rest on would hide a hole.
                        let _ = self.events.send(StreamEvent::Error("Stream is corrupted.".into()));
                        return Ended::Finished;
                    }
                    let mut at = offset;
                    for file in files {
                        match fetch(&file).await {
                            Some(bytes) => {
                                self.deliver(at, &bytes);
                                at += bytes.len() as u64;
                            }
                            None => {
                                *fetch_failures += 1;
                                if *fetch_failures > 10 {
                                    let _ = self
                                        .events
                                        .send(StreamEvent::Error("Unable to process stream.".into()));
                                    return Ended::Finished;
                                }
                                return Ended::Again;
                            }
                        }
                    }
                    *fetch_failures = 0;
                    if let Some(content) = content {
                        self.deliver(at, content.as_bytes());
                    }
                    if done {
                        let _ = self.events.send(StreamEvent::Done);
                        return Ended::Finished;
                    }
                }
                ReadUpdate::Reconnect => return Ended::Again,
                ReadUpdate::Error(why) => {
                    let _ = self.events.send(StreamEvent::Error(why));
                    return Ended::Finished;
                }
                ReadUpdate::Closed => {
                    let _ = self.events.send(StreamEvent::Error("the client was stopped".into()));
                    return Ended::Finished;
                }
            }
        }
        // The reactor dropped this subscription without a word: ask again.
        Ended::Again
    }

    async fn run(mut self) {
        let mut attempts = 0u32;
        let mut fetch_failures = 0u32;
        loop {
            let before = self.seen;
            match self.one_subscription(&mut fetch_failures).await {
                Ended::Finished => return,
                Ended::Again => {
                    // Progress means the stream is alive: start counting over.
                    attempts = if self.seen > before { 0 } else { attempts + 1 };
                    tokio::time::sleep(retry_delay(attempts)).await;
                }
            }
            if self.events.is_closed() {
                return;
            }
        }
    }
}

/// The bytes of one flushed file, or `None` when it could not be fetched.
#[cfg(feature = "native-socket")]
async fn fetch(file: &StreamFile) -> Option<Vec<u8>> {
    let response = reqwest::get(&file.url).await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    response.bytes().await.ok().map(|bytes| bytes.to_vec())
}

/// A build without this crate's own network code (the `native-socket`
/// feature off) fetches no file: a stream there reads what the socket
/// brings and reports a flushed file as one it could not fetch.
#[cfg(not(feature = "native-socket"))]
async fn fetch(_file: &StreamFile) -> Option<Vec<u8>> {
    None
}
