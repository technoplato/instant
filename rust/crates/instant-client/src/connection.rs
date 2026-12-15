//! ┌─────────────────────────────────────────────────────────┐
//! │  CONNECTION                                             │
//! │  WebSocket transport abstraction and connection config   │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   ConnectionConfig                                      │
//! │   ┌──────────────┐                                      │
//! │   │ app_id       │──── .init_message() ──▶ ClientMsg    │
//! │   │ ws_uri       │                                      │
//! │   │ refresh_token│                                      │
//! │   │ admin_token  │                                      │
//! │   └──────────────┘                                      │
//! │                                                         │
//! │   Transport trait (platform-agnostic)                    │
//! │   ┌──────────────────────────────────────┐              │
//! │   │  send(ClientMessage) -> Result<()>   │              │
//! │   │  is_open() -> bool                   │              │
//! │   │  close() -> Result<()>               │              │
//! │   └──────────────┬───────────────────────┘              │
//! │                  │                                       │
//! │                  ▼                                       │
//! │   NativeTransport (tokio-tungstenite)                    │
//! │   ┌──────────────────────────────────────┐              │
//! │   │  connect(uri) -> (Self, Receiver)    │              │
//! │   │  write: Arc<Mutex<SplitSink>>        │              │
//! │   │  spawns read task: Text -> ServerMsg │              │
//! │   │                    Ping -> Pong      │              │
//! │   └──────────────────────────────────────┘              │
//! │                                                         │
//! │   Backoff (exponential, 500ms..30s)                      │
//! │   ┌────┐ ┌─────┐ ┌──────┐ ┌──────┐ ... ┌───────┐       │
//! │   │500 │ │1000 │ │ 2000 │ │ 4000 │     │ 30000 │       │
//! │   └────┘ └─────┘ └──────┘ └──────┘     └───────┘       │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Decouples the reactor from a specific WebSocket   │
//! │  implementation. The Transport trait allows mocking in   │
//! │  tests and swapping to WASM WebSocket for browser use.   │
//! │                                                         │
//! │  ALTERNATIVES: Could use a boxed trait object instead   │
//! │  of generic impl, but static dispatch is cheaper for    │
//! │  the single-impl case and the trait is not object-safe. │
//! │                                                         │
//! │  TESTED BY: connection::tests (inline)                  │
//! │  EDGE CASES:                                            │
//! │  • Ping/Pong handled in read task to keep alive         │
//! │  • The read task says why it ended (Incoming::Closed),   │
//! │    so the reactor can reconnect; every frame, a Ping or  │
//! │    Pong included, counts as a sign of life               │
//! │  • The client pings too: a peer that hangs without       │
//! │    closing is found by silence, not by a TCP error       │
//! │  • Backoff caps at 30s to prevent runaway delays        │
//! │  • close() drains the write half to avoid panics        │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │  • v0.1.3 — Incoming events, client pings,               │
//! │    ClientOptions (liveness and backoff as constants)     │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- connection.rs   │
//! └─────────────────────────────────────────────────────────┘

use crate::error::{ClientError, Result};
use crate::protocol::{ClientMessage, ServerMessage};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::Message;

/// Default InstantDB WebSocket endpoint.
pub const DEFAULT_WS_URI: &str = "wss://api.instantdb.com/runtime/session";

/// The `@instantdb/core` protocol version advertised on `init`.
///
/// Instant's server keys session features on `@instantdb/core` (`session.clj`):
/// - `> v0.17.5` turns on incremental editscript `patch-presence`
/// - `> v0.20.4` drops the full attribute catalog from every `refresh-ok`
/// - `> v0.22.75` turns on batched JSON array messages
///
/// Advertising `"v0.22.75"` (matching Swift's `InstantLiveTransport.swift`)
/// enables the first two while keeping batched array frames off.
pub const DEFAULT_CORE_PROTOCOL_VERSION: &str = "v0.22.75";

/// Default `versions` map sent on `init`.
pub fn default_client_versions() -> std::collections::BTreeMap<String, String> {
    let mut versions = std::collections::BTreeMap::new();
    versions.insert(
        "@instantdb/core".to_string(),
        DEFAULT_CORE_PROTOCOL_VERSION.to_string(),
    );
    versions.insert(
        "instant-client-rust".to_string(),
        env!("CARGO_PKG_VERSION").to_string(),
    );
    versions
}

/// How often the client pings the server. The server pings every 5 s too.
pub const DEFAULT_PING_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// A connection with no frame of any kind for this long is dead: it is closed,
/// the status reads `Errored`, and the client reconnects. Three missed pings.
pub const DEFAULT_SILENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// How long one attempt to open the socket may take before it counts as failed.
pub const DEFAULT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// The first wait between two failed attempts to connect; it doubles each time.
pub const DEFAULT_BACKOFF_BASE: std::time::Duration = std::time::Duration::from_millis(500);

/// The longest wait between two attempts to connect.
pub const DEFAULT_BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(30);

/// A connection that stayed authenticated this long was healthy: when it ends,
/// the client reconnects at once and the backoff starts over. A shorter one
/// keeps the backoff growing, so a server that drops every new session is not
/// hammered.
pub const DEFAULT_BACKOFF_RESET_AFTER: std::time::Duration = std::time::Duration::from_secs(5);

/// How long `leave_room` and `close` wait for the server's `leave-room-ok`
/// before closing the socket. Waiting avoids the instant-close ghost race
/// while keeping shutdown strictly bounded if the server is gone.
pub const DEFAULT_LEAVE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// How long a write the server has confirmed is still held for queries whose
/// results have not shown it yet. The TypeScript client's
/// `PENDING_TX_CLEANUP_TIMEOUT`: after this long, a query that still has not
/// been refreshed past the write is taken to be unaffected by it.
pub const DEFAULT_CONFIRMED_WRITE_KEEP: std::time::Duration = std::time::Duration::from_secs(30);

/// The rule above applies only while the client holds at least this many
/// writes. The TypeScript client's `PENDING_MUTATION_CLEANUP_THRESHOLD`.
pub const DEFAULT_CONFIRMED_WRITE_THRESHOLD: usize = 200;

/// The largest message the client accepts from the server, in bytes: 256 MiB.
///
/// The server sends a query's whole result as one text frame, and the browser
/// client the server was written for sets no limit of its own. The WebSocket
/// library's defaults (16 MiB a frame, 64 MiB a message) are smaller than a
/// result of about ten thousand rows of 1 KB each, which ended the socket on
/// every answer. This is sixteen times the frame default, so a result of that
/// shape fits with room to spare, and it still bounds what a faulty or
/// hostile peer can make the client allocate for one message.
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 256 << 20;

/// The client's timing: liveness and reconnect. Every value has a named
/// default above; a caller sets its own with [`ClientOptions`] and
/// `InstantAsync::with_options` or `Reactor::with_options`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientOptions {
    /// How often to ping the server ([`DEFAULT_PING_INTERVAL`]).
    pub ping_interval: std::time::Duration,
    /// Silence longer than this means the connection is dead
    /// ([`DEFAULT_SILENCE_TIMEOUT`]).
    pub silence_timeout: std::time::Duration,
    /// How long one connect attempt may take ([`DEFAULT_CONNECT_TIMEOUT`]).
    pub connect_timeout: std::time::Duration,
    /// First wait between failed attempts ([`DEFAULT_BACKOFF_BASE`]).
    pub backoff_base: std::time::Duration,
    /// Longest wait between attempts ([`DEFAULT_BACKOFF_MAX`]).
    pub backoff_max: std::time::Duration,
    /// How long a connection must last to reset the backoff
    /// ([`DEFAULT_BACKOFF_RESET_AFTER`]).
    pub backoff_reset_after: std::time::Duration,
    /// Maximum time `leave_room` and `close` wait for `leave-room-ok` before
    /// proceeding ([`DEFAULT_LEAVE_TIMEOUT`]).
    pub leave_timeout: std::time::Duration,
    /// How long a confirmed write is held for queries that have not shown it
    /// yet ([`DEFAULT_CONFIRMED_WRITE_KEEP`]).
    pub confirmed_write_keep: std::time::Duration,
    /// How many writes must be held before confirmed ones older than
    /// `confirmed_write_keep` are dropped
    /// ([`DEFAULT_CONFIRMED_WRITE_THRESHOLD`]). 0 drops them whenever they
    /// are old enough.
    pub confirmed_write_threshold: usize,
    /// The largest message, and the largest frame, accepted from the server,
    /// in bytes ([`DEFAULT_MAX_MESSAGE_SIZE`]). A larger one ends the socket
    /// and is reported as the connection's last error.
    pub max_message_size: usize,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            ping_interval: DEFAULT_PING_INTERVAL,
            silence_timeout: DEFAULT_SILENCE_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            backoff_base: DEFAULT_BACKOFF_BASE,
            backoff_max: DEFAULT_BACKOFF_MAX,
            backoff_reset_after: DEFAULT_BACKOFF_RESET_AFTER,
            leave_timeout: DEFAULT_LEAVE_TIMEOUT,
            confirmed_write_keep: DEFAULT_CONFIRMED_WRITE_KEEP,
            confirmed_write_threshold: DEFAULT_CONFIRMED_WRITE_THRESHOLD,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        }
    }
}

impl ClientOptions {
    /// Set the ping interval and the silence timeout together.
    pub fn with_liveness(
        mut self,
        ping_interval: std::time::Duration,
        silence_timeout: std::time::Duration,
    ) -> Self {
        self.ping_interval = ping_interval;
        self.silence_timeout = silence_timeout;
        self
    }

    /// Set the first and the longest wait between attempts to connect.
    pub fn with_backoff(mut self, base: std::time::Duration, max: std::time::Duration) -> Self {
        self.backoff_base = base;
        self.backoff_max = max;
        self
    }

    /// Set how long a confirmed write is held for queries that have not
    /// shown it, and from how many held writes that limit applies.
    pub fn with_confirmed_write_cleanup(
        mut self,
        keep: std::time::Duration,
        threshold: usize,
    ) -> Self {
        self.confirmed_write_keep = keep;
        self.confirmed_write_threshold = threshold;
        self
    }

    /// Set the largest message accepted from the server, in bytes.
    pub fn with_max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    /// Set the bounded wait for `leave-room-ok` on leave and shutdown.
    pub fn with_leave_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.leave_timeout = timeout;
        self
    }
}

/// What the socket's read task hands to the reactor.
#[derive(Debug, Clone)]
pub enum Incoming {
    /// A text frame that parsed as a server message.
    Message(ServerFrame),
    /// A text frame (or element of a batch array) that could not be parsed as
    /// a valid server message. Counted and logged loudly with safe metadata
    /// only (never raw unredacted JSON values); still proves the peer is alive.
    UnparsedFrame {
        error: String,
        op: Option<String>,
        len: usize,
        keys: Vec<String>,
    },
    /// A JSON object frame whose `op` this client does not recognize. Counted
    /// and logged loudly with safe metadata only; still proves the peer is alive.
    UnknownOp {
        op: String,
        len: usize,
        keys: Vec<String>,
    },
    /// Any other control/binary frame (a Ping, a Pong, an empty batch): the
    /// peer is alive.
    Alive,
    /// The socket ended, and why. Nothing follows it.
    Closed(CloseReason),
}

/// Parse one JSON value into an [`Incoming`] message, unknown-op notice, or
/// unparsed-frame notice so nothing is dropped silently and no raw secret
/// payload is ever retained for logging.
fn parse_value_to_incoming(value: serde_json::Value) -> Incoming {
    let Some(obj) = value.as_object() else {
        return Incoming::UnparsedFrame {
            error: "expected a JSON object".to_string(),
            op: None,
            len: value.to_string().len(),
            keys: Vec::new(),
        };
    };
    let client_event_id = match obj.get("client-event-id") {
        Some(serde_json::Value::String(id)) => Some(id.clone()),
        Some(serde_json::Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };
    let op = obj
        .get("op")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    match <ServerMessage as serde::Deserialize>::deserialize(&value) {
        Ok(message) => Incoming::Message(ServerFrame {
            client_event_id,
            message,
        }),
        Err(e) => {
            let err_str = e.to_string();
            let mut keys: Vec<String> = obj.keys().cloned().collect();
            keys.sort();
            let len = value.to_string().len();
            if let Some(op_name) = op {
                if err_str.contains(&format!("unknown variant `{op_name}`")) {
                    return Incoming::UnknownOp {
                        op: op_name,
                        len,
                        keys,
                    };
                }
                return Incoming::UnparsedFrame {
                    error: err_str,
                    op: Some(op_name),
                    len,
                    keys,
                };
            }
            Incoming::UnparsedFrame {
                error: err_str,
                op: None,
                len,
                keys,
            }
        }
    }
}

/// Read one text frame — either a single JSON object or a JSON array batch of
/// frames — returning every parsed message and every loud parse/op diagnostic.
pub fn parse_frames(text: &str) -> Vec<Incoming> {
    let value: serde_json::Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            return vec![Incoming::UnparsedFrame {
                error: e.to_string(),
                op: None,
                len: text.len(),
                keys: Vec::new(),
            }];
        }
    };
    match value {
        serde_json::Value::Array(items) => {
            if items.is_empty() {
                vec![Incoming::Alive]
            } else {
                items.into_iter().map(parse_value_to_incoming).collect()
            }
        }
        other => vec![parse_value_to_incoming(other)],
    }
}

/// One server message with the id of the request it answers.
#[derive(Debug, Clone)]
pub struct ServerFrame {
    /// The frame's `client-event-id`: the id the client put on the request
    /// this message answers. Absent on messages the server sends by itself
    /// (a refresh, a presence change).
    pub client_event_id: Option<String>,
    /// The message itself.
    pub message: ServerMessage,
}

/// Read a text frame: the message, and the `client-event-id` beside it.
pub fn parse_frame(text: &str) -> std::result::Result<ServerFrame, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_str(text)?;
    let client_event_id = match value.get("client-event-id") {
        Some(serde_json::Value::String(id)) => Some(id.clone()),
        Some(serde_json::Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    };
    let message = serde_json::from_value::<ServerMessage>(value)?;
    Ok(ServerFrame {
        client_event_id,
        message,
    })
}

/// A client message as JSON with its `client-event-id` on it.
pub fn frame_with_id(id: &str, msg: &ClientMessage) -> Result<String> {
    let mut value = serde_json::to_value(msg)?;
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "client-event-id".to_string(),
            serde_json::Value::String(id.to_string()),
        );
    }
    Ok(serde_json::to_string(&value)?)
}

/// Why a socket ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseReason {
    /// The peer sent a close frame.
    CloseFrame,
    /// The stream ended without a close frame (the TCP connection dropped).
    Eof,
    /// The socket failed with this error.
    Error(String),
    /// The server sent a message of `size` bytes, over the `limit` this
    /// client was given ([`ClientOptions::max_message_size`]). The socket
    /// cannot go on after it, and asking again would bring the same message.
    TooLarge { size: usize, limit: usize },
}

impl std::fmt::Display for CloseReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseReason::CloseFrame => write!(f, "the server closed the socket"),
            CloseReason::Eof => write!(f, "the socket dropped"),
            CloseReason::Error(e) => write!(f, "socket error: {e}"),
            CloseReason::TooLarge { size, limit } => write!(
                f,
                "the server sent a message of {size} bytes, over this client's limit of {limit} bytes (ClientOptions::max_message_size)"
            ),
        }
    }
}

/// Platform-agnostic transport trait for sending/receiving WebSocket messages.
pub trait Transport: Send + Sync {
    /// Send a message with a new `client-event-id`.
    fn send(&self, msg: ClientMessage) -> impl std::future::Future<Output = Result<()>> + Send;
    /// Send a message with the caller's `client-event-id`, so the caller can
    /// match the server's reply (its ok, or its error) to this request.
    fn send_with_id(
        &self,
        id: &str,
        msg: ClientMessage,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
    fn is_open(&self) -> bool;
    fn close(&self) -> impl std::future::Future<Output = Result<()>> + Send;
    /// Send a WebSocket Ping, so a peer that is alive answers with a frame.
    fn ping(&self) -> impl std::future::Future<Output = Result<()>> + Send;
}

// ---------------------------------------------------------------------------
// NativeTransport — tokio-tungstenite WebSocket
// ---------------------------------------------------------------------------

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Maximum time `NativeTransport::close()` waits to send the WebSocket Close
/// frame before aborting the underlying halves and read task.
const CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// WebSocket transport using tokio-tungstenite.
pub struct NativeTransport {
    write: Arc<Mutex<Option<futures_util::stream::SplitSink<WsStream, Message>>>>,
    open: Arc<std::sync::atomic::AtomicBool>,
    read_task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for NativeTransport {
    fn drop(&mut self) {
        self.open.store(false, std::sync::atomic::Ordering::SeqCst);
        if let Ok(mut guard) = self.read_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
    }
}

impl NativeTransport {
    /// A transport that was never connected, for tests that hand a server
    /// message straight to the reactor's handler. (Compiled in every build,
    /// unused outside tests: the workspace's no-cloud check reads everything
    /// after a file's first test-only attribute as test code.)
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn never_connected() -> Self {
        Self {
            write: Arc::new(Mutex::new(None)),
            open: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            read_task: std::sync::Mutex::new(None),
        }
    }

    /// Connect to the given WebSocket URI.
    ///
    /// Returns the transport and a receiver of [`Incoming`] events: each parsed
    /// server message, a sign of life for every other frame, and one final
    /// `Closed` with the reason when the socket ends.
    pub async fn connect(uri: &str) -> Result<(Self, mpsc::UnboundedReceiver<Incoming>)> {
        Self::connect_with_limit(uri, DEFAULT_MAX_MESSAGE_SIZE).await
    }

    /// Connect, accepting messages (and frames) of up to `max_message_size`
    /// bytes from the server. A larger one ends the socket with
    /// [`CloseReason::TooLarge`].
    pub async fn connect_with_limit(
        uri: &str,
        max_message_size: usize,
    ) -> Result<(Self, mpsc::UnboundedReceiver<Incoming>)> {
        // The server sends a whole result as one frame, so the frame limit
        // and the message limit are the same number.
        let ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
            max_message_size: Some(max_message_size),
            max_frame_size: Some(max_message_size),
            ..Default::default()
        };
        let (ws_stream, _response) =
            tokio_tungstenite::connect_async_with_config(uri, Some(ws_config), false).await?;
        let (write, read) = ws_stream.split();

        let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let open_clone = open.clone();

        let (tx, rx) = mpsc::unbounded_channel();
        let write = Arc::new(Mutex::new(Some(write)));

        // Spawn a task to read incoming messages. `tokio-tungstenite` queues
        // and flushes Pong frames automatically inside `read.next()` without
        // blocking on write, so we never contend on `write` from the read task.
        // Selecting on `tx.closed()` also exits promptly if the receiver drops.
        let read_handle = tokio::spawn(async move {
            let mut read = read;
            let reason = loop {
                let next = tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    msg = read.next() => msg,
                };
                let Some(msg_result) = next else {
                    break CloseReason::Eof;
                };
                match msg_result {
                    Ok(Message::Text(text)) => {
                        for incoming in parse_frames(&text) {
                            if tx.send(incoming).is_err() {
                                return;
                            }
                        }
                    }
                    Ok(Message::Close(_)) => break CloseReason::CloseFrame,
                    Err(tokio_tungstenite::tungstenite::Error::Capacity(
                        tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong {
                            size,
                            max_size,
                        },
                    )) => {
                        break CloseReason::TooLarge {
                            size,
                            limit: max_size,
                        }
                    }
                    Err(e) => break CloseReason::Error(e.to_string()),
                    Ok(_) => {
                        // Ping (auto-answered with Pong by tungstenite on the
                        // next read poll), Pong, or binary: the peer is alive.
                        if tx.send(Incoming::Alive).is_err() {
                            return;
                        }
                    }
                }
            };
            open_clone.store(false, std::sync::atomic::Ordering::SeqCst);
            let _ = tx.send(Incoming::Closed(reason));
        });

        Ok((
            NativeTransport {
                write,
                open,
                read_task: std::sync::Mutex::new(Some(read_handle)),
            },
            rx,
        ))
    }
}

impl Transport for NativeTransport {
    async fn send(&self, msg: ClientMessage) -> Result<()> {
        let id = instant_core::utils::id::uuid_v4();
        self.send_with_id(&id, msg).await
    }

    async fn send_with_id(&self, id: &str, msg: ClientMessage) -> Result<()> {
        let json = frame_with_id(id, &msg)?;
        let mut guard = self.write.lock().await;
        if let Some(ref mut write) = *guard {
            write.send(Message::Text(json.into())).await?;
            Ok(())
        } else {
            Err(ClientError::NotConnected)
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn close(&self) -> Result<()> {
        self.open.store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
            let mut guard = self.write.lock().await;
            if let Some(mut write) = guard.take() {
                let _ = write.close().await;
            }
        })
        .await;
        if let Ok(mut guard) = self.read_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
        Ok(())
    }

    async fn ping(&self) -> Result<()> {
        let mut guard = self.write.lock().await;
        if let Some(ref mut write) = *guard {
            write.send(Message::Ping(Vec::new().into())).await?;
            Ok(())
        } else {
            Err(ClientError::NotConnected)
        }
    }
}

// ---------------------------------------------------------------------------
// Connection config
// ---------------------------------------------------------------------------

/// Configuration for establishing a connection to InstantDB.
///
/// `Debug` redacts `refresh_token` and `admin_token` so `{:?}` logs never
/// leak credentials.
#[derive(Clone)]
pub struct ConnectionConfig {
    pub app_id: String,
    pub ws_uri: String,
    pub refresh_token: Option<String>,
    pub admin_token: Option<String>,
}

impl std::fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("app_id", &self.app_id)
            .field("ws_uri", &self.ws_uri)
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl ConnectionConfig {
    /// Create config for a user-authenticated connection.
    pub fn user(app_id: &str, refresh_token: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            ws_uri: DEFAULT_WS_URI.to_string(),
            refresh_token: Some(refresh_token.to_string()),
            admin_token: None,
        }
    }

    /// Create config for an admin-authenticated connection.
    pub fn admin(app_id: &str, admin_token: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            ws_uri: DEFAULT_WS_URI.to_string(),
            refresh_token: None,
            admin_token: Some(admin_token.to_string()),
        }
    }

    /// Create config for an anonymous client connection: app id only, no
    /// token fields in the init message. This matches the JS SDK's default
    /// when no user is logged in; reads and writes go through the app's
    /// permission rules.
    pub fn anonymous(app_id: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            ws_uri: DEFAULT_WS_URI.to_string(),
            refresh_token: None,
            admin_token: None,
        }
    }

    /// Override the WebSocket URI.
    pub fn with_ws_uri(mut self, uri: &str) -> Self {
        self.ws_uri = uri.to_string();
        self
    }

    /// The HTTP API base that belongs to this connection's socket.
    ///
    /// `ws://host:port/runtime/session` gives `http://host:port`, and `wss`
    /// gives `https`. A client pointed at its own Instant server must send its
    /// auth calls there too, never to Instant Cloud.
    pub fn api_uri(&self) -> String {
        let (scheme, rest) = if let Some(r) = self.ws_uri.strip_prefix("wss://") {
            ("https", r)
        } else if let Some(r) = self.ws_uri.strip_prefix("ws://") {
            ("http", r)
        } else {
            return self.ws_uri.clone();
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        format!("{scheme}://{authority}")
    }

    /// Build the init message for this connection.
    pub fn init_message(&self) -> ClientMessage {
        ClientMessage::Init {
            app_id: self.app_id.clone(),
            refresh_token: self.refresh_token.clone(),
            admin_token: self.admin_token.clone(),
            versions: Some(default_client_versions()),
        }
    }
}

// ---------------------------------------------------------------------------
// Reconnection with exponential backoff
// ---------------------------------------------------------------------------

/// Exponential backoff state for reconnection.
pub struct Backoff {
    base_ms: u64,
    max_ms: u64,
    attempt: u32,
}

impl Backoff {
    /// Create a new backoff starting at 500ms with a 30s cap.
    pub fn new() -> Self {
        Self {
            base_ms: 500,
            max_ms: 30_000,
            attempt: 0,
        }
    }

    /// Create a backoff with its own first wait and cap.
    pub fn with(base: std::time::Duration, max: std::time::Duration) -> Self {
        Self {
            base_ms: base.as_millis().max(1) as u64,
            max_ms: max.as_millis().max(1) as u64,
            attempt: 0,
        }
    }

    /// Reset the attempt counter so the next delay starts from the base.
    pub fn reset(&mut self) {
        self.attempt = 0;
    }

    /// Return the next exponential backoff delay and advance the attempt counter.
    pub fn next_delay(&mut self) -> std::time::Duration {
        let delay_ms = self
            .base_ms
            .saturating_mul(2u64.saturating_pow(self.attempt))
            .min(self.max_ms);
        self.attempt = self.attempt.saturating_add(1);
        std::time::Duration::from_millis(delay_ms)
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_increases() {
        let mut b = Backoff::new();
        let d1 = b.next_delay();
        let d2 = b.next_delay();
        let d3 = b.next_delay();
        assert!(d2 > d1);
        assert!(d3 > d2);
    }

    #[test]
    fn backoff_caps_at_max() {
        let mut b = Backoff::new();
        for _ in 0..20 {
            b.next_delay();
        }
        let d = b.next_delay();
        assert!(d <= std::time::Duration::from_millis(30_000));
    }

    #[test]
    fn backoff_with_its_own_base_and_cap() {
        let mut b = Backoff::with(
            std::time::Duration::from_millis(20),
            std::time::Duration::from_millis(50),
        );
        assert_eq!(b.next_delay(), std::time::Duration::from_millis(20));
        assert_eq!(b.next_delay(), std::time::Duration::from_millis(40));
        assert_eq!(b.next_delay(), std::time::Duration::from_millis(50));
        // Far past the point where the doubling overflows a u64.
        for _ in 0..200 {
            b.next_delay();
        }
        assert_eq!(b.next_delay(), std::time::Duration::from_millis(50));
    }

    #[test]
    fn client_options_default_to_the_named_constants() {
        let o = ClientOptions::default();
        assert_eq!(o.ping_interval, std::time::Duration::from_secs(5));
        assert_eq!(o.silence_timeout, std::time::Duration::from_secs(15));
        assert_eq!(o.ping_interval, DEFAULT_PING_INTERVAL);
        assert_eq!(o.silence_timeout, DEFAULT_SILENCE_TIMEOUT);
        assert_eq!(o.backoff_base, DEFAULT_BACKOFF_BASE);
        assert_eq!(o.backoff_max, DEFAULT_BACKOFF_MAX);
    }

    #[test]
    fn with_liveness_and_with_backoff_set_a_callers_own_timing() {
        let ms = std::time::Duration::from_millis;
        let o = ClientOptions::default()
            .with_liveness(ms(100), ms(300))
            .with_backoff(ms(10), ms(40));
        assert_eq!((o.ping_interval, o.silence_timeout), (ms(100), ms(300)));
        assert_eq!((o.backoff_base, o.backoff_max), (ms(10), ms(40)));
        assert_eq!(o.connect_timeout, DEFAULT_CONNECT_TIMEOUT);
    }

    #[test]
    fn parse_frame_reads_the_client_event_id_beside_the_message() {
        let f = parse_frame(r#"{"op":"transact-ok","tx-id":7,"client-event-id":"e-9"}"#).unwrap();
        assert_eq!(f.client_event_id.as_deref(), Some("e-9"));
        assert!(matches!(f.message, ServerMessage::TransactOk { tx_id: Some(7) }));
        let f = parse_frame(r#"{"op":"refresh-ok","computations":[]}"#).unwrap();
        assert_eq!(f.client_event_id, None);
        assert!(parse_frame(r#"{"op":"an-op-from-the-future"}"#).is_err());
        assert!(parse_frame("not json").is_err());
    }

    #[test]
    fn parse_frames_classifies_messages_batches_unknown_ops_and_malformed_json() {
        let ok = parse_frames(r#"{"op":"transact-ok","tx-id":3,"client-event-id":"e-3"}"#);
        assert_eq!(ok.len(), 1);
        assert!(matches!(
            &ok[0],
            Incoming::Message(ServerFrame {
                client_event_id: Some(id),
                message: ServerMessage::TransactOk { tx_id: Some(3) }
            }) if id == "e-3"
        ));

        let unknown = parse_frames(r#"{"op":"future-op","x":1}"#);
        assert_eq!(unknown.len(), 1);
        assert!(matches!(&unknown[0], Incoming::UnknownOp { op, .. } if op == "future-op"));

        let bad_json = parse_frames("{broken");
        assert!(matches!(&bad_json[0], Incoming::UnparsedFrame { .. }));

        let bad_known = parse_frames(r#"{"op":"add-query-ok","q":{"todos":{}}}"#);
        assert!(matches!(&bad_known[0], Incoming::UnparsedFrame { .. }));

        let batch = parse_frames(r#"[{"op":"transact-ok","tx-id":1},{"op":"mystery-op"}]"#);
        assert_eq!(batch.len(), 2);
        assert!(matches!(&batch[0], Incoming::Message(_)));
        assert!(matches!(&batch[1], Incoming::UnknownOp { op, .. } if op == "mystery-op"));
    }

    #[test]
    fn frame_with_id_puts_the_id_on_any_message() {
        let msg = ClientMessage::AddQuery {
            q: serde_json::json!({"todos": {}}),
            return_type: None,
        };
        let text = frame_with_id("e-1", &msg).unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["op"], "add-query");
        assert_eq!(v["client-event-id"], "e-1");
        assert!(v["q"]["todos"].is_object());
    }

    #[test]
    fn close_reason_says_what_happened() {
        assert_eq!(CloseReason::Eof.to_string(), "the socket dropped");
        assert_eq!(CloseReason::CloseFrame.to_string(), "the server closed the socket");
        assert!(CloseReason::Error("reset".into()).to_string().contains("reset"));
    }

    #[test]
    fn backoff_reset() {
        let mut b = Backoff::new();
        b.next_delay();
        b.next_delay();
        b.reset();
        let d = b.next_delay();
        assert_eq!(d, std::time::Duration::from_millis(500));
    }

    #[test]
    fn connection_config_user() {
        let cfg = ConnectionConfig::user("app-1", "refresh-tok");
        let msg = cfg.init_message();
        match msg {
            ClientMessage::Init {
                app_id,
                refresh_token,
                admin_token,
                versions,
            } => {
                assert_eq!(app_id, "app-1");
                assert_eq!(refresh_token.as_deref(), Some("refresh-tok"));
                assert!(admin_token.is_none());
                assert_eq!(
                    versions
                        .as_ref()
                        .and_then(|v| v.get("@instantdb/core"))
                        .map(String::as_str),
                    Some(DEFAULT_CORE_PROTOCOL_VERSION)
                );
            }
            _ => panic!("expected Init"),
        }
    }

    #[test]
    fn api_uri_follows_the_socket_host() {
        let cloud = ConnectionConfig::admin("app-1", "tok");
        assert_eq!(cloud.api_uri(), "https://api.instantdb.com");
        let own = ConnectionConfig::admin("app-1", "tok")
            .with_ws_uri("ws://127.0.0.1:28888/runtime/session");
        assert_eq!(own.api_uri(), "http://127.0.0.1:28888");
        let tls = ConnectionConfig::admin("app-1", "tok")
            .with_ws_uri("wss://instant.example.test/runtime/session?x=1");
        assert_eq!(tls.api_uri(), "https://instant.example.test");
    }

    #[test]
    fn with_ws_uri_overrides_default() {
        let cfg = ConnectionConfig::user("app-1", "tok").with_ws_uri("ws://custom:9000");
        assert_eq!(cfg.ws_uri, "ws://custom:9000");
        assert_eq!(cfg.app_id, "app-1");
    }

    #[test]
    fn init_message_builds_correct_variant() {
        let cfg = ConnectionConfig::admin("app-2", "admin-tok");
        let msg = cfg.init_message();
        match msg {
            ClientMessage::Init {
                app_id,
                admin_token,
                refresh_token,
                versions,
            } => {
                assert_eq!(app_id, "app-2");
                assert_eq!(admin_token.as_deref(), Some("admin-tok"));
                assert!(refresh_token.is_none());
                assert_eq!(
                    versions
                        .as_ref()
                        .and_then(|v| v.get("@instantdb/core"))
                        .map(String::as_str),
                    Some("v0.22.75")
                );
            }
            _ => panic!("expected Init"),
        }
    }

    #[test]
    fn next_delay_returns_base_on_first_call() {
        let mut b = Backoff::new();
        let d = b.next_delay();
        assert_eq!(d, std::time::Duration::from_millis(500));
    }

    #[test]
    fn connection_config_admin() {
        let cfg = ConnectionConfig::admin("app-1", "admin-tok");
        let msg = cfg.init_message();
        match msg {
            ClientMessage::Init {
                admin_token,
                refresh_token,
                ..
            } => {
                assert_eq!(admin_token.as_deref(), Some("admin-tok"));
                assert!(refresh_token.is_none());
            }
            _ => panic!("expected Init"),
        }
    }

    #[test]
    fn mf7_parse_frames_never_retains_raw_secret_tokens() {
        let unparsed_json = r#"{"op":"init","__admin-token":"secret-admin-raw-111","broken"#;
        let frames1 = parse_frames(unparsed_json);
        let dbg1 = format!("{frames1:?}");
        assert!(
            !dbg1.contains("secret-admin-raw-111"),
            "UnparsedFrame leaked raw token: {dbg1}"
        );

        let malformed_known = r#"{"op":"add-query-ok","q":{"todos":{}},"__admin-token":"secret-admin-raw-222","refresh-token":"secret-refresh-raw-222"}"#;
        let frames2 = parse_frames(malformed_known);
        let dbg2 = format!("{frames2:?}");
        assert!(
            !dbg2.contains("secret-admin-raw-222") && !dbg2.contains("secret-refresh-raw-222"),
            "UnparsedFrame for malformed known op leaked tokens: {dbg2}"
        );

        let unknown_op = r#"{"op":"mystery-future-op","__admin-token":"secret-admin-raw-333","refresh-token":"secret-refresh-raw-333"}"#;
        let frames3 = parse_frames(unknown_op);
        let dbg3 = format!("{frames3:?}");
        assert!(
            !dbg3.contains("secret-admin-raw-333") && !dbg3.contains("secret-refresh-raw-333"),
            "UnknownOp leaked tokens: {dbg3}"
        );
    }
}
