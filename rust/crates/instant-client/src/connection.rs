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
//! │  • Backoff caps at 30s to prevent runaway delays        │
//! │  • close() drains the write half to avoid panics        │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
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

/// Platform-agnostic transport trait for sending/receiving WebSocket messages.
pub trait Transport: Send + Sync {
    fn send(&self, msg: ClientMessage) -> impl std::future::Future<Output = Result<()>> + Send;
    fn is_open(&self) -> bool;
    fn close(&self) -> impl std::future::Future<Output = Result<()>> + Send;
}

// ---------------------------------------------------------------------------
// NativeTransport — tokio-tungstenite WebSocket
// ---------------------------------------------------------------------------

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// WebSocket transport using tokio-tungstenite.
pub struct NativeTransport {
    write: Arc<Mutex<Option<futures_util::stream::SplitSink<WsStream, Message>>>>,
    open: Arc<std::sync::atomic::AtomicBool>,
}

impl NativeTransport {
    /// Connect to the given WebSocket URI.
    ///
    /// Returns the transport and a receiver channel for incoming server messages.
    pub async fn connect(uri: &str) -> Result<(Self, mpsc::UnboundedReceiver<ServerMessage>)> {
        let (ws_stream, _response) = tokio_tungstenite::connect_async(uri).await?;
        let (write, read) = ws_stream.split();

        let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let open_clone = open.clone();

        let (tx, rx) = mpsc::unbounded_channel();

        // Share the write half so the read task can send Pong responses.
        let write = Arc::new(Mutex::new(Some(write)));
        let write_for_pong = write.clone();

        // Spawn a task to read incoming messages and respond to Pings.
        tokio::spawn(async move {
            let mut read = read;
            while let Some(msg_result) = read.next().await {
                match msg_result {
                    Ok(Message::Text(text)) => {
                        match serde_json::from_str::<ServerMessage>(&text) {
                            Ok(server_msg) => {
                                if tx.send(server_msg).is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                // TODO: route through recipe-logs once the
                                // logging crate exists. For now, log to a
                                // file if INSTANT_LOG is set.
                                if std::env::var("INSTANT_LOG").is_ok() {
                                    eprintln!("[ws] parse error: {e}");
                                    eprintln!("[ws] raw: {}", &text[..text.len().min(300)]);
                                }
                            }
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        // Respond to server Ping with Pong to keep connection alive.
                        let mut guard = write_for_pong.lock().await;
                        if let Some(ref mut w) = *guard {
                            let _ = w.send(Message::Pong(payload)).await;
                        }
                    }
                    Ok(Message::Close(_)) => {
                        open_clone.store(false, std::sync::atomic::Ordering::SeqCst);
                        break;
                    }
                    Err(_) => {
                        open_clone.store(false, std::sync::atomic::Ordering::SeqCst);
                        break;
                    }
                    _ => {}
                }
            }
        });

        Ok((NativeTransport { write, open }, rx))
    }
}

impl Transport for NativeTransport {
    async fn send(&self, msg: ClientMessage) -> Result<()> {
        let json = serde_json::to_string(&msg)?;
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
        let mut guard = self.write.lock().await;
        if let Some(mut write) = guard.take() {
            let _ = write.close().await;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Connection config
// ---------------------------------------------------------------------------

/// Configuration for establishing a connection to InstantDB.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub app_id: String,
    pub ws_uri: String,
    pub refresh_token: Option<String>,
    pub admin_token: Option<String>,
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

    /// Reset the attempt counter so the next delay starts from the base.
    pub fn reset(&mut self) {
        self.attempt = 0;
    }

    /// Return the next exponential backoff delay and advance the attempt counter.
    pub fn next_delay(&mut self) -> std::time::Duration {
        let delay_ms = (self.base_ms * 2u64.saturating_pow(self.attempt)).min(self.max_ms);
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
            } => {
                assert_eq!(app_id, "app-1");
                assert_eq!(refresh_token.as_deref(), Some("refresh-tok"));
                assert!(admin_token.is_none());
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
            } => {
                assert_eq!(app_id, "app-2");
                assert_eq!(admin_token.as_deref(), Some("admin-tok"));
                assert!(refresh_token.is_none());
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
}
