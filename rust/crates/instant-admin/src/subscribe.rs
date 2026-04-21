//! ┌─────────────────────────────────────────────────────────┐
//! │  SUBSCRIBE                                              │
//! │  Live query subscriptions via Server-Sent Events (SSE)  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.subscribe_query(query)                          │
//! │     └──▶ POST /admin/subscribe-query                   │
//! │          Accept: text/event-stream                       │
//! │                                                         │
//! │   ┌──────────┐  SSE stream   ┌────────┐                │
//! │   │ Admin    │◄─────────────│ Server │                │
//! │   │ Client   │  data: {...}  │        │                │
//! │   └────┬─────┘  data: {...}  └────────┘                │
//! │        │                                                │
//! │        ▼                                                │
//! │   AdminSubscription                                     │
//! │   ├── .next()  → Option<Result<Value>>                  │
//! │   └── .close() → drops connection                       │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Admin code sometimes needs realtime updates       │
//! │  (dashboards, monitoring) without the full WebSocket    │
//! │  reactor. SSE is simpler and HTTP-native.               │
//! │                                                         │
//! │  ALTERNATIVES: Could use the WebSocket reactor, but     │
//! │  SSE is lighter for admin-only server-side consumers.   │
//! │                                                         │
//! │  TESTED BY: integration tests via ephemeral apps        │
//! │  EDGE CASES: Connection drops mid-stream, malformed     │
//! │              SSE events, close during pending recv       │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/subscribe.rs         │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::{AdminError, Result};
use serde_json::Value;
use tokio::sync::mpsc;

fn subscribe_query_url(api_uri: &str) -> String {
    format!("{api_uri}/admin/subscribe-query")
}

fn subscribe_query_body(query: &Value) -> Value {
    serde_json::json!({
        "query": query,
        "inference?": false,
    })
}

/// A live query subscription handle. Yields results via a channel.
pub struct AdminSubscription {
    rx: mpsc::UnboundedReceiver<Result<Value>>,
    /// Send to this to signal close.
    _close_tx: mpsc::Sender<()>,
}

impl AdminSubscription {
    /// Receive the next query result. Returns None when the subscription ends.
    pub async fn next(&mut self) -> Option<Result<Value>> {
        self.rx.recv().await
    }

    /// Close the subscription.
    pub fn close(self) {
        // Dropping _close_tx signals the background task to stop.
        drop(self);
    }
}

impl AdminClient {
    /// Subscribe to a live query via SSE. Returns an [`AdminSubscription`]
    /// that yields results as they change on the server.
    pub async fn subscribe_query(&self, query: &Value) -> Result<AdminSubscription> {
        let url = subscribe_query_url(&self.api_uri);
        let body = subscribe_query_body(query);

        let (result_tx, result_rx) = mpsc::unbounded_channel();
        let (close_tx, mut close_rx) = mpsc::channel::<()>(1);

        let http = reqwest::Client::new();
        let app_id = self.app_id.clone();
        let admin_token = self.admin_token.clone();

        tokio::spawn(async move {
            let resp = http
                .post(&url)
                .header("app-id", &app_id)
                .bearer_auth(&admin_token)
                .header("Accept", "text/event-stream")
                .json(&body)
                .send()
                .await;

            let resp = match resp {
                Ok(r) => r,
                Err(e) => {
                    let _ = result_tx.send(Err(AdminError::from(e)));
                    return;
                }
            };

            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let body: Value = resp.json().await.unwrap_or(Value::Null);
                let message = body
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("subscription failed")
                    .to_string();
                let _ = result_tx.send(Err(AdminError::Api { status, message }));
                return;
            }

            // Read the SSE stream line by line.
            let mut stream = resp.bytes_stream();
            use futures_util::StreamExt;
            let mut buffer = String::new();

            loop {
                tokio::select! {
                    chunk = stream.next() => {
                        match chunk {
                            Some(Ok(bytes)) => {
                                buffer.push_str(&String::from_utf8_lossy(&bytes));

                                // Process complete SSE events (delimited by \n\n).
                                while let Some(pos) = buffer.find("\n\n") {
                                    let event = buffer[..pos].to_string();
                                    buffer = buffer[pos + 2..].to_string();

                                    // Parse "data: {...}" lines.
                                    for line in event.lines() {
                                        if let Some(data) = line.strip_prefix("data: ") {
                                            if let Ok(value) = serde_json::from_str::<Value>(data) {
                                                let _ = result_tx.send(Ok(value));
                                            }
                                        }
                                    }
                                }
                            }
                            Some(Err(e)) => {
                                let _ = result_tx.send(Err(AdminError::Other(format!("SSE stream error: {}", e))));
                                return;
                            }
                            None => return, // Stream ended.
                        }
                    }
                    _ = close_rx.recv() => {
                        return; // Close signal received.
                    }
                }
            }
        });

        Ok(AdminSubscription {
            rx: result_rx,
            _close_tx: close_tx,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn subscribe_query_uses_hyphenated_admin_route() {
        assert_eq!(
            subscribe_query_url("https://api.instantdb.com"),
            "https://api.instantdb.com/admin/subscribe-query"
        );
    }

    #[test]
    fn subscribe_query_body_matches_admin_defaults() {
        let body = subscribe_query_body(&json!({"todos": {}}));

        assert_eq!(body["query"], json!({"todos": {}}));
        assert_eq!(body["inference?"], Value::Bool(false));
    }
}
