//! ┌─────────────────────────────────────────────────┐
//! │  TS INTEROP                                      │
//! │  TypeScript cross-language test harness           │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   Rust test                                      │
//! │     │  JSON-lines stdin/stdout                   │
//! │     ▼                                            │
//! │   TsClient ──spawn──▶ Node.js                   │
//! │     │                    │                       │
//! │     │  request(action)   │  @instantdb/core      │
//! │     │◀──TsResponse──────│                       │
//! │     │                    │                       │
//! │     │  close()           │                       │
//! │     └────────kill────────┘                       │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Round-trip testing to verify Rust/JS       │
//! │       parity on queries, txns, and data shapes.  │
//! │  ALTERNATIVES: Snapshot files (no live parity)   │
//! │  TESTED BY: cross-language integration tests     │
//! │  EDGE CASES: Node.js not installed; harness      │
//! │              crash mid-request; malformed JSON    │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-test/src/ts_interop.rs          │
//! └─────────────────────────────────────────────────┘
//!
//! TypeScript cross-language test harness.
//!
//! Spawns a Node.js subprocess running a TS harness wrapping `@instantdb/core`
//! and communicates via JSON-lines over stdin/stdout. Used for round-trip
//! testing to verify Rust/JS parity on queries, transactions, and data shapes.
//!
//! Key type: [`TsClient`].

use serde_json::Value;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

/// A TypeScript client subprocess for cross-language testing.
///
/// Spawns a Node.js process running a TS harness that wraps `@instantdb/core`.
/// Communicates via JSON-lines over stdin/stdout.
pub struct TsClient {
    child: Child,
    stdin: tokio::process::ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
}

/// A message sent to the TS harness.
#[derive(Debug, serde::Serialize)]
struct TsRequest {
    action: String,
    #[serde(flatten)]
    payload: Value,
}

/// A response from the TS harness.
#[derive(Debug, serde::Deserialize)]
pub struct TsResponse {
    pub ok: bool,
    #[serde(default)]
    pub data: Value,
    #[serde(default)]
    pub error: Option<String>,
}

impl TsClient {
    /// Spawn a TS client connected to the given app.
    ///
    /// `harness_path` should point to the compiled TS harness script.
    pub async fn spawn(
        app_id: &str,
        admin_token: &str,
        harness_path: &str,
    ) -> Result<Self, String> {
        let mut child = Command::new("node")
            .arg(harness_path)
            .env("INSTANT_APP_ID", app_id)
            .env("INSTANT_ADMIN_TOKEN", admin_token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| format!("Failed to spawn TS client: {}", e))?;

        let stdin = child.stdin.take().ok_or("No stdin")?;
        let stdout = BufReader::new(child.stdout.take().ok_or("No stdout")?);

        Ok(TsClient {
            child,
            stdin,
            stdout,
        })
    }

    /// Send a request to the TS harness and wait for a response.
    pub async fn request(&mut self, action: &str, payload: Value) -> Result<TsResponse, String> {
        let req = TsRequest {
            action: action.to_string(),
            payload,
        };
        let mut line = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        line.push('\n');

        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("Write to TS client failed: {}", e))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("Flush failed: {}", e))?;

        let mut resp_line = String::new();
        self.stdout
            .read_line(&mut resp_line)
            .await
            .map_err(|e| format!("Read from TS client failed: {}", e))?;

        serde_json::from_str(&resp_line).map_err(|e| format!("Parse TS response failed: {}", e))
    }

    /// Query via the TS client.
    pub async fn query(&mut self, query: Value) -> Result<TsResponse, String> {
        self.request("query", serde_json::json!({ "query": query }))
            .await
    }

    /// Transact via the TS client.
    pub async fn transact(&mut self, steps: Value) -> Result<TsResponse, String> {
        self.request("transact", serde_json::json!({ "steps": steps }))
            .await
    }

    /// Shut down the TS client.
    pub async fn close(&mut self) -> Result<(), String> {
        let _ = self.request("close", Value::Null).await;
        self.child
            .kill()
            .await
            .map_err(|e| format!("Kill failed: {}", e))
    }
}
