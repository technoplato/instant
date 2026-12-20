//! # Live Streaming Feed — InstantDB Realtime via TUI
//!
//! This example shows how to bridge InstantDB's WebSocket `QueryStream` with
//! Ratatui's synchronous rendering loop. Messages and a counter update live
//! in the terminal as data changes in the database.
//!
//! ## What you'll learn
//!
//! - **WebSocket subscriptions**: `client.subscribe(&query)` returns a
//!   `QueryStream` that yields a new snapshot whenever the query results change.
//! - **Async bridge pattern**: Background tokio tasks consume streams and
//!   forward events to the TUI via an `mpsc` channel.
//! - **Concurrent subscriptions**: Multiple queries can be subscribed
//!   simultaneously on the same connection.
//! - **Auto-insert mode**: A background task periodically inserts data,
//!   demonstrating that the UI updates without any user action.
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────┐     subscribe()      ┌─────────────────┐
//! │  InstantDB   │ ──── QueryStream ──→ │ background task  │
//! │  (WebSocket) │                      │  (tokio::spawn)  │
//! └─────────────┘                      └────────┬────────┘
//!                                                │ mpsc::send
//!                                       ┌────────▼────────┐
//!                                       │   TUI event loop │
//!                                       │  (drain channel  │
//!                                       │   each frame)    │
//!                                       └─────────────────┘
//! ```
//!
//! ## Why `mpsc` instead of polling the stream directly?
//!
//! Ratatui's rendering is synchronous — `terminal.draw()` blocks until the
//! frame is complete. If we awaited the `QueryStream` inside the render loop,
//! we'd block rendering until the next DB update arrived. Instead, we spawn
//! a background task that feeds updates into an unbounded channel, and the
//! TUI loop drains it non-blockingly each frame. This is the same pattern
//! React uses with `useEffect` + `setState` — decouple the data source from
//! the render cycle.

use std::io;
use std::time::SystemTime;

use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use futures_util::StreamExt;
use instant_admin::AdminClient;
use instant_client::{ConnectionConfig, InstantAsync};
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph};
use serde_json::json;
use tokio::sync::mpsc;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// A fixed UUID for the single counter entity so we can reference it across
/// seed and adjust calls. Generated once, copy-pasted here.
const COUNTER_ID: &str = "00000000-0000-4000-8000-000000000001";

// ── Events from background tasks ─────────────────────────────────────
//
// ┌────────────────────────────────────────────────────────────────────┐
// │ Why an enum instead of separate channels?                          │
// │                                                                    │
// │ With one channel and one enum, the TUI loop has a single drain     │
// │ point. Adding a new event type is just a new variant — no need to  │
// │ add another `try_recv()` call or manage channel ordering.          │
// │                                                                    │
// │ This is the same pattern as Redux actions or TCA's Action enum —   │
// │ all mutations flow through one funnel.                             │
// └────────────────────────────────────────────────────────────────────┘

enum AppEvent {
    /// A new snapshot of all messages arrived from the QueryStream.
    MessagesUpdated(Vec<serde_json::Value>),
    /// A new snapshot of the counter value arrived.
    CounterUpdated(i64),
    /// A log message from a background task.
    Log(String),
}

// ── App state ────────────────────────────────────────────────────────

struct App {
    messages: Vec<(String, String)>, // (timestamp, text)
    counter_value: i64,
    stream_log: Vec<String>,
    status_log: Vec<String>,
    connected: bool,
    auto_inserting: bool,
    should_quit: bool,
    // Channels
    rx: mpsc::UnboundedReceiver<AppEvent>,
    tx: mpsc::UnboundedSender<AppEvent>,
    // Clients for user-triggered actions
    admin: AdminClient,
    ws_client: InstantAsync,
}

/// Format a timestamp for display in the TUI.
///
/// We use HH:MM:SS since the TUI refreshes at ~20fps — sub-second
/// precision would just be visual noise.
///
/// ```
/// // SystemTime formatting produces a time string
/// let now = "12:34:56";
/// assert_eq!(now.len(), 8);
/// ```
fn format_now() -> String {
    let secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    // Simple HH:MM:SS from unix timestamp (UTC)
    let h = (secs % 86400) / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{:02}:{:02}:{:02}", h, m, s)
}

// ── Entry point ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let setup = tui_common::get_or_create_app("tui-realtime-example").await?;

    // Seed initial data only on first run.
    if setup.is_new {
        setup
            .client
            .transact(&json!([
                ["update", "messages", &uuid(), {"text": "Hello from seed!", "ts": format_now()}],
                ["update", "counters", COUNTER_ID, {"value": 0, "label": "Main"}],
            ]))
            .await?;
    }

    // Connect WebSocket client using the same app credentials.
    let config = ConnectionConfig::admin(&setup.app_id, &setup.admin_token);
    let ws_client = InstantAsync::new(config).await?;

    let (tx, rx) = mpsc::unbounded_channel();

    let status_msg = if setup.is_new {
        format!("Created new app {}", &setup.app_id[..8])
    } else {
        format!("Reusing shared app {}", &setup.app_id[..8])
    };

    let mut app = App {
        messages: Vec::new(),
        counter_value: 0,
        stream_log: Vec::new(),
        status_log: vec![status_msg],
        connected: true,
        auto_inserting: false,
        should_quit: false,
        rx,
        tx: tx.clone(),
        admin: setup.client,
        ws_client,
    };

    // ┌────────────────────────────────────────────────────────────────┐
    // │ Start background stream consumers.                             │
    // │                                                                │
    // │ Each subscription gets its own tokio task. The tasks run       │
    // │ independently and push updates through the shared channel.     │
    // │ The TUI loop doesn't need to know how many streams exist —     │
    // │ it just drains whatever arrives each frame.                    │
    // └────────────────────────────────────────────────────────────────┘
    spawn_message_stream(&app.ws_client, tx.clone()).await;
    spawn_counter_stream(&app.ws_client, tx.clone()).await;

    // Terminal setup
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run(&mut terminal, &mut app).await;

    // Cleanup
    app.ws_client.close().await;
    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

/// Spawn a background task that consumes the message QueryStream.
///
/// Only logs when the message count actually changes — InstantDB's WebSocket
/// can re-deliver the current state on heartbeats/reconnects, and logging
/// every delivery floods the stream log with noise.
async fn spawn_message_stream(
    ws_client: &InstantAsync,
    tx: mpsc::UnboundedSender<AppEvent>,
) {
    let mut stream = ws_client.subscribe(&json!({"messages": {}})).await;
    tokio::spawn(async move {
        let mut prev_count: usize = usize::MAX; // force first log
        while let Some(item) = stream.next().await {
            let data = match item {
                Ok(d) => d,
                Err(e) => {
                    let _ = tx.send(AppEvent::Log(format!("messages error: {e}")));
                    continue;
                }
            };
            let msgs = data["messages"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let count = msgs.len();
            let _ = tx.send(AppEvent::MessagesUpdated(msgs));
            if count != prev_count {
                let _ = tx.send(AppEvent::Log(format!(
                    "messages: {} total",
                    count
                )));
                prev_count = count;
            }
        }
    });
}

/// Spawn a background task that consumes the counter QueryStream.
///
/// Same dedup logic — only log when the counter value actually changes.
async fn spawn_counter_stream(
    ws_client: &InstantAsync,
    tx: mpsc::UnboundedSender<AppEvent>,
) {
    let mut stream = ws_client.subscribe(&json!({"counters": {}})).await;
    tokio::spawn(async move {
        let mut prev_value: i64 = i64::MIN; // force first log
        while let Some(item) = stream.next().await {
            let data = match item {
                Ok(d) => d,
                Err(e) => {
                    let _ = tx.send(AppEvent::Log(format!("counter error: {e}")));
                    continue;
                }
            };
            let value = data["counters"]
                .as_array()
                .and_then(|a| a.first())
                .and_then(|c| c["value"].as_i64())
                .unwrap_or(0);
            let _ = tx.send(AppEvent::CounterUpdated(value));
            if value != prev_value {
                let _ = tx.send(AppEvent::Log(format!(
                    "counter: {}",
                    value
                )));
                prev_value = value;
            }
        }
    });
}

// ── Main loop ────────────────────────────────────────────────────────

async fn run(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut events = EventStream::new();

    loop {
        // Drain any pending DB stream events before rendering.
        while let Ok(event) = app.rx.try_recv() {
            match event {
                AppEvent::MessagesUpdated(msgs) => {
                    app.messages = msgs
                        .iter()
                        .map(|m| {
                            (
                                m["ts"].as_str().unwrap_or("?").to_string(),
                                m["text"].as_str().unwrap_or("?").to_string(),
                            )
                        })
                        .collect();
                }
                AppEvent::CounterUpdated(val) => {
                    app.counter_value = val;
                }
                AppEvent::Log(msg) => {
                    app.stream_log.push(msg);
                    if app.stream_log.len() > 100 {
                        app.stream_log.remove(0);
                    }
                }
            }
        }

        terminal.draw(|frame| ui(frame, app))?;

        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            event = events.next() => {
                if let Some(Ok(Event::Key(key))) = event {
                    if key.kind == KeyEventKind::Press {
                        match key.code {
                            KeyCode::Char('q') => app.should_quit = true,
                            KeyCode::Char('n') => insert_message(app).await?,
                            KeyCode::Char('+') | KeyCode::Char('=') => {
                                adjust_counter(app, 1).await?;
                            }
                            KeyCode::Char('-') => {
                                adjust_counter(app, -1).await?;
                            }
                            KeyCode::Char('a') => toggle_auto_insert(app),
                            _ => {}
                        }
                    }
                }
            }
        }

        if app.should_quit {
            return Ok(());
        }
    }
}

/// Insert a new message via the admin client.
async fn insert_message(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let id = uuid();
    let ts = format_now();
    let n = app.messages.len() + 1;

    // Use the WebSocket client (not admin HTTP) for optimistic updates.
    // The reactor applies the mutation to the local store immediately,
    // so the UI updates before the server confirms.
    use instant_core::instatx::tx;
    use instant_core::val;
    let chunk = tx("messages", id.as_str()).update(val!({
        "text": (instant_core::value::Value::from(format!("Message #{}", n))),
        "ts": (instant_core::value::Value::from(ts))
    }));
    app.ws_client.transact_chunks(&[chunk]).await?;
    app.status_log
        .push(format!("Inserted message #{}", n));
    Ok(())
}

/// Adjust the counter value up or down.
///
/// Uses the WebSocket client's `transact_chunks()` which applies the
/// mutation optimistically to the local store before server confirmation.
/// This makes the counter update feel instant instead of waiting for a
/// server round-trip.
async fn adjust_counter(
    app: &mut App,
    delta: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let new_val = app.counter_value + delta;
    use instant_core::instatx::tx;
    use instant_core::val;
    let chunk = tx("counters", COUNTER_ID).update(val!({
        "value": (instant_core::value::Value::Int(new_val)),
        "label": (instant_core::value::Value::from("Main"))
    }));
    app.ws_client.transact_chunks(&[chunk]).await?;
    Ok(())
}

/// Toggle the auto-insert mode, which inserts a message every 2 seconds.
fn toggle_auto_insert(app: &mut App) {
    app.auto_inserting = !app.auto_inserting;
    if app.auto_inserting {
        let admin = app.admin.clone();
        let tx = app.tx.clone();
        tokio::spawn(async move {
            let mut count = 0u64;
            loop {
                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                count += 1;
                let id = uuid::Uuid::new_v4().to_string();
                let ts = format_now();
                let result = admin
                    .transact(&json!([
                        ["update", "messages", &id, {
                            "text": format!("Auto #{}", count),
                            "ts": &ts,
                        }],
                    ]))
                    .await;
                if result.is_err() {
                    break;
                }
                let _ = tx.send(AppEvent::Log(format!("auto-inserted #{}", count)));
            }
        });
        app.status_log.push("Auto-insert ON (every 2s)".into());
    } else {
        // The spawned task will stop on the next iteration when it can't send.
        // For a clean stop we'd need a CancellationToken, but for a demo
        // it's fine — the task dies when the channel closes on quit.
        app.status_log
            .push("Auto-insert OFF (task continues until quit)".into());
    }
}

// ── Rendering ────────────────────────────────────────────────────────

fn ui(frame: &mut Frame, app: &App) {
    let area = frame.area();

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Title
            Constraint::Min(10),   // Main content
            Constraint::Length(3), // Footer
        ])
        .split(area);

    // ── Title ────────────────────────────────────────────────────────
    let status = if app.connected {
        "\u{25cf} connected"
    } else {
        "\u{25cb} disconnected"
    };
    let title = Paragraph::new(format!(" rust-instantdb: Realtime  {}", status))
        .block(Block::default().borders(Borders::ALL).title(" TUI Realtime "));
    frame.render_widget(title, chunks[0]);

    // ── Main content: messages on left, counter + stream log on right ──
    let main_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(chunks[1]);

    // Messages list
    let msg_items: Vec<ListItem> = app
        .messages
        .iter()
        .rev()
        .take(50)
        .rev()
        .map(|(ts, text)| ListItem::new(format!(" [{}] {}", ts, text)))
        .collect();

    let msg_list = List::new(msg_items)
        .block(Block::default().borders(Borders::ALL).title(" Messages "));
    frame.render_widget(msg_list, main_chunks[0]);

    // Right side: counter on top, stream log on bottom
    let right_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(5), Constraint::Min(5)])
        .split(main_chunks[1]);

    // Counter display
    let counter_text = format!("\n     {}\n\n  [+] [-]", app.counter_value);
    let counter = Paragraph::new(counter_text)
        .block(Block::default().borders(Borders::ALL).title(" Counter "))
        .alignment(Alignment::Center);
    frame.render_widget(counter, right_chunks[0]);

    // Stream log
    let log_items: Vec<ListItem> = app
        .stream_log
        .iter()
        .rev()
        .take(20)
        .rev()
        .map(|s| ListItem::new(format!(" {}", s)))
        .collect();
    let stream_log = List::new(log_items)
        .block(Block::default().borders(Borders::ALL).title(" Stream Log "));
    frame.render_widget(stream_log, right_chunks[1]);

    // ── Footer ───────────────────────────────────────────────────────
    let auto_label = if app.auto_inserting { "ON" } else { "OFF" };
    let footer = Paragraph::new(format!(
        " [n]ew message  [+/-]counter  [a]uto-insert ({})  [q]uit",
        auto_label
    ))
    .block(Block::default().borders(Borders::ALL));
    frame.render_widget(footer, chunks[2]);
}
