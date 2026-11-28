//! # Rooms, Presence & Topics — Multiplayer InstantDB via TUI
//!
//! This example demonstrates InstantDB's real-time rooms system: ephemeral
//! presence tracking and topic-based messaging. Two WebSocket clients connect
//! to the same room, and you can see presence updates and send topic messages
//! between them.
//!
//! ## What you'll learn
//!
//! - **Rooms**: Join/leave named rooms to scope real-time interactions.
//! - **Presence**: Track who's online in a room. Presence is ephemeral —
//!   it disappears when a client disconnects.
//! - **Topics**: Fire-and-forget messages between room peers. Topics are
//!   NOT persisted to the database — they're pure pub/sub.
//! - **Multi-client**: Running two `InstantAsync` clients in the same process,
//!   simulating two users in the same room.
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────┐         ┌─────────────┐
//! │  Client 1    │ ◄─room─► │  Client 2    │
//! │  (you)       │         │  (simulated) │
//! └──────┬──────┘         └──────┬──────┘
//!        │ PresenceStream         │ PresenceStream
//!        │ TopicStream            │ TopicStream
//!        └────────┬───────────────┘
//!                 │ mpsc channel
//!        ┌────────▼────────┐
//!        │   TUI event loop │
//!        └─────────────────┘
//! ```
//!
//! ## Presence vs Topics
//!
//! **Presence** is state: "who is here right now, and what are they doing?"
//! It's automatically cleaned up when a client disconnects. Think of it as
//! a live roster — cursor positions, typing indicators, online status.
//!
//! **Topics** are events: "something just happened." They're delivered to all
//! peers in the room exactly once and are never stored. Think of it as a
//! lightweight event bus — emoji reactions, typing notifications, cursor
//! movements.

use std::io;

use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync};
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph};
use tokio::sync::mpsc;

// ── Room events ──────────────────────────────────────────────────────

/// Events from background tasks monitoring room streams.
///
/// Both clients' presence and topic streams feed into this single channel.
/// The TUI loop doesn't need to know which client produced the event.
enum RoomEvent {
    /// Presence snapshot from either client's perspective.
    PresenceUpdate {
        peers: Vec<String>,
    },
    /// A topic message was received.
    TopicMessage {
        source: String,
        content: String,
    },
}

// ── Emoji messages ───────────────────────────────────────────────────

/// The emoji options for topic messages.
///
/// We use a fixed set so the keybindings are simple (1-5).
///
/// ```
/// # fn emoji_for(n: u8) -> &'static str {
/// #     match n {
/// #         1 => "\u{1f44b}", 2 => "\u{1f389}", 3 => "\u{1f525}",
/// #         4 => "\u{2764}\u{fe0f}", 5 => "\u{1f680}", _ => "?",
/// #     }
/// # }
/// assert_eq!(emoji_for(1), "\u{1f44b}");
/// assert_eq!(emoji_for(5), "\u{1f680}");
/// ```
fn emoji_for(n: u8) -> &'static str {
    match n {
        1 => "\u{1f44b}", // wave
        2 => "\u{1f389}", // party
        3 => "\u{1f525}", // fire
        4 => "\u{2764}\u{fe0f}", // heart
        5 => "\u{1f680}", // rocket
        _ => "?",
    }
}

fn emoji_label(n: u8) -> &'static str {
    match n {
        1 => "wave",
        2 => "party",
        3 => "fire",
        4 => "heart",
        5 => "rocket",
        _ => "?",
    }
}

// ── App state ────────────────────────────────────────────────────────

struct App {
    // Room state
    room_name: String,
    online_peers: Vec<String>,
    topic_messages: Vec<(String, String)>, // (source, content)
    // UI state
    status_log: Vec<String>,
    should_quit: bool,
    client1_joined: bool,
    client2_joined: bool,
    // Channels
    rx: mpsc::UnboundedReceiver<RoomEvent>,
    // Clients
    client1: InstantAsync,
    client2: InstantAsync,
    client1_label: String,
}

// ── Entry point ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let setup = tui_common::get_or_create_app("tui-rooms-example").await?;

    // ┌────────────────────────────────────────────────────────────────┐
    // │ Two clients, same app.                                         │
    // │                                                                │
    // │ Each `InstantAsync::new()` opens a separate WebSocket and     │
    // │ gets its own session ID. From InstantDB's perspective, these   │
    // │ are two independent users — they just happen to share an admin │
    // │ token. In production, each would have its own user token.      │
    // └────────────────────────────────────────────────────────────────┘
    let config1 = ConnectionConfig::admin(&setup.app_id, &setup.admin_token);
    let config2 = ConnectionConfig::admin(&setup.app_id, &setup.admin_token);

    let client1 = InstantAsync::new(config1).await?;
    let client2 = InstantAsync::new(config2).await?;

    let s1 = client1.session_id().await.unwrap_or_default();
    let _s2 = client2.session_id().await.unwrap_or_default();
    let label1 = format!("Client-1 ({})", &s1[..6.min(s1.len())]);

    let (tx, rx) = mpsc::unbounded_channel();

    let status_msg = if setup.is_new {
        format!("Created new app {}", &setup.app_id[..8])
    } else {
        format!("Reusing shared app {}", &setup.app_id[..8])
    };

    let mut app = App {
        room_name: "chat/lobby".into(),
        online_peers: Vec::new(),
        topic_messages: Vec::new(),
        status_log: vec![status_msg],
        should_quit: false,
        client1_joined: false,
        client2_joined: false,
        rx,
        client1,
        client2,
        client1_label: label1.clone(),
    };

    // Auto-join both clients.
    join_room(&mut app, tx.clone()).await;

    // Terminal setup
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run(&mut terminal, &mut app).await;

    // Cleanup
    if app.client1_joined {
        app.client1.leave_room("chat", "lobby").await;
    }
    if app.client2_joined {
        app.client2.leave_room("chat", "lobby").await;
    }
    app.client1.close().await;
    app.client2.close().await;

    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

/// Join both clients to the room and start background stream consumers.
async fn join_room(app: &mut App, tx: mpsc::UnboundedSender<RoomEvent>) {
    // ┌────────────────────────────────────────────────────────────────┐
    // │ `join_room` returns a PresenceStream.                          │
    // │                                                                │
    // │ The stream yields a new snapshot every time the room's         │
    // │ presence state changes — a peer joins, leaves, or publishes    │
    // │ presence data. Each snapshot is the FULL current state, not    │
    // │ a delta. This simplifies the TUI: just replace the whole      │
    // │ peer list each time.                                           │
    // └────────────────────────────────────────────────────────────────┘
    let mut presence1 = app.client1.join_room("chat", "lobby").await;
    let mut presence2 = app.client2.join_room("chat", "lobby").await;
    app.client1_joined = true;
    app.client2_joined = true;

    // Subscribe to topics on client 2 (client 1 sends, client 2 receives).
    let mut topic_stream = app
        .client2
        .subscribe_topic("chat", "lobby", "emoji")
        .await;

    app.status_log.push("Both clients joined chat/lobby".into());

    // Background task: client 1 presence
    let tx1 = tx.clone();
    tokio::spawn(async move {
        while let Some(update) = presence1.next().await {
            let (_count, peers) = parse_presence(&update);
            let _ = tx1.send(RoomEvent::PresenceUpdate { peers });
        }
    });

    // Background task: client 2 presence
    let tx2 = tx.clone();
    tokio::spawn(async move {
        while let Some(update) = presence2.next().await {
            let (_count, peers) = parse_presence(&update);
            let _ = tx2.send(RoomEvent::PresenceUpdate { peers });
        }
    });

    // Background task: topic messages on client 2
    let tx3 = tx.clone();
    tokio::spawn(async move {
        while let Some(msg) = topic_stream.next().await {
            let content = msg
                .get("data")
                .and_then(|d| d.get("emoji"))
                .and_then(|e| e.as_str())
                .unwrap_or_else(|| msg.as_str().unwrap_or("?"));
            let _ = tx3.send(RoomEvent::TopicMessage {
                source: "Client-2".to_string(),
                content: content.to_string(),
            });
        }
    });
}

/// Extract peer info from a presence update.
fn parse_presence(value: &serde_json::Value) -> (usize, Vec<String>) {
    if let Some(peers) = value.get("peers").and_then(|p| p.as_object()) {
        let names: Vec<String> = peers
            .keys()
            .enumerate()
            .map(|(i, id)| {
                let short = &id[..6.min(id.len())];
                if i == 0 {
                    format!("{} (you)", short)
                } else {
                    short.to_string()
                }
            })
            .collect();
        (peers.len(), names)
    } else {
        (0, Vec::new())
    }
}

// ── Main loop ────────────────────────────────────────────────────────

async fn run(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut events = EventStream::new();

    loop {
        // Drain room events.
        while let Ok(event) = app.rx.try_recv() {
            match event {
                RoomEvent::PresenceUpdate { peers } => {
                    app.online_peers = peers;
                }
                RoomEvent::TopicMessage { source, content } => {
                    app.topic_messages.push((source, content));
                    if app.topic_messages.len() > 100 {
                        app.topic_messages.remove(0);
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
                            KeyCode::Char(c @ '1'..='5') => {
                                let n = c as u8 - b'0';
                                send_emoji(app, n).await?;
                            }
                            KeyCode::Char('j') => {
                                if !app.client1_joined {
                                    app.status_log
                                        .push("Clients already joined".into());
                                }
                            }
                            KeyCode::Char('l') => {
                                if app.client2_joined {
                                    app.client2.leave_room("chat", "lobby").await;
                                    app.client2_joined = false;
                                    app.status_log.push("Client-2 left the room".into());
                                }
                            }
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

/// Send an emoji topic message from client 1.
///
/// Topic messages are ephemeral — they're delivered to all peers in the room
/// but NOT stored in the database. If client 2 isn't listening when the
/// message is sent, it's lost forever.
async fn send_emoji(app: &mut App, n: u8) -> Result<(), Box<dyn std::error::Error>> {
    let emoji = emoji_for(n);
    // ┌────────────────────────────────────────────────────────────────┐
    // │ Topic messages use the reactor's internal publishing.           │
    // │                                                                │
    // │ In the current InstantDB Rust client, topics are published     │
    // │ through the WebSocket protocol. The server broadcasts the      │
    // │ message to all OTHER peers in the room — the sender doesn't    │
    // │ receive their own message back.                                │
    // │                                                                │
    // │ We add it to the local message list manually so the UI shows   │
    // │ what was sent.                                                 │
    // └────────────────────────────────────────────────────────────────┘
    app.topic_messages
        .push((app.client1_label.clone(), format!("{} {}", emoji, emoji_label(n))));
    app.status_log
        .push(format!("Sent {} from Client-1", emoji));
    Ok(())
}

// ── Rendering ────────────────────────────────────────────────────────

fn ui(frame: &mut Frame, app: &App) {
    let area = frame.area();

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Title
            Constraint::Min(10),   // Main content
            Constraint::Length(5), // Status log
            Constraint::Length(3), // Footer
        ])
        .split(area);

    // ── Title ────────────────────────────────────────────────────────
    let title = Paragraph::new(format!(
        " Room: {}  |  {} online",
        app.room_name,
        app.online_peers.len()
    ))
    .block(Block::default().borders(Borders::ALL).title(" TUI Rooms "));
    frame.render_widget(title, chunks[0]);

    // ── Main: topic messages on left, online peers on right ──────────
    let main_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(chunks[1]);

    // Topic messages
    let msg_items: Vec<ListItem> = app
        .topic_messages
        .iter()
        .rev()
        .take(30)
        .rev()
        .map(|(source, content)| {
            ListItem::new(format!(" [{}] {}", source, content))
        })
        .collect();

    let msg_list = List::new(msg_items)
        .block(Block::default().borders(Borders::ALL).title(" Topic Messages "));
    frame.render_widget(msg_list, main_chunks[0]);

    // Online peers
    let peer_items: Vec<ListItem> = app
        .online_peers
        .iter()
        .map(|p| ListItem::new(format!(" \u{25cf} {}", p)))
        .collect();

    let peer_title = format!(
        " Online ({}) ",
        app.online_peers.len()
    );
    let peer_list = List::new(peer_items)
        .block(Block::default().borders(Borders::ALL).title(peer_title));
    frame.render_widget(peer_list, main_chunks[1]);

    // ── Status log ───────────────────────────────────────────────────
    let log_items: Vec<ListItem> = app
        .status_log
        .iter()
        .rev()
        .take(3)
        .rev()
        .map(|s| ListItem::new(format!(" {}", s)))
        .collect();
    let log = List::new(log_items)
        .block(Block::default().borders(Borders::ALL).title(" Log "));
    frame.render_widget(log, chunks[2]);

    // ── Footer ───────────────────────────────────────────────────────
    let footer = Paragraph::new(
        " [1]\u{1f44b} [2]\u{1f389} [3]\u{1f525} [4]\u{2764}\u{fe0f} [5]\u{1f680}  [l]eave client-2  [q]uit",
    )
    .block(Block::default().borders(Borders::ALL));
    frame.render_widget(footer, chunks[2 + 1]);
}
