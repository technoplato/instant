//! # Interactive Todo Manager — InstantDB CRUD via TUI
//!
//! This example builds an interactive terminal UI for creating, reading, updating,
//! and deleting todos in InstantDB. It's the TUI counterpart to the `basic_crud`
//! example, which prints operations sequentially to stdout.
//!
//! ## What you'll learn
//!
//! - **Ephemeral apps**: How to spin up a throwaway InstantDB instance for demos.
//! - **CRUD via `AdminClient`**: The full lifecycle — `update`, `merge`,
//!   `delete-entity`, and queries with filters.
//! - **Links**: Associating entities across collections with `link` / `unlink`.
//! - **TUI architecture**: The standard Ratatui event loop — init terminal,
//!   draw frames, handle input, restore terminal on exit.
//!
//! ## Architecture
//!
//! ```text
//! main() → create ephemeral app → build App → init terminal → run loop → restore
//!
//! run loop:
//!   1. terminal.draw(|frame| ui(frame, &app))   // render current state
//!   2. poll crossterm events (50ms timeout)       // non-blocking input check
//!   3. handle_key(&mut app)                       // dispatch to DB operations
//!   4. if action taken → refresh_todos(&mut app)  // re-query to sync UI
//! ```
//!
//! Every key action calls `AdminClient::transact()` then re-queries to refresh
//! the todo list. This is deliberately simple — no local caching, no optimistic
//! updates. The `tui_realtime` example shows the more sophisticated approach
//! using WebSocket streams that push updates automatically.

use std::io;

use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use futures_util::StreamExt;
use instant_admin::AdminClient;
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, ListState, Paragraph, Wrap};
use serde_json::{json, Value};

// ┌────────────────────────────────────────────────────────────────────┐
// │ Helper: generate UUIDs                                            │
// │                                                                    │
// │ InstantDB uses client-generated UUIDs as entity IDs. This is the  │
// │ same pattern as Figma, Linear, and other CRDTs — the client picks │
// │ the ID so it can reference the entity immediately without waiting  │
// │ for a server round-trip.                                           │
// └────────────────────────────────────────────────────────────────────┘
fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ── Domain types ─────────────────────────────────────────────────────

/// A single todo item, mirroring what InstantDB stores in the `todos` collection.
///
/// We keep a local struct rather than working with raw `serde_json::Value` so
/// the rest of the TUI code is strongly typed. The `from_value` constructor
/// handles the JSON → struct translation in one place.
///
/// ```
/// # use serde_json::json;
/// # // Verify the shape we expect from InstantDB:
/// let v = json!({"id": "abc", "text": "Buy milk", "done": false, "priority": 1});
/// assert_eq!(v["text"].as_str().unwrap(), "Buy milk");
/// ```
struct Todo {
    id: String,
    text: String,
    done: bool,
    priority: i64,
}

impl Todo {
    /// Parse a todo from the JSON shape InstantDB returns.
    ///
    /// InstantDB query results are arrays of objects. Each object has an `id`
    /// field (the entity's UUID) plus whatever attributes were set via `update`.
    ///
    /// ```
    /// # use serde_json::json;
    /// # struct Todo { id: String, text: String, done: bool, priority: i64 }
    /// # impl Todo {
    /// #     fn from_value(v: &serde_json::Value) -> Self {
    /// #         Self {
    /// #             id: v["id"].as_str().unwrap_or("").to_string(),
    /// #             text: v["text"].as_str().unwrap_or("?").to_string(),
    /// #             done: v["done"].as_bool().unwrap_or(false),
    /// #             priority: v["priority"].as_i64().unwrap_or(0),
    /// #         }
    /// #     }
    /// # }
    /// let v = json!({"id": "abc-123", "text": "Write docs", "done": true, "priority": 2});
    /// let todo = Todo::from_value(&v);
    /// assert_eq!(todo.text, "Write docs");
    /// assert!(todo.done);
    /// assert_eq!(todo.priority, 2);
    /// ```
    fn from_value(v: &Value) -> Self {
        Self {
            id: v["id"].as_str().unwrap_or("").to_string(),
            text: v["text"].as_str().unwrap_or("?").to_string(),
            done: v["done"].as_bool().unwrap_or(false),
            priority: v["priority"].as_i64().unwrap_or(0),
        }
    }
}

// ── UI mode ──────────────────────────────────────────────────────────

// ┌────────────────────────────────────────────────────────────────────┐
// │ Why a `Mode` enum instead of boolean flags?                        │
// │                                                                    │
// │ Modal interfaces need exclusive states — you're either navigating  │
// │ the list OR typing into an input field, never both. An enum makes  │
// │ illegal states unrepresentable: there's no way to accidentally be  │
// │ in "editing" and "confirming delete" at the same time.             │
// │                                                                    │
// │ This is the same pattern TCA uses with its `Destination` enum for  │
// │ navigation — one active child at a time.                           │
// └────────────────────────────────────────────────────────────────────┘
#[derive(PartialEq)]
enum Mode {
    /// Navigating the todo list. Arrow keys move selection, letter keys trigger actions.
    Normal,
    /// Text input is active — the user is typing a new todo name.
    Adding,
    /// Text input is active — the user is editing the selected todo's text.
    Editing,
    /// Waiting for `y/n` confirmation before deleting.
    ConfirmDelete,
}

// ── App state ────────────────────────────────────────────────────────

/// All application state lives here — both domain data and UI state.
///
/// This is the "single source of truth" pattern. The TUI renders purely from
/// `App`'s fields, and event handlers mutate `App` then trigger re-renders.
/// No global mutable state, no side channels.
struct App {
    // Domain state
    todos: Vec<Todo>,
    users: Vec<(String, String)>, // (id, name) pairs for linking
    // UI state
    list_state: ListState,
    mode: Mode,
    input: String,
    status_log: Vec<String>,
    should_quit: bool,
    // InstantDB client
    client: AdminClient,
}

impl App {
    /// Create a new App with an AdminClient and empty state.
    fn new(client: AdminClient) -> Self {
        let mut list_state = ListState::default();
        list_state.select(Some(0));
        Self {
            todos: Vec::new(),
            users: Vec::new(),
            list_state,
            mode: Mode::Normal,
            input: String::new(),
            status_log: Vec::new(),
            should_quit: false,
            client,
        }
    }

    /// Index of the currently selected todo, if any.
    fn selected_index(&self) -> Option<usize> {
        self.list_state.selected()
    }

    /// The currently selected todo, if any.
    fn selected_todo(&self) -> Option<&Todo> {
        self.selected_index().and_then(|i| self.todos.get(i))
    }

    /// Push a message to the activity log shown at the bottom of the screen.
    fn log(&mut self, msg: impl Into<String>) {
        self.status_log.push(msg.into());
        // Keep only the last 50 entries to avoid unbounded growth.
        if self.status_log.len() > 50 {
            self.status_log.remove(0);
        }
    }
}

// ── Entry point ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ┌────────────────────────────────────────────────────────────────┐
    // │ Get or create an InstantDB app.                                │
    // │                                                                │
    // │ By default, all TUI examples share one app via a temp file so │
    // │ you can run multiple examples in different terminals and see   │
    // │ data sync between them. Pass `--ephemeral` to get a fresh,    │
    // │ isolated database instead.                                     │
    // └────────────────────────────────────────────────────────────────┘
    let setup = tui_common::get_or_create_app("tui-crud-example").await?;

    let mut app = App::new(setup.client);
    if setup.is_new {
        app.log(format!("Created new app {}", &setup.app_id[..8]));
        // Seed some initial data so the TUI isn't empty on first render.
        seed_data(&mut app).await?;
    } else {
        app.log(format!("Reusing shared app {}", &setup.app_id[..8]));
        refresh_todos(&mut app).await?;
    }

    // ┌────────────────────────────────────────────────────────────────┐
    // │ Terminal setup / teardown                                      │
    // │                                                                │
    // │ Raw mode disables line buffering so we get each keypress       │
    // │ immediately. The alternate screen is a second buffer that      │
    // │ preserves the user's shell history — when we exit, their       │
    // │ previous terminal content reappears untouched.                 │
    // └────────────────────────────────────────────────────────────────┘
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run(&mut terminal, &mut app).await;

    // Always restore the terminal, even if run() returned an error.
    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

/// Seed the database with a few todos so the TUI has something to show.
async fn seed_data(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let ids: Vec<String> = (0..3).map(|_| uuid()).collect();

    app.client
        .transact(&json!([
            ["update", "todos", &ids[0], {"text": "Buy groceries", "done": false, "priority": 1}],
            ["update", "todos", &ids[1], {"text": "Write Rust code", "done": false, "priority": 2}],
            ["update", "todos", &ids[2], {"text": "Read a book", "done": true, "priority": 3}],
        ]))
        .await?;

    // Also create a user for demonstrating links.
    let user_id = uuid();
    app.client
        .transact(&json!([
            ["update", "users", &user_id, {"name": "Alice", "email": "alice@example.com"}],
        ]))
        .await?;

    app.log("Seeded 3 todos and 1 user");
    refresh_todos(app).await?;
    Ok(())
}

// ── Main loop ────────────────────────────────────────────────────────

// ┌────────────────────────────────────────────────────────────────────┐
// │ The classic Ratatui event loop                                     │
// │                                                                    │
// │ Every TUI framework uses some variant of this pattern:             │
// │   1. Render the current state                                      │
// │   2. Wait for input (with a timeout so we don't block forever)     │
// │   3. Update state based on input                                   │
// │   4. Repeat                                                        │
// │                                                                    │
// │ The 50ms poll timeout means we redraw at ~20fps even with no       │
// │ input, which keeps the UI responsive for status updates.           │
// └────────────────────────────────────────────────────────────────────┘
async fn run(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<(), Box<dyn std::error::Error>> {
    // ┌────────────────────────────────────────────────────────────────┐
    // │ Use crossterm's async EventStream instead of blocking poll().   │
    // │                                                                │
    // │ `event::poll()` blocks the OS thread, which starves the tokio │
    // │ runtime. `EventStream` yields events as a futures::Stream, so │
    // │ `tokio::select!` can multiplex it with timers (and channels   │
    // │ in the realtime examples) without blocking.                    │
    // └────────────────────────────────────────────────────────────────┘
    let mut events = EventStream::new();

    loop {
        terminal.draw(|frame| ui(frame, app))?;

        // Wait for either a key event or a 50ms tick (for redraw).
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            event = events.next() => {
                if let Some(Ok(Event::Key(key))) = event {
                    if key.kind == KeyEventKind::Press {
                        handle_key(app, key.code).await?;
                    }
                }
            }
        }

        if app.should_quit {
            return Ok(());
        }
    }
}

// ── Event handling ───────────────────────────────────────────────────

/// Dispatch a keypress based on the current mode.
///
/// Each mode has its own keybinding set. This keeps the handler flat and
/// readable — no nested conditionals.
async fn handle_key(app: &mut App, key: KeyCode) -> Result<(), Box<dyn std::error::Error>> {
    match app.mode {
        Mode::Normal => handle_normal_key(app, key).await?,
        Mode::Adding => handle_input_key(app, key, InputAction::Add).await?,
        Mode::Editing => handle_input_key(app, key, InputAction::Edit).await?,
        Mode::ConfirmDelete => handle_confirm_delete(app, key).await?,
    }
    Ok(())
}

/// Keybindings for normal (navigation) mode.
async fn handle_normal_key(
    app: &mut App,
    key: KeyCode,
) -> Result<(), Box<dyn std::error::Error>> {
    match key {
        KeyCode::Char('q') => app.should_quit = true,
        KeyCode::Up | KeyCode::Char('k') => {
            let i = app.selected_index().unwrap_or(0);
            if i > 0 {
                app.list_state.select(Some(i - 1));
            }
        }
        KeyCode::Down | KeyCode::Char('j') => {
            let i = app.selected_index().unwrap_or(0);
            if i + 1 < app.todos.len() {
                app.list_state.select(Some(i + 1));
            }
        }
        KeyCode::Char('n') => {
            app.mode = Mode::Adding;
            app.input.clear();
        }
        KeyCode::Char('e') => {
            if let Some(todo) = app.selected_todo() {
                app.input = todo.text.clone();
                app.mode = Mode::Editing;
            }
        }
        KeyCode::Char('d') => {
            if app.selected_todo().is_some() {
                app.mode = Mode::ConfirmDelete;
            }
        }
        KeyCode::Char(' ') => toggle_done(app).await?,
        KeyCode::Char('l') => link_user(app).await?,
        KeyCode::Char('u') => unlink_user(app).await?,
        _ => {}
    }
    Ok(())
}

/// What the text input should do when the user presses Enter.
enum InputAction {
    Add,
    Edit,
}

/// Shared handler for text input modes (Adding and Editing).
///
/// Both modes need the same key handling for typing — the only difference
/// is what happens when Enter is pressed.
async fn handle_input_key(
    app: &mut App,
    key: KeyCode,
    action: InputAction,
) -> Result<(), Box<dyn std::error::Error>> {
    match key {
        KeyCode::Esc => {
            app.mode = Mode::Normal;
            app.input.clear();
        }
        KeyCode::Backspace => {
            app.input.pop();
        }
        KeyCode::Enter => {
            if !app.input.is_empty() {
                match action {
                    InputAction::Add => add_todo(app).await?,
                    InputAction::Edit => edit_todo(app).await?,
                }
            }
            app.mode = Mode::Normal;
            app.input.clear();
        }
        KeyCode::Char(c) => {
            app.input.push(c);
        }
        _ => {}
    }
    Ok(())
}

/// Handle y/n confirmation for deleting a todo.
async fn handle_confirm_delete(
    app: &mut App,
    key: KeyCode,
) -> Result<(), Box<dyn std::error::Error>> {
    match key {
        KeyCode::Char('y') => {
            delete_todo(app).await?;
            app.mode = Mode::Normal;
        }
        _ => {
            app.mode = Mode::Normal;
        }
    }
    Ok(())
}

// ── DB operations ────────────────────────────────────────────────────
//
// Each operation follows the same pattern:
//   1. Build a JSON transaction step array
//   2. Call client.transact()
//   3. Log the result
//   4. Re-query to refresh the todo list
//
// This is the simplest correct approach. A more sophisticated app might
// use optimistic updates (update the local state immediately, reconcile
// if the server disagrees), but for a demo, simplicity wins.

/// Query InstantDB for all todos and users, replacing local state.
async fn refresh_todos(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let data = app
        .client
        .query(&json!({
            "todos": {
                "$": {"order": {"serverCreatedAt": "asc"}}
            }
        }))
        .await?;

    app.todos = data["todos"]
        .as_array()
        .map(|arr| arr.iter().map(Todo::from_value).collect())
        .unwrap_or_default();

    // Also refresh users for the link feature.
    let user_data = app.client.query(&json!({"users": {}})).await?;
    app.users = user_data["users"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|u| {
                    (
                        u["id"].as_str().unwrap_or("").to_string(),
                        u["name"].as_str().unwrap_or("?").to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    // Clamp selection to valid range after data changes.
    if !app.todos.is_empty() {
        let sel = app.selected_index().unwrap_or(0);
        if sel >= app.todos.len() {
            app.list_state.select(Some(app.todos.len() - 1));
        }
    }
    Ok(())
}

/// Create a new todo from the current input text.
///
/// The priority is auto-assigned as one more than the current max,
/// so new todos sort to the bottom.
async fn add_todo(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let id = uuid();
    let priority = app.todos.iter().map(|t| t.priority).max().unwrap_or(0) + 1;
    let text = app.input.clone();

    app.client
        .transact(&json!([
            ["update", "todos", &id, {"text": &text, "done": false, "priority": priority}],
        ]))
        .await?;

    app.log(format!("Created \"{}\"", text));
    refresh_todos(app).await?;
    Ok(())
}

/// Update the selected todo's text to match the current input.
async fn edit_todo(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let todo_id = match app.selected_todo() {
        Some(t) => t.id.clone(),
        None => return Ok(()),
    };
    let text = app.input.clone();

    // ┌────────────────────────────────────────────────────────────────┐
    // │ `merge` vs `update` for partial changes                        │
    // │                                                                │
    // │ `update` replaces ALL attributes on the entity. If we used     │
    // │ `["update", "todos", id, {"text": new_text}]`, the `done` and │
    // │ `priority` fields would be removed.                            │
    // │                                                                │
    // │ `merge` only touches the fields you specify, leaving the rest  │
    // │ intact. It's equivalent to `Object.assign()` or a PATCH vs PUT.│
    // └────────────────────────────────────────────────────────────────┘
    app.client
        .transact(&json!([
            ["merge", "todos", &todo_id, {"text": &text}],
        ]))
        .await?;

    app.log(format!("Edited → \"{}\"", text));
    refresh_todos(app).await?;
    Ok(())
}

/// Toggle the `done` status of the selected todo.
async fn toggle_done(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let (todo_id, was_done, text) = match app.selected_todo() {
        Some(t) => (t.id.clone(), t.done, t.text.clone()),
        None => return Ok(()),
    };

    app.client
        .transact(&json!([
            ["merge", "todos", &todo_id, {"done": !was_done}],
        ]))
        .await?;

    let status = if was_done { "undone" } else { "done" };
    app.log(format!("Marked \"{}\" {}", text, status));
    refresh_todos(app).await?;
    Ok(())
}

/// Delete the selected todo after confirmation.
async fn delete_todo(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let (todo_id, text) = match app.selected_todo() {
        Some(t) => (t.id.clone(), t.text.clone()),
        None => return Ok(()),
    };

    // ┌────────────────────────────────────────────────────────────────┐
    // │ `delete-entity` removes the entity and all its links.          │
    // │                                                                │
    // │ Unlike `update` with empty data (which would just clear attrs),│
    // │ `delete-entity` is a true delete — the ID is freed and any     │
    // │ links pointing to this entity are automatically cleaned up.    │
    // └────────────────────────────────────────────────────────────────┘
    app.client
        .transact(&json!([
            ["delete-entity", "todos", &todo_id],
        ]))
        .await?;

    app.log(format!("Deleted \"{}\"", text));
    refresh_todos(app).await?;
    Ok(())
}

/// Link the first user to the selected todo.
///
/// In a real app you'd pick which user to link. Here we just use the first
/// one for simplicity — the point is to demonstrate the `link` transaction step.
async fn link_user(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let todo_id = match app.selected_todo() {
        Some(t) => t.id.clone(),
        None => return Ok(()),
    };
    let (user_id, user_name) = match app.users.first() {
        Some(u) => u.clone(),
        None => {
            app.log("No users to link");
            return Ok(());
        }
    };

    // ┌────────────────────────────────────────────────────────────────┐
    // │ Links in InstantDB are bidirectional.                          │
    // │                                                                │
    // │ `["link", "users", user_id, {"todos": todo_id}]` creates a    │
    // │ link from user → todo AND from todo → user. You can query from │
    // │ either side: `{"users": {"todos": {}}}` or                     │
    // │ `{"todos": {"users": {}}}`.                                    │
    // └────────────────────────────────────────────────────────────────┘
    app.client
        .transact(&json!([
            ["link", "users", &user_id, {"todos": &todo_id}],
        ]))
        .await?;

    app.log(format!("Linked {} → todo", user_name));
    refresh_todos(app).await?;
    Ok(())
}

/// Unlink the first user from the selected todo.
async fn unlink_user(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let todo_id = match app.selected_todo() {
        Some(t) => t.id.clone(),
        None => return Ok(()),
    };
    let (user_id, user_name) = match app.users.first() {
        Some(u) => u.clone(),
        None => return Ok(()),
    };

    app.client
        .transact(&json!([
            ["unlink", "users", &user_id, {"todos": &todo_id}],
        ]))
        .await?;

    app.log(format!("Unlinked {} from todo", user_name));
    refresh_todos(app).await?;
    Ok(())
}

// ── Rendering ────────────────────────────────────────────────────────

// ┌────────────────────────────────────────────────────────────────────┐
// │ Ratatui rendering is immediate-mode.                               │
// │                                                                    │
// │ Unlike retained-mode UIs (SwiftUI, React) where you declare a     │
// │ view tree and the framework diffs it, Ratatui redraws every       │
// │ widget from scratch each frame. The `ui` function is called ~20   │
// │ times per second and must produce the entire screen.               │
// │                                                                    │
// │ This means rendering is a pure function of `&App` — no widget     │
// │ state to manage, no lifecycle hooks, no stale closures.            │
// └────────────────────────────────────────────────────────────────────┘

/// Render the full TUI layout.
fn ui(frame: &mut Frame, app: &App) {
    let area = frame.area();

    // Split the screen into vertical sections.
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Title bar
            Constraint::Min(8),    // Main content (list + details)
            Constraint::Length(7), // Activity log
            Constraint::Length(3), // Footer / input
        ])
        .split(area);

    // ── Title bar ────────────────────────────────────────────────────
    let title = Paragraph::new(format!(
        " rust-instantdb: CRUD  |  {} todos  |  Mode: {}",
        app.todos.len(),
        match app.mode {
            Mode::Normal => "Normal",
            Mode::Adding => "Adding",
            Mode::Editing => "Editing",
            Mode::ConfirmDelete => "Confirm Delete",
        }
    ))
    .block(Block::default().borders(Borders::ALL).title(" TUI CRUD "));
    frame.render_widget(title, chunks[0]);

    // ── Main content: list on the left, details on the right ─────────
    let main_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(chunks[1]);

    render_todo_list(frame, app, main_chunks[0]);
    render_details(frame, app, main_chunks[1]);

    // ── Activity log ─────────────────────────────────────────────────
    let log_lines: Vec<Line> = app
        .status_log
        .iter()
        .rev()
        .take(5)
        .rev()
        .map(|s| Line::from(format!(" \u{2713} {}", s)))
        .collect();

    let log = Paragraph::new(log_lines)
        .block(Block::default().borders(Borders::ALL).title(" Activity Log "))
        .wrap(Wrap { trim: true });
    frame.render_widget(log, chunks[2]);

    // ── Footer (keybindings or input field) ──────────────────────────
    render_footer(frame, app, chunks[3]);
}

/// Render the scrollable todo list on the left side.
fn render_todo_list(frame: &mut Frame, app: &App, area: Rect) {
    let items: Vec<ListItem> = app
        .todos
        .iter()
        .enumerate()
        .map(|(i, todo)| {
            let checkbox = if todo.done { "[x]" } else { "[ ]" };
            let marker = if app.selected_index() == Some(i) {
                "\u{25b8}"
            } else {
                " "
            };
            let line = format!("{} {} {} (p{})", marker, checkbox, todo.text, todo.priority);

            let style = if todo.done {
                Style::default().fg(Color::DarkGray)
            } else {
                Style::default()
            };

            ListItem::new(line).style(style)
        })
        .collect();

    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(" Todos "))
        .highlight_style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD));

    // We need a mutable clone of list_state for rendering, but we don't want
    // to take &mut App in a render function. Ratatui's StatefulWidget requires
    // &mut ListState, so we clone it for the render call.
    let mut state = app.list_state.clone();
    frame.render_stateful_widget(list, area, &mut state);
}

/// Render the detail panel showing the selected todo's attributes.
fn render_details(frame: &mut Frame, app: &App, area: Rect) {
    let content = if let Some(todo) = app.selected_todo() {
        vec![
            Line::from(format!(" Text: {}", todo.text)),
            Line::from(format!(" Done: {}", todo.done)),
            Line::from(format!(" Priority: {}", todo.priority)),
            Line::from(format!(" ID: {}...", &todo.id[..8.min(todo.id.len())])),
        ]
    } else {
        vec![Line::from(" No todo selected")]
    };

    let details = Paragraph::new(content)
        .block(Block::default().borders(Borders::ALL).title(" Details "));
    frame.render_widget(details, area);
}

/// Render the footer — either keybinding hints or a text input field.
fn render_footer(frame: &mut Frame, app: &App, area: Rect) {
    let content = match app.mode {
        Mode::Normal => {
            " [n]ew [d]elete [Space]toggle [e]dit [l]ink [u]nlink [j/k]move [q]uit".to_string()
        }
        Mode::Adding => format!(" New todo: {}_ (Enter to save, Esc to cancel)", app.input),
        Mode::Editing => format!(" Edit: {}_ (Enter to save, Esc to cancel)", app.input),
        Mode::ConfirmDelete => {
            let name = app
                .selected_todo()
                .map(|t| t.text.as_str())
                .unwrap_or("?");
            format!(" Delete \"{}\"? [y]es / any key to cancel", name)
        }
    };

    let footer = Paragraph::new(content)
        .block(Block::default().borders(Borders::ALL))
        .style(match app.mode {
            Mode::Normal => Style::default(),
            _ => Style::default().fg(Color::Yellow),
        });
    frame.render_widget(footer, area);
}
