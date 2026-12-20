//! # Auth Flow Wizard — InstantDB Authentication via TUI
//!
//! This example walks through every step of InstantDB's authentication system
//! as an interactive wizard. Press Enter to advance through each step, seeing
//! the results displayed in the terminal.
//!
//! ## What you'll learn
//!
//! - **Magic code flow**: Generate a code, verify it, get a refresh token.
//! - **Server-side token creation**: Mint tokens for users without email.
//! - **Impersonated queries**: Test your permission rules by querying as
//!   different users (email, token, or guest).
//! - **User lifecycle**: Look up, sign out, and delete users.
//!
//! ## Architecture
//!
//! Unlike the other TUI examples, this one is purely sequential — no async
//! streams, no background tasks. Each step is an `async fn` that runs when
//! the user presses Enter. The wizard state machine is just an index into
//! an array of steps.
//!
//! ```text
//! App.current_step: 0 → 1 → 2 → ... → 6
//! Each step:
//!   1. Set status to "running"
//!   2. Call AdminClient method
//!   3. Store result text
//!   4. Set status to "done"
//! ```

use std::io;

use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use futures_util::StreamExt;
use instant_admin::{AdminClient, Impersonate};
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Wrap};
use serde_json::json;

// ── Step tracking ────────────────────────────────────────────────────

/// The status of a single wizard step.
///
/// ```
/// # #[derive(Clone, PartialEq, Debug)]
/// # enum StepStatus { Pending, Running, Done, Failed }
/// let s = StepStatus::Pending;
/// assert_ne!(s, StepStatus::Done);
/// ```
#[derive(Clone, PartialEq)]
enum StepStatus {
    Pending,
    Running,
    Done,
    Failed,
}

/// One step in the auth wizard.
///
/// Each step has a human-readable description (shown in the step list)
/// and a result string (shown in the detail panel after the step completes).
struct Step {
    description: &'static str,
    status: StepStatus,
    result: String,
}

impl Step {
    fn new(description: &'static str) -> Self {
        Self {
            description,
            status: StepStatus::Pending,
            result: String::new(),
        }
    }

    /// The icon shown next to each step in the list.
    ///
    /// ```
    /// # #[derive(Clone, PartialEq)]
    /// # enum StepStatus { Pending, Running, Done, Failed }
    /// # fn icon(s: &StepStatus) -> &str {
    /// #     match s {
    /// #         StepStatus::Pending => "  ",
    /// #         StepStatus::Running => "\u{25b8} ",
    /// #         StepStatus::Done => "\u{2713} ",
    /// #         StepStatus::Failed => "\u{2717} ",
    /// #     }
    /// # }
    /// assert_eq!(icon(&StepStatus::Done), "\u{2713} ");
    /// assert_eq!(icon(&StepStatus::Pending), "  ");
    /// ```
    fn icon(&self) -> &str {
        match self.status {
            StepStatus::Pending => "  ",
            StepStatus::Running => "\u{25b8} ",
            StepStatus::Done => "\u{2713} ",
            StepStatus::Failed => "\u{2717} ",
        }
    }
}

// ── App state ────────────────────────────────────────────────────────

struct App {
    steps: Vec<Step>,
    current_step: usize,
    should_quit: bool,
    client: AdminClient,
    // State carried between steps
    app_id: String,
    magic_code: String,
    alice_id: String,
    bob_token: String,
}

impl App {
    fn new(client: AdminClient, app_id: String) -> Self {
        // ┌────────────────────────────────────────────────────────────┐
        // │ Define the wizard steps up front.                          │
        // │                                                            │
        // │ Each step corresponds to one AdminClient API call. The     │
        // │ step descriptions read like a tutorial — they tell the     │
        // │ user what's about to happen before it runs.                │
        // └────────────────────────────────────────────────────────────┘
        let steps = vec![
            Step::new("Create ephemeral app"),
            Step::new("Generate magic code for alice@example.com"),
            Step::new("Verify magic code"),
            Step::new("Create server-side token for bob@example.com"),
            Step::new("Run impersonated queries"),
            Step::new("Sign out bob"),
            Step::new("Delete bob's account"),
        ];

        // Step 0 (create app) is already done by the time we get here,
        // so mark it complete.
        let mut app = Self {
            steps,
            current_step: 0,
            should_quit: false,
            client,
            app_id,
            magic_code: String::new(),
            alice_id: String::new(),
            bob_token: String::new(),
        };
        app.steps[0].status = StepStatus::Done;
        app.steps[0].result = format!("App ID: {}", &app.app_id[..12.min(app.app_id.len())]);
        app.current_step = 1;
        app
    }

    fn all_done(&self) -> bool {
        self.current_step >= self.steps.len()
    }
}

// ── Entry point ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let setup = tui_common::get_or_create_app("tui-auth-example").await?;
    let mut app = App::new(setup.client, setup.app_id);

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run(&mut terminal, &mut app).await;

    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

// ── Main loop ────────────────────────────────────────────────────────

async fn run(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut events = EventStream::new();

    loop {
        terminal.draw(|frame| ui(frame, app))?;

        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            event = events.next() => {
                if let Some(Ok(Event::Key(key))) = event {
                    if key.kind == KeyEventKind::Press {
                        match key.code {
                            KeyCode::Char('q') => {
                                app.should_quit = true;
                            }
                            KeyCode::Enter => {
                                if !app.all_done() {
                                    app.steps[app.current_step].status = StepStatus::Running;
                                    terminal.draw(|frame| ui(frame, app))?;
                                    run_step(app).await;
                                }
                            }
                            KeyCode::Char('r') => {
                                let setup =
                                    tui_common::get_or_create_app("tui-auth-example").await?;
                                *app = App::new(setup.client, setup.app_id);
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

// ── Step execution ───────────────────────────────────────────────────
//
// ┌────────────────────────────────────────────────────────────────────┐
// │ Why not use a trait or closures for step execution?                 │
// │                                                                    │
// │ Each step needs mutable access to `App` (to store results) AND    │
// │ needs to be async (for network calls). Async closures that capture │
// │ `&mut App` are painful in Rust today. A simple match on the step  │
// │ index is clear and avoids lifetime gymnastics.                     │
// └────────────────────────────────────────────────────────────────────┘

/// Execute the current step and advance to the next one.
async fn run_step(app: &mut App) {
    let step = app.current_step;

    let result: Result<String, String> = match step {
        1 => step_generate_magic_code(app).await,
        2 => step_verify_magic_code(app).await,
        3 => step_create_bob_token(app).await,
        4 => step_impersonated_queries(app).await,
        5 => step_sign_out_bob(app).await,
        6 => step_delete_bob(app).await,
        _ => Ok("No-op".into()),
    };

    match result {
        Ok(msg) => {
            app.steps[step].status = StepStatus::Done;
            app.steps[step].result = msg;
        }
        Err(msg) => {
            app.steps[step].status = StepStatus::Failed;
            app.steps[step].result = format!("ERROR: {}", msg);
        }
    }

    app.current_step += 1;
}

async fn step_generate_magic_code(app: &mut App) -> Result<String, String> {
    // ┌────────────────────────────────────────────────────────────────┐
    // │ `create_magic_code` vs `send_magic_code`                       │
    // │                                                                │
    // │ `create_magic_code` returns the code directly — perfect for    │
    // │ testing and demos where you don't want to set up email.        │
    // │ `send_magic_code` actually sends an email to the user.         │
    // │ In production, you'd use `send_magic_code` on the server and  │
    // │ have the client submit the code the user received via email.   │
    // └────────────────────────────────────────────────────────────────┘
    let magic = app
        .client
        .create_magic_code("alice@example.com")
        .await
        .map_err(|e| e.to_string())?;
    app.magic_code = magic.code.clone();
    Ok(format!(
        "Magic code: {}\n(No email sent — create_magic_code returns it directly)",
        magic.code
    ))
}

async fn step_verify_magic_code(app: &mut App) -> Result<String, String> {
    let result = app
        .client
        .verify_magic_code("alice@example.com", &app.magic_code)
        .await
        .map_err(|e| e.to_string())?;

    app.alice_id = result.user.id.clone();

    let token_preview: String = result
        .user
        .refresh_token
        .as_deref()
        .unwrap_or("none")
        .chars()
        .take(24)
        .collect();

    Ok(format!(
        "User verified!\nID: {}\nEmail: alice@example.com\nToken: {}...",
        result.user.id, token_preview
    ))
}

async fn step_create_bob_token(app: &mut App) -> Result<String, String> {
    let bob = app
        .client
        .create_token_by_email("bob@example.com")
        .await
        .map_err(|e| e.to_string())?;

    app.bob_token = bob
        .refresh_token
        .as_deref()
        .unwrap_or("")
        .to_string();

    let token_preview: String = app.bob_token.chars().take(24).collect();

    Ok(format!(
        "Token created for bob@example.com\nUser ID: {}\nToken: {}...",
        bob.id, token_preview
    ))
}

async fn step_impersonated_queries(app: &mut App) -> Result<String, String> {
    // Seed data to make the query results interesting.
    let t1 = uuid::Uuid::new_v4().to_string();
    let t2 = uuid::Uuid::new_v4().to_string();
    let t3 = uuid::Uuid::new_v4().to_string();
    app.client
        .transact(&json!([
            ["update", "todos", &t1, {"text": "Alice's task", "owner": "alice@example.com"}],
            ["update", "todos", &t2, {"text": "Bob's task", "owner": "bob@example.com"}],
            ["update", "todos", &t3, {"text": "Public task", "owner": "public"}],
        ]))
        .await
        .map_err(|e| e.to_string())?;

    // ┌────────────────────────────────────────────────────────────────┐
    // │ Impersonated queries let you test permission rules.            │
    // │                                                                │
    // │ `query_as(q, Impersonate::Email("alice@..."))` runs the query │
    // │ as if alice were the authenticated user. The server applies    │
    // │ your permission rules and filters the results accordingly.     │
    // │                                                                │
    // │ Without permission rules (like in this ephemeral app), all     │
    // │ users see all data — which is exactly what we'll see here.     │
    // └────────────────────────────────────────────────────────────────┘
    let admin_data = app
        .client
        .query(&json!({"todos": {}}))
        .await
        .map_err(|e| e.to_string())?;
    let admin_count = admin_data["todos"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0);

    let alice_data = app
        .client
        .query_as(
            &json!({"todos": {}}),
            &Impersonate::Email("alice@example.com".into()),
        )
        .await
        .map_err(|e| e.to_string())?;
    let alice_count = alice_data["todos"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0);

    let guest_data = app
        .client
        .query_as(&json!({"todos": {}}), &Impersonate::Guest)
        .await
        .map_err(|e| e.to_string())?;
    let guest_count = guest_data["todos"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0);

    Ok(format!(
        "Admin sees: {} todos\nAs alice: {} todos\nAs guest: {} todos\n\n(No permission rules set, so all see everything)",
        admin_count, alice_count, guest_count
    ))
}

async fn step_sign_out_bob(app: &mut App) -> Result<String, String> {
    app.client
        .sign_out_by_email("bob@example.com")
        .await
        .map_err(|e| e.to_string())?;
    Ok("Bob signed out — refresh token invalidated.\nHe'd need to re-authenticate to get a new one.".into())
}

async fn step_delete_bob(app: &mut App) -> Result<String, String> {
    app.client
        .delete_user_by_email("bob@example.com")
        .await
        .map_err(|e| e.to_string())?;

    // Verify alice still exists.
    let alice_check = app.client.get_user_by_email("alice@example.com").await;
    let alice_status = if alice_check.is_ok() {
        "still exists"
    } else {
        "not found"
    };

    Ok(format!(
        "Bob's account deleted.\nAlice {}.",
        alice_status
    ))
}

// ── Rendering ────────────────────────────────────────────────────────

fn ui(frame: &mut Frame, app: &App) {
    let area = frame.area();

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Title
            Constraint::Min(10),   // Steps + result (side by side)
            Constraint::Length(3), // Footer
        ])
        .split(area);

    // ── Title ────────────────────────────────────────────────────────
    let step_label = if app.all_done() {
        "All steps complete!".to_string()
    } else {
        format!(
            "Step {} of {}: {}",
            app.current_step + 1,
            app.steps.len(),
            app.steps[app.current_step].description
        )
    };

    let title = Paragraph::new(format!(" {}", step_label))
        .block(Block::default().borders(Borders::ALL).title(" Auth Flow Wizard "));
    frame.render_widget(title, chunks[0]);

    // ── Steps list + result panel ────────────────────────────────────
    let main_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(chunks[1]);

    // Step list
    let items: Vec<ListItem> = app
        .steps
        .iter()
        .enumerate()
        .map(|(i, step)| {
            let style = match step.status {
                StepStatus::Done => Style::default().fg(Color::Green),
                StepStatus::Running => Style::default().fg(Color::Yellow),
                StepStatus::Failed => Style::default().fg(Color::Red),
                StepStatus::Pending => Style::default().fg(Color::DarkGray),
            };
            ListItem::new(format!(" {}{}. {}", step.icon(), i + 1, step.description))
                .style(style)
        })
        .collect();

    let step_list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(" Steps "));
    frame.render_widget(step_list, main_chunks[0]);

    // Result panel — show the most recently completed step's result.
    let result_text = app
        .steps
        .iter()
        .rev()
        .find(|s| s.status == StepStatus::Done || s.status == StepStatus::Failed)
        .map(|s| s.result.as_str())
        .unwrap_or("Press Enter to run the next step.");

    let result = Paragraph::new(result_text)
        .block(Block::default().borders(Borders::ALL).title(" Result "))
        .wrap(Wrap { trim: false });
    frame.render_widget(result, main_chunks[1]);

    // ── Footer ───────────────────────────────────────────────────────
    let footer_text = if app.all_done() {
        " [r]estart [q]uit"
    } else {
        " [Enter] next step  [r]estart  [q]uit"
    };
    let footer = Paragraph::new(footer_text)
        .block(Block::default().borders(Borders::ALL));
    frame.render_widget(footer, chunks[2]);
}
