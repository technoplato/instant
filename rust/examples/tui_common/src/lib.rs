//! Shared utilities for TUI examples.
//!
//! All TUI examples need the same setup: get an InstantDB app (either shared
//! or ephemeral), build an `AdminClient`, and print connection info. This
//! crate provides [`get_or_create_app`] to handle that flow.
//!
//! ## Cross-terminal syncing
//!
//! By default, the first TUI example you run creates an ephemeral InstantDB
//! app and saves its credentials to a temp file. Every subsequent TUI example
//! (in any terminal) reuses those same credentials, so they all share one
//! database. This lets you run `tui-crud` in one terminal and `tui-realtime`
//! in another and see changes sync in real time.
//!
//! Pass `--ephemeral` to any example to skip the shared app and create a
//! fresh isolated database instead.

use std::path::PathBuf;

use instant_admin::ephemeral::{create_ephemeral_app, EphemeralApp};
use instant_admin::AdminClient;
use serde::{Deserialize, Serialize};

/// Where we persist the shared app credentials.
///
/// Using `/tmp` means the file survives across terminal sessions but is
/// cleaned up on reboot — a reasonable lifetime for demo credentials that
/// expire in 14 days anyway.
///
/// ```
/// let path = tui_common::credentials_path();
/// assert!(path.to_str().expect("valid utf8").contains("rust-instantdb"));
/// ```
pub fn credentials_path() -> PathBuf {
    std::env::temp_dir().join("rust-instantdb-tui-app.json")
}

/// Saved credentials for a shared InstantDB app.
#[derive(Serialize, Deserialize)]
struct SavedApp {
    app_id: String,
    admin_token: String,
}

/// Result of [`get_or_create_app`]: the client plus metadata for logging.
pub struct AppSetup {
    pub client: AdminClient,
    pub app_id: String,
    /// The admin token — needed by realtime/rooms examples to create
    /// `ConnectionConfig` for the WebSocket client.
    pub admin_token: String,
    /// `true` if we created a new app, `false` if we reused an existing one.
    pub is_new: bool,
    /// `true` if running in ephemeral (isolated) mode.
    pub is_ephemeral: bool,
}

/// Check if `--ephemeral` was passed on the command line.
///
/// ```
/// // In normal test context, no args are passed, so this returns false.
/// assert!(!tui_common::is_ephemeral_mode());
/// ```
pub fn is_ephemeral_mode() -> bool {
    std::env::args().any(|a| a == "--ephemeral")
}

/// Get or create an InstantDB app for TUI examples.
///
/// **Default behavior** (no flags): Look for saved credentials in the temp
/// file. If found and the app is still reachable, reuse it. Otherwise create
/// a new ephemeral app and save the credentials.
///
/// **`--ephemeral` flag**: Always create a fresh app. Don't read or write the
/// temp file. Good for isolated testing.
///
/// The `title` parameter is only used when creating a new app — it shows up
/// in the InstantDB dashboard.
pub async fn get_or_create_app(title: &str) -> Result<AppSetup, Box<dyn std::error::Error>> {
    if is_ephemeral_mode() {
        return create_fresh_app(title, false).await;
    }

    // Priority 1: Check environment variables (for cross-machine use).
    if let (Ok(app_id), Ok(admin_token)) = (
        std::env::var("INSTANT_APP_ID"),
        std::env::var("INSTANT_ADMIN_TOKEN"),
    ) {
        let client = AdminClient::new(&app_id, &admin_token);
        match client.query(&serde_json::json!({"_ping": {}})).await {
            Ok(_) => {
                return Ok(AppSetup {
                    client,
                    app_id,
                    admin_token,
                    is_new: false,
                    is_ephemeral: false,
                });
            }
            Err(_) => {
                // Env vars present but app unreachable — fall through.
            }
        }
    }

    // Priority 2: Check .env file in the project directory.
    if let Ok(env_contents) = std::fs::read_to_string(".env") {
        let mut app_id = None;
        let mut admin_token = None;
        for line in env_contents.lines() {
            let line = line.trim();
            if line.starts_with('#') || line.is_empty() {
                continue;
            }
            if let Some(val) = line.strip_prefix("INSTANT_APP_ID=") {
                app_id = Some(val.trim().to_string());
            } else if let Some(val) = line.strip_prefix("INSTANT_ADMIN_TOKEN=") {
                admin_token = Some(val.trim().to_string());
            }
        }
        if let (Some(app_id), Some(admin_token)) = (app_id, admin_token) {
            let client = AdminClient::new(&app_id, &admin_token);
            match client.query(&serde_json::json!({"_ping": {}})).await {
                Ok(_) => {
                    return Ok(AppSetup {
                        client,
                        app_id,
                        admin_token,
                        is_new: false,
                        is_ephemeral: false,
                    });
                }
                Err(_) => {
                    // .env present but app unreachable — fall through.
                }
            }
        }
    }

    // Priority 3: Check rust-instantdb-tui-app.json in the project directory
    // (local gitignored credentials file).
    if let Ok(contents) = std::fs::read_to_string("rust-instantdb-tui-app.json") {
        if let Ok(saved) = serde_json::from_str::<SavedApp>(&contents) {
            let client = AdminClient::new(&saved.app_id, &saved.admin_token);
            match client.query(&serde_json::json!({"_ping": {}})).await {
                Ok(_) => {
                    return Ok(AppSetup {
                        client,
                        app_id: saved.app_id,
                        admin_token: saved.admin_token,
                        is_new: false,
                        is_ephemeral: false,
                    });
                }
                Err(_) => {}
            }
        }
    }

    // Priority 4: Check temp file (local machine credential sharing).
    let path = credentials_path();
    if path.exists() {
        if let Ok(contents) = std::fs::read_to_string(&path) {
            if let Ok(saved) = serde_json::from_str::<SavedApp>(&contents) {
                let client = AdminClient::new(&saved.app_id, &saved.admin_token);
                match client.query(&serde_json::json!({"_ping": {}})).await {
                    Ok(_) => {
                        return Ok(AppSetup {
                            client,
                            app_id: saved.app_id,
                            admin_token: saved.admin_token,
                            is_new: false,
                            is_ephemeral: false,
                        });
                    }
                    Err(_) => {
                        // App expired or unreachable — create a new one.
                    }
                }
            }
        }
    }

    // No valid app found — create a new one and save it.
    create_fresh_app(title, true).await
}

/// Create a new ephemeral app and optionally save credentials.
async fn create_fresh_app(
    title: &str,
    save: bool,
) -> Result<AppSetup, Box<dyn std::error::Error>> {
    let app: EphemeralApp = create_ephemeral_app(title).await?;
    let client = AdminClient::new(&app.id, &app.admin_token);

    if save {
        let saved = SavedApp {
            app_id: app.id.clone(),
            admin_token: app.admin_token.clone(),
        };
        let json = serde_json::to_string_pretty(&saved)?;
        std::fs::write(credentials_path(), json)?;
    }

    Ok(AppSetup {
        client,
        app_id: app.id,
        admin_token: app.admin_token,
        is_new: true,
        is_ephemeral: !save,
    })
}
