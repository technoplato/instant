//! ┌─────────────────────────────────────────────────────────┐
//! │  TRINITY — MAIN                                        │
//! │  Pre-commit tool enforcing docs/tests/code sync        │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │        The Three Sources of Truth                      │
//! │                                                        │
//! │           DOCS                                         │
//! │           /   \        trinity check                   │
//! │          /     \       ───────────────                  │
//! │       TESTS ── CODE    Runs on every commit            │
//! │                        via git pre-commit hook          │
//! │                                                        │
//! │   CLI subcommands:                                     │
//! │   ┌──────────────────────────────────────────┐        │
//! │   │ trinity init    — Scan + install hook    │        │
//! │   │ trinity check   — Verify staged files    │        │
//! │   │ trinity check --all — Verify everything  │        │
//! │   │ trinity status  — Show current metrics   │        │
//! │   └──────────────────────────────────────────┘        │
//! │                                                        │
//! │   Pipeline:                                            │
//! │   git commit -> pre-commit hook -> trinity check       │
//! │     -> analyze staged .rs files                        │
//! │     -> check docs, tests, headers                      │
//! │     -> report violations (or pass)                     │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Standalone binary (not a library) so it can      │
//! │  run as a git hook without compiling the full project.  │
//! │  Keeps docs and tests from drifting out of sync.       │
//! │                                                        │
//! │  ALTERNATIVES: Clippy lints (can't enforce headers     │
//! │  or cross-file test coverage), CI-only checks (too     │
//! │  late — catch problems before push, not after).        │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Uninitialized workspace, no staged files, │
//! │              unparseable .rs files, missing .git dir    │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/main.rs                   │
//! └─────────────────────────────────────────────────────────┘

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process;

mod analyze;
mod check;
mod header;
mod init;
mod report;
mod state;

#[derive(Parser)]
#[command(name = "trinity", version, about = "Enforce docs/tests/code synchronization")]
struct Cli {
    /// Path to the workspace root (defaults to current directory)
    #[arg(long, default_value = ".")]
    workspace: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize Trinity in the workspace
    ///
    /// Scans the codebase, checks documentation coverage, verifies test
    /// coverage, and installs a git pre-commit hook.
    Init {
        /// Skip the confirmation prompt
        #[arg(long)]
        yes: bool,
    },

    /// Check staged changes for docs/tests/code sync
    ///
    /// Reads `git diff --cached` and verifies that:
    /// - Changed/added public items have doc comments
    /// - Changed/added functions have corresponding tests
    /// - File headers are present and up-to-date
    Check {
        /// Check all files, not just staged changes
        #[arg(long)]
        all: bool,
    },

    /// Show current synchronization status
    Status,
}

fn main() {
    let cli = Cli::parse();
    let workspace = cli.workspace.canonicalize().unwrap_or_else(|e| {
        eprintln!("Error: cannot resolve workspace path: {e}");
        process::exit(1);
    });

    let result = match cli.command {
        Command::Init { yes } => init::run(&workspace, yes),
        Command::Check { all } => check::run(&workspace, all),
        Command::Status => {
            match state::TrinityState::load(&workspace) {
                Ok(s) => {
                    println!("{s}");
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
    };

    if let Err(e) = result {
        eprintln!("trinity: {e}");
        process::exit(1);
    }
}
