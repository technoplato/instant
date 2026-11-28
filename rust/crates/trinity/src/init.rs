//! ┌─────────────────────────────────────────────────────────┐
//! │  INIT                                                  │
//! │  Set up Trinity in a workspace                         │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   trinity init                                         │
//! │        │                                               │
//! │        ▼                                               │
//! │   Scan crates/**/*.rs                                  │
//! │        │                                               │
//! │        ▼                                               │
//! │   Compute metrics (files, docs, tests, headers)        │
//! │        │                                               │
//! │        ▼                                               │
//! │   Confirm with user (or --yes to skip)                 │
//! │        │                                               │
//! │   ┌────┴────────────────────────────┐                 │
//! │   │ 1. Create .trinity/state.json   │                 │
//! │   │ 2. Install git pre-commit hook  │                 │
//! │   └─────────────────────────────────┘                 │
//! │                                                        │
//! │   .trinity/                                            │
//! │   └── state.json   <-- metrics + check history         │
//! │                                                        │
//! │   .git/hooks/                                          │
//! │   └── pre-commit   <-- calls `trinity check`           │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: One-time setup that installs the enforcement     │
//! │  hook and establishes baseline metrics. Separated      │
//! │  from check so init can be interactive while check     │
//! │  runs silently in pre-commit.                          │
//! │                                                        │
//! │  ALTERNATIVES: Auto-init on first check (surprising),  │
//! │  or manual hook installation (error-prone).            │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Already initialized (idempotent), no      │
//! │              .git dir, existing pre-commit hook         │
//! │              (appends vs overwrites), --yes flag        │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/init.rs                   │
//! └─────────────────────────────────────────────────────────┘

use colored::Colorize;
use std::path::Path;

use crate::analyze;
use crate::state::{Result, TrinityError, TrinityState, WorkspaceMetrics};

/// Run the init command.
pub fn run(workspace: &Path, skip_confirm: bool) -> Result<()> {
    if TrinityState::is_initialized(workspace) {
        println!("{}", "Trinity is already initialized.".yellow());
        let state = TrinityState::load(workspace)?;
        println!("{state}");
        println!(
            "{}",
            "Run `trinity check` to verify docs/tests/code sync.".dimmed()
        );
        return Ok(());
    }

    println!("{}", "Trinity — Docs/Tests/Code Synchronization".bold());
    println!();

    // Scan workspace
    println!("Scanning workspace...");
    let files = analyze::scan_workspace(workspace)?;
    let metrics = analyze::compute_metrics(&files);

    // Show what we found
    print_scan_results(&metrics);

    // Confirm
    if !skip_confirm {
        println!();
        println!("Trinity will:");
        println!("  1. Create .trinity/state.json with workspace metrics");
        println!("  2. Install a git pre-commit hook");
        println!();
        println!(
            "{}",
            "Proceed? [y/N] ".bold()
        );

        let mut input = String::new();
        std::io::stdin()
            .read_line(&mut input)
            .map_err(TrinityError::Io)?;
        if !input.trim().eq_ignore_ascii_case("y") {
            println!("Aborted.");
            return Ok(());
        }
    }

    // Create state
    let state = TrinityState::new(metrics);
    state.save(workspace)?;

    // Install pre-commit hook
    install_hook(workspace)?;

    println!();
    println!("{}", "Trinity initialized successfully.".green().bold());
    println!();
    println!("{state}");
    println!(
        "{}",
        "Pre-commit hook installed. Run `trinity check --all` for a full scan."
            .dimmed()
    );

    Ok(())
}

fn print_scan_results(metrics: &WorkspaceMetrics) {
    let doc_pct = if metrics.public_items > 0 {
        (metrics.documented_items as f64 / metrics.public_items as f64 * 100.0) as u32
    } else {
        0
    };

    println!();
    println!("  Source files:     {}", metrics.source_files);
    println!("  Public items:     {}", metrics.public_items);
    println!(
        "  Documented:       {}/{} ({}%)",
        metrics.documented_items, metrics.public_items, doc_pct
    );
    println!("  Tests:            {}", metrics.test_count);
    println!(
        "  Files w/ headers: {}/{}",
        metrics.files_with_headers, metrics.source_files
    );
    println!(
        "  Files w/ mod doc: {}/{}",
        metrics.files_with_module_docs, metrics.source_files
    );
}

/// Install a git pre-commit hook that runs `trinity check`.
fn install_hook(workspace: &Path) -> Result<()> {
    let hooks_dir = workspace.join(".git").join("hooks");
    if !hooks_dir.exists() {
        return Err(TrinityError::Git(
            "No .git/hooks directory — is this a git repository?".to_string(),
        ));
    }

    let hook_path = hooks_dir.join("pre-commit");

    // If a pre-commit hook already exists, append to it
    let existing = if hook_path.exists() {
        std::fs::read_to_string(&hook_path)?
    } else {
        String::new()
    };

    if existing.contains("trinity check") {
        println!("  Pre-commit hook already contains trinity check.");
        return Ok(());
    }

    let hook_content = if existing.is_empty() {
        "#!/bin/sh\n\
         # Trinity pre-commit hook — enforce docs/tests/code sync\n\
         trinity check\n"
            .to_string()
    } else {
        format!("{existing}\n\n# Trinity pre-commit hook\ntrinity check\n")
    };

    std::fs::write(&hook_path, hook_content)?;

    // Make executable
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&hook_path)?.permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&hook_path, perms)?;
    }

    println!("  Installed pre-commit hook at {}", hook_path.display());
    Ok(())
}
