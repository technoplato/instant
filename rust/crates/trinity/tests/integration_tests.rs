//! ┌─────────────────────────────────────────────────────┐
//! │  TRINITY INTEGRATION TESTS                          │
//! │  End-to-end tests for the trinity binary            │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  temp workspace ──► trinity init ──► trinity check   │
//! │       ↓                   ↓               ↓         │
//! │  Cargo.toml + .rs    .trinity/ + hook   violations  │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Tests the full CLI lifecycle: creating a temp │
//! │  git workspace, initializing Trinity, running       │
//! │  checks, and verifying violation detection.         │
//! │                                                     │
//! │  TESTED BY: self (4 tests)                          │
//! │  EDGE CASES: not-initialized, idempotent init,      │
//! │  undocumented functions, missing headers             │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial Trinity integration tests       │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/trinity/tests/integration_tests.rs        │
//! └─────────────────────────────────────────────────────┘
//!
//! Integration tests for the Trinity binary.

use std::path::PathBuf;
use std::process::Command;

fn trinity_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_trinity"))
}

fn create_temp_workspace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("failed to create temp dir");

    // Initialize git repo
    Command::new("git")
        .args(["init"])
        .current_dir(dir.path())
        .output()
        .expect("git init failed");

    // Create a minimal Cargo workspace
    std::fs::create_dir_all(dir.path().join("crates/example/src"))
        .expect("mkdir failed");

    std::fs::write(
        dir.path().join("Cargo.toml"),
        r#"[workspace]
resolver = "2"
members = ["crates/example"]
"#,
    )
    .expect("write Cargo.toml failed");

    std::fs::write(
        dir.path().join("crates/example/Cargo.toml"),
        r#"[package]
name = "example"
version = "0.1.0"
edition = "2021"
"#,
    )
    .expect("write example Cargo.toml failed");

    std::fs::write(
        dir.path().join("crates/example/src/lib.rs"),
        r#"//! Example crate for testing Trinity.

/// A public function with docs.
pub fn documented_fn() -> i32 {
    42
}

pub fn undocumented_fn() -> i32 {
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_documented_fn() {
        assert_eq!(documented_fn(), 42);
    }
}
"#,
    )
    .expect("write lib.rs failed");

    dir
}

#[test]
fn status_before_init_fails() {
    let workspace = create_temp_workspace();
    let bin = trinity_bin();

    let output = Command::new(&bin)
        .args(["--workspace", workspace.path().to_str().expect("temp path should be valid UTF-8"), "status"])
        .output()
        .expect("trinity status failed to execute");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("not initialized"),
        "expected 'not initialized' in stderr, got: {stderr}"
    );
}

#[test]
fn init_creates_state_and_hook() {
    let workspace = create_temp_workspace();
    let bin = trinity_bin();

    let output = Command::new(&bin)
        .args([
            "--workspace",
            workspace.path().to_str().expect("temp path should be valid UTF-8"),
            "init",
            "--yes",
        ])
        .output()
        .expect("trinity init failed to execute");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "trinity init failed: stdout={stdout}, stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    // State file created
    assert!(workspace.path().join(".trinity/state.json").exists());

    // Pre-commit hook installed
    let hook = workspace.path().join(".git/hooks/pre-commit");
    assert!(hook.exists());
    let hook_content = std::fs::read_to_string(&hook).expect("read hook");
    assert!(hook_content.contains("trinity check"));

    // Status now works
    let status_output = Command::new(&bin)
        .args(["--workspace", workspace.path().to_str().expect("temp path should be valid UTF-8"), "status"])
        .output()
        .expect("trinity status failed");
    assert!(status_output.status.success());
    let status_stdout = String::from_utf8_lossy(&status_output.stdout);
    assert!(status_stdout.contains("Source files:"));
    assert!(status_stdout.contains("Public items:"));
}

#[test]
fn check_detects_missing_docs_and_headers() {
    let workspace = create_temp_workspace();
    let bin = trinity_bin();

    // Init first
    Command::new(&bin)
        .args([
            "--workspace",
            workspace.path().to_str().expect("temp path should be valid UTF-8"),
            "init",
            "--yes",
        ])
        .output()
        .expect("init failed");

    // Run check --all
    let output = Command::new(&bin)
        .args([
            "--workspace",
            workspace.path().to_str().expect("temp path should be valid UTF-8"),
            "check",
            "--all",
        ])
        .output()
        .expect("check failed to execute");

    // Should fail because there's an undocumented function and no headers
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("violations"),
        "expected 'violations' in stderr, got: {stderr}"
    );
}

#[test]
fn init_is_idempotent() {
    let workspace = create_temp_workspace();
    let bin = trinity_bin();

    // Init twice
    Command::new(&bin)
        .args([
            "--workspace",
            workspace.path().to_str().expect("temp path should be valid UTF-8"),
            "init",
            "--yes",
        ])
        .output()
        .expect("first init failed");

    let output = Command::new(&bin)
        .args([
            "--workspace",
            workspace.path().to_str().expect("temp path should be valid UTF-8"),
            "init",
            "--yes",
        ])
        .output()
        .expect("second init failed");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("already initialized"));
}
