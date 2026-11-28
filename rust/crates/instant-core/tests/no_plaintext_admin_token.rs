//! ┌─────────────────────────────────────────────────────┐
//! │  NO PLAINTEXT ADMIN TOKEN GATE                      │
//! │  Fail if tracked markdown/source assigns a live     │
//! │  Instant admin token (UUID literal).                │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  git ls-files ──► md/rs/toml/sh ──► scan lines      │
//! │       ↓                                             │
//! │  ADMIN_TOKEN / Admin Token / admin_token            │
//! │       + UUID literal ──► test failure               │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: The README credentials section previously     │
//! │  stored a live Instant admin token. This gate       │
//! │  keeps that class of leak out of tracked source.    │
//! │  Reports path:line only — never the matching text.  │
//! │                                                     │
//! │  TESTED BY: self                                    │
//! │  EDGE CASES: env-var names without values,          │
//! │  placeholders, upstream Instant `reference/`        │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • 2026-08-13 — README credentials gate             │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/no_plaintext_admin_token.rs │
//! └─────────────────────────────────────────────────────┘

use std::path::{Path, PathBuf};
use std::process::Command;

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/instant-core is two levels below the workspace")
        .to_path_buf()
}

fn tracked_files(root: &Path) -> Vec<String> {
    let output = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(root)
        .output()
        .expect("git ls-files");
    assert!(
        output.status.success(),
        "git ls-files failed in {}",
        root.display()
    );
    String::from_utf8(output.stdout)
        .expect("git ls-files utf8")
        .split('\0')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn indexed_file_text(root: &Path, path: &str) -> Option<String> {
    let output = Command::new("git")
        .args(["show", &format!(":./{path}")])
        .current_dir(root)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

fn is_markdown_or_source(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".md")
        || lower.ends_with(".rs")
        || lower.ends_with(".toml")
        || lower.ends_with(".sh")
}

fn skip_path(path: &str) -> bool {
    path == "crates/instant-core/tests/no_plaintext_admin_token.rs"
        || path.starts_with("reference/")
        || path.starts_with("reference\\")
}

fn is_hex(b: u8) -> bool {
    b.is_ascii_hexdigit()
}

/// Instant admin tokens are UUID strings. Detect `8-4-4-4-12` hex groups.
fn contains_uuid_literal(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() < 36 {
        return false;
    }
    let mut i = 0;
    while i + 36 <= bytes.len() {
        if uuid_at(bytes, i) {
            return true;
        }
        i += 1;
    }
    false
}

fn uuid_at(bytes: &[u8], i: usize) -> bool {
    let dash = |offset: usize| bytes[i + offset] == b'-';
    let hex_run = |start: usize, len: usize| bytes[i + start..i + start + len].iter().copied().all(is_hex);
    hex_run(0, 8)
        && dash(8)
        && hex_run(9, 4)
        && dash(13)
        && hex_run(14, 4)
        && dash(18)
        && hex_run(19, 4)
        && dash(23)
        && hex_run(24, 12)
}

fn line_assigns_admin_token_uuid(line: &str) -> bool {
    if !contains_uuid_literal(line) {
        return false;
    }
    let lower = line.to_ascii_lowercase();
    lower.contains("instant_admin_token")
        || lower.contains("instant_app_admin_token")
        || lower.contains("admin token")
        || lower.contains("admin_token")
}

#[test]
fn tracked_readme_has_no_uuid_literals() {
    let root = workspace_root();
    let mut hits: Vec<String> = Vec::new();
    for (label, text) in [
        (
            "worktree",
            std::fs::read_to_string(root.join("README.md")).expect("README.md"),
        ),
        (
            "index",
            indexed_file_text(&root, "README.md").unwrap_or_default(),
        ),
    ] {
        for (idx, line) in text.lines().enumerate() {
            if contains_uuid_literal(line) {
                hits.push(format!("{label}:{}", idx + 1));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "README.md still has UUID literals at {:?}. The README credentials section must not contain an Instant App ID or Admin Token.",
        hits
    );
}

#[test]
fn tracked_markdown_and_source_have_no_admin_token_uuid_assignment() {
    let root = workspace_root();
    let mut hits: Vec<String> = Vec::new();
    for path in tracked_files(&root) {
        if skip_path(&path) || !is_markdown_or_source(&path) {
            continue;
        }
        let worktree = std::fs::read_to_string(root.join(&path)).unwrap_or_default();
        let indexed = indexed_file_text(&root, &path).unwrap_or_default();
        for (label, text) in [("worktree", worktree.as_str()), ("index", indexed.as_str())] {
            for (idx, line) in text.lines().enumerate() {
                if line_assigns_admin_token_uuid(line) {
                    hits.push(format!("{path}:{label}:{}", idx + 1));
                }
            }
        }
    }
    assert!(
        hits.is_empty(),
        "Tracked markdown/source still assigns an Instant admin token UUID at: {}. Do not print the matching text.",
        hits.join(", ")
    );
}
