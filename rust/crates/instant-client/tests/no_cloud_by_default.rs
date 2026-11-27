//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  NO CLOUD BY DEFAULT                                                        │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  No integration test may reach Instant Cloud by default.                    │
//! │                                                                             │
//! │  This reads every `.rs` file under a `tests/` folder in the workspace and   │
//! │  fails on a call that builds a client for the default (Cloud) address, and  │
//! │  on a live test that is not `#[ignore]`d. The one way to a real server is   │
//! │  `support::live`, which needs `INSTANT_TEST_API_URI`.                       │
//! │                                                                             │
//! │  WHY: `tests/upstream_live.rs` held 8 tests that created apps on Instant    │
//! │  Cloud and were not ignored, so `cargo test --workspace` contacted Cloud.   │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/no_cloud_by_default.rs                       │
//! └─────────────────────────────────────────────────────────────────────────────┘

use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/instant-client is two levels below the workspace")
        .to_path_buf()
}

fn rs_files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rs_files_under(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

/// Every `.rs` file in a `tests/` folder of a crate or an example.
fn test_files() -> Vec<PathBuf> {
    let root = workspace_root();
    let mut out = vec![];
    for group in ["crates", "examples"] {
        let Ok(members) = std::fs::read_dir(root.join(group)) else { continue };
        for member in members.flatten() {
            rs_files_under(&member.path().join("tests"), &mut out);
        }
    }
    out.sort();
    out
}

/// Every `.rs` file in a `src/` folder of a crate or an example (to scan inline
/// `#[cfg(test)]` modules as well).
fn src_files() -> Vec<PathBuf> {
    let root = workspace_root();
    let mut out = vec![];
    for group in ["crates", "examples"] {
        let Ok(members) = std::fs::read_dir(root.join(group)) else { continue };
        for member in members.flatten() {
            rs_files_under(&member.path().join("src"), &mut out);
        }
    }
    out.sort();
    out
}

/// Extract lines inside inline `#[cfg(test)]` sections of a source file
/// (everything from `#[cfg(test)]` through the end of the file, preserving line
/// numbers).
fn inline_cfg_test_lines(text: &str) -> Vec<(usize, &str)> {
    let mut in_cfg_test = false;
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("#[cfg(test)]") {
            in_cfg_test = true;
        }
        if in_cfg_test && !trimmed.starts_with("//") {
            out.push((i + 1, line));
        }
    }
    out
}

/// The code of a file without its `//` comment lines.
fn code_lines(text: &str) -> Vec<(usize, &str)> {
    text.lines()
        .enumerate()
        .filter(|(_, l)| !l.trim_start().starts_with("//"))
        .map(|(i, l)| (i + 1, l))
        .collect()
}

/// Calls that build something aimed at the default address, which is Cloud.
const CLOUD_BY_DEFAULT: &[&str] = &[
    "create_ephemeral_app(",
    "create_ephemeral_client(",
    "AdminClient::new(",
    "Auth::new(",
    "Storage::new(",
    "DbPool::init(",
    "#[instant_test",
    "DEFAULT_WS_URI",
    "DEFAULT_API_URI",
    "api.instantdb.com",
];

/// Calls that are NEVER allowed in any `#[cfg(test)]` block (even pure sync
/// unit tests that inspect default URI strings).
const ALWAYS_FORBIDDEN_IN_INLINE_TESTS: &[&str] = &[
    "create_ephemeral_app(",
    "create_ephemeral_client(",
    "DbPool::init(",
    "#[instant_test",
];

/// Pure synchronous unit-test files that test the library's own default URI
/// constructors without opening sockets or making HTTP requests.
const SYNC_DEFAULT_URI_UNIT_TEST_FILES: &[&str] = &[
    "crates/instant-client/src/auth.rs",
    "crates/instant-client/src/connection.rs",
    "crates/instant-admin/src/subscribe.rs",
];

/// `ConnectionConfig::admin(..)` and friends default to Cloud's socket; each
/// use must override it with `.with_ws_uri(` before its statement ends.
const CONFIG_CONSTRUCTORS: &[&str] = &[
    "ConnectionConfig::admin(",
    "ConnectionConfig::user(",
    "ConnectionConfig::anonymous(",
];

fn problems_in_lines(shown: &str, lines: &[(usize, &str)]) -> Vec<String> {
    let mut problems = vec![];
    for (n, line) in lines {
        for needle in CLOUD_BY_DEFAULT {
            if line.contains(needle) {
                problems.push(format!("{shown}:{n}: `{needle}` aims at Instant Cloud by default"));
            }
        }
    }
    for (i, (n, line)) in lines.iter().enumerate() {
        if CONFIG_CONSTRUCTORS.iter().any(|c| line.contains(c)) {
            let statement: String = lines[i..]
                .iter()
                .map(|(_, l)| *l)
                .scan(false, |done, l| {
                    if *done {
                        return None;
                    }
                    *done = l.contains(';');
                    Some(l)
                })
                .collect::<Vec<_>>()
                .join("\n");
            if !statement.contains(".with_ws_uri(") {
                problems.push(format!(
                    "{shown}:{n}: a ConnectionConfig without .with_ws_uri( connects to Instant Cloud"
                ));
            }
        }
    }
    // A file that uses the live gate holds live tests: each must be ignored.
    if lines.iter().any(|(_, l)| l.contains("live::require(") || l.contains("live::make_app(")) {
        let tests = lines.iter().filter(|(_, l)| {
            let t = l.trim_start();
            t.starts_with("#[tokio::test") || t.starts_with("#[test]")
        });
        for (n, _) in tests {
            let next_is_ignore = lines
                .iter()
                .find(|(m, _)| m > n)
                .map(|(_, l)| l.trim_start().starts_with("#[ignore"))
                .unwrap_or(false);
            if !next_is_ignore {
                problems.push(format!("{shown}:{n}: a live test that is not #[ignore]d"));
            }
        }
    }
    problems
}

fn problems_in(path: &Path, text: &str) -> Vec<String> {
    let shown = path.strip_prefix(workspace_root()).unwrap_or(path).display().to_string();
    let lines = code_lines(text);
    problems_in_lines(&shown, &lines)
}

fn problems_in_inline_tests(path: &Path, text: &str) -> Vec<String> {
    let shown = path
        .strip_prefix(workspace_root())
        .unwrap_or(path)
        .display()
        .to_string()
        .replace('\\', "/");
    let lines = inline_cfg_test_lines(text);
    if lines.is_empty() {
        return vec![];
    }
    if SYNC_DEFAULT_URI_UNIT_TEST_FILES.contains(&shown.as_str()) {
        let mut problems = vec![];
        for (n, line) in &lines {
            for needle in ALWAYS_FORBIDDEN_IN_INLINE_TESTS {
                if line.contains(needle) {
                    problems.push(format!(
                        "{shown}:{n}: `{needle}` in inline #[cfg(test)] aims at Instant Cloud by default"
                    ));
                }
            }
            if line.trim_start().starts_with("#[tokio::test") || line.contains("async fn ") {
                problems.push(format!(
                    "{shown}:{n}: async test is not allowed in sync default-URI unit-test allowlist"
                ));
            }
        }
        return problems;
    }
    problems_in_lines(&shown, &lines)
}

#[test]
fn no_test_file_aims_at_instant_cloud_by_default() {
    let files = test_files();
    assert!(
        files.iter().any(|f| f.ends_with("no_cloud_by_default.rs")),
        "the scan did not find its own file: it is looking in the wrong place"
    );
    let mut problems = vec![];
    for file in &files {
        // These files name the forbidden calls in order to forbid or refuse them.
        if file.ends_with("no_cloud_by_default.rs")
            || file.ends_with("support/live.rs")
            || file.ends_with("live_gate.rs")
        {
            continue;
        }
        let text = std::fs::read_to_string(file).expect("read a test file");
        problems.extend(problems_in(file, &text));
    }
    for file in &src_files() {
        let text = std::fs::read_to_string(file).expect("read a src file");
        problems.extend(problems_in_inline_tests(file, &text));
    }
    assert!(
        problems.is_empty(),
        "{} place(s) where a test would reach Instant Cloud by default:\n{}",
        problems.len(),
        problems.join("\n")
    );
}

#[test]
fn the_scan_catches_what_it_should() {
    let p = Path::new("x.rs");
    assert_eq!(problems_in(p, "let a = create_ephemeral_app(\"t\").await;").len(), 1);
    assert_eq!(problems_in(p, "// create_ephemeral_app(\"t\") in a comment").len(), 0);
    assert_eq!(problems_in(p, "let c = ConnectionConfig::admin(a, b);").len(), 1);
    assert_eq!(problems_in(p, "let c = ConnectionConfig::admin(a, b)\n    .with_ws_uri(u);").len(), 0);
    assert_eq!(
        problems_in(p, "let c = ConnectionConfig::admin(a, b);\nlet d = x.with_ws_uri(u);").len(),
        1,
        "an override in a later statement does not count"
    );
    let live_unignored = "#[tokio::test]\nasync fn t() { let t = live::require(); }";
    assert_eq!(problems_in(p, live_unignored).len(), 1);
    let live_ignored = "#[tokio::test]\n#[ignore = \"live\"]\nasync fn t() { let t = live::require(); }";
    assert_eq!(problems_in(p, live_ignored).len(), 0);
    assert_eq!(
        problems_in(p, "let pool = DbPool::init(4).await;").len(),
        1,
        "DbPool::init( hits Instant Cloud by default"
    );
    assert_eq!(
        problems_in(p, "#[instant_test]\nasync fn t(db: EphemeralDb) {}").len(),
        1,
        "#[instant_test expands to DbPool::init(4) against Instant Cloud"
    );
}
