//! ┌─────────────────────────────────────────────────────────┐
//! │  CHECK                                                 │
//! │  Verify docs/tests/code synchronization                │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   git diff --cached                                    │
//! │        │                                               │
//! │        ▼                                               │
//! │   staged .rs files                                     │
//! │        │                                               │
//! │   ┌────┴────────────────────────────────┐             │
//! │   │          Three Checks               │             │
//! │   ├─────────────────────────────────────┤             │
//! │   │ 1. Docs <-> Code                   │             │
//! │   │    Every pub item has /// docs      │             │
//! │   │                                     │             │
//! │   │ 2. Tests <-> Code                   │             │
//! │   │    Every pub fn has a test          │             │
//! │   │                                     │             │
//! │   │ 3. Headers                          │             │
//! │   │    Every .rs has ASCII art header   │             │
//! │   └─────────────┬───────────────────────┘             │
//! │                 ▼                                      │
//! │   CheckReport { violations, files, items }             │
//! │        │                                               │
//! │        ├── pass -> update state, exit 0                │
//! │        └── fail -> print violations, exit 1            │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: The core enforcement command. Called by the       │
//! │  pre-commit hook on every commit. Separated from       │
//! │  analyze.rs so check logic (what to enforce) is        │
//! │  distinct from parsing logic (what to extract).        │
//! │                                                        │
//! │  ALTERNATIVES: A single monolithic check function      │
//! │  (harder to extend), or per-check binaries (too many   │
//! │  moving parts for a git hook).                         │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: --all vs staged-only, no staged .rs       │
//! │              files, test name heuristic matching,       │
//! │              cross-file test coverage detection         │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/check.rs                  │
//! └─────────────────────────────────────────────────────────┘

use std::path::Path;
use std::process::Command;

use crate::analyze::{self, FileInfo};
use crate::report::{CheckReport, Violation, ViolationKind};
use crate::state::{Result, TrinityError, TrinityState};

/// Run the check command.
///
/// If `all` is true, checks every `.rs` file in the workspace.
/// Otherwise, checks only files staged in git (`git diff --cached`).
pub fn run(workspace: &Path, all: bool) -> Result<()> {
    // Trinity must be initialized
    if !TrinityState::is_initialized(workspace) {
        return Err(TrinityError::NotInitialized);
    }

    let files = if all {
        analyze::scan_workspace(workspace)?
    } else {
        staged_files(workspace)?
    };

    let mut report = CheckReport::new();
    report.files_checked = files.len();

    for file in &files {
        report.items_checked += file.public_items.len();
        check_docs(file, &mut report);
        check_headers(file, &mut report);
    }

    // Cross-file test coverage check
    check_test_coverage(&files, &mut report);

    report.print_summary();

    // Update state
    let mut state = TrinityState::load(workspace)?;
    state.record_check(report.violations.len() as u64);
    state.save(workspace)?;

    if report.has_violations() {
        Err(TrinityError::SyncViolation(format!(
            "{} violations found",
            report.violations.len()
        )))
    } else {
        Ok(())
    }
}

/// Get files staged in git and analyze them.
fn staged_files(workspace: &Path) -> Result<Vec<FileInfo>> {
    let output = Command::new("git")
        .args(["diff", "--cached", "--name-only", "--diff-filter=ACMR"])
        .current_dir(workspace)
        .output()
        .map_err(|e| TrinityError::Git(format!("failed to run git diff: {e}")))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(TrinityError::Git(format!("git diff failed: {stderr}")));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut files = Vec::new();

    for line in stdout.lines() {
        let line = line.trim();
        if line.ends_with(".rs") {
            let path = workspace.join(line);
            if path.exists() {
                files.push(analyze::analyze_file(workspace, &path)?);
            }
        }
    }

    Ok(files)
}

/// Check 1: Docs ↔ Code — every public item has doc comments.
fn check_docs(file: &FileInfo, report: &mut CheckReport) {
    // Check module-level docs
    if !file.has_module_doc {
        report.violations.push(Violation {
            file: file.relative_path.clone(),
            line: 1,
            kind: ViolationKind::MissingModuleDoc,
            message: format!("File missing `//!` module-level documentation"),
        });
    }

    // Check individual public items
    for item in &file.public_items {
        if !item.has_doc {
            report.violations.push(Violation {
                file: item.file.clone(),
                line: item.line,
                kind: ViolationKind::MissingDoc,
                message: format!(
                    "Public {} `{}` missing `///` doc comment",
                    item.kind, item.name
                ),
            });
        }
    }
}

/// Check 2: Headers — every `.rs` file has an ASCII art header.
fn check_headers(file: &FileInfo, report: &mut CheckReport) {
    if !file.has_header {
        report.violations.push(Violation {
            file: file.relative_path.clone(),
            line: 1,
            kind: ViolationKind::MissingHeader,
            message: "File missing ASCII art header".to_string(),
        });
    }
}

/// Check 3: Tests ↔ Code — public functions have corresponding tests.
///
/// This uses a heuristic: for each public function `foo`, look for a test
/// named `test_foo`, `foo_test`, or containing `foo` in any test file
/// within the same crate.
fn check_test_coverage(files: &[FileInfo], report: &mut CheckReport) {
    // Collect all test names across the workspace
    let all_tests: Vec<&str> = files
        .iter()
        .flat_map(|f| f.tests.iter().map(|t| t.name.as_str()))
        .collect();

    for file in files {
        for item in &file.public_items {
            // Only check functions and methods — structs/enums/traits are
            // tested through their methods
            if item.kind != crate::analyze::ItemKind::Function
                && item.kind != crate::analyze::ItemKind::ImplMethod
            {
                continue;
            }

            // Skip common utility functions that don't need dedicated tests
            let name = &item.name;
            if name == "new"
                || name == "default"
                || name == "fmt"
                || name == "from"
                || name == "into"
                || name == "clone"
                || name == "eq"
                || name == "hash"
            {
                continue;
            }

            // Look for a test that references this function name
            let has_test = all_tests.iter().any(|test_name| {
                let lower_test = test_name.to_lowercase();
                let lower_name = name.to_lowercase();
                lower_test.contains(&lower_name) || lower_name.contains(&lower_test.replace("test_", ""))
            });

            if !has_test {
                report.violations.push(Violation {
                    file: item.file.clone(),
                    line: item.line,
                    kind: ViolationKind::MissingTest,
                    message: format!(
                        "Public {} `{}` has no corresponding test",
                        item.kind, item.name
                    ),
                });
            }
        }
    }
}
