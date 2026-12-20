//! ┌─────────────────────────────────────────────────────────┐
//! │  REPORT                                                │
//! │  Structured violation reporting for check results      │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   CheckReport                                          │
//! │   ┌───────────────────────────────────────────┐       │
//! │   │ violations: Vec<Violation>                 │       │
//! │   │ files_checked: usize                      │       │
//! │   │ items_checked: usize                      │       │
//! │   └───────────────────┬───────────────────────┘       │
//! │                       │                                │
//! │                       ▼                                │
//! │   Violation                                            │
//! │   ┌───────────────────────────────────────────┐       │
//! │   │ file: String    line: usize               │       │
//! │   │ kind: ViolationKind                       │       │
//! │   │   MISSING_DOC | MISSING_HEADER            │       │
//! │   │   MISSING_TEST | MISSING_MODULE_DOC       │       │
//! │   │   MISSING_DOC_EXAMPLE | MISSING_SRS_TEST  │       │
//! │   │ message: String                           │       │
//! │   └───────────────────────────────────────────┘       │
//! │                                                        │
//! │   Output: grouped by kind, colored terminal output     │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Separates violation data structure from check    │
//! │  logic. Report formatting is its own concern — check   │
//! │  decides what's wrong, report decides how to show it.  │
//! │                                                        │
//! │  ALTERNATIVES: Print violations inline in check.rs     │
//! │  (couples detection to display), or JSON output only   │
//! │  (less readable for humans in a terminal).             │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Zero violations (pass message), many      │
//! │              violations grouped by kind, colored       │
//! │              output in non-TTY environments            │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/report.rs                 │
//! └─────────────────────────────────────────────────────────┘

use colored::Colorize;
use std::fmt;

/// A single violation found during a Trinity check.
#[derive(Debug)]
pub struct Violation {
    /// File path (relative to workspace)
    pub file: String,
    /// Line number (1-based)
    pub line: usize,
    /// What category of violation
    pub kind: ViolationKind,
    /// Human-readable description
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViolationKind {
    /// Public item missing doc comment
    MissingDoc,
    /// Doc comment missing code example
    MissingDocExample,
    /// File missing `//!` module-level docs
    MissingModuleDoc,
    /// File missing ASCII art header
    MissingHeader,
    /// Public function with no corresponding test
    MissingTest,
    /// SRS requirement not covered by test
    MissingSrsTest,
}

impl fmt::Display for ViolationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingDoc => write!(f, "MISSING_DOC"),
            Self::MissingDocExample => write!(f, "MISSING_DOC_EXAMPLE"),
            Self::MissingModuleDoc => write!(f, "MISSING_MODULE_DOC"),
            Self::MissingHeader => write!(f, "MISSING_HEADER"),
            Self::MissingTest => write!(f, "MISSING_TEST"),
            Self::MissingSrsTest => write!(f, "MISSING_SRS_TEST"),
        }
    }
}

impl Violation {
    pub fn display_colored(&self) -> String {
        format!(
            "  {} {}:{} — {}",
            format!("[{}]", self.kind).red().bold(),
            self.file.yellow(),
            self.line,
            self.message,
        )
    }
}

/// Summary report after a check run.
pub struct CheckReport {
    pub violations: Vec<Violation>,
    pub files_checked: usize,
    pub items_checked: usize,
}

impl CheckReport {
    pub fn new() -> Self {
        Self {
            violations: Vec::new(),
            files_checked: 0,
            items_checked: 0,
        }
    }

    pub fn has_violations(&self) -> bool {
        !self.violations.is_empty()
    }

    pub fn print_summary(&self) {
        if self.violations.is_empty() {
            println!(
                "{}",
                format!(
                    "✓ Trinity check passed — {} files, {} items, 0 violations",
                    self.files_checked, self.items_checked
                )
                .green()
                .bold()
            );
        } else {
            println!(
                "{}",
                format!(
                    "✗ Trinity check FAILED — {} violations in {} files",
                    self.violations.len(),
                    self.files_checked
                )
                .red()
                .bold()
            );
            println!();

            // Group violations by kind
            let mut by_kind: std::collections::BTreeMap<String, Vec<&Violation>> =
                std::collections::BTreeMap::new();
            for v in &self.violations {
                by_kind
                    .entry(v.kind.to_string())
                    .or_default()
                    .push(v);
            }

            for (kind, violations) in &by_kind {
                println!("{} ({}):", kind.bold(), violations.len());
                for v in violations {
                    println!("{}", v.display_colored());
                }
                println!();
            }
        }
    }
}
