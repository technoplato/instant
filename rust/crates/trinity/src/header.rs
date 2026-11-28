//! ┌─────────────────────────────────────────────────────────┐
//! │  HEADER                                                │
//! │  Check and validate ASCII art headers in .rs files     │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   Source file top:                                      │
//! │   ┌─────────────────────────────┐                     │
//! │   │ //! ┌──────────────────┐    │  <- box-drawing     │
//! │   │ //! │  MODULE NAME     │    │     chars required   │
//! │   │ //! │  Description     │    │                     │
//! │   │ //! ├──────────────────┤    │                     │
//! │   │ //! │  WHY / TESTED BY │    │  <- must have at    │
//! │   │ //! │  EDGE CASES      │    │     least one of    │
//! │   │ //! │  CHANGELOG       │    │     these sections  │
//! │   │ //! │  HISTORY         │    │                     │
//! │   │ //! └──────────────────┘    │                     │
//! │   └─────────────────────────────┘                     │
//! │                                                        │
//! │   has_valid_header() checks:                           │
//! │   1. >= 5 //! lines at file top                        │
//! │   2. Box-drawing chars present (┌ └ ├ │ ─)            │
//! │   3. At least one section keyword                      │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Header validation is a distinct concern from     │
//! │  doc/test checking. This module defines what counts    │
//! │  as a "valid header" so check.rs can use it and        │
//! │  future tooling can generate headers automatically.    │
//! │                                                        │
//! │  ALTERNATIVES: Regex matching (brittle), or no         │
//! │  validation (headers would drift in format).           │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Files with only //! but no box chars,     │
//! │              files with < 5 header lines, mixed        │
//! │              //! and /// comments at file top           │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/header.rs                 │
//! └─────────────────────────────────────────────────────────┘

/// Check if a source string contains a valid Trinity ASCII art header.
///
/// A valid header has:
/// - `//!` comment block at the top of the file
/// - Box-drawing characters (┌, └, ├, │, ─)
/// - At least one of: TESTED BY, EDGE CASES, CHANGELOG, HISTORY
pub fn has_valid_header(source: &str) -> bool {
    let header_lines: Vec<&str> = source
        .lines()
        .take_while(|line| {
            let trimmed = line.trim();
            trimmed.starts_with("//!") || trimmed.is_empty()
        })
        .filter(|line| line.trim().starts_with("//!"))
        .collect();

    if header_lines.len() < 5 {
        return false;
    }

    let has_box = header_lines.iter().any(|line| {
        line.contains('┌') || line.contains('└') || line.contains('│')
    });

    let has_section = header_lines.iter().any(|line| {
        let upper = line.to_uppercase();
        upper.contains("TESTED BY")
            || upper.contains("EDGE CASES")
            || upper.contains("CHANGELOG")
            || upper.contains("HISTORY")
            || upper.contains("WHY")
    });

    has_box && has_section
}
