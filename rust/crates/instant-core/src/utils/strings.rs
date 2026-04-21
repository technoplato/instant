//! ┌─────────────────────────────────────────────────┐
//! │  STRINGS                                         │
//! │  String comparison utilities for query sorting   │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   "apple" < "banana"     ← lexicographic         │
//! │   "A"     < "a"          ← case-sensitive        │
//! │   ""      < "anything"   ← empty is smallest     │
//! │                                                  │
//! │   JS: Intl.Collator || (a < b ? -1 : ...)        │
//! │   Rust: str::cmp (byte-level, same result)       │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: InstaQL query results need deterministic   │
//! │  sort order matching the JS SDK. Isolating the   │
//! │  comparison function makes it easy to swap in    │
//! │  locale-aware collation later if needed.         │
//! │                                                  │
//! │  ALTERNATIVES: Direct str::cmp at call sites —   │
//! │  rejected because the JS SDK wraps this in a     │
//! │  named function and we want parity.              │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  EDGE CASES: empty strings, uppercase vs lower,  │
//! │  identical strings                               │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/strings.rs      │
//! └─────────────────────────────────────────────────┘
//!
//! String comparison utilities.
//!
//! Provides [`string_compare`] for case-sensitive lexicographic ordering,
//! matching the default comparison behavior of the JS SDK when
//! `Intl.Collator` is unavailable. Used by InstaQL for sorting results.

use std::cmp::Ordering;

/// Case-sensitive string comparison.
///
/// Uses simple byte-level lexicographic ordering, which matches Rust's
/// default `str::cmp`. This is consistent with the JS reference which
/// falls back to simple comparison when `Intl.Collator` is unavailable.
pub fn string_compare(a: &str, b: &str) -> Ordering {
    a.cmp(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_ordering() {
        assert_eq!(string_compare("apple", "banana"), Ordering::Less);
        assert_eq!(string_compare("banana", "apple"), Ordering::Greater);
        assert_eq!(string_compare("same", "same"), Ordering::Equal);
    }

    #[test]
    fn case_sensitive() {
        // Uppercase letters come before lowercase in ASCII/UTF-8.
        assert_eq!(string_compare("A", "a"), Ordering::Less);
        assert_eq!(string_compare("Z", "a"), Ordering::Less);
    }

    #[test]
    fn empty_strings() {
        assert_eq!(string_compare("", ""), Ordering::Equal);
        assert_eq!(string_compare("", "a"), Ordering::Less);
        assert_eq!(string_compare("a", ""), Ordering::Greater);
    }
}
