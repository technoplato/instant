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
