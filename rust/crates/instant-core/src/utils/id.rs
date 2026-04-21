//! ┌─────────────────────────────────────────────────┐
//! │  ID                                              │
//! │  UUID v4 generation and comparison               │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   uuid_v4() → "a1b2c3d4-e5f6-4a7b-8c9d-..."     │
//! │                         ^                        │
//! │               version ──┘  ← always 4            │
//! │                                                  │
//! │   Format: 8-4-4-4-12 hex chars                   │
//! │   Variant: RFC 4122 (bits 10xx)                  │
//! │   Entropy: getrandom (OS CSPRNG)                 │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Entity IDs in InstantDB are UUID v4        │
//! │  strings. The JS SDK uses crypto.randomUUID();   │
//! │  this module provides the Rust equivalent with   │
//! │  byte-level comparison for deterministic sort.   │
//! │                                                  │
//! │  ALTERNATIVES: uuid crate — adds a dependency    │
//! │  for something that is ~10 lines of code.        │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  EDGE CASES: version nibble = 4, variant nibble  │
//! │  in {8,9,a,b}, all lowercase hex, uniqueness     │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/id.rs           │
//! └─────────────────────────────────────────────────┘
//!
//! UUID generation and comparison utilities.
//!
//! Provides [`uuid_v4`] for generating random UUID v4 strings and
//! [`uuid_compare`] for deterministic byte-level UUID ordering.
//! Used throughout the SDK for entity id generation.

use std::cmp::Ordering;

/// Generate a UUID v4 (random) string.
///
/// Format: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
/// where x is a random hex digit and y is one of {8, 9, a, b}.
pub fn uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    getrandom::getrandom(&mut bytes).expect("getrandom failed");

    // Set version: high nibble of byte 6 = 0x4
    bytes[6] = (bytes[6] & 0x0F) | 0x40;

    // Set variant: high bits of byte 8 = 0b10xx_xxxx
    bytes[8] = (bytes[8] & 0x3F) | 0x80;

    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    )
}

/// Compare two UUID strings byte-by-byte for deterministic ordering.
pub fn uuid_compare(a: &str, b: &str) -> Ordering {
    a.as_bytes().cmp(b.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_v4_format() {
        let id = uuid_v4();
        assert_eq!(id.len(), 36);
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(parts.len(), 5);
        assert_eq!(parts[0].len(), 8);
        assert_eq!(parts[1].len(), 4);
        assert_eq!(parts[2].len(), 4);
        assert_eq!(parts[3].len(), 4);
        assert_eq!(parts[4].len(), 12);

        // Version nibble must be '4'
        assert_eq!(&parts[2][0..1], "4");

        // Variant nibble must be one of 8, 9, a, b
        let variant_char = parts[3].chars().next().unwrap();
        assert!(
            "89ab".contains(variant_char),
            "variant nibble was '{}', expected 8/9/a/b",
            variant_char
        );

        // All chars must be lowercase hex or '-'
        for ch in id.chars() {
            assert!(
                ch == '-' || ch.is_ascii_hexdigit(),
                "unexpected char: '{}'",
                ch
            );
            if ch.is_ascii_alphabetic() {
                assert!(ch.is_ascii_lowercase(), "uppercase hex in UUID");
            }
        }
    }

    #[test]
    fn uuid_v4_uniqueness() {
        let a = uuid_v4();
        let b = uuid_v4();
        assert_ne!(a, b);
    }

    #[test]
    fn uuid_compare_basic() {
        assert_eq!(uuid_compare("aaa", "aab"), Ordering::Less);
        assert_eq!(uuid_compare("abc", "abc"), Ordering::Equal);
        assert_eq!(uuid_compare("b", "a"), Ordering::Greater);
    }
}
