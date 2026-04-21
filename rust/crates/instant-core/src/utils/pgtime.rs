//! ┌─────────────────────────────────────────────────┐
//! │  PGTIME                                          │
//! │  Postgres timezone abbreviation lookup table     │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   "2025-06-05T17:00:00EST"                       │
//! │                         ^^^                      │
//! │           match_pg_timezone ──┐                   │
//! │                              ▼                   │
//! │              ABBREVS: [ ("EST", -18000),          │
//! │                         ("CET",   3600),          │
//! │                         ("UTC",      0),          │
//! │                         ... ~200 entries ]        │
//! │                              │                   │
//! │                              ▼                   │
//! │              offset_seconds: -18000               │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Postgres-style timestamps can end with a   │
//! │  timezone abbreviation instead of a numeric      │
//! │  offset. The dates module delegates tz lookup     │
//! │  here to keep the ~200-entry table separate      │
//! │  from parsing logic.                             │
//! │                                                  │
//! │  ALTERNATIVES: chrono-tz crate — too heavyweight  │
//! │  for a static abbreviation table already defined  │
//! │  in the JS SDK's pgtime.ts.                      │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  EDGE CASES: longest-match-first (CETDST before  │
//! │  CET), unknown abbreviations return None,        │
//! │  case-sensitive matching (all uppercase)          │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/pgtime.rs       │
//! └─────────────────────────────────────────────────┘
//!
//! Postgres timezone abbreviation table.
//!
//! Ported from InstantDB's `pgtime.ts`. Maps timezone abbreviation strings
//! (e.g. "EST", "CET") to their UTC offset in seconds. Used by the date
//! parser in [`super::dates`] to resolve timezone suffixes on timestamps.
//!
//! Key function: [`find_tz_offset`].

/// Timezone abbreviation table ported from InstantDB's pgtime.ts.
/// Maps uppercase timezone abbreviation strings to their UTC offset in seconds.

/// All known Postgres-style timezone abbreviations sorted by length descending
/// so that longest-match wins when scanning the end of a string.
static ABBREVS: &[(&str, i32)] = &[
    // 6 chars
    ("CETDST", 7200),
    ("EETDST", 10800),
    ("METDST", 7200),
    ("WETDST", 3600),
    // 5 chars
    ("ACSST", 37800),
    ("AESST", 39600),
    ("ALMST", 25200),
    ("AMST", 14400),
    ("ANAST", 43200),
    ("AWSST", 32400),
    ("CHADT", 49500),
    ("CHAST", 45900),
    ("EASST", -21600),
    ("IRKST", 28800),
    ("KRAST", 25200),
    ("MAGST", 39600),
    ("OMSST", 21600),
    ("PETST", 43200),
    ("VLAST", 36000),
    ("YAKST", 32400),
    ("YEKST", 21600),
    // 4 chars
    ("ACDT", 37800),
    ("ACST", 34200),
    ("ACWST", 31500),
    ("AEDT", 39600),
    ("AEST", 36000),
    ("AKDT", -28800),
    ("AKST", -32400),
    ("ALMT", 21600),
    ("ANAT", 43200),
    ("ARST", -10800),
    ("AZOT", -3600),
    ("AZST", 14400),
    ("BDST", 7200),
    ("BORT", 28800),
    ("BRST", -7200),
    ("CADT", 37800),
    ("CAST", 34200),
    ("CEST", 7200),
    ("CLST", -10800),
    ("CHUT", 36000),
    ("DAVT", 25200),
    ("DDUT", 36000),
    ("EEST", 10800),
    ("EGST", 0),
    ("EAST", -21600),
    ("FJST", 46800),
    ("FKST", -10800),
    ("FNST", -3600),
    ("GALT", -21600),
    ("GAMT", -32400),
    ("GEST", 14400),
    ("GILT", 43200),
    ("IRKT", 28800),
    ("JAYT", 32400),
    ("KGST", 21600),
    ("KOST", 39600),
    ("KRAT", 25200),
    ("LHDT", 37800),
    ("LHST", 37800),
    ("LIGT", 36000),
    ("LINT", 50400),
    ("MAGT", 39600),
    ("MART", -34200),
    ("MAWT", 18000),
    ("MEST", 7200),
    ("MESZ", 7200),
    ("MUST", 18000),
    ("NOVT", 25200),
    ("NZDT", 46800),
    ("NZST", 43200),
    ("OMST", 21600),
    ("PETT", 43200),
    ("PKST", 21600),
    ("PMDT", -7200),
    ("PMST", -10800),
    ("PONT", 39600),
    ("PYST", -10800),
    ("SADT", 37800),
    ("SAST", 7200),
    ("TAHT", -36000),
    ("TRUT", 36000),
    ("UYST", -7200),
    ("ULAT", 28800),
    ("UZST", 21600),
    ("VLAT", 36000),
    ("VOLT", 10800),
    ("WADT", 28800),
    ("WAKT", 43200),
    ("WAST", 25200),
    ("WGST", -7200),
    ("YAKT", 32400),
    ("YAPT", 36000),
    ("YEKT", 18000),
    ("ZULU", 0),
    ("AZOST", 0),
    ("ULAST", 32400),
    ("NOVST", 25200),
    // 3 chars
    ("ACT", -18000),
    ("ADT", -10800),
    ("AFT", 16200),
    ("AMT", -14400),
    ("ART", -10800),
    ("AST", -14400),
    ("AZT", 14400),
    ("BDT", 21600),
    ("BNT", 28800),
    ("BOT", -14400),
    ("BRA", -10800),
    ("BRT", -10800),
    ("BST", 3600),
    ("BTT", 21600),
    ("CCT", 28800),
    ("CDT", -18000),
    ("CET", 3600),
    ("CKT", -36000),
    ("CLT", -14400),
    ("COT", -18000),
    ("CST", -21600),
    ("CXT", 25200),
    ("EAT", 10800),
    ("EDT", -14400),
    ("EET", 7200),
    ("EGT", -3600),
    ("EST", -18000),
    ("FET", 10800),
    ("FJT", 43200),
    ("FKT", -10800),
    ("FNT", -7200),
    ("GET", 14400),
    ("GFT", -10800),
    ("GMT", 0),
    ("GYT", -14400),
    ("HKT", 28800),
    ("HST", -36000),
    ("ICT", 25200),
    ("IDT", 10800),
    ("IOT", 21600),
    ("IRT", 12600),
    ("IST", 7200),
    ("JST", 32400),
    ("KDT", 36000),
    ("KGT", 21600),
    ("KST", 32400),
    ("LKT", 19800),
    ("MDT", -21600),
    ("MET", 3600),
    ("MEZ", 3600),
    ("MHT", 43200),
    ("MMT", 23400),
    ("MPT", 36000),
    ("MSD", 14400),
    ("MSK", 10800),
    ("MST", -25200),
    ("MUT", 14400),
    ("MVT", 18000),
    ("MYT", 28800),
    ("NDT", -9000),
    ("NFT", -12600),
    ("NPT", 20700),
    ("NST", -12600),
    ("NUT", -39600),
    ("NZT", 43200),
    ("PDT", -25200),
    ("PET", -18000),
    ("PGT", 36000),
    ("PHT", 28800),
    ("PKT", 18000),
    ("PST", -28800),
    ("PWT", 32400),
    ("PYT", -14400),
    ("RET", 14400),
    ("SCT", 14400),
    ("SGT", 28800),
    ("TFT", 18000),
    ("TJT", 18000),
    ("TKT", 46800),
    ("TMT", 18000),
    ("TOT", 46800),
    ("TVT", 43200),
    ("UCT", 0),
    ("UTC", 0),
    ("UYT", -10800),
    ("UZT", 18000),
    ("VET", -14400),
    ("VUT", 39600),
    ("WAT", 3600),
    ("WDT", 32400),
    ("WET", 0),
    ("WFT", 43200),
    ("WGT", -10800),
    ("XJT", 21600),
    // 2 chars
    ("UT", 0),
    // NOTE: "AWST" must be listed explicitly (4 chars)
    ("AWST", 28800),
];

/// Look up a timezone abbreviation and return its UTC offset in seconds.
pub fn pg_timezone_offset(abbrev: &str) -> Option<i32> {
    // We do a linear scan -- the table is ~200 entries, which is fine.
    for &(name, offset) in ABBREVS {
        if name == abbrev {
            return Some(offset);
        }
    }
    None
}

/// Try to match a timezone abbreviation at the end of the string `s`.
/// Returns `(abbreviation, offset_seconds)` if found.
///
/// The function checks longest abbreviations first so that e.g. "CETDST"
/// is matched before "CET" or "DST".
pub fn match_pg_timezone(s: &str) -> Option<(&str, i32)> {
    // Try lengths from 6 down to 2 (the range of abbreviation lengths).
    let s_len = s.len();
    for try_len in (2..=6).rev() {
        if try_len > s_len {
            continue;
        }
        let candidate = &s[s_len - try_len..];
        // All abbreviations are uppercase ASCII.
        if !candidate.bytes().all(|b| b.is_ascii_uppercase()) {
            continue;
        }
        if let Some(offset) = pg_timezone_offset(candidate) {
            return Some((candidate, offset));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_abbreviations() {
        assert_eq!(pg_timezone_offset("EST"), Some(-18000));
        assert_eq!(pg_timezone_offset("PDT"), Some(-25200));
        assert_eq!(pg_timezone_offset("CET"), Some(3600));
        assert_eq!(pg_timezone_offset("CETDST"), Some(7200));
        assert_eq!(pg_timezone_offset("GMT"), Some(0));
        assert_eq!(pg_timezone_offset("UTC"), Some(0));
        assert_eq!(pg_timezone_offset("JST"), Some(32400));
    }

    #[test]
    fn unknown_abbreviation() {
        assert_eq!(pg_timezone_offset("FAKE"), None);
        assert_eq!(pg_timezone_offset(""), None);
    }

    #[test]
    fn match_at_end_of_string() {
        let (tz, offset) = match_pg_timezone("2025-06-05T17:00:00EST").unwrap();
        assert_eq!(tz, "EST");
        assert_eq!(offset, -18000);
    }

    #[test]
    fn match_longer_abbreviation_first() {
        let (tz, offset) = match_pg_timezone("2025-06-05T17:00:00CETDST").unwrap();
        assert_eq!(tz, "CETDST");
        assert_eq!(offset, 7200);
    }

    #[test]
    fn no_match() {
        assert!(match_pg_timezone("2025-06-05T17:00:00").is_none());
        assert!(match_pg_timezone("hello").is_none());
    }
}
