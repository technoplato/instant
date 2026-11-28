//! ┌─────────────────────────────────────────────────┐
//! │  DATES                                           │
//! │  Date string parsing and coercion to epoch ms    │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   input string                                   │
//! │       │                                          │
//! │       ▼                                          │
//! │   ┌──────────────────────────┐                   │
//! │   │   parser chain (13 fns)  │                   │
//! │   │                          │                   │
//! │   │  special ──► local_date  │                   │
//! │   │  us_datetime ──► dow     │                   │
//! │   │  gmt_offset ──► rfc1123  │                   │
//! │   │  pg_tz ──► iso_compact   │                   │
//! │   │  iso_incomplete ──► ...  │                   │
//! │   │  postgres ──► iso8601    │                   │
//! │   └────────────┬─────────────┘                   │
//! │                │                                 │
//! │                ▼                                 │
//! │          Ok(i64) — milliseconds since epoch       │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: InstantDB stores dates as epoch-ms. The    │
//! │  JS SDK accepts many string formats; this module │
//! │  replicates every parser from dates.ts so Rust   │
//! │  clients produce identical timestamps.           │
//! │                                                  │
//! │  ALTERNATIVES: chrono crate parsing — does not   │
//! │  cover US-format, Postgres-tz, or the exact      │
//! │  quirks the JS SDK accepts. Custom parsers are   │
//! │  needed for 1:1 compatibility.                   │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  + crates/instant-core/tests/utils_dates_test.rs │
//! │  EDGE CASES: large years (72026), single-digit   │
//! │  month/day, Postgres tz abbreviations, quoted    │
//! │  strings, US AM/PM format, epoch special value   │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/dates.rs        │
//! └─────────────────────────────────────────────────┘
//!
//! Date parsing and coercion utilities.
//!
//! Rust port of `dates.ts` from the InstantDB JS client SDK.
//! Parses a wide range of date string formats (ISO 8601, RFC 1123,
//! US datetime, Postgres timestamps, etc.) into milliseconds since
//! the Unix epoch.
//!
//! Key function: [`coerce_to_date_ms`].

use crate::utils::pgtime;

/// Parse a date-like value to milliseconds since Unix epoch.
/// Returns Err if the value cannot be parsed as a date.
///
/// Supports a wide range of formats ported from InstantDB's dates.ts:
/// - ISO 8601 (with and without timezone offsets)
/// - Local date formats: "2025-01-01", "04-17-2025" (US format)
/// - RFC 1123: "Sat, 05 Apr 2025 18:00:31 GMT"
/// - Day-of-week format: "Wed Jul 09 2025"
/// - US datetime: "8/4/2025, 11:02:31 PM"
/// - Postgres-style: "2025-01-15 20:53:08.200", with optional offsets
/// - Postgres timezone abbreviations: "2025-06-05T17:00:00EST"
/// - Special values: "epoch"
/// - Quoted/whitespace-padded strings
/// - Large years, compact offsets, single-digit months/days, short times
pub fn coerce_to_date_ms(input: &str) -> Result<i64, String> {
    // Strip leading/trailing whitespace
    let s = input.trim();

    // Strip leading/trailing quotes (JSON-style)
    let s = if (s.starts_with('"') && s.ends_with('"'))
        || (s.starts_with('\'') && s.ends_with('\''))
    {
        &s[1..s.len() - 1]
    } else {
        s
    };

    // Trim again after removing quotes
    let s = s.trim();

    if s.is_empty() {
        return Err(format!("Unable to parse `{}` as a date.", input));
    }

    // Try parsers in order (mirrors the JS dateParsers array).
    // Each parser returns Ok(ms) on success, Err on failure.
    let parsers: &[fn(&str) -> Option<i64>] = &[
        parse_special,
        parse_local_date,
        parse_us_datetime,
        parse_dow_mon_day_year,
        parse_gmt_offset_datetime,
        parse_rfc1123,
        parse_pg_timezone,
        parse_iso_compact_offset,
        parse_iso_incomplete_offset,
        parse_iso_single_digit,
        parse_postgres_datetime,
        parse_short_time,
        parse_iso8601,
    ];

    for parser in parsers {
        if let Some(ms) = parser(s) {
            return Ok(ms);
        }
    }

    Err(format!("Unable to parse `{}` as a date.", input))
}

// ---------------------------------------------------------------------------
// Special values
// ---------------------------------------------------------------------------

fn parse_special(s: &str) -> Option<i64> {
    match s {
        "epoch" => Some(0),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Local date: "2025-01-01", "04-17-2025", "2025.01.01", "72026-07-01"
// Regex: /^(\d+)[./-](\d+)[./-](\d+)$/
// ---------------------------------------------------------------------------

fn parse_local_date(s: &str) -> Option<i64> {
    // Must be digits separated by exactly two of '.', '/', or '-'.
    let parts: Vec<&str> = s.splitn(4, |c: char| c == '.' || c == '/' || c == '-').collect();
    if parts.len() != 3 {
        return None;
    }

    // All parts must be pure digits.
    if !parts.iter().all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit())) {
        return None;
    }

    // Must not contain T or space (would be datetime, not date)
    if s.contains('T') || s.contains(' ') {
        return None;
    }

    let p1: i64 = parts[0].parse().ok()?;
    let p2: i64 = parts[1].parse().ok()?;
    let p3: i64 = parts[2].parse().ok()?;

    if p1 <= 0 || p2 <= 0 || p3 <= 0 {
        return None;
    }

    let (year, month, day) = if p1 > 999 {
        // Year-first: "2025-01-01" or "72026-07-01"
        (p1, p2, p3)
    } else {
        // US format: MM-DD-YYYY (when first part <= 12)
        // p1 is month, p2 is day, p3 is year
        (p3, p1, p2)
    };

    if month < 1 || month > 12 || day < 1 || day > 31 {
        return None;
    }

    date_to_epoch_ms(year, month as u32, day as u32, 0, 0, 0, 0)
}

// ---------------------------------------------------------------------------
// US datetime: "8/4/2025, 11:02:31 PM"
// ---------------------------------------------------------------------------

fn parse_us_datetime(s: &str) -> Option<i64> {
    // Split on ", "
    let comma_pos = s.find(", ")?;
    let date_part = &s[..comma_pos];
    let time_part = &s[comma_pos + 2..];

    // Date: M/d/yyyy
    let date_parts: Vec<&str> = date_part.split('/').collect();
    if date_parts.len() != 3 {
        return None;
    }
    let month: u32 = date_parts[0].parse().ok()?;
    let day: u32 = date_parts[1].parse().ok()?;
    let year: i64 = date_parts[2].parse().ok()?;

    // Time: h:mm:ss AM/PM
    let space_pos = time_part.rfind(' ')?;
    let time_str = &time_part[..space_pos];
    let ampm = &time_part[space_pos + 1..];

    let time_parts: Vec<&str> = time_str.split(':').collect();
    if time_parts.len() < 2 || time_parts.len() > 3 {
        return None;
    }
    let mut hours: u32 = time_parts[0].parse().ok()?;
    let minutes: u32 = time_parts[1].parse().ok()?;
    let seconds: u32 = if time_parts.len() == 3 {
        time_parts[2].parse().ok()?
    } else {
        0
    };

    match ampm {
        "PM" => {
            if hours != 12 {
                hours += 12;
            }
        }
        "AM" => {
            if hours == 12 {
                hours = 0;
            }
        }
        _ => return None,
    }

    date_to_epoch_ms(year, month, day, hours, minutes, seconds, 0)
}

// ---------------------------------------------------------------------------
// Day-of-week Mon Day Year: "Wed Jul 09 2025"
// Regex: /^(\w{3}) (\w{3}) (\d{2}) (\d{4})$/
// ---------------------------------------------------------------------------

fn parse_dow_mon_day_year(s: &str) -> Option<i64> {
    let parts: Vec<&str> = s.split_whitespace().collect();
    if parts.len() != 4 {
        return None;
    }
    let dow = parts[0];
    let mon_str = parts[1];
    let day_str = parts[2];
    let year_str = parts[3];

    // day-of-week must be 3 letters
    if dow.len() != 3 || !dow.chars().all(|c| c.is_ascii_alphabetic()) {
        return None;
    }
    if mon_str.len() != 3 || !mon_str.chars().all(|c| c.is_ascii_alphabetic()) {
        return None;
    }
    if day_str.len() != 2 || !day_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if year_str.len() != 4 || !year_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    let month = parse_month_name(mon_str)?;
    let day: u32 = day_str.parse().ok()?;
    let year: i64 = year_str.parse().ok()?;

    date_to_epoch_ms(year, month, day, 0, 0, 0, 0)
}

// ---------------------------------------------------------------------------
// GMT offset datetime: "Mon Feb 24 2025 22:37:27 GMT+0000"
// ---------------------------------------------------------------------------

fn parse_gmt_offset_datetime(s: &str) -> Option<i64> {
    // Pattern: DOW MON DD YYYY HH:MM:SS GMT[+-]NNNN
    let gmt_idx = s.find("GMT")?;

    // Must have "GMT" followed by +/- and 4 digits.
    let after_gmt = &s[gmt_idx + 3..];
    if after_gmt.len() < 5 {
        return None;
    }
    let sign_char = after_gmt.as_bytes()[0];
    if sign_char != b'+' && sign_char != b'-' {
        return None;
    }
    let offset_digits = &after_gmt[1..5];
    if !offset_digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let offset_hours: i64 = offset_digits[0..2].parse().ok()?;
    let offset_mins: i64 = offset_digits[2..4].parse().ok()?;
    let offset_secs = (offset_hours * 3600 + offset_mins * 60)
        * if sign_char == b'-' { -1 } else { 1 };

    // Parse the date/time part before GMT
    let before_gmt = s[..gmt_idx].trim();
    // "Mon Feb 24 2025 22:37:27"
    let parts: Vec<&str> = before_gmt.split_whitespace().collect();
    if parts.len() != 5 {
        return None;
    }
    let mon_str = parts[1];
    let day: u32 = parts[2].parse().ok()?;
    let year: i64 = parts[3].parse().ok()?;
    let time_str = parts[4];

    let month = parse_month_name(mon_str)?;

    let time_parts: Vec<&str> = time_str.split(':').collect();
    if time_parts.len() != 3 {
        return None;
    }
    let hour: u32 = time_parts[0].parse().ok()?;
    let min: u32 = time_parts[1].parse().ok()?;
    let sec: u32 = time_parts[2].parse().ok()?;

    let base_ms = date_to_epoch_ms(year, month, day, hour, min, sec, 0)?;
    Some(base_ms - offset_secs * 1000)
}

// ---------------------------------------------------------------------------
// RFC 1123: "Sat, 05 Apr 2025 18:00:31 GMT"
// ---------------------------------------------------------------------------

fn parse_rfc1123(s: &str) -> Option<i64> {
    // Pattern: "DDD, DD MMM YYYY HH:MM:SS TZ"
    if !s.contains(',') {
        return None;
    }
    let after_comma = s.splitn(2, ", ").nth(1)?;
    let parts: Vec<&str> = after_comma.split_whitespace().collect();
    if parts.len() != 5 {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month = parse_month_name(parts[1])?;
    let year: i64 = parts[2].parse().ok()?;
    let time_str = parts[3];
    let tz = parts[4];

    let time_parts: Vec<&str> = time_str.split(':').collect();
    if time_parts.len() != 3 {
        return None;
    }
    let hour: u32 = time_parts[0].parse().ok()?;
    let min: u32 = time_parts[1].parse().ok()?;
    let sec: u32 = time_parts[2].parse().ok()?;

    let base_ms = date_to_epoch_ms(year, month, day, hour, min, sec, 0)?;

    // Apply timezone offset
    if tz == "GMT" || tz == "UTC" || tz == "Z" {
        Some(base_ms)
    } else if let Some(offset) = pgtime::pg_timezone_offset(tz) {
        Some(base_ms - (offset as i64) * 1000)
    } else {
        // Unknown TZ, treat as UTC
        Some(base_ms)
    }
}

// ---------------------------------------------------------------------------
// Postgres timezone abbreviation: "2025-06-05T17:00:00EST"
// ---------------------------------------------------------------------------

fn parse_pg_timezone(s: &str) -> Option<i64> {
    let (tz, offset_secs) = pgtime::match_pg_timezone(s)?;

    // Remove the timezone abbreviation from the end
    let base_str = &s[..s.len() - tz.len()];

    // Parse the remaining datetime as UTC
    let base_ms = parse_iso8601_as_utc(base_str)?;

    // Subtract offset to convert from local to UTC
    Some(base_ms - (offset_secs as i64) * 1000)
}

// ---------------------------------------------------------------------------
// ISO 8601 compact offset: "2025-03-01T16:08:53+0000", "2025-06-12T10:56:31.924+0530"
// The offset has no colon: +HHMM or -HHMM
// ---------------------------------------------------------------------------

fn parse_iso_compact_offset(s: &str) -> Option<i64> {
    // Must contain T and a +/- near the end with exactly 4 digits after it
    if !s.contains('T') {
        return None;
    }

    let len = s.len();
    if len < 5 {
        return None;
    }

    // Check for +NNNN or -NNNN at the very end
    let sign_pos = len - 5;
    let sign_byte = s.as_bytes()[sign_pos];
    if sign_byte != b'+' && sign_byte != b'-' {
        return None;
    }
    let offset_str = &s[sign_pos + 1..];
    if offset_str.len() != 4 || !offset_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    // Make sure sign_pos is after 'T' (not a date separator)
    let t_pos = s.find('T')?;
    if sign_pos <= t_pos {
        return None;
    }

    let offset_hours: i64 = offset_str[0..2].parse().ok()?;
    let offset_mins: i64 = offset_str[2..4].parse().ok()?;
    let offset_secs = (offset_hours * 3600 + offset_mins * 60)
        * if sign_byte == b'-' { -1 } else { 1 };

    let base_str = &s[..sign_pos];
    let base_ms = parse_iso8601_as_utc(base_str)?;
    Some(base_ms - offset_secs * 1000)
}

// ---------------------------------------------------------------------------
// ISO 8601 incomplete offset: "2025-01-02T00:00:00-08" (missing :MM)
// ---------------------------------------------------------------------------

fn parse_iso_incomplete_offset(s: &str) -> Option<i64> {
    if !s.contains('T') {
        return None;
    }

    // Check for [+-]\d{2}$ at end (exactly 2 digits after +/-)
    let len = s.len();
    if len < 3 {
        return None;
    }

    let sign_pos = len - 3;
    let sign_byte = s.as_bytes()[sign_pos];
    if sign_byte != b'+' && sign_byte != b'-' {
        return None;
    }
    let hour_digits = &s[sign_pos + 1..];
    if hour_digits.len() != 2 || !hour_digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    // Make sure the sign is in the time portion (after T)
    let t_pos = s.find('T')?;
    if sign_pos <= t_pos {
        return None;
    }

    let offset_hours: i64 = hour_digits.parse().ok()?;
    let offset_secs = offset_hours * 3600 * if sign_byte == b'-' { -1 } else { 1 };

    let base_str = &s[..sign_pos];
    let base_ms = parse_iso8601_as_utc(base_str)?;
    Some(base_ms - offset_secs * 1000)
}

// ---------------------------------------------------------------------------
// ISO single-digit month/day: "2025-1-2T00:00:00.000Z" or "2025-1-2 00:00:00"
// ---------------------------------------------------------------------------

fn parse_iso_single_digit(s: &str) -> Option<i64> {
    // Pattern: YYYY-M-D[T ]rest
    // Look for YYYY- then 1 or 2 digit month, -, 1 or 2 digit day, then T or space
    let bytes = s.as_bytes();
    if bytes.len() < 8 {
        return None;
    }

    // Find the year (digits up to first -)
    let first_dash = s.find('-')?;
    if first_dash < 1 {
        return None;
    }
    let year_str = &s[..first_dash];
    if !year_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    // After year-dash, find month (1-2 digits), then dash, then day (1-2 digits), then separator
    let after_year = &s[first_dash + 1..];
    let second_dash = after_year.find('-')?;
    if second_dash < 1 || second_dash > 2 {
        return None;
    }
    let month_str = &after_year[..second_dash];

    let after_month = &after_year[second_dash + 1..];
    // Find separator (T or space)
    let sep_pos = after_month.find(|c: char| c == 'T' || c == ' ')?;
    if sep_pos < 1 || sep_pos > 2 {
        return None;
    }
    let day_str = &after_month[..sep_pos];

    // Check if this is truly a single-digit situation (otherwise normal ISO parsers handle it)
    let month_val: u32 = month_str.parse().ok()?;
    let day_val: u32 = day_str.parse().ok()?;

    if month_str.len() == 2 && day_str.len() == 2 {
        // Both are already 2 digits -- let other parsers handle it
        return None;
    }

    // Re-format as a proper ISO string
    let rest = &after_month[sep_pos + 1..];
    let normalized = format!(
        "{}-{:02}-{:02}T{}",
        year_str, month_val, day_val, rest
    );

    parse_iso8601(&normalized)
}

// ---------------------------------------------------------------------------
// Postgres datetime: "2025-01-15 20:53:08.200", "2024-12-30 20:19:41.892865+00"
// Space-separated date and time, optional fractional seconds, optional offset
// ---------------------------------------------------------------------------

fn parse_postgres_datetime(s: &str) -> Option<i64> {
    // Must contain a space but NOT a comma (comma means US datetime), NOT a day-of-week
    if !s.contains(' ') || s.contains(',') {
        return None;
    }
    // If it looks like "Mon Feb 24..." style, skip.
    if s.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return None;
    }

    // Split on space
    let space_pos = s.find(' ')?;
    let date_part = &s[..space_pos];
    let time_part = &s[space_pos + 1..];

    // Date part: YYYY-MM-DD (with possibly single-digit month/day)
    let date_parts: Vec<&str> = date_part.split('-').collect();
    if date_parts.len() != 3 {
        return None;
    }
    let year: i64 = date_parts[0].parse().ok()?;
    let month: u32 = date_parts[1].parse().ok()?;
    let day: u32 = date_parts[2].parse().ok()?;

    if month < 1 || month > 12 || day < 1 || day > 31 {
        return None;
    }

    // Time part: HH:MM[:SS[.fractional]][+/-offset]
    // Separate timezone offset from time
    let (time_no_tz, tz_offset_secs) = extract_offset_from_time(time_part);

    // Parse time
    let time_colon_parts: Vec<&str> = time_no_tz.split(':').collect();
    if time_colon_parts.len() < 2 || time_colon_parts.len() > 3 {
        return None;
    }
    let hour: u32 = time_colon_parts[0].parse().ok()?;
    let min: u32 = time_colon_parts[1].parse().ok()?;

    let (sec, millis) = if time_colon_parts.len() == 3 {
        parse_seconds_and_frac(time_colon_parts[2])?
    } else {
        (0, 0)
    };

    let base_ms = date_to_epoch_ms(year, month, day, hour, min, sec, millis)?;
    Some(base_ms - tz_offset_secs * 1000)
}

// ---------------------------------------------------------------------------
// Short time: "2025-12-31 21:11" (date + HH:MM, no seconds)
// Already handled by parse_postgres_datetime.
// ---------------------------------------------------------------------------

fn parse_short_time(s: &str) -> Option<i64> {
    // This is a fallthrough that parse_postgres_datetime should handle,
    // but keep as explicit parser for clarity.
    // Pattern: "YYYY-MM-DD HH:MM" (exactly 16 chars or so)
    if !s.contains(' ') || s.contains('T') || s.contains(',') {
        return None;
    }
    if s.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return None;
    }
    // Delegate to parse_postgres_datetime which handles HH:MM without seconds
    parse_postgres_datetime(s)
}

// ---------------------------------------------------------------------------
// Standard ISO 8601 with offset or Z: "2025-01-01T00:00:00Z"
// ---------------------------------------------------------------------------

fn parse_iso8601(s: &str) -> Option<i64> {
    // Must contain 'T' to be ISO 8601 datetime
    if !s.contains('T') {
        return None;
    }

    let t_pos = s.find('T').unwrap();
    let date_part = &s[..t_pos];
    let time_and_tz = &s[t_pos + 1..];

    // Parse date
    let date_parts: Vec<&str> = date_part.split('-').collect();
    if date_parts.len() != 3 {
        return None;
    }
    let year: i64 = date_parts[0].parse().ok()?;
    let month: u32 = date_parts[1].parse().ok()?;
    let day: u32 = date_parts[2].parse().ok()?;

    if month < 1 || month > 12 || day < 1 || day > 31 {
        return None;
    }

    // Check for Z suffix
    if time_and_tz.ends_with('Z') {
        let time_str = &time_and_tz[..time_and_tz.len() - 1];
        let (hour, min, sec, millis) = parse_time_str(time_str)?;
        return date_to_epoch_ms(year, month, day, hour, min, sec, millis);
    }

    // Check for +HH:MM or -HH:MM offset
    if let Some(offset_info) = find_colon_offset(time_and_tz) {
        let (time_str, offset_secs) = offset_info;
        let (hour, min, sec, millis) = parse_time_str(time_str)?;
        let base_ms = date_to_epoch_ms(year, month, day, hour, min, sec, millis)?;
        return Some(base_ms - offset_secs * 1000);
    }

    // No timezone info: treat as UTC (matches JS localDateTimeStrToInstant behavior)
    let (hour, min, sec, millis) = parse_time_str(time_and_tz)?;
    date_to_epoch_ms(year, month, day, hour, min, sec, millis)
}

// ---------------------------------------------------------------------------
// Helper: parse a datetime string (without timezone) as UTC milliseconds.
// Handles both "YYYY-MM-DDTHH:MM:SS.fff" and "YYYY-MM-DDTHH:MM:SS".
// ---------------------------------------------------------------------------

fn parse_iso8601_as_utc(s: &str) -> Option<i64> {
    // May or may not have T separator
    let (date_part, time_str) = if let Some(t_pos) = s.find('T') {
        (&s[..t_pos], &s[t_pos + 1..])
    } else if let Some(sp_pos) = s.find(' ') {
        (&s[..sp_pos], &s[sp_pos + 1..])
    } else {
        // Date-only
        return parse_local_date(s);
    };

    let date_parts: Vec<&str> = date_part.split('-').collect();
    if date_parts.len() != 3 {
        return None;
    }
    let year: i64 = date_parts[0].parse().ok()?;
    let month: u32 = date_parts[1].parse().ok()?;
    let day: u32 = date_parts[2].parse().ok()?;

    // Strip trailing Z if present
    let time_str = time_str.strip_suffix('Z').unwrap_or(time_str);

    let (hour, min, sec, millis) = parse_time_str(time_str)?;
    date_to_epoch_ms(year, month, day, hour, min, sec, millis)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse_month_name(s: &str) -> Option<u32> {
    match s.to_ascii_lowercase().as_str() {
        "jan" => Some(1),
        "feb" => Some(2),
        "mar" => Some(3),
        "apr" => Some(4),
        "may" => Some(5),
        "jun" => Some(6),
        "jul" => Some(7),
        "aug" => Some(8),
        "sep" => Some(9),
        "oct" => Some(10),
        "nov" => Some(11),
        "dec" => Some(12),
        _ => None,
    }
}

/// Parse "HH:MM:SS.fff" or "HH:MM:SS" or "HH:MM" -> (hour, min, sec, millis)
fn parse_time_str(s: &str) -> Option<(u32, u32, u32, u32)> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() < 2 || parts.len() > 3 {
        return None;
    }
    let hour: u32 = parts[0].parse().ok()?;
    let min: u32 = parts[1].parse().ok()?;
    if parts.len() == 2 {
        return Some((hour, min, 0, 0));
    }
    let (sec, millis) = parse_seconds_and_frac(parts[2])?;
    Some((hour, min, sec, millis))
}

/// Parse "SS" or "SS.fff..." -> (seconds, milliseconds)
fn parse_seconds_and_frac(s: &str) -> Option<(u32, u32)> {
    if let Some(dot_pos) = s.find('.') {
        let sec: u32 = s[..dot_pos].parse().ok()?;
        let frac_str = &s[dot_pos + 1..];
        // Take up to 3 digits for milliseconds, pad with zeros if shorter.
        let millis_str = if frac_str.len() >= 3 {
            &frac_str[..3]
        } else {
            frac_str
        };
        let millis: u32 = millis_str.parse().ok()?;
        // If fewer than 3 digits, scale up: e.g. "2" -> 200, "20" -> 200
        let millis = millis * 10u32.pow(3 - millis_str.len() as u32);
        Some((sec, millis))
    } else {
        let sec: u32 = s.parse().ok()?;
        Some((sec, 0))
    }
}

/// Extract timezone offset from end of a time string.
/// Returns (time_without_offset, offset_in_seconds).
///
/// Handles "+00", "+0530", "+05:30", "-08", etc.
fn extract_offset_from_time(time_part: &str) -> (&str, i64) {
    // Search from right for + or - that indicates timezone offset.
    // The offset is always at the end. We look for the last +/- that is
    // followed only by digits and optionally a colon.
    // Be careful: fractional seconds also have digits, so check carefully.

    // Try +HH:MM / -HH:MM pattern first
    if let Some(info) = find_colon_offset(time_part) {
        return info;
    }

    // Try +HHMM or +HH patterns
    for sign_idx in (0..time_part.len()).rev() {
        let ch = time_part.as_bytes()[sign_idx];
        if ch == b'+' || ch == b'-' {
            let after_sign = &time_part[sign_idx + 1..];
            if after_sign.len() == 2 && after_sign.chars().all(|c| c.is_ascii_digit()) {
                // +HH
                let hours: i64 = after_sign.parse().unwrap_or(0);
                let offset = hours * 3600 * if ch == b'-' { -1 } else { 1 };
                return (&time_part[..sign_idx], offset);
            }
            if after_sign.len() == 4 && after_sign.chars().all(|c| c.is_ascii_digit()) {
                // +HHMM
                let hours: i64 = after_sign[..2].parse().unwrap_or(0);
                let mins: i64 = after_sign[2..].parse().unwrap_or(0);
                let offset = (hours * 3600 + mins * 60) * if ch == b'-' { -1 } else { 1 };
                return (&time_part[..sign_idx], offset);
            }
        }
    }

    (time_part, 0)
}

/// Find +HH:MM or -HH:MM offset at the end of a time string.
/// Returns (time_str_before_offset, offset_in_seconds).
fn find_colon_offset(s: &str) -> Option<(&str, i64)> {
    // Looking for pattern [+-]DD:DD at end
    let len = s.len();
    if len < 6 {
        return None;
    }
    let candidate = &s[len - 6..];
    let sign = candidate.as_bytes()[0];
    if sign != b'+' && sign != b'-' {
        return None;
    }
    if candidate.as_bytes()[3] != b':' {
        return None;
    }
    let h_str = &candidate[1..3];
    let m_str = &candidate[4..6];
    if !h_str.chars().all(|c| c.is_ascii_digit()) || !m_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let hours: i64 = h_str.parse().ok()?;
    let mins: i64 = m_str.parse().ok()?;
    let offset = (hours * 3600 + mins * 60) * if sign == b'-' { -1 } else { 1 };
    Some((&s[..len - 6], offset))
}

/// Convert date/time components to milliseconds since Unix epoch (UTC).
///
/// Handles years outside the 1970-2099 range, including large years and
/// years before the epoch.
fn date_to_epoch_ms(
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    min: u32,
    sec: u32,
    millis: u32,
) -> Option<i64> {
    // Validate ranges
    if month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || min > 59 || sec > 60 {
        return None;
    }

    // Use a direct calendar calculation (proleptic Gregorian).
    // Algorithm adapted from Howard Hinnant's date algorithms.

    let y = if month <= 2 { year - 1 } else { year };
    let m = if month <= 2 { month as i64 + 9 } else { month as i64 - 3 };
    let d = day as i64;

    // Days since epoch (civil days from 1970-01-01)
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64; // year of era [0, 399]
    let doy = (153 * m as u64 + 2) / 5 + d as u64 - 1; // day of year [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // day of era [0, 146096]
    let days = era as i64 * 146097 + doe as i64 - 719468; // days from epoch

    let total_ms = days * 86_400_000
        + hour as i64 * 3_600_000
        + min as i64 * 60_000
        + sec as i64 * 1_000
        + millis as i64;

    Some(total_ms)
}

/// Helper: format millis as ISO 8601 UTC string for testing.
#[cfg(test)]
fn ms_to_iso_utc(ms: i64) -> String {
    // Reverse of date_to_epoch_ms: convert ms back to date/time components.
    let total_ms = ms;
    let millis_of_day = ((total_ms % 86_400_000) + 86_400_000) % 86_400_000;
    let mut days = (total_ms - millis_of_day) / 86_400_000;

    let hour = millis_of_day / 3_600_000;
    let min = (millis_of_day % 3_600_000) / 60_000;
    let sec = (millis_of_day % 60_000) / 1_000;
    let milli = millis_of_day % 1_000;

    // Convert days since epoch to y/m/d using Hinnant's algorithm (reverse).
    days += 719468;
    let era = if days >= 0 { days } else { days - 146096 } / 146097;
    let doe = (days - era * 146097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = if m <= 2 { y + 1 } else { y };

    if y > 9999 {
        format!(
            "+{:06}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            y, m, d, hour, min, sec, milli
        )
    } else {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            y, m, d, hour, min, sec, milli
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to test coerce_to_date_ms and format the result as ISO UTC.
    fn assert_parses_to(input: &str, expected_iso: &str) {
        match coerce_to_date_ms(input) {
            Ok(ms) => {
                let actual = ms_to_iso_utc(ms);
                assert_eq!(
                    actual, expected_iso,
                    "Input: {:?}\n  Expected: {}\n  Actual:   {}",
                    input, expected_iso, actual
                );
            }
            Err(e) => panic!("Failed to parse {:?}: {}", input, e),
        }
    }

    #[test]
    fn iso8601_utc() {
        assert_parses_to("2025-01-01T00:00:00Z", "2025-01-01T00:00:00.000Z");
    }

    #[test]
    fn local_date() {
        assert_parses_to("2025-01-01", "2025-01-01T00:00:00.000Z");
    }

    #[test]
    fn incomplete_offset() {
        assert_parses_to("2025-01-02T00:00:00-08", "2025-01-02T08:00:00.000Z");
    }

    #[test]
    fn single_digit_month_day() {
        assert_parses_to("2025-11-2T00:00:00.000Z", "2025-11-02T00:00:00.000Z");
        assert_parses_to("2025-1-2T00:00:00.000Z", "2025-01-02T00:00:00.000Z");
        assert_parses_to("2025-9-29T23:59:59.999Z", "2025-09-29T23:59:59.999Z");
        assert_parses_to("2025-1-2 00:00:00", "2025-01-02T00:00:00.000Z");
    }

    #[test]
    fn quoted_string() {
        assert_parses_to("\"2025-01-02T00:00:00-08\"", "2025-01-02T08:00:00.000Z");
        assert_parses_to("\"2025-01-15 20:53:08\"", "2025-01-15T20:53:08.000Z");
    }

    #[test]
    fn postgres_datetime() {
        assert_parses_to("2025-01-15 20:53:08.200", "2025-01-15T20:53:08.200Z");
        assert_parses_to("2025-01-15 20:53:08.892865", "2025-01-15T20:53:08.892Z");
    }

    #[test]
    fn dow_mon_day_year() {
        assert_parses_to("Wed Jul 09 2025", "2025-07-09T00:00:00.000Z");
    }

    #[test]
    fn us_datetime() {
        assert_parses_to("8/4/2025, 11:02:31 PM", "2025-08-04T23:02:31.000Z");
    }

    #[test]
    fn postgres_offset() {
        assert_parses_to(
            "2024-12-30 20:19:41.892865+00",
            "2024-12-30T20:19:41.892Z",
        );
        assert_parses_to("2024-05-29 01:51:06.11848+00", "2024-05-29T01:51:06.118Z");
    }

    #[test]
    fn epoch() {
        assert_parses_to("epoch", "1970-01-01T00:00:00.000Z");
    }

    #[test]
    fn rfc1123() {
        assert_parses_to(
            "Sat, 05 Apr 2025 18:00:31 GMT",
            "2025-04-05T18:00:31.000Z",
        );
    }

    #[test]
    fn gmt_offset() {
        assert_parses_to(
            "Mon Feb 24 2025 22:37:27 GMT+0000",
            "2025-02-24T22:37:27.000Z",
        );
    }

    #[test]
    fn whitespace_padded() {
        assert_parses_to("\t2025-03-02T16:08:53Z", "2025-03-02T16:08:53.000Z");
    }

    #[test]
    fn compact_offset() {
        assert_parses_to("2025-03-01T16:08:53+0000", "2025-03-01T16:08:53.000Z");
        assert_parses_to("2025-06-12T10:56:31.924+0530", "2025-06-12T05:26:31.924Z");
    }

    #[test]
    fn short_time() {
        assert_parses_to("2025-12-31 21:11", "2025-12-31T21:11:00.000Z");
    }

    #[test]
    fn us_date_format() {
        assert_parses_to("04-17-2025", "2025-04-17T00:00:00.000Z");
    }

    #[test]
    fn large_year() {
        assert_parses_to("72026-07-01", "+072026-07-01T00:00:00.000Z");
    }

    #[test]
    fn pg_timezone_est() {
        assert_parses_to("2025-06-05T17:00:00EST", "2025-06-05T22:00:00.000Z");
    }

    #[test]
    fn pg_timezone_pdt() {
        assert_parses_to("2025-06-05T17:00:00PDT", "2025-06-06T00:00:00.000Z");
    }

    #[test]
    fn pg_timezone_cetdst() {
        assert_parses_to("2025-06-05T17:00:00CETDST", "2025-06-05T15:00:00.000Z");
    }

    #[test]
    fn pg_timezone_cet() {
        assert_parses_to("2025-06-05T17:00:00CET", "2025-06-05T16:00:00.000Z");
    }

    #[test]
    fn invalid_dates() {
        assert!(coerce_to_date_ms("2025-01-0").is_err());
        assert!(coerce_to_date_ms("\"2025-01-0\"").is_err());
    }

    #[test]
    fn date_to_epoch_ms_known_values() {
        // 1970-01-01T00:00:00.000Z = 0
        assert_eq!(date_to_epoch_ms(1970, 1, 1, 0, 0, 0, 0), Some(0));
        // 2000-01-01T00:00:00.000Z = 946684800000
        assert_eq!(date_to_epoch_ms(2000, 1, 1, 0, 0, 0, 0), Some(946684800000));
    }
}
