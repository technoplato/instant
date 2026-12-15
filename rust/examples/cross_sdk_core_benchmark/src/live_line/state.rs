//! The state hash every client must reach (see the fixture's README, "The
//! state hash"). It is written by hand, not with a JSON encoder, so the bytes
//! are the same in every language.

use super::fixture::sha256_hex;
use serde_json::Value;

/// Canonical JSON: keys in byte order, integers only, and in a string only
/// `"` and `\` escaped.
pub fn canonical(value: &Value, out: &mut String) -> Result<(), String> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.push_str(&i.to_string());
            } else if let Some(u) = n.as_u64() {
                out.push_str(&u.to_string());
            } else {
                // A client that keeps numbers as doubles still holds an integer.
                let f = n.as_f64().unwrap_or(f64::NAN);
                if f.fract() != 0.0 || f.abs() > 9_007_199_254_740_992.0 {
                    return Err(format!("not an integer: {n}"));
                }
                out.push_str(&(f as i64).to_string());
            }
        }
        Value::String(s) => canonical_string(s, out)?,
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            out.push('{');
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_string(key, out)?;
                out.push(':');
                canonical(&map[*key], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn canonical_string(s: &str, out: &mut String) -> Result<(), String> {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => return Err("control character in a string".to_string()),
            c => out.push(c),
        }
    }
    out.push('"');
    Ok(())
}

pub fn canonical_sha256(value: &Value) -> Result<String, String> {
    let mut out = String::new();
    canonical(value, &mut out)?;
    Ok(sha256_hex(out.as_bytes()))
}

#[derive(Debug, Clone, PartialEq)]
pub struct StateHashes {
    /// Every row, by id.
    pub state: String,
    /// The newest `window` rows, by position.
    pub window: String,
    /// The ids in the order the client returned the rows.
    pub order: String,
    pub rows: usize,
}

/// A row as the hash reads it: the fixture's fields only, so a client's own
/// bookkeeping fields change nothing, and a missing field changes the hash.
fn row_line(row: &Value, fields: &[String]) -> Result<String, String> {
    let object = row.as_object().ok_or("a result row is not an object")?;
    let mut kept = serde_json::Map::new();
    for field in fields {
        if let Some(value) = object.get(field) {
            kept.insert(field.clone(), value.clone());
        }
    }
    let mut line = String::new();
    canonical(&Value::Object(kept), &mut line)?;
    line.push('\n');
    Ok(line)
}

pub fn state_hashes(rows: &[Value], fields: &[String], window: usize) -> Result<StateHashes, String> {
    let id = |row: &Value| row.get("id").and_then(Value::as_str).unwrap_or("").to_string();
    let position = |row: &Value| row.get("position").and_then(Value::as_f64).unwrap_or(f64::MIN);

    let mut by_id: Vec<&Value> = rows.iter().collect();
    by_id.sort_by_key(|row| id(row));
    let mut state = String::new();
    for row in &by_id {
        state.push_str(&row_line(row, fields)?);
    }

    let mut by_position: Vec<&Value> = rows.iter().collect();
    by_position.sort_by(|a, b| position(a).total_cmp(&position(b)));
    let mut newest = String::new();
    for row in by_position.iter().skip(by_position.len().saturating_sub(window)) {
        newest.push_str(&row_line(row, fields)?);
    }

    let mut order = String::new();
    for row in rows {
        order.push_str(&id(row));
        order.push('\n');
    }

    Ok(StateHashes {
        state: sha256_hex(state.as_bytes()),
        window: sha256_hex(newest.as_bytes()),
        order: sha256_hex(order.as_bytes()),
        rows: rows.len(),
    })
}
