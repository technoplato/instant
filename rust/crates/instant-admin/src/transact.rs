//! ┌─────────────────────────────────────────────────────────┐
//! │  TRANSACT                                               │
//! │  InstaML transaction execution via the admin REST API   │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   admin.transact(steps_json)                            │
//! │     └──▶ POST /admin/transact                           │
//! │          Body: { "steps": [[action, etype, id, args]] } │
//! │          Returns: { "tx-id": N }                        │
//! │                                                         │
//! │   admin.transact_chunks(&[TransactionChunk])            │
//! │     └──▶ converts chunk ops → steps → transact()        │
//! │                                                         │
//! │   core_value_to_json(instant_core::Value) → serde Value │
//! │     └──▶ bridges the two value systems                  │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Transactions are the write path. Admin transact   │
//! │  bypasses permission rules, making it the standard      │
//! │  path for server-side mutations and test setup.         │
//! │                                                         │
//! │  ALTERNATIVES: Could use the WebSocket reactor for      │
//! │  writes, but REST is simpler for fire-and-forget.       │
//! │                                                         │
//! │  TESTED BY: core_value_to_json unit tests,              │
//! │             integration tests via ephemeral apps         │
//! │  EDGE CASES: Empty step arrays, deeply nested values,   │
//! │              Float NaN/Infinity serialization            │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/transact.rs          │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use instant_core::instatx::TransactionChunk;
use serde_json::{json, Value};

impl AdminClient {
    /// Execute a transaction against the InstantDB admin API.
    ///
    /// Accepts raw transaction steps as a JSON array.
    pub async fn transact(&self, steps: &Value) -> Result<Value> {
        let body = json!({ "steps": steps });
        self.post("/admin/transact", &body).await
    }

    /// Execute a transaction from TransactionChunk builders.
    ///
    /// Converts each chunk's ops into the step format expected by the API:
    /// `[action, etype, id, args]`
    pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Value> {
        let steps: Vec<Value> = chunks
            .iter()
            .flat_map(|chunk| {
                chunk.ops.iter().map(|op| {
                    Value::Array(op.iter().map(|v| core_value_to_json(v)).collect())
                })
            })
            .collect();

        self.transact(&Value::Array(steps)).await
    }
}

/// Convert an instant_core::value::Value to a serde_json::Value.
fn core_value_to_json(v: &instant_core::value::Value) -> Value {
    match v {
        instant_core::value::Value::Null => Value::Null,
        instant_core::value::Value::Bool(b) => Value::Bool(*b),
        instant_core::value::Value::Int(n) => json!(n),
        instant_core::value::Value::Float(f) => json!(f.0),
        instant_core::value::Value::String(s) => Value::String(s.clone()),
        instant_core::value::Value::Array(arr) => {
            Value::Array(arr.iter().map(core_value_to_json).collect())
        }
        instant_core::value::Value::Object(map) => {
            let obj: serde_json::Map<String, Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), core_value_to_json(v)))
                .collect();
            Value::Object(obj)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::val;
    use instant_core::value::Value as CoreValue;

    #[test]
    fn core_value_to_json_primitives() {
        assert_eq!(core_value_to_json(&CoreValue::Null), Value::Null);
        assert_eq!(core_value_to_json(&CoreValue::Bool(true)), Value::Bool(true));
        assert_eq!(core_value_to_json(&CoreValue::Int(42)), json!(42));
        assert_eq!(
            core_value_to_json(&CoreValue::from("hello")),
            Value::String("hello".into())
        );
    }

    #[test]
    fn core_value_to_json_nested() {
        let v = val!({"name": "Alice", "age": 30, "tags": ["a", "b"]});
        let j = core_value_to_json(&v);
        assert_eq!(j["name"], "Alice");
        assert_eq!(j["age"], 30);
        assert_eq!(j["tags"][0], "a");
        assert_eq!(j["tags"][1], "b");
    }
}
