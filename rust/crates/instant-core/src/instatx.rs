//! ┌─────────────────────────────────────────────────────┐
//! │  INSTATX                                            │
//! │  Transaction builder API for constructing mutations │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  JS Proxy style:          Rust builder style:       │
//! │  ─────────────────        ─────────────────────     │
//! │  tx.users[id]             tx("users", id)           │
//! │    .update({...})           .update(val!({...}))    │
//! │                                                     │
//! │  TransactionChunk { etype, id, ops: Vec<Op> }       │
//! │    .create()  → ["create", etype, id, args]         │
//! │    .update()  → ["update", etype, id, args]         │
//! │    .link()    → ["link",   etype, id, args]         │
//! │    .unlink()  → ["unlink", etype, id, args]         │
//! │    .delete()  → ["delete", etype, id, {}]           │
//! │    .merge()   → ["merge",  etype, id, args]         │
//! │                                                     │
//! │  lookup("email", val) → "lookup__email__<json>"     │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Rust has no Proxy objects, so we replace the  │
//! │  JS `tx.etype[id].action()` DSL with an explicit    │
//! │  builder. Separate from instaml (which transforms   │
//! │  these ops into low-level triple steps).            │
//! │                                                     │
//! │  ALTERNATIVES: Proc-macro DSL (too magical);        │
//! │  plain function calls per op (loses chaining).      │
//! │                                                     │
//! │  TESTED BY: instatx::tests (inline)                 │
//! │  EDGE CASES: lookup roundtrip with special chars,   │
//! │  chaining multiple ops on one chunk, to_value ↔     │
//! │  get_ops_from_value roundtrip                       │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/instatx.rs                            │
//! └─────────────────────────────────────────────────────┘
//!
//! Transaction builder API for constructing mutations.
//!
//! Rust port of `instatx.ts` from the InstantDB JS client SDK.
//! Where JS uses `tx.users[id].update({...})` via Proxy objects, Rust
//! uses a builder pattern: `tx("users", id).update(val!({...}))`.
//!
//! Key types/functions: [`tx`], [`TransactionChunk`], [`lookup`].

use std::collections::BTreeMap;
use crate::value::Value;

/// A single operation: [action, etype, id, args] or [action, etype, id, args, opts]
pub type Op = Vec<Value>;

/// A transaction chunk containing operations on an entity type.
///
/// In JS, InstantDB uses Proxy objects for `tx.users[id].update({...})` syntax.
/// In Rust we use a builder pattern instead:
///
/// ```
/// use instant_core::instatx::{tx, lookup};
/// use instant_core::val;
///
/// let chunk = tx("users", "some-uuid")
///     .update(val!({"handle": "joe"}));
///
/// let chunk2 = tx("users", lookup("email", "test@test.com"))
///     .create(val!({"handle": "joe", "email": "test@test.com"}));
/// ```
#[derive(Debug, Clone)]
pub struct TransactionChunk {
    pub ops: Vec<Op>,
    pub etype: String,
    id: Value,
}

/// Create a transaction builder for an entity type and id.
///
/// The returned `TransactionChunk` has no ops yet. Call builder methods
/// like `.create()`, `.update()`, `.link()`, `.unlink()`, `.delete()`,
/// `.merge()`, or `.rule_params()` to append operations.
///
/// Each method consumes and returns `self`, so calls can be chained:
///
/// ```
/// use instant_core::instatx::tx;
/// use instant_core::val;
///
/// let chunk = tx("users", "user-123")
///     .create(val!({"name": "Alice"}))
///     .link(val!({"posts": "post-456"}));
/// ```
pub fn tx(etype: &str, id: impl Into<Value>) -> TransactionChunk {
    TransactionChunk {
        ops: Vec::new(),
        etype: etype.to_string(),
        id: id.into(),
    }
}

impl TransactionChunk {
    /// Returns a clone of the entity id for this transaction chunk.
    fn id(&self) -> Value {
        self.id.clone()
    }

    /// Create a new entity with the given attributes.
    ///
    /// Appends: `["create", etype, id, args]`
    pub fn create(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("create"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Update an existing entity's attributes.
    ///
    /// Appends: `["update", etype, id, args]`
    pub fn update(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("update"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Update an existing entity's attributes with additional options.
    ///
    /// Appends: `["update", etype, id, args, opts]`
    pub fn update_with_opts(mut self, args: Value, opts: Value) -> Self {
        self.ops.push(vec![
            Value::from("update"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
            opts,
        ]);
        self
    }

    /// Create a link from this entity to another.
    ///
    /// `args` should be an object mapping link labels to target entity ids,
    /// e.g. `val!({"posts": "post-uuid"})`.
    ///
    /// Appends: `["link", etype, id, args]`
    pub fn link(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("link"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Remove a link from this entity to another.
    ///
    /// `args` should be an object mapping link labels to target entity ids.
    ///
    /// Appends: `["unlink", etype, id, args]`
    pub fn unlink(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("unlink"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Delete this entity.
    ///
    /// Appends: `["delete", etype, id, {}]`
    pub fn delete(mut self) -> Self {
        self.ops.push(vec![
            Value::from("delete"),
            Value::from(self.etype.as_str()),
            self.id(),
            Value::Object(BTreeMap::new()),
        ]);
        self
    }

    /// Deep merge attributes into this entity.
    ///
    /// Unlike `update`, which replaces top-level keys, `merge` recursively
    /// merges nested objects.
    ///
    /// Appends: `["merge", etype, id, args]`
    pub fn merge(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("merge"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Set rule parameters for permissions evaluation.
    ///
    /// Appends: `["rule-params", etype, id, args]`
    pub fn rule_params(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("rule-params"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    /// Serialize this transaction chunk to a Value::Object with `__ops` and
    /// `__etype` keys. This is needed for interop with instaml.
    pub fn to_value(&self) -> Value {
        let mut map = BTreeMap::new();
        let ops_array: Vec<Value> = self
            .ops
            .iter()
            .map(|op| Value::Array(op.clone()))
            .collect();
        map.insert("__ops".to_string(), Value::Array(ops_array));
        map.insert("__etype".to_string(), Value::from(self.etype.as_str()));
        Value::Object(map)
    }
}

// ---------------------------------------------------------------------------
// Lookup helpers
// ---------------------------------------------------------------------------

/// Creates a lookup string to use in place of an entity id.
///
/// Lookup refs let you identify entities by a unique attribute value
/// instead of by their UUID.
///
/// ```
/// use instant_core::instatx::{tx, lookup};
/// use instant_core::val;
///
/// let chunk = tx("users", lookup("email", "test@test.com"))
///     .update(val!({"handle": "joe"}));
/// ```
///
/// The resulting string has the form: `lookup__<attribute>__<json-encoded-value>`
pub fn lookup(attribute: &str, value: impl Into<Value>) -> Value {
    let v: Value = value.into();
    let json_str = serde_json::to_string(&v).unwrap_or_default();
    Value::from(format!("lookup__{}__{}", attribute, json_str))
}

/// Check if a value is a lookup ref (a string starting with `"lookup__"`).
pub fn is_lookup(v: &Value) -> bool {
    if let Some(s) = v.as_str() {
        s.starts_with("lookup__")
    } else {
        false
    }
}

/// Parse a lookup string back into its attribute name and value.
///
/// Returns `None` if the value is not a valid lookup ref.
///
/// ```
/// use instant_core::instatx::{lookup, parse_lookup};
///
/// let lk = lookup("email", "test@test.com");
/// let (attr, val) = parse_lookup(&lk).unwrap();
/// assert_eq!(attr, "email");
/// assert_eq!(val.as_str(), Some("test@test.com"));
/// ```
pub fn parse_lookup(v: &Value) -> Option<(String, Value)> {
    let s = v.as_str()?;
    let rest = s.strip_prefix("lookup__")?;
    let idx = rest.find("__")?;
    let attr = &rest[..idx];
    let val_json = &rest[idx + 2..];
    let val: Value = serde_json::from_str(val_json).ok()?;
    Some((attr.to_string(), val))
}

// ---------------------------------------------------------------------------
// Ops extraction
// ---------------------------------------------------------------------------

/// Get all ops from a transaction chunk.
pub fn get_ops(chunk: &TransactionChunk) -> &[Op] {
    &chunk.ops
}

/// Extract ops from a Value that was produced by `TransactionChunk::to_value()`.
///
/// Looks for the `__ops` key in an object and returns the inner arrays.
/// Returns an empty vec if the value is not in the expected format.
pub fn get_ops_from_value(v: &Value) -> Vec<Op> {
    if let Some(obj) = v.as_object() {
        if let Some(ops) = obj.get("__ops") {
            if let Some(arr) = ops.as_array() {
                return arr
                    .iter()
                    .map(|op| {
                        if let Some(a) = op.as_array() {
                            a.clone()
                        } else {
                            vec![op.clone()]
                        }
                    })
                    .collect();
            }
        }
    }
    Vec::new()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::val;

    #[test]
    fn tx_create() {
        let chunk = tx("users", "user-1").create(val!({"name": "Alice"}));
        assert_eq!(chunk.etype, "users");
        assert_eq!(chunk.ops.len(), 1);

        let op = &chunk.ops[0];
        assert_eq!(op[0], Value::from("create"));
        assert_eq!(op[1], Value::from("users"));
        assert_eq!(op[2], Value::from("user-1"));
        assert_eq!(op[3].get("name").and_then(|v| v.as_str()), Some("Alice"));
    }

    #[test]
    fn tx_update() {
        let chunk = tx("users", "user-1").update(val!({"handle": "joe"}));
        assert_eq!(chunk.ops.len(), 1);

        let op = &chunk.ops[0];
        assert_eq!(op[0], Value::from("update"));
        assert_eq!(op[3].get("handle").and_then(|v| v.as_str()), Some("joe"));
    }

    #[test]
    fn tx_update_with_opts() {
        let chunk = tx("users", "user-1")
            .update_with_opts(val!({"handle": "joe"}), val!({"upsert": true}));
        assert_eq!(chunk.ops.len(), 1);

        let op = &chunk.ops[0];
        assert_eq!(op.len(), 5);
        assert_eq!(op[0], Value::from("update"));
        assert_eq!(
            op[4].get("upsert").and_then(|v| v.as_bool()),
            Some(true)
        );
    }

    #[test]
    fn tx_link_and_unlink() {
        let chunk = tx("users", "user-1")
            .link(val!({"posts": "post-1"}))
            .unlink(val!({"posts": "post-2"}));
        assert_eq!(chunk.ops.len(), 2);
        assert_eq!(chunk.ops[0][0], Value::from("link"));
        assert_eq!(chunk.ops[1][0], Value::from("unlink"));
    }

    #[test]
    fn tx_delete() {
        let chunk = tx("users", "user-1").delete();
        assert_eq!(chunk.ops.len(), 1);

        let op = &chunk.ops[0];
        assert_eq!(op[0], Value::from("delete"));
        assert_eq!(op[1], Value::from("users"));
        assert_eq!(op[2], Value::from("user-1"));
        // args should be empty object
        assert!(op[3].is_object());
        assert!(op[3].as_object().unwrap().is_empty());
    }

    #[test]
    fn tx_merge() {
        let chunk = tx("users", "user-1").merge(val!({"prefs": {"theme": "dark"}}));
        assert_eq!(chunk.ops.len(), 1);
        assert_eq!(chunk.ops[0][0], Value::from("merge"));
    }

    #[test]
    fn tx_rule_params() {
        let chunk = tx("users", "user-1").rule_params(val!({"role": "admin"}));
        assert_eq!(chunk.ops.len(), 1);
        assert_eq!(chunk.ops[0][0], Value::from("rule-params"));
    }

    #[test]
    fn tx_chaining() {
        let chunk = tx("users", "user-1")
            .create(val!({"name": "Alice"}))
            .link(val!({"posts": "post-1"}))
            .update(val!({"name": "Alice Smith"}));
        assert_eq!(chunk.ops.len(), 3);
        assert_eq!(chunk.ops[0][0], Value::from("create"));
        assert_eq!(chunk.ops[1][0], Value::from("link"));
        assert_eq!(chunk.ops[2][0], Value::from("update"));
    }

    #[test]
    fn lookup_roundtrip_string() {
        let lk = lookup("email", "test@test.com");
        assert!(is_lookup(&lk));

        let (attr, val) = parse_lookup(&lk).unwrap();
        assert_eq!(attr, "email");
        assert_eq!(val.as_str(), Some("test@test.com"));
    }

    #[test]
    fn lookup_roundtrip_number() {
        let lk = lookup("age", 42_i64);
        assert!(is_lookup(&lk));

        let (attr, val) = parse_lookup(&lk).unwrap();
        assert_eq!(attr, "age");
        assert_eq!(val.as_i64(), Some(42));
    }

    #[test]
    fn is_lookup_false_for_non_lookups() {
        assert!(!is_lookup(&Value::from("hello")));
        assert!(!is_lookup(&Value::Int(42)));
        assert!(!is_lookup(&Value::Null));
    }

    #[test]
    fn parse_lookup_returns_none_for_non_lookups() {
        assert!(parse_lookup(&Value::from("hello")).is_none());
        assert!(parse_lookup(&Value::from("lookup_")).is_none());
        assert!(parse_lookup(&Value::Int(42)).is_none());
    }

    #[test]
    fn to_value_and_get_ops_from_value() {
        let chunk = tx("users", "user-1")
            .create(val!({"name": "Alice"}))
            .update(val!({"handle": "alice"}));

        let v = chunk.to_value();

        // Check structure
        assert_eq!(
            v.get("__etype").and_then(|v| v.as_str()),
            Some("users")
        );
        assert!(v.get("__ops").unwrap().is_array());

        // Round-trip through get_ops_from_value
        let extracted = get_ops_from_value(&v);
        assert_eq!(extracted.len(), 2);
        assert_eq!(extracted[0][0], Value::from("create"));
        assert_eq!(extracted[1][0], Value::from("update"));
    }

    #[test]
    fn get_ops_from_value_empty_for_non_object() {
        assert!(get_ops_from_value(&Value::Null).is_empty());
        assert!(get_ops_from_value(&Value::from("hello")).is_empty());
    }

    #[test]
    fn get_ops_returns_slice() {
        let chunk = tx("posts", "post-1").create(val!({"title": "Hello"}));
        let ops = get_ops(&chunk);
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0][0], Value::from("create"));
        assert_eq!(ops[0][1], Value::from("posts"));
    }

    #[test]
    fn tx_with_lookup_id() {
        let chunk = tx("users", lookup("email", "test@test.com"))
            .update(val!({"handle": "joe"}));

        let op = &chunk.ops[0];
        // The id should be a lookup string
        assert!(is_lookup(&op[2]));
        let (attr, val) = parse_lookup(&op[2]).unwrap();
        assert_eq!(attr, "email");
        assert_eq!(val.as_str(), Some("test@test.com"));
    }
}
