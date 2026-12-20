//! ┌─────────────────────────────────────────────────┐
//! │  TRIPLE                                          │
//! │  Tuple-based triple type and constructor          │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   Triple = (entity_id, attr_id, value, created)  │
//! │                                                  │
//! │   ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐       │
//! │   │  E   │  │  A   │  │  V   │  │  T   │       │
//! │   └──────┘  └──────┘  └──────┘  └──────┘       │
//! │    entity    attr      value    timestamp        │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Named tuple for the basic fact unit in     │
//! │       the triple store (EAV + timestamp).        │
//! │  ALTERNATIVES: Vec-based triples (used in store) │
//! │  TESTED BY: triple::tests::make_triple_basic     │
//! │  EDGE CASES: Value type mismatches at runtime    │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-core/src/triple.rs              │
//! └─────────────────────────────────────────────────┘
//!
//! Tuple-based triple type and constructor.
//!
//! Defines [`Triple`] as a `(Value, Value, Value, Value)` tuple representing
//! `(entity_id, attr_id, value, created_at)`. This is the basic fact unit
//! in the triple store. Note: [`crate::store`] uses a Vec-based triple
//! representation internally; this module provides a named-tuple alternative.

use crate::value::Value;

/// A triple: [entity_id, attr_id, value, created_at]
pub type Triple = (Value, Value, Value, Value);

/// Create a triple from parts.
pub fn make_triple(e: Value, a: Value, v: Value, t: Value) -> Triple {
    (e, a, v, t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn make_triple_basic() {
        let t = make_triple(
            Value::String("entity-1".into()),
            Value::String("attr-1".into()),
            Value::String("hello".into()),
            Value::Int(1000),
        );
        assert_eq!(t.0, Value::String("entity-1".into()));
        assert_eq!(t.1, Value::String("attr-1".into()));
        assert_eq!(t.2, Value::String("hello".into()));
        assert_eq!(t.3, Value::Int(1000));
    }
}
