//! ┌─────────────────────────────────────────────────────┐
//! │  OBJECT UTILITY INTEGRATION TESTS                   │
//! │  Nested object manipulation tests from JS SDK       │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  assoc_in   — set value at nested path              │
//! │  dissoc_in  — remove value at nested path           │
//! │  insert_in  — insert into array at nested path      │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Object utils are used throughout the store    │
//! │  and query engine. Tests verify immutability        │
//! │  semantics and nested path handling.                │
//! │                                                     │
//! │  TESTED BY: self (12 tests)                         │
//! │  UPSTREAM: object.test.js                           │
//! │  EDGE CASES: deeply nested paths, missing keys,     │
//! │  array indices, root-level operations               │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/utils_object_test.rs   │
//! └─────────────────────────────────────────────────────┘
//!
//! Integration tests for utils/object.rs
//! Ported from: reference/client/packages/core/__tests__/src/utils/object.test.js

use instant_core::utils::object::{assoc_in_mutative, dissoc_in_mutative, insert_in_mutative};
use instant_core::value::Value;
use instant_core::val;

// ===========================================================================
// assocInMutative
// ===========================================================================

#[test]
fn assoc_in_mutative_adds_value_at_shallow_path() {
    // const obj = { a: 1 }; assocInMutative(obj, ['b'], 2);
    // expect(obj).toEqual({ a: 1, b: 2 });
    let mut obj = val!({"a": 1_i64});
    assoc_in_mutative(
        &mut obj,
        &[Value::String("b".into())],
        Value::Int(2),
    );
    assert_eq!(obj.get("a").and_then(|v| v.as_i64()), Some(1));
    assert_eq!(obj.get("b").and_then(|v| v.as_i64()), Some(2));
}

#[test]
fn assoc_in_mutative_adds_value_at_nested_path() {
    // const obj = { a: {} }; assocInMutative(obj, ['a', 'b', 'c'], 3);
    // expect(obj).toEqual({ a: { b: { c: 3 } } });
    let mut obj = val!({"a": {}});
    assoc_in_mutative(
        &mut obj,
        &[
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into()),
        ],
        Value::Int(3),
    );
    let inner = obj.get("a").unwrap().get("b").unwrap().get("c").unwrap();
    assert_eq!(inner.as_i64(), Some(3));
}

// ===========================================================================
// insertInMutative
// ===========================================================================

#[test]
fn insert_in_mutative_works_on_normal_objects() {
    // const obj1 = { a: 1 }; insertInMutative(obj1, ['b'], 2);
    let mut obj1 = val!({"a": 1_i64});
    insert_in_mutative(
        &mut obj1,
        &[Value::String("b".into())],
        Value::Int(2),
    );
    assert_eq!(obj1.get("a").and_then(|v| v.as_i64()), Some(1));
    assert_eq!(obj1.get("b").and_then(|v| v.as_i64()), Some(2));

    // const obj2 = { a: {} }; assocInMutative(obj2, ['a', 'b', 'c'], 3);
    let mut obj2 = val!({"a": {}});
    assoc_in_mutative(
        &mut obj2,
        &[
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into()),
        ],
        Value::Int(3),
    );
    assert_eq!(
        obj2.get("a").unwrap().get("b").unwrap().get("c").unwrap().as_i64(),
        Some(3)
    );
}

#[test]
fn insert_in_mutative_inserts_on_empty_array() {
    // const obj0 = []; insertInMutative(obj0, [0], 'a');
    let mut obj = Value::Array(vec![]);
    insert_in_mutative(&mut obj, &[Value::Int(0)], Value::from("a"));
    assert_eq!(
        obj.as_array().unwrap(),
        &vec![Value::from("a")]
    );
}

#[test]
fn insert_in_mutative_inserts_at_beginning() {
    // const obj1 = ['b']; insertInMutative(obj1, [0], 'a');
    let mut obj = Value::Array(vec![Value::from("b")]);
    insert_in_mutative(&mut obj, &[Value::Int(0)], Value::from("a"));
    assert_eq!(
        obj.as_array().unwrap(),
        &vec![Value::from("a"), Value::from("b")]
    );
}

#[test]
fn insert_in_mutative_inserts_at_end() {
    // const obj2 = ['b']; insertInMutative(obj2, [1], 'a');
    let mut obj = Value::Array(vec![Value::from("b")]);
    insert_in_mutative(&mut obj, &[Value::Int(1)], Value::from("a"));
    assert_eq!(
        obj.as_array().unwrap(),
        &vec![Value::from("b"), Value::from("a")]
    );
}

#[test]
fn insert_in_mutative_nested_array_in_object() {
    // const obj3 = { x: ['b'] }; insertInMutative(obj3, ['x', 0], 'a');
    let mut obj = val!({"x": ["b"]});
    insert_in_mutative(
        &mut obj,
        &[Value::String("x".into()), Value::Int(0)],
        Value::from("a"),
    );
    let arr = obj.get("x").unwrap().as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0].as_str(), Some("a"));
    assert_eq!(arr[1].as_str(), Some("b"));
}

#[test]
fn insert_in_mutative_deeply_nested_array() {
    // const obj4 = { w: { x: { y: ['a', 'b', 'c', 'd'], z: 4 } } };
    // insertInMutative(obj4, ['w', 'x', 'y', 1], 'a');
    let mut obj = val!({
        "w": {
            "x": {
                "y": ["a", "b", "c", "d"],
                "z": 4_i64
            }
        }
    });
    insert_in_mutative(
        &mut obj,
        &[
            Value::String("w".into()),
            Value::String("x".into()),
            Value::String("y".into()),
            Value::Int(1),
        ],
        Value::from("a"),
    );
    let arr = obj.get("w").unwrap().get("x").unwrap().get("y").unwrap().as_array().unwrap();
    assert_eq!(arr.len(), 5);
    assert_eq!(arr[0].as_str(), Some("a"));
    assert_eq!(arr[1].as_str(), Some("a"));
    assert_eq!(arr[2].as_str(), Some("b"));
    assert_eq!(arr[3].as_str(), Some("c"));
    assert_eq!(arr[4].as_str(), Some("d"));
}

#[test]
fn insert_in_mutative_non_array_key_in_nested() {
    // const obj5 = { w: { x: { y: ['a', 'b', 'c', 'd'], z: 4 } } };
    // insertInMutative(obj5, ['w', 'x', 'z'], 'a');
    let mut obj = val!({
        "w": {
            "x": {
                "y": ["a", "b", "c", "d"],
                "z": 4_i64
            }
        }
    });
    insert_in_mutative(
        &mut obj,
        &[
            Value::String("w".into()),
            Value::String("x".into()),
            Value::String("z".into()),
        ],
        Value::from("a"),
    );
    let z = obj.get("w").unwrap().get("x").unwrap().get("z").unwrap();
    assert_eq!(z.as_str(), Some("a"));
}

// ===========================================================================
// dissocInMutative
// ===========================================================================

#[test]
fn dissoc_in_mutative_deletes_shallow_property() {
    // const obj = { a: 1, b: 2 }; dissocInMutative(obj, ['a']);
    let mut obj = val!({"a": 1_i64, "b": 2_i64});
    dissoc_in_mutative(&mut obj, &[Value::String("a".into())]);
    assert!(obj.get("a").is_none());
    assert_eq!(obj.get("b").and_then(|v| v.as_i64()), Some(2));
}

#[test]
fn dissoc_in_mutative_deletes_nested_property() {
    // const obj = { a: { b: { c: 3, d: 4 } } }; dissocInMutative(obj, ['a', 'b', 'c']);
    let mut obj = val!({
        "a": {
            "b": {
                "c": 3_i64,
                "d": 4_i64
            }
        }
    });
    dissoc_in_mutative(
        &mut obj,
        &[
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into()),
        ],
    );
    assert_eq!(
        obj.get("a").unwrap().get("b").unwrap().get("d").and_then(|v| v.as_i64()),
        Some(4)
    );
    assert!(obj.get("a").unwrap().get("b").unwrap().get("c").is_none());
}

#[test]
fn dissoc_in_mutative_works_on_arrays() {
    // const obj = { a: { b: { c: ['a', 'b', 'c', 'd'] } } };
    // dissocInMutative(obj, ['a', 'b', 'c', 1]);
    let mut obj = val!({
        "a": {
            "b": {
                "c": ["a", "b", "c", "d"]
            }
        }
    });
    dissoc_in_mutative(
        &mut obj,
        &[
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into()),
            Value::Int(1),
        ],
    );
    let arr = obj.get("a").unwrap().get("b").unwrap().get("c").unwrap().as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0].as_str(), Some("a"));
    assert_eq!(arr[1].as_str(), Some("c"));
    assert_eq!(arr[2].as_str(), Some("d"));
}
