//! ┌─────────────────────────────────────────────────┐
//! │  OBJECT                                          │
//! │  Nested object manipulation helpers              │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   obj = { a: { b: [1,2,3] } }                    │
//! │                                                  │
//! │   assoc_in(obj, ["a","b",1], 99)                 │
//! │     => { a: { b: [1, 99, 3] } }                 │
//! │                                                  │
//! │   insert_in(obj, ["a","b",1], 99)                │
//! │     => { a: { b: [1, 99, 2, 3] } }              │
//! │                                                  │
//! │   dissoc_in(obj, ["a","b",1])                    │
//! │     => { a: { b: [1, 3] } }                     │
//! │                                                  │
//! │   deep_merge({x:1}, {y:2}) => {x:1, y:2}        │
//! │   deep_merge({x:1}, {x:null}) => {}              │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: The store and transaction layers need to   │
//! │  set, splice, remove, and merge values at deep   │
//! │  paths inside Value trees. These mirror the JS   │
//! │  SDK helpers (instaml/mutate.ts) exactly.        │
//! │                                                  │
//! │  ALTERNATIVES: serde_json pointer — too limited  │
//! │  (no splice/insert, no auto-create intermediates)│
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  + crates/instant-core/tests/utils_object_test.rs│
//! │  EDGE CASES: auto-create intermediate arrays vs  │
//! │  objects, null-removes-key in deep merge, splice │
//! │  at out-of-bounds index, empty-parent cleanup    │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/utils/object.rs       │
//! └─────────────────────────────────────────────────┘
//!
//! Nested object manipulation helpers.
//!
//! Provides [`assoc_in_mutative`] for setting values at deep paths and
//! [`immutable_deep_merge`] for recursively merging objects. These mirror
//! the utility functions in InstantDB's JS client SDK used by the store
//! and transaction layers.

use std::collections::BTreeMap;
use crate::value::Value;

/// Set a value at a nested path, creating intermediate objects/arrays as needed.
///
/// Path elements can be:
/// - `Value::String(key)` for object keys
/// - `Value::Int(index)` for array indices
///
/// If a path element is an integer and the next path element is also an integer,
/// the intermediate value created will be an array; otherwise it will be an object.
///
/// This mutates `obj` in place.
pub fn assoc_in_mutative(obj: &mut Value, path: &[Value], value: Value) {
    if path.is_empty() {
        return;
    }

    let mut current = obj;

    // Navigate to the parent of the final key, creating intermediates.
    for i in 0..path.len() - 1 {
        let key = &path[i];
        let next_key = &path[i + 1];
        let next_is_int = matches!(next_key, Value::Int(_));

        match key {
            Value::String(k) => {
                // Ensure current is an object
                if !current.is_object() {
                    *current = Value::Object(BTreeMap::new());
                }
                let map = current.as_object_mut().unwrap();
                let entry = map.entry(k.clone()).or_insert_with(|| {
                    if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    }
                });
                // If the existing entry is not an object/array, replace it
                if !entry.is_object() && !entry.is_array() {
                    *entry = if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    };
                }
                current = entry;
            }
            Value::Int(idx) => {
                let idx = *idx as usize;
                // Ensure current is an array
                if !current.is_array() {
                    *current = Value::Array(Vec::new());
                }
                let arr = current.as_array_mut().unwrap();
                // Extend array if needed
                while arr.len() <= idx {
                    arr.push(Value::Null);
                }
                let entry = &mut arr[idx];
                if !entry.is_object() && !entry.is_array() {
                    *entry = if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    };
                }
                current = entry;
            }
            _ => return,
        }
    }

    // Set the final value
    let last_key = &path[path.len() - 1];
    match last_key {
        Value::String(k) => {
            if !current.is_object() {
                *current = Value::Object(BTreeMap::new());
            }
            current.as_object_mut().unwrap().insert(k.clone(), value);
        }
        Value::Int(idx) => {
            let idx = *idx as usize;
            if !current.is_array() {
                *current = Value::Array(Vec::new());
            }
            let arr = current.as_array_mut().unwrap();
            while arr.len() <= idx {
                arr.push(Value::Null);
            }
            arr[idx] = value;
        }
        _ => {}
    }
}

/// Like `assoc_in_mutative`, but for arrays: inserts at index instead of replacing.
///
/// If the final path target is an array and the last key is an integer index,
/// the value is spliced in at that index (shifting later elements right).
/// For object keys, it behaves identically to `assoc_in_mutative`.
pub fn insert_in_mutative(obj: &mut Value, path: &[Value], value: Value) {
    if path.is_empty() {
        return;
    }

    let mut current = obj;

    // Navigate to parent, creating intermediates.
    for i in 0..path.len() - 1 {
        let key = &path[i];
        let next_key = &path[i + 1];
        let next_is_int = matches!(next_key, Value::Int(_));

        match key {
            Value::String(k) => {
                if !current.is_object() {
                    *current = Value::Object(BTreeMap::new());
                }
                let map = current.as_object_mut().unwrap();
                let entry = map.entry(k.clone()).or_insert_with(|| {
                    if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    }
                });
                if !entry.is_object() && !entry.is_array() {
                    *entry = if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    };
                }
                current = entry;
            }
            Value::Int(idx) => {
                let idx = *idx as usize;
                if !current.is_array() {
                    *current = Value::Array(Vec::new());
                }
                let arr = current.as_array_mut().unwrap();
                while arr.len() <= idx {
                    arr.push(Value::Null);
                }
                let entry = &mut arr[idx];
                if !entry.is_object() && !entry.is_array() {
                    *entry = if next_is_int {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(BTreeMap::new())
                    };
                }
                current = entry;
            }
            _ => return,
        }
    }

    // Insert at the final position
    let last_key = &path[path.len() - 1];
    match last_key {
        Value::Int(idx) => {
            let idx = *idx as usize;
            if let Some(arr) = current.as_array_mut() {
                // Insert (splice) at index
                if idx >= arr.len() {
                    arr.push(value);
                } else {
                    arr.insert(idx, value);
                }
            } else {
                // Not an array -- fall back to assoc behavior
                if !current.is_object() {
                    *current = Value::Object(BTreeMap::new());
                }
                if let Some(map) = current.as_object_mut() {
                    map.insert(idx.to_string(), value);
                }
            }
        }
        Value::String(k) => {
            // For string keys, insert behaves like assoc.
            if !current.is_object() {
                *current = Value::Object(BTreeMap::new());
            }
            current.as_object_mut().unwrap().insert(k.clone(), value);
        }
        _ => {}
    }
}

/// Remove a value at a nested path.
///
/// For arrays, the element is spliced out (like JS `Array.splice(idx, 1)`).
/// For objects, the key is deleted.
/// If removing a nested value leaves the parent empty, the parent key is also removed.
pub fn dissoc_in_mutative(obj: &mut Value, path: &[Value]) {
    if path.is_empty() {
        return;
    }

    if path.len() == 1 {
        // Remove directly from obj
        let key = &path[0];
        match key {
            Value::String(k) => {
                if let Some(map) = obj.as_object_mut() {
                    map.remove(k);
                }
            }
            Value::Int(idx) => {
                let idx = *idx as usize;
                if let Some(arr) = obj.as_array_mut() {
                    if idx < arr.len() {
                        arr.remove(idx);
                    }
                }
            }
            _ => {}
        }
        return;
    }

    // Navigate to the child, then recurse.
    let key = &path[0];
    let rest = &path[1..];

    let child_exists = match key {
        Value::String(k) => obj.as_object().map_or(false, |m| m.contains_key(k)),
        Value::Int(idx) => {
            let idx = *idx as usize;
            obj.as_array().map_or(false, |a| idx < a.len())
        }
        _ => false,
    };

    if !child_exists {
        return;
    }

    // Get mutable reference to child, recurse, then check emptiness.
    match key {
        Value::String(k) => {
            let child = obj.as_object_mut().unwrap().get_mut(k).unwrap();
            dissoc_in_mutative(child, rest);
            // If child is now empty, remove it
            let is_empty = match child {
                Value::Object(m) => m.is_empty(),
                Value::Array(a) => a.is_empty(),
                _ => false,
            };
            if is_empty {
                obj.as_object_mut().unwrap().remove(k);
            }
        }
        Value::Int(idx) => {
            let idx = *idx as usize;
            let child = &mut obj.as_array_mut().unwrap()[idx];
            dissoc_in_mutative(child, rest);
            let is_empty = match child {
                Value::Object(m) => m.is_empty(),
                Value::Array(a) => a.is_empty(),
                _ => false,
            };
            if is_empty {
                obj.as_array_mut().unwrap().remove(idx);
            }
        }
        _ => {}
    }
}

/// Immutable deep merge of two Values.
///
/// - Both must be objects for recursive merge; otherwise `source` replaces `target`.
/// - In the source object:
///   - `Value::Null` for a key causes that key to be *removed* from the result.
///   - Other values are recursively merged if both sides are objects, otherwise replaced.
pub fn immutable_deep_merge(target: &Value, source: &Value) -> Value {
    match (target, source) {
        (Value::Object(t), Value::Object(s)) => {
            let mut result = t.clone();

            for (key, src_val) in s {
                if src_val.is_null() {
                    // null removes the key
                    result.remove(key);
                    continue;
                }
                let merged = if let Some(tgt_val) = t.get(key) {
                    if tgt_val.is_object() && src_val.is_object() {
                        immutable_deep_merge(tgt_val, src_val)
                    } else {
                        src_val.clone()
                    }
                } else {
                    src_val.clone()
                };
                result.insert(key.clone(), merged);
            }

            Value::Object(result)
        }
        _ => source.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::val;

    // ---- assoc_in_mutative -------------------------------------------------

    #[test]
    fn assoc_shallow() {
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
    fn assoc_nested() {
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

    // ---- insert_in_mutative ------------------------------------------------

    #[test]
    fn insert_on_objects() {
        let mut obj = val!({"a": 1_i64});
        insert_in_mutative(
            &mut obj,
            &[Value::String("b".into())],
            Value::Int(2),
        );
        assert_eq!(obj.get("b").and_then(|v| v.as_i64()), Some(2));
    }

    #[test]
    fn insert_on_empty_array() {
        let mut obj = Value::Array(vec![]);
        insert_in_mutative(&mut obj, &[Value::Int(0)], Value::String("a".into()));
        assert_eq!(
            obj.as_array().unwrap(),
            &vec![Value::String("a".into())]
        );
    }

    #[test]
    fn insert_at_beginning_of_array() {
        let mut obj = Value::Array(vec![Value::String("b".into())]);
        insert_in_mutative(&mut obj, &[Value::Int(0)], Value::String("a".into()));
        assert_eq!(
            obj.as_array().unwrap(),
            &vec![Value::String("a".into()), Value::String("b".into())]
        );
    }

    #[test]
    fn insert_at_end_of_array() {
        let mut obj = Value::Array(vec![Value::String("b".into())]);
        insert_in_mutative(&mut obj, &[Value::Int(1)], Value::String("a".into()));
        assert_eq!(
            obj.as_array().unwrap(),
            &vec![Value::String("b".into()), Value::String("a".into())]
        );
    }

    #[test]
    fn insert_nested_array_in_object() {
        let mut obj = val!({"x": ["b"]});
        insert_in_mutative(
            &mut obj,
            &[Value::String("x".into()), Value::Int(0)],
            Value::String("a".into()),
        );
        let arr = obj.get("x").unwrap().as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0].as_str(), Some("a"));
        assert_eq!(arr[1].as_str(), Some("b"));
    }

    #[test]
    fn insert_deeply_nested() {
        // { w: { x: { y: ['a', 'b', 'c', 'd'], z: 4 } } }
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
            Value::String("a".into()),
        );
        let arr = obj
            .get("w")
            .unwrap()
            .get("x")
            .unwrap()
            .get("y")
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr[0].as_str(), Some("a"));
        assert_eq!(arr[1].as_str(), Some("a"));
        assert_eq!(arr[2].as_str(), Some("b"));
    }

    #[test]
    fn insert_non_array_key_in_nested() {
        // { w: { x: { y: ['a','b','c','d'], z: 4 } } }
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
            Value::String("a".into()),
        );
        let z = obj.get("w").unwrap().get("x").unwrap().get("z").unwrap();
        assert_eq!(z.as_str(), Some("a"));
    }

    // ---- dissoc_in_mutative ------------------------------------------------

    #[test]
    fn dissoc_shallow() {
        let mut obj = val!({"a": 1_i64, "b": 2_i64});
        dissoc_in_mutative(&mut obj, &[Value::String("a".into())]);
        assert!(obj.get("a").is_none());
        assert_eq!(obj.get("b").and_then(|v| v.as_i64()), Some(2));
    }

    #[test]
    fn dissoc_nested() {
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
            obj.get("a")
                .unwrap()
                .get("b")
                .unwrap()
                .get("d")
                .and_then(|v| v.as_i64()),
            Some(4)
        );
        assert!(obj
            .get("a")
            .unwrap()
            .get("b")
            .unwrap()
            .get("c")
            .is_none());
    }

    #[test]
    fn dissoc_array() {
        // { a: { b: { c: ['a', 'b', 'c', 'd'] } } }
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
        let arr = obj
            .get("a")
            .unwrap()
            .get("b")
            .unwrap()
            .get("c")
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0].as_str(), Some("a"));
        assert_eq!(arr[1].as_str(), Some("c"));
        assert_eq!(arr[2].as_str(), Some("d"));
    }

    // ---- immutable_deep_merge ----------------------------------------------

    #[test]
    fn merge_objects() {
        let target = val!({"a": 1_i64, "b": 2_i64});
        let source = val!({"b": 3_i64, "c": 4_i64});
        let result = immutable_deep_merge(&target, &source);
        assert_eq!(result.get("a").and_then(|v| v.as_i64()), Some(1));
        assert_eq!(result.get("b").and_then(|v| v.as_i64()), Some(3));
        assert_eq!(result.get("c").and_then(|v| v.as_i64()), Some(4));
    }

    #[test]
    fn merge_nested() {
        let target = val!({"a": {"x": 1_i64, "y": 2_i64}});
        let source = val!({"a": {"y": 3_i64, "z": 4_i64}});
        let result = immutable_deep_merge(&target, &source);
        let a = result.get("a").unwrap();
        assert_eq!(a.get("x").and_then(|v| v.as_i64()), Some(1));
        assert_eq!(a.get("y").and_then(|v| v.as_i64()), Some(3));
        assert_eq!(a.get("z").and_then(|v| v.as_i64()), Some(4));
    }

    #[test]
    fn merge_null_removes_key() {
        let target = val!({"a": 1_i64, "b": 2_i64});
        let source = val!({"b": null});
        let result = immutable_deep_merge(&target, &source);
        assert_eq!(result.get("a").and_then(|v| v.as_i64()), Some(1));
        assert!(result.get("b").is_none());
    }

    #[test]
    fn merge_non_object_replaces() {
        let target = val!({"a": 1_i64});
        let source = Value::Int(42);
        let result = immutable_deep_merge(&target, &source);
        assert_eq!(result.as_i64(), Some(42));
    }
}
