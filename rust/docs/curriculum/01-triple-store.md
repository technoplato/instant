# Lesson 1: How the EAV Triple Store Works

**Difficulty:** Beginner
**Prerequisites:** None (this is the first lesson)
**Estimated reading time:** 30 minutes

---

## What You Will Learn

- What a triple store is and why InstantDB uses one
- How `HashMap` works in Rust compared to JS objects and `Map`
- How Rust's `Value` enum replaces JavaScript's dynamic `any` type
- The basics of **ownership** and **borrowing** with `&` references
- Why Rust uses `BTreeMap` for ordered keys

---

## 1. What Is a Triple Store?

A triple store is a database that stores everything as three-part facts called **triples**:

```
(Entity, Attribute, Value)
```

Think of it like a spreadsheet where every cell is stored as its own row:

| Entity      | Attribute | Value             |
|-------------|-----------|-------------------|
| user-alice  | name      | "Alice"           |
| user-alice  | email     | "alice@example.com" |
| user-bob    | name      | "Bob"             |
| user-bob    | age       | 25                |

Instead of a "users" table with columns, you have a flat list of facts. This is the **Entity-Attribute-Value (EAV)** model.

Why would you want this? Because it is extremely flexible:
- Adding a new "column" is just adding a new triple. No schema migration needed.
- Relationships between entities are just triples where the value points to another entity.
- You can query by entity ("everything about Alice"), by attribute ("everyone's name"), or by value ("who is 25?").

InstantDB uses triples as the core storage format on both the server and the client SDK. The client keeps an in-memory copy of relevant triples and indexes them for fast lookups.

---

## 2. The JavaScript Version

Open `reference/client/packages/core/src/store.ts` to follow along.

In the JS SDK, the Store type uses nested `Map` objects to index triples three different ways:

```typescript
// reference/client/packages/core/src/store.ts

type Triple = [string, string, any, number];
//             entity  attr    value  created_at

export type Store = {
  eav: Map<string, Map<string, Map<any, Triple>>>;  // entity -> attr -> value -> triple
  aev: Map<string, Map<string, Map<any, Triple>>>;  // attr -> entity -> value -> triple
  vae: Map<any, Map<string, Map<string, Triple>>>;  // value -> attr -> entity -> triple
};
```

Three indexes over the same data, each ordered differently. This lets any query pattern resolve with O(1) `Map.get()` calls instead of scanning everything.

Here is how the JS SDK creates a store from a list of triples:

```typescript
// Simplified from reference/client/packages/core/src/store.ts

function createTripleIndexes(attrsStore, triples) {
  const eav = new Map();
  const aev = new Map();
  const vae = new Map();

  for (const triple of triples) {
    let [eid, aid, v] = triple;
    const attr = attrsStore.getAttr(aid);
    if (!attr) continue;

    if (isRef(attr)) {
      setInMap(vae, [v, aid, eid], triple);
    }
    setInMap(eav, [eid, aid, v], triple);
    setInMap(aev, [aid, eid, v], triple);
  }
  return { eav, aev, vae };
}
```

And here is how adding a single triple works:

```typescript
// reference/client/packages/core/src/store.ts

export function addTriple(store, attrsStore, rawTriple) {
  let [eid, aid, v] = triple;
  const attr = attrsStore.getAttr(aid);
  if (!attr) return;

  const t = existingTriple?.[3] ?? getCreatedAt(store, attr, triple);
  const enhancedTriple = [eid, aid, v, t];

  // Insert into all indexes at once
  setInMap(store.eav, [eid, aid, v], enhancedTriple);
  setInMap(store.aev, [aid, eid, v], enhancedTriple);
  if (isRef(attr)) {
    setInMap(store.vae, [v, aid, eid], enhancedTriple);
  }
}
```

Notice a few things about the JS version:
- `any` is used for values -- a triple's value could be a string, number, object, or anything
- `Map` is used instead of plain objects, because entity IDs can be any type
- There is no type safety on what goes into the nested maps

---

## 3. The Rust Version

Open `crates/instant-core/src/store.rs` to follow along.

### The Store Struct

```rust
// crates/instant-core/src/store.rs

/// A triple: [entity_id, attr_id, value, created_at].
pub type Triple = Vec<Value>;

/// Three-level nested HashMap used for EAV/AEV/VAE indexes.
pub type Index3 = HashMap<Value, HashMap<Value, HashMap<Value, Triple>>>;

/// The triple store: holds three indexes over the same set of triples.
pub struct Store {
    pub eav: Index3,   // entity -> attr -> value -> triple
    pub aev: Index3,   // attr -> entity -> value -> triple
    pub vae: Index3,   // value -> attr -> entity -> triple (ref attrs only)
    pub cardinality_inference: Option<bool>,
    pub use_date_objects: Option<bool>,
}
```

Let's break down what is new here:

**`HashMap`** is Rust's equivalent of JavaScript's `Map`. It stores key-value pairs where you can look up a value by its key in O(1) time. You need to import it from `std::collections::HashMap`.

**`type Triple = Vec<Value>`** defines a *type alias*. Instead of a tuple like JS's `[string, string, any, number]`, Rust uses a `Vec` (a growable array) of `Value` items. This keeps things flexible while still being type-safe -- every element must be a `Value`.

**`Index3`** is the type alias for the triple-nested HashMap. Written out fully, it is:
```rust
HashMap<Value, HashMap<Value, HashMap<Value, Vec<Value>>>>
```

This is the Rust way of saying "a map of maps of maps" -- the same three-level nesting as the JS version. The difference is that every key and value has an explicit type (`Value`), rather than JS's `any`.

### The Value Enum

The biggest design difference from JS is the **`Value` enum**. In JavaScript, a triple's value is `any` -- it could be a string, number, boolean, null, array, or object, and you find out at runtime. In Rust, you need an **enum** that explicitly lists every possibility:

```rust
// crates/instant-core/src/value.rs

pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat),
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}
```

An **enum** in Rust is much more powerful than a JS/TS union type. Each variant can carry data. `Value::Int(42)` is an integer value containing 42. `Value::String("hello".into())` is a string value containing "hello".

Why not just use `serde_json::Value` (Rust's standard JSON type)? Because `serde_json::Value` cannot be used as a HashMap key -- it does not implement `Hash` or `Eq`. Our `Value` type adds those traits so it can serve as a key in the triple-store indexes.

Notice that `Object` uses **`BTreeMap`** instead of `HashMap`. A `BTreeMap` keeps its keys sorted alphabetically. This gives deterministic iteration order -- important for hashing and comparison, since two objects with the same keys need to hash the same way regardless of insertion order.

### Creating a Store

Here is the Rust version of `createStore`:

```rust
// crates/instant-core/src/store.rs

pub fn create_store(
    attrs_store: &AttrsStore,
    triples: &[Vec<Value>],
    cardinality_inference: Option<bool>,
    use_date_objects: Option<bool>,
) -> Store {
    let mut eav: Index3 = HashMap::new();
    let mut aev: Index3 = HashMap::new();
    let mut vae: Index3 = HashMap::new();

    for triple in triples {
        if triple.len() < 3 { continue; }
        let eid = &triple[0];
        let aid = &triple[1];
        let v = &triple[2];
        let t = if triple.len() > 3 {
            triple[3].clone()
        } else {
            Value::Int(next_created_at())
        };

        let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
            Some(a) => a,
            None => continue,
        };

        let enhanced = vec![eid.clone(), aid.clone(), v.clone(), t];

        if attr.is_ref() {
            set_in_3(&mut vae, v.clone(), aid.clone(), eid.clone(), enhanced.clone());
        }
        set_in_3(&mut eav, eid.clone(), aid.clone(), v.clone(), enhanced.clone());
        set_in_3(&mut aev, aid.clone(), eid.clone(), v.clone(), enhanced);
    }

    Store { eav, aev, vae, cardinality_inference, use_date_objects }
}
```

### Side-by-Side: Inserting into Nested Maps

The core operation -- setting a value three levels deep in a nested HashMap -- looks like this in both languages:

**JavaScript:**
```javascript
function setInMap(m, path, value) {
  let current = m;
  for (let i = 0; i < path.length - 1; i++) {
    let nextMap = current.get(path[i]);
    if (nextMap === undefined) {
      nextMap = new Map();
      current.set(path[i], nextMap);
    }
    current = nextMap;
  }
  current.set(path[path.length - 1], value);
}
```

**Rust:**
```rust
fn set_in_3(map: &mut Index3, k1: Value, k2: Value, k3: Value, val: Triple) {
    map.entry(k1)
        .or_default()
        .entry(k2)
        .or_default()
        .insert(k3, val);
}
```

The Rust version is more concise thanks to the **entry API**. `map.entry(k1)` returns a handle to the slot for key `k1`. `.or_default()` creates an empty HashMap if the slot is empty. This chains through all three levels without any `if` checks.

---

## 4. Key Rust Concepts

### 4.1 Ownership and `&` References

Notice the `&` symbols in the Rust function signatures:

```rust
pub fn create_store(
    attrs_store: &AttrsStore,     // borrows AttrsStore, does not take ownership
    triples: &[Vec<Value>],       // borrows a slice of triples
    ...
) -> Store {                      // returns an owned Store
```

In JavaScript, everything is passed by reference automatically. In Rust, every value has exactly one **owner**. When you pass a value to a function without `&`, the function *takes ownership* and the caller can no longer use it.

The `&` symbol creates a **reference** -- a borrowed pointer that lets the function read the data without taking ownership. The caller keeps the original.

- `&AttrsStore` means "I am borrowing this AttrsStore to read it"
- `&mut Store` means "I am borrowing this Store and I might change it"
- `Store` (no `&`) means "I own this Store now"

This is why you see `.clone()` calls in the store code:

```rust
let enhanced = vec![eid.clone(), aid.clone(), v.clone(), t];
```

Since `eid` and `aid` are borrowed references (`&triple[0]`), we need to `.clone()` them to create owned copies that can be stored in the HashMap.

### 4.2 `HashMap` vs JS Objects

| JS | Rust | Notes |
|----|------|-------|
| `new Map()` | `HashMap::new()` | Both are hash-table-based key-value stores |
| `map.get(key)` | `map.get(&key)` | Rust borrows the key with `&` |
| `map.set(key, val)` | `map.insert(key, val)` | Rust takes ownership of key and value |
| `map.has(key)` | `map.contains_key(&key)` | |
| `map.delete(key)` | `map.remove(&key)` | |

One important difference: `HashMap::get()` returns an **`Option<&V>`**, not the value directly. You must handle the case where the key does not exist. This is Rust's way of preventing null pointer errors at compile time.

### 4.3 Pattern Matching with `match`

Where JS uses `if/else` chains or optional chaining (`?.`), Rust uses **`match`**:

```rust
let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
    Some(a) => a,     // Found it -- bind to `a`
    None => continue,  // Not found -- skip this triple
};
```

This is like a more powerful `switch` statement. The compiler ensures you handle every possible case -- you cannot forget the `None` branch.

### 4.4 The `val!` Macro

Writing `Value::String("hello".to_string())` everywhere gets verbose. The codebase provides a **`val!` macro** for concise construction:

```rust
use instant_core::val;

// These are equivalent:
let v1 = Value::String("hello".to_string());
let v2 = val!("hello");

// Works for all types:
val!(null)                        // Value::Null
val!(true)                        // Value::Bool(true)
val!(42_i64)                      // Value::Int(42)
val!("hello")                     // Value::String("hello")
val!([1_i64, 2_i64, 3_i64])      // Value::Array(...)
val!({"name": "Alice", "age": 30_i64})  // Value::Object(...)
```

---

## 5. Querying the Store

The store supports querying by any combination of Entity, Attribute, and Value. The `get_triples` function picks the best index based on which parts of the pattern are known:

**JavaScript:**
```javascript
export function getTriples(store, [e, a, v]) {
  const idx = whichIdx(e, a, v);
  switch (idx) {
    case 'ea':
      return allMapValues(store.eav.get(e)?.get(a), 1);
    case 'a':
      return allMapValues(store.aev.get(a), 2);
    // ... other cases
    default:
      return allMapValues(store.eav, 3);
  }
}
```

**Rust:**
```rust
pub fn get_triples(store: &Store, pattern: &[Value]) -> Vec<Triple> {
    let e = pattern.get(0).cloned().unwrap_or(Value::Null);
    let a = pattern.get(1).cloned().unwrap_or(Value::Null);
    let v = pattern.get(2).cloned().unwrap_or(Value::Null);

    let idx = which_idx(&e, &a, &v);

    match idx {
        "ea" => {
            match get_in_2(&store.eav, &e, &a) {
                Some(v_map) => all_map_values_level1(v_map),
                None => Vec::new(),
            }
        }
        "a" => {
            match store.aev.get(&a) {
                Some(a_map) => all_map_values_level2(a_map),
                None => Vec::new(),
            }
        }
        // ... other cases
        _ => all_map_values(&store.eav, 3),
    }
}
```

Notice how the Rust version uses `match` on the string slice `idx` instead of a `switch` statement. The `_` arm at the bottom is the default case (like `default` in JS).

Also notice that `get_in_2` returns `Option<&HashMap<...>>` -- you always handle the "not found" case explicitly.

---

## 6. See It In Action: Test Examples

Open `crates/instant-core/tests/store_test.rs` to see the store used in tests. Here is a simplified version of how the test setup works:

```rust
// From crates/instant-core/tests/store_test.rs

use instant_core::store::{transact, create_store, TransactResult};
use instant_core::instatx::tx;
use instant_core::val;

fn setup() -> (Store, AttrsStore) {
    let attrs_store = common::load_zeneca_attrs();
    let store = common::load_zeneca_store(&attrs_store);
    (store, attrs_store)
}

#[test]
fn simple_add() {
    let (store, attrs_store) = setup();
    let id = uuid_v4();

    // Build a transaction: update user with handle "bobby"
    let chunk = tx("users", id.as_str()).update(val!({"handle": "bobby"}));

    // Transform the high-level tx into low-level triple operations
    let tx_ctx = TransformCtx { attrs_store: &attrs_store, schema: None, stores: None };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk]);

    // Apply to the store
    let new_ctx = transact(&store, &attrs_store, &tx_steps);

    // Query to verify
    let result = query_ctx(&new_ctx, val!({"users": {}}));
    let handles = extract_handles(&result);
    assert!(handles.contains(&"bobby".to_string()));
}
```

The test shows the full lifecycle: create a store, add data through a transaction, then query to verify. The `val!` macro makes the JSON-like data easy to read.

---

## 7. Exercises

### Exercise 1: Read the Index Types

Look at the `Store` struct in `crates/instant-core/src/store.rs`. Answer these questions:
1. Why are there three separate indexes (`eav`, `aev`, `vae`) instead of just one?
2. If you wanted to find "all attributes for entity X", which index would you use and why?
3. If you wanted to find "all entities with attribute Y = value Z", which index would you use?

*Hint: Think about which key you are looking up first. The first level of the HashMap is the fastest to search.*

### Exercise 2: Trace a Triple Through the Indexes

Given this triple:
```rust
vec![val!("user-1"), val!("attr-name"), val!("Alice"), val!(1_i64)]
```

Write out what each index looks like after this triple is inserted. Draw the nested HashMap structure:
```
eav: "user-1" -> "attr-name" -> "Alice" -> [the full triple]
aev: ???
vae: ??? (only if this is a ref attribute)
```

### Exercise 3: Build a Value by Hand

Without using the `val!` macro, construct a `Value` representing this JSON:
```json
{"name": "Bob", "scores": [90, 85, 92]}
```

You will need to use `Value::Object`, `BTreeMap`, `Value::Array`, `Value::String`, and `Value::Int`. Check your work by comparing it to what `val!({"name": "Bob", "scores": [90_i64, 85_i64, 92_i64]})` produces.

*Hint: Start with a `BTreeMap::new()` and `.insert()` each key-value pair.*

---

## Summary

| Concept | JavaScript | Rust |
|---------|-----------|------|
| Triple type | `[string, string, any, number]` | `Vec<Value>` |
| Nested map | `Map<string, Map<...>>` | `HashMap<Value, HashMap<...>>` |
| Value type | `any` | `Value` enum (Null, Bool, Int, Float, String, Array, Object) |
| Ordered map | N/A | `BTreeMap<String, Value>` |
| Null check | `if (!x)` | `match x { Some(v) => ..., None => ... }` |
| Deep set | `setInMap(m, [k1, k2, k3], v)` | `map.entry(k1).or_default().entry(k2).or_default().insert(k3, v)` |

**Key takeaway:** The Rust triple store has the exact same architecture as the JS version -- three nested maps indexed by EAV, AEV, and VAE. The difference is that Rust makes every type explicit, uses `Option` instead of `undefined/null`, and requires you to think about who owns each piece of data.

---

**Next lesson:** [Lesson 2: Pattern Matching and the Datalog Engine](02-datalog.md) -- How queries find matching triples using variable bindings.

**Source files referenced:**
- `crates/instant-core/src/store.rs` -- Store type, create_store, get_triples, add_triple
- `crates/instant-core/src/value.rs` -- Value enum, val! macro
- `crates/instant-core/tests/store_test.rs` -- Integration tests
- `reference/client/packages/core/src/store.ts` -- Original JS implementation
