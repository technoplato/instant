# Lesson 3: InstaQL -- JSON Queries to Nested Results

**Time:** 40 minutes
**Difficulty:** Intermediate
**Source files:**
- `crates/instant-core/src/instaql.rs` -- the query compiler (1600+ lines)
- `crates/instant-core/src/attrs.rs` -- attribute catalog
- `crates/instant-core/tests/instaql_test.rs` -- 57 integration tests

**Key Rust concepts:** `serde_json::Value` vs custom `Value`, recursive functions, `Option<T>` and `?`, string types (`&str` / `String`)

---

## 1. What is InstaQL?

InstaQL is InstantDB's query language. Instead of writing SQL strings, you write JSON objects that describe what data you want and how it's related. The query engine compiles this JSON into datalog patterns (Lesson 2), executes them against the triple store (Lesson 1), and assembles the results back into nested JSON.

Here is a simple InstaQL query that fetches all users:

```json
{ "users": {} }
```

And one that fetches users named "joe" along with their bookshelves:

```json
{
  "users": {
    "$": { "where": { "handle": "joe" } },
    "bookshelves": { "books": {} }
  }
}
```

The `$` key holds query options (where, order, limit, offset). Everything else describes nested relationships to fetch.

---

## 2. The Query Pipeline

The comment at the top of `instaql.rs` draws this picture:

```
User query (JSON):
{ "users": { "$": { "where": {"name":"Alice"} } } }
     |
     v  plan()
InstaQL plan nodes (where/join/aggregate)
     |
     v  datalog patterns
[?user-0, attr-id-name, "Alice"]
     |
     v  datalog::query_where()
binding contexts [{?user-0: "uuid-1"}]
     |
     v  resolve + assemble
{ "users": [{ "id":"uuid-1", "name":"Alice" }] }
```

There are four stages:

1. **Parse the JSON query** -- extract where clauses, ordering, pagination, and nested joins
2. **Compile to datalog patterns** -- each where condition becomes a `[entity, attr_id, value, time]` pattern with variables like `?users-0`
3. **Execute against the store** -- the datalog engine (Lesson 2) finds all variable bindings that satisfy the patterns
4. **Assemble results** -- resolve entity IDs back to full objects with all their blob attributes, then recursively process nested joins

### The entry point: `query()`

```rust
// crates/instant-core/src/instaql.rs (line 1584)

pub fn query(ctx: &mut QueryCtx, q: &Value) -> QueryResult {
    let q_obj = match q.as_object() {
        Some(o) => o,
        None => {
            return QueryResult {
                data: Value::Object(BTreeMap::new()),
                page_info: None,
            };
        }
    };

    let mut data = BTreeMap::new();

    for (k, v) in q_obj {
        if k == "$$ruleParams" {
            continue;
        }

        let form = v.as_object().cloned().unwrap_or_default();

        let opts = QueryOneOpts {
            etype: k.clone(),
            form,
            level: 0,
            join: None,
            page_info: ctx.page_info.as_ref().and_then(|pi| pi.get(k)),
        };

        let result_array = query_one(&ctx.store, &mut ctx.attrs_store, &opts);
        data.insert(k.clone(), Value::Array(result_array));
    }

    QueryResult {
        data: Value::Object(data),
        page_info: ctx.page_info.as_ref().map(format_page_info),
    }
}
```

Each top-level key in the query (like `"users"`) becomes a separate `query_one` call. The results are collected into a `BTreeMap` that becomes the response.

---

## 3. The Attribute Catalog

Before we can compile queries, we need to understand attributes. Every piece of data in InstantDB is stored as a triple: `(entity, attribute, value)`. But the query language uses human-friendly names like `"handle"` and `"bookshelves"`, not raw attribute IDs.

The `AttrsStore` (in `attrs.rs`) bridges this gap. It indexes attributes for fast lookup by name:

```rust
// crates/instant-core/src/attrs.rs

pub struct AttrsStore {
    pub attrs: HashMap<String, InstantDBAttr>,

    // Lazy caches (None = not yet computed)
    blob_attrs_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
    primary_keys_cache: Option<HashMap<String, InstantDBAttr>>,
    forward_idents_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
    rev_idents_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
}
```

Each `InstantDBAttr` knows:
- Its **value type** -- `"blob"` (stores a value) or `"ref"` (stores a link to another entity)
- Its **forward identity** -- `(id, etype, label)` like `("attr-123", "users", "handle")`
- Its **reverse identity** -- for ref attrs, the other side of the link (e.g., `("attr-123", "posts", "author")`)
- **Cardinality** -- `"one"` or `"many"`

**Rust concept: Lazy caches with `Option<T>`**

The caches start as `None` and are built on first access. This is a common Rust pattern for deferred computation:

```rust
pub fn blob_attrs(&mut self) -> &HashMap<String, HashMap<String, InstantDBAttr>> {
    if self.blob_attrs_cache.is_none() {
        // Build the index...
        self.blob_attrs_cache = Some(index);
    }
    self.blob_attrs_cache.as_ref().unwrap()
}
```

Notice the method takes `&mut self` -- even though it's conceptually a read operation, building the cache requires mutation. This is a design tradeoff. An alternative would be `RefCell` for interior mutability, but `&mut self` is simpler and makes the mutation explicit.

---

## 4. JS vs Rust: Side-by-Side

### Running a query

**JavaScript (instaql.ts):**
```javascript
function query({ store, pageInfo }, q) {
  const result = {};
  for (const [k, v] of Object.entries(q)) {
    result[k] = queryOne(store, k, v, 0, null, pageInfo?.[k]);
  }
  return { data: result, pageInfo: formatPageInfo(pageInfo) };
}
```

**Rust (instaql.rs):**
```rust
pub fn query(ctx: &mut QueryCtx, q: &Value) -> QueryResult {
    let q_obj = match q.as_object() {
        Some(o) => o,
        None => {
            return QueryResult {
                data: Value::Object(BTreeMap::new()),
                page_info: None,
            };
        }
    };

    let mut data = BTreeMap::new();
    for (k, v) in q_obj {
        let result_array = query_one(&ctx.store, &mut ctx.attrs_store, &opts);
        data.insert(k.clone(), Value::Array(result_array));
    }

    QueryResult {
        data: Value::Object(data),
        page_info: ctx.page_info.as_ref().map(format_page_info),
    }
}
```

Key differences:

| JS | Rust | Why |
|----|------|-----|
| `q` is already an object | Must `match q.as_object()` | `Value` could be any JSON type; Rust forces you to handle the non-object case |
| `result[k] = ...` | `data.insert(k.clone(), ...)` | BTreeMap requires owned keys; `.clone()` copies the string |
| `pageInfo?.[k]` | `ctx.page_info.as_ref().and_then(\|pi\| pi.get(k))` | Optional chaining becomes `Option` method chains |
| Returns `{ data, pageInfo }` | Returns `QueryResult { data, page_info }` | Named struct instead of anonymous object |

### Where clause compilation

**JavaScript:**
```javascript
function valuePat(store, etype, level, label, v) {
  const attr = store.fwdIdentByEtype(etype, label)
    || store.revIdentByEtype(etype, label);
  if (!attr) throw new AttrNotFoundError();
  return [makeVar(etype, level), attr.id, parseValue(attr, v), wildcard("time")];
}
```

**Rust:**
```rust
fn value_attr_pat(
    attrs_store: &mut AttrsStore,
    value_etype: &str,
    value_level: usize,
    value_label: &str,
    v: &Value,
) -> Result<Pat, AttrNotFoundError> {
    let fwd_attr = attrs_store
        .get_attr_by_fwd_ident(value_etype, value_label)
        .cloned();
    let rev_attr = attrs_store
        .get_attr_by_rev_ident(value_etype, value_label)
        .cloned();

    let attr = match fwd_attr.as_ref().or(rev_attr.as_ref()) {
        Some(a) => a,
        None => return Err(AttrNotFoundError),
    };

    Ok(vec![
        Value::from(make_var(value_etype, value_level)),
        Value::from(attr.id.clone()),
        parse_value(attr, v),
        Value::from(wildcard("time")),
    ])
}
```

Key differences:

| JS | Rust | Why |
|----|------|-----|
| `throw new AttrNotFoundError()` | `return Err(AttrNotFoundError)` | **`Result<T, E>`** instead of exceptions |
| `\|\|` for fallback | `.or()` on `Option` | Chaining options explicitly |
| `[makeVar(...), ...]` | `vec![Value::from(...), ...]` | Must wrap strings in `Value::from()` since the vec holds `Value` items |

---

## 5. Key Rust Concepts

### `serde_json::Value` vs the custom `Value` enum

You might wonder: why does this project have its own `Value` type when `serde_json::Value` exists?

The answer is in the triple store. Store indexes use `HashMap<Value, ...>`, which requires keys to implement `Hash` and `Eq`. But `serde_json::Value` contains `f64` floats, and floats in Rust don't implement `Hash` or `Eq` (because `NaN != NaN`).

The custom `Value` solves this with `OrderedFloat`:

```rust
// crates/instant-core/src/value.rs

pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat),   // <-- NaN == NaN, total ordering
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}
```

`OrderedFloat` canonicalizes NaN bit patterns so that all NaNs hash the same way and compare equal. This lets `Value` implement `Hash + Eq + Ord` -- all required for use as HashMap keys.

The `val!` macro lets you write JSON-like literals that produce `Value` instead of `serde_json::Value`:

```rust
let q = val!({"users": {"$": {"where": {"handle": "joe"}}}});
// Type: Value::Object(BTreeMap { "users" => Value::Object(...) })
```

### String types: `&str` vs `String`

You'll see three string types throughout `instaql.rs`:

| Type | Ownership | When to use |
|------|-----------|-------------|
| `&str` | Borrowed reference | Function parameters, temporary views into strings |
| `String` | Owned, heap-allocated | Struct fields, return values, anything that needs to live independently |
| `Value::String(String)` | Owned inside the Value enum | When you need a string that participates in the datalog pattern system |

Example from the code -- `make_var` returns an owned `String` because callers store it:

```rust
fn make_var(etype: &str, level: usize) -> String {
    format!("?{}-{}", etype, level)
}
```

It takes `&str` (borrowed) because it only needs to read the etype, not own it. It returns `String` (owned) because `format!` creates a new heap string.

### `Option<T>` and the `?` operator

InstaQL uses `Option<T>` and `Result<T, E>` extensively for error handling. When an attribute isn't found, the code doesn't panic -- it returns an error that the caller can handle:

```rust
fn id_attr(
    attrs_store: &mut AttrsStore,
    ns: &str,
) -> Result<InstantDBAttr, AttrNotFoundError> {
    attrs_store
        .get_primary_key_attr(ns)  // returns Option<&InstantDBAttr>
        .cloned()                   // Option<InstantDBAttr> (owned copy)
        .ok_or(AttrNotFoundError)   // converts None to Err(AttrNotFoundError)
}
```

The `?` operator propagates errors up the call chain. In functions that return `Result`, `?` means "if this is `Err`, return early with that error":

```rust
fn default_where(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
) -> Result<Vec<Pat>, AttrNotFoundError> {
    Ok(vec![eid_where(attrs_store, etype, level)?])
    //                                          ^ if eid_where returns Err,
    //                                            default_where returns Err too
}
```

This replaces try/catch in JS. The key insight: in Rust, error handling is visible in the type signature. If a function can fail, its return type says so.

### Recursive functions

Queries can be nested arbitrarily deep (`users -> bookshelves -> books -> ...`). The query engine handles this with recursion. The `query_one` function calls itself for each nested join:

```
query_one("users", level=0)
  -> resolves user entities
  -> finds "bookshelves" sub-query in the form
  -> calls query_one("bookshelves", level=1, join=<ref pattern>)
       -> resolves bookshelf entities
       -> finds "books" sub-query
       -> calls query_one("books", level=2, join=<ref pattern>)
```

The `level` parameter ensures variable names don't collide across nesting depths: `?users-0`, `?bookshelves-1`, `?books-2`.

---

## 6. Walkthrough: Tracing a Real Query

Let's trace the query `{"users": {"$": {"where": {"handle": "joe"}}}}` through the pipeline, using the zeneca test dataset.

### Step 1: Parse the top-level query

`query()` iterates over the top-level keys. It finds `"users"` and calls `query_one` with:
- `etype = "users"`
- `form = {"$": {"where": {"handle": "joe"}}}`
- `level = 0`
- `join = None`

### Step 2: Build the WHERE patterns

The `make_where` function extracts the `$` clause and finds `{"handle": "joe"}`. It calls `parse_where` which processes each key-value pair:

For `"handle": "joe"`:
1. Split the key by `.` -- path is `["handle"]`
2. Look up the attribute: `attrs_store.get_attr_by_fwd_ident("users", "handle")` returns the attr with id `"attr-handle-id"`
3. Build the pattern: `[?users-0, "attr-handle-id", "joe", ?_time-0]`

The default WHERE also adds an identity pattern: `[?users-0, "attr-id-id", ?users-0, ?_time-1]` (ensures we only match real entities).

### Step 3: Build the datalog query

The patterns and find clause become a DatalogQuery:
```
find: [?users-0, ?time-0]
where: [
  [?users-0, "attr-handle-id", "joe", ?_time-0],
  [?users-0, "attr-id-id",     ?users-0, ?_time-1]
]
```

### Step 4: Execute against the store

The datalog engine (from Lesson 2) scans the triple store and finds all bindings where the patterns match. It returns something like:
```
[{ "?users-0": "uuid-joe-123", "?time-0": 1234567 }]
```

### Step 5: Resolve entities to objects

For each binding, the engine looks up the entity `"uuid-joe-123"` and fetches all its blob attributes (handle, email, fullName, createdAt, id). The result:

```json
{ "id": "uuid-joe-123", "handle": "joe", "email": "joe@instantdb.com", ... }
```

### Step 6: Return

The final result:
```json
{
  "users": [
    { "id": "uuid-joe-123", "handle": "joe", "email": "joe@instantdb.com", ... }
  ]
}
```

### See it in the tests

From `instaql_test.rs`:

```rust
#[test]
fn simple_where() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "joe"}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe"]);
}
```

And a more complex query with nested joins, ordering, and pagination:

```rust
#[test]
fn where_and() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "and": [
                {"bookshelves.books.title": "The Count of Monte Cristo"},
                {"bookshelves.books.title": "Antifragile"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["nicolegf", "stopa"]);
}
```

This query says: "find users who have BOTH 'The Count of Monte Cristo' AND 'Antifragile' on their bookshelves." The dot notation `bookshelves.books.title` is compiled into a chain of ref patterns that traverse the relationship graph.

---

## 7. Exercises

### Exercise 1: Read the test output

Run the InstaQL test suite and look at the test names:

```bash
cargo test --test instaql_test -- --list
```

Pick three tests that interest you, then run them individually:

```bash
cargo test --test instaql_test simple_where -- --nocapture
```

For each test, find the query in `instaql_test.rs` and predict what the result will be before looking at the assertion. Write down:
- What entity type is being queried?
- What WHERE filters are applied?
- What nested relationships are requested?

### Exercise 2: Add a where clause variant

The zeneca dataset has users with handles: `"alex"`, `"joe"`, `"nicolegf"`, `"stopa"`.

In `instaql_test.rs`, add a new test that queries for users whose `fullName` starts with a specific letter using the `$like` operator. Your test should:

1. Use the `run_query` helper (look at existing tests for the pattern)
2. Use a `$like` query with a `%` wildcard
3. Assert on the expected handles

Hint: look at the `where_like_percent` test for the syntax.

### Exercise 3: Trace the `$isNull` path

The code has special handling for `$isNull` queries -- they compile to a different kind of datalog pattern. Find the `$isNull` handling in `value_attr_pat` (around line 422 of instaql.rs) and trace what happens for this query:

```rust
val!({"users": {"$": {"where": {"email": {"$isNull": true}}}}})
```

Answer these questions:
1. What does the generated pattern look like? (Hint: it uses a special `$isNull` object in the pattern value position)
2. Why can't `$isNull` use the normal pattern format?
3. Find the test in `instaql_test.rs` that exercises this path. What does it assert?

---

## Key Takeaways

- **InstaQL compiles JSON to datalog** -- the same compilation-then-execution pattern used by SQL databases, but operating on triples instead of tables
- **`Option<T>` and `Result<T, E>`** replace null checks and try/catch -- errors are values, not control flow exceptions
- **The custom `Value` enum** exists because triple store indexes need `Hash + Eq + Ord`, which `serde_json::Value` cannot provide
- **`&str` for parameters, `String` for storage** -- a recurring pattern in Rust function signatures
- **Recursive query processing** handles arbitrarily nested relationship traversals, with `level` tracking preventing variable name collisions

**Next lesson:** [Mutations (InstaML)](04-instaml.md) -- how `tx("users", id).update({name: "Alice"})` gets transformed into low-level triple operations.
