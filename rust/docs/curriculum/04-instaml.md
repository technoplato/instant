# Lesson 4: InstaML -- Mutations and Transforms

**Time:** 35 minutes
**Difficulty:** Intermediate
**Source files:**
- `crates/instant-core/src/instatx.rs` -- transaction builder API
- `crates/instant-core/src/instaml.rs` -- transform pipeline
- `crates/instant-core/tests/instaml_test.rs` -- 31 integration tests

**Key Rust concepts:** Builder pattern, `match` exhaustiveness, `Vec<Vec<Value>>`, lifetime annotations

---

## 1. What is InstaML?

InstaML is InstantDB's mutation layer. Where InstaQL (Lesson 3) reads data, InstaML writes it. The system has two halves:

- **instatx** -- the transaction builder API that users interact with. Produces high-level operations like "update user's name to Alice"
- **instaml** -- the transform engine that converts those high-level operations into low-level triple store operations like "add-triple entity-id attr-id value"

The split mirrors the JS SDK exactly. Users write this:

```rust
tx("users", user_id).update(val!({"name": "Alice"}))
```

And the transform engine turns it into:

```
["add-triple", "user-uuid", "attr-id-for-name", "Alice"]
["add-triple", "user-uuid", "attr-id-for-id",   "user-uuid"]
```

These low-level steps are what the server and optimistic client updates both consume.

---

## 2. The tx() Builder

### JS Proxy pattern vs Rust builder

In JavaScript, InstantDB uses a Proxy object for an elegant DSL:

```javascript
// JavaScript -- uses Proxy magic
tx.users[id].update({ name: "Alice" })
tx.users[id].link({ posts: postId })
tx.users[id].delete()
```

The `tx` object is a Proxy that intercepts property access (`tx.users`) and bracket access (`[id]`), dynamically constructing the operation. This is possible because JavaScript objects are dynamic dictionaries.

Rust has no Proxy objects. Struct fields are defined at compile time. So the Rust port uses the **builder pattern** -- a common Rust idiom where you chain method calls to construct a value:

```rust
// Rust -- uses builder pattern
tx("users", id).update(val!({"name": "Alice"}))
tx("users", id).link(val!({"posts": post_id}))
tx("users", id).delete()
```

The header comment in `instatx.rs` captures this directly:

```
//! │  JS Proxy style:          Rust builder style:       │
//! │  ─────────────────        ─────────────────────     │
//! │  tx.users[id]             tx("users", id)           │
//! │    .update({...})           .update(val!({...}))    │
```

### How the builder works

The `tx()` function creates a `TransactionChunk` with no operations. Each builder method consumes `self` and returns it, enabling chaining:

```rust
// crates/instant-core/src/instatx.rs

pub fn tx(etype: &str, id: impl Into<Value>) -> TransactionChunk {
    TransactionChunk {
        ops: Vec::new(),
        etype: etype.to_string(),
        id: id.into(),
    }
}

#[derive(Debug, Clone)]
pub struct TransactionChunk {
    pub ops: Vec<Op>,
    pub etype: String,
    id: Value,
}
```

Each operation method follows the same pattern -- append to `ops`, return `self`:

```rust
impl TransactionChunk {
    pub fn update(mut self, args: Value) -> Self {
        self.ops.push(vec![
            Value::from("update"),
            Value::from(self.etype.as_str()),
            self.id(),
            args,
        ]);
        self
    }

    pub fn delete(mut self) -> Self {
        self.ops.push(vec![
            Value::from("delete"),
            Value::from(self.etype.as_str()),
            self.id(),
            Value::Object(BTreeMap::new()),
        ]);
        self
    }
}
```

**Rust concept: Builder pattern with `mut self`**

Notice the methods take `mut self` (not `&mut self`). This means each method **consumes** the chunk and returns a new one. This is called a "consuming builder" and enables chaining without needing a separate `.build()` step:

```rust
let chunk = tx("users", "user-1")
    .create(val!({"name": "Alice"}))   // consumes, returns Self
    .link(val!({"posts": "post-1"}))   // consumes again, returns Self
    .update(val!({"name": "Alice Smith"})); // final result
```

After this chain, `chunk.ops` has 3 operations. Each method took ownership, mutated the ops vec, and passed ownership along.

---

## 3. Operations (Ops)

An `Op` is a `Vec<Value>` -- an array like `["action", "etype", "id", "args"]`. The supported operations are:

| Operation | What it does | Example |
|-----------|-------------|---------|
| `create` | New entity with mode=create | `["create", "users", "uuid-1", {"name": "Alice"}]` |
| `update` | Set attributes on entity | `["update", "users", "uuid-1", {"handle": "joe"}]` |
| `merge` | Deep merge nested objects | `["merge", "users", "uuid-1", {"prefs": {"theme": "dark"}}]` |
| `delete` | Remove entity | `["delete", "users", "uuid-1", {}]` |
| `link` | Create ref between entities | `["link", "users", "uuid-1", {"posts": "post-uuid"}]` |
| `unlink` | Remove ref between entities | `["unlink", "users", "uuid-1", {"posts": "post-uuid"}]` |

**Rust concept: Why not an enum?**

You might expect the action to be an enum:

```rust
enum Action { Create, Update, Merge, Delete, Link, Unlink }
```

In fact, the codebase uses `Vec<Value>` for the op format because it needs to be serialized to JSON for the wire protocol. The ops travel between client and server as JSON arrays. Using an enum would require a conversion layer in both directions.

Instead, the dispatch happens in `to_tx_steps`:

```rust
// crates/instant-core/src/instaml.rs (line 693)

match action {
    "merge"  => expand_deep_merge(ctx, etype, eid, obj, opts),
    "create" => expand_create(ctx, etype, eid, obj),
    "update" => expand_update(ctx, etype, eid, obj, opts),
    "link"   => expand_link(ctx.attrs_store, etype, eid, obj),
    "unlink" => expand_unlink(ctx.attrs_store, etype, eid, obj),
    "delete" => expand_delete(ctx.attrs_store, etype, eid),
    "ruleParams" | "rule-params" => expand_rule_params(ctx.attrs_store, etype, eid, obj),
    _ => panic!("unsupported action: {}", action),
}
```

**Rust concept: Match exhaustiveness**

When you match on an enum, the Rust compiler guarantees you handle every variant -- missing one is a compile error. With string matching, you lose that guarantee and need a `_` catch-all. This is a tradeoff: wire-format compatibility vs compile-time safety.

However, the action-checking functions *do* use exhaustive pattern matching through `matches!`:

```rust
fn is_obj_action(action: &str) -> bool {
    matches!(action, "create" | "update" | "merge" | "link" | "unlink")
}

fn is_ref_action(action: &str) -> bool {
    matches!(action, "link" | "unlink")
}
```

The `matches!` macro returns `true` if the value matches any of the listed patterns. It's a clean alternative to `action == "link" || action == "unlink"`.

---

## 4. Lookup Refs

Sometimes you don't know an entity's UUID but you know a unique attribute value (like an email address). Lookup refs solve this:

```rust
// Instead of:
tx("users", "some-uuid-you-need-to-know").update(val!({"handle": "joe"}))

// You can write:
tx("users", lookup("email", "joe@test.com")).update(val!({"handle": "joe"}))
```

The `lookup` function encodes the attribute and value into a special string:

```rust
// crates/instant-core/src/instatx.rs

pub fn lookup(attribute: &str, value: impl Into<Value>) -> Value {
    let v: Value = value.into();
    let json_str = serde_json::to_string(&v).unwrap_or_default();
    Value::from(format!("lookup__{}__{}", attribute, json_str))
}
// lookup("email", "joe@test.com") => "lookup__email__\"joe@test.com\""
```

And `parse_lookup` reverses it:

```rust
pub fn parse_lookup(v: &Value) -> Option<(String, Value)> {
    let s = v.as_str()?;                    // None if not a string
    let rest = s.strip_prefix("lookup__")?; // None if no prefix
    let idx = rest.find("__")?;             // None if no separator
    let attr = &rest[..idx];
    let val_json = &rest[idx + 2..];
    let val: Value = serde_json::from_str(val_json).ok()?; // None if invalid JSON
    Some((attr.to_string(), val))
}
```

**Rust concept: The `?` operator on `Option`**

Every line with `?` can return `None` early. Without `?`, you'd need nested `match` or `if let` for each step. Compare:

```rust
// Without ? -- deeply nested
fn parse_lookup(v: &Value) -> Option<(String, Value)> {
    if let Some(s) = v.as_str() {
        if let Some(rest) = s.strip_prefix("lookup__") {
            if let Some(idx) = rest.find("__") {
                // ... keep going
            }
        }
    }
    None
}

// With ? -- flat and readable
fn parse_lookup(v: &Value) -> Option<(String, Value)> {
    let s = v.as_str()?;
    let rest = s.strip_prefix("lookup__")?;
    let idx = rest.find("__")?;
    // ...
}
```

---

## 5. The Transform Pipeline

The `transform` function is the core of InstaML. It takes high-level `TransactionChunk`s and produces low-level tx steps:

```rust
// crates/instant-core/src/instaml.rs (line 1447)

pub fn transform(ctx: &TransformCtx, chunks: &[TransactionChunk]) -> Vec<Vec<Value>> {
    // 1. Extract all ops from all chunks
    let ops: Vec<Op> = chunks.iter().flat_map(|c| get_ops(c).to_vec()).collect();

    // 2. Create missing attrs
    let (new_attrs, add_attr_tx_steps) =
        create_missing_attrs(ctx.attrs_store, ctx.schema, &ops);

    // 3. Build a new context with the updated attrs store
    let new_ctx = TransformCtx {
        attrs_store: &new_attrs,
        schema: ctx.schema,
        stores: ctx.stores,
    };

    // 4. Expand each op to tx steps
    let tx_steps: Vec<Vec<Value>> = ops.iter()
        .flat_map(|op| to_tx_steps(&new_ctx, op))
        .collect();

    // 5. Return add-attr steps + expanded tx steps
    let mut result = add_attr_tx_steps;
    result.extend(tx_steps);
    result
}
```

Four phases:

1. **Flatten** -- collect all ops from all chunks into one list
2. **Create missing attrs** -- if you reference an attribute that doesn't exist in the catalog, create it optimistically (with `isUnsynced: true`)
3. **Expand** -- convert each high-level op into low-level steps
4. **Combine** -- prepend any `add-attr` steps, then the expanded steps

**Rust concept: `flat_map` and iterators**

`flat_map` is used twice. It maps each item to a collection and flattens the results:

```rust
// Each chunk has multiple ops. flat_map collects them all into one Vec.
let ops: Vec<Op> = chunks.iter()
    .flat_map(|c| get_ops(c).to_vec())
    .collect();
```

This is equivalent to JS `chunks.flatMap(c => getOps(c))`.

**Rust concept: Lifetime annotations in `TransformCtx`**

```rust
pub struct TransformCtx<'a> {
    pub attrs_store: &'a AttrsStore,
    pub schema: Option<&'a InstantSchemaDef>,
    pub stores: Option<&'a [Option<&'a Store>]>,
}
```

The `'a` lifetime says: "this context borrows data that lives at least as long as `'a`." The compiler uses this to guarantee the context never outlives the data it references. Without lifetimes, Rust couldn't verify that `attrs_store` is still valid when the context is used.

### Walkthrough: Update transform

Let's trace `tx("books", "book-uuid").update(val!({"title": "New Title"}))` through the pipeline.

**Phase 1: Extract ops**

The chunk has one op: `["update", "books", "book-uuid", {"title": "New Title"}]`

**Phase 2: Create missing attrs**

The transform checks if `books/title` exists in the attrs catalog. In the zeneca dataset it does, so no new attrs are created.

If it *didn't* exist, the transform would create an `add-attr` step:

```json
["add-attr", {
  "id": "new-uuid",
  "value-type": "blob",
  "cardinality": "one",
  "forward-identity": ["fwd-uuid", "books", "title"],
  "isUnsynced": true
}]
```

**Phase 3: Expand**

`to_tx_steps` dispatches to `expand_update`, which:

1. Removes null values from the args (Rust's `Value::Null` stands in for JS `undefined`)
2. Resolves lookups in the entity id (not needed here -- it's a plain UUID)
3. Generates an `add-triple` for the `id` attribute (every update writes the entity's id)
4. Generates an `add-triple` for each field in the args

Result:
```
["add-triple", "book-uuid", "attr-id-for-id",    "book-uuid"]
["add-triple", "book-uuid", "attr-id-for-title", "New Title"]
```

**See it in the tests:**

```rust
// crates/instant-core/tests/instaml_test.rs

#[test]
fn simple_update_transform() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).update(val!({"title": "New Title"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let books_title_id = attr_map.get("books/title")
        .expect("books/title attr not found");

    assert_eq!(result.len(), 2);

    let has_title_step = result.iter().any(|step| {
        step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(books_title_id.as_str())
            && step[3].as_str() == Some("New Title")
    });
    assert!(has_title_step, "Should have add-triple for title");
}
```

### Link and Unlink

Links are ref attributes -- they connect two entities. The transform resolves which side of the relationship to write:

```rust
fn expand_link(attrs: &AttrsStore, etype: &str, eid_a: &Value, obj: &Value) -> Vec<Vec<Value>> {
    let mut add_triples = Vec::new();

    if let Some(map) = obj.as_object() {
        for (label, eid_or_eids) in map {
            let fwd_attr = get_attr_by_fwd_ident_name(attrs, etype, label);
            let rev_attr = get_attr_by_rev_ident_name(attrs, etype, label);

            // ... for each target eid:
            let tx_step = if let Some(fa) = fwd_attr {
                // Forward link: entity-a has ref to entity-b
                vec![
                    Value::from("add-triple"),
                    extract_lookup(attrs, etype, eid_a),
                    Value::String(fa.id.clone()),
                    extract_lookup(attrs, rev_etype, eid_b),
                ]
            } else if let Some(ra) = rev_attr {
                // Reverse link: entity-b has ref to entity-a
                vec![
                    Value::from("add-triple"),
                    extract_lookup(attrs, fwd_etype, eid_b),
                    Value::String(ra.id.clone()),
                    extract_lookup(attrs, etype, eid_a),
                ]
            } else {
                panic!("No forward or reverse attr found for {}.{}", etype, label);
            };
            add_triples.push(tx_step);
        }
    }
    // ...
}
```

The key insight: a link between users and bookshelves can be expressed from either side. The attribute catalog tells us which entity is the "owner" of the ref attribute.

### Delete

Delete is the simplest transform -- one op in, one step out:

```rust
fn expand_delete(attrs: &AttrsStore, etype: &str, eid: &Value) -> Vec<Vec<Value>> {
    let lookup = extract_lookup(attrs, etype, eid);
    vec![vec![
        Value::from("delete-entity"),
        lookup,
        Value::from(etype),
    ]]
}
```

---

## 6. JS vs Rust: Full Comparison

### The Proxy pattern (JS only)

```javascript
// JavaScript -- tx is a Proxy that intercepts everything
const tx = new Proxy({}, {
  get(_, etype) {
    return new Proxy({}, {
      get(_, id) {
        return {
          update(args) { return ["update", etype, id, args]; },
          delete()     { return ["delete", etype, id, {}]; },
          link(args)   { return ["link",   etype, id, args]; },
          // ...
        };
      }
    });
  }
});

// Usage: tx.users["uuid-1"].update({ name: "Alice" })
//          ^^^^^  ^^^^^^^^^  ^^^^^^
//          Proxy  Proxy      method
```

### The builder pattern (Rust)

```rust
// Rust -- explicit builder with typed methods
pub fn tx(etype: &str, id: impl Into<Value>) -> TransactionChunk {
    TransactionChunk {
        ops: Vec::new(),
        etype: etype.to_string(),
        id: id.into(),
    }
}

impl TransactionChunk {
    pub fn update(mut self, args: Value) -> Self { /* ... */ }
    pub fn delete(mut self) -> Self { /* ... */ }
    pub fn link(mut self, args: Value) -> Self { /* ... */ }
    // ...
}

// Usage: tx("users", "uuid-1").update(val!({"name": "Alice"}))
//        ^^                    ^^^^^^
//        function              method
```

| Aspect | JS Proxy | Rust Builder |
|--------|----------|-------------|
| Entity type | Dynamic property access | String parameter |
| Entity ID | Dynamic bracket access | Parameter to `tx()` |
| Operations | Methods on inner proxy | Methods on `TransactionChunk` |
| Chaining | Not supported (returns array) | Supported via consuming `self` |
| Type safety | None (any string accepted) | Compile-time method checking |
| Discoverability | No IDE autocomplete | Full autocomplete on methods |

The Rust builder actually has an advantage: you can chain multiple operations in a single expression, and the compiler catches typos in method names.

---

## 7. Exercises

### Exercise 1: Read the transform output

Run the InstaML tests and inspect the output:

```bash
cargo test --test instaml_test -- --list
```

Then run the `simple_update_transform` test with output:

```bash
cargo test --test instaml_test simple_update_transform -- --nocapture
```

Now add a `println!("{:#?}", result)` to the test (after the `transform` call) and run it again. Examine the output:
- How many `add-triple` steps are generated for a single `.update()` call?
- Why is there always an extra step for the `id` attribute?

### Exercise 2: Build a multi-op transaction

In `instaml_test.rs`, add a new test that creates a user, links them to a bookshelf, and updates their handle -- all in one chained transaction:

```rust
#[test]
fn multi_op_transaction() {
    let attrs_store = setup();
    let user_id = uuid_v4();
    let shelf_id = uuid_v4();

    let ops = tx("users", user_id.as_str())
        .create(val!({"handle": "newuser", "email": "new@test.com"}))
        .link(/* fill this in -- link to bookshelves */)
        .update(val!({"handle": "updateduser"}));

    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Assert: how many steps should there be?
    // Hint: create generates add-triples with mode=create,
    //       link generates add-triple for the ref,
    //       update generates add-triples without mode
    println!("Steps: {:#?}", result);
    assert!(result.len() > 4, "Should have multiple tx steps");
}
```

Fill in the `link` call and figure out the correct assertion count.

### Exercise 3: Trace the auto-attr creation path

One of the most interesting features of InstaML is optimistic attribute creation. When you reference an attribute that doesn't exist in the catalog, the transform creates it on the fly.

Look at the `optimistically_adds_attrs_if_they_dont_exist` test in `instaml_test.rs`:

```rust
let ops = tx("books", test_id.as_str()).update(val!({"newAttr": "New Title"}));
```

Trace through the code to answer:
1. Where in `create_missing_attrs` (around line 1048 of instaml.rs) does the code detect that `newAttr` doesn't exist?
2. What properties does the auto-created attribute have? (Look at `create_object_attr`)
3. Why is `isUnsynced: true` set on the new attribute?
4. What happens when this transaction reaches the server -- does the server also create the attribute?

Hint: The `isUnsynced` flag tells the server that this attribute was created optimistically by the client and needs to be confirmed or replaced with a server-authoritative version.

---

## Key Takeaways

- **Builder pattern replaces JS Proxies** -- Rust can't intercept arbitrary property access, so explicit builder methods provide the same functionality with better type safety
- **`transform()` is a pure function** -- it takes immutable inputs and returns new data, making it easy to test and reason about
- **Auto-attr creation** enables optimistic mutations -- the client doesn't need to wait for the server to acknowledge new attributes before using them
- **`Vec<Vec<Value>>`** is the universal format for tx steps -- simple, serializable, and processable by both client and server
- **Lifetimes in `TransformCtx<'a>`** prove at compile time that borrowed data outlives the context -- no dangling references possible

**Next lesson:** [Reactor & WebSocket](05-reactor.md) -- how the client maintains a real-time connection, sends mutations, and processes server events.
