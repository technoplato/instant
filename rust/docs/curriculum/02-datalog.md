# Lesson 2: Pattern Matching and the Datalog Engine

**Difficulty:** Intermediate
**Prerequisites:** [Lesson 1: How the EAV Triple Store Works](01-triple-store.md)
**Estimated reading time:** 35 minutes

---

## What You Will Learn

- What Datalog is and how it queries a triple store
- How variables like `?e` get bound to actual values
- How Rust's `match` replaces JS `switch` and `typeof` checks
- How **iterators** with `.filter()`, `.map()`, and `.collect()` work in Rust
- How Rust **closures** compare to JS arrow functions
- What `Vec<HashMap<Value, Value>>` means as a "list of binding contexts"

---

## 1. What Is Datalog?

In Lesson 1, you learned that InstantDB stores everything as triples: `(entity, attribute, value)`. But how do you ask questions like "What movies did Arnold Schwarzenegger star in?"

You cannot answer that with a single triple lookup. You need to:
1. Find the entity ID for "Arnold Schwarzenegger"
2. Find all movies where that entity appears in the "cast" attribute
3. Look up the "title" attribute for each of those movies

This is where **Datalog** comes in. Datalog is a pattern-matching query language. You write patterns with **variables** (prefixed with `?`), and the engine finds all triples that match those patterns, threading variable bindings from one pattern to the next.

Here is that Arnold query as Datalog patterns:

```
[?arnoldId,  "name-attr",  "Arnold Schwarzenegger"]   -- find Arnold's entity ID
[?movieId,   "cast-attr",  ?arnoldId]                 -- find movies with Arnold
[?movieId,   "title-attr", ?movieTitle]                -- get each movie's title
```

The engine processes these patterns left to right. After the first pattern, `?arnoldId` is bound to Arnold's entity ID. The second pattern uses that binding to find matching movies, binding `?movieId` for each one. The third pattern uses `?movieId` to look up titles.

---

## 2. Variables and Bindings

A **variable** is any string that starts with `?`. A **context** (also called a binding map) is a dictionary that maps variables to their current values.

The process works like this:

1. Start with an empty context: `{}`
2. For each pattern, find all triples in the store that match
3. When a variable is unbound, bind it to the matching triple's value
4. When a variable is already bound, check that the bound value matches
5. If everything matches, produce a new context with the additional bindings
6. If anything fails to match, discard that path

After all patterns are processed, you have a list of contexts. Each context represents one complete set of answers.

For the Arnold query, you might end up with:
```
Context 1: { ?arnoldId: "person-123", ?movieId: "movie-456", ?movieTitle: "The Terminator" }
Context 2: { ?arnoldId: "person-123", ?movieId: "movie-789", ?movieTitle: "Predator" }
Context 3: { ?arnoldId: "person-123", ?movieId: "movie-012", ?movieTitle: "Terminator 2" }
```

---

## 3. The JavaScript Version

Open `reference/client/packages/core/src/datalog.js` to follow along.

The JS datalog engine is about 115 lines. Here are the key functions:

### Checking for Variables

```javascript
// reference/client/packages/core/src/datalog.js

function isVariable(x) {
  return typeof x === 'string' && x.startsWith('?');
}
```

### Matching a Pattern Against a Triple

```javascript
function matchPart(patternPart, triplePart, context) {
  if (!context) return null;                 // already failed
  if (typeof patternPart === 'object') {
    if (isArgsMap(patternPart)) return context;  // filter already applied
    return null;
  }
  const matcher = matcherForPatternPart(patternPart);
  return matcher(patternPart, triplePart, context);
}

function matchVariable(variable, triplePart, context) {
  if (context.hasOwnProperty(variable)) {
    const bound = context[variable];         // already bound -- check it matches
    return matchPart(bound, triplePart, context);
  }
  return { ...context, [variable]: triplePart };  // bind the variable
}

export function matchPattern(pattern, triple, context) {
  return pattern.reduce((context, patternPart, idx) => {
    const triplePart = triple[idx];
    return matchPart(patternPart, triplePart, context);
  }, context);
}
```

Notice:
- `context` is a plain object (`{}`) -- variables are keys, bound values are values
- `null` represents a failed match
- `{ ...context, [variable]: triplePart }` spreads the context and adds a new binding
- `typeof` is used to distinguish strings from objects at runtime

### The Query Pipeline

```javascript
export function querySingle(store, pattern, context) {
  return relevantTriples(store, pattern, context)
    .map((triple) => matchPattern(pattern, triple, context))
    .filter((x) => x);   // remove nulls (failed matches)
}

export function queryWhere(store, patterns, contexts = [{}]) {
  return patterns.reduce((contexts, pattern) => {
    return queryPattern(store, pattern, contexts);
  }, contexts);
}

export function query(store, { find, where }) {
  const contexts = queryWhere(store, where);
  return contexts.map((context) => actualize(context, find));
}
```

The flow is: `query` calls `queryWhere`, which processes each pattern through `queryPattern`, which calls `querySingle` for each existing context. The result is a list of binding contexts, which `actualize` then projects into the requested `find` variables.

---

## 4. The Rust Version

Open `crates/instant-core/src/datalog.rs` to follow along.

### Checking for Variables

**JavaScript:**
```javascript
function isVariable(x) {
  return typeof x === 'string' && x.startsWith('?');
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

pub fn is_variable(v: &Value) -> bool {
    v.as_str().map_or(false, |s| s.starts_with('?'))
}
```

In JS, `typeof x === 'string'` checks the runtime type. In Rust, `Value` is an enum, so `v.as_str()` returns `Option<&str>` -- it is `Some("?movieId")` if the value is a string, or `None` otherwise. The `.map_or(false, |s| ...)` pattern means "if it is `None`, return `false`; if it is `Some(s)`, run the closure."

This is your first Rust **closure**: `|s| s.starts_with('?')`. It works like a JS arrow function `(s) => s.startsWith('?')`.

| JavaScript | Rust |
|-----------|------|
| `(x) => x + 1` | `\|x\| x + 1` |
| `(x, y) => x + y` | `\|x, y\| x + y` |
| `(x) => { return x + 1; }` | `\|x\| { x + 1 }` |

The main difference: JS arrow functions use `=>`, Rust closures use `||` (pipes around the parameters).

### The Binding Context Type

In JS, a context is a plain object: `{ "?movieId": 200, "?directorId": 100 }`.

In Rust, it is a **`HashMap<Value, Value>`** -- a map from variable names to their bound values:

```rust
let mut ctx = HashMap::new();
ctx.insert(val!("?movieId"), val!(200_i64));
ctx.insert(val!("?directorId"), val!(100_i64));
```

A list of contexts (multiple possible matches) is `Vec<HashMap<Value, Value>>`.

### Matching a Pattern Part

**JavaScript:**
```javascript
function matchVariable(variable, triplePart, context) {
  if (context.hasOwnProperty(variable)) {
    const bound = context[variable];
    return matchPart(bound, triplePart, context);
  }
  return { ...context, [variable]: triplePart };
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

fn match_part(
    pattern_part: &Value,
    triple_part: &Value,
    context: &HashMap<Value, Value>,
) -> Option<HashMap<Value, Value>> {
    if pattern_part.is_object() {
        if is_args_map(pattern_part) {
            return Some(context.clone());
        }
        return None;
    }

    if is_variable(pattern_part) {
        if let Some(bound) = context.get(pattern_part) {
            // Already bound: check that the bound value matches
            match_part(bound, triple_part, context)
        } else {
            // Unbound: bind it
            let mut new_ctx = context.clone();
            new_ctx.insert(pattern_part.clone(), triple_part.clone());
            Some(new_ctx)
        }
    } else {
        // Exact value matching
        if *pattern_part == *triple_part {
            Some(context.clone())
        } else {
            None
        }
    }
}
```

Key differences from the JS version:

1. **`Option` instead of null.** Where JS returns `null` for a failed match, Rust returns `None`. Where JS returns a context object, Rust returns `Some(context)`. The **`Option<T>`** type forces you to handle both cases -- the compiler will not let you forget.

2. **`context.clone()`** instead of `{ ...context }`. In JS, the spread operator creates a shallow copy. In Rust, `.clone()` creates a deep copy. This is necessary because Rust's ownership rules mean you cannot just spread a borrowed reference -- you must create an owned copy.

3. **`if let Some(bound) = context.get(pattern_part)`** is Rust's way of saying "if this key exists in the map, bind its value to `bound`." It combines a map lookup with **pattern matching** in a single expression.

### Matching a Full Pattern Against a Triple

**JavaScript:**
```javascript
export function matchPattern(pattern, triple, context) {
  return pattern.reduce((context, patternPart, idx) => {
    const triplePart = triple[idx];
    return matchPart(patternPart, triplePart, context);
  }, context);
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

pub fn match_pattern(
    pattern: &[Value],
    triple: &[Value],
    context: &HashMap<Value, Value>,
) -> Option<HashMap<Value, Value>> {
    let mut ctx = context.clone();
    for (i, pattern_part) in pattern.iter().enumerate() {
        let triple_part = match triple.get(i) {
            Some(t) => t,
            None => return None,
        };
        ctx = match match_part(pattern_part, triple_part, &ctx) {
            Some(c) => c,
            None => return None,
        };
    }
    Some(ctx)
}
```

The JS version uses `.reduce()`, threading the context through each pattern part. The Rust version uses a `for` loop with early returns.

Notice `pattern.iter().enumerate()` -- this is Rust's equivalent of JS's `.reduce()` with an index. **`.iter()`** creates an **iterator** over the slice, and **`.enumerate()`** wraps each item as `(index, &value)`.

The double `match` pattern here is common in Rust. Each `match` handles the success/failure case explicitly. If the triple is too short (`None` from `.get(i)`) or the pattern does not match (`None` from `match_part`), we return `None` immediately.

### The Query Pipeline: Iterators in Action

This is where Rust's **iterator** system shines. Here is `query_single`:

**JavaScript:**
```javascript
export function querySingle(store, pattern, context) {
  return relevantTriples(store, pattern, context)
    .map((triple) => matchPattern(pattern, triple, context))
    .filter((x) => x);
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

pub fn query_single(
    store: &Store,
    pattern: &[Value],
    context: &HashMap<Value, Value>,
) -> Vec<HashMap<Value, Value>> {
    relevant_triples(store, pattern, context)
        .iter()
        .filter_map(|triple| match_pattern(pattern, triple, context))
        .collect()
}
```

This introduces two important Rust concepts:

**`.filter_map()`** combines `.map()` and `.filter()` in one step. The closure returns `Option<T>` -- `Some(value)` values are kept, `None` values are discarded. This is the Rust way to do `.map().filter(x => x)` from JS.

**`.collect()`** consumes the iterator and builds a collection from it. Rust iterators are *lazy* -- nothing happens until you `.collect()`. The type of collection is inferred from the return type (`Vec<HashMap<Value, Value>>`).

### queryWhere: Threading Contexts Through Patterns

**JavaScript:**
```javascript
export function queryWhere(store, patterns, contexts = [{}]) {
  return patterns.reduce((contexts, pattern) => {
    return queryPattern(store, pattern, contexts);
  }, contexts);
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

pub fn query_where(
    store: &Store,
    patterns: &[Value],
    contexts: Option<Vec<HashMap<Value, Value>>>,
) -> Vec<HashMap<Value, Value>> {
    let mut current = contexts.unwrap_or_else(|| vec![HashMap::new()]);
    for pattern in patterns {
        current = query_pattern(store, pattern, &current);
    }
    current
}
```

Where JS uses `.reduce()`, Rust uses a `for` loop with a mutable accumulator. The `contexts` parameter is `Option<Vec<...>>` instead of a default argument -- Rust does not have default parameters, so `Option` plus `.unwrap_or_else()` serves the same purpose.

`vec![HashMap::new()]` creates a vector with one element: an empty HashMap. This is the "start with one empty context" equivalent of JS's `[{}]`.

### The Full Query: Actualize and Project

The final step replaces variables in the `find` clause with their bound values:

**JavaScript:**
```javascript
function actualize(context, find) {
  if (Array.isArray(find)) {
    return find.map((findPart) => actualize(context, findPart));
  }
  return isVariable(find) ? context[find] : find;
}

export function query(store, { find, where }) {
  const contexts = queryWhere(store, where);
  return contexts.map((context) => actualize(context, find));
}
```

**Rust:**
```rust
// crates/instant-core/src/datalog.rs

fn actualize(context: &HashMap<Value, Value>, find: &Value) -> Value {
    if let Some(arr) = find.as_array() {
        Value::Array(arr.iter().map(|f| actualize(context, f)).collect())
    } else if is_variable(find) {
        context.get(find).cloned().unwrap_or(Value::Null)
    } else {
        find.clone()
    }
}

pub fn query(store: &Store, q: &DatalogQuery) -> Vec<Vec<Value>> {
    let contexts = query_where(store, &q.where_clauses, None);
    contexts
        .iter()
        .map(|ctx| {
            q.find
                .iter()
                .map(|f| actualize(ctx, f))
                .collect()
        })
        .collect()
}
```

Notice the nested `.iter().map().collect()` pattern. The outer iterator maps over contexts, the inner iterator maps over find variables. Each `.collect()` builds a `Vec`. The return type is `Vec<Vec<Value>>` -- a list of rows, where each row is a list of projected values.

**`.cloned()`** after `context.get(find)` converts `Option<&Value>` to `Option<Value>` by cloning the inner value. Without it, you would have a borrowed reference that might not live long enough.

---

## 5. See It In Action: Test Examples

Open `crates/instant-core/tests/datalog_test.rs` and `crates/instant-core/src/datalog.rs` (the inline tests at the bottom).

### Finding a Movie's Director

```rust
// From crates/instant-core/src/datalog.rs -- inline tests

#[test]
fn query_projects_find_variables() {
    let (store, _, _) = setup_movies();

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?directorName")],
            where_clauses: vec![
                val!(["?movieId", "a-title", "The Terminator"]),
                val!(["?movieId", "a-director", "?directorId"]),
                val!(["?directorId", "a-name", "?directorName"]),
            ],
        },
    );

    assert_eq!(results, vec![vec![val!("James Cameron")]]);
}
```

Walk through this step by step:
1. Pattern 1 `["?movieId", "a-title", "The Terminator"]` -- finds the entity with title "The Terminator", binds `?movieId`
2. Pattern 2 `["?movieId", "a-director", "?directorId"]` -- uses bound `?movieId` to find the director entity, binds `?directorId`
3. Pattern 3 `["?directorId", "a-name", "?directorName"]` -- uses bound `?directorId` to find the name, binds `?directorName`
4. The `find` clause projects out just `?directorName`: `"James Cameron"`

### Finding All Movies With a Given Actor

```rust
// From crates/instant-core/src/datalog.rs -- inline tests

#[test]
fn query_movies_with_arnold() {
    let (store, _, _) = setup_movies();

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?movieTitle")],
            where_clauses: vec![
                val!(["?arnoldId", "a-name", "Arnold Schwarzenegger"]),
                val!(["?movieId", "a-cast", "?arnoldId"]),
                val!(["?movieId", "a-title", "?movieTitle"]),
            ],
        },
    );

    let mut titles: Vec<String> = results
        .iter()
        .filter_map(|r| r[0].as_str().map(String::from))
        .collect();
    titles.sort();

    assert_eq!(titles, vec!["Predator", "Terminator 2", "The Terminator"]);
}
```

This returns multiple results because Arnold appears in multiple movies. Each match produces a separate context, and `query` projects the title from each one.

### Pattern Matching Tests

```rust
// From crates/instant-core/tests/datalog_test.rs

#[test]
fn match_pattern_binds_and_matches() {
    let result = match_pattern(
        &[val!("?movieId"), val!("movie/director"), val!("?directorId")],
        &[val!(200_i64), val!("movie/director"), val!(100_i64)],
        &{
            let mut ctx = HashMap::new();
            ctx.insert(val!("?movieId"), val!(200_i64));
            ctx
        },
    );
    assert!(result.is_some());
    let ctx = result.unwrap();
    assert_eq!(ctx.get(&val!("?movieId")), Some(&val!(200_i64)));
    assert_eq!(ctx.get(&val!("?directorId")), Some(&val!(100_i64)));
}
```

This test starts with `?movieId` already bound to `200`. The pattern matches because:
- `?movieId` is bound to `200`, and the triple's entity is `200` -- match
- `"movie/director"` is a literal that matches exactly -- match
- `?directorId` is unbound, so it gets bound to `100` -- new binding

```rust
#[test]
fn match_pattern_fails_on_mismatch() {
    let result = match_pattern(
        &[val!("?movieId"), val!("movie/director"), val!("?directorId")],
        &[val!(200_i64), val!("movie/director"), val!(100_i64)],
        &{
            let mut ctx = HashMap::new();
            ctx.insert(val!("?movieId"), val!(202_i64));  // 202, not 200!
            ctx
        },
    );
    assert!(result.is_none());  // Failed -- 202 != 200
}
```

This test shows a failed match. `?movieId` is bound to `202` but the triple has `200` in the entity position. The function returns `None`.

---

## 6. Key Rust Concepts Summary

### 6.1 Pattern Matching with `match`

Rust's `match` is the workhorse of this module. It is used for:
- Checking Option values: `match result { Some(v) => ..., None => ... }`
- String dispatch: `match idx { "ea" => ..., "a" => ..., _ => ... }`
- Chaining fallible operations: extracting a value, then checking if it matches

Compared to JS `switch`, Rust `match` is:
- **Exhaustive** -- the compiler rejects your code if you miss a case
- **Expression-based** -- it returns a value, so you can use it in assignments
- **Pattern-aware** -- you can destructure values in the match arms

### 6.2 Iterators: `.iter()`, `.filter_map()`, `.collect()`

The iterator chain pattern appears throughout the datalog engine:

```rust
// Get triples, try to match each one, keep only successes
relevant_triples(store, pattern, context)
    .iter()                  // create an iterator over the Vec
    .filter_map(|triple|     // transform + filter in one step
        match_pattern(pattern, triple, context)
    )
    .collect()               // build the result Vec
```

In JavaScript, `.map()` and `.filter()` execute immediately and create intermediate arrays. In Rust, iterators are **lazy** -- `.iter()`, `.filter_map()`, and `.map()` just build up a chain of operations. Nothing runs until `.collect()` (or another *consuming* method) pulls values through the chain. This avoids allocating intermediate collections.

### 6.3 Closures in Rust vs JS Arrow Functions

| JavaScript | Rust | Notes |
|-----------|------|-------|
| `(x) => x + 1` | `\|x\| x + 1` | Single expression |
| `(x) => { return x + 1; }` | `\|x\| { x + 1 }` | Block body (last expression is returned) |
| Arrow captures vars by reference | Closures can borrow (`&`), mutably borrow (`&mut`), or take ownership (`move`) | Rust makes capture explicit |

When you write `|triple| match_pattern(pattern, triple, context)`, the closure **borrows** `pattern` and `context` from the surrounding scope. The Rust compiler figures out automatically whether it needs a shared borrow (`&`) or a mutable one (`&mut`).

### 6.4 `Vec<HashMap<Value, Value>>` -- Lists of Binding Contexts

This type appears everywhere in the datalog engine. Read it as: "a list of dictionaries, where each dictionary maps variable names to their bound values."

- `Vec<...>` -- a growable list (like JS `Array`)
- `HashMap<Value, Value>` -- a dictionary (like JS `Map` or `{}`)
- The keys are `Value::String("?movieId")`, the values are whatever the variable was bound to

Each element in the Vec represents one possible set of bindings. Multiple elements mean the query matched in multiple ways.

---

## 7. Exercises

### Exercise 1: Trace a Query by Hand

Given these triples in the store:
```
["e1", "name-attr", "Alice"]
["e2", "name-attr", "Bob"]
["e1", "age-attr",  30]
["e2", "age-attr",  25]
```

Trace through `query_where` with these patterns:
```rust
vec![
    val!(["?id", "name-attr", "Bob"]),
    val!(["?id", "age-attr", "?age"]),
]
```

Write out the context after each pattern is processed. What is the final result?

### Exercise 2: Write a Datalog Query

Using the movie test data from `crates/instant-core/src/datalog.rs` (the `setup_movies` function), write a `DatalogQuery` that finds the names of all directors who directed a movie released in 1987. Your query should:
1. Find all movies with year 1987
2. Follow the director relationship
3. Project the director's name

*Hint: You will need three `where_clauses` patterns.*

### Exercise 3: Implement a Helper Function

The datalog module has a `query_from_value` convenience function that accepts a `Value` object instead of a `DatalogQuery` struct:

```rust
pub fn query_from_value(store: &Store, q: &Value) -> Vec<Vec<Value>> {
    let find = q.get("find").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let where_clauses = q.get("where").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let dq = DatalogQuery { find, where_clauses };
    query(store, &dq)
}
```

Using the same approach, write a function `query_count` that returns the *number* of results instead of the results themselves. Then write a function `query_first` that returns only the first result (as `Option<Vec<Value>>`).

*Hint: Look at how `query` returns `Vec<Vec<Value>>`, then use `.len()` and `.into_iter().next()` on the result.*

---

## Summary

| Concept | JavaScript | Rust |
|---------|-----------|------|
| Variable check | `typeof x === 'string' && x.startsWith('?')` | `v.as_str().map_or(false, \|s\| s.starts_with('?'))` |
| Binding context | `{}` (plain object) | `HashMap<Value, Value>` |
| Failed match | `null` | `None` |
| Successful match | `{ ...context, [var]: val }` | `Some(new_ctx)` after `.insert()` |
| Map + filter | `.map().filter(x => x)` | `.filter_map(\|x\| ...)` |
| Reduce | `.reduce((acc, x) => ..., init)` | `for` loop with `let mut acc = init` |
| Default argument | `contexts = [{}]` | `Option<Vec<...>>` + `.unwrap_or_else()` |
| Build collection | implicit (arrays) | `.collect()` (lazy iterators) |

**Key takeaway:** The Rust datalog engine is a direct port of the JS version with the same algorithm. The differences are all about Rust's type system: `Option` instead of `null`, explicit `HashMap` types instead of dynamic objects, and lazy iterators instead of eager array methods. The pattern-matching logic is identical -- find triples, try to match, extend bindings, thread contexts through patterns.

---

**Previous lesson:** [Lesson 1: How the EAV Triple Store Works](01-triple-store.md)
**Next lesson:** [Lesson 3: InstaQL Queries](03-instaql.md) -- How user-facing queries compile down to Datalog patterns.

**Source files referenced:**
- `crates/instant-core/src/datalog.rs` -- query, query_where, match_pattern, actualize
- `crates/instant-core/tests/datalog_test.rs` -- Integration tests with movie fixture data
- `reference/client/packages/core/src/datalog.js` -- Original JS implementation
