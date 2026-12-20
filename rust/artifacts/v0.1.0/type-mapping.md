# JS to Rust Type Mapping -- rust-instantdb v0.1.0

Comprehensive mapping of every significant upstream type from the InstantDB
JavaScript client SDK (`reference/client/packages/core/src/`) to its Rust
equivalent in `crates/instant-core/src/` and `crates/instant-client/src/`.


---

## 1. Primitive Types

| JS type | Rust type | Notes |
|---------|-----------|-------|
| `string` | `String` | Owned UTF-8 string. `&str` used for borrows. |
| `number` (integer) | `i64` (via `Value::Int`) | JS has no integer type; Rust distinguishes int/float. |
| `number` (float) | `f64` (via `Value::Float(OrderedFloat)`) | Wrapped in `OrderedFloat` for total ordering + hashing. |
| `boolean` | `bool` | Direct mapping. |
| `null` | `Value::Null` | Single `Null` variant in the `Value` enum. |
| `undefined` | `Value::Null` or `Option::None` | Rust has no `undefined`. Struct fields that can be absent use `Option<T>`. Semantically-null values map to `Value::Null`. |
| `any` | `Value` enum or `serde_json::Value` | See section 2. |


---

## 2. The Core Value Type

The single most important mapping. JS uses dynamic `any` throughout its
triple store and query engine. Rust replaces this with an explicit tagged union.

### JS -- implicit `any`

```typescript
// store.ts
type Triple = [string, string, any, number];
```

Values can be strings, numbers, booleans, null, arrays, or objects. They are
compared with `===` and used as Map keys (by reference identity).

### Rust -- `Value` enum

```
File: crates/instant-core/src/value.rs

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

**Why the Rust approach differs:**

| Problem in JS | Rust solution |
|----------------|---------------|
| `any` means no compile-time checking | `Value` enum forces exhaustive matching |
| `number` conflates int and float | Separate `Int(i64)` and `Float(OrderedFloat)` variants; cross-type `PartialEq` so `Int(3) == Float(3.0)` |
| JS Maps allow any key type via reference identity | `Value` implements `Eq + Hash + Ord` so it can be a `HashMap` key; `OrderedFloat` wraps `f64` with canonical NaN handling |
| No serialization boundary | `Value` implements `Serialize + Deserialize` and round-trips through `serde_json::Value` |
| Object key order is insertion-order | `BTreeMap<String, Value>` for deterministic sorted key order |

The `val!` macro provides JSON-like literal syntax: `val!({"name": "Alice", "age": 30})`.


---

## 3. Collection Types

| JS type | Rust type | Location | Notes |
|---------|-----------|----------|-------|
| `Array<T>` | `Vec<T>` | everywhere | Standard growable array |
| `Map<K, V>` | `HashMap<K, V>` | store, attrs | JS Maps use reference equality for object keys; Rust HashMaps use `Eq + Hash` |
| `Map<string, Map<string, Map<any, Triple>>>` (3-level nested) | `Index3 = HashMap<Value, HashMap<Value, HashMap<Value, Triple>>>` | `store.rs` | Triple store indexes (EAV, AEV, VAE) |
| `Set<T>` | `HashSet<T>` | `instaml.rs` | Used for `addedIds`, action sets |
| `Record<string, T>` / plain `{}` objects | `HashMap<String, T>` or `BTreeMap<String, Value>` | attrs, schema | `HashMap` for runtime lookups, `BTreeMap` inside `Value::Object` |
| `Object.entries(obj)` | `.iter()` or `.into_iter()` on maps | everywhere | Standard Rust iterator protocol |


---

## 4. Domain Types -- Triple Store

### Triple

| | JS | Rust |
|---|---|---|
| **Type** | `type Triple = [string, string, any, number]` | `pub type Triple = Vec<Value>` |
| **File** | `store.ts:7` | `store.rs:21` |
| **Shape** | `[entity_id, attr_id, value, created_at]` | Same 4-element Vec |
| **Named alt** | none | `triple.rs` also defines `type Triple = (Value, Value, Value, Value)` as a tuple form |

**Why Vec instead of tuple:** The JS code frequently slices, spreads, and dynamically
indexes triples (`triple[0]`, `triple[2]`). A `Vec<Value>` preserves this flexibility
while still being type-safe at the element level.

### Store

| | JS | Rust |
|---|---|---|
| **Type** | `type Store = { eav, aev, vae, useDateObjects, cardinalityInference }` | `pub struct Store { eav, aev, vae, cardinality_inference, use_date_objects }` |
| **File** | `store.ts:17-23` | `store.rs:28-37` |
| **Index type** | `Map<string, Map<string, Map<any, Triple>>>` | `Index3 = HashMap<Value, HashMap<Value, HashMap<Value, Triple>>>` |

**Key differences:**

- JS uses `Map` (reference-identity keys). Rust uses `HashMap<Value, ...>` where `Value` has proper `Eq + Hash`.
- JS mutates the store in-place via the `mutative` library (structural sharing). Rust creates new stores via `create_store` -- no interior mutability needed because ownership transfers.
- Rust renames `cardinalityInference` to `cardinality_inference` and `useDateObjects` to `use_date_objects` (snake_case).

### TransactResult

| | JS | Rust |
|---|---|---|
| **Type** | `{ store: Store; attrsStore: AttrsStore }` (inline return) | `pub struct TransactResult { pub store: Store, pub attrs_store: AttrsStore }` |
| **File** | `store.ts:895` (return of `transact`) | `store.rs:40-43` |

**Why a named struct:** JS returns an anonymous `{ store, attrsStore }`. Rust needs
a concrete named type for function return signatures.


---

## 5. Domain Types -- Attributes

### InstantDBAttr

| | JS | Rust |
|---|---|---|
| **Type** | `type InstantDBAttr = { id, 'value-type', cardinality, 'forward-identity', ... }` | `pub struct InstantDBAttr { pub id, pub value_type, pub cardinality, pub forward_identity, ... }` |
| **File** | `attrTypes.ts:13-29` | `attrs.rs:24-105` |
| **Identity** | `'forward-identity': InstantDBIdent` where `InstantDBIdent = [id, etype, label]` | `forward_identity: (String, String, String)` |
| **Booleans** | `'unique?': boolean`, `'index?': boolean` | `unique: bool`, `index: bool` (serde renames: `#[serde(rename = "unique?")]`) |
| **Optionals** | `'reverse-identity'?: InstantDBIdent \| null \| undefined` | `reverse_identity: Option<(String, String, String)>` |

**Key differences:**

- JS uses kebab-case keys with `?` suffixes (`'unique?'`, `'checked-data-type'`). Rust uses snake_case fields with `#[serde(rename = "...")]` annotations for wire-format compatibility.
- JS `InstantDBIdent = [id, etype, label]` (a 3-element array). Rust uses `(String, String, String)` tuple -- same structure, but typed.
- Rust adds convenience methods: `is_blob()`, `is_ref()`, `has_ea()`, `fwd_etype()`, `fwd_label()`, `rev_etype()`, `rev_label()`. JS uses standalone functions (`isBlob(attr)`, `isRef(attr)`, `hasEA(attr)`).

### AttrsStore

| | JS | Rust |
|---|---|---|
| **Type** | `class AttrsStoreClass implements AttrsStore` | `pub struct AttrsStore` |
| **File** | `store.ts:48-165` | `attrs.rs:152-386` |
| **Backing map** | `attrs: Record<string, InstantDBAttr>` (JS object) | `attrs: HashMap<String, InstantDBAttr>` |
| **Lazy caches** | Private nullable fields (`_blobAttrs: Map \| null`) with getter properties | `Option<HashMap<...>>` fields, computed on first access |
| **Cache type** | `Map<string, Map<string, InstantDBAttr>>` | `HashMap<String, HashMap<String, InstantDBAttr>>` |
| **Mutation** | `addAttr()`, `deleteAttr()`, `updateAttr()` methods + `resetAttrIndexes()` | Same methods + `reset_indexes()` |

**Why not a trait:** JS defines an `AttrsStore` interface and an `AttrsStoreClass`
implementation. Rust uses a single concrete struct -- there is only one
implementation needed, and Rust's ownership model makes interface-based polymorphism
less necessary here.

### Ident

| | JS | Rust |
|---|---|---|
| **Type** | `type InstantDBIdent = [id, etype, label]` (3-element array) | `pub type Ident = (String, String, String)` |
| **File** | `attrTypes.ts:5` | `attrs.rs:15` |


---

## 6. Domain Types -- Queries (InstaQL)

### Query function signature

| | JS | Rust |
|---|---|---|
| **Function** | `export default function query({ store, attrsStore, pageInfo, aggregate }, q)` | `pub fn query(ctx: &mut QueryCtx, q: &Value) -> QueryResult` |
| **File** | `instaql.ts:913-952` | `instaql.rs` |
| **Input** | Destructured object + query value | `QueryCtx` struct + `&Value` reference |
| **Output** | `{ data, pageInfo?, aggregate? }` inline object | `QueryResult { data: Value, page_info: Option<Value> }` |

### QueryCtx

| | JS | Rust |
|---|---|---|
| **Type** | `{ store: Store; attrsStore: AttrsStore; pageInfo?: any; aggregate?: any }` (inline) | `pub struct QueryCtx { pub store: Store, pub attrs_store: AttrsStore, pub page_info: Option<Value> }` |
| **File** | `instaql.ts:914-924` | `instaql.rs:26-30` |

**Why a named struct:** JS destructures an anonymous object parameter.
Rust requires a concrete type and benefits from naming it explicitly.

### Pattern types

| JS | Rust | Notes |
|----|------|-------|
| `type Pat = [string \| any, string, string \| any, string \| number]` | `type Pat = Vec<Value>` | Uniform Value-based representation |
| `type OrPat = { or: { patterns, joinSym } }` | `Value::Object({"or": ...})` | Encoded as a Value object rather than a dedicated type |
| `type AndPat = { and: { patterns, joinSym } }` | `Value::Object({"and": ...})` | Same encoding approach |
| `type FullPat = Pat \| OrPat \| AndPat` | `Value` (array or object) | Discriminated by structure at runtime |

**Why Value instead of dedicated enums:** The datalog engine operates on `Value`
throughout. Using the same type for patterns avoids conversion at the boundary
between InstaQL pattern generation and datalog evaluation.


---

## 7. Domain Types -- Datalog

### DatalogQuery

| | JS | Rust |
|---|---|---|
| **Type** | `{ find: Value[], where: Value[] }` (implicit shape) | `pub struct DatalogQuery { pub find: Vec<Value>, pub where_clauses: Vec<Value> }` |
| **File** | used implicitly in `instaql.ts` | `datalog.rs:20-23` |

**Why a named struct:** JS passes `{ find, where }` as an anonymous object. Rust
names it explicitly. `where` is a Rust keyword, so the field is `where_clauses`.

### Key datalog functions

| JS function | Rust function | File |
|-------------|---------------|------|
| `query(store, dq)` in datalog.ts | `pub fn query(store: &Store, q: &DatalogQuery)` | `datalog.rs:251` |
| `matchPattern(pattern, triple, context)` | `pub fn match_pattern(pattern, triple, context)` | `datalog.rs:104` |
| `querySingle(store, pattern, context)` | `pub fn query_single(store, pattern, context)` | `datalog.rs:158` |
| `queryWhere(store, patterns, contexts)` | `pub fn query_where(store, patterns, contexts)` | `datalog.rs:231` |

**Context type:** JS uses `Object` (a plain JS object as a variable-binding map).
Rust uses `HashMap<Value, Value>` -- variable names are `Value::String("?x")` keys,
bound values are `Value` values.


---

## 8. Domain Types -- Transactions (InstaTX)

### TransactionChunk

| | JS | Rust |
|---|---|---|
| **Type** | `interface TransactionChunk<Schema, EntityName> { __ops, __etype, create(), update(), ... }` | `pub struct TransactionChunk { pub ops: Vec<Op>, pub etype: String, id: Value }` |
| **File** | `instatx.ts:28-134` | `instatx.rs:31-35` |
| **Construction** | `tx.users[id].update({...})` via Proxy objects | `tx("users", id).update(val!({...}))` builder pattern |
| **Chaining** | Returns new `TransactionChunk` via Proxy `get` trap | Returns `self` (consuming builder pattern) |
| **Generic params** | `<Schema, EntityName>` for type-safe attrs/links | None -- uses runtime `Value` for flexibility |

**Why builder instead of Proxy:** Rust has no Proxy mechanism. The `tx()` function
returns a `TransactionChunk` with builder methods (`.create()`, `.update()`,
`.link()`, `.unlink()`, `.delete()`, `.merge()`, `.rule_params()`). Each method
consumes `self` and returns `Self`, enabling chaining.

### Op

| | JS | Rust |
|---|---|---|
| **Type** | `type Op = [Action, EType, Id \| LookupRef, Args, Opts?]` | `pub type Op = Vec<Value>` |
| **File** | `instatx.ts:26` | `instatx.rs:13` |

**Why Vec<Value>:** JS ops are heterogeneous tuples with optional trailing elements.
A `Vec<Value>` preserves this shape without needing an enum for every combination.

### Lookup

| JS | Rust | Notes |
|----|------|-------|
| `lookup(attribute, value): string` | `lookup(attribute, value) -> Value` | Both produce `"lookup__attr__json"` strings |
| `isLookup(k: string): boolean` | `is_lookup(v: &Value) -> bool` | Checks `starts_with("lookup__")` |
| `parseLookup(k: string): LookupRef` | `parse_lookup(v: &Value) -> Option<(String, Value)>` | Returns `Option` instead of assuming success |

### ETypeChunk / TxChunk (schema-typed wrappers)

| JS | Rust | Notes |
|----|------|-------|
| `type ETypeChunk<Schema, EntityName>` | Not ported | JS uses Proxy-based index access (`tx.users["id"]`). Rust uses `tx("users", "id")` directly. |
| `type TxChunk<Schema>` | Not ported | Same reason -- the Proxy-based namespace resolution has no Rust equivalent. |


---

## 9. Domain Types -- Mutations (InstaML)

### TransformCtx

| | JS | Rust |
|---|---|---|
| **Type** | `type Ctx = { stores?, attrsStore, schema?, useDateObjects? }` | `pub struct TransformCtx<'a> { pub attrs_store: &'a AttrsStore, pub schema: Option<&'a InstantSchemaDef>, pub stores: Option<&'a [Option<&'a Store>]> }` |
| **File** | `instaml.ts:248-253` | `instaml.rs:25-30` |

**Why lifetimes:** JS can freely alias objects. Rust's `TransformCtx` borrows
the attrs store, schema, and stores without owning them, requiring explicit
lifetime parameters.

### AttrMapping

| | JS | Rust |
|---|---|---|
| **Type** | `type AttrMapping = { attrIdMap: Record<string, string>, refSwapAttrIds: Set<string> }` | Not a separate type; handled inline |
| **File** | `instaml.ts:20-23` | -- |

### TXStep

| | JS | Rust |
|---|---|---|
| **Type** | `type TXStep = any[]` | `Vec<Value>` (or `Vec<Vec<Value>>` for step lists) |
| **File** | `instaml.ts:25` | used throughout `instaml.rs` |


---

## 10. Domain Types -- Schema

### InstantSchemaDef

| | JS | Rust |
|---|---|---|
| **Type** | `class InstantSchemaDef<Entities, Links, Rooms>` | `pub struct InstantSchemaDef { entities, links }` |
| **File** | `schemaTypes.ts:400-439` | `schema.rs:137-140` |
| **Generics** | Three type params: `Entities`, `Links`, `Rooms` | None -- uses `HashMap<String, EntityDef>` and `HashMap<String, LinkDef>` |
| **Rooms** | Included in schema (`rooms: Rooms`) | Not in schema struct (rooms handled at client level) |

**Why no generics:** JS generics here are purely for TypeScript type inference at
compile time (they carry no runtime data). Rust schema definitions use runtime
`HashMap`s with string keys. Type safety is enforced through the `AttrDef` and
`LinkDef` structs rather than through generic type parameters.

### EntityDef

| | JS | Rust |
|---|---|---|
| **Type** | `class EntityDef<Attrs, Links, AsType>` | `pub struct EntityDef { pub attrs: HashMap<String, AttrDef> }` |
| **File** | `schemaTypes.ts:110-123` | `schema.rs:106-108` |
| **Generics** | Three type params for compile-time type narrowing | None |

### DataAttrDef

| | JS | Rust |
|---|---|---|
| **Type** | `class DataAttrDef<ValueType, IsRequired, IsIndexed, IsUnique>` | `pub struct AttrDef { value_type, unique, indexed, required }` |
| **File** | `schemaTypes.ts:4-77` | `schema.rs:17-23` |
| **Builder** | `.optional()`, `.unique()`, `.indexed()` return new class instances with different type params | `.optional()`, `.unique()`, `.indexed()` mutate `self` and return `Self` |
| **Factory** | JS: `i.string()`, `i.number()`, etc. | Rust: `attr_string()`, `attr_number()`, `attr_boolean()`, `attr_date()`, `attr_json()`, `attr_any()` |

### LinkDef

| | JS | Rust |
|---|---|---|
| **Type** | `type LinkDef<Entities, FwdEntity, FwdAttr, FwdCardinality, RevEntity, RevAttr, RevCardinality>` | `pub struct LinkDef { pub forward: LinkSide, pub reverse: LinkSide }` |
| **File** | `schemaTypes.ts:153-175` | `schema.rs:124-128` |
| **Generics** | Seven type parameters | None -- uses `LinkSide` struct with string fields |

### LinkSide (Rust-only)

```rust
// schema.rs:116-121
pub struct LinkSide {
    pub on: String,           // entity name
    pub has: String,          // "one" or "many"
    pub label: String,        // relation label
    pub on_delete: Option<String>,
}
```

JS encodes this inline in the `LinkDef` type as `{ on, label, has, onDelete? }`.
Rust extracts it to a named struct for clarity.

### LinkIndex

| | JS | Rust |
|---|---|---|
| **Type** | `LinkIndex` (used from `utils/linkIndex.ts`) | `pub type LinkIndex = HashMap<String, HashMap<String, LinkInfo>>` |
| **File** | `utils/linkIndex.ts` | `schema.rs:163` |
| **Entry type** | `{ isSingular: boolean, ... }` | `pub struct LinkInfo { is_forward, is_singular, link }` |


---

## 11. Error Types

### JS: throw-based errors

```typescript
// InstantError.ts
class InstantError extends Error { hint?, traceId? }

// instaql.ts
class AttrNotFoundError extends Error { ... }

// Various: throw new Error("...")
```

### Rust: Result-based errors

```rust
// crates/instant-client/src/error.rs
pub enum ClientError {
    WebSocket(tokio_tungstenite::tungstenite::Error),
    ConnectionClosed,
    NotConnected,
    AttrsNotReady,
    AuthFailed(String),
    ServerError(String),
    Json(serde_json::Error),
    Timeout(String),
    Other(String),
}

pub type Result<T> = std::result::Result<T, ClientError>;
```

| JS pattern | Rust pattern | Notes |
|------------|--------------|-------|
| `throw new Error(msg)` | `return Err(ClientError::Other(msg))` | Errors propagate via `Result`, not unwinding |
| `throw new InstantError(msg, hint, traceId)` | `ClientError::ServerError(msg)` | Hint/traceId not yet surfaced in Rust |
| `catch (e) { if (e instanceof AttrNotFoundError) ... }` | `match result { Err(AttrNotFoundError) => ... }` | Internal sentinel type in `instaql.rs` |
| `console.warn(...)` | `eprintln!` or `tracing::warn!` | Warnings, not errors |

**Why `thiserror`:** The `#[derive(Error)]` macro from `thiserror` generates
`Display` and `From` implementations. This lets `?` propagate WebSocket, JSON,
and other errors automatically through the `ClientError` enum.


---

## 12. Async Patterns

### Promise to Future

| JS | Rust | Notes |
|----|------|-------|
| `async function f(): Promise<T>` | `async fn f() -> Result<T>` | Rust async fns return `impl Future<Output = Result<T>>` |
| `await promise` | `.await` | Same keyword, different mechanics (Rust futures are lazy) |
| `Promise.resolve(x)` | `async { Ok(x) }` or `futures::future::ready(Ok(x))` | Immediately-resolved futures |

### Callback to Stream

| JS | Rust | Notes |
|----|------|-------|
| `subscribe(q, callback)` | `subscribe(q) -> QueryStream` | JS passes a callback invoked on each update. Rust returns a `Stream` that yields values. |
| `EventEmitter.on("event", handler)` | `mpsc::UnboundedReceiver<T>` or `watch::Receiver<T>` | Tokio channels replace event emitters |
| `removeQuery(q)` / unsubscribe | `unsubscribe(q)` or drop the `QueryStream` | Dropping the stream handle triggers cleanup |

### QueryStream

| | JS | Rust |
|---|---|---|
| **Type** | Callback-based: `subscribe(q, (result) => { ... })` | `pub struct QueryStream` implementing `futures::Stream<Item = Value>` |
| **File** | `framework.ts` / React hooks | `async_api.rs` |
| **Mechanism** | Reactor calls registered callbacks on store change | `watch::Receiver<Option<Value>>` polled via `Stream` trait |

### PresenceStream / TopicStream

| | JS | Rust |
|---|---|---|
| **Type** | Callback: `room.subscribe(opts, callback)` | `PresenceStream` / `TopicStream` wrapping `watch::Receiver` / `mpsc::UnboundedReceiver` |
| **File** | `presence.ts` | `async_api.rs`, `rooms.rs` |

### Channel mappings

| JS construct | Rust construct | Used for |
|-------------|----------------|----------|
| `EventEmitter` / `onmessage` | `mpsc::UnboundedReceiver<ServerMessage>` | WebSocket incoming messages |
| Reactor callback registry | `watch::Sender<Option<Value>>` + `watch::Receiver` | Query subscription updates |
| `onPresenceUpdate` callback | `watch::Receiver<Option<Value>>` (PresenceStream) | Presence changes |
| `onTopicMessage` callback | `mpsc::UnboundedReceiver<Value>` (TopicStream) | Topic broadcasts |
| `Deferred` (utils/Deferred.ts) | `tokio::sync::oneshot::Sender/Receiver` | One-shot async results (e.g. transact confirmation) |


---

## 13. Connection and Reactor

### Connection

| | JS | Rust |
|---|---|---|
| **Type** | `interface Connection<T extends Conn>` | `pub trait Transport` + `pub struct NativeTransport` |
| **File** | `Connection.ts` | `connection.rs` |
| **Transport** | WebSocket or SSE (`type Conn = EventSourceType \| WebSocket`) | WebSocket only (`tokio-tungstenite`) |
| **Send** | `connection.send(msg)` synchronous | `async fn send(&self, msg: ClientMessage) -> Result<()>` |
| **Reconnect** | Custom backoff logic | `pub struct Backoff` with exponential backoff |

**Why trait-based:** The `Transport` trait allows swapping the WebSocket
implementation (e.g. for testing with a mock transport). JS achieves this
via duck typing on the `Conn` union type.

### ConnectionConfig

| | JS | Rust |
|---|---|---|
| **Type** | Various config objects passed to Reactor constructor | `pub struct ConnectionConfig { app_id, ws_uri, refresh_token, admin_token }` |
| **File** | spread across `framework.ts`, `coreTypes.ts` | `connection.rs` |

### Reactor

| | JS | Rust |
|---|---|---|
| **Type** | `class Reactor` (in `framework.ts`, not a separate file) | `pub struct Reactor` wrapping `Arc<RwLock<ReactorState>>` |
| **File** | `framework.ts` | `reactor.rs` |
| **State** | Class fields (mutable) | `ReactorState` behind `RwLock` for concurrent access |
| **Threading** | Single-threaded (JS event loop) | Multi-threaded (tokio runtime, Arc + locks) |

**Key structural difference:** JS Reactor is a single-threaded class that
mutates its own state directly. Rust Reactor wraps its state in `Arc<RwLock<ReactorState>>`
to allow the WebSocket reader task and the public API to access state concurrently.

### ReactorState internals

| JS field | Rust field | Type mapping |
|----------|-----------|--------------|
| `_queries: Map<hash, QuerySub>` | `queries: HashMap<String, QuerySub>` | String-keyed map of subscriptions |
| `_pendingMutations: Map<eventId, ...>` | `pending_mutations: Vec<PendingMutation>` | Vec for FIFO ordering |
| `attrs` / `_attrsStore` | `attrs_store: Option<AttrsStore>` | Optional until `InitOk` arrives |
| `_currentStore` | `server_store: Option<store::Store>` | Base store before optimistic updates |
| `_rooms: Map<key, RoomState>` | `rooms: HashMap<String, RoomState>` | Room presence + topic state |


---

## 14. Protocol Messages

### ClientMessage

| | JS | Rust |
|---|---|---|
| **Type** | `SendMessageData = { 'client-event-id': string, [key: string]: any }` | `pub enum ClientMessage { Init{...}, AddQuery{...}, Transact{...}, ... }` |
| **File** | `Connection.ts:33-35` | `protocol.rs:16-` |

**Why enum instead of open object:** JS sends messages as plain objects with an `op` field.
Rust uses a `#[serde(tag = "op")]` tagged enum -- each variant is a distinct message type
with typed fields. This catches protocol errors at compile time.

### ServerMessage

| | JS | Rust |
|---|---|---|
| **Type** | `MessageData = { op: string, [key: string]: any }` | `pub enum ServerMessage { InitOk{...}, AddQueryOk{...}, Refresh{...}, Error{...}, ... }` |
| **File** | `Connection.ts:27-30` | `protocol.rs` |

Both use serde `tag = "op"` for JSON serialization.


---

## 15. Client API Surface

### InstantAsync (primary client)

| JS method | Rust method | Notes |
|-----------|-------------|-------|
| `db.query(q)` | `client.query(&q).await` | One-shot query, returns `Result<Value>` |
| `db.queryOnce(q)` | same as above | JS distinguishes `query` (live) from `queryOnce` (one-shot). Rust `query` is one-shot; `subscribe` is live. |
| `db.transact([tx...])` | `client.transact_chunks(&chunks).await` | Takes `&[TransactionChunk]` instead of array of chunk values |
| `db.subscribeQuery(q, cb)` | `client.subscribe(&q).await -> QueryStream` | Returns a `Stream` instead of taking a callback |
| `db.auth` | `client.auth` | `Auth` struct with `send_magic_code`, `verify_magic_code`, etc. |
| `db.storage` | `client.streams` (partially) + `Storage` struct | File upload via `Storage`, data streaming via `Streams` |

### InstantSync (blocking wrapper)

| | JS | Rust |
|---|---|---|
| **Type** | N/A (JS is inherently async) | `pub struct InstantSync` |
| **File** | -- | `sync_api.rs` |

**Why it exists:** Rust's async is opt-in. `InstantSync` wraps the async API with
a `tokio::Runtime` so callers in synchronous contexts (e.g. TUI apps) don't need
to manage their own runtime.

### Room

| | JS | Rust |
|---|---|---|
| **Type** | `room(type, id)` returns object with `.usePresence()`, `.useTopicEffect()`, etc. | `Room::new(client, type, id)` with `.subscribe_presence()`, `.subscribe_topic()` |
| **File** | `presence.ts`, React hooks | `rooms.rs` |
| **Presence** | `PresenceOpts<Shape, Keys>` with generic type safety | `PeerPresence { peer_id, data: Value }` -- dynamic typing |

### Auth

| | JS | Rust |
|---|---|---|
| **Type** | `db.auth` object with methods | `pub struct Auth` |
| **File** | `authAPI.ts` | `auth.rs` |

| JS method | Rust method |
|-----------|-------------|
| `auth.sendMagicCode({ email })` | `auth.send_magic_code(email).await` |
| `auth.signInWithMagicCode({ email, code })` | `auth.verify_magic_code(email, code).await` |
| `auth.signInWithToken({ token })` | `auth.sign_in_with_token(token).await` |
| `auth.signInAsGuest({ name })` | `auth.sign_in_as_guest(name).await` |
| `auth.signOut()` | `auth.sign_out(token).await` |

### User

| | JS | Rust |
|---|---|---|
| **Type** | `{ id, email, refresh_token }` inline | `pub struct User { pub id, pub email, pub refresh_token }` |
| **File** | various | `auth.rs:22-27` |

### Storage

| | JS | Rust |
|---|---|---|
| **Type** | `db.storage` | `pub struct Storage` |
| **File** | `StorageAPI.ts` | `storage.rs` |


---

## 16. Utility Types

### UUID generation

| JS | Rust |
|----|------|
| `uuid()` from `utils/id.ts` | `uuid_v4()` from `utils/id.rs` |

### String comparison

| JS | Rust |
|----|------|
| `stringCompare(a, b)` | `string_compare(a, b)` |
| `uuidCompare(a, b)` | `uuid_compare(a, b)` |

### Date utilities

| JS | Rust |
|----|------|
| `coerceToDate(v)` from `utils/dates.ts` | `coerce_to_date(v)` from `utils/dates.rs` |
| `pgTimestampToDate(pg)` from `utils/pgtime.ts` | `pg_timestamp_to_date(pg)` from `utils/pgtime.rs` |

### Object merge

| JS | Rust |
|----|------|
| `immutableDeepMerge(a, b)` from `utils/object.js` | `immutable_deep_merge(a, b)` from `utils/object.rs` |


---

## 17. Types Intentionally Not Ported

| JS type | File | Reason |
|---------|------|--------|
| `DataAttrDef<ValueType, IsRequired, IsIndexed, IsUnique>` (generic class) | `schemaTypes.ts` | Compile-time-only TS generics. Rust uses `AttrDef` with bool fields. |
| `LinkAttrDef<Cardinality, EntityName>` | `schemaTypes.ts` | Same -- compile-time phantom generics. |
| `EntitiesWithLinks<E, L>`, `EntityForwardLinksMap`, `EntityReverseLinksMap` | `schemaTypes.ts` | Complex conditional/mapped types for TS inference. No runtime presence. |
| `CreateParams<Schema, Entity>`, `UpdateParams`, `LinkParams` | `schemaTypes.ts` | TS-level param validation types. Rust uses `Value` at runtime. |
| `BackwardsCompatibleSchema` | `schemaTypes.ts` | Migration helper for old TS schema format. |
| `InstantGraph` (deprecated) | `schemaTypes.ts` | Replaced by `InstantSchemaDef`. |
| `queryTypes.ts` (`Cursor`, `PageInfoResponse`, query type helpers) | `queryTypes.ts` | Page info handled as `Option<Value>` in Rust. |
| `helperTypes.ts` (`Expand`, `OmitFirstArg`, etc.) | `helperTypes.ts` | TS utility types with no runtime equivalent. |
| `clientTypes.ts` (React/framework-specific types) | `clientTypes.ts` | Framework bindings (React hooks). Rust has no UI framework dependency. |
| `IndexedDBStorage` / `InMemoryStorage` | `IndexedDBStorage.ts`, `InMemoryStorage.ts` | Rust uses custom persistence (file-based or in-memory). |
| `SyncTable` | `SyncTable.ts` | Admin SDK feature, not in v0.1.0 scope. |
| `devtool` | `devtool.ts` | Browser devtools integration. N/A for Rust. |
| `Stream` (internal pub/sub) | `Stream.ts` | Replaced by tokio channels (`mpsc`, `watch`). |


---

## 18. Naming Convention Summary

| JS convention | Rust convention | Example |
|---------------|-----------------|---------|
| `camelCase` functions | `snake_case` functions | `addTriple` -> `add_triple` |
| `PascalCase` classes/types | `PascalCase` structs | `AttrsStore` -> `AttrsStore` |
| `camelCase` fields | `snake_case` fields | `forwardIdents` -> `forward_idents` |
| Kebab-case JSON keys | `#[serde(rename = "...")]` | `"value-type"` -> field `value_type` with rename |
| `?`-suffix JSON keys | `#[serde(rename = "...")]` | `"unique?"` -> field `unique` with rename |
| `_prefix` private fields | `_prefix` cache fields | `_blobAttrs` -> `blob_attrs_cache` |
| `const X = new Set([...])` | `fn is_x(s: &str) -> bool { matches!(...) }` | Action sets become match functions |


---

## 19. Key Design Decision Summary

| Decision | JS approach | Rust approach | Why |
|----------|-------------|---------------|-----|
| **Dynamic values** | `any` everywhere | `Value` enum with `Eq + Hash + Ord` | Enables use as HashMap keys while maintaining type safety |
| **Map keys** | JS Map with reference identity | `HashMap<Value, ...>` with structural equality | Rust has no reference identity; structural hashing is required |
| **Object key order** | Insertion order | `BTreeMap` (sorted) | Deterministic serialization and comparison |
| **Mutability** | Mutate in place (with `mutative` for structural sharing) | Owned data, create new instances | Rust ownership prevents aliased mutation |
| **Concurrency** | Single-threaded event loop | `Arc<RwLock<T>>`, tokio tasks | Rust is multi-threaded by default |
| **Generics** | TypeScript generics for IDE inference | Concrete types with runtime `HashMap` | TS generics are erased at runtime; Rust doesn't need them for the same purpose |
| **Proxy objects** | `tx.users[id].update(...)` | `tx("users", id).update(...)` | Rust has no Proxy; uses builder pattern |
| **Error handling** | `throw` / `try-catch` | `Result<T, ClientError>` / `?` | No exceptions in Rust; errors are values |
| **Async** | Callbacks + Promises (single-threaded) | `async/await` + Streams (multi-threaded) | Tokio runtime with task spawning |
| **Schema types** | 4+ generic type params per class | Plain structs with `HashMap` fields | TypeScript-level generics serve IDE autocomplete; Rust handles this differently |
