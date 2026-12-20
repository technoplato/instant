# rust-instantdb Architecture

Version: 0.1.0
Generated: 2026-03-24

This document covers the full architecture of the `rust-instantdb` project, a Rust
port of the InstantDB JavaScript client SDK. The project provides a local-first,
real-time database client with optimistic updates, a triple store, a datalog query
engine, and WebSocket-based sync.

---

## 1. Crate Dependency Graph

The workspace contains 6 library crates and 12 example crates.

### 1.1 Library Crates

```
instant-schema        instant-test-macros
(proc-macro)          (proc-macro)
  |                      |
  | [dev-dep]            | [used by test harness]
  v                      v
instant-core  <------  instant-test
  ^    ^                 |
  |    |                 | depends on
  |    +-----------+     | instant-core
  |                |     | instant-admin
  |                |     | instant-schema
  |                |     v
instant-admin    instant-client
(HTTP REST)      (WebSocket + Reactor)
  ^                |
  |                | depends on
  +----------------+ instant-admin
```

### 1.2 Dependency Table

| Crate                | Type       | Internal Dependencies                          | Key External Deps                          |
|----------------------|------------|------------------------------------------------|--------------------------------------------|
| `instant-core`       | lib        | (none)                                         | serde, serde_json, getrandom               |
| `instant-schema`     | proc-macro | instant-core (dev only)                        | syn, quote, proc-macro2                    |
| `instant-admin`      | lib        | instant-core                                   | reqwest, thiserror, tokio, uuid            |
| `instant-client`     | lib        | instant-core, instant-admin                    | tokio, tokio-tungstenite, thiserror, reqwest, futures-util |
| `instant-test`       | lib        | instant-core, instant-admin, instant-schema    | tokio, thiserror                           |
| `instant-test-macros`| proc-macro | (none)                                         | syn, quote, proc-macro2                    |

### 1.3 Layered ASCII Diagram

```
+-----------------------------------------------------------------------+
|                          Application Layer                            |
|  examples/hello_world, basic_crud, typed_schema, tui_crud, ...        |
+-----------------------------------------------------------------------+
         |                    |                    |
         v                    v                    v
+------------------+  +------------------+  +------------------+
| instant-client   |  | instant-admin    |  | instant-test     |
| (WebSocket +     |  | (HTTP REST API)  |  | (Test harness)   |
|  Reactor + APIs) |  |                  |  |                  |
+------------------+  +------------------+  +------------------+
         |    |               |                  |   |
         |    +-------+-------+                  |   |
         |            |                          |   |
         v            v                          v   v
+-----------------------------------------------------------------------+
|                         instant-core                                  |
|  Value, Triple, Store, AttrsStore, InstaQL, InstaTX, InstaML,         |
|  Datalog, Schema, Typed traits, Validation, Rules                     |
+-----------------------------------------------------------------------+

+---------------------+  +---------------------+
| instant-schema      |  | instant-test-macros  |
| (proc-macro:        |  | (proc-macro:         |
|  InstantEntity,     |  |  #[instant_test])    |
|  InstantLinks,      |  |                      |
|  instant_schema!)   |  |                      |
+---------------------+  +---------------------+
```

---

## 2. Module Structure

### 2.1 instant-core

The foundation crate. No network I/O. Pure data logic.

```
instant-core/src/
  lib.rs
  value.rs          -- Value enum (hashable, orderable JSON-like type)
  utils/            -- ID generation, string comparison, object merge
  schema.rs         -- AttrDef, EntityDef, LinkDef, InstantSchemaDef
  attrs.rs          -- InstantDBAttr, AttrsStore (attribute catalog)
  triple.rs         -- Triple type alias, helper functions
  store.rs          -- In-memory triple store with EAV/AEV/VAE indexes
  datalog.rs        -- Datalog pattern matching engine
  instatx.rs        -- Transaction builder API (tx, TransactionChunk)
  instaml.rs        -- Mutation transform (high-level ops -> low-level steps)
  instaql.rs        -- InstaQL query compiler (JSON queries -> datalog -> results)
  query_validation.rs -- Validates queries against schema
  tx_validation.rs  -- Validates transactions against schema
  typed.rs          -- InstantEntity, InstantLinks, InstantSchema traits
  rules.rs          -- Permission rule definitions
```

Module dependency flow within instant-core:

```
value <-- attrs <-- store <-- datalog <-- instaql
  ^         ^         ^                      ^
  |         |         |                      |
schema    instatx --> instaml          query_validation
  ^                                    tx_validation
  |
typed
```

### 2.2 instant-schema (proc-macro)

Generates trait implementations at compile time.

```
instant-schema/src/
  lib.rs            -- #[derive(InstantEntity)], #[derive(InstantLinks)], instant_schema!
  entity.rs         -- Code generation for InstantEntity derive
  links.rs          -- Code generation for InstantLinks derive
  schema_macro.rs   -- Code generation for instant_schema! macro
```

### 2.3 instant-admin

HTTP client for the InstantDB REST admin API. Mirrors the `@instantdb/admin` npm package.

```
instant-admin/src/
  lib.rs
  error.rs          -- AdminError enum
  client.rs         -- AdminClient struct, HTTP transport (post/get/delete)
  query.rs          -- AdminClient::query(), Impersonate
  transact.rs       -- AdminClient::transact()
  auth.rs           -- Token creation, user management
  schema_deploy.rs  -- Schema push/pull
  debug.rs          -- Debug/inspection endpoints
  ephemeral.rs      -- Ephemeral app creation (14-day TTL)
  impersonate.rs    -- User impersonation for queries
  rooms.rs          -- Server-side room operations
  storage.rs        -- File storage endpoints
  subscribe.rs      -- Server-side subscriptions
```

### 2.4 instant-client

WebSocket client with the Reactor. Mirrors `@instantdb/core` Reactor.

```
instant-client/src/
  lib.rs
  error.rs          -- ClientError enum
  protocol.rs       -- ClientMessage / ServerMessage (serde-tagged enums)
  connection.rs     -- ConnectionConfig, Transport trait, NativeTransport, Backoff
  reactor.rs        -- Reactor: WebSocket lifecycle, query subs, optimistic updates
  async_api.rs      -- InstantAsync: async client API (query, subscribe, transact)
  sync_api.rs       -- InstantSync: blocking client API
  auth.rs           -- Client-side Auth (magic code, token, OAuth, guest)
  rooms.rs          -- Room handle for presence + topic messaging
  streams.rs        -- Streams: read/write stream API
  persistence.rs    -- PersistenceStore trait, InMemoryStore, FileStore
  storage.rs        -- Client-side storage API
```

### 2.5 instant-test

Integration test utilities.

```
instant-test/src/
  lib.rs
  pool.rs           -- DbPool, EphemeralDb (ephemeral app pooling)
  assertions.rs     -- Test assertion helpers
  ts_interop.rs     -- TypeScript cross-language test harness
```

### 2.6 instant-test-macros (proc-macro)

```
instant-test-macros/src/
  lib.rs            -- #[instant_test] attribute macro
```

---

## 3. Trait Hierarchy

Six public traits define the system's extension points.

### 3.1 Transport (instant-client)

```rust
pub trait Transport: Send + Sync {
    fn send(&self, msg: ClientMessage) -> impl Future<Output = Result<()>> + Send;
    fn is_open(&self) -> bool;
    fn close(&self) -> impl Future<Output = Result<()>> + Send;
}
```

**Purpose:** Platform-agnostic WebSocket I/O abstraction.

**Implementations:**
- `NativeTransport` -- tokio-tungstenite (the only implementation currently).

**Used by:** `Reactor::start()` to send/receive WebSocket messages.

### 3.2 PersistenceStore (instant-client)

```rust
pub trait PersistenceStore: Send + Sync {
    fn get(&self, key: &str) -> Option<Value>;
    fn set(&self, key: &str, value: Value);
    fn remove(&self, key: &str);
    fn keys_with_prefix(&self, prefix: &str) -> Vec<String>;
}
```

**Purpose:** Key-value storage for offline-first persistence of reactor state
(pending mutations, auth state, query cache, local IDs).

**Implementations:**
- `InMemoryStore` -- default, data lost on restart.
- `FileStore` -- stores each key as a JSON file on disk.

### 3.3 InstantEntity (instant-core)

```rust
pub trait InstantEntity: Sized {
    const COLLECTION_NAME: &'static str;
    fn entity_def() -> EntityDef;
    fn to_value(&self) -> Value;
    fn from_value(v: &Value) -> Result<Self, String>;
    fn query() -> EntityQueryBuilder<Self>;               // provided
    fn create(id: impl Into<Value>, entity: &Self) -> TransactionChunk; // provided
}
```

**Purpose:** Maps a Rust struct to an InstantDB entity collection.

**Generated by:** `#[derive(InstantEntity)]` from `instant-schema`.

### 3.4 InstantLinks (instant-core)

```rust
pub trait InstantLinks {
    fn link_defs() -> Vec<(String, LinkDef)>;
}
```

**Purpose:** Defines link relationships between entities.

**Generated by:** `#[derive(InstantLinks)]` from `instant-schema`.

### 3.5 InstantSchema (instant-core)

```rust
pub trait InstantSchema {
    fn schema_def() -> InstantSchemaDef;
}
```

**Purpose:** Combines entities and links into a deployable schema.

**Generated by:** `instant_schema!` macro from `instant-schema`.

### 3.6 ToInstantValue (instant-core)

```rust
pub trait ToInstantValue {
    fn to_instant_value(&self) -> Value;
}
```

**Purpose:** Conversion from Rust primitives to `Value`. Used internally by
derive macros to serialize struct fields.

**Implementations:** `String`, `&str`, `f64`, `f32`, `i64`, `i32`, `u64`, `u32`,
`bool`, `serde_json::Value`.

### 3.7 Relationship Diagram

```
         instant_schema! macro
                |
                v
        +--InstantSchema--+
        |                  |
        v                  v
 InstantEntity        InstantLinks
   |       |                |
   |       v                v
   |  EntityQueryBuilder  LinkDef
   |
   +---> ToInstantValue (field-level serialization)

 Transport ---------> Reactor
 PersistenceStore --> Reactor (planned integration)
```

---

## 4. Key Types

### 4.1 Value (instant-core::value)

The foundational data type used throughout the entire system.

```rust
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat),    // total-ordering wrapper around f64
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}
```

**Why not serde_json::Value?** Value implements `Eq`, `Hash`, and `Ord` (total ordering),
which serde_json::Value cannot because f64 does not implement those traits. This is
critical because Value is used as a HashMap key in the triple store indexes.

**Key design decisions:**
- `Int(3) == Float(3.0)` -- numerics compare and hash across variants.
- `NaN == NaN` and `NaN < everything` -- OrderedFloat provides total ordering.
- `+0.0 == -0.0` -- canonical bits normalization.
- BTreeMap for Object (deterministic key ordering).
- Full serde Serialize/Deserialize support.
- Bidirectional conversion with `serde_json::Value`.
- `val!` macro for JSON-like literal syntax.

### 4.2 Triple / Store (instant-core::store)

```rust
pub type Triple = Vec<Value>;   // [entity_id, attr_id, value, created_at]

pub type Index3 = HashMap<Value, HashMap<Value, HashMap<Value, Triple>>>;

pub struct Store {
    pub eav: Index3,     // entity -> attr -> value -> triple
    pub aev: Index3,     // attr -> entity -> value -> triple
    pub vae: Index3,     // value -> attr -> entity -> triple (refs only)
    pub cardinality_inference: Option<bool>,
    pub use_date_objects: Option<bool>,
}
```

The Store is a classic EAV (Entity-Attribute-Value) triple store with three redundant
indexes for efficient lookup by any key combination:
- **EAV**: "What attributes does entity X have?"
- **AEV**: "Which entities have attribute Y?"
- **VAE**: "Which entities link to entity Z?" (ref attributes only)

Key operations:
- `create_store(attrs, triples)` -- build from raw triple arrays
- `add_triple(store, attrs, triple)` -- insert with cardinality-one handling
- `retract_triple(store, attrs, triple)` -- remove
- `merge_triple(store, attrs, triple)` -- deep-merge blob values
- `delete_entity(store, attrs, args)` -- cascade delete
- `transact(store, attrs, tx_steps)` -- apply a batch of operations
- `get_triples(store, pattern)` -- pattern-based lookup with filter support

### 4.3 InstantDBAttr / AttrsStore (instant-core::attrs)

```rust
pub struct InstantDBAttr {
    pub id: String,
    pub value_type: String,             // "blob" or "ref"
    pub cardinality: String,            // "one" or "many"
    pub forward_identity: (String, String, String),  // (id, etype, label)
    pub reverse_identity: Option<(String, String, String)>,
    pub unique: bool,
    pub index: bool,
    pub required: bool,
    pub primary: bool,
    pub checked_data_type: Option<String>,  // "number", "string", "boolean", "date"
    pub on_delete: Option<String>,          // "cascade"
    // ... more constraint fields
}
```

Every attribute in an InstantDB app has an `InstantDBAttr` describing its type,
cardinality, identity (which entity and label it belongs to), and constraints.

```rust
pub struct AttrsStore {
    pub attrs: HashMap<String, InstantDBAttr>,    // id -> attr
    pub link_index: Option<LinkIndex>,

    // Lazy caches (computed on first access, reset on mutation):
    blob_attrs_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
    primary_keys_cache: Option<HashMap<String, InstantDBAttr>>,
    forward_idents_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
    rev_idents_cache: Option<HashMap<String, HashMap<String, InstantDBAttr>>>,
}
```

AttrsStore is the attribute catalog -- it indexes attributes for fast lookup by ID,
by forward identity `(etype, label)`, by reverse identity, or by primary key. Caches
are lazily computed and invalidated on any mutation.

### 4.4 Reactor / ReactorState (instant-client::reactor)

```rust
pub struct Reactor {
    state: Arc<RwLock<ReactorState>>,
    shutdown_tx: Mutex<Option<mpsc::Sender<()>>>,
    outgoing_tx: mpsc::UnboundedSender<ClientMessage>,
    outgoing_rx: Mutex<Option<mpsc::UnboundedReceiver<ClientMessage>>>,
    status_tx: watch::Sender<ConnectionStatus>,
    status_rx: watch::Receiver<ConnectionStatus>,
    auth_tx: watch::Sender<Option<Value>>,
    auth_rx: watch::Receiver<Option<Value>>,
    mutation_error_tx: mpsc::UnboundedSender<MutationError>,
    mutation_error_rx: Mutex<Option<mpsc::UnboundedReceiver<MutationError>>>,
}

pub struct ReactorState {
    config: ConnectionConfig,
    session_id: Option<String>,
    client_id: Option<String>,
    user: Option<Value>,
    attrs_store: Option<AttrsStore>,
    queries: HashMap<String, QuerySub>,       // hash -> subscription
    pending_txs: Vec<PendingTx>,
    rooms: HashMap<String, RoomState>,
    server_store: Option<Store>,              // base store from server
    pending_mutations: Vec<PendingMutation>,  // optimistic, unconfirmed
    next_event_id: u64,
    pending_streams: HashMap<String, oneshot::Sender<String>>,
    stream_subs: HashMap<String, mpsc::UnboundedSender<StreamEvent>>,
    local_ids: HashMap<String, String>,
}
```

The Reactor is the heart of the system. See Section 5 for its concurrency model.

### 4.5 InstantAsync / InstantSync (instant-client)

```rust
pub struct InstantAsync {
    reactor: Arc<Reactor>,
    pub auth: Auth,
    pub streams: Streams,
}

pub struct InstantSync {
    reactor: Arc<Reactor>,
    runtime: tokio::runtime::Handle,
}
```

**InstantAsync** is the primary client API (equivalent to JS `db`). Exposes async
methods: `query()`, `subscribe()`, `transact()`, `transact_chunks()`, `join_room()`,
`publish_presence()`, `publish_topic()`, `subscribe_auth()`, `get_local_id()`.

**InstantSync** wraps the same Reactor but exposes blocking methods via
`runtime.block_on()`. Suitable for CLI tools and TUI applications.

### 4.6 AdminClient (instant-admin::client)

```rust
pub struct AdminClient {
    pub app_id: String,
    pub admin_token: String,
    pub api_uri: String,
    http: reqwest::Client,
}
```

HTTP client for the InstantDB admin REST API. Provides authenticated access to:
- `query()` / `transact()` -- server-side data operations
- Auth token management (create tokens, sign out, delete users)
- Schema push/pull
- Ephemeral app creation
- Room operations, storage, debug endpoints

### 4.7 ConnectionConfig (instant-client::connection)

```rust
pub struct ConnectionConfig {
    pub app_id: String,
    pub ws_uri: String,           // default: wss://api.instantdb.com/runtime/session
    pub refresh_token: Option<String>,
    pub admin_token: Option<String>,
}
```

Two constructors: `ConnectionConfig::user(app_id, refresh_token)` for user auth,
`ConnectionConfig::admin(app_id, admin_token)` for admin auth. Builds the `init`
message sent on WebSocket connect.

### 4.8 Protocol Messages (instant-client::protocol)

```rust
pub enum ClientMessage {          // Client -> Server (Serialize)
    Init { app_id, refresh_token, admin_token },
    AddQuery { q, return_type },
    RemoveQuery { q },
    Transact { tx_steps },
    JoinRoom { room_type, room_id },
    LeaveRoom { room_type, room_id },
    SetPresence { room_type, room_id, data },
    ClientBroadcast { room_type, room_id, topic, data },
    StartStream { client_id, reconnect_token, rule_params },
    AppendStream { stream_id, chunks, offset, done },
    SubscribeStream { stream_id, client_id, offset },
    UnsubscribeStream { subscribe_event_id },
    StartSync { q },
    RemoveSync { subscription_id, keep_subscription },
    ResyncTable { subscription_id, tx_id, token },
}

pub enum ServerMessage {          // Server -> Client (Deserialize)
    InitOk { session_id, client_id, user, attrs },
    AddQueryOk { q, result, processed_tx_id },
    RefreshOk { computations, attrs, processed_tx_id },
    TransactOk { tx_id },
    RefreshPresence { room_type, room_id, data },
    PatchPresence { room_type, room_id, data },
    ServerBroadcast { room_type, room_id, topic, data },
    AddQueryExists { client_event_id },
    JoinRoomOk / JoinRoomError / LeaveRoomOk / SetPresenceOk,
    StartStreamOk / AppendFailed / StreamFlushed / StreamAppend,
    StartSyncOk / SyncLoadBatch / SyncInitFinish / SyncUpdateTriples,
    Error { message, hint },
}
```

Both enums use `#[serde(tag = "op")]` for JSON serialization with kebab-case
operation names matching the InstantDB WebSocket protocol.

### 4.9 TransactionChunk (instant-core::instatx)

```rust
pub struct TransactionChunk {
    pub ops: Vec<Op>,         // Vec<Vec<Value>> -- [action, etype, id, args, opts?]
    pub etype: String,
    id: Value,
}
```

Builder API replacing JS Proxy-based `tx.users[id].update({...})`:

```rust
let chunk = tx("users", "user-123")
    .create(val!({"name": "Alice"}))
    .link(val!({"posts": "post-456"}));
```

Methods: `create()`, `update()`, `update_with_opts()`, `link()`, `unlink()`,
`delete()`, `merge()`, `rule_params()`.

### 4.10 Schema Types (instant-core::schema)

```rust
pub struct AttrDef {
    pub value_type: String,     // "string", "number", "boolean", "date", "json", "any"
    pub unique: bool,
    pub indexed: bool,
    pub required: bool,
}

pub struct EntityDef {
    pub attrs: HashMap<String, AttrDef>,
}

pub struct LinkDef {
    pub forward: LinkSide,      // { on, has, label, on_delete }
    pub reverse: LinkSide,
}

pub struct InstantSchemaDef {
    pub entities: HashMap<String, EntityDef>,
    pub links: HashMap<String, LinkDef>,
}
```

Builder functions mirror the JS SDK: `attr_string()`, `attr_number()`,
`attr_boolean()`, `attr_date()`, `attr_json()`, `attr_any()`, each returning
an `AttrDef` with `.optional()`, `.unique()`, `.indexed()` chainable modifiers.

---

## 5. Concurrency Model

The Reactor is the central async coordinator. It manages the WebSocket connection
lifecycle, query subscriptions, optimistic mutations, and room state.

### 5.1 Task Architecture

```
+-------------------------------------------------------------------+
|                        User Code                                  |
|  InstantAsync / InstantSync                                       |
+-------------------------------------------------------------------+
        |                                          ^
        | outgoing_tx (mpsc::unbounded)            | watch / mpsc receivers
        v                                          |
+-------------------------------------------------------------------+
|                     Reactor (tokio::spawn)                         |
|                                                                   |
|  +--connection loop (outer)-----------------------------------+   |
|  |  Backoff retry loop: connect, init, process messages       |   |
|  |                                                            |   |
|  |  +--message loop (inner, tokio::select!)----------------+  |   |
|  |  |                                                      |  |   |
|  |  |  Branch 1: rx.recv() -- incoming ServerMessage       |  |   |
|  |  |    -> handle_server_message()                        |  |   |
|  |  |    -> update ReactorState under RwLock               |  |   |
|  |  |    -> push results through watch::Sender             |  |   |
|  |  |                                                      |  |   |
|  |  |  Branch 2: outgoing_rx.recv() -- outgoing            |  |   |
|  |  |    -> transport.send() to WebSocket                  |  |   |
|  |  |                                                      |  |   |
|  |  |  Branch 3: shutdown_rx.recv() -- shutdown signal     |  |   |
|  |  |    -> close connection, return                       |  |   |
|  |  +------------------------------------------------------+  |   |
|  +------------------------------------------------------------+   |
|                                                                   |
|  State: Arc<RwLock<ReactorState>>                                 |
+-------------------------------------------------------------------+
        |
        v
+-------------------------------------------------------------------+
|                  NativeTransport (tokio::spawn)                   |
|  Read task: websocket read -> mpsc::unbounded -> reactor          |
|  Write half: Arc<Mutex<SplitSink>> (shared with read for Pong)   |
+-------------------------------------------------------------------+
        |
        v
     WebSocket (tokio-tungstenite)
```

### 5.2 Channel Inventory

| Channel                   | Type                     | Direction              | Purpose                        |
|---------------------------|--------------------------|------------------------|--------------------------------|
| `outgoing_tx/rx`          | `mpsc::unbounded`        | User -> Reactor        | Queue outgoing WebSocket messages |
| `status_tx/rx`            | `watch`                  | Reactor -> User        | Connection status updates      |
| `auth_tx/rx`              | `watch`                  | Reactor -> User        | Auth state changes             |
| `mutation_error_tx/rx`    | `mpsc::unbounded`        | Reactor -> User        | Mutation error notifications   |
| `shutdown_tx/rx`          | `mpsc(1)`                | User -> Reactor        | Graceful shutdown signal       |
| `QuerySub.result`         | `watch`                  | Reactor -> User        | Per-query result updates       |
| `RoomState.presence_sender`| `watch`                 | Reactor -> User        | Per-room presence updates      |
| `RoomState.topic_senders` | `mpsc::unbounded` (map)  | Reactor -> User        | Per-topic message delivery     |
| `PendingTx.result_sender` | `oneshot`                | Reactor -> User        | Transaction confirmation       |
| `pending_streams`         | `oneshot` (map)          | Reactor -> User        | Stream start confirmation      |
| `stream_subs`             | `mpsc::unbounded` (map)  | Reactor -> User        | Read stream events             |
| `NativeTransport` internal| `mpsc::unbounded`        | Read task -> Reactor   | Incoming server messages       |

### 5.3 Lock Strategy

- **`Arc<RwLock<ReactorState>>`**: The reactor's shared mutable state. Read lock for
  inspecting state (queries, attrs). Write lock for mutating (adding subscriptions,
  processing server messages, applying optimistic updates).

- **`Arc<Mutex<SplitSink>>`**: The WebSocket write half, shared between the reactor
  (for sending messages) and the read task (for sending Pong responses to Pings).

- **Lock ordering discipline**: The reactor always drops the `RwLock` before sending
  to `outgoing_tx` to avoid deadlock (the message loop reads from `outgoing_rx`
  while potentially holding state).

### 5.4 Reconnection

On WebSocket disconnect, the connection loop:
1. Enters exponential backoff (500ms base, 30s max).
2. On reconnect, re-sends `init` with the same config.
3. Re-subscribes all active queries via `AddQuery`.
4. Re-joins all rooms via `JoinRoom`.
5. Re-flushes all unconfirmed pending mutations (those without a `tx_id`).
6. Re-subscribes active read streams.

### 5.5 Optimistic Updates

When `transact()` or `transact_chunks()` is called:

1. The mutation is stored as a `PendingMutation` with core Value tx steps.
2. `recompute_queries_with_optimistic()` is called immediately:
   - Clones the `server_store` (the base store from the server).
   - Applies each pending mutation in order via `store::transact()`.
   - Re-evaluates every active query via `instaql::query()` against the optimistic store.
   - Pushes updated results to subscribers via `watch::Sender`.
3. The mutation is sent to the server via `outgoing_tx`.
4. When `TransactOk` arrives, the mutation's `tx_id` is set.
5. When `AddQueryOk` or `RefreshOk` arrives with a `processed_tx_id`, mutations
   whose `tx_id <= min(processed_tx_id across all queries)` are garbage collected.
6. On `InitOk` (reconnect), pending mutations are rewritten:
   - `add-attr` steps for attrs that already exist on the server are removed.
   - Attr IDs are remapped from optimistic to server-canonical IDs.

---

## 6. Data Flow Diagrams

### 6.1 Query Flow

```
User                  InstantAsync          Reactor               Server
 |                        |                    |                     |
 |-- query({"todos":{}}) ->                    |                     |
 |                        |-- subscribe() ---->|                     |
 |                        |   (creates QuerySub with watch channel) |
 |                        |                    |-- AddQuery -------->|
 |                        |                    |                     |
 |                        |                    |<-- AddQueryOk ------|
 |                        |                    |    (raw datalog     |
 |                        |                    |     triple tree)    |
 |                        |                    |                     |
 |                        |            handle_server_message():      |
 |                        |            1. extract_triples(result)    |
 |                        |               Walk idNode tree,          |
 |                        |               flatten join-rows into     |
 |                        |               [e, a, v, t] tuples        |
 |                        |            2. store::create_store()      |
 |                        |               Build EAV/AEV/VAE indexes  |
 |                        |            3. Merge into server_store    |
 |                        |            4. Apply pending mutations    |
 |                        |               (optimistic overlay)       |
 |                        |            5. instaql::query()           |
 |                        |               Compile JSON query to      |
 |                        |               datalog patterns, execute  |
 |                        |               against store, assemble    |
 |                        |               nested JSON result         |
 |                        |            6. watch::Sender::send()      |
 |                        |                    |                     |
 |                        |<-- watch::changed -|                     |
 |<-- Ok({"todos":[...]}) |                    |                     |
 |                        |-- unsubscribe() -->|                     |
 |                        |                    |-- RemoveQuery ----->|
```

### 6.2 Mutation Flow (transact_chunks)

```
User                  InstantAsync          Reactor               Server
 |                        |                    |                     |
 |-- transact_chunks() -->|                    |                     |
 |   [tx("todos","id1")   |                    |                     |
 |    .update({done:true})]                    |                     |
 |                        |                    |                     |
 |                        |-- transact_chunks ->                     |
 |                        |   1. Get attrs_store                     |
 |                        |   2. instaml::transform()                |
 |                        |      High-level ops -> low-level steps:  |
 |                        |      "update" -> [add-triple, ...]       |
 |                        |      Generates attr IDs, resolves        |
 |                        |      lookups, handles link/unlink        |
 |                        |   3. Convert to JSON                     |
 |                        |                    |                     |
 |                        |--- transact(json_steps) -->              |
 |                        |   1. Store PendingMutation               |
 |                        |   2. Store PendingTx (oneshot)           |
 |                        |   3. recompute_queries_with_optimistic() |
 |                        |      (immediate UI update)               |
 |                        |   4. outgoing_tx.send(Transact)          |
 |                        |                    |-- Transact -------->|
 |                        |                    |                     |
 |                        |                    |<-- TransactOk ------|
 |                        |                    |    (tx_id: 42)      |
 |                        |            1. Mark PendingMutation.tx_id |
 |                        |            2. oneshot::send(Ok(Some(42)))|
 |                        |                    |                     |
 |<-- Ok(Some(42)) -------|<--- oneshot -------|                     |
 |                        |                    |                     |
 |                        |                    |<-- RefreshOk -------|
 |                        |            Server sends updated query    |
 |                        |            results with processed_tx_id. |
 |                        |            cleanup_confirmed_mutations() |
 |                        |            removes confirmed mutations.  |
```

### 6.3 InstaQL Pipeline (within instant-core)

```
JSON Query: {"todos": {"$": {"where": {"done": true}}, "tags": {}}}
                        |
                        v
              instaql::query()
                        |
                        v
          1. Parse top-level keys -> entity types ("todos")
          2. Parse "$" clause -> where filters, order, limit, offset
          3. For each entity type:
             a. Look up primary key attr via AttrsStore
             b. Generate datalog patterns:
                - Default: [?todos-0, id_attr, ?todos-0, ?_time-N]
                - Where clause: [?todos-0, done_attr, true, ?_time-N]
             c. For nested entities ("tags"):
                - ref_attr_pat() finds the ref attr and direction
                - Generates join pattern linking parent to child
          4. Execute patterns via datalog::query()
             - Pattern matching with variable binding
             - AND/OR compound pattern support
             - get_triples() with filter support ($in, $gt, $lt, etc.)
          5. Collect entity IDs from pattern results
          6. For each entity ID:
             - Gather all blob attrs from EAV index
             - Build JSON object {id, attr1, attr2, ...}
          7. Apply ordering, limit, offset
          8. Assemble nested result
                        |
                        v
Result: {"todos": [{"id": "...", "text": "...", "done": true, "tags": [...]}]}
```

### 6.4 Room / Presence Flow

```
Client A                Reactor A              Server              Reactor B
   |                       |                      |                    |
   |-- join_room() ------->|                      |                    |
   |                       |-- JoinRoom --------->|                    |
   |                       |                      |<-- JoinRoom ------|
   |                       |<-- JoinRoomOk -------|                    |
   |                       |                      |                    |
   |-- publish_presence -->|                      |                    |
   |   {cursor:{x:10}}    |-- SetPresence ------>|                    |
   |                       |                      |-- RefreshPresence ->
   |                       |                      |    (all peers)     |
   |                       |<-- RefreshPresence --|                    |
   |                       |  update RoomState    |                    |
   |<-- PresenceStream ----|  presence_sender     |                    |
   |                       |                      |                    |
   |-- publish_topic() --->|                      |                    |
   |   topic:"typing"     |-- ClientBroadcast -->|                    |
   |                       |                      |-- ServerBroadcast ->
   |                       |                      |                    |
   |                       |                      |<-- ServerBroadcast-|
   |                       |<-- ServerBroadcast --|                    |
   |                       |  topic_senders[topic]|                    |
   |<-- TopicStream -------|  mpsc::send()        |                    |
```

---

## 7. Error Handling Strategy

### 7.1 Error Types by Crate

**instant-core:** No crate-level error type. Uses sentinel types for internal
control flow (e.g., `AttrNotFoundError` in instaql -- swallowed to produce empty
results). Validation modules define their own error structs:
- `QueryValidationError` -- invalid entity/attr/link references
- `TransactionValidationError` -- invalid tx operations

**instant-admin:**

```rust
pub enum AdminError {
    Http(reqwest::Error),               // Transport failures
    Api { status: u16, message: String }, // Server 4xx/5xx responses
    Json(serde_json::Error),            // Serialization errors
    MissingField(String),               // Response missing expected fields
    Other(String),                      // Catch-all
}
```

Uses `thiserror` for derive. `#[from]` auto-conversions for reqwest and serde_json.
`Result<T>` alias for `std::result::Result<T, AdminError>`.

**instant-client:**

```rust
pub enum ClientError {
    WebSocket(tungstenite::Error),      // WebSocket transport errors
    ConnectionClosed,                   // Channel dropped / connection lost
    NotConnected,                       // Tried to send before connecting
    AttrsNotReady,                      // Server hasn't sent InitOk yet
    AuthFailed(String),                 // Authentication error
    ServerError(String),                // Server-reported error message
    Json(serde_json::Error),            // Serialization errors
    Timeout(String),                    // Operation timed out
    Other(String),                      // Catch-all
}
```

Uses `thiserror`. `#[from]` for tungstenite and serde_json.
`Result<T>` alias for `std::result::Result<T, ClientError>`.

### 7.2 Error Propagation Patterns

- **Reactor message handling**: Errors during `handle_server_message` are silently
  consumed (logged or ignored). The reactor does not crash on individual message
  processing failures. This matches the JS SDK's behavior where malformed messages
  are skipped.

- **Transaction timeout**: `transact()` uses `tokio::time::timeout(30s)` on the
  oneshot receiver. If the server doesn't confirm within 30 seconds, returns
  `ClientError::Timeout`.

- **Connection failures**: WebSocket connection errors trigger exponential backoff
  retry. The reactor does not surface connection errors to subscribers -- it
  silently reconnects and re-subscribes.

- **AttrsNotReady**: `transact_chunks()` returns `ClientError::AttrsNotReady` if
  called before the server has sent `InitOk` with the attribute catalog. Users
  should wait for `ConnectionStatus::Authenticated` before transacting.

- **Query-level graceful degradation**: InstaQL returns empty results for
  entities/attributes that don't exist in the attrs catalog rather than erroring.
  `AttrNotFoundError` is caught and converted to empty arrays.

### 7.3 Test Infrastructure

The `#[instant_test]` macro and `DbPool` handle error-prone ephemeral app lifecycle:
- Pool entries are persisted to `.instant-test-pool.json`.
- Apps have 14-day TTL from InstantDB.
- Tests check out a database, run, and check back in.
- Schema is deployed per checkout if `schema = MySchema` is provided.
- Failures during pool init print warnings but don't crash the test suite.

---

## 8. Appendix: Example Crates

| Example                  | Depends On                                    | Description                                |
|--------------------------|-----------------------------------------------|--------------------------------------------|
| `hello_world`            | instant-admin                                 | Basic admin API usage                      |
| `basic_crud`             | instant-admin                                 | Create, read, update, delete via admin     |
| `typed_schema`           | instant-core, instant-schema, instant-admin   | Schema definition with derive macros       |
| `realtime_subscriptions` | instant-client                                | WebSocket query subscriptions              |
| `rooms_presence`         | instant-client                                | Room presence and topic messaging          |
| `auth_flow`              | instant-client                                | Magic code / token authentication          |
| `tui_common`             | ratatui, crossterm                            | Shared TUI framework for TUI examples      |
| `tui_crud`               | instant-admin, tui-common                     | TUI CRUD operations                        |
| `tui_auth`               | instant-client, tui-common                    | TUI authentication flow                    |
| `tui_typed_schema`       | instant-core, instant-schema, instant-admin, tui-common | TUI typed schema demo         |
| `tui_realtime`           | instant-client, tui-common                    | TUI realtime subscriptions                 |
| `tui_rooms`              | instant-client, tui-common                    | TUI rooms/presence demo                    |
