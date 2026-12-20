# rust-instantdb

Rust SDK for [InstantDB](https://instantdb.com) — a real-time, collaborative database with offline support.

This project provides a complete Rust implementation of the InstantDB client and admin APIs, including schema-driven types via derive macros, real-time WebSocket subscriptions, rooms/presence, auth, and testing utilities.

## Crates

| Crate | Description |
|-------|-------------|
| [`instant-core`](crates/instant-core) | Core types, query engine (InstaQL/datalog), transaction builder, schema definitions |
| [`instant-schema`](crates/instant-schema) | Derive macros: `InstantEntity`, `InstantLinks`, `instant_schema!` |
| [`instant-admin`](crates/instant-admin) | HTTP admin client — queries, transactions, auth, schema deployment |
| [`instant-client`](crates/instant-client) | WebSocket client — real-time subscriptions, held writes, refresh deltas, typed row events, rooms, presence, files, streams. Its store on disk is built in (`instant_client::persist`, one SQLite file: outbox, refused writes, query results, catalog); there is no separate persistence crate |
| [`instant-test`](crates/instant-test) | Ephemeral database pool for integration tests |
| [`instant-test-macros`](crates/instant-test-macros) | `#[instant_test]` attribute macro for test setup |

## What this client is for

Tools, services and apps on desktop and server machines (macOS, Windows, Linux), against Instant Cloud or a server of your own.

A client made with `Reactor::new` or `InstantAsync::new` keeps everything in memory. One opened with `Reactor::open` and a `Durable` keeps its writes, each query's last result, the attribute catalog, its local ids and the signed-in user in one SQLite file:

```rust
use instant_client::durable::{Durable, DurableOptions};
use instant_client::{ClientOptions, ConnectionConfig, Reactor};

let durable = Durable::open("app.sqlite", DurableOptions::default())?;
let config = ConnectionConfig::user(app_id, refresh_token).with_ws_uri("ws://127.0.0.1:8888/runtime/session");
let reactor = Reactor::open(config, ClientOptions::default(), durable).await?;
reactor.start().await?;

// Returns once the write is on disk and shown. It is sent now, or when a
// connection opens, in this process or the next.
let write = reactor.enqueue_write(tx_steps).await?;
let tx_id = write.confirmed().await?;
```

- **Writes the server refuses** (a permission rule, an invalid row) leave the line at once and are kept as refusals: `refused_counts`, `refused_page`, `refused_body`, `send_again`, `discard_refused`. A failure that may pass is sent again a set number of times.
- **Writes go out a frame at a time.** A write made with nothing on the wire is sent at once, alone, under its own id. Writes made while a frame is out wait, and go together in the next: up to 64 writes and 256 steps in one frame, which is one transaction on the server, one round trip and one commit (`ClientOptions::with_write_batching`). Only writes that leave the server the rows they would leave one by one share a frame; a delete, an unlink or a `create` of a row the frame already touches goes in a frame of its own. A frame is all or nothing, so when the server refuses one of several, no write in it becomes a refusal: the frame is halved and sent again until the refused write is alone. After two refusals in a row the writes go one at a time until one is taken, so a thousand refused writes cost a thousand frames and two.
- **The store's file** has pages of 8 KiB (an entity of a kilobyte or two is read from one page) and is checkpointed every 4,000 pages. `Durability::Full`, the default, syncs every commit. `Durability::Normal` syncs at checkpoints, with a full sync there: the settings Apple's own SQLite gives a WAL file, for a like-for-like comparison with an app on it. `Durable::settings()` reads back what a store runs with.
- **A write stream outlives the process** when the client has a store: its reconnect token and its unflushed chunks are kept, and `Streams::resume_write_streams` carries each stream on from the byte the server holds.
- **A large frame is in memory once.** The socket keeps 64 KiB to read into and 64 KiB to write from. A frame larger than that is read into a block of its own, and a query's rows are read where they lie in it: its text is never copied, for the reader or for the store. The block is freed once the rows are in the store and the socket has read on, so a connection that once read 5 MB holds none of it. A smaller frame is read where it lies in the socket's buffer, and copied only when it carries results.
- **Refresh deltas** are asked for by default: a changed query result arrives as what it gained and lost, and the rows held are patched.
- **Rows on disk follow what changed.** A query's result is kept one row per entity, as compact bytes (an id is 17 bytes, not 38). After each answer from the server the client writes the entities that changed and no others: a result of 3,000 rows in which one changed writes one row, whether the server sent a delta or restated the whole result, and a result restated unchanged writes none. Rows are written in the order of their keys, to an ordinary table keyed by query and entity, so each page of the file is filled, written once and read back in order, and a row of a few kilobytes (a line with its word timings) lies whole in its page: ten thousand such lines are an 11 MB file, where the table that was its own index made 24 MB of them. A store written by an earlier build is converted when it is opened, rows kept. `Durable::metrics()` counts the commits, entities and bytes written, for a benchmark to hold them to a number.
- **A launch reads and does not write.** A store that is already this client's is opened by reading it (`Durable::read`: no write lock, nothing appended to the log, no commit). The rows are read straight into the query's store before the server is asked, and the server's first answer writes back only what changed while the client was away: when nothing did, the launch commits nothing and neither the database nor its log changes by a byte.
- **An answer follows what changed too.** Each subscribed query keeps its answer in step with its store by the entities that changed (`instant_core::compact::IncrementalQuery`): a delta of one row into ten thousand takes that row out, decides it again from its own triples and puts it where it now sorts. No other row is read, nothing is sorted again and no table of bindings is made. This holds for a query whose rows are each decided by their own triples (top-level entity types with `where` on their own fields, `order`, `limit`, a cursor's page); any other query, and any change of more than 64 entities, is answered by running the query whole.
- **Two first writes of a new field declare it once.** `transact_chunks` builds a write's steps and adds what they declare to the catalog in one hold of the lock, and the writes enter the line in that order.
- **Typed row events**: `reactor.watch(Todo::query().filter(Todo::FIELDS.done.eq(false))).await.on_add(..).on_change(..).on_delete(..).run()`.
- **Files and streams**: `storage::Storage` and `streams::Streams`.

It reconnects by timer, not by the network's state. [`artifacts/capability-matrix.md`](artifacts/capability-matrix.md) lists every capability against the TypeScript client and what is partial or missing.

### Pages, cursors and reading every row

The server cuts a page and says where it starts and ends. The client keeps that with the page's rows, on disk too, and takes its changes from refresh deltas:

```rust
let first = Line::query().order_by_server_created_at(OrderDirection::Asc).first(100);
let state = results.borrow().clone();                     // a QueryState
let page = state.page_info("lines").unwrap();             // start_cursor, end_cursor, has_next_page, has_previous_page
let next = Line::query().order_by_server_created_at(OrderDirection::Asc).first(100).after(page.end_cursor.as_ref().unwrap());
```

- A typed query's `order` has one key (the server refuses any other), and only one of `limit`, `first` and `last` is sent.
- `offset` is the server's: the client shows the page the server sent and skips nothing a second time.
- `QueryState::processed_tx_id` and `processed_isn` say how far through the server's transactions a result reaches; `Reactor::last_transact_isn` says where this client's last write landed.
- To read every row of a collection and miss none, use `instant_client::paging`: `CatchUpState` pages by the server's clock (`serverCreatedAt`) and keeps a `SettledFence` that trails the newest row seen by 30 s, so a row written offline hours ago and a transaction that commits late are both delivered. `SettledFence::save` writes the fence in the same transaction as the page's rows; `catch_up` drives a pass through a client. The module's own text has the contract.
- A stored `3.5` where an entity reads an integer is an error that names the field, in `from_value` and in the typed watch, never a `0`.

### Measuring

- `rust/perf` runs the live-line workloads through the real client, in memory and on a real SQLite file (`rust-sqlite` lanes), whole results and refresh deltas, and holds the counters to budgets. `rust/perf --help`. Each run's JSON also says what the first answer cost (`firstAnswer`: the fixture's lines, all of them, into a client that held none).
- `rust/mem` prints what the client holds in memory and what its store wrote and holds on disk, at 500, 3,000 and 10,000 lines. `rust/mem --help`.
- `crates/instant-client/tests/live_fork_e2e.rs` runs the client against a real server of your own (`INSTANT_TEST_API_URI`): refresh deltas into SQLite, pages, a refused write and offline recovery, storage. Each test makes its own app and deletes it.

## InstantDB Credentials

Do not put Instant App IDs or Admin Tokens in this file or any other tracked source.

TUI examples load credentials in this order (see `examples/tui_common`):

1. Environment variables `INSTANT_APP_ID` and `INSTANT_ADMIN_TOKEN`
2. A local `.env` file with those same variables (gitignored)
3. `rust-instantdb-tui-app.json` at the project root (gitignored; loaded by `tui_common`)

Pass `--ephemeral` for an isolated throwaway app.

Create a persistent app without writing tracked files:

```bash
npx instant-cli init-without-files --title "Rust InstantDB TUI Examples"
```

Store the printed values in `rust-instantdb-tui-app.json` or export `INSTANT_APP_ID` / `INSTANT_ADMIN_TOKEN`. Never commit those files or paste the values into markdown.

## Quick Start

### 1. Add dependencies

```toml
[dependencies]
instant-admin = { path = "crates/instant-admin" }
instant-core = { path = "crates/instant-core" }
instant-schema = { path = "crates/instant-schema" }
serde_json = "1"
tokio = { version = "1", features = ["full"] }
```

### 2. Define a schema

```rust
use instant_core::typed::{InstantEntity, InstantLinks, InstantSchema};
use instant_schema::{InstantEntity, InstantLinks, instant_schema};

#[derive(InstantEntity)]
#[instant(name = "todos")]
struct Todo {
    text: String,
    done: bool,
    #[instant(optional)]
    priority: Option<f64>,
}

instant_schema! {
    schema AppSchema {
        entities: [Todo],
    }
}
```

### 3. Create an app and write data

```rust
use instant_admin::ephemeral::create_ephemeral_app;
use instant_admin::AdminClient;
use serde_json::json;

#[tokio::main]
async fn main() {
    // Create a free ephemeral app (14-day TTL, no signup needed)
    let app = create_ephemeral_app("my-app").await.unwrap();
    let client = AdminClient::new(&app.id, &app.admin_token);

    // Write data
    let tx = json!([
        ["update", "todos", "todo-1", {"text": "Buy milk", "done": false}],
        ["update", "todos", "todo-2", {"text": "Write Rust", "done": true}],
    ]);
    client.transact(&tx).await.unwrap();

    // Query data
    let data = client.query(&json!({"todos": {}})).await.unwrap();
    println!("{:#}", data);
}
```

## Getting Credentials

You need an **App ID** and **Admin Token** to use the SDK. There are three ways to get them.

### Option 1: InstantDB CLI (recommended for development)

Install the official CLI, log in, and create apps from your terminal.

```bash
# Install
npm install -g instant-cli
# or
npx instant-cli

# Log in to your InstantDB account
npx instant-cli login

# Create a new app
npx instant-cli init

# Your app ID and admin token are now in .env or shown in the output
```

### Option 2: Ephemeral Apps from Code (no signup needed)

Create throwaway apps programmatically. They last 14 days and require no account.

```rust
use instant_admin::ephemeral::create_ephemeral_app;

let app = create_ephemeral_app("my-test-app").await?;
println!("App ID:      {}", app.id);
println!("Admin Token: {}", app.admin_token);

// Use these to create clients:
let admin = AdminClient::new(&app.id, &app.admin_token);
let config = ConnectionConfig::admin(&app.id, &app.admin_token);
let ws = InstantAsync::new(config).await?;
```

### Option 3: Ephemeral Apps from the CLI

Create an ephemeral app with the CLI and capture the credentials:

```bash
# Create a temporary app and get credentials as JSON
npx instant-cli init --temp --title "my-dev-app"

# Output:
# {
#   "id": "abc123-...",
#   "admin_token": "xyz789-...",
#   "title": "my-dev-app"
# }

# Use in your shell:
export INSTANT_APP_ID="abc123-..."
export INSTANT_ADMIN_TOKEN="xyz789-..."

# Or pipe to a .env file:
npx instant-cli init --temp --title "dev" | jq -r '"INSTANT_APP_ID=\(.id)\nINSTANT_ADMIN_TOKEN=\(.admin_token)"' > .env
```

### Option 4: Dashboard

Go to [instantdb.com/dash](https://instantdb.com/dash), create an app, and copy the credentials from the settings page.

### Using Credentials

Once you have an App ID and Admin Token:

```rust
// Admin client (HTTP, server-side)
let admin = AdminClient::new("your-app-id", "your-admin-token");

// WebSocket client (real-time, with optimistic updates)
let config = ConnectionConfig::admin("your-app-id", "your-admin-token");
let client = InstantAsync::new(config).await?;

// Or for user-authenticated connections:
let config = ConnectionConfig::user("your-app-id", "user-refresh-token");
let client = InstantAsync::new(config).await?;
```

### Environment Variables

The TUI examples look for credentials in `.env` or environment variables:

```bash
export INSTANT_APP_ID="your-app-id"
export INSTANT_ADMIN_TOKEN="your-admin-token"
cargo run -p tui-realtime
```

## Schema Definition

Define your data model with derive macros. The schema is deployed to InstantDB and enforced server-side.

### Entities

```rust
#[derive(InstantEntity)]
#[instant(name = "products")]
struct Product {
    #[instant(indexed, unique)]
    slug: String,
    title: String,
    price: f64,
    #[instant(optional)]
    description: Option<String>,
    draft: bool,
}
```

**Field type mapping:**

| Rust Type | InstantDB Type |
|-----------|---------------|
| `String` | `string` |
| `f64`, `f32`, `i64`, `i32`, `u64`, `u32` | `number` |
| `bool` | `boolean` |
| `Option<T>` | mapped type + optional |
| `serde_json::Value` | `json` |

**Field attributes:**

- `#[instant(indexed)]` — Create an index for fast lookups
- `#[instant(unique)]` — Enforce uniqueness
- `#[instant(optional)]` — Allow null values (also inferred from `Option<T>`)

### Links (Relationships)

```rust
#[derive(InstantLinks)]
enum AppLinks {
    #[instant(
        forward(on = "products", has = "many", label = "reviews"),
        reverse(on = "reviews", has = "one", label = "product"),
    )]
    ProductReviews,

    #[instant(
        forward(on = "users", has = "many", label = "todos"),
        reverse(on = "todos", has = "one", label = "owner"),
        on_delete = "cascade",
    )]
    UserTodos,
}
```

### Assembling a Schema

```rust
instant_schema! {
    schema AppSchema {
        entities: [Product, Review, User, Todo],
        links: AppLinks,
    }
}
```

### Deploying a Schema

```rust
use instant_core::typed::InstantSchema;

let schema_value = AdminClient::schema_def_to_push_value(&AppSchema::schema_def());
client.deploy_schema(&schema_value).await?;
```

## Admin API

The admin client provides server-side access to queries, transactions, auth, and schema management.

### Creating a Client

```rust
// With your app credentials (from instantdb.com dashboard)
let client = AdminClient::new("your-app-id", "your-admin-token");

// Or create a free ephemeral app (no signup, 14-day TTL)
let app = create_ephemeral_app("my-app").await?;
let client = AdminClient::new(&app.id, &app.admin_token);
```

### Queries

```rust
// Fetch all todos
let data = client.query(&json!({"todos": {}})).await?;

// Fetch with filters, ordering, and pagination
let data = client.query(&json!({
    "todos": {
        "$": {
            "where": {"done": false},
            "order": {"serverCreatedAt": "desc"},
            "limit": 10
        }
    }
})).await?;

// Fetch with nested relationships
let data = client.query(&json!({
    "products": {
        "reviews": {}
    }
})).await?;

// Query as a specific user (for testing permissions)
use instant_admin::Impersonate;
let data = client.query_as(
    &json!({"todos": {}}),
    &Impersonate::Email("alice@example.com".into()),
).await?;
```

### Typed Queries

```rust
// Using the query builder from a derived entity
let q: serde_json::Value = Product::query()
    .where_eq("draft", false)
    .where_gt("price", 10.0_f64)
    .order("price", "desc")
    .limit(20)
    .build()
    .into(); // instant_core::value::Value -> serde_json::Value

let data = client.query(&q).await?;
```

### Transactions

```rust
// Raw transaction steps
let tx = json!([
    ["update", "todos", "todo-1", {"text": "Buy milk", "done": false}],
    ["update", "todos", "todo-2", {"text": "Write Rust", "done": true}],
]);
client.transact(&tx).await?;

// Using the transaction builder
use instant_core::instatx::tx;

let steps = vec![
    tx("todos", "todo-1").update(val!({"text": "Buy milk", "done": false})),
    tx("todos", "todo-2").delete(),
    tx("todos", "todo-3").merge(val!({"priority": 1})),
];
client.transact_chunks(&steps).await?;

// Link two entities
let link_tx = json!([
    ["link", "todos", "todo-1", {"owner": "user-1"}],
]);
client.transact(&link_tx).await?;

// Typed create
let product = Product { slug: "widget".into(), title: "Widget".into(), price: 9.99, description: None, draft: false };
let chunk = Product::create("product-1", &product);
client.transact_chunks(&[chunk]).await?;
```

### Authentication

```rust
// Create a magic code (for testing — code returned directly, no email sent)
let magic = client.create_magic_code("alice@example.com").await?;

// Verify the code and get the user
let result = client.verify_magic_code("alice@example.com", &magic.code).await?;
println!("User ID: {}", result.user.id);

// Or send a real magic code email
client.send_magic_code("alice@example.com").await?;

// Create/get a refresh token for a user
let user = client.create_token_by_email("alice@example.com").await?;
println!("Token: {:?}", user.refresh_token);

// User management
let user = client.get_user_by_email("alice@example.com").await?;
client.sign_out_by_email("alice@example.com").await?;
client.delete_user_by_email("alice@example.com").await?;
```

### Schema Management

```rust
// Pull current schema from your app
let current = client.pull_schema().await?;

// Plan changes (dry run)
let plan = client.push_schema_plan(&new_schema).await?;

// Apply changes
client.push_schema_apply(&new_schema).await?;

// Or one-shot deploy
client.deploy_schema(&new_schema).await?;

// Pull permission rules
let perms = client.pull_perms().await?;
```

## Real-Time Client

The WebSocket client provides live query subscriptions, rooms, presence, and topic messaging.

### Async Client

```rust
use instant_client::{InstantAsync, ConnectionConfig};
use futures_util::StreamExt;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Authenticate with admin token (or use ConnectionConfig::user() for user auth)
    let config = ConnectionConfig::admin("your-app-id", "your-admin-token");

    let client = InstantAsync::new(config).await?;

    // One-shot query
    let data = client.query(&json!({"todos": {}})).await?;
    println!("Todos: {:#}", data);

    // Subscribe to live updates (returns a Stream)
    let mut stream = client.subscribe(&json!({"todos": {}})).await;
    while let Some(data) = stream.next().await {
        println!("Update: {:#}", data);
    }

    client.close().await;
    Ok(())
}
```

### Sync Client

```rust
use instant_client::{InstantSync, ConnectionConfig};
use serde_json::json;

// Must be called within a tokio runtime
let config = ConnectionConfig::admin("your-app-id", "your-admin-token");
let client = InstantSync::new(config)?;

// Blocking query
let result = client.query(&json!({"todos": {}}));
if let Some(data) = result.data {
    println!("Todos: {:#}", data);
}

// Subscribe with a callback
let _sub = client.subscribe(&json!({"todos": {}}), |result| {
    if let Some(data) = result.data {
        println!("Update: {:#}", data);
    }
});

// Transaction
client.transact(&json!([
    ["update", "todos", "new-id", {"text": "Hello", "done": false}]
]))?;
```

### Rooms and Presence

```rust
use futures_util::StreamExt;
use instant_client::{InstantAsync, ConnectionConfig};

let config = ConnectionConfig::admin("your-app-id", "your-admin-token");
let client = InstantAsync::new(config).await?;

// Join a room and receive presence updates
let mut presence = client.join_room("chat", "room-1").await;
while let Some(update) = presence.next().await {
    // update contains: { "peers": { "peer-id": { ...data }, ... } }
    println!("Presence: {:#}", update);
}

// Subscribe to ephemeral topic messages
let mut topics = client.subscribe_topic("chat", "room-1", "typing").await;
while let Some(msg) = topics.next().await {
    println!("Topic: {:#}", msg);
}

// Leave a room
client.leave_room("chat", "room-1").await;
```

### Stream Types

| Stream | Yields | Use Case |
|--------|--------|----------|
| `QueryStream` | `Value` | Live query results, re-emits on every server update |
| `PresenceStream` | `Value` | Who's online, cursor positions, user state |
| `TopicStream` | `Value` | Ephemeral messages (typing indicators, reactions, etc.) |

All streams implement `futures::Stream` and work with `StreamExt` combinators.

## Testing

### Ephemeral Database Pool

The test utilities provide a pool of ephemeral InstantDB apps for fast, parallel integration tests.

```rust
use instant_test::DbPool;
use serde_json::json;

#[tokio::test]
async fn test_todos() {
    let pool = DbPool::init(4).await; // Create 4 ephemeral apps
    let db = pool.checkout(None).await.expect("no db available");

    // Use db.admin_client for queries and transactions
    db.admin_client.transact(&json!([
        ["update", "todos", "t1", {"text": "Test", "done": false}]
    ])).await.unwrap();

    let data = db.admin_client.query(&json!({"todos": {}})).await.unwrap();
    assert_eq!(data["todos"].as_array().unwrap().len(), 1);

    pool.checkin(db).await; // Return to pool for reuse
}
```

### `#[instant_test]` Macro

The `instant_test` attribute macro handles all the boilerplate:

```rust
use instant_test_macros::instant_test;
use serde_json::json;

#[instant_test(schema = AppSchema)]
async fn test_create_product(db: EphemeralDb) {
    // Schema is deployed automatically, db is checked out from the pool
    db.admin_client.transact(&json!([
        ["update", "products", "p1", {"slug": "widget", "title": "Widget", "price": 9.99}]
    ])).await.unwrap();

    let data = db.admin_client.query(&json!({"products": {}})).await.unwrap();
    assert_eq!(data["products"].as_array().unwrap().len(), 1);
    // db is automatically returned to the pool
}
```

## Examples

### Running Examples

```bash
# Interactive showcase (creates ephemeral app, opens browser)
cargo run -p hello-world-demo

# Basic CRUD operations
cargo run -p basic-crud

# Typed schema with derive macros
cargo run -p typed-schema

# Real-time subscriptions via WebSocket
cargo run -p realtime-subscriptions

# Rooms, presence, and topics
cargo run -p rooms-presence

# Authentication flow
cargo run -p auth-flow
```

### Example Overview

| Example | Features |
|---------|----------|
| [`hello_world`](examples/hello_world) | Full interactive demo — counter, chat, todos, drawing, tic-tac-toe |
| [`basic_crud`](examples/basic_crud) | Create, read, update, delete with raw JSON |
| [`typed_schema`](examples/typed_schema) | Schema definition with derive macros, typed queries, schema deployment |
| [`realtime_subscriptions`](examples/realtime_subscriptions) | WebSocket client, live query streams, concurrent subscriptions |
| [`rooms_presence`](examples/rooms_presence) | Rooms, presence tracking, topic pub/sub |
| [`auth_flow`](examples/auth_flow) | Magic codes, tokens, user management, impersonated queries |

## Architecture

```
┌─────────────────────────────────────────────────┐
│                  Your Application                │
├────────────────┬───────────────┬─────────────────┤
│ instant-schema │ instant-admin │ instant-client   │
│   (macros)     │  (HTTP API)   │  (WebSocket)     │
├────────────────┴───────────────┴─────────────────┤
│                  instant-core                     │
│   InstaQL · InstaML · Datalog · Schema · Values   │
├──────────────────────────────────────────────────┤
│                InstantDB Cloud                    │
│        (api.instantdb.com / WebSocket)            │
└──────────────────────────────────────────────────┘
```

- **instant-core** is the foundation — all other crates depend on it
- **instant-schema** generates `InstantEntity`/`InstantLinks` trait impls at compile time
- **instant-admin** talks to the REST API (server-side, authenticated with admin token)
- **instant-client** talks over WebSocket (client-side, supports anonymous + authenticated)
- Data is stored as triples `(entity_id, attribute, value)` internally
- Queries compile to datalog patterns for flexible, relational-style querying

## License

MIT
