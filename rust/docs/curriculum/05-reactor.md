# Lesson 5: Reactor & WebSocket Connection

**Time:** 45 minutes
**Difficulty:** Advanced
**Files:** `crates/instant-client/src/reactor.rs`, `crates/instant-client/src/connection.rs`, `crates/instant-client/src/protocol.rs`

## What You'll Learn

- What the Reactor is and why it exists
- How `tokio::select!` multiplexes futures in an event loop
- How channels replace callbacks for real-time communication
- `Arc<RwLock<T>>` for shared mutable state across async tasks
- The `Transport` trait: Rust's alternative to class inheritance
- Connection lifecycle with exponential backoff

## Prerequisites

- Lessons 1-4 (triple store, datalog, instaql, instaml)
- Basic understanding of async programming (Promises in JS)

---

## 1. What is the Reactor?

The Reactor is the heart of the InstantDB client. It is the event loop that:

1. Manages the WebSocket connection to the InstantDB server
2. Sends and receives protocol messages (queries, mutations, room events)
3. Maintains all client-side state: query subscriptions, pending transactions, room presence
4. Applies optimistic mutations locally before the server confirms them
5. Reconnects automatically with exponential backoff when the connection drops

In the JS SDK, this is `Reactor.js` -- a class with callbacks and event emitters. In Rust, it is a struct with channels and async tasks.

### The 10,000-Foot View

```
Your App
  |
  v
Reactor (owns everything)
  |
  ├── WebSocket connection (via Transport trait)
  ├── Query subscriptions (watch channels)
  ├── Pending mutations (optimistic updates)
  ├── Room presence (watch channels)
  └── Connection status (watch channel)
```

Every interaction your app has with InstantDB goes through the Reactor. When you subscribe to a query, the Reactor tells the server. When the server sends back results, the Reactor processes them through the triple store and instaql pipeline from Lessons 1-3, then pushes user-facing JSON to your subscriber.

---

## 2. The Protocol: Messages on the Wire

Before we look at the event loop, we need to understand what flows over the WebSocket. Open `protocol.rs` -- it defines two enums:

### Client -> Server (`ClientMessage`)

```rust
// From crates/instant-client/src/protocol.rs

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "op")]               // <-- JSON gets an "op" field for the variant name
pub enum ClientMessage {
    #[serde(rename = "init")]
    Init {
        #[serde(rename = "app-id")]          // Rust field: app_id, wire name: "app-id"
        app_id: String,
        #[serde(rename = "refresh-token", skip_serializing_if = "Option::is_none")]
        refresh_token: Option<String>,
        #[serde(rename = "__admin-token", skip_serializing_if = "Option::is_none")]
        admin_token: Option<String>,
    },

    #[serde(rename = "add-query")]
    AddQuery {
        q: Value,
        #[serde(rename = "return-type", skip_serializing_if = "Option::is_none")]
        return_type: Option<String>,
    },

    #[serde(rename = "transact")]
    Transact {
        #[serde(rename = "tx-steps")]
        tx_steps: Value,
    },

    #[serde(rename = "join-room")]
    JoinRoom {
        #[serde(rename = "room-type")]
        room_type: String,
        #[serde(rename = "room-id")]
        room_id: String,
    },
    // ... SetPresence, ClientBroadcast, StartStream, etc.
}
```

### Server -> Client (`ServerMessage`)

```rust
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op")]
pub enum ServerMessage {
    #[serde(rename = "init-ok")]
    InitOk {
        #[serde(rename = "session-id")]
        session_id: String,
        #[serde(rename = "client-id", default)]
        client_id: Option<String>,
        #[serde(default)]
        user: Option<Value>,
        #[serde(default)]
        attrs: Option<Value>,            // The attribute catalog!
    },

    #[serde(rename = "add-query-ok")]
    AddQueryOk {
        q: Value,
        result: Value,                   // Raw datalog triples
        #[serde(rename = "processed-tx-id", default)]
        processed_tx_id: Option<i64>,
    },

    #[serde(rename = "transact-ok")]
    TransactOk {
        #[serde(rename = "tx-id")]
        tx_id: Option<i64>,
    },

    #[serde(rename = "error")]
    Error {
        message: String,
        #[serde(default)]
        hint: Option<Value>,
    },
    // ... RefreshOk, RefreshPresence, ServerBroadcast, etc.
}
```

**New Rust concepts here:**

- **`#[serde(tag = "op")]`** -- This is a "tagged enum." When serialized, the JSON gets an `"op"` field whose value is the variant name. So `ClientMessage::Init { ... }` becomes `{"op": "init", "app-id": "...", ...}`. This replaces the manual `switch (msg.op)` you'd write in JS.

- **`#[serde(rename = "app-id")]`** -- Rust identifiers can't have hyphens, but the wire format uses them. `rename` bridges the gap.

- **`#[serde(skip_serializing_if = "Option::is_none")]`** -- Don't include the field in JSON if it's `None`. This keeps the wire format clean.

### JS vs Rust: Message Handling

| JS (Reactor.js) | Rust (protocol.rs) |
|---|---|
| `{ op: "init", "app-id": appId }` -- plain object | `ClientMessage::Init { app_id, ... }` -- typed enum variant |
| `switch (msg.op)` -- string matching, can miss cases | `match msg { ... }` -- compiler error if you miss a variant |
| Runtime crash on unexpected field | Compile-time error on wrong field name |
| `JSON.stringify(msg)` | `serde_json::to_string(&msg)?` |
| `JSON.parse(text)` | `serde_json::from_str::<ServerMessage>(&text)?` |

The big win: in Rust, if the server adds a new message type and you update `ServerMessage`, the compiler forces you to handle it in every `match`. In JS, you'd silently ignore it until a user hit a bug.

---

## 3. The Transport Layer

Before the Reactor can process messages, it needs a WebSocket connection. Open `connection.rs`:

### The Transport Trait

```rust
// From crates/instant-client/src/connection.rs

/// Platform-agnostic transport trait for sending/receiving WebSocket messages.
pub trait Transport: Send + Sync {
    fn send(&self, msg: ClientMessage) -> impl std::future::Future<Output = Result<()>> + Send;
    fn is_open(&self) -> bool;
    fn close(&self) -> impl std::future::Future<Output = Result<()>> + Send;
}
```

**What is a trait?** A trait is Rust's version of an interface. It says "anything that implements `Transport` must provide `send`, `is_open`, and `close`." But unlike a JS/TS interface, traits carry real guarantees:

- **`Send + Sync`** -- These are marker traits. `Send` means the transport can be transferred between threads. `Sync` means it can be shared between threads. The compiler checks these at compile time -- you can't accidentally use a non-thread-safe transport in an async runtime.

- **`impl Future<Output = Result<()>> + Send`** -- This is how you declare "this is an async method that returns a Result." The `+ Send` means the future itself is safe to move across threads.

### JS vs Rust: Polymorphism

| JS | Rust |
|---|---|
| `class WebSocket extends EventEmitter` | `trait Transport: Send + Sync` |
| Runtime duck typing ("has `.send()`?") | Compile-time checked (`impl Transport for ...`) |
| `class MockSocket extends EventEmitter` | `impl Transport for MockTransport` |
| Class inheritance hierarchy | Flat trait implementations (no inheritance chain) |

### NativeTransport: The Real WebSocket

```rust
pub struct NativeTransport {
    write: Arc<Mutex<Option<futures_util::stream::SplitSink<WsStream, Message>>>>,
    open: Arc<std::sync::atomic::AtomicBool>,
}
```

That type looks complex. Let's break it down:

- **`WsStream`** -- A WebSocket connection from the `tokio-tungstenite` crate (the Rust equivalent of the browser's `WebSocket` API).
- **`.split()`** -- Splits the stream into a read half and a write half so they can be used concurrently. In JS, the WebSocket handles this internally; in Rust, you make it explicit.
- **`Arc<Mutex<Option<...>>>`** -- This is Rust's way of saying "multiple owners, exclusive access, might be empty." We'll explain this layer by layer below.

### Connecting

```rust
impl NativeTransport {
    pub async fn connect(uri: &str) -> Result<(Self, mpsc::UnboundedReceiver<ServerMessage>)> {
        let (ws_stream, _response) = tokio_tungstenite::connect_async(uri).await?;
        let (write, read) = ws_stream.split();

        let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (tx, rx) = mpsc::unbounded_channel();

        let write = Arc::new(Mutex::new(Some(write)));

        // Spawn a background task to read incoming messages
        tokio::spawn(async move {
            let mut read = read;
            while let Some(msg_result) = read.next().await {
                match msg_result {
                    Ok(Message::Text(text)) => {
                        match serde_json::from_str::<ServerMessage>(&text) {
                            Ok(server_msg) => {
                                if tx.send(server_msg).is_err() {
                                    break;  // Receiver dropped, stop reading
                                }
                            }
                            Err(_e) => {} // Unknown format, skip
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        // Respond to keep-alive pings
                        let mut guard = write_for_pong.lock().await;
                        if let Some(ref mut w) = *guard {
                            let _ = w.send(Message::Pong(payload)).await;
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => {
                        open_clone.store(false, std::sync::atomic::Ordering::SeqCst);
                        break;
                    }
                    _ => {}
                }
            }
        });

        Ok((NativeTransport { write, open }, rx))
    }
}
```

**Key pattern: the return type is a tuple `(Self, Receiver)`.**

In JS, a WebSocket fires events when messages arrive. In Rust, `connect` returns two things:
1. The transport (for sending messages)
2. A channel receiver (for receiving messages)

The read task runs in the background and pushes `ServerMessage`s into the channel. The Reactor reads from that channel in its event loop. This is the **channel-based architecture** that replaces callbacks.

---

## 4. Key Rust Concept: `Arc<RwLock<T>>`

The Reactor needs to share mutable state across multiple async tasks. In JS, this is trivial -- everything is single-threaded, so you just mutate a property. In Rust, the compiler forces you to be explicit about shared mutation:

```
Arc<RwLock<ReactorState>>
 |     |         |
 |     |         └── The actual data (queries, rooms, pending txs, etc.)
 |     └── Read-Write lock: many readers OR one writer at a time
 └── Atomic Reference Count: multiple owners, freed when last owner drops
```

### Layer by layer:

**`ReactorState`** -- A plain struct with all the mutable state:

```rust
pub struct ReactorState {
    config: ConnectionConfig,
    session_id: Option<String>,
    attrs_store: Option<AttrsStore>,        // Attribute catalog from server
    queries: HashMap<String, QuerySub>,     // Active query subscriptions
    pending_txs: Vec<PendingTx>,            // Awaiting TransactOk
    rooms: HashMap<String, RoomState>,      // Joined rooms
    server_store: Option<store::Store>,     // Triple store from server
    pending_mutations: Vec<PendingMutation>, // Optimistic updates
    next_event_id: u64,                     // Counter for unique IDs
    // ...
}
```

**`RwLock<ReactorState>`** -- Allows many readers at the same time, but only one writer. Reading is cheap; writing blocks other access.

```rust
// Reading (non-exclusive, many can do this at once):
let s = self.state.read().await;
let session = s.session_id.clone();

// Writing (exclusive, blocks all other access):
let mut s = self.state.write().await;
s.session_id = Some("sess-123".to_string());
```

**`Arc<RwLock<ReactorState>>`** -- `Arc` (Atomic Reference Count) lets multiple owners hold a reference to the same `RwLock`. When the Reactor spawns a background task, it `clone()`s the `Arc` -- both the Reactor and the task point to the same state.

### JS equivalent (conceptual):

```javascript
// JS: just mutate freely (single-threaded)
this.state.sessionId = "sess-123";

// Rust: must acquire a lock (multi-threaded safety)
let mut s = self.state.write().await;
s.session_id = Some("sess-123".to_string());
```

---

## 5. Key Rust Concept: Channels (`mpsc`, `watch`, `oneshot`)

The Reactor uses three kinds of channels. Think of channels as thread-safe queues for passing messages between async tasks.

### `mpsc::unbounded_channel` -- Multiple Producers, Single Consumer

Used for outgoing messages. Your app code and reconnection logic both push messages; the event loop reads them.

```rust
let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();

// Sending (can clone tx and send from anywhere):
let _ = self.outgoing_tx.send(ClientMessage::AddQuery { q: query, return_type: None });

// Receiving (in the event loop):
Some(out_msg) = outgoing_rx.recv() => {
    let _ = transport.send(out_msg).await;
}
```

### `watch::channel` -- Single Value, Many Observers

Used for query results and connection status. When the value changes, all observers see the new value.

```rust
let (tx, rx) = watch::channel(None);  // Initial value: None

// Update (only the latest value is stored):
let _ = tx.send(Some(json!({"todos": [{"id": "1", "text": "Buy milk"}]})));

// Subscribe (returns a new receiver):
let mut rx = reactor.subscribe(query).await;
while rx.changed().await.is_ok() {
    let result = rx.borrow().clone();
    println!("Query updated: {:?}", result);
}
```

### `oneshot::channel` -- One-Shot Response

Used for transactions. You send a mutation and await exactly one response (success or error).

```rust
let (result_tx, result_rx) = tokio::sync::oneshot::channel();

// Store result_tx in pending_txs...
// When TransactOk arrives:
let _ = pending.result_sender.send(Ok(tx_id));

// The caller awaits:
match result_rx.await {
    Ok(Ok(tx_id)) => println!("Transaction confirmed: {:?}", tx_id),
    Ok(Err(e)) => println!("Transaction failed: {}", e),
    Err(_) => println!("Connection dropped"),
}
```

### JS vs Rust: Communication Patterns

| Pattern | JS | Rust |
|---|---|---|
| "Notify me when this changes" | `emitter.on('change', callback)` | `watch::channel` |
| "Send a message, get one response" | `fetch().then(callback)` | `oneshot::channel` |
| "Queue of messages" | `EventEmitter` / callback queue | `mpsc::channel` |
| "Stop everything" | `emitter.emit('close')` | `mpsc::channel(1)` (shutdown signal) |

---

## 6. The Event Loop: `tokio::select!`

This is where everything comes together. The Reactor's `start()` method spawns a background task with the main event loop:

```rust
// From crates/instant-client/src/reactor.rs (simplified)

pub async fn start(&self) -> Result<()> {
    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
    let state = self.state.clone();         // Clone the Arc, not the data

    tokio::spawn(async move {               // Spawn a background task
        let mut backoff = Backoff::new();

        loop {                              // Outer loop: reconnection
            let _ = status_tx.send(ConnectionStatus::Connecting);

            match NativeTransport::connect(&config.ws_uri).await {
                Ok((transport, mut rx)) => {
                    backoff.reset();
                    let _ = status_tx.send(ConnectionStatus::Opened);

                    // Send init message
                    transport.send(config.init_message()).await?;

                    // Re-subscribe existing queries after reconnect
                    {
                        let s = state.read().await;
                        for sub in s.queries.values() {
                            let _ = transport.send(ClientMessage::AddQuery {
                                q: sub.query.clone(),
                                return_type: None,
                            }).await;
                        }
                    }

                    // Inner loop: message processing
                    loop {
                        tokio::select! {
                            Some(server_msg) = rx.recv() => {
                                // Server sent us something
                                Self::handle_server_message(&state, ..., server_msg).await;
                            }
                            Some(out_msg) = outgoing_rx.recv() => {
                                // Our app wants to send something
                                let _ = transport.send(out_msg).await;
                            }
                            _ = shutdown_rx.recv() => {
                                // Shutdown requested
                                let _ = transport.close().await;
                                return;
                            }
                        }
                    }
                }
                Err(_e) => {
                    // Connection failed -- wait and retry
                    let delay = backoff.next_delay();
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {} // Wait
                        _ = shutdown_rx.recv() => { return; } // Unless shutdown
                    }
                }
            }
        }
    });

    Ok(())
}
```

**`tokio::select!`** is the multiplexer. It waits on multiple futures simultaneously and runs the first one that completes. This is how a single task handles:
- Incoming server messages
- Outgoing client messages
- Shutdown signals

...all without threads or callbacks.

### JS vs Rust: Event Loops

| JS | Rust |
|---|---|
| Browser/Node event loop (implicit) | `tokio` runtime (explicit) |
| `ws.on('message', handler)` | `tokio::select! { msg = rx.recv() => ... }` |
| `setTimeout(reconnect, delay)` | `tokio::time::sleep(delay).await` |
| `Promise.race([...])` | `tokio::select! { ... }` |
| Runs forever unless you `close()` | Returns from the async block to stop |

---

## 7. Connection Lifecycle

The full lifecycle looks like this:

```
Connecting ──> Opened ──> (send init) ──> Authenticated
    ^              |                           |
    |              v (disconnect)              v (disconnect)
    └── Backoff <──┘                           │
        500ms -> 1s -> 2s -> 4s -> ... -> 30s  │
        ^                                       │
        └───────────────────────────────────────┘
```

### Exponential Backoff

When the connection drops, the Reactor doesn't immediately reconnect. It waits longer each time:

```rust
// From crates/instant-client/src/connection.rs

pub struct Backoff {
    base_ms: u64,   // 500
    max_ms: u64,    // 30,000
    attempt: u32,
}

impl Backoff {
    pub fn next_delay(&mut self) -> std::time::Duration {
        let delay_ms = (self.base_ms * 2u64.saturating_pow(self.attempt)).min(self.max_ms);
        self.attempt = self.attempt.saturating_add(1);
        std::time::Duration::from_millis(delay_ms)
    }

    pub fn reset(&mut self) {
        self.attempt = 0;
    }
}
```

Attempt 0: 500ms. Attempt 1: 1s. Attempt 2: 2s. And so on, capped at 30s. When the connection succeeds, `reset()` sets it back to 0.

**`saturating_pow` and `saturating_add`** -- These prevent integer overflow. Instead of panicking or wrapping, they clamp to the maximum value. Rust makes you think about overflow; JS just gives you `Infinity`.

### Reconnect Replay

After reconnecting, the Reactor re-subscribes all active queries, re-joins all rooms, and re-sends unconfirmed mutations:

```rust
// Re-subscribe existing queries
for sub in s.queries.values() {
    let _ = transport.send(ClientMessage::AddQuery {
        q: sub.query.clone(), return_type: None,
    }).await;
}

// Re-join rooms
for room in s.rooms.values() {
    let _ = transport.send(ClientMessage::JoinRoom {
        room_type: room.room_type.clone(),
        room_id: room.room_id.clone(),
    }).await;
}

// Re-flush unconfirmed mutations
for mutation in &s.pending_mutations {
    if mutation.tx_id.is_none() {  // Not yet confirmed by server
        let _ = transport.send(ClientMessage::Transact {
            tx_steps: mutation.tx_steps_json.clone(),
        }).await;
    }
}
```

This means your app doesn't need to handle reconnection. The Reactor does it automatically.

---

## 8. Query Processing Pipeline

When the server sends an `AddQueryOk` or `RefreshOk`, the Reactor processes it through the pipeline you learned in Lessons 1-3:

```
Server result (raw datalog triples)
       |
       v
extract_triples()         -- Walk the nested tree, flatten to [e, a, v, t]
       |
       v
store::create_store()     -- Build EAV/AEV/VAE indexes (Lesson 1)
       |
       v
apply pending mutations   -- Overlay optimistic changes
       |
       v
instaql::query()          -- Run the query against the store (Lesson 3)
       |
       v
watch::Sender             -- Push {"todos": [{id, text, done}]} to subscribers
```

The `extract_triples` function walks the server's nested result format:

```rust
fn extract_triples(result: &Value) -> Vec<Vec<Value>> {
    let mut triples = Vec::new();
    if let Some(nodes) = result.as_array() {
        extract_triples_inner(nodes, &mut triples);
    }
    triples
}

fn extract_triples_inner(nodes: &[Value], acc: &mut Vec<Vec<Value>>) {
    for node in nodes {
        if let Some(join_rows) = node
            .get("data")
            .and_then(|d| d.get("datalog-result"))
            .and_then(|dr| dr.get("join-rows"))
            .and_then(|jr| jr.as_array())
        {
            for row in join_rows {
                if let Some(triples_in_row) = row.as_array() {
                    for triple in triples_in_row {
                        if let Some(arr) = triple.as_array() {
                            acc.push(arr.clone());
                        }
                    }
                }
            }
        }
        // Recurse into child nodes
        if let Some(children) = node.get("child-nodes").and_then(|c| c.as_array()) {
            extract_triples_inner(children, acc);
        }
    }
}
```

**`.and_then()`** -- This is Option chaining. Each step returns `Option<&Value>`, and `and_then` only continues if the previous step was `Some`. In JS you'd write `node?.data?.["datalog-result"]?.["join-rows"]` -- the `?.` optional chaining operator. In Rust, `and_then` serves the same purpose but is more explicit.

---

## 9. Optimistic Mutations

When you call `transact()`, the Reactor doesn't wait for the server. It applies the mutation locally first, re-evaluates all queries against the updated store, and notifies subscribers immediately. This is "optimistic updating."

```rust
pub async fn transact(&self, tx_steps: Value) -> Result<Option<i64>> {
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();

    {
        let mut s = self.state.write().await;
        let event_id = s.next_event_id;
        s.next_event_id += 1;

        // Store the pending mutation
        s.pending_mutations.push(PendingMutation {
            event_id,
            tx_steps: core_steps,
            tx_steps_json: tx_steps.clone(),
            tx_id: None,       // Not confirmed yet
            order: event_id,
        });

        // Re-evaluate queries with optimistic updates applied
        Self::recompute_queries_with_optimistic(&mut s);
    }

    // Send to server
    let _ = self.outgoing_tx.send(ClientMessage::Transact { tx_steps });

    // Wait for server confirmation (30s timeout)
    match tokio::time::timeout(Duration::from_secs(30), result_rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err(ClientError::ConnectionClosed),
        Err(_) => Err(ClientError::Timeout("transaction timed out after 30s".into())),
    }
}
```

When `TransactOk` arrives from the server, the mutation is marked as confirmed. When the server sends a `RefreshOk` that includes the transaction, the pending mutation is cleaned up.

If the server sends `Error` instead, the mutation is removed and queries are recomputed without it -- the optimistic change is rolled back.

---

## 10. Subscribing to Queries

Here's how the public API works:

```rust
pub async fn subscribe(&self, query: Value) -> watch::Receiver<Option<Value>> {
    let hash = ReactorState::query_hash(&query);      // FNV hash for dedup
    let mut s = self.state.write().await;

    // If already subscribed, return existing receiver
    if let Some(sub) = s.queries.get(&hash) {
        return sub.result.subscribe();
    }

    // Create new subscription
    let (tx, rx) = watch::channel(None);
    s.queries.insert(hash, QuerySub {
        query: query.clone(),
        result: tx,
        processed_tx_id: None,
    });

    drop(s);   // Release the lock BEFORE sending (avoid deadlock)

    // Tell the server
    let _ = self.outgoing_tx.send(ClientMessage::AddQuery {
        q: query,
        return_type: None,
    });

    rx
}
```

**`drop(s)` before sending** -- This is a common Rust pattern. The `RwLock` write guard `s` holds exclusive access. If the outgoing channel handler also tries to read state, you get a deadlock. Explicitly dropping the guard releases the lock. In JS this is never an issue because everything is single-threaded.

### Usage from your app:

```rust
let query = serde_json::json!({"todos": {}});
let mut rx = reactor.subscribe(query).await;

// rx is a watch::Receiver -- it updates whenever the query result changes
while rx.changed().await.is_ok() {
    let result = rx.borrow().clone();
    println!("Todos: {:?}", result);
}
```

---

## Summary: JS vs Rust Side by Side

| Concept | JS SDK | Rust SDK |
|---|---|---|
| Event loop | Browser/Node built-in | `tokio::spawn` + `tokio::select!` |
| State sharing | `this.state` (single-threaded) | `Arc<RwLock<ReactorState>>` |
| Query updates | `callback(result)` | `watch::channel` |
| Transaction result | `Promise` / `.then()` | `oneshot::channel` + `.await` |
| Message queue | `EventEmitter` | `mpsc::unbounded_channel` |
| Reconnection | `setTimeout` | `tokio::time::sleep` in a loop |
| WebSocket | `new WebSocket(url)` | `NativeTransport::connect(url)` |
| Polymorphism | `class extends` | `trait Transport` |
| Message format | Plain objects + `switch` | Tagged enums + `match` |

---

## Exercises

### Exercise 1: Trace a Query Through the System

Using the actual code in `reactor.rs`, trace what happens when you call `reactor.subscribe(json!({"todos": {}}))`. Write down each step:

1. What does `subscribe()` do with the query?
2. What message gets sent to the server?
3. When `AddQueryOk` arrives, what functions process the result?
4. How does the processed result reach your `watch::Receiver`?

**Hint:** Follow the query hash through `subscribe()`, then look at the `ServerMessage::AddQueryOk` arm in `handle_server_message`.

### Exercise 2: Draw the Channel Map

The Reactor uses multiple channels. Draw a diagram showing:

- Which tasks produce messages to each channel
- Which tasks consume messages from each channel
- What type of data flows through each

Channels to map:
- `outgoing_tx` / `outgoing_rx` (mpsc)
- `status_tx` / `status_rx` (watch)
- `auth_tx` / `auth_rx` (watch)
- Query subscription `result` (watch, per query)
- `shutdown_tx` / `shutdown_rx` (mpsc)
- `mutation_error_tx` / `mutation_error_rx` (mpsc)

### Exercise 3: Implement a Connection Status Logger

Write a function that subscribes to the Reactor's connection status and logs every change:

```rust
async fn log_connection_status(reactor: &Reactor) {
    let mut rx = reactor.subscribe_connection_status();
    // TODO: Loop, printing each status change.
    // What method do you call on rx to wait for the next change?
    // What method do you call to read the current value?
}
```

**Hint:** Look at how `watch::Receiver` works -- you need `rx.changed().await` and `rx.borrow()`.

---

**Next:** [Lesson 6: Authentication](06-auth.md) -- How auth flows work over HTTP alongside the WebSocket connection.
