# Lesson 7: Rooms, Presence, and Topics

**Difficulty:** Advanced
**Time:** 35 minutes
**Key Rust Concepts:** `Stream` trait, `Pin<Box<dyn Stream>>`, `tokio::select!`, `serde_json::Value`

## What You'll Learn

InstantDB rooms give you ephemeral real-time channels -- places where clients can see who else is online (**presence**) and send fire-and-forget messages (**topics**). Rooms are separate from the database -- nothing gets persisted. Think of them as live collaboration channels layered on top of your data.

This lesson covers:
1. What rooms, presence, and topics are
2. How the JS room API maps to Rust streams
3. The `Stream` trait and why streams need pinning
4. How `tokio::select!` multiplexes multiple streams
5. How the TUI rooms example ties it all together

## 1. What Are Rooms?

A **room** is an ephemeral real-time channel identified by a type and an ID -- for example, `("chat", "lobby")` or `("document", "doc-123")`. Rooms exist only while someone is in them. They support two features:

- **Presence:** "Who is here right now, and what data have they shared?" Each client can publish a blob of data (cursor position, typing status, username) that all other peers in the room can see. When a client disconnects, their presence disappears automatically.

- **Topics:** One-shot broadcast messages to everyone in the room. Topics are never stored -- if nobody is listening when you send, the message is lost. Think emoji reactions, typing indicators, or cursor movement events.

### Rooms vs. Database Queries

| Feature | Database (query/transact) | Rooms (presence/topics) |
|---------|--------------------------|------------------------|
| Persisted? | Yes | No |
| Survives disconnect? | Yes | No |
| Delivery | Guaranteed (subscriptions) | Best-effort (ephemeral) |
| Use case | Application data | Collaboration features |

## 2. Three Concepts: Rooms, Presence, Topics

### JS SDK

```javascript
// Join a room
const room = db.room("chat", "lobby");

// Presence -- share your status, see others
room.publishPresence({ name: "Alice", status: "online" });
const { peers } = room.usePresence();
// peers = { "peer-abc": { name: "Alice", ... }, "peer-def": { name: "Bob", ... } }

// Topics -- fire-and-forget messages
room.publishTopic("emoji", { emoji: "wave" });
room.subscribeTopic("emoji", (msg) => {
  console.log("Got emoji:", msg);
});
```

### Rust SDK

```rust
// Join a room -- returns a PresenceStream
let mut presence = client.join_room("chat", "lobby").await;

// Presence -- publish your data
client.publish_presence("chat", "lobby", &json!({
    "name": "Alice", "status": "online"
})).await;

// Read presence updates as a Stream
while let Some(update) = presence.next().await {
    if let Some(peers) = update.get("peers").and_then(|p| p.as_object()) {
        println!("{} peers online", peers.len());
    }
}

// Topics -- subscribe returns a TopicStream
let mut topics = client.subscribe_topic("chat", "lobby", "emoji").await;

// Publish a topic message (fire-and-forget)
client.publish_topic("chat", "lobby", "emoji", &json!({
    "emoji": "wave"
})).await?;

// Read topic messages as a Stream
while let Some(msg) = topics.next().await {
    println!("Got topic: {}", msg);
}

// Leave the room
client.leave_room("chat", "lobby").await;
```

The core difference: JS uses callbacks and hooks. Rust uses **streams** -- async iterators that yield values over time.

## 3. The Room Type

Open `crates/instant-client/src/rooms.rs`. The `Room` struct is a thin handle that holds a reference to the client:

```rust
pub struct Room<'a> {
    client: &'a InstantAsync,
    room_type: String,
    room_id: String,
}

impl<'a> Room<'a> {
    pub fn new(client: &'a InstantAsync, room_type: &str, room_id: &str) -> Self {
        Self {
            client,
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
        }
    }

    pub async fn subscribe_presence(&self) -> PresenceStream {
        self.client
            .join_room(&self.room_type, &self.room_id)
            .await
    }

    pub async fn subscribe_topic(&self, topic: &str) -> TopicStream {
        self.client
            .subscribe_topic(&self.room_type, &self.room_id, topic)
            .await
    }

    pub async fn leave(&self) {
        self.client
            .leave_room(&self.room_type, &self.room_id)
            .await;
    }
}
```

**New Rust concept: Lifetimes (`'a`).** The `'a` lifetime annotation says "this `Room` cannot outlive the `InstantAsync` it borrows from." This is Rust's way of preventing dangling references. In JS, the garbage collector handles this. In Rust, the compiler checks it at compile time.

The `Room` also carries two helper types:

```rust
pub struct RoomConfig {
    pub room_type: String,
    pub room_id: String,
}

pub struct PeerPresence {
    pub peer_id: String,
    pub data: Value,   // serde_json::Value -- any JSON blob
}
```

`PeerPresence` uses `serde_json::Value` for the `data` field because presence data is **user-defined** -- it could be `{ "name": "Alice" }` or `{ "cursor": { "x": 100, "y": 200 } }`. The Rust SDK doesn't know the shape ahead of time, so it uses a dynamic JSON type.

## 4. Key Rust Concept: The Stream Trait

In JS, you consume real-time data with callbacks:

```javascript
room.subscribeTopic("emoji", (msg) => { /* inverted control */ });
```

In Rust, you consume it with **streams**. A stream is like an async iterator -- it produces values over time:

```rust
// futures_util::stream::Stream
pub trait Stream {
    type Item;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>>;
}
```

You rarely call `poll_next` directly. Instead, you use `StreamExt` helper methods:

```rust
use futures_util::StreamExt;

// .next() -- get the next value (like an async iterator)
while let Some(value) = stream.next().await {
    println!("Got: {}", value);
}
```

### Three Stream Types in the Rooms API

Open `crates/instant-client/src/async_api.rs`. There are three stream types, each backed by a different channel:

**PresenceStream** -- backed by `watch::Receiver<Option<Value>>`

```rust
pub struct PresenceStream {
    rx: tokio::sync::watch::Receiver<Option<Value>>,
    pending: Option<Pin<Box<dyn Future<Output = ...> + Send>>>,
}
```

A `watch` channel always holds the latest value. When presence changes, the old value is replaced. This is perfect for presence: you only care about the current state, not the history.

**TopicStream** -- backed by `mpsc::UnboundedReceiver<Value>`

```rust
pub struct TopicStream {
    rx: tokio::sync::mpsc::UnboundedReceiver<Value>,
}
```

An `mpsc` (multi-producer, single-consumer) channel queues every message. This is right for topics: each message is a discrete event, and you don't want to miss any.

**QueryStream** -- same structure as PresenceStream but used for database subscriptions (covered in Lesson 5).

### Why the Different Channel Types Matter

| Channel | Semantics | Use case |
|---------|-----------|----------|
| `watch` | Latest-value-wins | Presence (who is here NOW) |
| `mpsc` | Queue every message | Topics (each event matters) |

If presence used `mpsc`, disconnected peers' old states would pile up in the queue. If topics used `watch`, rapid-fire messages would overwrite each other and you'd only see the last one.

## 5. Key Rust Concept: Pin and Why Streams Need It

Look at the `PresenceStream` implementation:

```rust
pub struct PresenceStream {
    rx: tokio::sync::watch::Receiver<Option<Value>>,
    pending: Option<Pin<Box<dyn Future<Output = Result<(), RecvError>> + Send>>>,
}
```

**New Rust concept: `Pin<Box<dyn Future>>`.**

The `pending` field stores a boxed, pinned future. Here is why each piece is needed:

- **`dyn Future`** -- The future's concrete type is unknown (it's an opaque async block), so we use a trait object.
- **`Box<...>`** -- Trait objects are dynamically sized, so they must be heap-allocated.
- **`Pin<...>`** -- Async futures contain internal references (to their own local variables). If the future moved in memory, those references would dangle. `Pin` tells the compiler "this value will not move," making it safe to poll.

The `Stream` trait itself requires `Pin`:

```rust
fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>>;
```

In practice, you almost never construct `Pin` manually. The `Box::pin(...)` helper and `pin_mut!` macro handle it:

```rust
let fut = this.pending.get_or_insert_with(|| {
    let mut rx = this.rx.clone();
    Box::pin(async move { rx.changed().await })
});
```

### The poll_next Implementation

Here is how `PresenceStream` implements `Stream`. Study the comments:

```rust
impl Stream for PresenceStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        // 1. Check if data is already available (non-blocking).
        if this.rx.has_changed().unwrap_or(false) {
            this.pending = None;
            match this.rx.borrow_and_update().clone() {
                Some(data) => return Poll::Ready(Some(data)),
                None => {} // initial None -- fall through
            }
        }

        // 2. No data yet. Create or poll a future that waits for changes.
        let fut = this.pending.get_or_insert_with(|| {
            let mut rx = this.rx.clone();
            Box::pin(async move { rx.changed().await })
        });

        // 3. Poll the future. If it completes, read the new value.
        match fut.as_mut().poll(cx) {
            Poll::Ready(Ok(())) => {
                this.pending = None;
                match this.rx.borrow_and_update().clone() {
                    Some(data) => Poll::Ready(Some(data)),
                    None => Poll::Pending,
                }
            }
            Poll::Ready(Err(_)) => {
                this.pending = None;
                Poll::Ready(None)  // sender dropped -- stream ends
            }
            Poll::Pending => Poll::Pending,  // no data yet, will wake later
        }
    }
}
```

Compare this to `TopicStream`, which is much simpler because `mpsc` already has the right semantics:

```rust
impl Stream for TopicStream {
    type Item = Value;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.rx.poll_recv(cx)
    }
}
```

## 6. Key Rust Concept: `serde_json::Value` for Dynamic Data

Presence and topic data are **user-defined** -- the SDK doesn't know what shape they'll be. The Rust SDK uses `serde_json::Value` for this:

```rust
// Publishing presence -- any JSON is valid
client.publish_presence("chat", "lobby", &json!({
    "name": "Alice",
    "cursor": { "x": 100, "y": 200 },
    "typing": true
})).await;
```

`serde_json::Value` is an enum that can hold any JSON value:

```rust
pub enum Value {
    Null,
    Bool(bool),
    Number(Number),
    String(String),
    Array(Vec<Value>),
    Object(Map<String, Value>),
}
```

You extract data using methods like `.get()`, `.as_str()`, `.as_object()`:

```rust
fn parse_presence(value: &serde_json::Value) -> (usize, Vec<String>) {
    if let Some(peers) = value.get("peers").and_then(|p| p.as_object()) {
        let names: Vec<String> = peers.keys().map(|id| id.to_string()).collect();
        (peers.len(), names)
    } else {
        (0, Vec::new())
    }
}
```

In JS, you'd just do `value.peers` and trust the shape. In Rust, every access returns an `Option` because the key might not exist or the type might not match. This forces you to handle missing data explicitly.

## 7. Key Rust Concept: `tokio::select!` for Multiplexing Streams

A real application needs to listen to multiple things at once: presence updates, topic messages, user input, timers. In JS, each callback runs independently. In Rust, you use **`tokio::select!`** to race multiple futures and handle whichever completes first.

From the TUI rooms example (`examples/tui_rooms/src/main.rs`):

```rust
loop {
    // Drain room events from the channel.
    while let Ok(event) = app.rx.try_recv() {
        match event {
            RoomEvent::PresenceUpdate { peers } => {
                app.online_peers = peers;
            }
            RoomEvent::TopicMessage { source, content } => {
                app.topic_messages.push((source, content));
            }
        }
    }

    terminal.draw(|frame| ui(frame, app))?;

    // Race: either the tick timer fires, or a keyboard event arrives.
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        event = events.next() => {
            if let Some(Ok(Event::Key(key))) = event {
                match key.code {
                    KeyCode::Char('q') => app.should_quit = true,
                    KeyCode::Char(c @ '1'..='5') => {
                        let n = c as u8 - b'0';
                        send_emoji(app, n).await?;
                    }
                    // ...
                }
            }
        }
    }
}
```

**How `select!` works:**

1. It starts polling all branches simultaneously.
2. Whichever branch completes first "wins" -- its code runs.
3. The other branches are cancelled.
4. The loop starts over, and `select!` polls them all again.

This is fundamentally different from JS event listeners. In JS, all listeners fire independently. In Rust, you explicitly choose which set of async operations to race, and you handle the winner synchronously.

## 8. Walking Through the TUI Rooms Example

Open `examples/tui_rooms/src/main.rs`. The example connects two clients to the same room to demonstrate presence and topics.

### Architecture

```
Client 1 (you)          Client 2 (simulated)
    |                        |
    |--- join_room() --------|--- join_room() --->  InstantDB Server
    |                        |
    |<-- PresenceStream -----|<-- PresenceStream
    |                        |<-- TopicStream (emoji)
    |                        |
    +--- mpsc channel -------+
              |
              v
         TUI event loop
         (tokio::select!)
```

### Step 1: Two Clients, One Room

```rust
let client1 = InstantAsync::new(config1).await?;
let client2 = InstantAsync::new(config2).await?;
```

Each `InstantAsync::new()` opens a separate WebSocket. From InstantDB's perspective, these are two independent users.

### Step 2: Join and Subscribe

```rust
let mut presence1 = app.client1.join_room("chat", "lobby").await;
let mut presence2 = app.client2.join_room("chat", "lobby").await;
let mut topic_stream = app.client2.subscribe_topic("chat", "lobby", "emoji").await;
```

Three streams are now active. Each runs in its own background task via `tokio::spawn`:

```rust
// Background task: consume client 1's presence stream
let tx1 = tx.clone();
tokio::spawn(async move {
    while let Some(update) = presence1.next().await {
        let (_count, peers) = parse_presence(&update);
        let _ = tx1.send(RoomEvent::PresenceUpdate { peers });
    }
});
```

Each background task reads from its stream and sends `RoomEvent`s through an `mpsc` channel to the main TUI loop. This is a common Rust pattern: **spawn background tasks that feed a single event channel**.

### Step 3: The Event Loop

The main loop drains the event channel, renders the UI, and handles keyboard input via `tokio::select!`. The presence update replaces the whole peer list (it is a snapshot, not a delta):

```rust
RoomEvent::PresenceUpdate { peers } => {
    app.online_peers = peers;
}
```

### Step 4: Sending a Topic

When you press 1-5, the TUI calls `send_emoji`:

```rust
async fn send_emoji(app: &mut App, n: u8) -> Result<(), Box<dyn std::error::Error>> {
    let emoji = emoji_for(n);
    // Add to local list (sender doesn't receive their own topic)
    app.topic_messages
        .push((app.client1_label.clone(), format!("{} {}", emoji, emoji_label(n))));
    Ok(())
}
```

Topic messages are ephemeral -- the server delivers them to all OTHER peers. The sender adds the message locally because it won't come back through the topic stream.

### Step 5: Cleanup

```rust
if app.client1_joined {
    app.client1.leave_room("chat", "lobby").await;
}
app.client1.close().await;
```

Always leave rooms explicitly before closing the client. This ensures the server cleans up presence data immediately instead of waiting for a timeout.

## 9. Presence vs Topics: When to Use Which

| Feature | Presence | Topics |
|---------|----------|--------|
| Mental model | State ("who's here?") | Events ("something happened") |
| Data lifecycle | Auto-removed on disconnect | Delivered once, then gone |
| Delivery | Latest value only | Every message matters |
| Channel type | `watch` (latest wins) | `mpsc` (queue all) |
| Examples | Online indicators, cursor positions, typing status | Emoji reactions, notifications, chat messages |

## 10. Try It

```bash
# Simple rooms example (non-interactive)
cargo run --example rooms_presence

# Interactive TUI with presence and topic messaging
cargo run --example tui_rooms
```

In the TUI rooms example, press 1-5 to send emoji topic messages. Watch the "Online" panel for presence updates. Press `l` to have client 2 leave the room -- you'll see the peer count drop.

## Exercises

### Exercise 1: Add Presence Data

Modify the `rooms_presence` example to publish presence data (not just join). After both clients join, have client 1 publish `{ "name": "Alice", "status": "active" }` and client 2 publish `{ "name": "Bob", "status": "idle" }`. Then read and print the full presence data showing each peer's name and status.

**Hints:**
- Use `client1.publish_presence("chat", "lobby", &json!({...})).await`
- The presence update format is `{ "peers": { "session-id": { user_data }, ... } }`
- Add a short `tokio::time::sleep` after publishing so the server has time to broadcast

### Exercise 2: Multiple Topics

Extend the TUI rooms example to support a second topic channel called `"status"`. When the user presses `s`, publish a status change (e.g., cycling through "active", "away", "busy"). Subscribe to the `"status"` topic on client 2 and display status changes in the topic messages panel with a different prefix.

**Hints:**
- Call `subscribe_topic("chat", "lobby", "status")` to get a second `TopicStream`
- Spawn another background task to consume it, sending a different `RoomEvent` variant
- Add a `StatusChange { status: String }` variant to the `RoomEvent` enum

### Exercise 3: Build a Simple Chat

Build a new example (`examples/chat/`) that acts as a basic chat room:

1. Connect a single client to a room.
2. Read lines from stdin (use `tokio::io::BufReader` on `tokio::io::stdin()`).
3. Each line the user types gets published as a topic message.
4. Incoming topic messages from other peers get printed to stdout.
5. Publish presence with the user's chosen nickname on startup.

Run two instances in separate terminals to test. This combines all three room concepts: joining, presence (showing who is in the room), and topics (the actual messages).

**Hints:**
- Use `tokio::select!` to race stdin reads against topic stream reads
- Remember: you won't receive your own topic messages, so echo them locally
- Use `tokio::io::AsyncBufReadExt::read_line` for async line reading

---

**Next lesson:** [Lesson 8: Typed Schemas](08-typed-schema.md) -- derive macros and compile-time type safety.
