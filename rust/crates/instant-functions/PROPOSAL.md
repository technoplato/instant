# instant-functions: Type-Safe Serverless Triggers for InstantDB

**Date:** 2026-04-21
**Status:** Proposal — pre-implementation

## Vision

Firebase Cloud Functions / AWS Lambda-style triggers for InstantDB,
written in Rust, with full type safety derived from the schema.

```rust
use instant_functions::prelude::*;

// Schema — same derive macros from instant-schema
#[derive(InstantEntity, Clone, Debug)]
#[instant(name = "actions")]
struct Action {
    #[instant(indexed)]
    r#type: String,
    payload: serde_json::Value,
    #[instant(indexed)]
    source: String,
    #[instant(indexed)]
    created_at: f64,
}

#[derive(InstantEntity, Clone, Debug)]
#[instant(name = "unlockStates")]
struct UnlockState {
    #[instant(indexed)]
    session_id: String,
    #[instant(indexed)]
    variant_id: String,
    #[instant(indexed)]
    status: String,
    checkout_url: Option<String>,
    headline: Option<String>,
    #[instant(indexed)]
    updated_at: f64,
}

// Type-safe triggers — context type varies by event kind

#[on_create(Action)]
async fn handle_new_action(ctx: CreateContext<Action>) {
    // ctx.data      — &Action (the new row, typed)
    // ctx.db        — InstantAsync (full reactor, can query + transact)
    // ctx.data.id   — the row's InstantDB ID
    //
    // NO ctx.previous — doesn't exist on CreateContext (compile error)
    let action = &ctx.data;
    if action.r#type == "ui.digit_tapped" {
        // evaluate proof...
    }
}

#[on_update(UnlockState)]
async fn handle_unlock_change(ctx: UpdateContext<UnlockState>) {
    // ctx.data      — &UnlockState (new value)
    // ctx.previous  — &UnlockState (old value)
    // ctx.db        — InstantAsync
    if ctx.previous.status == "pending" && ctx.data.status == "unlocked" {
        // send notification...
    }
}

#[on_delete(Action)]
async fn handle_action_deleted(ctx: DeleteContext<Action>) {
    // ctx.data      — &Action (the deleted row, last known state)
    // ctx.db        — InstantAsync
    //
    // NO ctx.previous — doesn't exist on DeleteContext (compile error)
}
```

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│  instant-functions Runtime                              │
│                                                         │
│  ┌──────────────┐  WebSocket   ┌───────────────────┐   │
│  │ InstantAsync  │◄════════════│ InstantDB Server   │   │
│  │ (Reactor)     │  subscribe  │                    │   │
│  │               │  transact   │                    │   │
│  └───────┬───────┘             └───────────────────┘   │
│          │                                              │
│          │ QueryStream per watched entity               │
│          │                                              │
│  ┌───────▼───────────────────────────────────────┐     │
│  │  Snapshot Differ                               │     │
│  │                                                │     │
│  │  prev: HashMap<String, E>  (keyed by row id)   │     │
│  │  curr: HashMap<String, E>                      │     │
│  │                                                │     │
│  │  diff() → Vec<TriggerEvent<E>>                 │     │
│  │    Created { id, data }                        │     │
│  │    Updated { id, data, previous }              │     │
│  │    Deleted { id, data }                        │     │
│  └───────┬───────────────────────────────────────┘     │
│          │                                              │
│          │ dispatch (tokio::spawn per trigger)           │
│          │                                              │
│  ┌───────▼───────────────────────────────────────┐     │
│  │  Handler Registry                              │     │
│  │                                                │     │
│  │  on_create::<Action>(handle_new_action)        │     │
│  │  on_update::<UnlockState>(handle_unlock_change)│     │
│  │  on_delete::<Action>(handle_action_deleted)    │     │
│  └───────────────────────────────────────────────┘     │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

## Key Design Decisions

### 1. Full reactor (`instant-client`), not SSE (`instant-admin`)

Using the full reactor provides several benefits:
- WebSocket gives us diffs (triples), not full snapshots
- Optimistic mutations for follow-up writes
- Auto-reconnect with backoff and subscription replay
- Rooms + presence available for future use

The `instant-admin` crate should ideally also be backed by the reactor
long-term — check if upstream JS SDK's admin is separate or shares the
same connection. For now, `instant-functions` uses `InstantAsync` directly.

### 2. Type-safe context — no `Option<Previous>` on create/delete

Three distinct context types, not one generic with `Option`:

```rust
/// Passed to #[on_create] handlers.
pub struct CreateContext<E: InstantEntity> {
    pub data: EntityRow<E>,     // the new row
    pub db: InstantAsync,       // reactor handle for follow-up ops
}

/// Passed to #[on_update] handlers.
pub struct UpdateContext<E: InstantEntity> {
    pub data: EntityRow<E>,     // new value
    pub previous: EntityRow<E>, // old value
    pub db: InstantAsync,       // reactor handle
}

/// Passed to #[on_delete] handlers.
pub struct DeleteContext<E: InstantEntity> {
    pub data: EntityRow<E>,     // last known value before deletion
    pub db: InstantAsync,       // reactor handle
}

/// A row with its InstantDB id.
pub struct EntityRow<E: InstantEntity> {
    pub id: String,
    pub entity: E,
}
```

`CreateContext` has no `.previous` field at all — attempting `ctx.previous`
is a compile error, not a runtime `None`. Same for `DeleteContext`.

### 3. Schema-validated macros

`#[on_create(Action)]` requires `Action: InstantEntity`. The macro
expands to code that subscribes to `Action::COLLECTION_NAME` and
deserializes rows via `Action::from_value()`. Passing a type that
doesn't implement `InstantEntity` is a compile error.

The entity's field types flow through to the context:
- `ctx.data.entity.r#type` is `String`, not `Value`
- `ctx.data.entity.created_at` is `f64`, not `Value`
- `ctx.data.entity.payload` is `serde_json::Value` (because the field is `Value`)

### 4. Snapshot diffing for create/update/delete detection

The reactor's `QueryStream` yields full snapshots (the result of the
InstaQL query after triple-store processing). To detect CRUD events:

```rust
struct SnapshotDiffer<E: InstantEntity> {
    previous: HashMap<String, E>,
}

impl<E: InstantEntity + Clone> SnapshotDiffer<E> {
    fn diff(&mut self, current_rows: Vec<(String, E)>) -> Vec<TriggerEvent<E>> {
        let mut events = Vec::new();
        let current: HashMap<String, E> = current_rows.into_iter().collect();

        // Created: in current but not in previous
        for (id, entity) in &current {
            if !self.previous.contains_key(id) {
                events.push(TriggerEvent::Created {
                    id: id.clone(),
                    data: entity.clone(),
                });
            }
        }

        // Deleted: in previous but not in current
        for (id, entity) in &self.previous {
            if !current.contains_key(id) {
                events.push(TriggerEvent::Deleted {
                    id: id.clone(),
                    data: entity.clone(),
                });
            }
        }

        // Updated: in both, but values differ
        for (id, new_entity) in &current {
            if let Some(old_entity) = self.previous.get(id) {
                if old_entity.to_value() != new_entity.to_value() {
                    events.push(TriggerEvent::Updated {
                        id: id.clone(),
                        data: new_entity.clone(),
                        previous: old_entity.clone(),
                    });
                }
            }
        }

        self.previous = current;
        events
    }
}
```

### 5. Parallelism model

```rust
pub struct FunctionRuntime {
    db: InstantAsync,
    handlers: HandlerRegistry,
    /// Max concurrent trigger executions per entity type.
    concurrency: usize,
}

impl FunctionRuntime {
    pub async fn run(&self) {
        // One subscription + differ per watched entity.
        // tokio::select! across all entity streams.
        // Each trigger event dispatched via tokio::spawn,
        // bounded by a semaphore (concurrency limit).
    }
}
```

### 6. Query ergonomics (typed DSL)

Already exists in `instant-core::typed::EntityQueryBuilder`:

```rust
let q = Action::query()
    .where_gt("created_at", floor)
    .order("created_at", "asc")
    .limit(500)
    .build();
```

This returns `Value` (InstaQL JSON). `InstantAsync::subscribe(&q)` accepts it.
The schema enforces field names at the Rust type level — `where_gt("nonexistent", ...)`
still compiles today because field names are strings. A future phase can
add compile-time field validation via the schema macro.

## Crate structure

```
crates/instant-functions/
├── Cargo.toml
├── src/
│   ├── lib.rs          — pub mod prelude, re-exports
│   ├── context.rs      — CreateContext, UpdateContext, DeleteContext, EntityRow
│   ├── differ.rs       — SnapshotDiffer, TriggerEvent
│   ├── registry.rs     — HandlerRegistry, on_create/update/delete registration
│   ├── runtime.rs      — FunctionRuntime::run(), subscription multiplexer
│   └── macros.rs       — #[on_create], #[on_update], #[on_delete] proc macros
│                          (or: separate instant-functions-macros crate)
└── tests/
    ├── differ_test.rs  — unit tests for snapshot diffing
    ├── context_test.rs — type-level tests (compile-fail for wrong context)
    └── integration.rs  — ephemeral app + full trigger round-trip
```

## Dependencies

```toml
[dependencies]
instant-core   = { path = "../instant-core" }
instant-client = { path = "../instant-client" }
instant-schema = { path = "../instant-schema" }
tokio = { version = "1", features = ["full"] }
serde_json = "1"
```

## Test plan (TDD)

Phase 1 — Differ:
- [ ] Empty → 3 rows = 3 Created events
- [ ] 3 rows → 3 rows (same) = 0 events
- [ ] 3 rows → 2 rows = 1 Deleted event with correct last-known data
- [ ] Row field change = 1 Updated event with correct previous + data
- [ ] Mixed: 1 created, 1 updated, 1 deleted in same snapshot

Phase 2 — Context types:
- [ ] CreateContext has .data but NOT .previous (compile-fail test)
- [ ] UpdateContext has .data AND .previous
- [ ] DeleteContext has .data but NOT .previous (compile-fail test)
- [ ] EntityRow.entity is the typed struct, not Value

Phase 3 — Registry + runtime:
- [ ] Register two handlers for different entities
- [ ] Ephemeral app: insert row → on_create fires with typed data
- [ ] Ephemeral app: update row → on_update fires with previous + new
- [ ] Ephemeral app: delete row → on_delete fires with last-known data
- [ ] Concurrent triggers respect semaphore bound

Phase 4 — Macros:
- [ ] #[on_create(Action)] compiles and registers correctly
- [ ] #[on_create(NotAnEntity)] fails to compile (missing InstantEntity)
- [ ] #[on_update(Action)] handler receives UpdateContext<Action>

## Open questions

1. Should `instant-admin` be refactored to use the reactor internally?
   (Upstream JS SDK keeps admin HTTP-only. We could diverge.)

2. Should the proc macros live in the same crate or a separate
   `instant-functions-macros` crate? (Rust requires proc macros in
   their own crate, so likely separate.)

3. Should the differ detect field-level changes (which fields changed)
   or just entity-level (something changed)? Firebase gives you
   `change.before` and `change.after` — we match that with `previous`
   and `data`. Field-level diff is a future enhancement.

4. Memory: each differ holds the previous snapshot in memory. For
   entities with many rows (e.g., actions), the subscription query
   should be windowed (e.g., last 500 by createdAt) so the differ
   only tracks recent rows. The `EntityQueryBuilder` already supports
   `.where_gt()` + `.limit()` for this.
