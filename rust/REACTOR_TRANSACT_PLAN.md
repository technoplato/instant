# Plan: Reactor should transform high-level tx ops before sending to server

## Problem

The Reactor's `transact()` method sends `tx_steps` raw to the server via WebSocket. But the server expects **low-level triple operations** (`add-triple`, `add-attr`, `retract-triple`, `delete-entity`, `deep-merge-triple`), not high-level ops (`update`, `create`, `delete`, `merge`, `link`, `unlink`).

The JS SDK handles this in `Reactor.js pushTx()` by calling `instaml.transform()` before sending. The Rust `instaml::transform()` function already exists and works — it just isn't called by the Reactor.

**Current behavior**: `reactor.transact(steps)` → sends raw steps → server rejects with "Validation failed for tx-steps"

**Desired behavior**: `reactor.transact(steps)` → runs `instaml::transform()` → sends low-level triples → server accepts

## What the JS SDK does (Reactor.js line 1441-1458)

```js
pushTx = (chunks) => {
    const txSteps = instaml.transform(
        {
            attrsStore: this.optimisticAttrs(),
            schema: this.config.schema,
            stores: Object.values(this.querySubs.currentValue).map(
                (sub) => sub?.result?.store,
            ),
        },
        chunks,
    );
    return this.pushOps(txSteps);
};
```

Key points:
1. It uses the attrs_store from the reactor state (populated on InitOk)
2. It passes the schema (optional, can be None for schemaless apps)
3. It passes existing stores for entity existence checks (optional)
4. The result is low-level tx-steps that the server accepts

## What needs to change in rust-instantdb

### Task 1: Expose `attrs_store` from ReactorState

**File**: `crates/instant-client/src/reactor.rs`

Add a public method to Reactor:

```rust
/// Get a clone of the current attrs store (if received from server).
pub async fn attrs_store(&self) -> Option<AttrsStore> {
    self.state.read().await.attrs_store.clone()
}
```

### Task 2: Add `transact_chunks()` to Reactor

**File**: `crates/instant-client/src/reactor.rs`

Add a new method that accepts `TransactionChunk`s, transforms them, and sends:

```rust
use instant_core::instaml::{self, TransformCtx};
use instant_core::instatx::TransactionChunk;

impl Reactor {
    /// Transform high-level transaction chunks and send to server.
    ///
    /// This is the equivalent of the JS SDK's `pushTx()`. It runs
    /// `instaml::transform()` to convert operations like `["update", etype, id, attrs]`
    /// into low-level triples (`add-triple`, `add-attr`, etc.) that the server accepts.
    pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
        let s = self.state.read().await;
        let attrs_store = s.attrs_store.as_ref()
            .ok_or_else(|| ClientError::Other(
                "Cannot transact: no attrs received from server yet (is the reactor started?)".into()
            ))?;

        let ctx = TransformCtx {
            attrs_store,
            schema: None,  // schemaless mode
            stores: None,   // no stores for entity checks
        };

        let tx_steps = instaml::transform(&ctx, chunks);

        // Convert Vec<Vec<instant_core::value::Value>> to serde_json::Value
        let json_steps: Vec<serde_json::Value> = tx_steps
            .into_iter()
            .map(|step| {
                serde_json::Value::Array(
                    step.into_iter().map(|v| core_value_to_json(&v)).collect()
                )
            })
            .collect();

        drop(s); // Release read lock before sending

        self.transact(serde_json::Value::Array(json_steps)).await
    }
}
```

Note: `core_value_to_json` already exists as a private function in reactor.rs (line 222). It may need to be accessible from this new method.

### Task 3: Add `transact_chunks()` to InstantAsync

**File**: `crates/instant-client/src/async_api.rs`

```rust
pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
    self.reactor.transact_chunks(chunks).await
}
```

### Task 4: Add `transact_chunks()` to InstantSync

**File**: `crates/instant-client/src/sync_api.rs`

```rust
pub fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
    self.runtime.block_on(self.reactor.transact_chunks(chunks.to_vec()))
}
```

### Task 5: Write integration tests

**File**: `crates/instant-client/tests/transact_integration_tests.rs` (or similar)

Tests that connect to the real InstantDB test app and verify:

1. `transact_chunks` with `tx("test_items", uuid).update(val!({"title": "hello"}))` succeeds
2. `subscribe` + `transact_chunks` → subscription receives the update
3. `transact_chunks` with `tx("test_items", uuid).delete()` removes the entity
4. `transact_chunks` before `start()` returns an error (no attrs yet)

**Test app credentials** (already created):
- App ID / Admin token: load from `INSTANT_APP_ID` and `INSTANT_ADMIN_TOKEN` (or gitignored `rust-instantdb-tui-app.json`). Never paste live values here.

### Task 6: Wait for attrs before allowing transact_chunks

The attrs_store is populated when the server sends `InitOk` (which includes the attr catalog). If `transact_chunks` is called before `InitOk` arrives, it should either:
- Return an error (current approach above)
- OR wait for attrs to be available (with a timeout)

The JS SDK handles this by queuing mutations and replaying them when attrs arrive. For the initial implementation, returning an error is fine.

### Task 7: Update the existing `transact()` to also transform (optional)

Currently `transact()` takes raw `serde_json::Value`. If the caller passes high-level ops, they'll be rejected by the server. Options:
- **Keep `transact()` as raw passthrough** (for advanced use cases that build their own triples)
- **Add detection**: if the first element of a step is "update"/"create"/"delete"/"merge"/"link"/"unlink", auto-transform
- **Document clearly** that `transact()` is for pre-transformed steps, `transact_chunks()` is for high-level ops

Recommended: keep `transact()` raw, add clear docs pointing users to `transact_chunks()`.

## Key files to read before starting

1. `crates/instant-core/src/instaml.rs` — The `transform()` function and `TransformCtx`
2. `crates/instant-core/src/instatx.rs` — `TransactionChunk`, `tx()`, `Op` types
3. `crates/instant-client/src/reactor.rs` — Current `transact()` at line 423, `ReactorState` at line 45
4. `crates/instant-client/src/reactor.rs` lines 194-240 — `json_to_core_value` and `core_value_to_json` helpers
5. `crates/instant-client/src/async_api.rs` — `InstantAsync::transact()` at line 46
6. `crates/instant-client/src/sync_api.rs` — `InstantSync::transact()` at line 93

## Verification

```bash
# Existing tests still pass
cargo test -p instant-client

# New integration test passes. Provide INSTANT_APP_ID and INSTANT_ADMIN_TOKEN
# from the environment or gitignored rust-instantdb-tui-app.json — never paste live values.
cargo test -p instant-client --test transact_integration_tests

# Downstream consumer crate integration tests can switch from admin REST API to LiveDatabase.transact()
```

## Why this matters

A downstream consumer crate's `LiveDatabase::transact()` delegates to `Reactor::transact()`. Without the transform, writes through LiveDatabase/SyncEngine fail against real servers. Integration tests in downstream consumer crates currently work around this by writing via the admin REST API. Once this is fixed, LiveDatabase becomes a fully functional read/write database.
