# Tasks

## Current Phase: Phase 3 Step B — Capability-driven tests

## In Progress
- [ ] Write tests for new modules that lack coverage

## Phase 3 Step B — Tests Needed for New Capabilities

### Client Auth (auth.rs — 0 tests)
- [ ] create_authorization_url builds correct URL with encoded params
- [ ] issuer_uri returns correct URL format
- [ ] Auth::new and Auth::with_api_uri constructors

### Client Storage (storage.rs — 0 tests)
- [ ] Storage::new and Storage::with_api_uri constructors

### Client Streams (streams.rs — 0 tests)
- [ ] WriteStream::write increments offset
- [ ] WriteStream::stream_id returns correct ID

### Reactor — Optimistic Updates (4 tests ported ✓)
- [x] rewrite_mutations_remaps_attr_ids
- [x] optimistic_tx_not_overwritten_by_refresh
- [x] cleanup_respects_unconfirmed_mutations
- [x] get_local_id_returns_same_id

### Persistence (persistence.rs — 3 tests ✓)
- [x] in_memory_store_basic_operations
- [x] in_memory_store_keys_with_prefix
- [x] file_store_roundtrip

### Protocol — New Message Variants (5 tests ✓)
- [x] deserialize_join_room_ok
- [x] deserialize_join_room_error
- [x] deserialize_leave_room_ok
- [x] deserialize_set_presence_ok
- [x] deserialize_add_query_exists

### Protocol — Stream + SyncTable Messages (0 tests)
- [ ] serialize_start_stream
- [ ] serialize_append_stream
- [ ] deserialize_start_stream_ok
- [ ] deserialize_stream_append
- [ ] serialize_start_sync
- [ ] deserialize_start_sync_ok

### Connection (ping/pong fix — 0 unit tests, verified manually)
- [ ] Consider integration test for ping/pong (requires mock WS server)

## Resolved Since Last Update
- [x] Client auth: 10 methods implemented (auth.rs)
- [x] Client storage: upload_file, delete (storage.rs)
- [x] Client streams: write/read streams (streams.rs)
- [x] Optimistic updates: full pipeline (reactor.rs)
- [x] Mutation rewriting: attr ID mapping (reactor.rs)
- [x] Pending mutation queue + reconnect reflush (reactor.rs)
- [x] Connection status subscription (reactor.rs)
- [x] Auth subscription (reactor.rs)
- [x] Publish presence + publish topic (async_api.rs, sync_api.rs)
- [x] PatchPresence incremental edits (reactor.rs)
- [x] Mutation timeout (30s)
- [x] Stream reconnection
- [x] Admin debug (debug_query, debug_transact)
- [x] Admin storage (upload_file, delete_file, delete_files)
- [x] Admin rooms (get_presence)
- [x] Admin SSE subscribe_query
- [x] Admin as_user chainable + get_user_from_request
- [x] Persistence trait + InMemory + FileStore
- [x] SyncTable protocol messages (7 messages)
- [x] WebSocket ping/pong keepalive fix
- [x] getLocalId, getPresence, mutation error subscription
- [x] Infinite queries (subscribe_infinite_query)

## Up Next (after Phase 3 Step B)
- [ ] Phase 4: Generate SRS
- [ ] Phase 5: File headers
- [ ] Phase 6: Trinity
