# Tasks

## Current Phase: Phase 3 — Port Tests First

## In Progress
- [x] Commit all untracked work to git — DONE (4 commits: ab06cd5, 13fc261, 01cf6d9)
- [ ] Port remaining instaql tests (7 gaps — agent running)
- [ ] Add reactor behavioral tests (3 tests — agent running)

## Downstream Consumer Blockers (downstream consumer crate — 75 ignored tests)

### P0: Reactor Triple Processing — DONE (unblocks 17 tests)
- [x] extract_triples → create_store → instaql::query pipeline
- [x] InitOk attrs, RefreshOk computations, outgoing message channel

### P1: Link API — NOT DONE (unblocks 15 tests)
- [ ] Expose link/unlink through InstantAsync client transact
- [ ] InstaQL nested queries that traverse links: {"authors": {"books": {}}}

### P2: Schema Management — NOT DONE (unblocks 19 tests)
- [ ] add-attr operation through client
- [ ] delete-attr operation through client
- [ ] Schema validation (naming rules, reserved names, duplicates)

### P3: Permissions — NOT DONE (unblocks 8 tests)
- [ ] CEL permission rules through transact

### P3: Auth — NOT DONE (unblocks 4 tests)
- [ ] Token auth flow (refresh token → session token → WS handshake)

### P4: Live Server Features — NOT DONE (unblocks 6 tests)
- [ ] Reconnect, tx-ids, cross-client sync

## Up Next (Phase 3 — Test Gaps)

### InstaQL (22 gaps)
- [ ] Port `$fields` (field selection/projection) test
- [ ] Port `query forward references work with and without id` test
- [ ] Port `query reverse references work with and without id` test
- [ ] Port `objects are created by etype` test (etype isolation)
- [ ] Port `create and update triples in one tx` test
- [ ] Port `nested limit works but warns` test
- [ ] Port `pagination offset waits for pageInfo` test
- [ ] Port `Leading queries should ignore the start cursor` test
- [ ] Port `arbitrary ordering with dates` test
- [ ] Port `$isNull with relations` test
- [ ] Port `$isNull with reverse relations` test
- [ ] Port cardinality inference tests (3: many-to-many, one-to-one with/without inference)

### InstaML (8 gaps)
- [ ] Port all 8 `Schema:` tests (schema-aware transform behavior)

### Store (1 gap)
- [ ] Port `v0 store restores` test (backward compat JSON format)

### Reactor Behavioral (6 gaps)
- [ ] Add process_query_result() end-to-end test with zeneca fixture data
- [ ] Add handle_server_message(AddQueryOk) integration test
- [ ] Add handle_server_message(RefreshOk) with computations test
- [ ] Add optimistic update preservation test (if implemented)
- [ ] Add mutation rewriting test (if implemented)
- [ ] Add reconnect re-subscribe behavioral test

### Admin Integration (18 gaps)
- [ ] Add basic query integration test (auth validation, correct combo succeeds)
- [ ] Add basic transact integration test
- [ ] Add auth endpoint integration tests (magic code, verify, token creation)
- [ ] Add user lookup/delete/signout integration tests
- [ ] Add impersonated query integration test
- [ ] Add schema deploy integration test

## Up Next (Phase 4 — SRS)
- [ ] Create artifacts/ directory structure
- [ ] Generate SRS v0.1.0

## Up Next (Phase 5 — File Headers)
- [ ] Add ASCII art headers to all 66 .rs files

## Up Next (Phase 6 — Trinity)
- [ ] Create trinity binary crate in workspace
- [ ] Implement trinity init
- [ ] Implement trinity check (pre-commit)
- [ ] Install git pre-commit hook

## Blocked
- [ ] TUI realtime/rooms end-to-end verification — blocked on reactor fix confirmation
- [ ] Admin integration tests — require network access to InstantDB API

## Done (this session)
- [x] Fixed reactor: extract_triples → create_store → instaql::query pipeline
- [x] Fixed protocol.rs: InitOk attrs, RefreshOk computations+attrs, AddQueryOk processed_tx_id
- [x] Added outgoing message channel to reactor for subscribe/transact/rooms
- [x] Ported 11 instaql tests (comparators, $isNull, $not/$ne, ordering, pagination, regex, nested wheres, object values)
- [x] Ported 4 store tests (cascade delete fwd/rev, recursive links, date conversion)
- [x] Ported 13 instaml tests (advanced lookups, ref lookups, mode:update, validation)
- [x] Created 5 TUI examples (crud, auth, typed_schema, realtime, rooms)
- [x] Created tui-common shared crate for cross-terminal sync
- [x] Switched TUI event loops from blocking poll() to async EventStream
- [x] Fixed UUID validation errors in TUI examples
- [x] Phase 0 audit (7 parallel agents)

## Discovered During Work
- [ ] instant-core::value::Value vs serde_json::Value — conversion functions exist in reactor.rs but no shared utility crate
- [ ] QueryStream poll_next() uses wake_by_ref() busy-loop pattern — should use proper waker registration
- [ ] Admin SDK sends app-id as header only, not URL param (JS sends both) — potential protocol deviation
- [ ] JS SDK sends Instant-Admin-Version and Instant-Core-Version headers — Rust doesn't
