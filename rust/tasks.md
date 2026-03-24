# Tasks

## Current Phase: Phase 3 — Port Tests (near complete)

## In Progress
- [ ] Phase 3 cleanup: 2 remaining behavioral gaps are blocked on unimplemented features

## Downstream Consumer Blockers (downstream consumer crate — 75 ignored tests)

### P0: Reactor Triple Processing — DONE (unblocks 17 tests)
- [x] extract_triples → create_store → instaql::query pipeline
- [x] InitOk attrs, RefreshOk computations, outgoing message channel

### P1: Link API — PARTIALLY DONE (unblocks 15 tests)
- [x] transact_chunks() transforms high-level ops (update/create/delete/link/unlink)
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

## Up Next (Phase 3 — Remaining Gaps)

### InstaQL (2 ignored, behavioral gaps)
- [ ] pagination_offset_without_page_info_returns_empty — JS returns empty without pageInfo, Rust applies offset directly
- [ ] pagination_offset_with_page_info — cursor + offset + serverCreatedAt ordering differs from JS

### Reactor Behavioral (2 blocked on implementation)
- [ ] optimistic update preservation test — blocked: optimistic updates not implemented
- [ ] reconnect re-subscribe behavioral test — blocked: requires mock transport layer

### Admin Integration (18 gaps — blocked on network)
- [ ] All 18 admin integration tests require live InstantDB API access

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

## Done (this session — Iteration 2)
- [x] Implemented transact_chunks() on Reactor, InstantAsync, InstantSync
- [x] Added AttrsNotReady error variant
- [x] Ported nested_limit_works instaql test
- [x] Ported leading_queries_ignore_start_cursor instaql test
- [x] Ported arbitrary_ordering_with_dates instaql test
- [x] Ported v0_store_restores store test
- [x] Added run_query_with_page_info helper
- [x] Documented 2 pagination behavioral gaps (ignored tests)

## Done (previous sessions)
- [x] Fixed reactor: extract_triples → create_store → instaql::query pipeline
- [x] Fixed protocol.rs: InitOk attrs, RefreshOk computations+attrs
- [x] Added outgoing message channel to reactor
- [x] Ported 11 instaql tests (comparators, $isNull, $not/$ne, ordering, pagination)
- [x] Ported 4 store tests (cascade delete fwd/rev, recursive links, date conversion)
- [x] Ported 13 instaml tests (advanced lookups, ref lookups, mode:update, validation)
- [x] Ported 8 instaml Schema: tests (schema-aware transforms)
- [x] Ported 7 instaql tests (fields, ref queries, etype, create+update, isNull relations)
- [x] Ported 3 instaql cardinality inference tests
- [x] Ported 3 reactor behavioral tests (e2e pipeline, deep nesting, attrs)
- [x] Created 5 TUI examples + tui-common shared crate
- [x] Module documentation (39 files)
- [x] Admin API additions (verify_token, push_perms, by_refresh_token)
- [x] Phase 0 audit

## Discovered During Work
- [ ] pagination_offset + pageInfo interaction: Rust engine filters by cursor range then applies offset, but JS has a "wait for pageInfo" guard that returns empty without cursors
- [ ] serverCreatedAt ordering may need special handling (maps to internal created_at timestamp)
- [ ] instant-core::value::Value vs serde_json::Value — conversion functions exist in reactor.rs but no shared utility crate
- [ ] Admin SDK sends app-id as header only, not URL param (JS sends both)
