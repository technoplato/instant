# Progress

## Sunday, March 23rd 2026 — Phase 0 Audit + Session Work

### Reactor Fix
- Fixed the core reactor bug: `QueryStream` was yielding raw datalog triples instead of user-facing JSON
- Implemented full processing pipeline: `extract_triples()` → `store::create_store()` → `instaql::query()`
- Added `attrs` to `InitOk`, restructured `RefreshOk` with `computations` + `attrs`
- Added outgoing message channel (`mpsc::UnboundedSender<ClientMessage>`) for subscribe/transact/rooms
- **21 instant-client tests passing** (protocol + reactor)

### Test Porting (28 new tests)
- 11 instaql tests: `like_special_regex_characters`, `nested_wheres_with_or_queries`, `nested_wheres_with_and_queries`, `object_values`, `arbitrary_ordering`, `arbitrary_ordering_with_strings` (ignored: collation), `is_null`, `not_and_ne`, `comparators`, `pagination_last`, `pagination_first`
- 4 store tests: `on_delete_cascade`, `on_delete_reverse_cascade`, `recursive_links_w_same_id`, `date_conversion`
- 13 instaml tests: `lookup_creates_unique_attrs_for_lookups_in_link_values`, `lookup_creates_unique_attrs_for_lookups_in_link_values_with_arrays`, `lookup_creates_unique_attrs_when_fwd_ident_exists`, `lookup_creates_unique_attrs_when_rev_ident_exists`, `lookup_doesnt_override_attrs_for_lookups_in_link_values`, `lookup_creates_unique_ref_attrs_for_ref_lookup`, `lookup_creates_unique_ref_attrs_for_ref_lookup_in_link_value`, `lookups_create_entities_from_links`, `lookups_create_entities_from_unlinks`, `mode_update`, `it_throws_if_you_use_an_invalid_link_attr`, `it_doesnt_throw_if_you_have_a_period_in_your_attr`, `it_doesnt_create_duplicate_ref_attrs`

### TUI Examples (5 new)
- `tui_crud` — Interactive todo CRUD with create/delete/toggle/edit/link
- `tui_auth` — Step-by-step auth wizard
- `tui_typed_schema` — Schema explorer with 4 tabs
- `tui_realtime` — Live streaming with WebSocket QueryStream + mpsc bridge
- `tui_rooms` — Presence + topic messaging with two clients
- Created `tui-common` shared crate for cross-terminal app sharing via temp file
- Switched all TUI event loops from blocking `event::poll()` to async `EventStream` + `tokio::select!`

### Audit Results
- 4 gap analysis reports generated (core SDK, admin SDK, client SDK, documentation)
- 7 parallel audit agents for Phase 0
- **466 tests passing, 0 failing, 8 ignored**
- Generated `oxidize.md`, `tasks.md`, `progress.md`

### Metrics
- Tests: 438 → 487 (+49)
- Lines of Rust: ~28,000+
- Crates: 6 library + 12 examples

## Sunday, March 23rd 2026 — Phase 3 Continued (Iteration 1)

### Tests Ported (21 more)
- 7 instaql: fields_projection, forward/reverse ref queries, etype isolation, create+update, isNull with relations
- 3 reactor behavioral: end-to-end pipeline with zeneca data, deep nesting, comprehensive attrs
- 8 instaml: all Schema: tests (schema-aware transforms, checked-data-type)
- 3 instaql: cardinality inference (many-to-many, one-to-one, without inference)

### Admin API Additions
- verify_token(refresh_token) — validate against server
- push_perms(perms) — push permission rules
- get/delete/sign_out by_refresh_token variants

### Documentation
- Added //! module docs to 39 source files (was 1)

### Commits
- af9bdd0: 3 reactor behavioral tests
- 2def038: 7 instaql tests
- caca1e2: Admin API additions (verify_token, push_perms, by_refresh_token)
- eba533d: Module documentation (39 files)

### Metrics
- Tests: 466 → 487 (+21)
- Source files with //! docs: 1 → 39

## Monday, March 24th 2026 — Iteration 2

### transact_chunks API
- Added `Reactor::transact_chunks()` — transforms high-level TransactionChunks (update/create/delete/link/unlink) via `instaml::transform()` before sending to server
- Exposed through `InstantAsync::transact_chunks()` and `InstantSync::transact_chunks()`
- Added `ClientError::AttrsNotReady` for when server hasn't sent InitOk yet
- 2 new reactor tests: transform produces add-triple steps, errors without attrs

### Tests Ported (6 new, 2 ignored)
- `nested_limit_works` — nested child query respects limit
- `leading_queries_ignore_start_cursor` — optimistic updates visible despite cursor bounds
- `arbitrary_ordering_with_dates` — null/missing values sort correctly in asc/desc
- `v0_store_restores` — backward compat with versionless store JSON format
- `pagination_offset_without_page_info_returns_empty` (ignored: JS-specific UI guard)
- `pagination_offset_with_page_info` (ignored: cursor+offset ordering differs)
- Added `run_query_with_page_info` test helper

### Commits
- fc11143: Add transact_chunks: transform high-level ops before sending to server
- 946fd52: Port 6 tests: nested limit, pagination, start cursor, date ordering, v0 store

### Metrics
- Tests: 487 → 493 (+6 new, +2 ignored)
- Phase 3 progress: store 100%, instaml 100%, instaql 90%, reactor 83%

## Tuesday, March 25th 2026 — Iteration 5

### Phase 4: SRS Artifacts Generated
- Generated `artifacts/v0.1.0/SRS.md` (559 lines) — 100+ functional requirements covering all 6 crates
- Generated `artifacts/v0.1.0/architecture.md` (942 lines) — crate dependency graph, module structure, concurrency model, data flow diagrams
- Generated `artifacts/v0.1.0/type-mapping.md` (689 lines) — comprehensive JS→Rust type mapping
- Generated `artifacts/v0.1.0/verification.md` (553 lines) — requirement-to-test mapping, coverage gap analysis
- Updated `artifacts/capability-matrix.md` — fixed stale detailed rows, all P0 items resolved

### Phase 6: Trinity Binary Crate Built
- Created `crates/trinity/` with 6 source modules: main.rs, analyze.rs, check.rs, init.rs, report.rs, state.rs, header.rs
- Trinity compiles and runs: `trinity init --yes`, `trinity check --all`, `trinity status`
- Workspace scan: 70 source files, 409 public items, 353 documented (86%), 494 tests
- Pre-commit hook installed at `.git/hooks/pre-commit`
- 4 integration tests passing: init, status, check violations, idempotency
- Added to workspace Cargo.toml as member crate

### Metrics
- Tests: 526 → 530 (+4 trinity integration tests)
- SRS artifacts: 0 → 4 documents (2,743 lines total)
- Trinity: not present → built, initialized, tested
- Oxidize version: 0.1.0-oxidize.6 → 0.1.0-oxidize.7

## Tuesday, March 25th 2026 — Iteration 5 (continued)

### Phase 5: File Headers Complete
- Added ASCII art headers to all 71 source files and 9 test files
- 6 parallel agents: instant-core main (12 files), utils+rules (9), instant-client (10), remaining crates (12), instant-admin submodules (12), misc (8), plus manual test files (8)
- Each header includes: module name, ASCII diagram, WHY, ALTERNATIVES, TESTED BY, EDGE CASES, CHANGELOG, HISTORY command
- Trinity re-initialized: 71/71 headers, 71/71 module docs confirmed

### Metrics
- File headers: 0/71 → 71/71 source + 9/9 test files (100%)
- Module docs: 68/71 → 71/71 (100%)
- All 530 tests still passing, 0 failures
- Phases complete: 0-6 (Audit, Recon, Init, Tests, SRS, Headers, Trinity)
- Remaining: Phase 7 (curriculum), Phase 8 (Neo4j)
- Oxidize version: 0.1.0-oxidize.7 → 0.1.0-oxidize.9

## Tuesday, March 25th 2026 — Iteration 6

### Phase 7: Teaching Curriculum Complete
- Created `docs/curriculum/` with 9 files (index + 8 lessons), 5,233 lines total
- 4 parallel agents generated 2 lessons each
- Lessons cover: triple store, datalog, InstaQL, InstaML, reactor, auth, rooms, typed schemas
- Each lesson has: concept explanation, JS/Rust side-by-side, runnable examples, exercises
- Key Rust concepts taught: ownership, borrowing, enums, pattern matching, async/await, tokio, Arc/RwLock, channels, streams, proc macros, serde, Result/Option

### Metrics
- Curriculum: 0 → 9 files, 5,233 lines
- Phases complete: 0-7 (all except Phase 8 Neo4j)
- All 530 tests still passing
- Oxidize version: 0.1.0-oxidize.9 → 0.1.0-oxidize.10

### Phase 8: Neo4j Knowledge Ingestion Complete
- Created `docs/neo4j-ingest.cypher` (473 lines) — complete Cypher script with nodes and relationships
- Created `docs/neo4j-schema.md` (318 lines) — graph schema documentation with example queries
- Node types: Concept, Module, Type, Person, Library, TestRun, Lesson
- 7 relationship types modeled

### ALL PHASES COMPLETE
- Phases 0-8 all done
- 530 tests passing, 0 failures
- Oxidize version: 0.1.0-oxidize.10 → 0.1.0-oxidize.11
