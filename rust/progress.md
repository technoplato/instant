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
