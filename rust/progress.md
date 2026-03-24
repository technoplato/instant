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
- Tests: 438 → 466 (+28)
- Lines of Rust: ~26,667
- Crates: 6 library + 12 examples
