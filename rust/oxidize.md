# Oxidize: InstantDB Client SDK → Rust

**Upstream:** https://github.com/instantdb/instant (submodule at `reference/`)
**Port Version:** 0.1.0-oxidize.0 (audit — first oxidize-managed revision)
**Started:** 2026-03-23
**Audited:** 2026-03-23
**Last Updated:** 2026-03-24
**Current Phase:** Phase 3 (Port Tests) — test files ported, capability gaps remain (48% feature parity)
**Iteration:** 3

## Phase Checklist

### Phase 0: Audit (retroactive)
- [x] Workspace structure analyzed: 6 crates, 12 examples, 66 .rs files, 26,667 lines
- [x] Test inventory: 459 unit/integration passing + 7 doc tests passing, 0 failing, 8 ignored (433 #[test] annotations, 460 executed via macro expansion)
- [x] Documentation audit: ~15% doc coverage (1/14 source modules have //! docs)
- [x] Upstream comparison: core SDK modules ported (store, instaql, instaml, datalog, attrs, value), client/admin partially ported
- [x] Existing feedback reviewed: 4 audit reports from earlier this session (core, admin, client, docs)
- [x] Platform bindings: None (pure Rust only)
- [x] Examples: 12 examples (6 CLI + 5 TUI + 1 shared lib), all compiling
- [x] SRS/Artifacts: None — no artifacts/, no SRS, no specification docs
- [x] Trinity: NOT INITIALIZED — no .trinity/, no pre-commit hooks, no trinity crate
- [x] Git history: 1 commit (brand new repo, most code untracked)

### Phase 1: Reconnaissance
- [x] Found upstream repository (cloned as git submodule at `reference/`)
- [x] Analyzed structure: 6 crates map to JS core/admin/client SDK packages
- [x] Identified test files: 13 JS test files, 7 Rust test files
- [x] Produced structured summary (via Phase 0 audit)
- [ ] **JUDGMENT PANEL** — not yet run under oxidize

### Phase 2: Initialize Rust Workspace
- [x] Workspace Cargo.toml with 22 member crates/examples
- [x] Standard deps configured (serde, tokio, reqwest, etc.)
- [x] .gitignore present
- [ ] Trinity binary crate — NOT PRESENT
- [ ] progress.md — CREATED (this session)
- [ ] tasks.md — CREATED (this session)
- [x] README.md — 498 lines, comprehensive
- [ ] Initial commit pushed — only 1 commit, most code untracked

### Phase 3: Port Tests First
- [x] datalog tests: 10/10 ported (100%)
- [x] store tests: 17/17 ported (100%) — v0_store_restores added
- [x] instaql tests: 57/63 ported (90%) — remaining: 2 pagination/cursor tests (ignored, behavioral gap), 4 skipped (complex server interaction)
- [x] instaml tests: 31/31 ported (100%) — all schema-aware transforms done
- [x] utils/dates tests: 51/51 ported (100%)
- [x] utils/object tests: 12/12 ported (100%)
- [x] query validation tests: 28/30 ported (93%) — missing: relations with complex objects
- [x] tx validation tests: 20/21 ported (95%) — missing: lookup proxy
- [x] schema derive tests: 12/12 ported (100%)
- [x] reactor unit tests: 10/10 ported (100%) — incl. transact_chunks tests
- [x] reactor behavioral tests: 3/6 ported (50%) — e2e pipeline, deep nesting, comprehensive attrs
- [ ] reactor behavioral tests remaining: optimistic updates, reconnect re-subscribe (blocked on unimplemented features)
- [ ] admin integration tests: 0/18 ported — zero integration tests exist (blocked on network access)
- [x] **Capability matrix built** — 148 capabilities enumerated, 70 complete, 66 missing
- [ ] Phase 3 Step B: write tests for untested capabilities (client auth, optimistic updates, storage, streams, presence publish, etc.)
- [ ] **JUDGMENT PANEL** — not yet run

### Phase 4: Generate Versioned SRS
- [ ] Not started — no artifacts/ directory

### Phase 5: File Headers
- [ ] Not started — no ASCII art headers on any .rs file

### Phase 6: Trinity Build
- [ ] Trinity crate — NOT BUILT
- [ ] Trinity init — NOT RUN

### Phase 7: Teaching Curriculum
- [ ] Not started — no docs/curriculum/
- [x] 12 examples serve as informal curriculum

### Phase 8: Neo4j Knowledge Ingestion
- [ ] Not started

## Gaps Identified by Audit

### Critical
1. **Reactor fix applied but untested end-to-end** — process_query_result() pipeline works in unit tests but no integration test against a live InstantDB server
2. **Admin crate has zero integration tests** — every endpoint untested against real API
3. **Most code is untracked** — only 1 git commit, bulk of work not committed

### High Priority
4. **22 instaql test gaps** — ordering, $isNull, $not/$ne, comparators, field projection, pagination (first/last/pageInfo), ref queries, cardinality inference
5. **15 instaml test gaps** — schema-aware transforms, advanced lookups
6. **5 store test gaps** — v0 format, deep merge edge cases
7. **Client reactor behavioral tests missing** — full add-query-ok pipeline, refresh-ok, optimistic updates
8. **Missing ServerMessage variants** — JoinRoomOk, LeaveRoomOk, JoinRoomError
9. **PatchPresence semantics incorrect** — treated identically to RefreshPresence (should apply incremental edits)

### Medium Priority
10. **Documentation**: 1/14 source modules have //! docs, 0 crate-level READMEs
11. **No Trinity** — no pre-commit sync enforcement
12. **No SRS or specification docs**
13. **No file headers** on any .rs file
14. **Admin SDK missing endpoints** — storage, subscribeQuery, verifyToken, debugQuery/debugTransact, rooms.getPresence
15. **Admin SDK missing features** — transact_as (impersonated transact), by_refresh_token variants

### Low Priority
16. **No teaching curriculum**
17. **No Neo4j ingestion**
18. **TUI examples not verified end-to-end** (keyboard input issue reported, EventStream fix applied but not confirmed)

## Recommended Entry Point
**Continue at Phase 3** — Test porting is the highest-value next step. The 28 tests added this session brought the total to 466, but significant gaps remain in instaql (22 tests) and reactor behavioral tests (6 tests). After test parity, move to Phase 4 (SRS) and Phase 6 (Trinity).

## Metrics
- Tests passing: 498/498 (0 failing, 10 ignored)
- **Capability parity: ~60%** (est. 87/145 after this iteration)
- Iteration 3 added: client auth (10 methods), storage (2 methods), publish presence/topic (2 methods), connection status (2 methods), 5 server message variants
- Core engine: 22/23 complete (96%)
- Client features: ~25/49 complete (51%) — auth, storage, rooms, connection status all added
- Admin API: 18/27 complete (67%)
- Protocol messages: 20/33 complete (61%)
- .rs files: 69 total, ~28,500 lines
- Doc coverage: ~60% (39/66+ source files have //! docs)
- Judgment rounds completed: 0 (pre-oxidize work)
- Oxidize version: 0.1.0-oxidize.3
