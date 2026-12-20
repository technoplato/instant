// ============================================================================
// rust-instantdb Knowledge Graph — Neo4j Ingestion Script
// Version: 0.1.0
// Generated: 2026-03-25
//
// Run against a Neo4j instance:
//   cat docs/neo4j-ingest.cypher | cypher-shell -u neo4j -p <password>
//
// Or paste sections into the Neo4j Browser at http://localhost:7474
// ============================================================================

// --- Constraints & Indexes ---------------------------------------------------
// Unique constraints double as indexes for fast lookups.

CREATE CONSTRAINT concept_name IF NOT EXISTS FOR (c:Concept) REQUIRE c.name IS UNIQUE;
CREATE CONSTRAINT module_name IF NOT EXISTS FOR (m:Module) REQUIRE m.name IS UNIQUE;
CREATE CONSTRAINT type_name IF NOT EXISTS FOR (t:Type) REQUIRE t.fqn IS UNIQUE;
CREATE CONSTRAINT person_name IF NOT EXISTS FOR (p:Person) REQUIRE p.name IS UNIQUE;
CREATE CONSTRAINT library_name IF NOT EXISTS FOR (l:Library) REQUIRE l.name IS UNIQUE;
CREATE CONSTRAINT testrun_id IF NOT EXISTS FOR (tr:TestRun) REQUIRE tr.id IS UNIQUE;
CREATE CONSTRAINT lesson_id IF NOT EXISTS FOR (ls:Lesson) REQUIRE ls.id IS UNIQUE;

// =============================================================================
// 1. CONCEPT NODES
// =============================================================================

CREATE (:Concept {name: 'EAV Triple Store', description: 'Entity-Attribute-Value storage model where every fact is a three-part tuple', domain: 'data-model'});
CREATE (:Concept {name: 'Datalog', description: 'Logic-based pattern matching query language over triples using variable bindings', domain: 'query-engine'});
CREATE (:Concept {name: 'InstaQL', description: 'JSON-based query language compiled into datalog patterns and reassembled into nested results', domain: 'query-engine'});
CREATE (:Concept {name: 'InstaML', description: 'Mutation transform layer converting high-level ops into low-level triple store steps', domain: 'mutation'});
CREATE (:Concept {name: 'InstaTX', description: 'Transaction builder API producing typed mutation operations (update, link, unlink, delete)', domain: 'mutation'});
CREATE (:Concept {name: 'Reactive Sync', description: 'Real-time subscription system where queries re-evaluate when the local store changes', domain: 'sync'});
CREATE (:Concept {name: 'Optimistic Updates', description: 'Client-side mutations applied locally before server confirmation for instant UI feedback', domain: 'sync'});
CREATE (:Concept {name: 'WebSocket Protocol', description: 'Bidirectional message protocol for init, queries, transactions, rooms, and streams', domain: 'networking'});
CREATE (:Concept {name: 'Reactor', description: 'Central event loop managing WebSocket lifecycle, query subscriptions, and optimistic state', domain: 'architecture'});
CREATE (:Concept {name: 'Presence', description: 'Ephemeral per-room state showing which peers are online and their metadata', domain: 'rooms'});
CREATE (:Concept {name: 'Topics', description: 'Fire-and-forget broadcast messaging within a room (not persisted)', domain: 'rooms'});
CREATE (:Concept {name: 'Rooms', description: 'Ephemeral real-time channels identified by type+id for presence and topic messaging', domain: 'rooms'});
CREATE (:Concept {name: 'Authentication', description: 'Identity flows: magic codes, refresh tokens, OAuth, guest accounts', domain: 'auth'});
CREATE (:Concept {name: 'Permission Rules', description: 'CEL-based access control rules evaluated against query/mutation context', domain: 'auth'});
CREATE (:Concept {name: 'Schema Validation', description: 'Compile-time and runtime checks that queries and transactions conform to schema definitions', domain: 'schema'});
CREATE (:Concept {name: 'Typed Schema', description: 'Derive-macro generated type-safe wrappers around JSON queries and mutations', domain: 'schema'});
CREATE (:Concept {name: 'Proc Macros', description: 'Rust compile-time code generation using syn/quote for InstantEntity, InstantLinks, instant_schema', domain: 'metaprogramming'});
CREATE (:Concept {name: 'Admin API', description: 'Server-side HTTP REST API for queries, transactions, auth management, and schema deployment', domain: 'admin'});
CREATE (:Concept {name: 'Pagination', description: 'Limit, offset, cursor-based, and infinite query pagination over query results', domain: 'query-engine'});
CREATE (:Concept {name: 'Cascade Delete', description: 'Forward and reverse cascade deletion of linked entities in the triple store', domain: 'data-model'});
CREATE (:Concept {name: 'Exponential Backoff', description: 'Reconnection strategy with increasing delays and jitter on WebSocket disconnect', domain: 'networking'});
CREATE (:Concept {name: 'Streams', description: 'Append-only read/write stream channels over WebSocket for ordered data delivery', domain: 'networking'});
CREATE (:Concept {name: 'Storage', description: 'File upload/download via presigned URLs through the InstantDB storage API', domain: 'storage'});
CREATE (:Concept {name: 'Persistence', description: 'Trait-based KV persistence layer for offline state (InMemoryStore, FileStore)', domain: 'offline'});

// =============================================================================
// 2. MODULE NODES
// =============================================================================

// --- instant-core (foundation, no network) ---
CREATE (:Module {name: 'instant-core', path: 'crates/instant-core', crate_type: 'lib', layer: 'foundation', description: 'Pure data logic: value types, triple store, datalog, query/mutation engines'});
CREATE (:Module {name: 'instant-core::value', path: 'crates/instant-core/src/value.rs', crate_type: 'module', layer: 'foundation', description: 'Hashable, orderable JSON-like Value enum'});
CREATE (:Module {name: 'instant-core::store', path: 'crates/instant-core/src/store.rs', crate_type: 'module', layer: 'foundation', description: 'In-memory triple store with EAV/AEV/VAE indexes'});
CREATE (:Module {name: 'instant-core::datalog', path: 'crates/instant-core/src/datalog.rs', crate_type: 'module', layer: 'foundation', description: 'Datalog pattern matching engine'});
CREATE (:Module {name: 'instant-core::instaql', path: 'crates/instant-core/src/instaql.rs', crate_type: 'module', layer: 'foundation', description: 'InstaQL query compiler: JSON queries to datalog to nested results'});
CREATE (:Module {name: 'instant-core::instaml', path: 'crates/instant-core/src/instaml.rs', crate_type: 'module', layer: 'foundation', description: 'InstaML mutation transform pipeline'});
CREATE (:Module {name: 'instant-core::instatx', path: 'crates/instant-core/src/instatx.rs', crate_type: 'module', layer: 'foundation', description: 'Transaction builder API (tx, TransactionChunk)'});
CREATE (:Module {name: 'instant-core::attrs', path: 'crates/instant-core/src/attrs.rs', crate_type: 'module', layer: 'foundation', description: 'Attribute catalog (AttrsStore)'});
CREATE (:Module {name: 'instant-core::triple', path: 'crates/instant-core/src/triple.rs', crate_type: 'module', layer: 'foundation', description: 'Triple type alias and helper functions'});
CREATE (:Module {name: 'instant-core::schema', path: 'crates/instant-core/src/schema.rs', crate_type: 'module', layer: 'foundation', description: 'AttrDef, EntityDef, LinkDef, InstantSchemaDef'});
CREATE (:Module {name: 'instant-core::typed', path: 'crates/instant-core/src/typed.rs', crate_type: 'module', layer: 'foundation', description: 'InstantEntity, InstantLinks, InstantSchema traits'});
CREATE (:Module {name: 'instant-core::query_validation', path: 'crates/instant-core/src/query_validation.rs', crate_type: 'module', layer: 'foundation', description: 'Query validation against schema'});
CREATE (:Module {name: 'instant-core::tx_validation', path: 'crates/instant-core/src/tx_validation.rs', crate_type: 'module', layer: 'foundation', description: 'Transaction validation against schema'});
CREATE (:Module {name: 'instant-core::rules', path: 'crates/instant-core/src/rules', crate_type: 'module', layer: 'foundation', description: 'Permission rules and CEL expression evaluator'});
CREATE (:Module {name: 'instant-core::utils', path: 'crates/instant-core/src/utils', crate_type: 'module', layer: 'foundation', description: 'Utilities: ID generation, dates, strings, object merge'});

// --- instant-client (WebSocket, reactor, real-time) ---
CREATE (:Module {name: 'instant-client', path: 'crates/instant-client', crate_type: 'lib', layer: 'client', description: 'WebSocket client with Reactor, real-time subscriptions, rooms, auth'});
CREATE (:Module {name: 'instant-client::reactor', path: 'crates/instant-client/src/reactor.rs', crate_type: 'module', layer: 'client', description: 'Central event loop: WebSocket lifecycle, query subs, optimistic updates'});
CREATE (:Module {name: 'instant-client::connection', path: 'crates/instant-client/src/connection.rs', crate_type: 'module', layer: 'client', description: 'ConnectionConfig, Transport trait, NativeTransport, Backoff'});
CREATE (:Module {name: 'instant-client::protocol', path: 'crates/instant-client/src/protocol.rs', crate_type: 'module', layer: 'client', description: 'ClientMessage / ServerMessage serde-tagged enums'});
CREATE (:Module {name: 'instant-client::async_api', path: 'crates/instant-client/src/async_api.rs', crate_type: 'module', layer: 'client', description: 'InstantAsync: async client API (query, subscribe, transact)'});
CREATE (:Module {name: 'instant-client::sync_api', path: 'crates/instant-client/src/sync_api.rs', crate_type: 'module', layer: 'client', description: 'InstantSync: blocking client API wrapper'});
CREATE (:Module {name: 'instant-client::auth', path: 'crates/instant-client/src/auth.rs', crate_type: 'module', layer: 'client', description: 'Client-side Auth (magic code, token, OAuth, guest)'});
CREATE (:Module {name: 'instant-client::rooms', path: 'crates/instant-client/src/rooms.rs', crate_type: 'module', layer: 'client', description: 'Room handle for presence and topic messaging'});
CREATE (:Module {name: 'instant-client::streams', path: 'crates/instant-client/src/streams.rs', crate_type: 'module', layer: 'client', description: 'Read/write stream API over WebSocket'});
CREATE (:Module {name: 'instant-client::storage', path: 'crates/instant-client/src/storage.rs', crate_type: 'module', layer: 'client', description: 'Client-side file storage API'});
CREATE (:Module {name: 'instant-client::persistence', path: 'crates/instant-client/src/persistence.rs', crate_type: 'module', layer: 'client', description: 'PersistenceStore trait, InMemoryStore, FileStore'});
CREATE (:Module {name: 'instant-client::error', path: 'crates/instant-client/src/error.rs', crate_type: 'module', layer: 'client', description: 'ClientError enum'});

// --- instant-admin (HTTP REST) ---
CREATE (:Module {name: 'instant-admin', path: 'crates/instant-admin', crate_type: 'lib', layer: 'admin', description: 'HTTP client for InstantDB REST admin API'});
CREATE (:Module {name: 'instant-admin::client', path: 'crates/instant-admin/src/client.rs', crate_type: 'module', layer: 'admin', description: 'AdminClient struct, HTTP transport (post/get/delete)'});
CREATE (:Module {name: 'instant-admin::query', path: 'crates/instant-admin/src/query.rs', crate_type: 'module', layer: 'admin', description: 'Admin query and impersonation'});
CREATE (:Module {name: 'instant-admin::transact', path: 'crates/instant-admin/src/transact.rs', crate_type: 'module', layer: 'admin', description: 'Admin transact (raw steps and chunks)'});
CREATE (:Module {name: 'instant-admin::auth', path: 'crates/instant-admin/src/auth.rs', crate_type: 'module', layer: 'admin', description: 'Token creation, user management, magic codes'});
CREATE (:Module {name: 'instant-admin::schema_deploy', path: 'crates/instant-admin/src/schema_deploy.rs', crate_type: 'module', layer: 'admin', description: 'Schema push/pull/deploy'});
CREATE (:Module {name: 'instant-admin::debug', path: 'crates/instant-admin/src/debug.rs', crate_type: 'module', layer: 'admin', description: 'Debug/inspection endpoints'});
CREATE (:Module {name: 'instant-admin::ephemeral', path: 'crates/instant-admin/src/ephemeral.rs', crate_type: 'module', layer: 'admin', description: 'Ephemeral app creation (14-day TTL)'});
CREATE (:Module {name: 'instant-admin::impersonate', path: 'crates/instant-admin/src/impersonate.rs', crate_type: 'module', layer: 'admin', description: 'User impersonation for queries'});
CREATE (:Module {name: 'instant-admin::rooms', path: 'crates/instant-admin/src/rooms.rs', crate_type: 'module', layer: 'admin', description: 'Server-side room operations (getPresence)'});
CREATE (:Module {name: 'instant-admin::storage', path: 'crates/instant-admin/src/storage.rs', crate_type: 'module', layer: 'admin', description: 'Admin file storage endpoints'});
CREATE (:Module {name: 'instant-admin::subscribe', path: 'crates/instant-admin/src/subscribe.rs', crate_type: 'module', layer: 'admin', description: 'Server-side SSE subscriptions'});
CREATE (:Module {name: 'instant-admin::error', path: 'crates/instant-admin/src/error.rs', crate_type: 'module', layer: 'admin', description: 'AdminError enum'});

// --- instant-schema (proc-macro) ---
CREATE (:Module {name: 'instant-schema', path: 'crates/instant-schema', crate_type: 'proc-macro', layer: 'schema', description: 'Derive macros for type-safe schemas: InstantEntity, InstantLinks, instant_schema!'});
CREATE (:Module {name: 'instant-schema::entity', path: 'crates/instant-schema/src/entity.rs', crate_type: 'module', layer: 'schema', description: 'Code generation for InstantEntity derive'});
CREATE (:Module {name: 'instant-schema::links', path: 'crates/instant-schema/src/links.rs', crate_type: 'module', layer: 'schema', description: 'Code generation for InstantLinks derive'});
CREATE (:Module {name: 'instant-schema::schema_macro', path: 'crates/instant-schema/src/schema_macro.rs', crate_type: 'module', layer: 'schema', description: 'Code generation for instant_schema! macro'});

// --- instant-test (test harness) ---
CREATE (:Module {name: 'instant-test', path: 'crates/instant-test', crate_type: 'lib', layer: 'testing', description: 'Integration test utilities: assertions, pool, TS interop'});
CREATE (:Module {name: 'instant-test::assertions', path: 'crates/instant-test/src/assertions.rs', crate_type: 'module', layer: 'testing', description: 'Test assertion helpers'});
CREATE (:Module {name: 'instant-test::pool', path: 'crates/instant-test/src/pool.rs', crate_type: 'module', layer: 'testing', description: 'Ephemeral app pool management'});
CREATE (:Module {name: 'instant-test::ts_interop', path: 'crates/instant-test/src/ts_interop.rs', crate_type: 'module', layer: 'testing', description: 'TypeScript round-trip test interop'});

// --- instant-test-macros (proc-macro) ---
CREATE (:Module {name: 'instant-test-macros', path: 'crates/instant-test-macros', crate_type: 'proc-macro', layer: 'testing', description: '#[instant_test] attribute macro for test harness'});

// --- trinity (pre-commit tool) ---
CREATE (:Module {name: 'trinity', path: 'crates/trinity', crate_type: 'bin', layer: 'tooling', description: 'Pre-commit tool enforcing docs/tests/code synchronization'});
CREATE (:Module {name: 'trinity::analyze', path: 'crates/trinity/src/analyze.rs', crate_type: 'module', layer: 'tooling', description: 'Source code analysis'});
CREATE (:Module {name: 'trinity::check', path: 'crates/trinity/src/check.rs', crate_type: 'module', layer: 'tooling', description: 'Synchronization checks'});
CREATE (:Module {name: 'trinity::report', path: 'crates/trinity/src/report.rs', crate_type: 'module', layer: 'tooling', description: 'Report generation'});
CREATE (:Module {name: 'trinity::state', path: 'crates/trinity/src/state.rs', crate_type: 'module', layer: 'tooling', description: 'State tracking'});

// =============================================================================
// 3. TYPE NODES
// =============================================================================

// --- instant-core types ---
CREATE (:Type {fqn: 'instant_core::Value', name: 'Value', module: 'instant-core::value', description: 'Hashable, orderable JSON-like enum (String, Number, Bool, Null, Blob, Map, List)'});
CREATE (:Type {fqn: 'instant_core::Store', name: 'Store', module: 'instant-core::store', description: 'In-memory triple store with EAV/AEV/VAE BTreeMap indexes'});
CREATE (:Type {fqn: 'instant_core::Triple', name: 'Triple', module: 'instant-core::triple', description: 'Type alias for (EntityId, AttrId, Value) tuple'});
CREATE (:Type {fqn: 'instant_core::AttrsStore', name: 'AttrsStore', module: 'instant-core::attrs', description: 'Attribute catalog mapping attr IDs to definitions and forward/reverse names'});
CREATE (:Type {fqn: 'instant_core::InstantDBAttr', name: 'InstantDBAttr', module: 'instant-core::attrs', description: 'Single attribute definition with id, forward/reverse names, type, cardinality'});
CREATE (:Type {fqn: 'instant_core::AttrDef', name: 'AttrDef', module: 'instant-core::schema', description: 'Schema attribute definition (type, cardinality, uniqueness)'});
CREATE (:Type {fqn: 'instant_core::EntityDef', name: 'EntityDef', module: 'instant-core::schema', description: 'Schema entity definition (collection of attributes)'});
CREATE (:Type {fqn: 'instant_core::LinkDef', name: 'LinkDef', module: 'instant-core::schema', description: 'Schema link definition (forward/reverse relationship)'});
CREATE (:Type {fqn: 'instant_core::InstantSchemaDef', name: 'InstantSchemaDef', module: 'instant-core::schema', description: 'Full schema definition (entities, links, rooms)'});
CREATE (:Type {fqn: 'instant_core::TransactionChunk', name: 'TransactionChunk', module: 'instant-core::instatx', description: 'High-level mutation op: Update, Link, Unlink, Delete, Merge, AssertExists'});
CREATE (:Type {fqn: 'instant_core::InstantEntity', name: 'InstantEntity', module: 'instant-core::typed', description: 'Trait for typed entities with compile-time field checking'});
CREATE (:Type {fqn: 'instant_core::InstantLinks', name: 'InstantLinks', module: 'instant-core::typed', description: 'Trait for typed link relationships between entities'});
CREATE (:Type {fqn: 'instant_core::InstantSchema', name: 'InstantSchema', module: 'instant-core::typed', description: 'Trait combining entity and link definitions into a typed schema'});

// --- instant-client types ---
CREATE (:Type {fqn: 'instant_client::Reactor', name: 'Reactor', module: 'instant-client::reactor', description: 'Central event loop managing WebSocket lifecycle, subscriptions, and optimistic state'});
CREATE (:Type {fqn: 'instant_client::InstantAsync', name: 'InstantAsync', module: 'instant-client::async_api', description: 'Async client API: query, subscribe, transact, rooms, auth'});
CREATE (:Type {fqn: 'instant_client::InstantSync', name: 'InstantSync', module: 'instant-client::sync_api', description: 'Blocking client API wrapper around InstantAsync'});
CREATE (:Type {fqn: 'instant_client::NativeTransport', name: 'NativeTransport', module: 'instant-client::connection', description: 'WebSocket transport using tokio-tungstenite'});
CREATE (:Type {fqn: 'instant_client::Transport', name: 'Transport', module: 'instant-client::connection', description: 'Trait abstracting WebSocket connect/send/receive'});
CREATE (:Type {fqn: 'instant_client::Backoff', name: 'Backoff', module: 'instant-client::connection', description: 'Exponential backoff with jitter for reconnection'});
CREATE (:Type {fqn: 'instant_client::ClientMessage', name: 'ClientMessage', module: 'instant-client::protocol', description: 'Client-to-server message enum (Init, AddQuery, Transact, JoinRoom, etc.)'});
CREATE (:Type {fqn: 'instant_client::ServerMessage', name: 'ServerMessage', module: 'instant-client::protocol', description: 'Server-to-client message enum (InitOk, AddQueryOk, TransactOk, etc.)'});
CREATE (:Type {fqn: 'instant_client::Auth', name: 'Auth', module: 'instant-client::auth', description: 'Client-side auth: magic code, token, OAuth, guest sign-in flows'});
CREATE (:Type {fqn: 'instant_client::QueryStream', name: 'QueryStream', module: 'instant-client::async_api', description: 'Async stream yielding query results as the local store changes'});
CREATE (:Type {fqn: 'instant_client::PresenceStream', name: 'PresenceStream', module: 'instant-client::rooms', description: 'Async stream yielding presence updates for a room'});
CREATE (:Type {fqn: 'instant_client::PersistenceStore', name: 'PersistenceStore', module: 'instant-client::persistence', description: 'Trait for KV persistence backends'});
CREATE (:Type {fqn: 'instant_client::ClientError', name: 'ClientError', module: 'instant-client::error', description: 'Error enum for client operations'});

// --- instant-admin types ---
CREATE (:Type {fqn: 'instant_admin::AdminClient', name: 'AdminClient', module: 'instant-admin::client', description: 'HTTP REST client for admin API with app_id + admin_token'});
CREATE (:Type {fqn: 'instant_admin::ImpersonatedClient', name: 'ImpersonatedClient', module: 'instant-admin::impersonate', description: 'Admin client scoped to act as a specific user'});
CREATE (:Type {fqn: 'instant_admin::AdminSubscription', name: 'AdminSubscription', module: 'instant-admin::subscribe', description: 'SSE-based server-side subscription handle'});
CREATE (:Type {fqn: 'instant_admin::AdminError', name: 'AdminError', module: 'instant-admin::error', description: 'Error enum for admin operations'});

// =============================================================================
// 4. PERSON NODES
// =============================================================================

CREATE (:Person {name: 'InstantDB Team', role: 'upstream', description: 'Authors of the original @instantdb/core and @instantdb/admin JavaScript SDK'});
CREATE (:Person {name: 'technoplato', role: 'port-author', description: 'Author of rust-instantdb port', github: 'technoplato'});

// =============================================================================
// 5. LIBRARY NODES
// =============================================================================

CREATE (:Library {name: 'serde', version: '1', description: 'Serialization/deserialization framework', category: 'serialization'});
CREATE (:Library {name: 'serde_json', version: '1', description: 'JSON support for serde', category: 'serialization'});
CREATE (:Library {name: 'tokio', version: '1', description: 'Async runtime (full features)', category: 'async'});
CREATE (:Library {name: 'tokio-tungstenite', version: '0.24', description: 'WebSocket client for tokio', category: 'networking'});
CREATE (:Library {name: 'reqwest', version: '0.12', description: 'HTTP client with JSON and streaming support', category: 'networking'});
CREATE (:Library {name: 'thiserror', version: '2', description: 'Derive macro for custom error types', category: 'error-handling'});
CREATE (:Library {name: 'uuid', version: '1', description: 'UUID v4 generation', category: 'utility'});
CREATE (:Library {name: 'futures-util', version: '0.3', description: 'Stream/Future combinators', category: 'async'});
CREATE (:Library {name: 'syn', version: '2', description: 'Rust source code parser for proc macros', category: 'metaprogramming'});
CREATE (:Library {name: 'quote', version: '1', description: 'Quasi-quoting for proc macro code generation', category: 'metaprogramming'});
CREATE (:Library {name: 'proc-macro2', version: '1', description: 'Token stream types for proc macros', category: 'metaprogramming'});
CREATE (:Library {name: 'getrandom', version: '0.2', description: 'OS-level random number generation', category: 'utility'});
CREATE (:Library {name: 'ratatui', version: '0.30', description: 'Terminal UI framework', category: 'tui'});
CREATE (:Library {name: 'crossterm', version: '0.29', description: 'Cross-platform terminal manipulation', category: 'tui'});
CREATE (:Library {name: 'clap', version: '4', description: 'Command-line argument parser', category: 'cli'});
CREATE (:Library {name: 'walkdir', version: '2', description: 'Recursive directory walking', category: 'filesystem'});
CREATE (:Library {name: 'colored', version: '3', description: 'Terminal color output', category: 'cli'});
CREATE (:Library {name: 'chrono', version: '0.4', description: 'Date and time library', category: 'utility'});

// =============================================================================
// 6. TEST RUN NODES
// =============================================================================

// Test counts from verification.md (v0.1.0, 2026-03-24)
CREATE (:TestRun {id: 'v0.1.0-instant-core', crate_name: 'instant-core', total: 437, passed: 437, failed: 0, ignored: 0, date: '2026-03-24'});
CREATE (:TestRun {id: 'v0.1.0-instant-client', crate_name: 'instant-client', total: 54, passed: 54, failed: 0, ignored: 0, date: '2026-03-24'});
CREATE (:TestRun {id: 'v0.1.0-instant-admin', crate_name: 'instant-admin', total: 3, passed: 3, failed: 0, ignored: 0, date: '2026-03-24'});
CREATE (:TestRun {id: 'v0.1.0-instant-schema', crate_name: 'instant-schema', total: 12, passed: 12, failed: 0, ignored: 0, date: '2026-03-24'});
CREATE (:TestRun {id: 'v0.1.0-instant-test', crate_name: 'instant-test', total: 1, passed: 1, failed: 0, ignored: 0, date: '2026-03-24'});
CREATE (:TestRun {id: 'v0.1.0-instant-test-macros', crate_name: 'instant-test-macros', total: 7, passed: 7, failed: 0, ignored: 0, date: '2026-03-24'});

// Aggregate across workspace
CREATE (:TestRun {id: 'v0.1.0-all', crate_name: 'workspace', total: 496, passed: 495, failed: 0, ignored: 1, date: '2026-03-24'});

// =============================================================================
// 7. LESSON NODES
// =============================================================================

CREATE (:Lesson {id: 'lesson-01', number: 1, title: 'How the EAV Triple Store Works', difficulty: 'Beginner', time_minutes: 30, rust_concepts: 'HashMap, Value enum, ownership, borrowing', source_file: 'docs/curriculum/01-triple-store.md'});
CREATE (:Lesson {id: 'lesson-02', number: 2, title: 'Pattern Matching and the Datalog Engine', difficulty: 'Intermediate', time_minutes: 35, rust_concepts: 'Pattern matching, iterators, closures', source_file: 'docs/curriculum/02-datalog.md'});
CREATE (:Lesson {id: 'lesson-03', number: 3, title: 'InstaQL: JSON Queries to Nested Results', difficulty: 'Intermediate', time_minutes: 40, rust_concepts: 'serde, Option, ? operator, string types', source_file: 'docs/curriculum/03-instaql.md'});
CREATE (:Lesson {id: 'lesson-04', number: 4, title: 'InstaML: Mutations and Transforms', difficulty: 'Intermediate', time_minutes: 35, rust_concepts: 'Builder pattern, enums, exhaustive match', source_file: 'docs/curriculum/04-instaml.md'});
CREATE (:Lesson {id: 'lesson-05', number: 5, title: 'Reactor and WebSocket Connection', difficulty: 'Advanced', time_minutes: 45, rust_concepts: 'async/await, tokio, Arc/RwLock, channels', source_file: 'docs/curriculum/05-reactor.md'});
CREATE (:Lesson {id: 'lesson-06', number: 6, title: 'Client-Side Authentication', difficulty: 'Intermediate', time_minutes: 30, rust_concepts: 'reqwest, Result, serde, async fn', source_file: 'docs/curriculum/06-auth.md'});
CREATE (:Lesson {id: 'lesson-07', number: 7, title: 'Rooms, Presence, and Topics', difficulty: 'Advanced', time_minutes: 35, rust_concepts: 'Stream trait, Pin, tokio::select!', source_file: 'docs/curriculum/07-rooms.md'});
CREATE (:Lesson {id: 'lesson-08', number: 8, title: 'Derive Macros and Type-Safe Schemas', difficulty: 'Advanced', time_minutes: 40, rust_concepts: 'Proc macros, syn, quote, derive', source_file: 'docs/curriculum/08-typed-schema.md'});

// =============================================================================
// 8. RELATIONSHIPS: Module CONTAINS Type
// =============================================================================

MATCH (m:Module {name: 'instant-core::value'}), (t:Type {fqn: 'instant_core::Value'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::store'}), (t:Type {fqn: 'instant_core::Store'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::triple'}), (t:Type {fqn: 'instant_core::Triple'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::attrs'}), (t:Type {fqn: 'instant_core::AttrsStore'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::attrs'}), (t:Type {fqn: 'instant_core::InstantDBAttr'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::schema'}), (t:Type {fqn: 'instant_core::AttrDef'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::schema'}), (t:Type {fqn: 'instant_core::EntityDef'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::schema'}), (t:Type {fqn: 'instant_core::LinkDef'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::schema'}), (t:Type {fqn: 'instant_core::InstantSchemaDef'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::instatx'}), (t:Type {fqn: 'instant_core::TransactionChunk'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::typed'}), (t:Type {fqn: 'instant_core::InstantEntity'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::typed'}), (t:Type {fqn: 'instant_core::InstantLinks'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-core::typed'}), (t:Type {fqn: 'instant_core::InstantSchema'}) CREATE (m)-[:CONTAINS]->(t);

MATCH (m:Module {name: 'instant-client::reactor'}), (t:Type {fqn: 'instant_client::Reactor'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::async_api'}), (t:Type {fqn: 'instant_client::InstantAsync'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::async_api'}), (t:Type {fqn: 'instant_client::QueryStream'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::sync_api'}), (t:Type {fqn: 'instant_client::InstantSync'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::connection'}), (t:Type {fqn: 'instant_client::NativeTransport'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::connection'}), (t:Type {fqn: 'instant_client::Transport'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::connection'}), (t:Type {fqn: 'instant_client::Backoff'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::protocol'}), (t:Type {fqn: 'instant_client::ClientMessage'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::protocol'}), (t:Type {fqn: 'instant_client::ServerMessage'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::auth'}), (t:Type {fqn: 'instant_client::Auth'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::rooms'}), (t:Type {fqn: 'instant_client::PresenceStream'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::persistence'}), (t:Type {fqn: 'instant_client::PersistenceStore'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-client::error'}), (t:Type {fqn: 'instant_client::ClientError'}) CREATE (m)-[:CONTAINS]->(t);

MATCH (m:Module {name: 'instant-admin::client'}), (t:Type {fqn: 'instant_admin::AdminClient'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-admin::impersonate'}), (t:Type {fqn: 'instant_admin::ImpersonatedClient'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-admin::subscribe'}), (t:Type {fqn: 'instant_admin::AdminSubscription'}) CREATE (m)-[:CONTAINS]->(t);
MATCH (m:Module {name: 'instant-admin::error'}), (t:Type {fqn: 'instant_admin::AdminError'}) CREATE (m)-[:CONTAINS]->(t);

// =============================================================================
// 9. RELATIONSHIPS: Type IMPLEMENTS Concept
// =============================================================================

MATCH (t:Type {fqn: 'instant_core::Store'}), (c:Concept {name: 'EAV Triple Store'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::Triple'}), (c:Concept {name: 'EAV Triple Store'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::Value'}), (c:Concept {name: 'EAV Triple Store'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::AttrsStore'}), (c:Concept {name: 'EAV Triple Store'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::Store'}), (c:Concept {name: 'Datalog'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::Store'}), (c:Concept {name: 'Cascade Delete'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::Store'}), (c:Concept {name: 'InstaQL'}) CREATE (t)-[:IMPLEMENTS {role: 'execution-target'}]->(c);
MATCH (t:Type {fqn: 'instant_core::TransactionChunk'}), (c:Concept {name: 'InstaTX'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::TransactionChunk'}), (c:Concept {name: 'InstaML'}) CREATE (t)-[:IMPLEMENTS {role: 'input'}]->(c);
MATCH (t:Type {fqn: 'instant_core::InstantSchemaDef'}), (c:Concept {name: 'Schema Validation'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::InstantEntity'}), (c:Concept {name: 'Typed Schema'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::InstantLinks'}), (c:Concept {name: 'Typed Schema'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_core::InstantSchema'}), (c:Concept {name: 'Typed Schema'}) CREATE (t)-[:IMPLEMENTS]->(c);

MATCH (t:Type {fqn: 'instant_client::Reactor'}), (c:Concept {name: 'Reactor'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_client::Reactor'}), (c:Concept {name: 'Reactive Sync'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_client::Reactor'}), (c:Concept {name: 'Optimistic Updates'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_client::Reactor'}), (c:Concept {name: 'WebSocket Protocol'}) CREATE (t)-[:IMPLEMENTS {role: 'consumer'}]->(c);
MATCH (t:Type {fqn: 'instant_client::NativeTransport'}), (c:Concept {name: 'WebSocket Protocol'}) CREATE (t)-[:IMPLEMENTS {role: 'transport'}]->(c);
MATCH (t:Type {fqn: 'instant_client::Backoff'}), (c:Concept {name: 'Exponential Backoff'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_client::ClientMessage'}), (c:Concept {name: 'WebSocket Protocol'}) CREATE (t)-[:IMPLEMENTS {role: 'client-messages'}]->(c);
MATCH (t:Type {fqn: 'instant_client::ServerMessage'}), (c:Concept {name: 'WebSocket Protocol'}) CREATE (t)-[:IMPLEMENTS {role: 'server-messages'}]->(c);
MATCH (t:Type {fqn: 'instant_client::Auth'}), (c:Concept {name: 'Authentication'}) CREATE (t)-[:IMPLEMENTS {side: 'client'}]->(c);
MATCH (t:Type {fqn: 'instant_client::QueryStream'}), (c:Concept {name: 'Reactive Sync'}) CREATE (t)-[:IMPLEMENTS {role: 'stream'}]->(c);
MATCH (t:Type {fqn: 'instant_client::PresenceStream'}), (c:Concept {name: 'Presence'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_client::PersistenceStore'}), (c:Concept {name: 'Persistence'}) CREATE (t)-[:IMPLEMENTS]->(c);

MATCH (t:Type {fqn: 'instant_admin::AdminClient'}), (c:Concept {name: 'Admin API'}) CREATE (t)-[:IMPLEMENTS]->(c);
MATCH (t:Type {fqn: 'instant_admin::ImpersonatedClient'}), (c:Concept {name: 'Admin API'}) CREATE (t)-[:IMPLEMENTS {role: 'impersonation'}]->(c);
MATCH (t:Type {fqn: 'instant_admin::AdminSubscription'}), (c:Concept {name: 'Reactive Sync'}) CREATE (t)-[:IMPLEMENTS {side: 'server'}]->(c);

// =============================================================================
// 10. RELATIONSHIPS: TestRun TESTED Module
// =============================================================================

MATCH (tr:TestRun {id: 'v0.1.0-instant-core'}), (m:Module {name: 'instant-core'}) CREATE (tr)-[:TESTED {tests: 437}]->(m);
MATCH (tr:TestRun {id: 'v0.1.0-instant-client'}), (m:Module {name: 'instant-client'}) CREATE (tr)-[:TESTED {tests: 54}]->(m);
MATCH (tr:TestRun {id: 'v0.1.0-instant-admin'}), (m:Module {name: 'instant-admin'}) CREATE (tr)-[:TESTED {tests: 3}]->(m);
MATCH (tr:TestRun {id: 'v0.1.0-instant-schema'}), (m:Module {name: 'instant-schema'}) CREATE (tr)-[:TESTED {tests: 12}]->(m);
MATCH (tr:TestRun {id: 'v0.1.0-instant-test'}), (m:Module {name: 'instant-test'}) CREATE (tr)-[:TESTED {tests: 1}]->(m);
MATCH (tr:TestRun {id: 'v0.1.0-instant-test-macros'}), (m:Module {name: 'instant-test-macros'}) CREATE (tr)-[:TESTED {tests: 7}]->(m);

// =============================================================================
// 11. RELATIONSHIPS: JS Module PORTED_TO Rust Module
// =============================================================================

CREATE (:Module {name: 'js::core/src/store.ts', path: 'reference/client/packages/core/src/store.ts', crate_type: 'js', layer: 'upstream'})
  -[:PORTED_TO]->(:Module {name: 'instant-core::store'});
// The above creates a duplicate Module for store; use MERGE for idempotency on the Rust side.
// Re-doing with MATCH for existing Rust modules:

MATCH (rust:Module {name: 'instant-core::store'})
  CREATE (:Module {name: 'js::store.ts', path: 'core/src/store.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::datalog'})
  CREATE (:Module {name: 'js::datalog.ts', path: 'core/src/datalog.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::instaql'})
  CREATE (:Module {name: 'js::instaql.ts', path: 'core/src/instaql.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::instaml'})
  CREATE (:Module {name: 'js::instaml.ts', path: 'core/src/instaml.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::instatx'})
  CREATE (:Module {name: 'js::instatx.ts', path: 'core/src/instatx.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::value'})
  CREATE (:Module {name: 'js::utils/json.ts', path: 'core/src/utils/json.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::schema'})
  CREATE (:Module {name: 'js::schemaTypes.ts', path: 'core/src/schemaTypes.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::query_validation'})
  CREATE (:Module {name: 'js::queryValidation.ts', path: 'core/src/queryValidation.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-core::tx_validation'})
  CREATE (:Module {name: 'js::txValidation.ts', path: 'core/src/txValidation.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-client::reactor'})
  CREATE (:Module {name: 'js::Reactor.js', path: 'core/src/Reactor.js', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-client::connection'})
  CREATE (:Module {name: 'js::Connection.ts', path: 'core/src/Connection.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-client::protocol'})
  CREATE (:Module {name: 'js::protocol.ts', path: 'core/src/protocol.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-client::auth'})
  CREATE (:Module {name: 'js::clientAuth.ts', path: 'core/src/Auth.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

MATCH (rust:Module {name: 'instant-admin::client'})
  CREATE (:Module {name: 'js::admin/index.ts', path: 'admin/src/index.ts', crate_type: 'js', layer: 'upstream'})-[:PORTED_TO]->(rust);

// =============================================================================
// 12. RELATIONSHIPS: Module DEPENDS_ON Library
// =============================================================================

// instant-core dependencies
MATCH (m:Module {name: 'instant-core'}), (l:Library {name: 'serde'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-core'}), (l:Library {name: 'serde_json'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-core'}), (l:Library {name: 'getrandom'}) CREATE (m)-[:DEPENDS_ON]->(l);

// instant-client dependencies
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'serde'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'serde_json'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'tokio'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'tokio-tungstenite'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'reqwest'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'thiserror'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-client'}), (l:Library {name: 'futures-util'}) CREATE (m)-[:DEPENDS_ON]->(l);

// instant-admin dependencies
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'serde'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'serde_json'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'tokio'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'reqwest'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'thiserror'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'uuid'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-admin'}), (l:Library {name: 'futures-util'}) CREATE (m)-[:DEPENDS_ON]->(l);

// instant-schema dependencies
MATCH (m:Module {name: 'instant-schema'}), (l:Library {name: 'syn'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-schema'}), (l:Library {name: 'quote'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-schema'}), (l:Library {name: 'proc-macro2'}) CREATE (m)-[:DEPENDS_ON]->(l);

// instant-test dependencies
MATCH (m:Module {name: 'instant-test'}), (l:Library {name: 'serde'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-test'}), (l:Library {name: 'serde_json'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-test'}), (l:Library {name: 'tokio'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-test'}), (l:Library {name: 'thiserror'}) CREATE (m)-[:DEPENDS_ON]->(l);

// instant-test-macros dependencies
MATCH (m:Module {name: 'instant-test-macros'}), (l:Library {name: 'syn'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-test-macros'}), (l:Library {name: 'quote'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'instant-test-macros'}), (l:Library {name: 'proc-macro2'}) CREATE (m)-[:DEPENDS_ON]->(l);

// trinity dependencies
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'clap'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'serde'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'serde_json'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'syn'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'proc-macro2'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'walkdir'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'colored'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'chrono'}) CREATE (m)-[:DEPENDS_ON]->(l);
MATCH (m:Module {name: 'trinity'}), (l:Library {name: 'thiserror'}) CREATE (m)-[:DEPENDS_ON]->(l);

// =============================================================================
// 13. RELATIONSHIPS: Internal crate dependencies (Module DEPENDS_ON Module)
// =============================================================================

MATCH (a:Module {name: 'instant-client'}), (b:Module {name: 'instant-core'}) CREATE (a)-[:DEPENDS_ON]->(b);
MATCH (a:Module {name: 'instant-client'}), (b:Module {name: 'instant-admin'}) CREATE (a)-[:DEPENDS_ON]->(b);
MATCH (a:Module {name: 'instant-admin'}), (b:Module {name: 'instant-core'}) CREATE (a)-[:DEPENDS_ON]->(b);
MATCH (a:Module {name: 'instant-test'}), (b:Module {name: 'instant-core'}) CREATE (a)-[:DEPENDS_ON]->(b);
MATCH (a:Module {name: 'instant-test'}), (b:Module {name: 'instant-admin'}) CREATE (a)-[:DEPENDS_ON]->(b);
MATCH (a:Module {name: 'instant-test'}), (b:Module {name: 'instant-schema'}) CREATE (a)-[:DEPENDS_ON]->(b);

// =============================================================================
// 14. RELATIONSHIPS: Concept DEMONSTRATED_IN Lesson
// =============================================================================

MATCH (c:Concept {name: 'EAV Triple Store'}), (l:Lesson {id: 'lesson-01'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Datalog'}), (l:Lesson {id: 'lesson-02'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'InstaQL'}), (l:Lesson {id: 'lesson-03'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Pagination'}), (l:Lesson {id: 'lesson-03'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'InstaML'}), (l:Lesson {id: 'lesson-04'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'InstaTX'}), (l:Lesson {id: 'lesson-04'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Reactor'}), (l:Lesson {id: 'lesson-05'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'WebSocket Protocol'}), (l:Lesson {id: 'lesson-05'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Reactive Sync'}), (l:Lesson {id: 'lesson-05'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Optimistic Updates'}), (l:Lesson {id: 'lesson-05'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Exponential Backoff'}), (l:Lesson {id: 'lesson-05'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Authentication'}), (l:Lesson {id: 'lesson-06'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Rooms'}), (l:Lesson {id: 'lesson-07'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Presence'}), (l:Lesson {id: 'lesson-07'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Topics'}), (l:Lesson {id: 'lesson-07'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Typed Schema'}), (l:Lesson {id: 'lesson-08'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Proc Macros'}), (l:Lesson {id: 'lesson-08'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);
MATCH (c:Concept {name: 'Schema Validation'}), (l:Lesson {id: 'lesson-08'}) CREATE (c)-[:DEMONSTRATED_IN]->(l);

// =============================================================================
// 15. RELATIONSHIPS: Lesson PREREQUISITE_FOR Lesson
// =============================================================================

MATCH (a:Lesson {id: 'lesson-01'}), (b:Lesson {id: 'lesson-02'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-02'}), (b:Lesson {id: 'lesson-03'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-03'}), (b:Lesson {id: 'lesson-04'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-04'}), (b:Lesson {id: 'lesson-05'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-05'}), (b:Lesson {id: 'lesson-06'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-05'}), (b:Lesson {id: 'lesson-07'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);
MATCH (a:Lesson {id: 'lesson-04'}), (b:Lesson {id: 'lesson-08'}) CREATE (a)-[:PREREQUISITE_FOR]->(b);

// =============================================================================
// 16. RELATIONSHIPS: Person AUTHORED Module
// =============================================================================

MATCH (p:Person {name: 'InstantDB Team'}), (m:Module) WHERE m.crate_type = 'js' CREATE (p)-[:AUTHORED]->(m);
MATCH (p:Person {name: 'technoplato'}), (m:Module) WHERE m.layer IN ['foundation', 'client', 'admin', 'schema', 'testing', 'tooling'] AND m.crate_type <> 'js' CREATE (p)-[:AUTHORED]->(m);

// =============================================================================
// Done. Summary:
//   Concept nodes:    24
//   Module nodes:     ~70 (Rust) + 14 (JS upstream)
//   Type nodes:       30
//   Person nodes:     2
//   Library nodes:    18
//   TestRun nodes:    7
//   Lesson nodes:     8
//   Relationships:    ~180
// =============================================================================
