# Software Requirements Specification

## rust-instantdb v0.1.0

| Field              | Value                                                        |
|--------------------|--------------------------------------------------------------|
| Version            | 0.1.0                                                        |
| Date               | 2026-03-24                                                   |
| Upstream Reference | InstantDB JS SDK (`@instantdb/core`, `@instantdb/admin`)     |
| Upstream Source     | `reference/` directory in this repository                    |
| Status             | Draft                                                        |

---

## 1. Purpose

This document specifies the functional and non-functional requirements for `rust-instantdb`, a Rust port of the InstantDB JavaScript client SDK. The port provides a local-first, real-time database client with offline support, optimistic updates, and permission rules -- all accessible from Rust applications without a JavaScript runtime.

## 2. Scope

The system consists of six crates:

| Crate                | Role                                                         |
|----------------------|--------------------------------------------------------------|
| `instant-core`       | Query engine, triple store, InstaQL, InstaML, datalog, schema, validation, rules |
| `instant-client`     | WebSocket reactor, async/sync APIs, auth, storage, streams, rooms |
| `instant-admin`      | Admin REST API client (query, transact, auth, schema, storage, rooms) |
| `instant-schema`     | Derive macros for typed schema definitions                   |
| `instant-test`       | Ephemeral DB pool, assertion helpers, TS interop harness     |
| `instant-test-macros`| `#[instant_test]` proc macro for integration tests           |

## 3. Definitions

- **Triple**: A fact `(entity_id, attr_id, value, created_at)` stored in the local store.
- **EAV/AEV/VAE**: Three-level nested HashMap indexes over triples, keyed by entity/attribute/value permutations.
- **InstaQL**: InstantDB's JSON-based query language (e.g., `{"users": {"$": {"where": {"name": "Alice"}}}}`).
- **InstaML**: The mutation transform layer that converts high-level ops (create, update, link) into low-level triple operations.
- **Reactor**: The WebSocket connection manager that receives server deltas, rebuilds the local store, and re-evaluates active subscriptions.
- **Lookup Ref**: A reference to an entity by a unique attribute value instead of by UUID (e.g., `lookup__email__"test@test.com"`).

---

## 4. Functional Requirements

### 4.1 instant-core

#### 4.1.1 value -- Core Value Type

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-001 | The system SHALL provide a `Value` enum with variants Null, Bool, Int, Float, String, Array, and Object that supports total ordering, hashing, and equality. | `@instantdb/core` (JSON values) | `value::tests::value_ordering_across_types` |
| FR-002 | The system SHALL treat `Int(n)` and `Float(n.0)` as equal when they represent the same numeric value (e.g., `Int(3) == Float(3.0)`), and they SHALL hash to the same value. | `@instantdb/core` numeric handling | `value::tests::value_int_float_equality`, `value::tests::value_int_float_hash_equality` |
| FR-003 | The system SHALL provide an `OrderedFloat` wrapper that provides total ordering for f64, treating NaN as less than all other values and +0.0 equal to -0.0. | Internal requirement | `value::tests::ordered_float_nan_eq`, `value::tests::ordered_float_zero_equality` |
| FR-004 | The system SHALL implement `Serialize` and `Deserialize` for `Value`, producing and consuming JSON-compatible representations with round-trip fidelity. | `@instantdb/core` JSON serialization | `value::tests::value_serde_roundtrip` |
| FR-005 | The system SHALL provide bidirectional conversion between `Value` and `serde_json::Value` via `From` trait implementations. | Internal requirement | `value::tests::from_serde_json_value` |
| FR-006 | The system SHALL provide `From<T>` implementations for `Value` from bool, i32, i64, u32, u64, usize, f32, f64, &str, String, Vec<Value>, BTreeMap<String, Value>, and Option<T>. | `@instantdb/core` value constructors | `value::tests::val_macro_primitives` |
| FR-007 | The system SHALL provide accessor methods (`is_null`, `is_bool`, `is_number`, `is_string`, `is_array`, `is_object`, `as_bool`, `as_i64`, `as_f64`, `as_str`, `as_array`, `as_object`, `get`, `get_index`) for type-safe value inspection. | `@instantdb/core` value access | `value::tests::value_accessors` |
| FR-008 | The system SHALL provide a `val!` macro for constructing `Value` literals using JSON-like syntax, supporting null, true, false, numbers, strings, arrays, and objects. | `@instantdb/core` literal syntax | `value::tests::val_macro_primitives`, `value::tests::val_macro_array` |
| FR-009 | The system SHALL provide a `Value::from_json` method that converts a `&serde_json::Value` to a `Value` without consuming the input. | Internal requirement | `value::tests::from_serde_json_value` |

#### 4.1.2 schema -- Schema Definition Types

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-010 | The system SHALL provide an `AttrDef` struct with fields `value_type` (string/number/boolean/date/json/any), `unique`, `indexed`, and `required`, plus builder methods `optional()`, `unique()`, and `indexed()`. | `@instantdb/core` `i.string()` / `i.number()` etc. | `schema::tests::attr_def_builders` |
| FR-011 | The system SHALL provide builder functions `attr_string()`, `attr_number()`, `attr_boolean()`, `attr_date()`, `attr_json()`, and `attr_any()` that return `AttrDef` instances with `required=true` by default. | `@instantdb/core` schema module | `schema::tests::attr_def_builders` |
| FR-012 | The system SHALL provide `EntityDef`, `LinkSide`, `LinkDef`, and `InstantSchemaDef` structs for representing entity types, bidirectional links, and complete schema definitions. | `@instantdb/core` `i.schema()` / `i.graph()` | N/A (structural) |
| FR-013 | The system SHALL provide a `schema()` function that constructs an `InstantSchemaDef` from entity and link HashMaps. | `@instantdb/core` `i.schema()` | N/A (structural) |
| FR-014 | The system SHALL provide `create_link_index()` that builds a `LinkIndex` (entity_name -> label -> LinkInfo) from an `InstantSchemaDef`, creating both forward and reverse entries for each link definition. | `@instantdb/core` link resolution | `schema::tests::create_link_index_basic` |

#### 4.1.3 attrs -- Attribute Catalog

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-015 | The system SHALL provide an `InstantDBAttr` struct that deserializes from the server's kebab-case JSON format (e.g., `"value-type"`, `"forward-identity"`, `"unique?"`) with fields for id, value_type, cardinality, forward/reverse identity, constraint flags, and metadata. | `@instantdb/core` `attrs.ts` | `attrs::tests::serde_from_kebab_case_json`, `attrs::tests::serde_roundtrip` |
| FR-016 | The system SHALL provide `InstantDBAttr` methods `is_blob()`, `is_ref()`, `has_ea()`, `fwd_etype()`, `fwd_label()`, `rev_etype()`, and `rev_label()` for querying attribute metadata. | `@instantdb/core` `attrs.ts` | `attrs::tests::attr_type_checks`, `attrs::tests::attr_identity_accessors` |
| FR-017 | The system SHALL provide an `AttrsStore` with lazy-computed indexes for blob attrs, primary keys, forward idents, and reverse idents, with automatic cache invalidation on add/delete/update. | `@instantdb/core` `attrs.ts` | `attrs::tests::store_blob_attrs_index`, `attrs::tests::store_add_delete_resets_cache` |
| FR-018 | The system SHALL provide `AttrsStore` lookup methods `get_attr()`, `get_attr_by_fwd_ident()`, `get_attr_by_rev_ident()`, `get_blob_attrs()`, and `get_primary_key_attr()` where the primary key lookup falls back to an attr with label "id" if no explicit primary key is set. | `@instantdb/core` `attrs.ts` | `attrs::tests::store_primary_key_explicit`, `attrs::tests::store_primary_key_fallback_to_id` |

#### 4.1.4 triple -- Triple Type

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-019 | The system SHALL define `Triple` as `(Value, Value, Value, Value)` representing (entity_id, attr_id, value, created_at) and provide `make_triple()` for construction. | `@instantdb/core` triple format | `triple::tests::make_triple_basic` |

#### 4.1.5 store -- Triple Store

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-020 | The system SHALL provide a `Store` struct with three `Index3` (three-level nested HashMap) indexes: EAV (entity -> attr -> value), AEV (attr -> entity -> value), and VAE (value -> attr -> entity, ref attrs only). | `@instantdb/core` `store.ts` | `store` module tests |
| FR-021 | The system SHALL provide `create_store()` that builds a Store from a slice of triple vectors and an `AttrsStore`, indexing each triple into EAV, AEV, and (for ref attrs) VAE. | `@instantdb/core` `createStore` | `store` module tests |
| FR-022 | The system SHALL provide `add_triple()` that inserts a triple into the store, respecting cardinality-one constraints by replacing the existing value in EAV when the attribute has cardinality "one". | `@instantdb/core` `addTriple` | `store` module tests |
| FR-023 | The system SHALL provide `retract_triple()` that removes a specific triple from all three indexes. | `@instantdb/core` `retractTriple` | `store` module tests |
| FR-024 | The system SHALL provide `merge_triple()` that performs a deep merge of an object value into an existing triple's value, where null values in the source remove keys from the target. | `@instantdb/core` `mergeTriple` | `store` module tests |
| FR-025 | The system SHALL provide `delete_entity()` that removes all triples for a given entity from all indexes, plus any reverse-reference triples (VAE) pointing to that entity. | `@instantdb/core` `deleteEntity` | `store` module tests |
| FR-026 | The system SHALL provide `get_triples()` that retrieves triples matching a pattern, where unbound positions act as wildcards and object values with `$in`, `$not`, `$isNull`, or `$comparator` keys act as filter predicates. | `@instantdb/core` `getTriples` | `store` module tests |
| FR-027 | The system SHALL provide `has_triple()` and `has_entity()` for existence checks against the EAV index. | `@instantdb/core` `hasTriple` / `hasEntity` | `store` module tests |
| FR-028 | The system SHALL provide `apply_tx_step()` that dispatches a low-level transaction step (`add-triple`, `retract-triple`, `merge`, `deep-merge-triple`, `delete-entity`, `add-attr`, `delete-attr`, `update-attr`) to the appropriate store mutation. | `@instantdb/core` `applyTxStep` | `store` module tests |
| FR-029 | The system SHALL provide `transact()` that applies a batch of transaction steps to a store+attrs pair, returning a `TransactResult` with the updated store and attrs. | `@instantdb/core` `transact` | `store` module tests |
| FR-030 | The system SHALL provide `get_as_object()` that retrieves all blob attributes for an entity and returns them as a `Value::Object` with attribute labels as keys. | `@instantdb/core` `getAsObject` | `store` module tests |
| FR-031 | The system SHALL provide `store_to_json()` and `store_from_json()` for serializing/deserializing the store's triple data to/from a JSON representation. | Internal requirement | `store` module tests |

#### 4.1.6 datalog -- Datalog Pattern Matching

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-032 | The system SHALL provide a `DatalogQuery` struct with `find` (projection) and `where_clauses` (patterns) fields. | `@instantdb/core` `datalog.ts` | `datalog` module tests |
| FR-033 | The system SHALL provide `is_variable()` that identifies datalog variables (strings starting with "?"). | `@instantdb/core` `isVariable` | `datalog` module tests |
| FR-034 | The system SHALL provide `match_pattern()` that matches a pattern against a triple, binding variables and verifying exact-value positions, returning the extended context on success. | `@instantdb/core` `matchPattern` | `datalog` module tests |
| FR-035 | The system SHALL provide `query_single()` that evaluates a single pattern against the store, returning all variable bindings that satisfy it. | `@instantdb/core` `querySingle` | `datalog` module tests |
| FR-036 | The system SHALL provide `query_where()` that evaluates a list of patterns (including compound `or` and `and` patterns) against the store, threading contexts through each pattern sequentially. | `@instantdb/core` `queryWhere` | `datalog` module tests |
| FR-037 | The system SHALL provide a top-level `query()` function that evaluates a `DatalogQuery` against a store, projecting the `find` variables from all matching contexts. | `@instantdb/core` `query` | `datalog` module tests |

#### 4.1.7 instatx -- Transaction Builder

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-038 | The system SHALL provide `tx(etype, id)` that creates a `TransactionChunk` builder for an entity type, accepting UUIDs or lookup refs as the entity id. | `@instantdb/core` `instatx.ts` `tx.*` | `instatx::tests::tx_create`, `instatx::tests::tx_with_lookup_id` |
| FR-039 | The system SHALL provide `TransactionChunk` builder methods `create()`, `update()`, `update_with_opts()`, `link()`, `unlink()`, `delete()`, `merge()`, and `rule_params()`, each appending an operation vector `[action, etype, id, args]` (or with opts as 5th element). | `@instantdb/core` `instatx.ts` Proxy handler | `instatx::tests::tx_*` |
| FR-040 | The system SHALL support chaining multiple operations on the same `TransactionChunk`, accumulating all ops in order. | `@instantdb/core` `instatx.ts` | `instatx::tests::tx_chaining` |
| FR-041 | The system SHALL provide `lookup(attribute, value)` that creates a lookup ref string of the form `lookup__<attr>__<json-value>`, `is_lookup()` to detect them, and `parse_lookup()` to decode them. | `@instantdb/core` `instatx.ts` lookup helpers | `instatx::tests::lookup_roundtrip_string`, `instatx::tests::lookup_roundtrip_number` |
| FR-042 | The system SHALL provide `TransactionChunk::to_value()` and `get_ops_from_value()` for serializing/deserializing transaction chunks to/from `Value` objects. | `@instantdb/core` `instatx.ts` | `instatx::tests::to_value_and_get_ops_from_value` |
| FR-043 | The system SHALL provide `get_ops()` that returns a slice reference to the ops in a `TransactionChunk`. | `@instantdb/core` `instatx.ts` | `instatx::tests::get_ops_returns_slice` |

#### 4.1.8 instaml -- Mutation Transform

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-044 | The system SHALL provide a `TransformCtx` struct holding references to `AttrsStore`, optional `InstantSchemaDef`, and optional stores for entity existence checks. | `@instantdb/core` `instaml.ts` | `instaml` module tests |
| FR-045 | The system SHALL provide `transform()` that converts a slice of `TransactionChunk`s into a flat `Vec<Vec<Value>>` of low-level tx steps (add-triple, retract-triple, etc.), resolving lookup refs, expanding object mutations into per-attribute triples, and handling link/unlink operations. | `@instantdb/core` `instaml.ts` `transform` | `instaml` module tests |
| FR-046 | The system SHALL generate UUID v4 ids for entities created without an explicit id. | `@instantdb/core` `instaml.ts` | `instaml` module tests |
| FR-047 | The system SHALL provide `AttrMapping` and `rewrite_step()` for remapping attr ids in transaction steps (used during schema migration). | `@instantdb/core` `instaml.ts` | `instaml` module tests |

#### 4.1.9 instaql -- InstaQL Query Engine

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-048 | The system SHALL provide `QueryCtx` (holding a Store, AttrsStore, and optional page_info) and `QueryResult` (data + optional page_info) types. | `@instantdb/core` `instaql.ts` | `instaql` module tests |
| FR-049 | The system SHALL provide a `query()` function that accepts a `QueryCtx` and a JSON InstaQL query, compiles it to datalog patterns, executes against the store, and returns nested JSON results matching the query shape. | `@instantdb/core` `instaql.ts` `query` | `instaql` module tests |
| FR-050 | The system SHALL support InstaQL `$` operator with `where` clauses for filtering, including equality, `$in`, `$not`, `$isNull`, and `$comparator` predicates. | `@instantdb/core` `instaql.ts` WHERE handling | `instaql` module tests |
| FR-051 | The system SHALL support InstaQL `order` clause for sorting results by attribute with `asc` or `desc` direction. | `@instantdb/core` `instaql.ts` ORDER handling | `instaql` module tests |
| FR-052 | The system SHALL support InstaQL `limit` and `offset` clauses for pagination. | `@instantdb/core` `instaql.ts` LIMIT/OFFSET | `instaql` module tests |
| FR-053 | The system SHALL support nested sub-queries for traversing link relationships (e.g., `{"users": {"posts": {}}}`), resolving forward and reverse links through the attrs catalog. | `@instantdb/core` `instaql.ts` child-query handling | `instaql` module tests |
| FR-054 | The system SHALL provide `compare_order()` for deterministic attribute-based ordering that handles string, number, boolean, and UUID comparisons. | `@instantdb/core` `instaql.ts` `compareOrder` | `instaql` module tests |

#### 4.1.10 query_validation -- Query Validation

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-055 | The system SHALL provide `enrich_schema()` that builds an `EnrichedSchema` from an `InstantSchemaDef`, pre-computing link lookups for every entity so each entity knows its available attrs and link targets. | `@instantdb/core` query validation | `query_validation` module tests |
| FR-056 | The system SHALL provide `validate_query()` that checks an InstaQL query against an `EnrichedSchema`, returning a list of `QueryValidationError`s for unknown entity types, unknown attributes, and unknown link labels, each with a path string indicating the location in the query. | `@instantdb/core` query validation | `query_validation` module tests |

#### 4.1.11 tx_validation -- Transaction Validation

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-057 | The system SHALL provide `is_valid_entity_id()` that accepts UUID v4 strings and lookup ref strings as valid entity identifiers. | `@instantdb/core` tx validation | `tx_validation` module tests |
| FR-058 | The system SHALL provide `validate_transactions()` that validates transaction operations against an `EnrichedSchema`, checking for valid entity types, valid attribute names, valid link labels, and well-formed entity ids, returning a list of `TransactionValidationError`s. | `@instantdb/core` tx validation | `tx_validation` module tests |

#### 4.1.12 typed -- Typed Query and Transaction Layer

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-059 | The system SHALL provide an `InstantEntity` trait with associated const `COLLECTION_NAME`, methods `entity_def()`, `to_value()`, `from_value()`, plus default methods `query()` (returning an `EntityQueryBuilder`) and `create()` (returning a `TransactionChunk`). | `@instantdb/core` typed layer | `typed` module tests |
| FR-060 | The system SHALL provide an `InstantLinks` trait with a `link_defs()` method returning a vector of named `LinkDef`s. | `@instantdb/core` typed layer | `typed` module tests |
| FR-061 | The system SHALL provide an `InstantSchema` trait with a `schema_def()` method returning an `InstantSchemaDef`. | `@instantdb/core` typed layer | `typed` module tests |
| FR-062 | The system SHALL provide `EntityQueryBuilder` with builder methods `where_eq()`, `where_gt()`, `where_lt()`, `where_gte()`, `where_lte()`, `where_in()`, `order()`, `limit()`, `offset()`, and `build()` that produces a `Value` in InstaQL format. | `@instantdb/core` typed query builder | `typed` module tests |
| FR-063 | The system SHALL provide `EntityCreateBuilder` with methods `new()`, `create()`, and `update()` for type-safe entity mutations. | `@instantdb/core` typed layer | `typed` module tests |
| FR-064 | The system SHALL provide a `ToInstantValue` trait for converting Rust types to `Value`. | Internal requirement | `typed` module tests |

#### 4.1.13 rules -- Permission Rules Engine

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-065 | The system SHALL provide `InstantRules`, `EntityRule`, `AllowBlock`, and `RuleBind` types for defining per-entity permission rules with allow expressions for view/create/update/delete operations and variable bindings. | `@instantdb/core` `rules` / `perms` | `rules::tests::entity_rule_builder`, `rules::tests::rules_builder` |
| FR-066 | The system SHALL provide builder APIs on `EntityRule` (`.view()`, `.create()`, `.update()`, `.delete()`, `.bind()`) and `InstantRules` (`.entity()`) for fluent rule construction. | `@instantdb/core` rules builder | `rules::tests::entity_rule_with_bind` |
| FR-067 | The system SHALL provide `InstantRules::to_value()` that serializes rules to the JSON format expected by InstantDB's schema push API. | `@instantdb/core` rules serialization | `rules::tests::rules_to_value` |
| FR-068 | The system SHALL provide `check_permission()` that evaluates a rule expression for a given entity and operation against auth/data contexts, returning `PermissionResult::Allowed` or `PermissionResult::Denied(reason)`. | `@instantdb/core` permission check | `rules::tests::check_permission_true_allows`, `rules::tests::check_permission_auth_required` |
| FR-069 | The system SHALL default to denying an operation when no rule is defined for the entity or operation. | `@instantdb/core` default-deny | `rules::tests::check_permission_missing_entity`, `rules::tests::check_permission_missing_operation` |

#### 4.1.14 rules::eval -- CEL-like Expression Evaluator

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-070 | The system SHALL provide `evaluate()` that tokenizes and parses a CEL-like expression string, supporting literals (true, false, null, strings, numbers), property access (auth.id, data.creatorId, newData.title), comparisons (==, !=, >, <, >=, <=), logical operators (&&, ||, !), the `in` operator, parenthesized expressions, and variable binds. | `@instantdb/core` rule evaluator | `rules::eval` module tests |

#### 4.1.15 utils -- Utility Modules

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-071 | The system SHALL provide `uuid_v4()` that generates RFC 4122-compliant UUID v4 strings (lowercase hex, 8-4-4-4-12 format) using a cryptographic random source. | `@instantdb/core` `id.ts` | `utils::id::tests::uuid_v4_format`, `utils::id::tests::uuid_v4_uniqueness` |
| FR-072 | The system SHALL provide `uuid_compare()` for deterministic byte-level UUID ordering. | `@instantdb/core` `id.ts` | `utils::id::tests::uuid_compare_basic` |
| FR-073 | The system SHALL provide `string_compare()` for case-sensitive lexicographic string ordering. | `@instantdb/core` string comparison | `utils::strings::tests::basic_ordering` |
| FR-074 | The system SHALL provide `assoc_in_mutative()` for setting values at deep nested paths in a `Value`, creating intermediate objects or arrays as needed. | `@instantdb/core` `object.ts` | `utils::object::tests::assoc_shallow`, `utils::object::tests::assoc_nested` |
| FR-075 | The system SHALL provide `insert_in_mutative()` that splices values into arrays at a given index (shifting later elements) when the final path target is an array. | `@instantdb/core` `object.ts` | `utils::object::tests::insert_on_empty_array`, `utils::object::tests::insert_at_beginning_of_array` |
| FR-076 | The system SHALL provide `dissoc_in_mutative()` that removes a value at a nested path, splicing out array elements and cleaning up empty parent containers. | `@instantdb/core` `object.ts` | `utils::object::tests::dissoc_shallow`, `utils::object::tests::dissoc_array` |
| FR-077 | The system SHALL provide `immutable_deep_merge()` that recursively merges two `Value` objects, where null values in the source remove keys from the target. | `@instantdb/core` `object.ts` | `utils::object::tests::merge_objects`, `utils::object::tests::merge_null_removes_key` |

---

### 4.2 instant-client

#### 4.2.1 error -- Client Error Types

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-078 | The system SHALL provide a `ClientError` enum with variants WebSocket, ConnectionClosed, NotConnected, AttrsNotReady, AuthFailed, ServerError, Json, Timeout, and Other, plus a `Result<T>` type alias. | `@instantdb/core` error handling | N/A (structural) |

#### 4.2.2 protocol -- WebSocket Protocol Messages

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-079 | The system SHALL provide a `ClientMessage` enum with serde-tagged variants for init, add-query, remove-query, transact, join-room, leave-room, set-presence, client-broadcast, start-stream, append-stream, subscribe-stream, unsubscribe-stream, start-sync, and remove-sync. | `@instantdb/core` Reactor protocol | `protocol` module tests |
| FR-080 | The system SHALL provide a `ServerMessage` enum with serde-tagged variants for init-ok, add-query-ok, refresh-ok, transact-ok, error, refresh, server-broadcast, presence-update, start-stream-ok, append-stream-ok, stream-data, and stream-done. | `@instantdb/core` Reactor protocol | `protocol` module tests |
| FR-081 | The system SHALL serialize `ClientMessage` variants using InstantDB's kebab-case JSON wire format (e.g., `"op": "add-query"`, `"app-id"`, `"refresh-token"`). | `@instantdb/core` wire format | `protocol` module tests |

#### 4.2.3 connection -- WebSocket Connection Management

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-082 | The system SHALL provide a `Transport` trait with async methods `send()`, `is_open()`, and `close()` for platform-agnostic WebSocket I/O. | `@instantdb/core` Reactor transport | N/A (trait) |
| FR-083 | The system SHALL provide `NativeTransport` implementing `Transport` via tokio-tungstenite, with `connect()` returning the transport and a receiver channel for incoming `ServerMessage`s. | `@instantdb/core` WebSocket connect | N/A (integration) |
| FR-084 | The system SHALL provide `NativeTransport` that responds to WebSocket Ping frames with Pong frames to keep the connection alive. | WebSocket protocol | N/A (integration) |
| FR-085 | The system SHALL provide `ConnectionConfig` with factory methods `user()` (app_id + refresh_token) and `admin()` (app_id + admin_token), plus `with_ws_uri()` for custom endpoints, and `init_message()` to produce the appropriate `ClientMessage::Init`. | `@instantdb/core` Reactor config | N/A (structural) |
| FR-086 | The system SHALL provide `Backoff` with exponential backoff for reconnection, starting at 500ms, doubling up to 30s, with `reset()` to restart. | `@instantdb/core` reconnection | N/A (structural) |

#### 4.2.4 reactor -- WebSocket Reactor

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-087 | The system SHALL provide a `Reactor` struct that manages the WebSocket connection lifecycle, maintains query subscriptions, processes server deltas, and rebuilds the local triple store. | `@instantdb/core` `Reactor` class | Integration tests |
| FR-088 | The system SHALL provide `Reactor::start()` that connects to the WebSocket server, sends the init message, and begins processing incoming server messages. | `@instantdb/core` `Reactor.start` | Integration tests |
| FR-089 | The system SHALL provide `Reactor::subscribe()` that registers an InstaQL query, sends `add-query` to the server, and returns a `watch::Receiver<Option<Value>>` that yields processed, user-facing JSON results (not raw triples). | `@instantdb/core` `Reactor.subscribe` | Integration tests |
| FR-090 | The system SHALL provide `Reactor::unsubscribe()` that removes a query subscription and sends `remove-query` to the server. | `@instantdb/core` `Reactor.unsubscribe` | Integration tests |
| FR-091 | The system SHALL re-evaluate all active InstaQL subscriptions whenever the local store changes (due to server deltas or optimistic updates), sending updated results through their watch channels. | `@instantdb/core` Reactor re-evaluation | Integration tests |
| FR-092 | The system SHALL provide `Reactor::transact()` that sends pre-formatted tx steps to the server, applies them optimistically to the local store, and returns the server-assigned tx-id via a oneshot channel. | `@instantdb/core` `Reactor.transact` | Integration tests |
| FR-093 | The system SHALL provide `Reactor::transact_chunks()` that transforms high-level `TransactionChunk`s via instaml before sending, applying optimistic local updates immediately. | `@instantdb/core` `Reactor.pushTx` | Integration tests |
| FR-094 | The system SHALL track pending mutations (applied optimistically but not yet server-confirmed) and replay them on reconnect, removing them only upon `transact-ok` confirmation. | `@instantdb/core` optimistic updates | Integration tests |
| FR-095 | The system SHALL rebuild the local store from server triples, then layer pending mutations on top, when processing `add-query-ok` or `refresh` messages. | `@instantdb/core` store rebuild | Integration tests |
| FR-096 | The system SHALL provide `Reactor::join_room()` and `Reactor::leave_room()` for room presence management, returning a `watch::Receiver` for presence updates. | `@instantdb/core` Reactor rooms | Integration tests |
| FR-097 | The system SHALL provide `Reactor::subscribe_topic()` for subscribing to topic messages within a room, returning an `mpsc::UnboundedReceiver<Value>`. | `@instantdb/core` Reactor topics | Integration tests |
| FR-098 | The system SHALL provide `Reactor::set_presence()` and `Reactor::broadcast()` for publishing presence data and topic messages. | `@instantdb/core` Reactor rooms | Integration tests |
| FR-099 | The system SHALL provide `Reactor::session_id()`, `Reactor::user()`, `Reactor::subscribe_auth()`, `Reactor::subscribe_connection_status()`, and `Reactor::connection_status()` for monitoring connection state. | `@instantdb/core` Reactor state | Integration tests |
| FR-100 | The system SHALL provide a `ConnectionStatus` enum with variants Connecting, Connected, Closed, and Errored. | `@instantdb/core` connection lifecycle | N/A (structural) |
| FR-101 | The system SHALL provide `Reactor::get_local_id()` that returns a stable, device-local UUID for a given name, creating one on first request. | `@instantdb/core` local ID | Integration tests |
| FR-102 | The system SHALL provide `Reactor::subscribe_mutation_errors()` for receiving notifications about server-rejected mutations. | `@instantdb/core` mutation error handling | Integration tests |
| FR-103 | The system SHALL provide `Reactor::start_write_stream()`, `Reactor::append_stream()`, and `Reactor::subscribe_stream()` for chunked data streaming through the server. | `@instantdb/core` streams | Integration tests |

#### 4.2.5 async_api -- Async Client API

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-104 | The system SHALL provide `InstantAsync` as the primary async client, wrapping a `Reactor`, with public fields `auth` (Auth handle) and `streams` (Streams handle). | `@instantdb/core` `db` object | Integration tests |
| FR-105 | The system SHALL provide `InstantAsync::new()` that creates a reactor, starts the connection, and returns the client. | `@instantdb/core` `init()` | Integration tests |
| FR-106 | The system SHALL provide `InstantAsync::query()` for one-shot queries that subscribe, wait for the first result, unsubscribe, and return the data. | `@instantdb/core` `db.queryOnce` | Integration tests |
| FR-107 | The system SHALL provide `InstantAsync::subscribe()` that returns a `QueryStream` implementing `futures::Stream<Item = Value>`, yielding processed query results as the data changes. | `@instantdb/core` `db.useQuery` | Integration tests |
| FR-108 | The system SHALL provide `InstantAsync::transact()` and `transact_chunks()` for executing mutations. | `@instantdb/core` `db.transact` | Integration tests |
| FR-109 | The system SHALL provide `InstantAsync::join_room()`, `leave_room()`, `subscribe_topic()`, `publish_presence()`, and `publish_topic()` for room interactions. | `@instantdb/core` `db.room()` | Integration tests |
| FR-110 | The system SHALL provide `QueryStream`, `PresenceStream`, and `TopicStream` types that implement `futures::Stream` for async iteration over results. | `@instantdb/core` subscriptions | Integration tests |
| FR-111 | The system SHALL provide `InfiniteQueryStream` for paginated queries with `next_page()`, `load_next_page()`, `can_load_next_page()`, and `effective_limit()` methods. | `@instantdb/core` `db.useInfiniteQuery` | Integration tests |
| FR-112 | The system SHALL provide `InstantAsync::subscribe_auth()`, `subscribe_connection_status()`, `connection_status()`, `get_local_id()`, `get_presence()`, `session_id()`, `user()`, and `close()` for state management. | `@instantdb/core` `db` object | Integration tests |

#### 4.2.6 sync_api -- Synchronous Client API

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-113 | The system SHALL provide `InstantSync` as a thread-safe synchronous client wrapping a `Reactor` on a background tokio task. | Internal Rust requirement | Integration tests |
| FR-114 | The system SHALL provide `InstantSync::new()` that requires an existing tokio runtime handle and spawns the reactor on it. | Internal Rust requirement | Integration tests |
| FR-115 | The system SHALL provide `InstantSync::query()` returning a `QueryResult` (data + error), `transact()`, and `transact_chunks()` as blocking methods. | `@instantdb/core` synchronous usage | Integration tests |
| FR-116 | The system SHALL provide `InstantSync::subscribe()` returning a `(watch::Receiver, Subscription)` pair, where dropping the `Subscription` automatically unsubscribes. | Internal Rust requirement | Integration tests |
| FR-117 | The system SHALL provide `InstantSync::publish_presence()`, `publish_topic()`, and `close()` as blocking methods. | Internal Rust requirement | Integration tests |

#### 4.2.7 auth -- Client-Side Authentication

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-118 | The system SHALL provide an `Auth` struct with `new()` and `with_api_uri()` constructors for the given app. | `@instantdb/core` `db.auth` | Integration tests |
| FR-119 | The system SHALL provide `Auth::send_magic_code()` that sends a magic code to an email address via the runtime API. | `@instantdb/core` `db.auth.sendMagicCode` | Integration tests |
| FR-120 | The system SHALL provide `Auth::sign_in_with_magic_code()` that verifies a magic code and returns an `AuthResult` containing a `User` (id, email, refresh_token) and a `created` flag. | `@instantdb/core` `db.auth.signInWithMagicCode` | Integration tests |
| FR-121 | The system SHALL provide `Auth::sign_in_with_token()` that authenticates using a refresh token. | `@instantdb/core` `db.auth.signInWithToken` | Integration tests |
| FR-122 | The system SHALL provide `Auth::sign_in_as_guest()` that creates an anonymous guest user. | `@instantdb/core` `db.auth.signInAsGuest` | Integration tests |

#### 4.2.8 storage -- Client-Side File Storage

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-123 | The system SHALL provide a `Storage` struct with `new()` and `with_api_uri()` constructors, accepting an optional refresh token for authenticated uploads. | `@instantdb/core` `db.storage` | Integration tests |
| FR-124 | The system SHALL provide `UploadOpts` (content_type, content_disposition) and `UploadResult` (file_id, download_url, path) types for file upload operations. | `@instantdb/core` `db.storage.upload` | Integration tests |

#### 4.2.9 streams -- Streaming Data API

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-125 | The system SHALL provide `Streams` with `create_write_stream()` and `create_read_stream()` methods for chunked data transfer through the server. | `@instantdb/core` `db.streams` | Integration tests |
| FR-126 | The system SHALL provide `WriteStream` with `write()` for appending chunks and `close()` for signaling completion, auto-tracking the byte offset. | `@instantdb/core` `db.streams` | Integration tests |

#### 4.2.10 rooms -- Room Abstraction

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-127 | The system SHALL provide a `Room` handle with `subscribe_presence()`, `subscribe_topic()`, and `leave()` methods for interacting with a specific room. | `@instantdb/core` `db.room()` | Integration tests |
| FR-128 | The system SHALL provide `RoomConfig` (room_type + room_id) and `PeerPresence` (peer_id + data) types. | `@instantdb/core` room types | N/A (structural) |

#### 4.2.11 persistence -- Local Persistence

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-129 | The system SHALL provide a `PersistenceStore` trait with methods `get()`, `set()`, `remove()`, and `keys_with_prefix()` for persisting reactor state across restarts. | `@instantdb/core` persistence | N/A (trait) |
| FR-130 | The system SHALL provide an `InMemoryStore` implementation of `PersistenceStore` that keeps data in memory (no persistence across restarts). | `@instantdb/core` default persistence | N/A (structural) |

---

### 4.3 instant-admin

#### 4.3.1 client -- Admin Client Core

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-131 | The system SHALL provide `AdminClient` with `new()` and `with_api_uri()` constructors, holding app_id, admin_token, and an HTTP client. | `@instantdb/admin` | Integration tests |
| FR-132 | The system SHALL provide authenticated `post()` and `get()` internal methods that set `app-id` header and Bearer auth, parse JSON responses, and return `AdminError::Api` for HTTP 400+ responses. | `@instantdb/admin` HTTP transport | Integration tests |

#### 4.3.2 error -- Admin Error Types

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-133 | The system SHALL provide an `AdminError` enum with variants Http, Api (status + message), Json, MissingField, and Other, plus a `Result<T>` type alias. | `@instantdb/admin` error handling | N/A (structural) |

#### 4.3.3 query -- Admin Query

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-134 | The system SHALL provide `AdminClient::query()` that executes an InstaQL query via POST to `/admin/query`. | `@instantdb/admin` `admin.query` | Integration tests |
| FR-135 | The system SHALL provide `AdminClient::query_as()` that executes a query with impersonation, setting the appropriate `as-email`, `as-token`, or `as-guest` header. | `@instantdb/admin` `admin.asUser().query` | Integration tests |
| FR-136 | The system SHALL provide an `Impersonate` enum with variants Email, Token, and Guest. | `@instantdb/admin` impersonation | Integration tests |

#### 4.3.4 transact -- Admin Transaction

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-137 | The system SHALL provide `AdminClient::transact()` that executes raw JSON transaction steps via POST to `/admin/transact`. | `@instantdb/admin` `admin.transact` | Integration tests |
| FR-138 | The system SHALL provide `AdminClient::transact_chunks()` that converts `TransactionChunk`s to JSON steps and executes them. | `@instantdb/admin` `admin.transact` | Integration tests |

#### 4.3.5 auth -- Admin Authentication

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-139 | The system SHALL provide `AdminClient::create_magic_code()` that generates a magic code for an email without sending it (for testing). | `@instantdb/admin` `admin.auth.createToken` | Integration tests |
| FR-140 | The system SHALL provide `AdminClient::send_magic_code()` that triggers email delivery of a magic code. | `@instantdb/admin` `admin.auth.sendMagicCode` | Integration tests |
| FR-141 | The system SHALL provide `AdminClient::verify_magic_code()` that verifies a code and returns a `VerifyResult` containing an `AppUser`. | `@instantdb/admin` `admin.auth.verifyMagicCode` | Integration tests |
| FR-142 | The system SHALL provide `AdminClient::create_token_by_email()` and `create_token_by_id()` for creating refresh tokens for users. | `@instantdb/admin` `admin.auth.createToken` | Integration tests |
| FR-143 | The system SHALL provide `AdminClient::get_user_by_email()` and `get_user_by_id()` for looking up users. | `@instantdb/admin` user lookup | Integration tests |
| FR-144 | The system SHALL provide `AdminClient::verify_token()` for validating refresh tokens. | `@instantdb/admin` token verification | Integration tests |

#### 4.3.6 schema_deploy -- Schema Management

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-145 | The system SHALL provide `AdminClient::pull_schema()` to retrieve the current schema from the app. | `@instantdb/admin` `npx instant-cli pull-schema` | Integration tests |
| FR-146 | The system SHALL provide `AdminClient::push_schema_plan()` to compute migration steps without applying them. | `@instantdb/admin` schema push plan | Integration tests |
| FR-147 | The system SHALL provide `AdminClient::push_schema_apply()` to apply schema changes in one step. | `@instantdb/admin` schema push apply | Integration tests |
| FR-148 | The system SHALL provide `AdminClient::apply_schema_steps()` to apply pre-planned migration steps. | `@instantdb/admin` schema step apply | Integration tests |
| FR-149 | The system SHALL provide `AdminClient::pull_perms()` and `push_perms()` for reading and writing permission rules. | `@instantdb/admin` perms management | Integration tests |

#### 4.3.7 storage -- Admin File Storage

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-150 | The system SHALL provide `AdminClient::upload_file()` that uploads a file via the admin API, following presigned URL flows if the server requires it. | `@instantdb/admin` `admin.storage.upload` | Integration tests |
| FR-151 | The system SHALL provide `AdminClient::delete_file()` and `delete_files()` for removing files by path. | `@instantdb/admin` `admin.storage.delete` | Integration tests |

#### 4.3.8 rooms -- Admin Rooms

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-152 | The system SHALL provide `AdminClient::get_presence()` to fetch the current presence state for a room. | `@instantdb/admin` room presence | Integration tests |

#### 4.3.9 subscribe -- Admin Live Queries

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-153 | The system SHALL provide `AdminClient::subscribe_query()` that opens an SSE connection and returns an `AdminSubscription` handle yielding live query results as they change. | `@instantdb/admin` `admin.subscribeQuery` | Integration tests |
| FR-154 | The system SHALL provide `AdminSubscription::next()` and `close()` for consuming and stopping the subscription. | `@instantdb/admin` subscription lifecycle | Integration tests |

#### 4.3.10 impersonate -- Impersonation Context

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-155 | The system SHALL provide `AdminClient::as_user()` that returns an `ImpersonatedClient` where all queries and transactions execute under the specified user's permission context. | `@instantdb/admin` `admin.asUser` | Integration tests |
| FR-156 | The system SHALL provide `AdminClient::get_user_from_request()` that extracts a user from HTTP request headers by parsing the `__instant_auth` cookie. | `@instantdb/admin` server-side auth | Integration tests |

#### 4.3.11 debug -- Debug Operations

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-157 | The system SHALL provide `AdminClient::debug_query()` that runs a query with permission checks and returns both the result and per-record check details. | `@instantdb/admin` debug query | Integration tests |
| FR-158 | The system SHALL provide `AdminClient::debug_transact()` that dry-runs a transaction with permission checks without committing. | `@instantdb/admin` debug transact | Integration tests |

#### 4.3.12 ephemeral -- Ephemeral App Creation

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-159 | The system SHALL provide `create_ephemeral_app()` that creates a short-lived InstantDB app (14-day TTL) with no authentication required, returning an `EphemeralApp` (id, admin_token, title). | `@instantdb/admin` ephemeral apps | Integration tests |
| FR-160 | The system SHALL provide `create_ephemeral_client()` that creates an ephemeral app and returns a pre-configured `AdminClient`. | `@instantdb/admin` ephemeral apps | Integration tests |
| FR-161 | The system SHALL provide `_with_uri` variants of both functions for custom API endpoints. | Internal requirement | N/A |

---

### 4.4 instant-schema

#### 4.4.1 Derive Macros

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-162 | The system SHALL provide `#[derive(InstantEntity)]` that generates `InstantEntity` trait implementations from a struct, mapping fields to `AttrDef`s: String->attr_string, f64/f32/i64/i32/u64/u32/usize/isize->attr_number, bool->attr_boolean, Option<T>->optional, serde_json::Value->attr_json. | `@instantdb/core` schema macros | Schema derive tests |
| FR-163 | The system SHALL support `#[instant(name = "collection_name")]` on the struct to override the default collection name (lowercased struct name + "s"). | `@instantdb/core` schema naming | Schema derive tests |
| FR-164 | The system SHALL support field attributes `#[instant(indexed)]`, `#[instant(unique)]`, `#[instant(optional)]`, and combinations thereof. | `@instantdb/core` schema constraints | Schema derive tests |
| FR-165 | The system SHALL provide `#[derive(InstantLinks)]` that generates `InstantLinks` trait implementations from an enum, using `#[instant(forward(...), reverse(...))]` attributes to define bidirectional link relationships. | `@instantdb/core` schema links | Schema derive tests |
| FR-166 | The system SHALL support `#[instant(on_delete = "cascade")]` on link variants for cascade delete semantics. | `@instantdb/core` cascade delete | Schema derive tests |
| FR-167 | The system SHALL provide `instant_schema!` macro that assembles entity types and link types into an `InstantSchema` trait implementation. | `@instantdb/core` schema assembly | Schema derive tests |

---

### 4.5 instant-test

#### 4.5.1 pool -- Ephemeral Database Pool

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-168 | The system SHALL provide `DbPool` that manages a pool of ephemeral InstantDB apps persisted to `.instant-test-pool.json`, with `init()` creating new apps to reach the desired pool size. | Internal test infra | Pool tests |
| FR-169 | The system SHALL provide `DbPool::checkout()` that returns an `EphemeralDb` (app_id, admin_token, admin_client), optionally deploying a schema on checkout. | Internal test infra | Pool tests |
| FR-170 | The system SHALL provide `DbPool::checkin()` that returns a database to the pool for reuse. | Internal test infra | Pool tests |

#### 4.5.2 assertions -- Test Assertion Helpers

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-171 | The system SHALL provide `assert_query_contains()` that queries the admin API and asserts a key contains exactly N items. | Internal test infra | N/A (helper) |
| FR-172 | The system SHALL provide `assert_query_at_least()` that asserts a key contains at least N items. | Internal test infra | N/A (helper) |
| FR-173 | The system SHALL provide `wait_for()` that polls a query with a predicate and timeout. | Internal test infra | N/A (helper) |

#### 4.5.3 ts_interop -- TypeScript Cross-Language Harness

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-174 | The system SHALL provide `TsClient` that spawns a Node.js subprocess running a TS harness wrapping `@instantdb/core`, communicating via JSON-lines over stdin/stdout. | Parity verification | TS interop tests |
| FR-175 | The system SHALL provide `TsResponse` (ok, data, error) for parsing harness responses. | Parity verification | TS interop tests |

---

### 4.6 instant-test-macros

| ID       | Requirement | Upstream | Test |
|----------|-------------|----------|------|
| FR-176 | The system SHALL provide `#[instant_test]` attribute macro that wraps an async test function with pool initialization, optional schema deployment, database checkout, test body execution, and pool checkin. | Internal test infra | Macro expansion tests |
| FR-177 | The system SHALL support `#[instant_test(schema = path)]` syntax for specifying a schema module to deploy before the test. | Internal test infra | Macro expansion tests |

---

## 5. Non-Functional Requirements

### 5.1 Performance

| ID       | Requirement |
|----------|-------------|
| NFR-001 | The triple store indexes (EAV, AEV, VAE) SHALL use HashMap-based nested structures for O(1) average-case lookups per index level. |
| NFR-002 | The `AttrsStore` SHALL use lazy-computed caches that are built on first access and invalidated only when the underlying data changes, avoiding redundant index rebuilds. |
| NFR-003 | The `Value` type SHALL support hashing and equality with O(1) type-tag comparison for cross-type rejection, enabling efficient use as HashMap keys. |
| NFR-004 | The reactor SHALL apply optimistic updates immediately to the local store without waiting for server confirmation, providing sub-millisecond perceived latency for mutations. |
| NFR-005 | Query re-evaluation SHALL occur only when the underlying store data changes, not on every WebSocket message. |

### 5.2 Platform Support

| ID       | Requirement |
|----------|-------------|
| NFR-006 | The system SHALL compile on stable Rust (edition 2021) for all tier-1 targets (x86_64, aarch64 Linux/macOS/Windows). |
| NFR-007 | The `instant-core` crate SHALL have no network I/O dependencies and SHALL be usable in no-network environments. |
| NFR-008 | The `instant-client` crate SHALL use tokio as its async runtime. |
| NFR-009 | The system SHALL use `getrandom` for cryptographic randomness in UUID generation, supporting all platforms where `getrandom` is available. |

### 5.3 Error Handling

| ID       | Requirement |
|----------|-------------|
| NFR-010 | All public API methods in `instant-admin` and `instant-client` SHALL return `Result<T>` with descriptive error types (never panic on recoverable errors). |
| NFR-011 | The reactor SHALL reconnect automatically with exponential backoff (500ms to 30s) when the WebSocket connection is lost. |
| NFR-012 | Server-reported errors SHALL be propagated as `ClientError::ServerError` or `AdminError::Api` with the original error message preserved. |
| NFR-013 | Transaction validation errors SHALL include the specific entity type, attribute, or link label that failed validation. |

### 5.4 Compatibility

| ID       | Requirement |
|----------|-------------|
| NFR-014 | The system SHALL produce the same InstaQL query results as the upstream JS SDK for identical store contents and query inputs. |
| NFR-015 | The system SHALL produce the same low-level tx steps from `instaml::transform()` as the upstream JS SDK for identical transaction chunks and attr catalogs. |
| NFR-016 | The system SHALL use the same WebSocket wire protocol as the upstream JS SDK, enabling the Rust client to communicate with unmodified InstantDB servers. |
| NFR-017 | The `instant-test` crate SHALL provide a TypeScript cross-language harness for round-trip testing of Rust/JS parity. |

### 5.5 Testability

| ID       | Requirement |
|----------|-------------|
| NFR-018 | Every module SHALL have unit tests that can run without network access (using in-memory stores and mocked data). |
| NFR-019 | Integration tests SHALL use ephemeral InstantDB apps (14-day TTL) managed by the `DbPool` to avoid test pollution. |
| NFR-020 | The `val!` macro and `reset_seed()` / `reset_wildcard_seed()` functions SHALL be available for deterministic test setup. |

### 5.6 Security

| ID       | Requirement |
|----------|-------------|
| NFR-021 | Admin tokens and refresh tokens SHALL be transmitted only over TLS (HTTPS for REST, WSS for WebSocket). |
| NFR-022 | The permission rules engine SHALL default to denying operations when no rule is defined for an entity or operation type. |
| NFR-023 | UUID v4 generation SHALL use a cryptographic random source (`getrandom`), not a pseudorandom number generator. |

---

## 6. Traceability Matrix

| Crate | Upstream JS Module | FR Range |
|-------|-------------------|----------|
| instant-core::value | JSON value handling | FR-001 -- FR-009 |
| instant-core::schema | `@instantdb/core` schema | FR-010 -- FR-014 |
| instant-core::attrs | `@instantdb/core` attrs.ts | FR-015 -- FR-018 |
| instant-core::triple | `@instantdb/core` triple | FR-019 |
| instant-core::store | `@instantdb/core` store.ts | FR-020 -- FR-031 |
| instant-core::datalog | `@instantdb/core` datalog.ts | FR-032 -- FR-037 |
| instant-core::instatx | `@instantdb/core` instatx.ts | FR-038 -- FR-043 |
| instant-core::instaml | `@instantdb/core` instaml.ts | FR-044 -- FR-047 |
| instant-core::instaql | `@instantdb/core` instaql.ts | FR-048 -- FR-054 |
| instant-core::query_validation | `@instantdb/core` query validation | FR-055 -- FR-056 |
| instant-core::tx_validation | `@instantdb/core` tx validation | FR-057 -- FR-058 |
| instant-core::typed | `@instantdb/core` typed layer | FR-059 -- FR-064 |
| instant-core::rules | `@instantdb/core` rules/perms | FR-065 -- FR-070 |
| instant-core::utils | `@instantdb/core` utilities | FR-071 -- FR-077 |
| instant-client::error | error types | FR-078 |
| instant-client::protocol | WebSocket protocol | FR-079 -- FR-081 |
| instant-client::connection | connection management | FR-082 -- FR-086 |
| instant-client::reactor | `@instantdb/core` Reactor | FR-087 -- FR-103 |
| instant-client::async_api | `@instantdb/core` db object | FR-104 -- FR-112 |
| instant-client::sync_api | synchronous wrapper | FR-113 -- FR-117 |
| instant-client::auth | `@instantdb/core` db.auth | FR-118 -- FR-122 |
| instant-client::storage | `@instantdb/core` db.storage | FR-123 -- FR-124 |
| instant-client::streams | `@instantdb/core` db.streams | FR-125 -- FR-126 |
| instant-client::rooms | `@instantdb/core` db.room | FR-127 -- FR-128 |
| instant-client::persistence | offline persistence | FR-129 -- FR-130 |
| instant-admin::client | `@instantdb/admin` client | FR-131 -- FR-132 |
| instant-admin::error | error types | FR-133 |
| instant-admin::query | `@instantdb/admin` query | FR-134 -- FR-136 |
| instant-admin::transact | `@instantdb/admin` transact | FR-137 -- FR-138 |
| instant-admin::auth | `@instantdb/admin` auth | FR-139 -- FR-144 |
| instant-admin::schema_deploy | `@instantdb/admin` schema | FR-145 -- FR-149 |
| instant-admin::storage | `@instantdb/admin` storage | FR-150 -- FR-151 |
| instant-admin::rooms | `@instantdb/admin` rooms | FR-152 |
| instant-admin::subscribe | `@instantdb/admin` subscribe | FR-153 -- FR-154 |
| instant-admin::impersonate | `@instantdb/admin` asUser | FR-155 -- FR-156 |
| instant-admin::debug | `@instantdb/admin` debug | FR-157 -- FR-158 |
| instant-admin::ephemeral | ephemeral apps | FR-159 -- FR-161 |
| instant-schema | derive macros | FR-162 -- FR-167 |
| instant-test | test utilities | FR-168 -- FR-175 |
| instant-test-macros | test proc macro | FR-176 -- FR-177 |
