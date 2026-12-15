# Capability Matrix: InstantDB JS SDK → Rust Port

**Generated:** 2026-03-24
**Corrected against the code:** 2026-12-15 (each changed row names the file to read; the counts at the end are recounted from the rows)
**Upstream:** `@instantdb/core` + `@instantdb/admin` (reference/client/packages/)
**Port:** crates/instant-client + crates/instant-admin + crates/instant-core

Legend: ✅ Complete | ⚠️ Partial | ❌ Missing | 🔷 Left out on purpose (see "Deliberate differences from a phone client") | 🚫 N/A (platform-specific)

---

## 1. Query Engine (instant-core)

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| Datalog pattern matching | core/src/datalog.ts | ✅ | instant-core/src/datalog.rs | — |
| Triple store (EAV/AEV/VAE indexes) | core/src/store.ts | ✅ | instant-core/src/store.rs | — |
| InstaQL query compiler | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| InstaML mutation transform | core/src/instaml.ts | ✅ | instant-core/src/instaml.rs | — |
| Transaction builder (tx) | core/src/instatx.ts | ✅ | instant-core/src/instatx.rs | — |
| Lookup references | core/src/instatx.ts | ✅ | instant-core/src/instatx.rs | — |
| Schema definition (entities, links) | core/src/schemaTypes.ts | ✅ | instant-core/src/schema.rs | — |
| Schema validation (query) | core/src/queryValidation.ts | ✅ | instant-core/src/query_validation.rs | The module; the client does not call it (section 3) |
| Schema validation (tx) | core/src/txValidation.ts | ✅ | instant-core/src/tx_validation.rs | The module; the client does not call it (section 4) |
| Attribute catalog (AttrsStore) | core/src/instaql.ts | ✅ | instant-core/src/attrs.rs | — |
| Store JSON serialization (toJSON/fromJSON) | core/src/store.ts | ✅ | instant-core/src/store.rs | — |
| Ordering with nulls | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Default order by creation time | core/src/instaql.ts eidWhere | ✅ | instant-core/src/instaql.rs eid_where | Rows with no named order, or ordered by `serverCreatedAt`, sort by creation time; a row written locally sorts last until the server answers (store.rs next_created_at) |
| String ordering as JS orders | core/src/instaql.ts | ⚠️ | instant-core/src/instaql.rs | Strings sort by bytes, not by JS collation (`arbitrary_ordering_with_strings` is ignored) |
| Pagination (limit, first, last) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Pagination (offset) | core/src/instaql.ts | ⚠️ | instant-core/src/instaql.rs | Skips `offset` rows on the client and does not wait for the server's page info (two upstream tests are ignored in tests/instaql_test.rs) |
| Cursor pagination (before/after) | core/src/instaql.ts | ⚠️ | instant-core/src/instaql.rs | The engine filters by cursors when it is given page info; offset+cursor differs from JS. Through the client a cursor query returns no rows (section 3) |
| Page info (start-cursor/end-cursor) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Field projection ($fields) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Aggregates | core/src/instaql.ts | ❌ | — | The engine returns no aggregate |
| Cardinality inference | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Permission rules (CEL evaluator) | core/src/rulesTypes.ts | ✅ | instant-core/src/rules/ | — |
| Date object handling | core/src/utils/date.ts | ✅ | instant-core/src/utils/dates.rs | — |
| Object utilities | core/src/utils/object.ts | ✅ | instant-core/src/utils/object.rs | — |
| Local store transact | core/src/store.ts transact() | ✅ | instant-core/src/store.rs transact(), transact_in_place() | — |
| Create-only and update-only modes | core/src/instaml.ts | ⚠️ | instant-core/src/instaml.rs | Implemented; the client passes no stores to the transform, so an update does not become update-only by itself as upstream's does |
| Deep merge triples | core/src/store.ts | ✅ | instant-core/src/store.rs | — |
| Cascade delete (forward/reverse) | core/src/store.ts | ✅ | instant-core/src/store.rs | — |

## 2. Client API — Connection & Lifecycle

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| WebSocket connection | core/src/Connection.ts WSConnection | ✅ | instant-client/src/connection.rs NativeTransport | — |
| SSE connection (fallback) | core/src/Connection.ts SSEConnection | 🚫 | — | Browser workaround; Rust uses WebSocket directly. Transport trait supports it if needed. |
| Init handshake (app-id, tokens) | Reactor.js _handleReceive init-ok | ✅ | reactor.rs handle_server_message InitOk | — |
| Reconnection with backoff | Reactor.js _startSocket | 🔷 | reactor.rs start() loop, connection.rs Backoff | Its own rules: 0.5 s doubling to 30 s, starting over after 5 s of a healthy session. Upstream waits 0, then 1 s more per attempt up to 10 s |
| Connection status subscription | Reactor.js subscribeConnectionStatus | ✅ | reactor.rs subscribe_connection_status(), async_api.rs subscribe_connection_status() | — |
| Graceful shutdown | Reactor.js shutdown() | ✅ | reactor.rs stop() | — |
| Query re-subscription on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs start() re-subscribe loop | — |
| Room rejoin on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs start() re-join loop | — |
| Network online/offline detection | WindowNetworkListener.js | 🔷 | — | None: it retries on its timer whatever the network's state. Upstream waits for the network and reconnects at once when it returns |
| Heartbeat/keep-alive | implicit in WebSocket | ✅ | connection.rs Ping/Pong handler, reactor.rs | Answers the server's pings; also pings every 5 s on its own timer and reconnects after 15 s with no frame (ClientOptions) |
| Liveness report and counters | — | ✅ | reactor.rs liveness(), Counters | Status, last frame, sockets opened, per-query refreshes, held writes; frames the client could not use are counted. Not in upstream |
| Replies routed by `client-event-id` | Reactor.js | ✅ | reactor.rs requests | — |
| A whole result in one frame | browser WebSocket (no limit) | ✅ | connection.rs connect_with_limit | Accepts a message of up to 256 MiB (ClientOptions::max_message_size). A larger one is counted, kept as the last error, and asked for again only after a growing wait |
| Array-batched frames | Reactor.js | ⚠️ | connection.rs | Parsed; the client declares core `v0.22.75`, which keeps the server from sending them |
| `app-status-changed` | Reactor.js | ⚠️ | reactor.rs | Parsed and ignored; writes are not refused locally for a read-only app |
| Refresh deltas (`refresh-delta`, this fork's server) | Reactor.js, store.ts | 🔷 | — | Not asked for and not applied. A computation without a whole result is counted and the query is asked for again (at most 5 times, with backoff) |

## 3. Client API — Queries

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| subscribeQuery (real-time) | InstantCoreDatabase.subscribeQuery | ✅ | InstantAsync::subscribe → QueryStream | — |
| queryOnce (one-shot) | InstantCoreDatabase.queryOnce | ✅ | InstantAsync::query | — |
| subscribeInfiniteQuery (pagination) | InstantCoreDatabase.subscribeInfiniteQuery | ❌ | async_api.rs InfiniteQueryStream | A first page only: `load_next_page` adds one to a counter and `can_load_next_page` always answers true (ignored test in tests/paging.rs) |
| Cursor queries (`after`/`before`) through the client | Reactor.js | ❌ | reactor.rs | The server's page info is not kept, so the query resolves to no rows (ignored test in reactor.rs) |
| Query validation before sending | Reactor.js | ⚠️ | instant-core/src/query_validation.rs | The validator exists and is tested; the client does not call it |
| One store per query, reference-counted subscriptions | Reactor.js querySubs | ✅ | reactor.rs QuerySub | A result for one query never touches another's rows |
| An unchanged result wakes nobody | Reactor.js | ✅ | reactor.rs publish() | — |
| _syncTableExperimental | Reactor.js subscribeTable | ⚠️ | protocol.rs StartSync/RemoveSync/ResyncTable messages | Protocol messages exist but no high-level API wired |
| Callback-based subscribe (sync) | — | ✅ | InstantSync::subscribe(q, cb) | — |

## 4. Client API — Transactions

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| transact (raw tx steps) | InstantCoreDatabase.transact | ✅ | InstantAsync::transact | — |
| transact (high-level chunks) | InstantCoreDatabase.transact | ✅ | InstantAsync::transact_chunks | — |
| Optimistic local updates | Reactor.js _applyOptimisticUpdates | ✅ | reactor.rs recompute_queries() | One working copy of a query's store per recompute however many writes are pending; none when nothing is pending |
| Pending mutation queue | Reactor.js pendingMutations (IndexedDB) | ⚠️ | reactor.rs pending_mutations Vec<PendingMutation> | In memory only; re-sent on reconnect while still held (see the timeout row and section 9) |
| Mutation rewriting (attr ID mapping) | Reactor.js _rewriteMutations | ✅ | reactor.rs rewrite_pending_mutations() | Remaps attr IDs, removes add-attr for existing attrs |
| Mutation timeout (per inflight) | Reactor.js _sendMutation | ⚠️ | reactor.rs transact() tokio::time::timeout(30s) | A fixed 30 s whether connected or not, then the write is dropped. Upstream times out only a write sent while online (6 s per in-flight write) and keeps one made offline |
| Mutation error subscription | Reactor.js __subscribeMutationErrors | ✅ | reactor.rs subscribe_mutation_errors() → MutationError | — |
| Mutation cleanup (by processedTxId) | Reactor.js _cleanupPendingMutationsQueries | ✅ | reactor.rs cleanup_confirmed_mutations() | Retains only unconfirmed or above min processedTxId |
| Mutation cleanup (30 s after confirmation) | Reactor.js _cleanupPendingMutationsTimeout | ✅ | reactor.rs cleanup_confirmed_mutations() | Upstream's numbers: from 200 held writes, one confirmed over 30 s ago is dropped (ClientOptions) |
| Transaction validation before sending | Reactor.js | ⚠️ | instant-core/src/tx_validation.rs | The validator exists; the client does not call it |
| Transaction result status | transact → {status: 'synced'|'enqueued'} | ⚠️ | transact → Option<i64> (tx_id only) | No synced/enqueued status enum |
| getLocalId (device-persistent) | Reactor.js getLocalId | 🔷 | reactor.rs get_local_id(), async_api.rs get_local_id() | Lasts for the process only: nothing is kept on disk |

## 5. Client API — Authentication

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| sendMagicCode | Auth.sendMagicCode | ✅ | auth.rs Auth::send_magic_code() | — |
| signInWithMagicCode | Auth.signInWithMagicCode | ✅ | auth.rs Auth::sign_in_with_magic_code() | — |
| signInWithToken (refresh token) | Auth.signInWithToken | ✅ | auth.rs Auth::sign_in_with_token() | — |
| signInAsGuest | Auth.signInAsGuest | ✅ | auth.rs Auth::sign_in_as_guest() | — |
| signOut | Auth.signOut | ✅ | auth.rs Auth::sign_out() | Token invalidation included |
| subscribeAuth (auth state changes) | Reactor.js subscribeAuth | ✅ | reactor.rs subscribe_auth(), async_api.rs subscribe_auth() | — |
| getAuth (one-shot) | Reactor.js getAuth | ✅ | async_api.rs user() / reactor.rs user() | — |
| OAuth: createAuthorizationURL | Auth.createAuthorizationURL | ✅ | auth.rs Auth::create_authorization_url() | — |
| OAuth: signInWithIdToken | Auth.signInWithIdToken | ✅ | auth.rs Auth::sign_in_with_id_token() | — |
| OAuth: exchangeOAuthCode | Auth.exchangeOAuthCode | ✅ | auth.rs Auth::exchange_oauth_code() | — |
| OAuth: issuerURI | Auth.issuerURI | ✅ | auth.rs Auth::issuer_uri() | — |
| Token invalidation on signOut | Auth.signOut({invalidateToken}) | ✅ | auth.rs Auth::sign_out() sends refresh-token to server | — |
| Auth state persistence | Reactor.js currentUser (IndexedDB) | 🔷 | — | The signed-in user is held in memory only |
| Extra fields at sign-in | authAPI.ts | ⚠️ | auth.rs | Magic code, OAuth and ID token; not guest sign-in |

## 6. Client API — Rooms & Presence

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| joinRoom | InstantCoreDatabase.joinRoom | ✅ | InstantAsync::join_room | — |
| leaveRoom | RoomHandle.leaveRoom | ✅ | InstantAsync::leave_room | — |
| subscribePresence | RoomHandle.subscribePresence | ✅ | InstantAsync::join_room → PresenceStream | — |
| publishPresence (set own presence) | RoomHandle.publishPresence | ✅ | async_api.rs publish_presence(), sync_api.rs publish_presence() | — |
| getPresence (snapshot) | RoomHandle.getPresence | ✅ | async_api.rs get_presence(), reactor.rs get_presence() | — |
| subscribeTopic | RoomHandle.subscribeTopic | ✅ | InstantAsync::subscribe_topic | — |
| publishTopic (broadcast) | RoomHandle.publishTopic | ✅ | async_api.rs publish_topic(), sync_api.rs publish_topic() | — |
| PatchPresence (incremental edits) | Reactor.js _patchPresencePeers | ✅ | reactor.rs PatchPresence handler applies incremental edits | — |
| join-room-ok/error handling | Reactor.js _handleReceive | ✅ | reactor.rs handles JoinRoomOk, JoinRoomError, LeaveRoomOk, SetPresenceOk | — |
| Room peer filtering (opts) | PresenceOpts {peers, keys} | ⚠️ | — | Presence returned in full, no client-side key/peer filter |
| Typing indicator | react-common useTypingIndicator | 🚫 | — | Framework-specific React hook |

## 7. Client API — Storage

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| uploadFile | Storage.uploadFile | ✅ | storage.rs Storage::upload_file() | Presigned URL two-step upload |
| delete file | Storage.delete | ✅ | storage.rs Storage::delete() | — |
| getDownloadUrl (deprecated) | Storage.getDownloadUrl | ⚠️ | storage.rs UploadResult::download_url | Available via upload result, no standalone method |
| $files entity queries | via subscribeQuery | ✅ | Queryable via normal subscribeQuery if schema has $files | — |

## 8. Client API — Streams

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| createWriteStream | Streams.createWriteStream | ✅ | streams.rs Streams::create_write_stream() → WriteStream | — |
| createReadStream | Streams.createReadStream | ✅ | streams.rs Streams::create_read_stream() → StreamEvent | — |
| start-stream protocol msg | Reactor.js op: 'start-stream' | ✅ | protocol.rs ClientMessage::StartStream | — |
| append-stream protocol msg | Reactor.js op: 'append-stream' | ✅ | protocol.rs ClientMessage::AppendStream | — |
| subscribe-stream protocol msg | Reactor.js op: 'subscribe-stream' | ✅ | protocol.rs ClientMessage::SubscribeStream | — |
| Stream reconnection | Stream.ts onConnectionStatusChange | ✅ | reactor.rs start() re-subscribes active read streams on reconnect | — |

## 9. Client API — Offline / Persistence

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| Persistence layer (KV store) | Reactor.js this.kv | 🔷 | persistence.rs | A key-value trait with a memory and a file back end; nothing calls it |
| Pending mutations survive restart | Reactor.js kvFromStorage/kvToStorage | 🔷 | — | Pending writes are in memory only and are not replayed after a restart |
| Multi-tab mutation merge | Reactor.js _onMergeKv | 🚫 | — | N/A for CLI/server (relevant for WASM) |
| Query cache persistence | Reactor.js querySubs in kv | 🔷 | — | Each query's store is in memory only |
| Offline mutation queueing | Reactor.js pushTx (when offline) | ⚠️ | reactor.rs pending_mutations | A write made while disconnected is sent if the connection returns within 30 s; after that it is dropped and the caller gets a timeout. Upstream keeps it and answers `enqueued` (ignored test in reactor.rs) |
| Re-flush mutations on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs run_session re-sends unconfirmed writes | Each with the `client-event-id` it was first sent with |

## 10. Admin API

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| query | admin query() | ✅ | AdminClient::query | — |
| query with impersonation | admin asUser().query() | ✅ | AdminClient::query_as | — |
| transact (raw steps) | admin transact() | ✅ | AdminClient::transact | — |
| transact (chunks) | admin transact() | ✅ | AdminClient::transact_chunks | — |
| subscribeQuery (SSE live query) | admin subscribeQuery() | ⚠️ | subscribe.rs AdminClient::subscribe_query() → AdminSubscription | Reads only lines that start with `data: ` (a space after the colon); the event-stream format also allows none |
| debugQuery | admin debugQuery() | ✅ | debug.rs AdminClient::debug_query() | — |
| debugTransact | admin debugTransact() | ✅ | debug.rs AdminClient::debug_transact() | — |
| asUser (impersonation context) | admin asUser() | ✅ | impersonate.rs AdminClient::as_user() → ImpersonatedClient | Chainable context with query/debug methods |
| Auth: generateMagicCode | admin auth.generateMagicCode | ✅ | AdminClient::create_magic_code | — |
| Auth: sendMagicCode | admin auth.sendMagicCode | ✅ | AdminClient::send_magic_code | — |
| Auth: checkMagicCode | admin auth.checkMagicCode | ✅ | AdminClient::verify_magic_code | — |
| Auth: createToken | admin auth.createToken | ✅ | AdminClient::create_token_by_email/id | — |
| Auth: verifyToken | admin auth.verifyToken | ✅ | AdminClient::verify_token | — |
| Auth: getUser | admin auth.getUser | ✅ | AdminClient::get_user_by_email/id/token | — |
| Auth: deleteUser | admin auth.deleteUser | ✅ | AdminClient::delete_user_by_email/id/token | — |
| Auth: signOut | admin auth.signOut | ✅ | AdminClient::sign_out_by_email/id/token | — |
| Auth: getUserFromRequest | admin auth.getUserFromRequest | ✅ | impersonate.rs AdminClient::get_user_from_request() | Extracts __instant_auth cookie |
| Schema: pull | admin pull schema | ✅ | AdminClient::pull_schema | — |
| Schema: push (plan) | admin push schema plan | ✅ | AdminClient::push_schema_plan | — |
| Schema: push (apply) | admin push schema apply | ✅ | AdminClient::push_schema_apply | — |
| Schema: deploy (one-step) | admin deploy | ✅ | AdminClient::deploy_schema | — |
| Perms: pull | admin pull perms | ✅ | AdminClient::pull_perms | — |
| Perms: push | admin push perms | ✅ | AdminClient::push_perms | — |
| Storage: uploadFile | admin storage.uploadFile | ✅ | storage.rs AdminClient::upload_file() | — |
| Storage: delete | admin storage.delete | ✅ | storage.rs AdminClient::delete_file() | — |
| Storage: deleteMany | admin storage.deleteMany | ✅ | storage.rs AdminClient::delete_files() | — |
| Streams: createWriteStream | admin streams.createWriteStream | ❌ | — | No admin streams API (client streams exist) |
| Streams: createReadStream | admin streams.createReadStream | ❌ | — | No admin streams API (client streams exist) |
| Rooms: getPresence | admin rooms.getPresence | ✅ | rooms.rs AdminClient::get_presence() | — |
| Ephemeral apps | — | ✅ | ephemeral.rs | — |

## 11. Protocol Messages

### Client → Server

| Message | Upstream op | Port Status | Port Location |
|---------|-----------|-------------|---------------|
| init | `init` | ✅ | ClientMessage::Init |
| add-query | `add-query` | ✅ | ClientMessage::AddQuery |
| remove-query | `remove-query` | ✅ | ClientMessage::RemoveQuery |
| transact | `transact` | ✅ | ClientMessage::Transact |
| join-room | `join-room` | ✅ | ClientMessage::JoinRoom |
| leave-room | `leave-room` | ✅ | ClientMessage::LeaveRoom |
| set-presence | `set-presence` | ✅ | ClientMessage::SetPresence |
| client-broadcast | `client-broadcast` | ✅ | ClientMessage::ClientBroadcast |
| start-stream | `start-stream` | ✅ | ClientMessage::StartStream |
| append-stream | `append-stream` | ✅ | ClientMessage::AppendStream |
| subscribe-stream | `subscribe-stream` | ✅ | ClientMessage::SubscribeStream |
| unsubscribe-stream | `unsubscribe-stream` | ✅ | ClientMessage::UnsubscribeStream |
| start-sync | `start-sync` | ✅ | ClientMessage::StartSync |
| remove-sync | `remove-sync` | ✅ | ClientMessage::RemoveSync |
| resync-table | `resync-table` | ✅ | ClientMessage::ResyncTable |

### Server → Client

| Message | Upstream op | Port Status | Port Location |
|---------|-----------|-------------|---------------|
| init-ok | `init-ok` | ✅ | ServerMessage::InitOk |
| refresh-ok | `refresh-ok` | ✅ | ServerMessage::RefreshOk |
| add-query-ok | `add-query-ok` | ✅ | ServerMessage::AddQueryOk |
| add-query-exists | `add-query-exists` | ✅ | ServerMessage::AddQueryExists |
| transact-ok | `transact-ok` | ✅ | ServerMessage::TransactOk |
| error | `error` | ✅ | ServerMessage::Error |
| join-room-ok | `join-room-ok` | ✅ | ServerMessage::JoinRoomOk |
| join-room-error | `join-room-error` | ✅ | ServerMessage::JoinRoomError |
| leave-room-ok | `leave-room-ok` | ✅ | ServerMessage::LeaveRoomOk |
| set-presence-ok | `set-presence-ok` | ✅ | ServerMessage::SetPresenceOk |
| refresh-presence | `refresh-presence` | ✅ | ServerMessage::RefreshPresence |
| patch-presence | `patch-presence` | ✅ | ServerMessage::PatchPresence |
| server-broadcast | `server-broadcast` | ✅ | ServerMessage::ServerBroadcast |
| start-stream-ok | `start-stream-ok` | ✅ | ServerMessage::StartStreamOk |
| append-failed | `append-failed` | ✅ | ServerMessage::AppendFailed |
| stream-flushed | `stream-flushed` | ✅ | ServerMessage::StreamFlushed |
| stream-append | `stream-append` | ✅ | ServerMessage::StreamAppend |
| start-sync-ok | `start-sync-ok` | ✅ | ServerMessage::StartSyncOk |
| sync-load-batch | `sync-load-batch` | ✅ | ServerMessage::SyncLoadBatch |
| sync-init-finish | `sync-init-finish` | ✅ | ServerMessage::SyncInitFinish |
| sync-update-triples | `sync-update-triples` | ✅ | ServerMessage::SyncUpdateTriples |

---

## Summary Counts (recounted from the rows above, 2026-12-15)

| Category | Total | ✅ | ⚠️ | ❌ | 🔷 | 🚫 |
|----------|-------|----|----|----|----|----|
| Query Engine | 28 | 23 | 4 | 1 | 0 | 0 |
| Connection & Lifecycle | 16 | 10 | 2 | 0 | 3 | 1 |
| Client Queries | 9 | 5 | 2 | 2 | 0 | 0 |
| Client Transactions | 12 | 7 | 4 | 0 | 1 | 0 |
| Client Auth | 14 | 12 | 1 | 0 | 1 | 0 |
| Client Rooms | 11 | 9 | 1 | 0 | 0 | 1 |
| Client Storage | 4 | 3 | 1 | 0 | 0 | 0 |
| Client Streams | 6 | 6 | 0 | 0 | 0 | 0 |
| Client Offline | 6 | 1 | 1 | 0 | 3 | 1 |
| Admin API | 30 | 27 | 1 | 2 | 0 | 0 |
| Protocol (client→server) | 15 | 15 | 0 | 0 | 0 | 0 |
| Protocol (server→client) | 21 | 21 | 0 | 0 | 0 | 0 |
| **TOTAL** | **172** | **139** | **17** | **5** | **8** | **3** |

**Complete: 139 of 169 applicable rows = 82.2%.** Partial 17, missing 5, left out on purpose 8.

A row is a capability, not a weight: the 13 rows that are missing or left out include the durable store, the outbox and paging. The 36 protocol rows say only that a message has a type: the four sync-table messages from the server are parsed and then ignored.

The table of 2026-03-24 counted 138 of 149 (92.6%). It marked as complete three things the code does not do (paging through an infinite query, keeping a write made offline, upstream's reconnect timing), listed cursor paging as differing "slightly" where a cursor query returns no rows through the client, and had no row for refresh deltas, `app-status-changed`, aggregates or validation by the client.

### ⚠️ Partial (17)
- **String ordering** — by bytes, not JS collation
- **Pagination (offset)** — applied on the client without the server's page info
- **Cursor pagination (engine)** — filters by cursors when given page info; offset+cursor differs from JS
- **Create-only and update-only modes** — the client passes no stores to the transform
- **Array-batched frames** — parsed, but the declared core version keeps them off
- **`app-status-changed`** — parsed and ignored
- **_syncTableExperimental** — protocol messages exist (StartSync, RemoveSync, ResyncTable), no high-level API; the server's sync messages are parsed and ignored
- **Query validation before sending**, **transaction validation before sending** — the validators exist in instant-core; the client does not call them
- **Pending mutation queue**, **mutation timeout**, **offline mutation queueing** — in memory, and a write not confirmed within 30 s is dropped whether connected or not
- **Transaction result status** — returns tx_id, not synced/enqueued
- **Extra fields at sign-in** — not for guest sign-in
- **Room peer filtering** — presence returned in full, no client-side key/peer filter
- **getDownloadUrl** — download URL available via upload result, no standalone method
- **Admin subscribeQuery** — reads only `data: ` lines with a space after the colon

### ❌ Missing (5)
- **Aggregates** — the engine returns none
- **subscribeInfiniteQuery** — a first page only; `load_next_page` is a counter
- **Cursor queries through the client** — the server's page info is not kept; the query resolves to no rows
- **Admin streams: createWriteStream**, **createReadStream** — not ported (client streams work)

### 🚫 N/A (3)
- SSE fallback transport (browser workaround; Rust uses WebSocket directly)
- Typing indicator (framework-specific React hook)
- Multi-tab mutation merge (browser IndexedDB)

---

## Deliberate differences from a phone client

This client is built for admin tools and services on desktop and server machines (macOS, Windows, Linux). It is not built to run inside a phone app, and four things a phone client needs are left out on purpose. They are marked 🔷 above. Each is a decision, not an oversight, and each would have to be built before this client is put where the network comes and goes or the process is stopped at any moment.

1. **No durable store and no outbox.** Query results, pending writes, the signed-in user and local ids live in memory. Nothing is written to disk. (Rows: persistence layer, query cache persistence, auth state persistence, getLocalId.)
2. **Writes are not replayed after a restart.** A write that the server has not confirmed when the process ends is gone. (Row: pending mutations survive restart.)
3. **Reconnect by timer, not by the network's state.** The client retries with its own backoff (0.5 s doubling to 30 s) and pings every 5 s. It has no reachability signal, so it neither waits while the network is down nor reconnects the moment it returns. (Rows: reconnection with backoff, network online/offline detection.)
4. **No refresh deltas.** The client does not ask this fork's server for `refresh-delta` and cannot apply one: every refresh carries the query's whole result, and the query's store is rebuilt from it. (Row: refresh deltas.)

`crates/instant-client/src/persistence.rs` stays in the tree with no callers. It is where a durable store would start if this client's purpose changes.

Not deliberate, and open: a write that is not confirmed within 30 s is dropped whether the client is connected or not, and paging (cursor queries, infinite queries) does not work through the client. Both are recorded as ignored tests and wait on a decision about what this client is for.

---

## Known gaps (ordered by impact)

1. **Paging through the client** — keep the server's page info; real `load_next_page` and `can_load_next_page`; upstream's offset rule.
2. **Writes while disconnected** — keep the write and answer `enqueued` as upstream does, instead of dropping it after 30 s.
3. **Cost of a refresh** — a refresh rebuilds the query's store from the whole result and runs the query under the reactor's write lock; a refresh after a confirmed write runs every subscribed query again. (Two ignored tests in reactor.rs state both.)
4. **Validation by the client** — call `query_validation` and `tx_validation` before sending.
5. **Admin streams** — createWriteStream/createReadStream for the admin API.
6. **Admin subscribeQuery** — accept `data:` with or without a space.
7. **`app-status-changed`** — refuse writes locally while the app is read-only.
8. **Smaller**: transaction result status, room peer filtering, standalone getDownloadUrl, string collation, guest extra fields, aggregates, a high-level sync-table API.
