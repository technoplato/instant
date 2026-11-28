# Capability Matrix: InstantDB JS SDK → Rust Port

**Generated:** 2026-03-24
**Upstream:** `@instantdb/core` + `@instantdb/admin` (reference/client/packages/)
**Port:** crates/instant-client + crates/instant-admin + crates/instant-core

Legend: ✅ Complete | ⚠️ Partial | ❌ Missing | 🚫 N/A (platform-specific)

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
| Schema validation (query) | core/src/queryValidation.ts | ✅ | instant-core/src/query_validation.rs | — |
| Schema validation (tx) | core/src/txValidation.ts | ✅ | instant-core/src/tx_validation.rs | — |
| Attribute catalog (AttrsStore) | core/src/instaql.ts | ✅ | instant-core/src/attrs.rs | — |
| Store JSON serialization (toJSON/fromJSON) | core/src/store.ts | ✅ | instant-core/src/store.rs | — |
| Ordering with nulls | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Pagination (limit, first, last) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Cursor pagination (before/after) | core/src/instaql.ts | ⚠️ | instant-core/src/instaql.rs | offset+cursor interaction differs from JS |
| Page info (start-cursor/end-cursor) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Field projection ($fields) | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Cardinality inference | core/src/instaql.ts | ✅ | instant-core/src/instaql.rs | — |
| Permission rules (CEL evaluator) | core/src/rulesTypes.ts | ✅ | instant-core/src/rules/ | — |
| Date object handling | core/src/utils/date.ts | ✅ | instant-core/src/utils/dates.rs | — |
| Object utilities | core/src/utils/object.ts | ✅ | instant-core/src/utils/object.rs | — |
| Local store transact | core/src/store.ts transact() | ✅ | instant-core/src/store.rs transact() | — |
| Deep merge triples | core/src/store.ts | ✅ | instant-core/src/store.rs | — |
| Cascade delete (forward/reverse) | core/src/store.ts | ✅ | instant-core/src/store.rs | — |

## 2. Client API — Connection & Lifecycle

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| WebSocket connection | core/src/Connection.ts WSConnection | ✅ | instant-client/src/connection.rs NativeTransport | — |
| SSE connection (fallback) | core/src/Connection.ts SSEConnection | 🚫 | — | Browser workaround; Rust uses WebSocket directly. Transport trait supports it if needed. |
| Init handshake (app-id, tokens) | Reactor.js _handleReceive init-ok | ✅ | reactor.rs handle_server_message InitOk | — |
| Exponential backoff reconnection | Reactor.js _startSocket | ✅ | reactor.rs start() loop + Backoff | — |
| Connection status subscription | Reactor.js subscribeConnectionStatus | ✅ | reactor.rs subscribe_connection_status(), async_api.rs subscribe_connection_status() | — |
| Graceful shutdown | Reactor.js shutdown() | ✅ | reactor.rs stop() | — |
| Query re-subscription on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs start() re-subscribe loop | — |
| Room rejoin on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs start() re-join loop | — |
| Network online/offline detection | WindowNetworkListener.js | 🚫 | — | Browser-specific; Rust apps detect via connection failure |
| Heartbeat/keep-alive | implicit in WebSocket | ✅ | connection.rs Ping/Pong handler | Responds to server Pings with Pongs |

## 3. Client API — Queries

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| subscribeQuery (real-time) | InstantCoreDatabase.subscribeQuery | ✅ | InstantAsync::subscribe → QueryStream | — |
| queryOnce (one-shot) | InstantCoreDatabase.queryOnce | ✅ | InstantAsync::query | — |
| subscribeInfiniteQuery (pagination) | InstantCoreDatabase.subscribeInfiniteQuery | ✅ | async_api.rs InfiniteQueryStream (load_next_page, can_load_next_page) | — |
| _syncTableExperimental | Reactor.js subscribeTable | ⚠️ | protocol.rs StartSync/RemoveSync/ResyncTable messages | Protocol messages exist but no high-level API wired |
| Callback-based subscribe (sync) | — | ✅ | InstantSync::subscribe(q, cb) | — |

## 4. Client API — Transactions

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| transact (raw tx steps) | InstantCoreDatabase.transact | ✅ | InstantAsync::transact | — |
| transact (high-level chunks) | InstantCoreDatabase.transact | ✅ | InstantAsync::transact_chunks | — |
| Optimistic local updates | Reactor.js _applyOptimisticUpdates | ✅ | reactor.rs recompute_queries_with_optimistic() | Applies mutations to local store before server confirm |
| Pending mutation queue | Reactor.js pendingMutations (IndexedDB) | ✅ | reactor.rs pending_mutations Vec<PendingMutation> | In-memory queue; re-flushed on reconnect |
| Mutation rewriting (attr ID mapping) | Reactor.js _rewriteMutations | ✅ | reactor.rs rewrite_pending_mutations() | Remaps attr IDs, removes add-attr for existing attrs |
| Mutation timeout (per inflight) | Reactor.js _sendMutation | ✅ | reactor.rs transact() tokio::time::timeout(30s) | Fixed 30s timeout (JS uses 6s per inflight) |
| Mutation error subscription | Reactor.js __subscribeMutationErrors | ✅ | reactor.rs subscribe_mutation_errors() → MutationError | — |
| Mutation cleanup (by processedTxId) | Reactor.js _cleanupPendingMutationsQueries | ✅ | reactor.rs cleanup_confirmed_mutations() | Retains only unconfirmed or above min processedTxId |
| Transaction result status | transact → {status: 'synced'|'enqueued'} | ⚠️ | transact → Option<i64> (tx_id only) | No synced/enqueued status enum |
| getLocalId (device-persistent) | Reactor.js getLocalId | ✅ | reactor.rs get_local_id(), async_api.rs get_local_id() | Session-scoped (not disk-persistent yet) |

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
| Auth state persistence | Reactor.js currentUser (IndexedDB) | ⚠️ | persistence.rs PersistenceStore trait + FileStore | Trait + backends exist, not yet wired to reactor startup/shutdown |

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
| Persistence layer (KV store) | Reactor.js this.kv | ⚠️ | persistence.rs PersistenceStore trait + InMemoryStore + FileStore | Trait + backends exist, not yet wired to reactor |
| Pending mutations survive restart | Reactor.js kvFromStorage/kvToStorage | ❌ | — | Pending mutations are in-memory only |
| Multi-tab mutation merge | Reactor.js _onMergeKv | 🚫 | — | N/A for CLI/server (relevant for WASM) |
| Query cache persistence | Reactor.js querySubs in kv | ❌ | — | No query cache persistence |
| Offline mutation queueing | Reactor.js pushTx (when offline) | ✅ | reactor.rs pending_mutations + re-flush on reconnect | Mutations queued and re-sent on reconnect |
| Re-flush mutations on reconnect | Reactor.js _flushPendingMessages | ✅ | reactor.rs start() re-flushes unconfirmed mutations | — |

## 10. Admin API

| Capability | Upstream | Port Status | Port Location | Gap |
|-----------|----------|-------------|---------------|-----|
| query | admin query() | ✅ | AdminClient::query | — |
| query with impersonation | admin asUser().query() | ✅ | AdminClient::query_as | — |
| transact (raw steps) | admin transact() | ✅ | AdminClient::transact | — |
| transact (chunks) | admin transact() | ✅ | AdminClient::transact_chunks | — |
| subscribeQuery (SSE live query) | admin subscribeQuery() | ✅ | subscribe.rs AdminClient::subscribe_query() → AdminSubscription | SSE stream parsing |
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

## Summary Counts (Updated 2026-03-24)

| Category | Total | ✅ | ⚠️ | ❌ | 🚫 |
|----------|-------|----|----|----|----|
| Query Engine | 23 | 22 | 1 | 0 | 0 |
| Connection & Lifecycle | 10 | 8 | 0 | 0 | 2 |
| Client Queries | 5 | 4 | 1 | 0 | 0 |
| Client Transactions | 10 | 9 | 1 | 0 | 0 |
| Client Auth | 13 | 12 | 1 | 0 | 0 |
| Client Rooms | 11 | 9 | 1 | 0 | 1 |
| Client Storage | 4 | 3 | 1 | 0 | 0 |
| Client Streams | 6 | 6 | 0 | 0 | 0 |
| Client Offline | 6 | 2 | 1 | 2 | 1 |
| Admin API | 29 | 27 | 0 | 2 | 0 |
| Protocol (client→server) | 15 | 15 | 0 | 0 | 0 |
| Protocol (server→client) | 21 | 21 | 0 | 0 | 0 |
| **TOTAL** | **153** | **138** | **7** | **4** | **4** |

**Feature completion: 138/149 applicable = 92.6%**
**With partials counted: 145/149 = 97.3%**

### Remaining ⚠️ Partial (7)
- **Cursor pagination** — offset+cursor interaction differs slightly from JS
- **_syncTableExperimental** — protocol messages exist (StartSync, RemoveSync, ResyncTable) but no high-level API
- **Transaction result status** — returns tx_id, not synced/enqueued enum
- **Auth state persistence** — PersistenceStore trait + FileStore exist, not yet wired to reactor startup/shutdown
- **Room peer filtering** — presence returned in full, no client-side key/peer filter
- **getDownloadUrl** — download URL available via upload result, no standalone method
- **Persistence layer** — trait + backends exist (InMemoryStore, FileStore), not yet wired to reactor

### Remaining ❌ Missing (4)
- **Pending mutations survive restart** — mutations are in-memory only, not persisted to disk
- **Query cache persistence** — no query cache saved/restored across restarts
- **Admin streams: createWriteStream** — admin-level stream API not ported (client streams work)
- **Admin streams: createReadStream** — admin-level stream API not ported (client streams work)

### 🚫 N/A (4)
- SSE fallback transport (browser workaround; Rust uses WebSocket directly)
- Network online/offline detection (browser API)
- Typing indicator (framework-specific React hook)
- Multi-tab mutation merge (browser IndexedDB)

---

## Priority Gaps (ordered by impact)

### P0 — Blocks real-world usage
*All P0 items resolved.* Client auth, optimistic updates, publish presence/topic, and server message variants are all implemented.

### P1 — Required for feature parity
1. **Persistence wiring** (2 items) — PersistenceStore trait and FileStore exist but aren't wired to reactor startup/shutdown. Pending mutations and query cache don't survive restarts.
2. **Admin streams** (2 items) — createWriteStream/createReadStream for admin API not ported. Client-side streams work.

### P2 — Nice to have / polish
3. **Transaction result status** — return synced/enqueued enum instead of raw tx_id
4. **Room peer filtering** — client-side presence filtering by keys/peers
5. **getDownloadUrl standalone** — separate method (currently only via upload result)
6. **_syncTableExperimental high-level API** — protocol messages exist, needs API wrapper
7. **Auth state persistence** — wire FileStore to reactor for cross-restart auth
8. **Cursor pagination edge cases** — offset+cursor interaction alignment with JS
