//! The Instant Rust client behind a C ABI, for hosts in other languages.
//!
//! ```text
//!   host (Swift, Kotlin, C++)                     this crate
//!   ─────────────────────────                     ──────────────────────────
//!   FfiStore.open(options, signals) ───────────▶  Durable + Reactor on a
//!   subscribe / transact / retry …   control      tokio runtime of its own
//!                                    (UniFFI)
//!   signals.queryChanged(id)  ◀────────────────   "query 7 changed" (no data)
//!   pullPatch(id, since, &buffer) ─────────────▶  the rows that changed, as
//!                                    data         flat bytes in the host's
//!   hostFeedFrame / hostDrain        (bytes)      own buffer
//! ```
//!
//! Two planes:
//!
//! - **Control** is UniFFI's generated code: opening, subscribing, writing,
//!   the outbox and the refusals, the connection. Calls are few and small.
//! - **Data** is four synchronous functions over buffers the host owns
//!   ([`FfiStore::pull_patch`], [`FfiStore::transact`],
//!   [`FfiStore::host_feed_frame`], [`FfiStore::host_drain`]). UniFFI lends
//!   the buffer for the length of the call and copies nothing; what is in
//!   it is laid out by [`wire`], with no JSON.
//!
//! A signal carries no rows. The host hears that a query changed and pulls
//! what changed since the version it holds; several changes between two
//! pulls come back as one patch.
//!
//! The socket is the client's own (`rust_socket`, the `rust-socket`
//! feature) or the host's (`host_transport`): the host opens a WebSocket
//! when asked, feeds each frame it receives and sends what
//! [`FfiStore::host_drain`] hands it.

uniffi::setup_scaffolding!();

mod followed;
mod hand_back;
mod log;
mod push;
mod rows;
pub mod wire;

pub use followed::*;
pub use hand_back::*;
pub use log::{FfiLogLevel, FfiLogLine};
pub use push::*;
pub use rows::*;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::task::{ready, Poll};
use std::time::{Duration, Instant};

use instant_client::persist::device::Facts;
use instant_client::persist::{
    self, FilePages, FileRecord, HeldAside, HeldWrite, PeerSegment, PeerView, SetAside, SwiftMigration, WriteAnswer,
};
use instant_client::{
    Answered, Cause, ClientOptions, ConnectionConfig, ConnectionEvent, ConnectionStatus, Durability, Durable,
    DurableOptions, Failure, HostCommand, HostSocketDriver, HostSockets, Interruption, MutationError, PageInfo,
    PageLimit, PatchLog, QueryData, QueryFailure, QueryState, QueuedWrite, Reactor, RefusedSummary, Retention,
    ServerAnswer, WhenFull,
};
use instant_core::compact::Eid;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot, watch};

/// Why a call failed.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum FfiError {
    /// The store on disk could not be opened, read or written.
    #[error("store: {message}")]
    Store { message: String },
    /// The same, for a reason that passes: the device is still locked, the
    /// disk is full or does not answer, another connection is in the way. It
    /// says nothing of what the store holds.
    #[error("store, for now: {message}")]
    StoreNotNow { message: String },
    /// What the host passed is not what the call takes.
    #[error("bad input: {message}")]
    BadInput { message: String },
    /// The client is not ready for this yet (no attribute catalog, say).
    #[error("not ready: {message}")]
    NotReady { message: String },
    /// The store was closed, or this build cannot do what was asked.
    #[error("unavailable: {message}")]
    Unavailable { message: String },
    /// The connection could not be started or stopped.
    #[error("connection: {message}")]
    Connection { message: String },
}

/// The attributes a host declares ([`FfiOpenOptions::declared_attrs`]).
fn declared_catalog(json: Option<&str>) -> Result<Option<Vec<instant_core::attrs::InstantDBAttr>>, FfiError> {
    json.map(serde_json::from_str).transpose().map_err(|e| FfiError::BadInput {
        message: format!("the declared attributes are not a catalog: {e}"),
    })
}

impl From<persist::Error> for FfiError {
    fn from(error: persist::Error) -> FfiError {
        let message = error.to_string();
        if error.may_pass() { FfiError::StoreNotNow { message } } else { FfiError::Store { message } }
    }
}

/// What a client says of its store: the client is open, and tries again what
/// passes by itself.
fn store_error(error: impl std::fmt::Display) -> FfiError {
    FfiError::Store {
        message: error.to_string(),
    }
}

/// Who owns the WebSocket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiTransportMode {
    /// The client opens its own, and asks the server to compress each
    /// message (see `FfiOpenOptions::socket_compression`).
    RustSocket,
    /// The host opens it when asked and carries the frames.
    HostTransport,
}

/// How hard a commit is pushed to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiDurability {
    /// `synchronous = NORMAL`: a commit survives a crash of the process,
    /// and is synced at each checkpoint.
    Normal,
    /// `synchronous = FULL`: every commit is synced.
    Full,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiOpenOptions {
    pub app_id: String,
    /// The session endpoint, `wss://…/runtime/session`.
    pub ws_uri: String,
    /// The SQLite file the client keeps its outbox, catalog and results in.
    pub sqlite_path: String,
    pub durability: FfiDurability,
    pub transport: FfiTransportMode,
    /// Ask the server for refresh deltas.
    pub refresh_delta: bool,
    /// Restate every row on every pull, as a binding without patches would.
    /// For measuring patches against; off in an app.
    pub emit_whole_result: bool,
    /// The signed-in user's refresh token. `None`: an anonymous session.
    pub refresh_token: Option<String>,
    /// Threads of the client's runtime. 0: two.
    pub runtime_threads: u32,
    /// The first and the longest wait between attempts to connect, in
    /// milliseconds. 0 for either: the client's own (see
    /// `instant_client::ClientOptions`).
    pub reconnect_base_ms: u32,
    pub reconnect_max_ms: u32,
    /// How long each step of an attempt to connect may take, in milliseconds:
    /// the socket, and the server's answer to the init. 0: the client's own.
    /// A host that has another way to its server when one leads nowhere says
    /// how soon it wants to hear of that.
    #[uniffi(default = 0)]
    pub connect_timeout_ms: u32,
    /// The client's own socket asks the server to compress each message
    /// (RFC 7692, permessage-deflate): a query's result is rows that repeat
    /// each other, and crosses in about a tenth of its bytes. Off for
    /// measuring against, or for a server that compresses wrongly. A socket
    /// the host owns is the host's to set up: this says nothing about it.
    #[uniffi(default = true)]
    pub socket_compression: bool,
    /// Show a query the server has not answered, and the store holds no
    /// result of, from the writes this device holds: those writes over
    /// nothing, in a patch that says its rows are not the server's, until
    /// the server answers. Off, such a query has nothing to pull until then.
    #[uniffi(default = false)]
    pub local_answers: bool,
    /// The attributes the host declares, as JSON: an array, each as the
    /// server states one (`id`, `forward-identity`, `value-type`,
    /// `cardinality`…). What the device holds is shown by the server's and
    /// by those of these that the server has not said. So a device that
    /// never had a session shows its own writes (a query, with
    /// `local_answers`), and so does an app whose new version names a new
    /// field. Nothing is sent or stored by them.
    #[uniffi(default = None)]
    pub declared_attrs: Option<String>,
    /// Let go of each refused write once later accepted writes of this
    /// device have set everything it set: what it holds, the server has had
    /// since. Those already covered go when the store opens, each later one
    /// in the transaction that covers it. A refusal nothing covers is the
    /// only copy of what was written, and always stays. Off, every refusal
    /// stays until the host discards it or sends it again.
    #[uniffi(default = false)]
    pub retire_superseded_refusals: bool,
    /// The file system SQLite goes through for the store, by the name the
    /// host registered it under (`sqlite3_vfs_register`) in the SQLite this
    /// library runs on: one that counts what is read and written, say.
    /// `None`, or a name SQLite does not know: its own.
    #[uniffi(default = None)]
    pub sqlite_vfs: Option<String>,
}

/// What the host hears. Each call comes from one of the client's threads
/// and must return at once: note it and do the work elsewhere. None
/// carries rows.
#[uniffi::export(foreign)]
pub trait FfiSignals: Send + Sync {
    /// A subscription has a newer result (or failed): pull it.
    fn query_changed(&self, subscription: u64);
    /// The connection's state changed: read [`FfiStore::connection_health`].
    fn connection_changed(&self);
    /// The connection did this: for a host that keeps a log, or has a say in
    /// the next attempt. Each is told once and in its order, however soon the
    /// next one comes.
    fn connection_event(&self, event: FfiConnectionEvent);
    /// How many writes the server has not answered, now.
    fn outbox_changed(&self, unanswered: u64);
    /// The server answered the write made under `mutation_id`, in this
    /// process or an earlier one.
    fn mutation_changed(&self, mutation_id: String, state: FfiMutationState);
    /// Host transport: open a WebSocket to `uri` for `connection`, and
    /// answer with `host_opened` or `host_closed`. What the connection did
    /// until now was told before this, as a `connection_event` each: how the
    /// last attempt went, and that this one begins.
    fn host_open(&self, connection: u64, uri: String, max_message_size: u64);
    /// Host transport: there is something to send. Call `host_drain` until
    /// it returns 0.
    fn host_wake(&self);
    /// The client says this of its own work: a line for a host that keeps a
    /// log. It may come while the client holds its own locks, on any thread
    /// and inside any call of the host's, [`FfiStore::open`] among them.
    fn said(&self, line: FfiLogLine);
}

/// Who hears that the device's own copy of the entities changed
/// ([`FfiStore::watch_device`]). The call comes from one of the client's
/// threads and must return at once; it carries nothing.
#[uniffi::export(foreign)]
pub trait FfiDeviceListener: Send + Sync {
    /// Something changed: ask which ([`FfiStore::device_changes`]).
    fn device_changed(&self);
}

/// The entities of the device's copy that changed since this was last asked.
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiDeviceChanged {
    pub ids: Vec<String>,
    /// More changed than are named: any entity may have.
    pub all: bool,
}

/// Who hears that a room this client joined changed
/// ([`FfiStore::join_room`]): the server answered the join, said who is in
/// the room, or the connection went. The call comes from one of the client's
/// threads and must return at once; it carries nothing but the room.
#[uniffi::export(foreign)]
pub trait FfiRoomListener: Send + Sync {
    /// Something of the room changed: read it ([`FfiStore::room`]).
    fn room_changed(&self, room_type: String, room_id: String);
    /// Another session said something in the room on `topic`. `said` is what
    /// the server gave of it, a JSON object: the sender's `peer-id` and
    /// `user`, and the `data`. Each message once, in the server's order.
    fn topic_said(&self, room_type: String, room_id: String, topic: String, said: String);
}

/// A room as the client holds it now.
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiRoom {
    /// The server has answered this client's join on the current
    /// connection. False before that, while the connection is down, and for
    /// a room that was left or never joined.
    pub joined: bool,
    /// What the server last said of the room's sessions: a JSON object by
    /// session id, each with its `peer-id`, `user` and `data`. `None` until
    /// it has said anything.
    pub presence: Option<String>,
    /// This client's own session, to tell its entry from a peer's.
    pub session_id: Option<String>,
}

/// Where the page of a query's rows starts and ends, and whether there are
/// rows before and after it, as the server said.
///
/// A cursor is the server's own, as JSON text: `[entity id, attribute id,
/// value, created-at in milliseconds]`, of the attribute the query orders by.
/// A host hands it back as it came, as the place another page starts after or
/// ends before.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiPageInfo {
    /// The first row of the page. `None` for a page with no rows.
    pub start_cursor: Option<String>,
    /// The last row of the page.
    pub end_cursor: Option<String>,
    pub has_next_page: bool,
    pub has_previous_page: bool,
}

impl From<PageInfo> for FfiPageInfo {
    fn from(info: PageInfo) -> FfiPageInfo {
        FfiPageInfo {
            start_cursor: info.start_cursor.map(|cursor| cursor.to_text()),
            end_cursor: info.end_cursor.map(|cursor| cursor.to_text()),
            has_next_page: info.has_next_page,
            has_previous_page: info.has_previous_page,
        }
    }
}

/// Who hears the answer to a question asked once ([`FfiStore::answer_once`]),
/// or to a subscription's ([`FfiStore::when_answered`]).
#[uniffi::export(foreign)]
pub trait FfiAnswerReader: Send + Sync {
    /// Told one time, unless the question was given up. The call comes from
    /// one of the client's threads, or from the one that closes the store,
    /// and must return at once.
    fn answered(&self, answer: FfiAnswer);
}

/// What came of a question whose answer a reader waits for.
#[derive(Debug, Clone, uniffi::Enum)]
pub enum FfiAnswer {
    /// The server answered.
    Rows {
        /// Every entity the answer names, as `IDR1` ([`wire`]). None of a
        /// subscription's: it has them itself.
        rows: Vec<u8>,
        /// Where the page starts and ends. `None` for a question that is
        /// neither ordered nor paged.
        page_info: Option<FfiPageInfo>,
    },
    /// It failed or refused the question. The client does not ask again for
    /// this reader.
    Failed { why: FfiQueryFailure },
    /// The store was closed first.
    Closed,
}

/// Why the server did not answer a question, in all its words.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiQueryFailure {
    pub means: FfiFailure,
    pub message: String,
    pub status: Option<i64>,
    /// Its `type`: `permission-denied`, `validation-failed`…
    pub server_type: Option<String>,
    /// What it says of the cause, as JSON.
    pub hint: Option<String>,
    /// What the server's own records name its answer by.
    pub trace_id: Option<String>,
}

impl From<&QueryFailure> for FfiQueryFailure {
    fn from(why: &QueryFailure) -> FfiQueryFailure {
        FfiQueryFailure {
            means: why.means.into(),
            message: why.message.clone(),
            status: why.status,
            server_type: why.server_type.clone(),
            hint: why.hint.as_ref().map(|hint| hint.to_string()),
            trace_id: why.trace_id.clone(),
        }
    }
}

/// What the server's word on a question it did not answer means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiFailure {
    /// A permission rule refused it.
    PermissionDenied,
    /// It is not one the app's schema can answer.
    Invalid,
    /// It was refused for another reason.
    Refused,
    /// The server could not answer it now. It may the next time.
    Transient,
}

impl From<Failure> for FfiFailure {
    fn from(means: Failure) -> FfiFailure {
        match means {
            Failure::PermissionDenied => FfiFailure::PermissionDenied,
            Failure::Invalid => FfiFailure::Invalid,
            Failure::Refused => FfiFailure::Refused,
            Failure::Transient => FfiFailure::Transient,
        }
    }
}

impl FfiAnswer {
    /// `key`: the name in the question whose page is told of. `entities`:
    /// what of the answer its reader is handed.
    fn of(
        answered: Option<Answered>,
        key: Option<&str>,
        entities: impl FnOnce(&ServerAnswer) -> Vec<(Eid, Facts)>,
    ) -> FfiAnswer {
        match answered {
            Some(Ok(answer)) => {
                let entities = persist::device::Rows { entities: entities(&answer), ..Default::default() };
                let mut rows = Vec::new();
                wire::encode_device_rows(&entities, &mut rows);
                FfiAnswer::Rows { rows, page_info: key.and_then(|key| answer.page_info(key)).map(Into::into) }
            }
            Some(Err(why)) => FfiAnswer::Failed { why: (&*why).into() },
            None => FfiAnswer::Closed,
        }
    }
}

/// The record of one stored file. The store keeps the record and nothing of
/// the file: its bytes are the host's to send, fetch and keep.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiFile {
    pub app_id: String,
    pub id: String,
    pub name: String,
    pub content_type: Option<String>,
    pub byte_count: i64,
    /// Where the device's copy is. Empty when it holds none.
    pub local_path: String,
    pub owner_user_id: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub remote_url: Option<String>,
}

impl From<FileRecord> for FfiFile {
    fn from(file: FileRecord) -> FfiFile {
        FfiFile {
            app_id: file.app_id,
            id: file.id,
            name: file.name,
            content_type: file.content_type,
            byte_count: file.byte_count,
            local_path: file.local_path,
            owner_user_id: file.owner_user_id,
            created_at_ms: file.created_at_ms,
            updated_at_ms: file.updated_at_ms,
            remote_url: file.remote_url,
        }
    }
}

impl From<FfiFile> for FileRecord {
    fn from(file: FfiFile) -> FileRecord {
        FileRecord {
            app_id: file.app_id,
            id: file.id,
            name: file.name,
            content_type: file.content_type,
            byte_count: file.byte_count,
            local_path: file.local_path,
            owner_user_id: file.owner_user_id,
            created_at_ms: file.created_at_ms,
            updated_at_ms: file.updated_at_ms,
            remote_url: file.remote_url,
        }
    }
}

/// The copies an app's file records name on this device.
#[derive(Debug, Clone, Copy, uniffi::Record)]
pub struct FfiFileCopies {
    pub count: u64,
    /// The sizes the records give, summed.
    pub bytes: i64,
}

/// The store file's pages, as SQLite counts them.
#[derive(Debug, Clone, Copy, uniffi::Record)]
pub struct FfiStoreFile {
    /// Bytes a page.
    pub page_size: i64,
    /// Pages in the file, free ones among them.
    pub page_count: i64,
    /// Pages no row is on: a later write uses them, and only
    /// [`FfiStore::vacuum`] gives them back to the file system.
    pub free_page_count: i64,
    /// SQLite's `auto_vacuum`: 0 none, 1 full, 2 incremental.
    pub auto_vacuum: i64,
}

impl From<FilePages> for FfiStoreFile {
    fn from(pages: FilePages) -> FfiStoreFile {
        FfiStoreFile {
            page_size: pages.page_size,
            page_count: pages.page_count,
            free_page_count: pages.free_page_count,
            auto_vacuum: pages.auto_vacuum,
        }
    }
}

/// A write held aside, never to be sent by this client, and not yet settled
/// ([`FfiStore::settle_held_write`]).
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiHeldWrite {
    /// The id the write was made under.
    pub mutation_id: String,
    /// Where it came from: `swift-sqlite`.
    pub source: String,
    /// Why it was held aside, in the words of the client that did.
    pub reason: String,
    /// The state it was in there: `pending`, `failed`, `confirmed`.
    pub state: String,
    /// What was said of it there, when anything was.
    pub note: Option<String>,
    pub created_at_ms: i64,
    pub held_at_ms: i64,
    /// The body as it was stored where it came from, text or bytes.
    pub body: Vec<u8>,
    /// The body as text. `None` for one this build does not read.
    pub body_text: Option<String>,
    /// Every other column of the row it was there, as a JSON object, when a
    /// migration kept it.
    pub row_json: Option<String>,
}

impl From<HeldAside> for FfiHeldWrite {
    fn from(held: HeldAside) -> FfiHeldWrite {
        FfiHeldWrite {
            mutation_id: held.event_id,
            source: held.source,
            reason: held.reason,
            state: held.state,
            note: held.message,
            created_at_ms: held.created_at_ms,
            held_at_ms: held.quarantined_at_ms,
            body: held.body,
            body_text: held.text,
            row_json: held.row,
        }
    }
}

/// What a host holds a frame with ([`FfiStore::host_feed_held`]). It has
/// nothing to answer. The client keeps it for as long as it reads the
/// frame's bytes and frees it when it reads them no longer; the host lets
/// the bytes go when this is freed, and not before.
#[uniffi::export(foreign)]
pub trait FfiHeldFrame: Send + Sync {}

/// A frame's bytes in the host's memory, and what keeps them there.
struct HeldBytes {
    address: *const u8,
    length: usize,
    /// Freed when the last reader of the bytes is gone.
    _holder: Arc<dyn FfiHeldFrame>,
}

// SAFETY: the host answers for the address ([`FfiStore::host_feed_held`]):
// the bytes stay where they are, unchanged, until the holder is freed, and
// this holds the holder. Nothing writes through the pointer, so the bytes
// may be read from any thread.
unsafe impl Send for HeldBytes {}

impl AsRef<[u8]> for HeldBytes {
    fn as_ref(&self) -> &[u8] {
        if self.length == 0 {
            return &[];
        }
        // SAFETY: as above; `host_feed_held` refuses an address of 0.
        unsafe { std::slice::from_raw_parts(self.address, self.length) }
    }
}

/// The server's answer to a write.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum FfiMutationState {
    /// Taken, as this transaction when the server said which.
    Accepted { tx_id: Option<i64> },
    /// Refused for good. The write is kept among the refusals.
    Refused { refusal: FfiRefusal },
    /// The client stopped before the server answered. The write is still
    /// in the outbox and is sent by the next process.
    Unanswered,
    /// The host took the write back before it was sent
    /// ([`FfiStore::discard_pending`]).
    TakenBack,
}

/// Why the server refused a write, in all its words. The hint and the trace
/// are told here and nowhere again: the refusal the store keeps
/// ([`FfiRefusedWrite`]) is without them.
#[derive(Debug, Clone, Default, PartialEq, Eq, uniffi::Record)]
pub struct FfiRefusal {
    pub message: String,
    pub status: Option<i64>,
    /// Its `type`: `permission-denied`, `validation-failed`…
    pub server_type: Option<String>,
    /// What it says of the cause, as JSON: the check that failed, and the
    /// record as it was written.
    pub hint: Option<String>,
    /// What the server's own records name its answer by.
    pub trace_id: Option<String>,
    /// The write had been offered before, and whether the server took it
    /// then was not known.
    pub offered_before: bool,
}

impl From<MutationError> for FfiRefusal {
    fn from(refusal: MutationError) -> FfiRefusal {
        FfiRefusal {
            message: refusal.message,
            status: refusal.status,
            server_type: refusal.server_type,
            hint: refusal.hint.map(|hint| hint.to_string()),
            trace_id: refusal.trace_id,
            offered_before: refusal.offered_before,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiConnectionState {
    /// `connect` has not been called, or the store is closed.
    Idle,
    Connecting,
    /// The socket is open and the session is not yet authenticated.
    Opened,
    Authenticated,
    /// The socket ended and another is being made, or `disconnect` was
    /// called and none is made until `connect`.
    Closed,
    Errored,
}

/// What stands between the device and the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiCause {
    /// The device has no network ([`FfiStore::network_route`]).
    NoNetwork,
    /// The connection was lost, or carries nothing.
    Link,
    /// The server is not there, or does not take the connection.
    Server,
    /// The server is asked too often.
    RateLimited,
    /// The server does not accept who the store is signed in as.
    SignIn,
    Other,
}

impl From<Cause> for FfiCause {
    fn from(cause: Cause) -> FfiCause {
        match cause {
            Cause::NoNetwork => FfiCause::NoNetwork,
            Cause::Link => FfiCause::Link,
            Cause::Server => FfiCause::Server,
            Cause::RateLimited => FfiCause::RateLimited,
            Cause::SignIn => FfiCause::SignIn,
            Cause::Other => FfiCause::Other,
        }
    }
}

impl From<FfiCause> for Cause {
    fn from(cause: FfiCause) -> Cause {
        match cause {
            FfiCause::NoNetwork => Cause::NoNetwork,
            FfiCause::Link => Cause::Link,
            FfiCause::Server => Cause::Server,
            FfiCause::RateLimited => Cause::RateLimited,
            FfiCause::SignIn => Cause::SignIn,
            FfiCause::Other => Cause::Other,
        }
    }
}

/// Why what this device writes and asks is not reaching the server.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiInterruption {
    pub cause: FfiCause,
    /// When it began (ms since 1970): at the first failure since the store
    /// was last connected, however many have followed.
    pub since_ms: i64,
    /// When the server said to try again (ms since 1970).
    pub retry_at_ms: Option<i64>,
    /// The newest failure, in words.
    pub detail: String,
}

impl From<Interruption> for FfiInterruption {
    fn from(why: Interruption) -> FfiInterruption {
        FfiInterruption {
            cause: why.cause.into(),
            since_ms: why.since_ms,
            retry_at_ms: why.retry_at_ms,
            detail: why.detail,
        }
    }
}

/// One thing the connection did.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum FfiConnectionEvent {
    /// A connection is asked for. `again`: not the first since `connect`.
    Opening { again: bool },
    /// The server took the session, this long after it was asked for.
    Opened { after_ms: u64 },
    /// No session came of it: there was no socket, or the server took no
    /// session over it.
    Failed { after_ms: u64, again: bool, why: FfiInterruption },
    /// The session ended, and the host did not ask for that.
    Ended { why: FfiInterruption },
}

impl From<ConnectionEvent> for FfiConnectionEvent {
    fn from(event: ConnectionEvent) -> FfiConnectionEvent {
        let ms = |time: Duration| time.as_millis() as u64;
        match event {
            ConnectionEvent::Opening { again } => FfiConnectionEvent::Opening { again },
            ConnectionEvent::Opened { after } => FfiConnectionEvent::Opened { after_ms: ms(after) },
            ConnectionEvent::Failed { after, again, why } => {
                FfiConnectionEvent::Failed { after_ms: ms(after), again, why: why.into() }
            }
            ConnectionEvent::Ended { why } => FfiConnectionEvent::Ended { why: why.into() },
        }
    }
}

/// Why a socket the host owns could not be opened, or failed.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiSocketFailure {
    pub cause: FfiCause,
    pub detail: String,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiConnectionHealth {
    pub state: FfiConnectionState,
    /// The socket is open (`Opened` or `Authenticated`).
    pub is_open: bool,
    /// Why nothing goes through, while nothing does: with `Errored`, and over
    /// an open socket while the server says it is asked too often. The host
    /// hears `connection_changed` when it begins, changes and ends.
    pub interruption: Option<FfiInterruption>,
    /// Messages that have arrived from the server, over every connection.
    pub arrived: u64,
    /// Those of them the store is done with. While they are fewer, it is at
    /// work on one: whoever waits for an answer can tell a server that says
    /// nothing from one whose answers are still being read.
    pub handled: u64,
    /// The newest transaction the server has said a result of this store's
    /// includes.
    pub processed_tx_id: Option<i64>,
}

/// A write the server refused, without its body.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiRefusedWrite {
    /// The store's number for the refusal: pass the last one of a page as
    /// `from` for the next page.
    pub id: i64,
    /// The id the write was made under: what `retry_failed` and
    /// `discard_failed` take.
    pub mutation_id: String,
    /// `permission-denied`, `invalid` or `refused`.
    pub kind: String,
    pub status: Option<u16>,
    pub server_type: Option<String>,
    pub message: String,
    pub created_at_ms: i64,
    pub refused_at_ms: i64,
    /// A later write the server took has set everything this one set.
    pub superseded: bool,
}

impl From<RefusedSummary> for FfiRefusedWrite {
    fn from(refused: RefusedSummary) -> Self {
        FfiRefusedWrite {
            id: refused.id,
            mutation_id: refused.event_id,
            kind: refused.kind.as_str().to_owned(),
            status: refused.status,
            server_type: refused.server_type,
            message: refused.message,
            created_at_ms: refused.created_at_ms,
            refused_at_ms: refused.refused_at_ms,
            superseded: refused.superseded,
        }
    }
}

/// What the server answered to a write that the store still holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiWriteAnswer {
    /// It took the write, as the transaction of this number when it said
    /// one. The write is held until every query's result has passed it.
    Accepted { tx_id: Option<i64> },
    /// It refused the write ([`FfiStore::failed_write`] has its words).
    Refused,
}

impl From<WriteAnswer> for FfiWriteAnswer {
    fn from(answer: WriteAnswer) -> FfiWriteAnswer {
        match answer {
            WriteAnswer::Accepted { tx_id } => FfiWriteAnswer::Accepted { tx_id },
            WriteAnswer::Refused => FfiWriteAnswer::Refused,
        }
    }
}

/// A write the store holds, as a host reads it back.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiWriteBody {
    /// The text the host made the write from, exactly as it gave it to
    /// [`FfiStore::transact_stored`]; for a write brought across from a
    /// Swift client's store, the body that store held (the whole stored
    /// write, its `transaction` among its members). `None` for a write made
    /// of chunks ([`FfiStore::transact`]): its steps are all there is.
    pub operations: Option<String>,
    /// The steps the write is sent as, JSON text, with each attribute the
    /// catalog has named as a host names it (`todos/title`).
    pub steps: String,
    pub created_at_ms: i64,
    /// `None` while it waits to be sent or answered.
    pub answer: Option<FfiWriteAnswer>,
}

impl From<HeldWrite> for FfiWriteBody {
    fn from(held: HeldWrite) -> FfiWriteBody {
        FfiWriteBody {
            operations: held.host_body,
            steps: held.steps,
            created_at_ms: held.created_at_ms,
            answer: held.answer.map(FfiWriteAnswer::from),
        }
    }
}

/// A write waiting in the line.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiPendingWrite {
    pub mutation_id: String,
    /// When it was made, in milliseconds since 1970.
    pub created_at_ms: i64,
    /// A server may have been given it, in this process or an earlier one:
    /// it cannot be taken back.
    pub offered: bool,
}

/// What [`FfiStore::discard_pending`] did with the writes it was named.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiTakenBack {
    /// Gone, oldest first.
    pub discarded: Vec<String>,
    /// Still in the line, oldest first: a server was given each.
    pub kept: Vec<String>,
    /// The subscriptions whose rows changed, lowest number first, each ready
    /// to be pulled now.
    pub changed: Vec<u64>,
}

/// Which end of the refusals a page starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiPageOrder {
    /// The refusal made last comes first.
    NewestFirst,
    /// The order they were refused in.
    OldestFirst,
}

/// What bringing a Swift client's store across did: counts and one digest,
/// nothing a store holds. Every write found is in exactly one of the `to_`
/// counts, `archived_only` or `already_held`.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiSwiftMigration {
    /// The store had been through a migration: this is that run's receipt,
    /// and this call read and wrote nothing.
    pub already_migrated: bool,
    pub migrated_at_ms: i64,
    pub duration_micros: u64,
    /// The size of the Swift file, without its log.
    pub source_bytes: u64,
    pub writes_found: u64,
    /// Writes the server had not answered.
    pub found_pending: u64,
    /// Writes the server refused.
    pub found_failed: u64,
    /// Writes the server accepted that the Swift client still held.
    pub found_confirmed: u64,
    /// Writes the Swift client had moved aside and still held.
    pub found_quarantined: u64,
    /// Writes it had moved aside and since dealt with.
    pub found_resolved_quarantined: u64,
    /// Writes in a state this build does not know.
    pub found_other: u64,
    /// Now in the outbox, to be sent, in the order they were made.
    pub to_outbox: u64,
    /// Now in the outbox as accepted.
    pub to_confirmed: u64,
    /// Now refusals.
    pub to_refused: u64,
    /// Held aside whole and never sent.
    pub to_quarantined: u64,
    /// Kept only as the bytes they were: nothing is left to send.
    pub archived_only: u64,
    /// Not copied: the store already held a write under that id.
    pub already_held: u64,
    /// Steps written, over every write.
    pub steps: u64,
    /// SHA-256 over every write read, in the order read.
    pub archive_sha256: String,
    /// The Swift file held one sign-in for this app, and it was copied.
    pub signed_in: bool,
    /// The store already had a signed-in user; it was kept.
    pub kept_existing_user: bool,
    pub local_ids: u64,
    pub sync_keys: u64,
    /// The last transaction the Swift client had processed.
    pub processed_tx_id: Option<i64>,
    /// Tables of the Swift file with rows that were left there.
    pub left_in_source: Vec<String>,
    /// Rows of the Swift catalog kept, each as it was stored.
    pub attributes: u64,
    /// Entities of the server's that the Swift client held, written to the
    /// device's copy by this run.
    pub older_entities: u64,
    /// The Swift file holds more rows, or more records of stored files,
    /// than a launch brings. The store opened over this one brings them
    /// behind its own work ([`FfiStore::older_rows_waiting`]).
    pub older_rows_waiting: bool,
    /// Records of stored files the Swift client held, written by this run.
    pub files: u64,
    /// The store this one was made in place of: the Swift client had used
    /// its own file since that one was made from it. It is kept, whole.
    pub set_aside: Option<FfiSetAside>,
    /// The Swift client is taking what the store holds beyond the Swift file
    /// back into it and did not finish ([`hand_back`]). That comes first:
    /// nothing was read or written.
    pub taking_back: bool,
}

/// A store put aside whole, beside the one made in its place. Nothing in it
/// was sent on.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiSetAside {
    /// Its file's name, in the same folder.
    pub file: String,
    pub bytes: u64,
    /// When it was made.
    pub migrated_at_ms: i64,
    /// Writes made over it that no server had answered.
    pub waiting: u64,
    /// Writes made over it that the server had refused.
    pub refused: u64,
}

impl From<SetAside> for FfiSetAside {
    fn from(aside: SetAside) -> FfiSetAside {
        FfiSetAside {
            file: aside.file,
            bytes: aside.bytes,
            migrated_at_ms: aside.migrated_at_ms,
            waiting: aside.waiting,
            refused: aside.refused,
        }
    }
}

impl From<SwiftMigration> for FfiSwiftMigration {
    fn from(done: SwiftMigration) -> FfiSwiftMigration {
        FfiSwiftMigration {
            already_migrated: done.already_migrated,
            migrated_at_ms: done.migrated_at_ms,
            duration_micros: done.duration_micros,
            source_bytes: done.source_bytes,
            writes_found: done.writes_found,
            found_pending: done.found_pending,
            found_failed: done.found_failed,
            found_confirmed: done.found_confirmed,
            found_quarantined: done.found_quarantined,
            found_resolved_quarantined: done.found_resolved_quarantined,
            found_other: done.found_other,
            to_outbox: done.to_outbox,
            to_confirmed: done.to_confirmed,
            to_refused: done.to_refused,
            to_quarantined: done.to_quarantined,
            archived_only: done.archived_only,
            already_held: done.already_held,
            steps: done.steps,
            archive_sha256: done.archive_sha256,
            signed_in: done.signed_in,
            kept_existing_user: done.kept_existing_user,
            local_ids: done.local_ids,
            sync_keys: done.sync_keys,
            processed_tx_id: done.processed_tx_id,
            left_in_source: done.left_in_source,
            attributes: done.attributes,
            older_entities: done.older_entities,
            older_rows_waiting: done.older_rows_waiting || done.older_files_waiting,
            files: done.files,
            set_aside: done.set_aside.map(FfiSetAside::from),
            taking_back: done.taking_back,
        }
    }
}

/// How many facts of an older store one turn brings into the device's copy:
/// a few milliseconds of the store's thread, between the client's own jobs.
const OLDER_ROWS_A_TURN: usize = 4_096;

/// Bring what only a Swift client's store holds into the store at
/// `rust_path`, making that file when it is new: the sign-in, the device's
/// ids, the sync position, and every write the server has not taken, in
/// the order they were made, with every refusal and every write held aside.
///
/// The rows that client held of the server's answers come across as the
/// device's own copy of each entity ([`FfiStore::device_read`]): here, for a
/// file of at most 50,000 facts; behind the store that is opened next, for a
/// larger one, which this call does not read (`older_rows_waiting`).
///
/// Call it before [`FfiStore::open`] on `rust_path`, at every launch, and
/// before anything in the process opens the Swift file to write. The Swift
/// file is opened to read only and is the same bytes after. Called again, it
/// copies and writes nothing and returns the first run's receipt
/// (`already_migrated`), even with the Swift file gone. A run that fails
/// leaves the store as it was.
///
/// When the Swift client used its own file since, the store at `rust_path`
/// knows nothing of that: it is put aside, whole, beside the new one
/// (`set_aside`), and the copy is made again.
///
/// `app_id` and `ws_uri` are those the store is opened with: the store is
/// made that app's on that server, and only that app's sign-in is taken.
#[uniffi::export]
pub fn migrate_from_swift_sqlite(
    swift_path: String,
    rust_path: String,
    app_id: String,
    ws_uri: String,
) -> Result<FfiSwiftMigration, FfiError> {
    let origin = ConnectionConfig::anonymous(&app_id)
        .with_ws_uri(&ws_uri)
        .api_uri();
    Ok(persist::migrate_from_swift_sqlite_for(&swift_path, &rust_path, &app_id, &origin)?.into())
}

/// What laying a peer's frame over a result did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct FfiPeerApplied {
    /// Rows in the frame.
    pub rows: u32,
    /// Of them, entities the result did not hold.
    pub added: u32,
    /// Of them, entities taken out of the result.
    pub removed: u32,
    /// The result's version with the frame over it.
    pub version: i64,
    pub frame_bytes: u64,
}

/// An entity of a result read through a peer's frames.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiPeerRow {
    pub entity: Vec<u8>,
    pub data: Vec<u8>,
}

/// The settings the store's connection runs with, read back from SQLite:
/// what was asked for is not always what a file, or a system's SQLite,
/// allows.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiStoreSettings {
    /// `wal` for a store that is a file.
    pub journal_mode: String,
    /// 1 is NORMAL, 2 is FULL.
    pub synchronous: i64,
    /// Pages of the log written before a checkpoint.
    pub wal_autocheckpoint: i64,
    /// Whether a checkpoint asks the drive to write what it holds.
    pub checkpoint_fullfsync: bool,
    /// The page cache: negative is KiB, positive is pages.
    pub cache_size: i64,
    /// Bytes in a page of this file.
    pub page_size: i64,
    /// The SQLite the store runs on: the one compiled in, or the system's.
    pub sqlite_version: String,
}

/// What the client's own socket has carried since the store was opened,
/// over every connection it made. A socket the host owns is the host's to
/// count: these stay at zero for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, uniffi::Record)]
pub struct FfiSocketTotals {
    /// The newest connection's server agreed to compress each message.
    pub compressed: bool,
    /// Bytes of WebSocket frames read from the network, headers and
    /// payloads as they were carried (under TLS, before it).
    pub wire_bytes_in: u64,
    /// The same for the frames the client wrote.
    pub wire_bytes_out: u64,
    /// Bytes of the server's text messages as they were read: inflated,
    /// when they came compressed.
    pub text_bytes_in: u64,
    /// Bytes of the client's text messages before they were compressed.
    pub text_bytes_out: u64,
}

/// Some messages of the client's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct FfiCarried {
    pub messages: u64,
    /// Bytes of their text, before it is compressed and after it is inflated.
    pub bytes: u64,
}

/// What went over the wire since the store was opened, over every connection
/// it made and whoever owned the socket ([`instant_client::Traffic`]).
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiTraffic {
    /// By the messages' `op`.
    pub sent: HashMap<String, FfiCarried>,
    /// By the messages' `op`.
    pub received: HashMap<String, FfiCarried>,
    /// What the answers to each question took, by the question's shape: its
    /// namespaces, page sizes and the attributes it tests, and none of the
    /// values it compares.
    pub answers: HashMap<String, FfiCarried>,
}

/// What some of the client's work wrote to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct FfiWritten {
    /// Transactions that could write, kept or undone.
    pub transactions: u64,
    /// Pages SQLite wrote for them: 4,096 bytes each in a file the client
    /// made.
    pub pages: u64,
}

/// What crossed the boundary since the store was opened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, uniffi::Record)]
pub struct FfiTelemetry {
    /// Calls and signals in both directions: `calls_in + signals_out`.
    pub crossings: u64,
    pub calls_in: u64,
    pub signals_out: u64,
    /// Bytes the host handed in: writes and fed frames.
    pub bytes_in: u64,
    /// Bytes written into the host's buffers: patches and drained frames.
    pub bytes_out: u64,
    /// Rows written into patches, nested rows included.
    pub rows_encoded: u64,
    pub patches_whole: u64,
    pub patches_delta: u64,
    /// Pulls that restated every row because the host named a version the
    /// client could not patch from.
    pub whole_fallbacks: u64,
    /// Time spent writing patches, in nanoseconds.
    pub encode_ns: u64,
}

#[derive(Default)]
struct Counters {
    calls_in: AtomicU64,
    signals_out: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    rows_encoded: AtomicU64,
    patches_whole: AtomicU64,
    patches_delta: AtomicU64,
    encode_ns: AtomicU64,
}

/// The host's signals, counted on the way out.
struct Signals {
    host: Arc<dyn FfiSignals>,
    counters: Arc<Counters>,
    /// What the connection did and the host has not heard yet. It is told
    /// under this lock, so in its order, whichever of the two comes for it.
    connection: Mutex<Option<mpsc::UnboundedReceiver<ConnectionEvent>>>,
}

impl Signals {
    fn out(&self) -> &dyn FfiSignals {
        self.count_out();
        &*self.host
    }

    /// One more call goes out to the host.
    fn count_out(&self) {
        self.counters.signals_out.fetch_add(1, Ordering::Relaxed);
    }

    /// Tell what the connection did until now.
    fn tell_what_it_did(&self) {
        if let Some(told) = lock(&self.connection).as_mut() {
            while let Ok(event) = told.try_recv() {
                self.out().connection_event(event.into());
            }
        }
    }

    /// Tell what the connection does, each as it comes, until it does no more.
    async fn tell_of_the_connection(&self) {
        std::future::poll_fn(|cx| {
            let mut connection = lock(&self.connection);
            let Some(told) = connection.as_mut() else { return Poll::Ready(()) };
            while let Some(event) = ready!(told.poll_recv(cx)) {
                self.out().connection_event(event.into());
            }
            Poll::Ready(())
        })
        .await
    }
}

impl HostSocketDriver for Signals {
    fn open(&self, connection: u64, uri: &str, max_message_size: u64) {
        self.tell_what_it_did();
        self.out()
            .host_open(connection, uri.to_owned(), max_message_size);
    }

    fn wake(&self) {
        self.out().host_wake();
    }
}

struct Subscription {
    log: PatchLog,
    /// A patch the host's buffer was too small for, kept for its retry:
    /// the `since` it answers, and its bytes.
    held: Option<(u64, u64, Vec<u8>)>,
    stop: Option<oneshot::Sender<()>>,
    /// The query's results, once the client has the query.
    results: Option<watch::Receiver<QueryState>>,
    query: serde_json::Value,
    /// The query's first top-level name: whose page the server's page info
    /// is read for ([`FfiStore::page_info`]).
    key: Option<String>,
    /// What the client keeps it under, of a list that the host's keeper keeps
    /// ([`FfiStore::follow`]).
    list: Option<String>,
    opening: Opening,
}

/// A subscription's own task opens its question in the client. It may come to
/// that late, and it may read what the store held of it first.
#[derive(Clone)]
struct Opening(watch::Receiver<bool>);

impl Opening {
    async fn is_over(mut self) {
        // Ended without a word: the store is closing, and nothing is open.
        let _ = self.0.wait_for(|is_open| *is_open).await;
    }
}

impl Subscription {
    /// Take what the query shows now. Returns whether that is news.
    ///
    /// Whoever wants the newest calls this, under the lock every
    /// subscription is under: a write before it returns, an answer that is
    /// waited for, and the subscription's own task at each change. So none
    /// of them brings a result back that another has moved on from.
    fn look(&mut self) -> bool {
        match self.results.as_ref().map(|results| results.borrow().clone()) {
            None | Some(QueryState::Loading) => false,
            Some(QueryState::Data(data)) => self.log.advance(data),
            Some(QueryState::Error(why)) => self.log.advance(QueryData::failed(why)),
        }
    }
}

/// A question whose reader is still to be told what came of it.
struct Question {
    reader: Arc<dyn FfiAnswerReader>,
    /// Dropped with it, and that gives it up in the client.
    _is_wanted: oneshot::Sender<()>,
}

/// Tell the reader of a question, unless it has given up or was told.
fn tell(shared: &Mutex<Shared>, question: u64, answer: impl FnOnce() -> FfiAnswer) {
    let asked = lock(shared).questions.remove(&question);
    if let Some(asked) = asked {
        asked.reader.answered(answer());
    }
}

#[derive(Default)]
struct Shared {
    subscriptions: HashMap<u64, Subscription>,
    /// Counts the questions asked once too.
    next_subscription: u64,
    questions: HashMap<u64, Question>,
    /// Host commands taken from the client and not yet handed to the host.
    host_commands: VecDeque<HostCommand>,
    scratch: Vec<u8>,
    /// The rooms joined through [`FfiStore::join_room`], by type and id,
    /// each with what stops its listener.
    rooms: HashMap<(String, String), oneshot::Sender<()>>,
    /// What ends each watch of a query's rows ([`FfiStore::watch_rows`]).
    row_watches: HashMap<u64, oneshot::Sender<()>>,
}

/// One client over one store on disk.
#[derive(uniffi::Object)]
pub struct FfiStore {
    runtime: RwLock<Option<Runtime>>,
    /// Hears what is said inside a call of the host's, on the host's thread.
    log: tracing::Dispatch,
    reactor: Arc<Reactor>,
    durable: Durable,
    signals: Arc<Signals>,
    counters: Arc<Counters>,
    host: Option<HostSockets>,
    shared: Arc<Mutex<Shared>>,
    unanswered: watch::Receiver<usize>,
    started: AtomicBool,
    /// `close` stopped the client. It ends its queries and its unsent
    /// requests when it stops, so it does not start a second time.
    stopped: AtomicBool,
    whole_only: bool,
    /// The results a peer's frames were laid over, by the query's name in
    /// the store. Held for the length of each peer call, so two calls on
    /// one result are one after the other.
    peers: Mutex<HashMap<String, PeerView>>,
    /// Every record of stored files an older store held is in: a call about
    /// files need not look again.
    files_brought: AtomicBool,
}

fn lock<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while it holds one of these locks; a poisoned one still
    // guards a state that is whole.
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn no_subscription(subscription: u64) -> FfiError {
    FfiError::BadInput { message: format!("no subscription is numbered {subscription}") }
}

/// Ends when `given_up` hears that nobody waits, or its sender is gone.
async fn over(given_up: oneshot::Receiver<()>) {
    let _ = given_up.await;
}

/// An InstaQL query given as JSON text, and the first of its top-level names
/// in their order: the one a page's info is told of.
fn read_query(json: &str) -> Result<(serde_json::Value, Option<String>), FfiError> {
    let query: serde_json::Value = serde_json::from_str(json).map_err(|e| FfiError::BadInput {
        message: format!("the query is not JSON: {e}"),
    })?;
    let Some(forms) = query.as_object() else {
        return Err(FfiError::BadInput { message: "a query is a JSON object".to_owned() });
    };
    let first = forms.keys().filter(|name| !name.starts_with("$$")).min().cloned();
    Ok((query, first))
}

impl FfiStore {
    fn called(&self) {
        self.counters.calls_in.fetch_add(1, Ordering::Relaxed);
    }

    /// Run `work` on the client's runtime and wait for it. Refused from one
    /// of the runtime's own threads (inside a signal): a signal must
    /// return, and the host calls back from a thread of its own.
    fn block<T>(&self, work: impl Future<Output = T>) -> Result<T, FfiError> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(FfiError::Unavailable {
                message: "called from inside a signal; call from a thread of the host's".to_owned(),
            });
        }
        let runtime = self
            .runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match runtime.as_ref() {
            Some(runtime) => Ok(tracing::dispatcher::with_default(&self.log, || runtime.block_on(work))),
            None => Err(FfiError::Unavailable {
                message: "the store is closed".to_owned(),
            }),
        }
    }

    /// Start `work` on the client's runtime. Dropped when the store is
    /// closed.
    fn spawn(&self, work: impl Future<Output = ()> + Send + 'static) {
        let runtime = self
            .runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(runtime) = runtime.as_ref() {
            runtime.spawn(work);
        }
    }

    /// Open a query, or a list that is followed, the way `opens` has the
    /// client do it, and tell the host each time there is news of it.
    fn show<Opening>(
        &self,
        query_json: &str,
        is_followed: bool,
        opens: impl FnOnce(Arc<Reactor>, serde_json::Value) -> Opening + Send + 'static,
    ) -> Result<u64, FfiError>
    where
        Opening: Future<Output = watch::Receiver<QueryState>> + Send + 'static,
    {
        self.alive()?;
        let (query, key) = read_query(query_json)?;
        let (stop, mut stopped) = oneshot::channel();
        let (opened, is_open) = watch::channel(false);
        let subscription = {
            let mut shared = lock(&self.shared);
            shared.next_subscription += 1;
            let subscription = shared.next_subscription;
            shared.subscriptions.insert(
                subscription,
                Subscription {
                    log: if self.whole_only {
                        PatchLog::whole_only()
                    } else {
                        PatchLog::new()
                    },
                    held: None,
                    stop: Some(stop),
                    results: None,
                    query: query.clone(),
                    key,
                    list: is_followed.then(|| instant_client::query_hash(&query)),
                    opening: Opening(is_open),
                },
            );
            subscription
        };
        let (reactor, shared, signals) = (
            self.reactor.clone(),
            self.shared.clone(),
            self.signals.clone(),
        );
        self.spawn(async move {
            let mut results = opens(reactor.clone(), query.clone()).await;
            if let Some(held) = lock(&shared).subscriptions.get_mut(&subscription) {
                held.results = Some(results.clone());
            }
            opened.send_replace(true);
            loop {
                // What comes after this is another change.
                results.mark_unchanged();
                let changed = match lock(&shared).subscriptions.get_mut(&subscription) {
                    Some(held) => held.look(),
                    None => break,
                };
                if changed {
                    signals.out().query_changed(subscription);
                }
                tokio::select! {
                    _ = &mut stopped => break,
                    more = results.changed() => {
                        if more.is_err() {
                            break;
                        }
                    }
                }
            }
            reactor.unsubscribe(&query).await;
        });
        Ok(subscription)
    }

    /// Keep `reader` until it is told, and start `work`, which tells it. It is
    /// given the question's number, and what ends when nobody waits for the
    /// answer any more.
    fn ask<Work>(
        &self,
        reader: Arc<dyn FfiAnswerReader>,
        work: impl FnOnce(u64, oneshot::Receiver<()>) -> Work,
    ) -> Result<u64, FfiError>
    where
        Work: Future<Output = ()> + Send + 'static,
    {
        let (is_wanted, given_up) = oneshot::channel();
        let question = {
            let mut shared = lock(&self.shared);
            shared.next_subscription += 1;
            let question = shared.next_subscription;
            shared.questions.insert(question, Question { reader, _is_wanted: is_wanted });
            question
        };
        self.spawn(work(question, given_up));
        // Closed in the meantime: `close` told the reader, or this call fails
        // and nobody does.
        if let Err(closed) = self.alive() {
            if lock(&self.shared).questions.remove(&question).is_some() {
                return Err(closed);
            }
        }
        Ok(question)
    }

    /// Refuse when the store is closed.
    fn alive(&self) -> Result<(), FfiError> {
        let runtime = self
            .runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match runtime.as_ref() {
            Some(_) => Ok(()),
            None => Err(FfiError::Unavailable {
                message: "the store is closed".to_owned(),
            }),
        }
    }

    /// Before a call about stored files: every record an older store held
    /// is brought first, so the call is answered from all of them. Once
    /// they are in, this is one flag read.
    fn older_files(&self) -> Result<(), FfiError> {
        if self.files_brought.load(Ordering::Acquire) {
            return Ok(());
        }
        self.block(self.reactor.older_files_brought())?
            .map_err(store_error)?;
        self.files_brought.store(true, Ordering::Release);
        Ok(())
    }

    /// The version each subscription is at.
    fn versions(&self) -> HashMap<u64, u64> {
        lock(&self.shared)
            .subscriptions
            .iter()
            .map(|(subscription, held)| (*subscription, held.log.version()))
            .collect()
    }

    /// Take, for every subscription, the result its query shows now, and
    /// say which are past the version `before` has for them, lowest number
    /// first. The subscription's own task finds the same result after and
    /// has nothing to announce.
    fn shown_since(&self, before: &HashMap<u64, u64>) -> Vec<u64> {
        let mut shared = lock(&self.shared);
        let mut changed = Vec::new();
        for (subscription, held) in shared.subscriptions.iter_mut() {
            held.look();
            if before
                .get(subscription)
                .is_some_and(|was| held.log.version() > *was)
            {
                changed.push(*subscription);
            }
        }
        changed.sort_unstable();
        changed
    }

    /// Run `work` on the view of the result kept for `query_json`, holding
    /// it between calls. A view the store has moved on from (the server
    /// restated the result, or it was removed) is made again from the
    /// store, without the frames that were laid over it and not kept.
    fn with_peer_view<T: Send + 'static>(
        &self,
        query_json: &str,
        work: impl FnOnce(
                &mut instant_client::persist::Tx<'_>,
                &mut PeerView,
            ) -> instant_client::persist::Result<T>
            + Send
            + 'static,
        write: bool,
    ) -> Result<T, FfiError> {
        let hash = instant_client::query_hash(&read_query(query_json)?.0);
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // The job works on a copy (the frames themselves are shared, not
        // copied): the view held here changes only when the job succeeds.
        let held = peers.get(&hash).cloned();
        let name = hash.clone();
        let job = move |tx: &mut instant_client::persist::Tx<'_>| {
            let standing = match held {
                Some(view) if tx.peer_view_stands(&view)? => Some(view),
                _ => tx.peer_view(&name)?,
            };
            let Some(mut view) = standing else {
                return Ok(None);
            };
            match work(tx, &mut view) {
                Ok(done) => Ok(Some(Ok((view, done)))),
                // What the caller handed in was refused: nothing changed.
                Err(instant_client::persist::Error::Invariant(why)) if !write => Ok(Some(Err(why))),
                // Anything else fails the job, and a write is undone whole.
                Err(error) => Err(error),
            }
        };
        let ran = if write {
            self.block(self.durable.run(job))?
        } else {
            self.block(self.durable.read(job))?
        };
        match ran.map_err(store_error)? {
            None => Err(FfiError::NotReady {
                message: "the store holds no result for this query".to_owned(),
            }),
            Some(Ok((view, done))) => {
                peers.insert(hash, view);
                Ok(done)
            }
            Some(Err(message)) => Err(FfiError::BadInput { message }),
        }
    }

    /// Tell the host the server's answer to `queued`, when it comes.
    fn tell_the_answer_to(&self, mutation_id: String, queued: QueuedWrite) {
        let signals = self.signals.clone();
        self.spawn(async move {
            let state = FfiMutationState::of(queued.confirmed().await);
            signals.out().mutation_changed(mutation_id, state);
        });
    }
}

impl FfiMutationState {
    fn of(outcome: instant_client::Result<Option<i64>>) -> FfiMutationState {
        match outcome {
            Ok(tx_id) => FfiMutationState::Accepted { tx_id },
            Err(instant_client::ClientError::ConnectionClosed) => FfiMutationState::Unanswered,
            Err(instant_client::ClientError::TakenBack) => FfiMutationState::TakenBack,
            Err(instant_client::ClientError::Refused(refusal)) => {
                FfiMutationState::Refused { refusal: (*refusal).into() }
            }
            // Nothing else comes of a write. Should something, it is told in
            // its own words.
            Err(other) => FfiMutationState::Refused {
                refusal: FfiRefusal { message: other.to_string(), ..FfiRefusal::default() },
            },
        }
    }
}

#[uniffi::export]
impl FfiStore {
    /// Open the store and the client over it. Nothing is sent and no socket
    /// is opened until [`FfiStore::connect`]. What the store holds is read
    /// back before this returns: the writes the last process did not see
    /// answered are in the outbox again, and the catalog is there.
    #[uniffi::constructor]
    pub fn open(
        options: FfiOpenOptions,
        signals: Arc<dyn FfiSignals>,
    ) -> Result<Arc<FfiStore>, FfiError> {
        if options.transport == FfiTransportMode::RustSocket && !cfg!(feature = "rust-socket") {
            return Err(FfiError::Unavailable {
                message: "this build has no socket of its own; open with host_transport".to_owned(),
            });
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(FfiError::Unavailable {
                message: "opened from inside a tokio runtime; open from a thread of the host's"
                    .to_owned(),
            });
        }
        let counters = Arc::new(Counters::default());
        let signals = Arc::new(Signals {
            host: signals,
            counters: counters.clone(),
            connection: Mutex::default(),
        });
        let log = log::listening({
            let signals = signals.clone();
            move |line| signals.out().said(line)
        });
        // To the end of this call. The store's thread, started in it, is
        // heard by whoever hears this one.
        let _heard = tracing::dispatcher::set_default(&log);
        let threads = match options.runtime_threads {
            0 => 2,
            n => n as usize,
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("instant-client")
            .on_thread_start({
                let log = log.clone();
                move || log::hear_this_thread(&log)
            })
            .enable_all()
            .build()
            .map_err(|e| FfiError::Unavailable {
                message: format!("the client's runtime did not start: {e}"),
            })?;

        let path = PathBuf::from(&options.sqlite_path);
        let durable = Durable::open(
            &path,
            DurableOptions {
                durability: match options.durability {
                    FfiDurability::Normal => Durability::Normal,
                    FfiDurability::Full => Durability::Full,
                },
                refused: if options.retire_superseded_refusals {
                    Retention::KeepNewest {
                        rows: 0,
                        when_full: WhenFull::RetireSuperseded,
                    }
                } else {
                    Retention::KeepAll
                },
                vfs: options.sqlite_vfs.clone(),
                ..DurableOptions::default()
            },
        )
        .map_err(|e| FfiError::Store {
            message: format!("could not open the store at {}: {e}", path.display()),
        })?;

        let host = (options.transport == FfiTransportMode::HostTransport)
            .then(|| HostSockets::new(signals.clone() as Arc<dyn HostSocketDriver>));

        let mut config = ConnectionConfig::anonymous(&options.app_id).with_ws_uri(&options.ws_uri);
        config.refresh_token = options.refresh_token.clone();
        let declared = declared_catalog(options.declared_attrs.as_deref())?;
        let mut client_options = ClientOptions::default()
            .with_refresh_delta(options.refresh_delta)
            .with_compression(options.socket_compression)
            .with_local_answers(options.local_answers);
        if options.reconnect_base_ms != 0 && options.reconnect_max_ms != 0 {
            client_options = client_options.with_backoff(
                Duration::from_millis(options.reconnect_base_ms.into()),
                Duration::from_millis(options.reconnect_max_ms.into()),
            );
        }
        if options.connect_timeout_ms != 0 {
            let limit = Duration::from_millis(options.connect_timeout_ms.into());
            client_options = client_options.with_connect_timeout(limit);
        }
        if let Some(host) = &host {
            client_options = client_options.with_host_sockets(host.clone());
        }
        let (reactor, unanswered, mut earlier) = runtime
            .block_on(async {
                let reactor = Reactor::open(config, client_options, durable.clone()).await?;
                if let Some(declared) = declared {
                    reactor.declare_attrs(declared).await;
                }
                let unanswered = reactor.subscribe_unanswered_writes().await;
                let earlier = reactor.earlier_answers().await;
                Ok::<_, instant_client::ClientError>((reactor, unanswered, earlier))
            })
            .map_err(|e| FfiError::Store {
                message: format!("could not open the client over {}: {e}", path.display()),
            })?;
        let reactor = Arc::new(reactor);

        // What an older store held and a launch did not bring, behind
        // everything else. A turn that fails is taken again at the next
        // open: what it read was not written.
        let older = reactor.clone();
        runtime.spawn(async move {
            // The client logs a failure: nobody waits here to be told.
            let _ = older.bring_older_rows(OLDER_ROWS_A_TURN).await;
        });

        // The writes an earlier process made, each as it is answered: this
        // process's own are followed one by one.
        let on_answer = signals.clone();
        runtime.spawn(async move {
            while let Some(answer) = earlier.recv().await {
                on_answer
                    .out()
                    .mutation_changed(answer.event_id, FfiMutationState::of(answer.outcome));
            }
        });

        // What the connection does, its state and the outbox's size, as
        // signals.
        *lock(&signals.connection) = reactor.connection_events();
        let on_event = signals.clone();
        runtime.spawn(async move { on_event.tell_of_the_connection().await });
        let mut status = reactor.subscribe_connection_status();
        let on_status = signals.clone();
        runtime.spawn(async move {
            while status.changed().await.is_ok() {
                status.borrow_and_update();
                on_status.out().connection_changed();
            }
        });
        let mut outbox = unanswered.clone();
        let on_outbox = signals.clone();
        runtime.spawn(async move {
            while outbox.changed().await.is_ok() {
                let now = *outbox.borrow_and_update();
                on_outbox.out().outbox_changed(now as u64);
            }
        });

        Ok(Arc::new(FfiStore {
            runtime: RwLock::new(Some(runtime)),
            log,
            reactor,
            durable,
            signals,
            counters,
            host,
            shared: Arc::new(Mutex::new(Shared::default())),
            unanswered,
            started: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            whole_only: options.emit_whole_result,
            peers: Mutex::new(HashMap::new()),
            files_brought: AtomicBool::new(false),
        }))
    }

    /// Stop the client and let go of the store: its file is closed when this
    /// returns. Every later call that can fail fails with `Unavailable`; a
    /// pull finds nothing. Writes the server has not answered stay on disk
    /// for the next process.
    pub fn close(&self) {
        self.called();
        if self.started.load(Ordering::SeqCst) && !self.stopped.swap(true, Ordering::SeqCst) {
            let _ = self.block(self.reactor.stop());
        }
        let _ = self.block(self.durable.close());
        let mut runtime = self
            .runtime
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(runtime) = runtime.take() {
            runtime.shutdown_background();
        }
        let mut shared = lock(&self.shared);
        shared.subscriptions.clear();
        shared.row_watches.clear();
        shared.host_commands.clear();
        let unanswered = std::mem::take(&mut shared.questions);
        drop(shared);
        for question in unanswered.into_values() {
            question.reader.answered(FfiAnswer::Closed);
        }
    }

    // -- the connection ------------------------------------------------------

    /// Start connecting. Returns at once; the connection is made, and made
    /// again after a cut, behind it. The host hears each change. After
    /// `disconnect` it connects again: every subscription is asked for
    /// again and every write the server has not answered is sent.
    pub fn connect(&self) -> Result<(), FfiError> {
        self.called();
        self.alive()?;
        self.reactor.resume();
        if self.started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let started = self.block(self.reactor.start())?;
        started.map_err(|e| {
            self.started.store(false, Ordering::SeqCst);
            FfiError::Connection {
                message: e.to_string(),
            }
        })
    }

    /// Close the socket and stop reconnecting, until `connect` is called
    /// again. Nothing is given up: every subscription stays, showing the
    /// rows it has, and a write the server has not answered stays in the
    /// outbox, as does one made while disconnected; the next connection
    /// sends them. Returns when the socket is closed and what came over it is
    /// on disk, for a host that goes away after it, and when the host has
    /// heard all that the connection did.
    pub fn disconnect(&self) -> Result<(), FfiError> {
        self.called();
        if self.alive().is_err() {
            // A closed store holds no socket.
            return Ok(());
        }
        self.block(async {
            self.reactor.pause().await;
            // A read comes after every write sent before it, and writes
            // nothing. What the store could not keep it has said already.
            let _ = self.durable.read(|_| Ok(())).await;
        })?;
        self.signals.tell_what_it_did();
        Ok(())
    }

    /// Say whether the device has a route to the network, whenever that
    /// changes. Without one no connection is attempted; the moment there is
    /// one again it is, whatever was left to wait. An open session is left
    /// alone. Taken to be there until the host says otherwise.
    pub fn network_route(&self, there: bool) {
        self.called();
        self.reactor.set_route(there);
    }

    /// Say that the device reaches the network another way than before, as a
    /// phone that leaves its Wi-Fi does. A connection that is still being
    /// made begins again at once; an open session is left alone.
    pub fn network_rerouted(&self) {
        self.called();
        self.reactor.reroute();
    }

    /// Let go of the open socket and make another at once: the host knows a
    /// better route than the one it was made over. Nothing is given up, and
    /// without an open socket nothing is done.
    pub fn reconnect(&self) {
        self.called();
        self.reactor.reconnect();
    }

    pub fn connection_health(&self) -> FfiConnectionHealth {
        self.called();
        if !self.started.load(Ordering::SeqCst)
            || self.stopped.load(Ordering::SeqCst)
            || self.alive().is_err()
        {
            return FfiConnectionHealth {
                state: FfiConnectionState::Idle,
                is_open: false,
                interruption: None,
                arrived: 0,
                handled: 0,
                processed_tx_id: None,
            };
        }
        let state = match self.reactor.connection_status() {
            ConnectionStatus::Connecting => FfiConnectionState::Connecting,
            ConnectionStatus::Opened => FfiConnectionState::Opened,
            ConnectionStatus::Authenticated => FfiConnectionState::Authenticated,
            ConnectionStatus::Closed => FfiConnectionState::Closed,
            ConnectionStatus::Errored(_) => FfiConnectionState::Errored,
        };
        let progress = self.reactor.progress();
        FfiConnectionHealth {
            state,
            is_open: matches!(
                state,
                FfiConnectionState::Opened | FfiConnectionState::Authenticated
            ),
            interruption: self.reactor.interruption().map(FfiInterruption::from),
            arrived: progress.arrived,
            handled: progress.handled,
            processed_tx_id: progress.processed_tx_id,
        }
    }

    // -- queries -------------------------------------------------------------

    /// Subscribe to an InstaQL query, given as JSON text
    /// (`{"todos": {"$": {"where": {..}}}}`). Returns the subscription's
    /// number at once. The rows the store holds for the query are shown
    /// first, then the server's; the host hears each with `query_changed`
    /// and reads it with [`FfiStore::pull_patch`].
    pub fn subscribe(&self, query_json: String) -> Result<u64, FfiError> {
        self.called();
        self.show(&query_json, false, |reactor, query| async move { reactor.subscribe(query).await })
    }

    /// End a subscription. Its number is not used again.
    pub fn unsubscribe(&self, subscription: u64) {
        self.called();
        let gone = lock(&self.shared).subscriptions.remove(&subscription);
        if let Some(stop) = gone.and_then(|mut gone| gone.stop.take()) {
            let _ = stop.send(());
        }
    }

    /// Ask the server a question once, in InstaQL as JSON text. Returns the
    /// question's number at once; `reader` is told what came of it, one time.
    ///
    /// The answer is the server's alone: no write that waits here is laid
    /// over it. And nothing of it is kept: its rows do not join the device's
    /// copy, no result is stored for it, and no stored one goes to make room
    /// for it. Whoever asks the same at once shares the answer, and so does a
    /// subscription to it.
    ///
    /// It waits for as long as the answer takes, without a connection for
    /// the next one. A host with less patience gives it up
    /// ([`FfiStore::give_up_answer`]).
    pub fn answer_once(&self, query_json: String, reader: Arc<dyn FfiAnswerReader>) -> Result<u64, FfiError> {
        self.called();
        self.alive()?;
        let (query, key) = read_query(&query_json)?;
        let (reactor, shared) = (self.reactor.clone(), self.shared.clone());
        self.ask(reader, move |question, given_up| async move {
            let answered = reactor.answer_once(&query, over(given_up)).await;
            tell(&shared, question, || FfiAnswer::of(answered, key.as_deref(), ServerAnswer::entities));
        })
    }

    /// Wait for the server's word on a subscription's question: what it says
    /// over the connection that is open now, or over the next one. Returns
    /// the question's number at once; `reader` is told one time, as by
    /// [`FfiStore::answer_once`].
    ///
    /// ```text
    ///   answered over this connection     ─▶ told at once
    ///   its answer is on the way          ─▶ told when it comes
    ///   answered over an earlier one      ─▶ told what this one brings
    ///   the server failed or refused it   ─▶ it is asked again now, and
    ///                                        told what comes of that
    /// ```
    ///
    /// The reader is handed no rows. The subscription holds the answer by
    /// then, with this client's unanswered writes laid over it as ever, for
    /// the host to pull. A host with less patience gives it up
    /// ([`FfiStore::give_up_answer`]); the subscription goes on.
    pub fn when_answered(&self, subscription: u64, reader: Arc<dyn FfiAnswerReader>) -> Result<u64, FfiError> {
        self.called();
        self.alive()?;
        let (query, key, opening) = lock(&self.shared)
            .subscriptions
            .get(&subscription)
            .map(|held| (held.query.clone(), held.key.clone(), held.opening.clone()))
            .ok_or_else(|| no_subscription(subscription))?;
        let (reactor, shared, signals) = (self.reactor.clone(), self.shared.clone(), self.signals.clone());
        self.ask(reader, move |question, given_up| async move {
            // The answer is the subscription's when it is the one that asks.
            // Were the question opened here first, it would be closed here
            // too, and asked anew when the subscription comes to it: what a
            // question shows before its answer would cover this one.
            opening.is_over().await;
            // The subscription may end meanwhile. It is open for as long as
            // this waits.
            reactor.subscribe(query.clone()).await;
            let answered = reactor.answer_once(&query, over(given_up)).await;
            let is_news = lock(&shared).subscriptions.get_mut(&subscription).is_some_and(Subscription::look);
            if is_news {
                signals.out().query_changed(subscription);
            }
            tell(&shared, question, || FfiAnswer::of(answered, key.as_deref(), |_| Vec::new()));
            reactor.unsubscribe(&query).await;
        })
    }

    /// Nobody waits for the answer to this question any more: its reader
    /// hears nothing. Nothing happens when it was told already.
    pub fn give_up_answer(&self, question: u64) {
        self.called();
        let given_up = lock(&self.shared).questions.remove(&question);
        drop(given_up);
    }

    // -- writes --------------------------------------------------------------

    /// Make a write from the chunks in `writes` ([`wire`]'s `ITX1`), under
    /// the id `mutation_id` (new, and the host's to choose: a UUID).
    ///
    /// Returns when the write is on disk, shown over every query's rows,
    /// and sent or waiting for a connection: the subscriptions whose rows
    /// it changed, lowest number first, each ready to be pulled now. (One
    /// that changed for another reason in the same moment is among them.)
    /// The server's answer comes later, as `mutation_changed` with the
    /// same id. Fails, keeping nothing, when the store could not take it.
    pub fn transact(&self, mutation_id: String, writes: &[u8]) -> Result<Vec<u64>, FfiError> {
        self.called();
        self.counters
            .bytes_in
            .fetch_add(writes.len() as u64, Ordering::Relaxed);
        let chunks =
            wire::decode_writes(writes).map_err(|message| FfiError::BadInput { message })?;
        let before = self.versions();
        let queued = self
            .block(self.reactor.enqueue_chunks_as(mutation_id.clone(), &chunks))?
            .map_err(|e| match e {
                instant_client::ClientError::AttrsNotReady => FfiError::NotReady {
                    message: "the client holds no attribute catalog yet: connect once first"
                        .to_owned(),
                },
                other => store_error(other),
            })?;
        self.tell_the_answer_to(mutation_id, queued);
        Ok(self.shown_since(&before))
    }

    /// [`FfiStore::transact`] for a write given as the Swift client codes
    /// one: `operations_json` is the JSON of that client's operations
    /// (`[{"insert":{"_0":{"attributeID":"todos/title", ..}}}, ..]`), every
    /// kind it has (inserts, merges, retractions, deletes, writes addressed
    /// by a lookup, guards that an entity exists or is missing, rule
    /// parameters).
    ///
    /// It is read by the reading a migration gives a stored write
    /// ([`migrate_from_swift_sqlite`]), so it is sent as that client would
    /// send it. It needs no catalog: made before the first connection, it
    /// waits on disk naming its attributes as the host does, and is given the
    /// server's ids when a session opens. One that names an attribute the
    /// server does not have yet waits, shown, until it has. The text is kept
    /// beside the write until the write is done with
    /// ([`FfiStore::write_body`]).
    ///
    /// Fails with `BadInput`, keeping nothing, when the text is not such a
    /// list in full.
    ///
    /// `created_at_ms` is when the host says it was made, in milliseconds
    /// since 1970: the writes no server was given are sent, and shown one
    /// over the other, in the order they were made in. Without it, it is
    /// made now, after every other. One that sets every field the last one
    /// waiting sets, of the same row, takes that one's place; what comes of
    /// it is told under both ids.
    #[uniffi::method(default(created_at_ms = None))]
    pub fn transact_stored(
        &self,
        mutation_id: String,
        operations_json: String,
        created_at_ms: Option<i64>,
    ) -> Result<Vec<u64>, FfiError> {
        self.called();
        self.counters
            .bytes_in
            .fetch_add(operations_json.len() as u64, Ordering::Relaxed);
        let steps = instant_client::persist::swift_operations_steps(&operations_json)
            .and_then(|steps| {
                instant_client::persist::read_steps(&steps)
                    .ok_or_else(|| "the write's steps are not JSON".to_owned())
            })
            .map_err(|message| FfiError::BadInput { message })?;
        let before = self.versions();
        let queued = self
            .block(self.reactor.enqueue_named_as(
                mutation_id.clone(),
                steps,
                Some(operations_json),
                created_at_ms,
            ))?
            .map_err(store_error)?;
        self.tell_the_answer_to(mutation_id, queued);
        Ok(self.shown_since(&before))
    }

    /// The write made under `mutation_id`, while the store holds it: what it
    /// was made from, what it is sent as and what the server answered to it.
    /// `None` for one that is done with, and one that never was.
    pub fn write_body(&self, mutation_id: String) -> Result<Option<FfiWriteBody>, FfiError> {
        self.called();
        let held = self
            .block(self.reactor.held_write(&mutation_id))?
            .map_err(store_error)?;
        Ok(held.map(FfiWriteBody::from))
    }

    /// [`FfiStore::write_body`] of each of these, in the order asked for, in
    /// one call and one trip to the store: for a host that lists a page of
    /// waiting or refused writes with what each was made from.
    pub fn write_bodies(&self, mutation_ids: Vec<String>) -> Result<Vec<Option<FfiWriteBody>>, FfiError> {
        self.called();
        let held = self
            .block(self.reactor.held_writes(&mutation_ids))?
            .map_err(store_error)?;
        Ok(held.into_iter().map(|held| held.map(FfiWriteBody::from)).collect())
    }

    /// The writes the server has not answered, in the order they are sent
    /// in: the first `limit` of them, or every one. With entities in
    /// `naming`, only those that name one of them: what they write to, or as
    /// a value.
    #[uniffi::method(default(limit = None))]
    pub fn pending_writes(&self, naming: Vec<String>, limit: Option<u32>) -> Result<Vec<FfiPendingWrite>, FfiError> {
        self.called();
        Ok(self
            .block(self.reactor.waiting(&naming))?
            .into_iter()
            .take(limit.map_or(usize::MAX, |most| most as usize))
            .map(|write| FfiPendingWrite {
                mutation_id: write.event_id,
                created_at_ms: write.created_at_ms,
                offered: write.offered,
            })
            .collect())
    }

    /// Take back those of these writes that wait and that no server was ever
    /// given. When this returns each is off the disk and off the screen,
    /// the writes after it showing over what is left, and it is never sent.
    /// One a server was given stays in the line; one that is not in it
    /// (answered, refused, never made) is in neither list.
    ///
    /// The host hears `mutation_changed` with `TakenBack` for each write
    /// that went.
    pub fn discard_pending(&self, mutation_ids: Vec<String>) -> Result<FfiTakenBack, FfiError> {
        self.called();
        let before = self.versions();
        let done = self
            .block(self.reactor.discard_waiting(&mutation_ids))?
            .map_err(store_error)?;
        Ok(FfiTakenBack {
            discarded: done.discarded,
            kept: done.kept,
            changed: self.shown_since(&before),
        })
    }

    /// How many writes the server has not answered: made here or read back
    /// from the store, sent or waiting for a connection.
    pub fn pending_count(&self) -> u64 {
        self.called();
        *self.unanswered.borrow() as u64
    }

    /// How many refused writes the store holds.
    pub fn failed_count(&self) -> Result<u64, FfiError> {
        self.called();
        let counts = self
            .block(self.reactor.refused_counts())?
            .map_err(store_error)?;
        Ok(counts.total)
    }

    /// How many writes are held aside, never to be sent: those a Swift
    /// client's store held aside, and those of its writes this build could
    /// not read ([`migrate_from_swift_sqlite`]). This client moves none of
    /// its own aside: a stored write it cannot read stays where it is and
    /// is reported in the log.
    pub fn quarantined_count(&self) -> Result<u64, FfiError> {
        self.called();
        self.block(self.durable.read(|tx| tx.quarantined_count()))?
            .map_err(store_error)
    }

    /// The receipt of the migration from a Swift client's store, when this
    /// store has been through one.
    pub fn swift_migration(&self) -> Result<Option<FfiSwiftMigration>, FfiError> {
        self.called();
        let receipt = self
            .block(self.durable.read(|tx| tx.swift_migration()))?
            .map_err(store_error)?;
        Ok(receipt.map(|mut receipt| {
            // What a second migration would answer.
            receipt.already_migrated = true;
            FfiSwiftMigration::from(receipt)
        }))
    }

    /// One page of refused writes, from either end: at most `limit` of
    /// them (1 to 500), past the refusal numbered `from` when given (the
    /// `id` of the last one of the page before).
    pub fn failed_page(
        &self,
        order: FfiPageOrder,
        from: Option<i64>,
        limit: u32,
    ) -> Result<Vec<FfiRefusedWrite>, FfiError> {
        self.called();
        let limit = u16::try_from(limit)
            .ok()
            .and_then(PageLimit::new)
            .ok_or_else(|| FfiError::BadInput {
                message: format!("a page holds 1 to {} refusals, not {limit}", PageLimit::MAX),
            })?;
        let page = match order {
            FfiPageOrder::NewestFirst => self.block(self.reactor.refused_page(from, limit))?,
            FfiPageOrder::OldestFirst => {
                self.block(self.reactor.refused_page_oldest(from, limit))?
            }
        }
        .map_err(store_error)?;
        Ok(page.into_iter().map(FfiRefusedWrite::from).collect())
    }

    /// The refusal kept for the write made under `mutation_id`, as a page of
    /// them gives it. `None` when the store holds none.
    pub fn failed_write(&self, mutation_id: String) -> Result<Option<FfiRefusedWrite>, FfiError> {
        self.called();
        let refused = self
            .block(self.reactor.refused_write(&mutation_id))?
            .map_err(store_error)?;
        Ok(refused.map(FfiRefusedWrite::from))
    }

    /// Put the refused write made under `mutation_id` back in the outbox,
    /// to be sent again as it was. `false` when the store holds no refusal
    /// of that write. The server's new answer comes as `mutation_changed`.
    pub fn retry_failed(&self, mutation_id: String) -> Result<bool, FfiError> {
        self.called();
        let resent = self
            .block(async {
                let Some(id) = self.reactor.refused_id(&mutation_id).await? else {
                    return Ok(None);
                };
                self.reactor.send_again(id).await
            })?
            .map_err(store_error)?;
        match resent {
            Some(queued) => {
                self.tell_the_answer_to(mutation_id, queued);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Remove the refused write made under `mutation_id` for good. `false`
    /// when the store holds no refusal of that write.
    pub fn discard_failed(&self, mutation_id: String) -> Result<bool, FfiError> {
        self.called();
        self.block(async {
            match self.reactor.refused_id(&mutation_id).await? {
                Some(id) => self.reactor.discard_refused(id).await,
                None => Ok(false),
            }
        })?
        .map_err(store_error)
    }

    // -- the device's own copy of every entity ------------------------------

    /// The entities of a scope as this device holds them, as `IDR1`
    /// ([`wire`]): what any query brought and what the server took of this
    /// device's writes, with the writes it has not answered laid on top.
    /// Nothing is asked of the server.
    ///
    /// `scope_json` names a namespace, perhaps one value of one attribute,
    /// and the links to read across: `{"ns": "todos", "where":
    /// ["todos/owner", "<id>"], "follow": [{"attr": "notes/todo", "reverse":
    /// true, "follow": []}]}`. An attribute is named `namespace/label`, by
    /// the end of a link that holds it.
    ///
    /// The scope, and each link, may carry a `"page"`: the part of the
    /// host's filter, order and bound the store answers itself, so that the
    /// host is handed a page and not the namespace: `{"pred": {"and":
    /// [{"null": "todos/doneAt", "one": true}, {"ne": "todos/kind", "v":
    /// "draft", "one": true}]}, "order": {"attr": "todos/at", "desc": true,
    /// "one": true}, "keep": 13}`. What comes back is never less than the
    /// page and may be more (ties, values only the host can order, a part
    /// of the filter the store does not know, unanswered writes): the host
    /// answers its query over what it is handed. A store that does not know
    /// `"page"` hands over the scope. With `"only": "ids"` each entity
    /// comes back with no fact: which entities the scope holds now, for a
    /// host that holds their rows.
    ///
    /// The scope, and each link, may name the `"fields"` its host uses:
    /// `["todos/title", "todos/at"]`. The others are neither read out of the
    /// row nor handed over: a link to thousands costs a list that does not
    /// show it nothing. Which entities come back is the same with them and
    /// without, whether or not they name what the page and the links tell by.
    /// An entity comes with what any place of the scope names, and whole when
    /// a place that names nothing leads to it.
    ///
    /// `"asked": {"key": "<question_key>", "order": {"attr": "todos/at",
    /// "desc": true, "one": true}}` says which question the scope is read
    /// for, and the order that question states, if it is by one attribute.
    /// The device holds rows that only look like the question's: another
    /// device gave them away, and the answer they left says no more than
    /// that. A read for the question leaves out those the server's last
    /// answer leaves out, but for what a write of this device's touches, what
    /// changed after that answer, and what lies past the page the answer is.
    /// Links the question reads only to filter by say `"filter": true`: the
    /// answer has no word of the rows across them, and all are handed over.
    ///
    /// The host then follows what it was handed by [`FfiStore::device_changes`].
    /// One that reads a scope once and holds nothing of it says `"once": true`
    /// in `"asked"`: the store then remembers nothing of that read, and takes
    /// no row it handed over for one that an open screen holds.
    ///
    /// A row that comes to a question may link to rows that did not change,
    /// and it alone is named then. A host that was handed it by its id, by
    /// [`FfiStore::device_entities`], and shows it, reads what it leads to
    /// by a scope of the rows it is one of, with the links the question goes
    /// on by from there, a page of their ids (`{"pred": {"in": "todos/id",
    /// "vs": ["<id>"], "one": true}}`), and `"shown": true` in `"asked"`.
    pub fn device_read(&self, scope_json: String) -> Result<Vec<u8>, FfiError> {
        self.called();
        let scope = serde_json::from_str::<serde_json::Value>(&scope_json)
            .ok()
            .as_ref()
            .and_then(instant_client::persist::device::Scope::from_json)
            .ok_or_else(|| FfiError::BadInput {
                message: "the scope is not {\"ns\": .., \"where\": [attr, value], \"follow\": [..]}".to_owned(),
            })?;
        let rows = self.block(self.reactor.device_read(scope))?.map_err(store_error)?;
        let mut out = Vec::new();
        wire::encode_device_rows(&rows, &mut out);
        Ok(out)
    }

    /// The entities `ids` name as this device holds them, as `IDR1`; the
    /// ids it holds nothing of are listed after them.
    ///
    /// `asked` names, each once and by its [`question_key`], the questions a
    /// host reads them for. What the device holds is handed over whole, and
    /// for each question comes which of it that question does not show: an
    /// entity may look like one of its rows and be none
    /// ([`FfiStore::device_read`]). Where a read by ids cannot tell, that is
    /// said instead: the host then reads the question's scopes again.
    pub fn device_entities(&self, ids: Vec<String>, asked: Vec<String>) -> Result<Vec<u8>, FfiError> {
        self.device_entities_projected(ids, asked, None)
    }

    /// [`FfiStore::device_entities`], of each entity only the `fields` its
    /// host uses, each `namespace/label`, as a scope names them
    /// ([`FfiStore::device_read`]). `None`: all of them.
    pub fn device_entities_projected(
        &self,
        ids: Vec<String>,
        asked: Vec<String>,
        fields: Option<Vec<String>>,
    ) -> Result<Vec<u8>, FfiError> {
        self.called();
        let read = self.reactor.device_entities_projected(ids, asked, fields);
        let rows = self.block(read)?.map_err(store_error)?;
        let mut out = Vec::new();
        wire::encode_device_rows(&rows, &mut out);
        Ok(out)
    }

    /// Take rows that the host has from the server by a way of its own: out
    /// of a file the server's rows were kept in, say. They are no write:
    /// nothing is sent, and nothing the server has answered changes for them.
    ///
    /// `operations_json` states them as [`FfiStore::transact_stored`] is given
    /// a write, by inserts alone, each with its moment. An entity's own `id`
    /// goes without saying.
    ///
    /// They say nothing newer than what the device was told, so what it holds
    /// of an entity stays. Returns the ids of those it held nothing of. They
    /// are its rows when this returns: [`FfiStore::device_read`] finds them,
    /// also for a query the server was never asked, and a write may name them.
    ///
    /// Fails with `BadInput`, keeping nothing, when the text states anything
    /// else.
    pub fn take_rows(&self, operations_json: String) -> Result<Vec<String>, FfiError> {
        self.called();
        self.counters
            .bytes_in
            .fetch_add(operations_json.len() as u64, Ordering::Relaxed);
        let rows = instant_client::persist::swift_operations_rows(&operations_json)
            .map_err(|message| FfiError::BadInput { message })?;
        let taken = self.block(self.reactor.take_rows(rows))?.map_err(store_error)?;
        Ok(taken.iter().filter_map(Eid::to_text).collect())
    }

    /// The entities of the device's copy that changed since this was last
    /// asked: by a result of the server's, by a write of this device's made,
    /// taken or refused, or by an older store's rows brought over. An entity
    /// a scope was read for is named too when a question no longer shows it,
    /// or shows it only now, though nothing of it changed. So is one that a
    /// changed entity links to from now on, by a link some scope was read
    /// across.
    ///
    /// What this device writes may put a row in a question's scope that the
    /// server's answer to it does not hold. That row is named, and what
    /// already lay across its links is not: it comes with the server's next
    /// answer.
    ///
    /// A query's rows are shown before the store has written them. With
    /// `settled` this waits until it has written all that was shown so far:
    /// for a host about to read the device's copy beside what it shows.
    pub fn device_changes(&self, settled: bool) -> Result<FfiDeviceChanged, FfiError> {
        self.called();
        let changed = if settled {
            self.block(self.reactor.settled_device_changes())?.map_err(store_error)?
        } else {
            self.block(self.reactor.take_device_changes())?
        };
        Ok(FfiDeviceChanged {
            ids: changed.ids.iter().filter_map(|id| id.to_text()).collect(),
            all: changed.all,
        })
    }

    /// Tell `listener` each time the device's copy changes, until the store
    /// is closed.
    pub fn watch_device(&self, listener: Arc<dyn FfiDeviceListener>) -> Result<(), FfiError> {
        self.called();
        self.alive()?;
        let reactor = self.reactor.clone();
        self.spawn(async move {
            let mut turn = reactor.device_changes().await;
            // What changed before anyone listened is told once, now.
            if *turn.borrow_and_update() > 0 {
                listener.device_changed();
            }
            while turn.changed().await.is_ok() {
                listener.device_changed();
            }
        });
        Ok(())
    }

    /// Whether rows an older store held are still being brought into the
    /// device's copy ([`migrate_from_swift_sqlite`]). While they are, a read
    /// of the device finds those brought so far; the device's listener is
    /// told as they come, and when the last are in.
    pub fn older_rows_waiting(&self) -> Result<bool, FfiError> {
        self.called();
        self.block(self.reactor.older_rows_waiting())?.map_err(store_error)
    }

    // -- beside a query's rows ----------------------------------------------

    /// Where the page of `subscription`'s rows starts and ends, and whether
    /// there are rows before and after it, as the server said of the result
    /// the client holds now. `None` until the server has answered, and for a
    /// query that is neither ordered nor paged. For a query of several
    /// top-level names it is the first's, in the order of the names.
    pub fn page_info(&self, subscription: u64) -> Result<Option<FfiPageInfo>, FfiError> {
        self.called();
        let (key, results) = {
            let shared = lock(&self.shared);
            let Some(held) = shared.subscriptions.get(&subscription) else {
                return Err(no_subscription(subscription));
            };
            (held.key.clone(), held.results.clone())
        };
        let (Some(key), Some(results)) = (key, results) else {
            return Ok(None);
        };
        let info = results.borrow().page_info(&key);
        Ok(info.map(Into::into))
    }

    /// [`FfiStore::page_info`] of the result the store keeps for a query, as
    /// the server said of it when it last answered. It asks nobody, and
    /// subscribes to nothing: a host that shows the device's rows of a page
    /// first, and then asks for the page, shows them with their bounds.
    /// `None` when no result of the query is kept, or one that is no page.
    pub fn kept_page_info(&self, query_json: String) -> Result<Option<FfiPageInfo>, FfiError> {
        self.called();
        let (query, key) = read_query(&query_json)?;
        let Some(key) = key else { return Ok(None) };
        Ok(self.block(self.reactor.kept_page_info(&query, &key))?.map(Into::into))
    }

    // -- rooms -----------------------------------------------------------------

    /// Join a room, with the presence this client shows in it from the first
    /// moment (`presence_json`, a JSON value) when it has one. The join is
    /// sent now, or when there is a connection, and again after each
    /// reconnect with the presence last set. `listener` is told each time
    /// the room changes, until the room is left or the store closed.
    ///
    /// A room is joined once: a second join of one this client is in is
    /// refused. The host counts who holds the room.
    pub fn join_room(
        &self,
        room_type: String,
        room_id: String,
        presence_json: Option<String>,
        listener: Arc<dyn FfiRoomListener>,
    ) -> Result<(), FfiError> {
        self.called();
        self.alive()?;
        let presence = match presence_json {
            Some(text) => Some(serde_json::from_str::<serde_json::Value>(&text).map_err(|e| {
                FfiError::BadInput {
                    message: format!("the presence is not JSON: {e}"),
                }
            })?),
            None => None,
        };
        let (stop, mut stopped) = oneshot::channel();
        {
            let mut shared = lock(&self.shared);
            let name = (room_type.clone(), room_id.clone());
            if shared.rooms.contains_key(&name) {
                return Err(FfiError::BadInput {
                    message: format!("the room {room_type}:{room_id} is joined already"),
                });
            }
            shared.rooms.insert(name, stop);
        }
        // Joined before this returns, so that what the host sets or leaves
        // next comes after it.
        let joined = self.block(
            self.reactor
                .join_room_with_presence(&room_type, &room_id, presence),
        );
        let heard = joined.and_then(|changes| {
            Ok((changes, self.block(self.reactor.hear_room(&room_type, &room_id))?))
        });
        let (mut changes, mut everything) = match heard {
            Ok(heard) => heard,
            Err(error) => {
                lock(&self.shared).rooms.remove(&(room_type, room_id));
                return Err(error);
            }
        };
        self.spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    Some((topic, said)) = everything.recv() => {
                        listener.topic_said(room_type.clone(), room_id.clone(), topic, said.to_string());
                    }
                    more = changes.changed() => {
                        if more.is_err() {
                            break;
                        }
                        changes.borrow_and_update();
                        listener.room_changed(room_type.clone(), room_id.clone());
                    }
                }
            }
        });
        Ok(())
    }

    /// Leave a room joined with [`FfiStore::join_room`]. With a connection
    /// the leave is sent before this returns, and the server's answer waited
    /// for, for half a second at the most. Its listener hears nothing more.
    /// Leaving a room this client is not in does nothing.
    pub fn leave_room(&self, room_type: String, room_id: String) -> Result<(), FfiError> {
        self.called();
        let stop = lock(&self.shared)
            .rooms
            .remove(&(room_type.clone(), room_id.clone()));
        let Some(stop) = stop else {
            return Ok(());
        };
        let _ = stop.send(());
        self.block(self.reactor.leave_room(&room_type, &room_id))
    }

    /// Show `presence_json` (a JSON value) as this client's presence in a
    /// room: sent now or when there is a connection, and with each rejoin
    /// after.
    pub fn set_presence(
        &self,
        room_type: String,
        room_id: String,
        presence_json: String,
    ) -> Result<(), FfiError> {
        self.called();
        self.alive()?;
        let presence: serde_json::Value =
            serde_json::from_str(&presence_json).map_err(|e| FfiError::BadInput {
                message: format!("the presence is not JSON: {e}"),
            })?;
        self.block(self.reactor.set_presence(&room_type, &room_id, presence))
    }

    /// Say `data_json` (a JSON value) to everyone in a room on `topic`, once:
    /// now, or when there is a connection, after the room's join. It is not
    /// kept: a client that ends before that says nothing.
    pub fn publish_topic(
        &self,
        room_type: String,
        room_id: String,
        topic: String,
        data_json: String,
    ) -> Result<(), FfiError> {
        self.called();
        self.alive()?;
        let data: serde_json::Value = serde_json::from_str(&data_json).map_err(|e| FfiError::BadInput {
            message: format!("the message is not JSON: {e}"),
        })?;
        self.block(self.reactor.broadcast(&room_type, &room_id, &topic, data))?
            .map_err(|e| FfiError::Unavailable { message: e.to_string() })
    }

    /// A room as the client holds it now: whether the server has answered
    /// the join, who it last said is there, and this client's own session.
    pub fn room(&self, room_type: String, room_id: String) -> Result<FfiRoom, FfiError> {
        self.called();
        let reactor = &self.reactor;
        self.block(async {
            FfiRoom {
                joined: reactor.room_joined(&room_type, &room_id).await,
                presence: reactor
                    .get_presence(&room_type, &room_id)
                    .await
                    .map(|presence| presence.to_string()),
                session_id: reactor.session_id().await,
            }
        })
    }

    // -- the records of stored files -----------------------------------------

    /// Keep `file`'s record, in place of the one held under its id.
    pub fn file_put(&self, file: FfiFile) -> Result<(), FfiError> {
        self.called();
        self.older_files()?;
        let file = FileRecord::from(file);
        self.block(self.durable.run(move |tx| tx.file_put(&file)))?
            .map_err(store_error)
    }

    /// The record of one file, when the store holds one.
    pub fn file(&self, app_id: String, id: String) -> Result<Option<FfiFile>, FfiError> {
        self.called();
        self.older_files()?;
        let file = self
            .block(self.durable.read(move |tx| tx.file(&app_id, &id)))?
            .map_err(store_error)?;
        Ok(file.map(FfiFile::from))
    }

    /// An app's records in the order the files were made: all of them, or
    /// those of `ids` alone (an id the store holds nothing of is passed
    /// over).
    pub fn files(&self, app_id: String, ids: Option<Vec<String>>) -> Result<Vec<FfiFile>, FfiError> {
        self.called();
        self.older_files()?;
        let files = self
            .block(self.durable.read(move |tx| match ids {
                Some(ids) => tx.files_named(&app_id, &ids),
                None => tx.files(&app_id),
            }))?
            .map_err(store_error)?;
        Ok(files.into_iter().map(FfiFile::from).collect())
    }

    /// Remove a file's record. `false` when the store held none.
    pub fn file_delete(&self, app_id: String, id: String) -> Result<bool, FfiError> {
        self.called();
        self.older_files()?;
        self.block(self.durable.run(move |tx| tx.file_delete(&app_id, &id)))?
            .map_err(store_error)
    }

    /// How many of an app's records name a copy on this device, and the
    /// sizes those records give, summed.
    pub fn file_copies(&self, app_id: String) -> Result<FfiFileCopies, FfiError> {
        self.called();
        self.older_files()?;
        let copies = self
            .block(self.durable.read(move |tx| tx.file_copies(&app_id)))?
            .map_err(store_error)?;
        Ok(FfiFileCopies {
            count: copies.count,
            bytes: copies.bytes,
        })
    }

    // -- the store's file -------------------------------------------------------

    /// The store file's pages as SQLite counts them, after every write made
    /// so far.
    pub fn store_file(&self) -> Result<FfiStoreFile, FfiError> {
        self.called();
        let pages = self
            .block(self.durable.file_pages())?
            .map_err(store_error)?;
        Ok(pages.into())
    }

    /// Write the store's file again without its free pages: one `VACUUM`.
    /// Every write waits until it is done, and the volume needs room for the
    /// file twice over meanwhile: a host runs it when the free pages are
    /// worth it and nothing else needs the store. Returns the pages after.
    pub fn vacuum(&self) -> Result<FfiStoreFile, FfiError> {
        self.called();
        let pages = self.block(self.durable.vacuum())?.map_err(store_error)?;
        Ok(pages.into())
    }

    // -- writes held aside -------------------------------------------------------

    /// The writes held aside and not settled, oldest first, each whole: at
    /// most `limit` of them (1 to 500).
    pub fn held_writes(&self, limit: u32) -> Result<Vec<FfiHeldWrite>, FfiError> {
        self.called();
        let limit = u16::try_from(limit)
            .ok()
            .and_then(PageLimit::new)
            .ok_or_else(|| FfiError::BadInput {
                message: format!("a page holds 1 to {} writes, not {limit}", PageLimit::MAX),
            })?;
        let held = self
            .block(self.durable.read(move |tx| tx.held_aside_page(limit)))?
            .map_err(store_error)?;
        Ok(held.into_iter().map(FfiHeldWrite::from).collect())
    }

    /// The write held aside under `mutation_id`, when one is and is not
    /// settled.
    pub fn held_write(&self, mutation_id: String) -> Result<Option<FfiHeldWrite>, FfiError> {
        self.called();
        let held = self
            .block(self.durable.read(move |tx| tx.held_aside(&mutation_id)))?
            .map_err(store_error)?;
        Ok(held.map(FfiHeldWrite::from))
    }

    /// Record what the host did with the write held aside under
    /// `mutation_id` (`sent-again`, `completed`, `discarded`). The write is
    /// kept as it was and no longer listed or counted as held. `false` when
    /// none is held under that id.
    pub fn settle_held_write(&self, mutation_id: String, resolution: String) -> Result<bool, FfiError> {
        self.called();
        self.block(
            self.durable
                .run(move |tx| tx.settle_held_aside(&mutation_id, &resolution)),
        )?
        .map_err(store_error)
    }

    // -- the device and the user -------------------------------------------

    /// The device's id for `name`: made the first time it is asked for, kept
    /// in the store, and the same on every launch after. A store brought
    /// across from a Swift client's answers with the ids that client made.
    pub fn local_id(&self, name: String) -> Result<String, FfiError> {
        self.called();
        self.block(self.reactor.get_local_id(&name))
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&self) -> Result<HashMap<String, String>, FfiError> {
        self.called();
        let ids = self.block(self.reactor.local_ids())?.map_err(store_error)?;
        Ok(ids.into_iter().collect())
    }

    /// Whether the app has a namespace of this name, or with `label` whether
    /// it has that field or link of it: by the attributes the server stated,
    /// or by the host's own while it has stated none.
    pub fn knows(&self, namespace: String, label: Option<String>) -> Result<bool, FfiError> {
        self.called();
        self.block(self.reactor.knows(&namespace, label.as_deref()))
    }

    /// What the host keeps in the store under `name` ([`FfiStore::keep_host_note`]).
    pub fn host_note(&self, name: String) -> Result<Option<String>, FfiError> {
        self.called();
        self.block(self.reactor.host_note(&name))?.map_err(store_error)
    }

    /// What the host keeps under each name that begins with `prefix`: for a
    /// host that keeps a note for each thing of a kind and reads them all once,
    /// when it opens the store.
    pub fn host_notes(&self, prefix: String) -> Result<HashMap<String, String>, FfiError> {
        self.called();
        self.block(self.reactor.host_notes(&prefix))?.map_err(store_error)
    }

    /// Keep `text` in the store under `name`, for the host's own use and read
    /// by nothing else, or nothing with `None`. On disk before this returns.
    pub fn keep_host_note(&self, name: String, text: Option<String>) -> Result<(), FfiError> {
        self.called();
        self.block(self.reactor.keep_host_note(&name, text))?.map_err(store_error)
    }

    /// The signed-in user the store keeps, as JSON text (`id`,
    /// `refresh_token`, and what else the server or the host gave), or
    /// `None` for nobody: the user the last session opened as, or the one
    /// [`FfiStore::set_user`] was given since. Read from the store; it
    /// needs no connection.
    pub fn stored_user(&self) -> Result<Option<String>, FfiError> {
        self.called();
        self.block(self.reactor.stored_user())?.map_err(store_error)
    }

    /// Become the user `user_json` describes (a JSON object with the user's
    /// `refresh_token`), or nobody with `None`. The store keeps it before
    /// this returns, so the next process is that user with no connection at
    /// all; the session then opens again as them. Queries are asked again
    /// and waiting writes are sent in the new session.
    pub fn set_user(&self, user_json: Option<String>) -> Result<(), FfiError> {
        self.called();
        let user = match user_json {
            None => None,
            Some(text) => match serde_json::from_str::<serde_json::Value>(&text) {
                Ok(user) if user.is_object() => Some(user),
                Ok(_) => {
                    return Err(FfiError::BadInput {
                        message: "a user is a JSON object".to_owned(),
                    })
                }
                Err(e) => {
                    return Err(FfiError::BadInput {
                        message: format!("the user is not JSON: {e}"),
                    })
                }
            },
        };
        // A client that was never started has no session to open again: the
        // first one it opens is this user's.
        let reopen = self.started.load(Ordering::SeqCst);
        self.block(self.reactor.set_stored_user(user, reopen))?
            .map_err(store_error)
    }

    /// Wait until everything sent to the store so far is committed.
    pub fn flush(&self) -> Result<(), FfiError> {
        self.called();
        self.block(self.durable.flush())?.map_err(store_error)
    }

    /// The settings the store's connection runs with, as SQLite reports
    /// them, and the SQLite it runs on. A host that is held to a store's
    /// settings (a benchmark, a diagnostics page) reads them here, since a
    /// second connection sees only the journal mode and the page size.
    pub fn store_settings(&self) -> Result<FfiStoreSettings, FfiError> {
        self.called();
        let settings = self.block(self.durable.settings())?.map_err(store_error)?;
        Ok(FfiStoreSettings {
            journal_mode: settings.journal_mode,
            synchronous: settings.synchronous,
            wal_autocheckpoint: settings.wal_autocheckpoint,
            checkpoint_fullfsync: settings.checkpoint_fullfsync,
            cache_size: settings.cache_size,
            page_size: settings.page_size,
            sqlite_version: instant_client::persist::sqlite_version().to_owned(),
        })
    }

    // -- rows from a trusted peer -------------------------------------------

    /// The version of the result the store holds for a query, with every
    /// frame laid over it: what a peer's next frame must be made on.
    /// `None` when the result has no version. Fails with `NotReady` when
    /// the store holds no result for the query.
    pub fn peer_version(&self, query_json: String) -> Result<Option<i64>, FfiError> {
        self.called();
        self.with_peer_view(&query_json, |_, view| Ok(view.version()), false)
    }

    /// Lay a frame from a peer that is trusted over the result the store
    /// holds for a query ([`instant_client::persist::PeerSegment`] says how
    /// a frame is laid out). The frame is checked for damage and for the
    /// version it was made on, and is read through from here on by the
    /// `peer_` reads; nothing is written, and nothing is read from the
    /// disk but the result's one row. Keep it with [`FfiStore::peer_keep`]
    /// once the screen is up: a process that ends before that starts again
    /// without the frame, and the peer sends it again.
    ///
    /// The frame is believed: it is checked for who made it nowhere here.
    /// Fails with `BadInput`, changing nothing, for a damaged frame or one
    /// made on another version of the result.
    pub fn peer_lay_over(
        &self,
        query_json: String,
        frame: &[u8],
    ) -> Result<FfiPeerApplied, FfiError> {
        self.called();
        self.counters
            .bytes_in
            .fetch_add(frame.len() as u64, Ordering::Relaxed);
        let segment = PeerSegment::parse(frame).map_err(|e| FfiError::BadInput {
            message: e.to_string(),
        })?;
        self.with_peer_view(
            &query_json,
            move |_, view| {
                view.lay_over(&segment)?;
                Ok(FfiPeerApplied {
                    rows: segment.len() as u32,
                    added: segment.added(),
                    removed: segment.removed(),
                    version: segment.version(),
                    frame_bytes: segment.bytes().len() as u64,
                })
            },
            false,
        )
    }

    /// Keep every frame laid over a query's result and not yet kept, in
    /// one commit: a small row each, the frame itself in a file beside the
    /// store when it is large. Returns how many were kept. A launch after
    /// this reads the result with them.
    pub fn peer_keep(&self, query_json: String) -> Result<u32, FfiError> {
        self.called();
        self.with_peer_view(
            &query_json,
            |tx, view| Ok(tx.keep_peer_deltas(view)?.len() as u32),
            true,
        )
    }

    /// How many entities a query's result holds, read through its frames.
    pub fn peer_count(&self, query_json: String) -> Result<u64, FfiError> {
        self.called();
        self.with_peer_view(&query_json, |tx, view| tx.peer_count(view), false)
    }

    /// One entity's data, from the newest frame that names it or else from
    /// the stored rows. `None` when the result does not hold it.
    pub fn peer_get(&self, query_json: String, entity: &[u8]) -> Result<Option<Vec<u8>>, FfiError> {
        self.called();
        let entity = entity.to_vec();
        self.with_peer_view(
            &query_json,
            move |tx, view| tx.peer_get(view, &entity),
            false,
        )
    }

    /// The `limit` entities with the greatest ids, greatest first: the
    /// newest rows of a result whose ids rise with time.
    pub fn peer_newest(&self, query_json: String, limit: u32) -> Result<Vec<FfiPeerRow>, FfiError> {
        self.called();
        self.with_peer_view(
            &query_json,
            move |tx, view| {
                Ok(tx
                    .peer_newest(view, limit as usize)?
                    .into_iter()
                    .map(|(entity, data)| FfiPeerRow { entity, data })
                    .collect())
            },
            false,
        )
    }

    // -- a socket the host owns ----------------------------------------------

    /// Host transport: the socket for `connection` is open.
    pub fn host_opened(&self, connection: u64) {
        self.called();
        if let Some(host) = &self.host {
            host.opened(connection);
        }
    }

    /// Host transport: the socket for `connection` is gone. `failure` is why
    /// it failed; none when the server closed it.
    pub fn host_closed(&self, connection: u64, failure: Option<FfiSocketFailure>) {
        self.called();
        if let Some(host) = &self.host {
            host.closed(connection, failure.as_ref().map(|why| (why.cause.into(), why.detail.as_str())));
        }
    }

    /// Host transport: the peer of `connection` answered a ping.
    pub fn host_alive(&self, connection: u64) {
        self.called();
        if let Some(host) = &self.host {
            host.alive(connection);
        }
    }

    /// Host transport: a text frame the socket for `connection` received,
    /// as UTF-8. It is read before this returns, where it lies. `false`
    /// when the client has left that connection (or the frame is not
    /// UTF-8), and the frame was dropped.
    pub fn host_feed_frame(&self, connection: u64, frame: &[u8]) -> bool {
        self.called();
        self.counters
            .bytes_in
            .fetch_add(frame.len() as u64, Ordering::Relaxed);
        let (Some(host), Ok(text)) = (&self.host, std::str::from_utf8(frame)) else {
            return false;
        };
        host.feed_text(connection, text)
    }

    /// Host transport: a text frame the socket for `connection` received,
    /// as UTF-8 that lies at `address`, `length` bytes long, in memory the
    /// host keeps as it is for as long as `holder` lives. Nothing is
    /// copied: a frame of query results is read where it lies, after this
    /// returns too, and `holder` is freed when nothing reads the frame any
    /// longer. For a frame with no results in it, and for one that was
    /// dropped, that is before this returns.
    ///
    /// For a host whose frame already lies in memory that will not move;
    /// any other lends its frame with [`Self::host_feed_frame`]. The host
    /// answers for the address: the bytes must stay there, unchanged, until
    /// `holder` is freed. `false` when the client has left that connection
    /// (or the frame is not UTF-8, or `address` is 0), and the frame was
    /// dropped.
    pub fn host_feed_held(
        &self,
        connection: u64,
        address: u64,
        length: u64,
        holder: Arc<dyn FfiHeldFrame>,
    ) -> bool {
        self.called();
        self.counters.bytes_in.fetch_add(length, Ordering::Relaxed);
        let Some(host) = &self.host else {
            return false;
        };
        if address == 0 && length != 0 {
            return false;
        }
        let held = HeldBytes {
            address: address as usize as *const u8,
            length: length as usize,
            _holder: holder,
        };
        match instant_client::frames::text_held_by(held) {
            Some(text) => host.feed_owned(connection, text),
            None => false,
        }
    }

    // -- what it cost --------------------------------------------------------

    /// What the client's own socket has carried. It reads counters: it
    /// waits for nothing, and may be called from inside a signal.
    pub fn socket_totals(&self) -> FfiSocketTotals {
        let carried = self.reactor.socket_totals();
        FfiSocketTotals {
            compressed: carried.compressed,
            wire_bytes_in: carried.wire_bytes_in,
            wire_bytes_out: carried.wire_bytes_out,
            text_bytes_in: carried.text_bytes_in,
            text_bytes_out: carried.text_bytes_out,
        }
    }

    /// What went over the wire, by the kind of message and by the question.
    /// It reads counters: it waits for nothing, and may be called from
    /// inside a signal.
    pub fn traffic(&self) -> FfiTraffic {
        let traffic = self.reactor.traffic();
        let counts = |counts: BTreeMap<String, instant_client::Carried>| {
            counts.into_iter().map(|(name, of)| (name, FfiCarried { messages: of.messages, bytes: of.bytes })).collect()
        };
        FfiTraffic {
            sent: counts(traffic.sent),
            received: counts(traffic.received),
            answers: counts(traffic.answers),
        }
    }

    /// What each kind of the client's work has written to the store, under
    /// the name of the function that did, and of several that shared a
    /// transaction as `one+another`. It reads counters, as
    /// [`FfiStore::traffic`] does.
    pub fn written(&self) -> HashMap<String, FfiWritten> {
        let written = self.durable.written().into_iter();
        written.map(|(work, of)| (work, FfiWritten { transactions: of.transactions, pages: of.pages })).collect()
    }

    pub fn telemetry(&self) -> FfiTelemetry {
        let counters = &self.counters;
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let whole_fallbacks = lock(&self.shared)
            .subscriptions
            .values()
            .map(|subscription| subscription.log.whole_fallbacks())
            .sum();
        let (calls_in, signals_out) = (read(&counters.calls_in), read(&counters.signals_out));
        FfiTelemetry {
            crossings: calls_in + signals_out,
            calls_in,
            signals_out,
            bytes_in: read(&counters.bytes_in),
            bytes_out: read(&counters.bytes_out),
            rows_encoded: read(&counters.rows_encoded),
            patches_whole: read(&counters.patches_whole),
            patches_delta: read(&counters.patches_delta),
            whole_fallbacks,
            encode_ns: read(&counters.encode_ns),
        }
    }
}

// The two calls that write into a buffer the host owns. They are exported
// as functions, not methods: UniFFI 0.33's Swift generator writes a
// method's `&mut [u8]` as `inout Data` on the class and as plain `Data` on
// the protocol it writes beside it, and the two do not compile together. A
// function has no protocol.
impl FfiStore {
    /// Write what changed in `subscription` since the host's
    /// `(since_epoch, since_version)` into `out` (pass 0 and 0 the first
    /// time), laid out as [`wire`] says.
    ///
    /// Returns how many bytes were written; 0 when the host holds the
    /// newest version, or there is no result yet. When `out` is too small
    /// it returns the size needed, negated, and writes nothing: call again
    /// with the same `since` and a buffer of that size.
    pub fn pull_patch(
        &self,
        subscription: u64,
        since_epoch: u64,
        since_version: u64,
        out: &mut [u8],
    ) -> i64 {
        self.called();
        let mut shared = lock(&self.shared);
        let Shared {
            subscriptions,
            scratch,
            ..
        } = &mut *shared;
        let Some(held) = subscriptions.get_mut(&subscription) else {
            return 0;
        };
        // The patch the last call's buffer was too small for, when this
        // call asks for the same.
        let kept = held
            .held
            .take()
            .filter(|(epoch, version, _)| (*epoch, *version) == (since_epoch, since_version))
            .map(|(_, _, bytes)| bytes);
        if kept.is_none() {
            let started = Instant::now();
            let Some(patch) = held.log.pull(since_epoch, since_version) else {
                return 0;
            };
            let encoded = wire::encode_patch(&patch, scratch);
            let counters = &self.counters;
            counters
                .encode_ns
                .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
            counters
                .rows_encoded
                .fetch_add(encoded.rows, Ordering::Relaxed);
            let kind = if encoded.whole {
                &counters.patches_whole
            } else {
                &counters.patches_delta
            };
            kind.fetch_add(1, Ordering::Relaxed);
        }
        let bytes: &[u8] = kept.as_deref().unwrap_or(scratch.as_slice());
        let written = bytes.len();
        if written > out.len() {
            let keep = match kept {
                Some(bytes) => bytes,
                None => scratch.clone(),
            };
            held.held = Some((since_epoch, since_version, keep));
            return -(written as i64);
        }
        out[..written].copy_from_slice(bytes);
        self.counters
            .bytes_out
            .fetch_add(written as u64, Ordering::Relaxed);
        written as i64
    }

    /// Host transport: write what the client wants sent into `out`, as
    /// [`wire`]'s host commands, as many as fit.
    ///
    /// Returns how many bytes were written; 0 when there is nothing more.
    /// When the next command alone does not fit, returns the size it
    /// needs, negated. After a `host_wake`, call until it returns 0.
    pub fn host_drain(&self, out: &mut [u8]) -> i64 {
        self.called();
        let Some(host) = &self.host else {
            return 0;
        };
        let mut shared = lock(&self.shared);
        let Shared {
            host_commands,
            scratch,
            ..
        } = &mut *shared;
        host_commands.extend(host.take());
        let mut written = 0usize;
        while let Some(next) = host_commands.front() {
            let len = wire::host_command_len(next);
            if written + len > out.len() {
                if written == 0 {
                    return -(len as i64);
                }
                break;
            }
            scratch.clear();
            wire::put_host_command(scratch, next);
            out[written..written + len].copy_from_slice(scratch);
            written += len;
            host_commands.pop_front();
        }
        self.counters
            .bytes_out
            .fetch_add(written as u64, Ordering::Relaxed);
        written as i64
    }
}

/// What a question is kept under: the `"key"` of a scope read for it
/// ([`FfiStore::device_read`]), and its name in the `asked` of
/// [`FfiStore::device_entities`]. The order of a question's keys does not
/// matter.
#[uniffi::export]
pub fn question_key(query_json: String) -> Result<String, FfiError> {
    Ok(instant_client::query_hash(&read_query(&query_json)?.0))
}

/// [`FfiStore::pull_patch`], as a host calls it.
#[uniffi::export]
pub fn pull_patch(
    store: &FfiStore,
    subscription: u64,
    since_epoch: u64,
    since_version: u64,
    out: &mut [u8],
) -> i64 {
    store.pull_patch(subscription, since_epoch, since_version, out)
}

/// [`FfiStore::host_drain`], as a host calls it.
#[uniffi::export]
pub fn host_drain(store: &FfiStore, out: &mut [u8]) -> i64 {
    store.host_drain(out)
}

impl Drop for FfiStore {
    fn drop(&mut self) {
        let runtime = self
            .runtime
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(runtime) = runtime.take() {
            // Dropped from any thread, one of the runtime's own included:
            // nothing here waits.
            runtime.shutdown_background();
        }
    }
}
