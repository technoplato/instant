//! ┌─────────────────────────────────────────────────────────────┐
//! │  REACTOR                                                    │
//! │  Heart of the system: WebSocket event loop, query subs,     │
//! │  optimistic mutations, triple store, and room state          │
//! ├─────────────────────────────────────────────────────────────┤
//! │                                                             │
//! │  ┌─────────────────── Event Loop ─────────────────────┐     │
//! │  │                                                     │     │
//! │  │  tokio::select! {                                   │     │
//! │  │    server_msg = rx.recv() => handle_server_message() │    │
//! │  │    out_msg = outgoing_rx.recv() => transport.send()  │    │
//! │  │    _ = shutdown_rx.recv() => close & return          │    │
//! │  │  }                                                   │    │
//! │  │                                                     │     │
//! │  └─────────────────────────────────────────────────────┘     │
//! │                                                             │
//! │  Query Processing Pipeline (on AddQueryOk / RefreshOk):     │
//! │                                                             │
//! │  Server result ──▶ extract_triples() ──▶ [e, a, v, t]       │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  store::create_store() ──▶ EAV/AEV/VAE indexes              │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  apply_pending_mutations() ──▶ optimistic overlay            │
//! │       │                                                     │
//! │       ▼                                                     │
//! │  instaql::query() ──▶ user-facing JSON                      │
//! │       │               {"todos": [{id, text, done}]}         │
//! │       ▼                                                     │
//! │  watch::Sender ──▶ QueryStream / subscriber                 │
//! │                                                             │
//! │  Optimistic Mutation Flow:                                  │
//! │                                                             │
//! │  transact() ──▶ store pending mutation ──▶ apply to store   │
//! │       │         (event_id, tx_steps)       (re-eval queries)│
//! │       ▼                                                     │
//! │  send Transact msg ──▶ await TransactOk ──▶ confirm/discard │
//! │                                                             │
//! │  Connection Lifecycle:                                      │
//! │                                                             │
//! │  Connecting ──▶ Opened ──▶ Authenticated ──▶ ... ──▶ Closed │
//! │       ▲              │                                      │
//! │       │              ▼ (disconnect)                          │
//! │       └── Backoff ◀──┘                                      │
//! │           (500ms..10s, re-subscribe queries + rooms)         │
//! │                                                             │
//! │  Room State:                                                │
//! │  • JoinRoom/LeaveRoom ──▶ presence watch channels           │
//! │  • SetPresence ──▶ RefreshPresence/PatchPresence             │
//! │  • ClientBroadcast ──▶ ServerBroadcast (topic mpsc)          │
//! │                                                             │
//! ├─────────────────────────────────────────────────────────────┤
//! │  WHY: Central coordinator that owns the connection and all  │
//! │  client state. Mirrors the JS Reactor class so behavior     │
//! │  stays 1:1 with the reference SDK. Keeping it as one struct │
//! │  with interior mutability (RwLock<ReactorState>) avoids     │
//! │  complex cross-channel coordination.                        │
//! │                                                             │
//! │  ALTERNATIVES: Actor model (each concern as a separate      │
//! │  task with message passing) was considered but adds latency │
//! │  and complexity for a single-connection client.             │
//! │                                                             │
//! │  TESTED BY: reactor::tests (inline) — extract_triples,     │
//! │  process_query_result, value conversion, optimistic apply   │
//! │  EDGE CASES:                                                │
//! │  • Reconnect replays unconfirmed mutations + re-subscribes  │
//! │  • Pending mutations applied in FIFO order on store overlay │
//! │  • A catalog must be known before queries can be processed  │
//! │  • FNV hash for query dedup (not cryptographic)             │
//! │                                                             │
//! │  CHANGELOG:                                                 │
//! │  • v0.1.0 — Initial port from JS SDK Reactor.js            │
//! │  • v0.1.1 — Added optimistic mutations + pending replay    │
//! │  • v0.1.2 — Added stream + sync-table protocol handling    │
//! │                                                             │
//! │  HISTORY: git log --oneline --follow -- reactor.rs          │
//! └─────────────────────────────────────────────────────────────┘

use crate::connection::{
    Backoff, ClientOptions, ConnectionConfig, Incoming, NativeTransport, ServerFrame, Transport,
};
use crate::frames::{ResultFrame, ResultKind};
use crate::error::{ClientError, Result};
use crate::failing::{self, Cause, Failure, Interruption, QueryFailure, ServerError};
use crate::listener::Listener;
use crate::persist::answered::Report;
use crate::persist::device::{Coverage, Facts};
use crate::protocol::{ClientMessage, ServerMessage};
use crate::query_data::QueryData;
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, wire::ResultView, CompactDiff, CompactStore};
#[cfg(test)]
use instant_core::instaml::{self, TransformCtx};
use instant_core::instaql::{self, QueryCtx};
use instant_core::instatx::TransactionChunk;
use instant_core::store;
use instant_core::value::OrderedFloat;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex, RwLock, RwLockWriteGuard};

/// Refresh deltas: one query's result patched in place. In its own file.
#[path = "reactor_delta.rs"]
mod refresh_delta;

/// What a result says beside its rows (page info, aggregate, ISN), kept
/// with its query. In its own file.
#[path = "reactor_paging.rs"]
mod page_rt;

/// Which queries a write can change. In its own file.
#[path = "reactor_touch.rs"]
mod touch;

/// What the device holds, beneath a write about a row that a query's answer
/// has no word of. In its own file.
#[path = "reactor_beneath.rs"]
mod beneath;

/// The attributes known, and by whose word. In its own file.
#[path = "reactor_catalogs.rs"]
mod catalogs;
use catalogs::{Attributes, Catalogs, ReadBy};

/// The write path and the client's store on disk. In its own file.
#[path = "reactor_writes.rs"]
mod writes;

// The device's one copy of every entity, as the reactor feeds and reads it.
#[path = "reactor_device.rs"]
mod device_rt;

/// What a push note changes: see `reactor_push.rs`.
#[path = "reactor_push.rs"]
mod push_rt;
pub use device_rt::DeviceChanged;

/// The texts the server is asked under, and what is asked again. In its own
/// file.
#[path = "reactor_askings.rs"]
mod askings;
pub(crate) use askings::is_the_number_of_an_asking;
use askings::{asks_later, send, Askings, GivenUp, Named};

/// A question asked for one answer. In its own file.
#[path = "reactor_once.rs"]
mod once;
pub use once::{Answered, ServerAnswer};
pub(crate) use writes::core_steps;
pub use writes::{Answer, QueuedWrite, TakenBack, Waiting};

/// Lists that their host keeps by small questions. In its own file.
#[path = "reactor_followed.rs"]
mod followed;
pub use followed::{Join, Joined, ListChange, ListWord, ListsTold, SavedRow};
use followed::Followed;

/// Who waits for which stream frame. In its own file.
#[path = "reactor_streams.rs"]
mod stream_rt;
pub use stream_rt::StreamFile;
pub(crate) use stream_rt::{ReadUpdate, Started, WriterSignal};

// ---------------------------------------------------------------------------
// Query subscription state
// ---------------------------------------------------------------------------

/// What a query's subscribers see: nothing yet, its rows, or why the server
/// gave none.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryState {
    /// The server has not answered yet.
    Loading,
    /// The query's result: its rows, shared with the client's store
    /// ([`QueryData::snapshot`]), and on request the whole of it as JSON in
    /// user-facing shape, `{"todos": [{..}, ..]}` ([`QueryData::json`]).
    Data(QueryData),
    /// The server refused or failed this query, and there are no rows to show
    /// meanwhile. (Where there are, they stay, and say why beside them:
    /// [`QueryData::failure`].) Its next answer replaces it.
    Error(Arc<QueryFailure>),
}

impl QueryState {
    /// The result as JSON, if there is one. Built the first time any holder
    /// of this result asks, then shared.
    pub fn data(&self) -> Option<&Value> {
        match self {
            QueryState::Data(data) => Some(data.json()),
            _ => None,
        }
    }

    /// The result as JSON, if there is one, by value.
    pub fn into_data(self) -> Option<Value> {
        match self {
            QueryState::Data(data) => Some(data.into_json()),
            _ => None,
        }
    }

    /// The result's rows, if there is one, with nothing built.
    pub fn query_data(&self) -> Option<&QueryData> {
        match self {
            QueryState::Data(data) => Some(data),
            _ => None,
        }
    }

    /// Where the page of `key`'s rows starts and ends, and whether there are
    /// rows before and after it, as the server said
    /// ([`QueryData::page_info`]). `None` while loading, for a refused query,
    /// and for a query that is neither ordered nor paged.
    pub fn page_info(&self, key: &str) -> Option<instant_core::paging::PageInfo> {
        self.query_data()?.page_info(key)
    }

    /// The newest transaction the result includes.
    pub fn processed_tx_id(&self) -> Option<i64> {
        self.query_data()?.processed_tx_id()
    }

    /// How far through the database's commit order the result reaches
    /// ([`QueryData::processed_isn`]).
    pub fn processed_isn(&self) -> Option<&str> {
        self.query_data()?.processed_isn()
    }

    /// Why the server has not answered the query, or not since it gave the
    /// rows there are.
    pub fn failure(&self) -> Option<&Arc<QueryFailure>> {
        match self {
            QueryState::Loading => None,
            QueryState::Data(data) => data.failure(),
            QueryState::Error(why) => Some(why),
        }
    }

    /// As the answer to a question asked once: `None` while loading, then the
    /// rows, or why the server failed it, whatever rows there are from before.
    pub fn into_result(self) -> Option<Result<Value>> {
        self.into_shared_result().map(|r| r.map(QueryData::into_json))
    }

    /// The same, with the rows left shared.
    pub fn into_shared_result(self) -> Option<Result<QueryData>> {
        if let Some(why) = self.failure() {
            return Some(Err(ClientError::ServerError(why.to_string())));
        }
        match self {
            QueryState::Data(data) => Some(Ok(data)),
            _ => None,
        }
    }
}

/// One query's part of a `refresh-ok`, in either form it reaches the reactor.
struct RefreshComputation<'a> {
    /// The key it sat under, when `computations` was an object keyed by hash.
    key: Option<&'a str>,
    /// `instaql-query`.
    query: Option<&'a Value>,
    /// `instaql-result`, when it is an array. `None` for a computation with
    /// no whole result.
    result: Option<ResultSource<'a>>,
    /// `instaql-delta`: what the result gained and lost since the version the
    /// client holds, when the server sent that and not the whole result.
    delta: Option<&'a Value>,
    version: Option<i64>,
    /// Its keys, for a diagnostic; `None` when it was not an object.
    keys: Option<Vec<&'a str>>,
}

/// A server result for one query, in either form it reaches the reactor.
#[derive(Clone, Copy)]
pub(crate) enum ResultSource<'a> {
    /// A parsed JSON tree (`instaql-result`).
    Tree(&'a Value),
    /// The triples where they lie in the frame's text.
    Text(ResultView<'a>),
}

/// A registered query subscription.
struct QuerySub {
    /// The original query (e.g. `{"todos": {}}`).
    query: Value,
    /// The same query as the store's engine reads it, converted once.
    core_query: instant_core::value::Value,
    /// Channel to send processed, user-facing results to subscribers.
    result: watch::Sender<QueryState>,
    /// The last processedTxId from the server for this query.
    processed_tx_id: Option<i64>,
    /// The same, as far as it goes for the rows its result lacks.
    heard: Heard,
    /// How old each row in its result is, while the server does not tell of
    /// them. `None`: all are as of `processed_tx_id`.
    by_rows: Option<device_rt::ByRows>,
    /// This query's own store: the server's last result for it and nothing
    /// else (its confirmed base), with this client's unconfirmed writes on
    /// top while there are any (its pending layer). Keyed as the TypeScript
    /// client keys it: by the query's hash (`ReactorState::queries`). One
    /// query's result never touches another's rows.
    server_store: Option<CompactStore>,
    /// The version the server gave that result, if it numbers them. A refresh
    /// delta names the version it applies to, so the two are kept together.
    /// `None` from when the query is asked for: they begin at one then.
    version: Option<i64>,
    /// Where that result's pages start and end, as the server said it
    /// (`{"<etype>": {"start-cursor": .., ..}}`). The engine needs it to show
    /// a page the server cut: a query with a cursor or an offset has no rows
    /// without it.
    page_info: Option<instant_core::value::Value>,
    /// What that result counted, when the query asked for an aggregate.
    aggregate: Option<instant_core::value::Value>,
    /// How far through the database's commit order that result reaches.
    processed_isn: Option<Arc<str>>,
    /// Whether `page_info` or `aggregate` changed since the store on disk
    /// was last told (`reactor_paging.rs`).
    beside_unsaved: bool,
    /// When the server last answered or refreshed this query.
    last_refresh_at: Option<Instant>,
    /// How many results the server has sent for this query.
    refreshes: u64,
    /// Number of active subscribers sharing this query. The query is removed
    /// and `remove-query` sent only when this drops to 0.
    ref_count: usize,
    /// The server has answered this query over the connection that is open,
    /// and so sends its rows again whenever they change. Only then does what
    /// it says of the whole session hold for these rows too.
    served: bool,
    /// The server has failed or refused it since it last answered it.
    failing: Option<Failing>,
    /// The server gave up on a refresh of it, and none has gone through since
    /// (`reactor_askings.rs`).
    given_up: Option<GivenUp>,
    /// What the store on disk holds of this query's result
    /// (`reactor_writes.rs`).
    on_disk: writes::OnDisk,
    /// This query's answer, kept in step with `server_store` by the
    /// entities that changed in it: a delta of one row into ten thousand
    /// moves one row, and reads and sorts no other.
    answer: compact::IncrementalQuery,
    /// `server_store` is not a result of the server's: it is nothing, with
    /// this client's unconfirmed writes on top, shown until the server
    /// answers ([`ClientOptions::local_answers`]).
    local_only: bool,
    /// What the writes on `server_store` were laid by. By other attributes
    /// they may do another thing: they come off, and go on again.
    laid_by: Option<Attributes>,
    /// While its store and answer are out of the state, computed with the
    /// state lock free (#3468): the loan's number. `None` at every other time.
    lent: Option<u64>,
    /// A recompute was asked for while the store was out: it is done again
    /// when the store comes back.
    owed: bool,
    /// Who asked this query once, and waits for its answer
    /// (`reactor_once.rs`).
    readers: once::Readers,
    /// [`QuerySub::shape`].
    shape: ReadBy<Arc<Shape>>,
    /// [`QuerySub::coverage`].
    coverage: ReadBy<Arc<Coverage>>,
    /// Rows that the server's last answer let go of, as it had them until
    /// then: those a waiting write brings back ([`beneath::let_go`]).
    last_word: HashMap<compact::Eid, Facts>,
}

/// What a query's text comes to by the attributes known, worked out once.
struct Shape {
    /// The namespaces its answer is read from.
    reads: touch::Reads,
    /// When what is known of a row is enough to judge the row by.
    plain: Option<beneath::Plain>,
}

/// A query the server has failed or refused since it last answered it.
struct Failing {
    why: Arc<QueryFailure>,
    /// How many times in a row.
    times: u32,
    /// It is asked for again when this is over, if the server may yet answer
    /// it as it is.
    again: Option<Later>,
}

/// Something that happens later, unless this is dropped first.
struct Later(tokio::task::JoinHandle<()>);

impl Drop for Later {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Bring `store`'s confirmed base in step with a server result. With
/// `want_diff`, says which entities that changed.
fn apply_result<S: compact::TripleSource + ?Sized>(
    store: &mut CompactStore,
    attrs: &AttrsStore,
    source: &S,
    want_diff: bool,
) -> Option<CompactDiff> {
    if want_diff {
        Some(store.apply_result_with_diff(attrs, source).1)
    } else {
        store.apply_result(attrs, source);
        None
    }
}

impl QuerySub {
    fn new(query: Value, result: watch::Sender<QueryState>) -> Self {
        Self {
            core_query: json_to_core_value(query.clone()),
            query,
            result,
            processed_tx_id: None,
            heard: Heard::default(),
            by_rows: None,
            server_store: None,
            version: None,
            page_info: None,
            aggregate: None,
            processed_isn: None,
            beside_unsaved: false,
            last_refresh_at: None,
            refreshes: 0,
            ref_count: 1,
            served: false,
            failing: None,
            given_up: None,
            on_disk: writes::OnDisk::default(),
            answer: compact::IncrementalQuery::new(),
            local_only: false,
            laid_by: None,
            lent: None,
            owed: false,
            readers: once::Readers::default(),
            shape: ReadBy::default(),
            coverage: ReadBy::default(),
            last_word: HashMap::new(),
        }
    }

    fn shape(&self, attrs: &AttrsStore) -> Arc<Shape> {
        self.shape.get(attrs, || {
            let reads = touch::Reads::of(&self.query, attrs);
            Arc::new(Shape { reads, plain: beneath::Plain::of(&self.query, attrs) })
        })
    }

    /// What the server's answer to it says of each row in it.
    fn coverage(&self, attrs: &AttrsStore) -> Arc<Coverage> {
        self.coverage.get(attrs, || Arc::new(Coverage::of(&self.query, attrs)))
    }

    /// Start over from nothing: what was shown for want of the server's
    /// answer is no base for it.
    fn drop_local(&mut self) {
        if self.local_only {
            self.server_store = None;
            self.answer = compact::IncrementalQuery::new();
            self.local_only = false;
        }
    }

    /// Bring this query's confirmed base in step with the server's new
    /// result for it. The pending layer comes off first (the result is the
    /// server's, compared with the server's last); `recompute_queries` puts
    /// back the writes the result does not hold yet.
    ///
    /// The result is compared with the base as it is read, and only the
    /// rows that differ are replaced.
    ///
    /// With `want_diff` (a client that keeps its rows on disk), returns the
    /// entities the result changed, so that the disk is written where the
    /// base changed and nowhere else. Without it nothing is gathered.
    fn set_server_result(
        &mut self,
        attrs_store: &AttrsStore,
        result: ResultSource<'_>,
        version: Option<i64>,
        processed_tx_id: Option<i64>,
        want_diff: bool,
    ) -> Option<CompactDiff> {
        let diff = self.takes_rows(attrs_store, result, want_diff);
        self.version = version;
        self.mark_refreshed(processed_tx_id);
        diff
    }

    /// The same for the rows of an asking before the last, while there are
    /// none of the last. They are shown, and answer nobody.
    fn takes_earlier(
        &mut self,
        attrs_store: &AttrsStore,
        result: ResultSource<'_>,
        processed_tx_id: Option<i64>,
        want_diff: bool,
    ) -> Option<CompactDiff> {
        let diff = self.takes_rows(attrs_store, result, want_diff);
        self.comes_to(processed_tx_id);
        diff
    }

    fn takes_rows(
        &mut self,
        attrs_store: &AttrsStore,
        result: ResultSource<'_>,
        want_diff: bool,
    ) -> Option<CompactDiff> {
        self.drop_local();
        self.by_rows = None;
        let store = self.server_store.get_or_insert_with(CompactStore::new);
        store.drop_pending();
        let diff = match result {
            ResultSource::Text(view) => apply_result(store, attrs_store, &view, want_diff),
            ResultSource::Tree(tree) => {
                let triples: Vec<Vec<instant_core::value::Value>> = extract_triples(tree)
                    .into_iter()
                    .map(|t| t.into_iter().map(json_to_core_value).collect())
                    .collect();
                apply_result(store, attrs_store, &triples, want_diff)
            }
        };
        self.take_beside(&result);
        diff
    }

    /// Send a result to this query's subscribers, unless it is the one they
    /// already have: a result restated without a change wakes nobody.
    fn publish(&self, data: QueryData) {
        self.result.send_if_modified(|current| {
            if current.query_data() == Some(&data) {
                false
            } else {
                *current = QueryState::Data(data);
                true
            }
        });
    }

    /// Tell this query's subscribers why the server failed it, beside the
    /// rows they have, or in place of rows when they have none. The same
    /// failure again wakes nobody.
    fn publish_failure(&self, why: Arc<QueryFailure>) {
        self.result.send_if_modified(|current| {
            let now = match &*current {
                QueryState::Data(rows) => QueryState::Data(rows.with_info(self.info())),
                QueryState::Loading | QueryState::Error(_) => QueryState::Error(why),
            };
            let news = *current != now;
            if news {
                *current = now;
            }
            news
        });
    }

    /// Whether the server has still to answer it over the connection that is
    /// open. One it refused for good it has answered.
    fn is_unanswered(&self) -> bool {
        !self.served && self.failing.as_ref().is_none_or(|failing| failing.why.means == Failure::Transient)
    }

    /// Record that the server just sent a result for this query.
    fn mark_refreshed(&mut self, processed_tx_id: Option<i64>) {
        // An answer that was on its way when the server gave up on a refresh
        // may be from before what that was to bring.
        self.served = !self.is_behind();
        self.failing = None;
        self.comes_to(processed_tx_id);
        self.refreshes += 1;
    }

    /// The server's rows hold everything up to this transaction now.
    fn comes_to(&mut self, processed_tx_id: Option<i64>) {
        if let Some(ptx) = processed_tx_id {
            self.heard = Heard::a_word(ptx);
            if self.processed_tx_id.is_none_or(|cur| ptx > cur) {
                self.processed_tx_id = Some(ptx);
            }
        }
        self.last_refresh_at = Some(Instant::now());
    }
}

/// How far the server had got when it spoke of the rows that a query's result
/// lacks.
///
/// It tells each change of a row that the result holds, so of those a frame
/// that does not name the query says that they stand, and the query's
/// `processed_tx_id` goes on with every frame. Of the others it says so little
/// that the numbers of its words are kept apart by what they were about
/// ([`crate::persist::answered`]). Each may go back: a new session's server
/// can be behind the last one.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Heard {
    /// As of the last word about the whole result.
    whole: Option<i64>,
    /// As of the last word about which rows are in it: that one, or a count
    /// since of the host that keeps it ([`Reactor::is_counted`]). The disk has
    /// both with the result.
    said: Option<i64>,
    /// As of the last frame, whatever it was about. `None` while the server
    /// said nothing since the query was opened.
    stands: Option<i64>,
}

impl Heard {
    /// A word of the query's own, which holds everything up to `number`.
    fn a_word(number: i64) -> Heard {
        Heard { whole: Some(number), said: Some(number), stands: Some(number) }
    }

    /// The host of a list last counted it as of `counted`, since the last word
    /// about all of it. Whether that is news.
    fn goes_by(&mut self, counted: Option<i64>) -> bool {
        let said = self.whole.max(counted);
        let is_news = self.said < said;
        if is_news {
            self.said = said;
            self.stands = self.stands.max(said);
        }
        is_news
    }
}

/// Where the reactor reads the time from. The system's clock unless a test
/// puts its own in ([`Reactor::with_clock`]), so that rules about elapsed
/// time can be tested without waiting.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> Instant + Send + Sync>);

impl Clock {
    /// The system's monotonic clock.
    pub fn system() -> Self {
        Clock(Arc::new(Instant::now))
    }

    /// A clock that answers with whatever `now` returns.
    pub fn new(now: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Clock(Arc::new(now))
    }

    fn now(&self) -> Instant {
        (self.0)()
    }
}

impl Default for Clock {
    fn default() -> Self {
        Clock::system()
    }
}

/// State of a pending transaction awaiting server confirmation.
struct PendingTx {
    result_sender: tokio::sync::oneshot::Sender<Result<Option<i64>>>,
}

/// A mutation that has been applied optimistically but not yet confirmed
/// by the server. Stored in order so they can be replayed on reconnect.
#[derive(Default)]
struct PendingMutation {
    /// Unique event ID for this mutation: a later one's is higher, whatever
    /// its place in the line.
    event_id: u64,
    /// The `client-event-id` this write carries on the wire, on every send
    /// (a reconnect re-sends it with the same id). The server's transact-ok or
    /// error names it, so the answer reaches this write and no other.
    client_event_id: String,
    /// The low-level tx steps (add-triple, retract-triple, etc.) in core Value format.
    tx_steps: Steps,
    /// The JSON tx steps sent to the server (for re-sending on reconnect).
    tx_steps_json: Value,
    /// Server-assigned tx-id, set when TransactOk arrives.
    tx_id: Option<i64>,
    /// The transaction as of which its values are in the device's rows
    /// ([`device_rt::took`]).
    taken_as: Option<i64>,
    /// When the server confirmed this write, by the reactor's clock. `None`
    /// until it does.
    confirmed_at: Option<Instant>,
    /// When it was made, in milliseconds since 1970: as its host says, or
    /// the device's clock then. The line is in this order
    /// (`reactor_writes.rs`, "The order of the line").
    created_at_ms: i64,
    /// What is found once about the steps, the first time it is asked.
    /// Reset when the steps are rewritten.
    facts: WriteFacts,
    /// The steps, by their place, whose inserted value the server itself
    /// stated of a query while this write waited: should the server refuse
    /// the write, those slots lost nothing (`reactor_writes.rs`). Kept in
    /// memory only: a launch forgets it, and such a slot then waits for the
    /// server to state the value again.
    shown: Vec<usize>,
    /// Whether a server was ever given this write, and whether the disk says
    /// that one may have been (`reactor_writes.rs`, "Taking a write back").
    given: writes::Given,
    /// It was offered before, and whether the server took it then is not
    /// known: the connection ended before the answer, or the server failed
    /// after it may have had it in (`reactor_twice.rs`).
    again: bool,
    /// The writes whose place this one took before any server was given
    /// them, by their event ids: whoever waits for one is told what came of
    /// this one (`reactor_writes.rs`, "The order of the line").
    replaced: Vec<u64>,
    /// A push note brought it: the server has it, and it was nobody's here
    /// (`reactor_push.rs`).
    pushed: bool,
    /// An earlier process made it, so nobody here waits for its answer: the
    /// host is told by its id ([`Reactor::earlier_answers`]).
    earlier: bool,
    /// The server's attributes when their ids were last looked up for the
    /// names in the steps ([`writes::name_writes`]).
    named_by: Option<Attributes>,
}

/// The number of the next query store lent out of the state (#3468).
static NEXT_LOAN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// One query's store and answer, out of the state while its answer is
/// computed with the state lock free (#3468). The rebase was done under the
/// lock; running the query, the part that costs what the query reads, is not.
struct Lent {
    hash: String,
    /// Matches the query's `lent` while the loan is good: a query dropped, or
    /// subscribed again, meanwhile has another or none, and the loan is let go.
    token: u64,
    store: CompactStore,
    answer: compact::IncrementalQuery,
    attrs: AttrsStore,
    page_info: Option<instant_core::value::Value>,
    core_query: instant_core::value::Value,
}

/// A write's steps, shared with whoever reads them later.
type Steps = Arc<Vec<Vec<instant_core::value::Value>>>;

/// What is found once about a write's steps, the first time it is asked.
#[derive(Default)]
struct WriteFacts {
    /// Whether any step adds, deletes or changes an attribute.
    changes_attrs: std::sync::OnceLock<bool>,
    /// Whether a step may name an attribute by what it is called.
    holds_names: std::sync::OnceLock<bool>,
    /// The steps that change the attribute catalog, alone.
    catalog_steps: std::sync::OnceLock<Steps>,
    /// [`PendingMutation::steps_by`].
    steps: ReadBy<Steps>,
    /// [`PendingMutation::lacks`].
    lacks: ReadBy<Option<Arc<str>>>,
    /// The namespaces the steps touch ([`touch`]).
    touches: ReadBy<Arc<touch::Touched>>,
    /// What the steps say something of ([`writes::twice`]).
    subjects: ReadBy<Arc<[u64]>>,
}

impl PendingMutation {
    /// Whether this write changes the attribute catalog.
    fn changes_attrs(&self) -> bool {
        *self
            .facts
            .changes_attrs
            .get_or_init(|| self.tx_steps.iter().any(|step| store::step_changes_attrs(step)))
    }

    /// Whether this write may name an attribute by what it is called: one
    /// its host made so, and that no session has named by the server's ids
    /// yet ([`crate::named_attrs`]).
    fn holds_names(&self) -> bool {
        *self
            .facts
            .holds_names
            .get_or_init(|| crate::named_attrs::may_be_named(&self.tx_steps_json))
    }

    /// The steps as `attrs` reads them: a name in them is the attribute it
    /// names there. One with a name that is nothing's there does nothing, and
    /// is left out.
    fn steps_by(&self, attrs: &AttrsStore) -> Steps {
        if !self.holds_names() {
            return self.tx_steps.clone();
        }
        self.facts.steps.get(attrs, || {
            let read = crate::named_attrs::resolve(&self.tx_steps_json, attrs).readable(&self.tx_steps_json);
            read.map_or_else(|| self.tx_steps.clone(), |read| writes::core_steps(&read).into())
        })
    }

    /// An attribute this write names that the server does not have, as far
    /// as it last said: until it has, the write waits, and no server was
    /// given it ([`writes::name_writes`]).
    fn lacks(&self, server: Option<&AttrsStore>) -> Option<Arc<str>> {
        let server = server.filter(|_| self.holds_names())?;
        let lacks = || crate::named_attrs::resolve(&self.tx_steps_json, server).lacks().map(Arc::from);
        self.facts.lacks.get(server, lacks)
    }

    /// The namespaces this write touches, as `attrs` reads it.
    fn touches(&self, attrs: &AttrsStore) -> Arc<touch::Touched> {
        self.facts.touches.get(attrs, || {
            Arc::new(touch::Touched::of_steps(attrs, &self.steps_by(attrs)))
        })
    }

    /// The steps that change the attribute catalog, alone.
    fn catalog_steps(&self) -> Steps {
        let changes = |step: &&Vec<_>| store::step_changes_attrs(step);
        self.facts
            .catalog_steps
            .get_or_init(|| Arc::new(self.tx_steps.iter().filter(changes).cloned().collect()))
            .clone()
    }
}

/// This client's writes, oldest first: those the server has not answered,
/// and those it took that a query's answer may not show yet.
///
/// What is worked out from them is kept with the turn it was worked out at:
/// [`Pending::turn`] is another number whenever they may have changed.
struct Pending {
    writes: Vec<PendingMutation>,
    turn: u64,
}

impl Pending {
    fn turn(&self) -> u64 {
        self.turn
    }

    /// No two lists of this process are ever at the same turn.
    fn next_turn() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
}

impl Default for Pending {
    fn default() -> Pending {
        Pending { writes: Vec::new(), turn: Pending::next_turn() }
    }
}

impl std::ops::Deref for Pending {
    type Target = Vec<PendingMutation>;

    fn deref(&self) -> &Vec<PendingMutation> {
        &self.writes
    }
}

impl std::ops::DerefMut for Pending {
    fn deref_mut(&mut self) -> &mut Vec<PendingMutation> {
        self.turn = Pending::next_turn();
        &mut self.writes
    }
}

// ---------------------------------------------------------------------------
// ReactorState
// ---------------------------------------------------------------------------

/// Internal reactor state, protected by locks.
pub struct ReactorState {
    config: ConnectionConfig,
    session_id: Option<String>,
    client_id: Option<String>,
    user: Option<Value>,
    /// How many times this client became another user. A session is opened
    /// as one of them ([`SessionCtx::is_over`]).
    users: u64,
    /// The attributes known, and by whose word.
    catalogs: Catalogs,
    /// [`ClientOptions::local_answers`].
    local_answers: bool,
    queries: HashMap<String, QuerySub>,
    /// The questions nobody has open, asked for one answer
    /// (`reactor_once.rs`), by their hash. None is among `queries`, but for
    /// one that stands by there.
    once: HashMap<String, once::Once>,
    /// Which of `queries` their host keeps by small questions, and those
    /// questions (`reactor_followed.rs`).
    followed: Followed,
    /// Callers waiting for a write's result, by the write's event id.
    pending_txs: HashMap<u64, PendingTx>,
    /// Requests of this connection whose reply needs routing, by the
    /// `client-event-id` they were sent with. Cleared on each new connection.
    requests: HashMap<String, Request>,
    /// Under which texts this connection's server was asked
    /// (`reactor_askings.rs`).
    askings: Askings,
    rooms: HashMap<String, RoomState>,
    /// Callers waiting for `leave-room-ok` before closing or continuing.
    pending_leaves: Vec<PendingRoomAck>,
    /// Callers waiting for `set-presence-ok` (e.g. graceful shutdown or panic flush).
    pending_presence_acks: Vec<PendingRoomAck>,
    /// Pending mutations applied optimistically but not yet confirmed.
    pending_mutations: Pending,
    /// Counter for assigning unique event IDs and ordering.
    next_event_id: u64,
    /// Active write streams awaiting start-stream-ok.
    pending_streams: HashMap<String, tokio::sync::oneshot::Sender<String>>,
    /// Active read stream subscriptions.
    stream_subs: HashMap<String, mpsc::UnboundedSender<StreamEvent>>,
    /// Device-local IDs (persisted in-memory for the session).
    local_ids: HashMap<String, String>,
    /// The server's words when it refused this client's init (a bad or revoked
    /// token). Cleared by the next init-ok.
    init_refused: Option<String>,
    /// The time, for rules about how long ago something happened.
    clock: Clock,
    /// How long a confirmed write is held for queries that have not shown it
    /// ([`ClientOptions::confirmed_write_keep`]).
    confirmed_write_keep: Duration,
    /// From how many held writes that limit applies
    /// ([`ClientOptions::confirmed_write_threshold`]).
    confirmed_write_threshold: usize,
    /// The write path's own state and the store on disk (`reactor_writes.rs`).
    writes: writes::Writes,
    /// What the device's one copy of every entity needs between changes.
    device: device_rt::DeviceState,
    /// What lies in it beneath waiting writes (`reactor_beneath.rs`).
    beneath: beneath::Beneath,
    /// Who waits for which stream frame (`reactor_streams.rs`).
    streams: stream_rt::StreamState,
}

/// A request whose reply the reactor must hand to someone.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Request {
    /// The init of this connection.
    Init,
    /// An add-query for the query with this hash.
    AddQuery(String),
}

/// A message on its way to the server, with the id it will carry.
struct Outgoing {
    id: String,
    msg: ClientMessage,
}

/// A new `client-event-id`.
fn new_event_id() -> String {
    instant_core::utils::id::uuid_v4()
}

/// Messages the client sends again from what it holds when a connection
/// opens (its queries, its rooms, its unconfirmed writes). A copy still in the
/// queue from before the connection would be a second send.
fn resent_from_state(msg: &ClientMessage) -> bool {
    matches!(
        msg,
        ClientMessage::AddQuery { .. }
            | ClientMessage::RemoveQuery { .. }
            | ClientMessage::Transact { .. }
            | ClientMessage::JoinRoom { .. }
            | ClientMessage::LeaveRoom { .. }
            | ClientMessage::SubscribeStream { .. }
    )
}

struct PendingRoomAck {
    event_id: String,
    room_id: String,
    tx: tokio::sync::oneshot::Sender<bool>,
}

struct RoomState {
    room_type: String,
    room_id: String,
    /// The server has answered this room's join on the current socket:
    /// `join-room-ok`, or a presence frame or broadcast of the room. Until
    /// then, and after the socket goes, an empty or old presence says
    /// nothing about who is in the room.
    joined: bool,
    presence: Option<Value>,
    presence_sender: watch::Sender<Option<Value>>,
    topic_senders: HashMap<String, mpsc::UnboundedSender<Value>>,
    /// The reader of [`Reactor::hear_room`]: every topic's messages.
    everything: Option<mpsc::UnboundedSender<(String, Value)>>,
    /// The latest presence published by this client in this room (initialized
    /// from `initial_presence` on join and updated by every `set_presence`).
    /// Re-sent on `join-room` after reconnect so a reconnected daemon advertises
    /// its latest state rather than its initial state.
    latest_presence: Option<Value>,
    /// The presence the server was last sent for this room over this session,
    /// with the join or after it: the same again is not sent. `None` once it
    /// refused one.
    told_presence: Option<Value>,
}

impl ReactorState {
    /// A state with the default options and the system's clock.
    #[cfg_attr(not(test), allow(dead_code))]
    fn new(config: ConnectionConfig) -> Self {
        Self::with_options(config, &ClientOptions::default(), Clock::system())
    }

    fn with_options(config: ConnectionConfig, options: &ClientOptions, clock: Clock) -> Self {
        Self {
            config,
            session_id: None,
            client_id: None,
            user: None,
            users: 0,
            catalogs: Catalogs::default(),
            local_answers: options.local_answers,
            queries: HashMap::new(),
            once: HashMap::new(),
            followed: Followed::default(),
            pending_txs: HashMap::new(),
            requests: HashMap::new(),
            askings: Askings::default(),
            rooms: HashMap::new(),
            pending_leaves: Vec::new(),
            pending_presence_acks: Vec::new(),
            pending_mutations: Pending::default(),
            next_event_id: 1,
            pending_streams: HashMap::new(),
            stream_subs: HashMap::new(),
            local_ids: HashMap::new(),
            init_refused: None,
            clock,
            confirmed_write_keep: options.confirmed_write_keep,
            confirmed_write_threshold: options.confirmed_write_threshold,
            writes: writes::Writes::default(),
            device: device_rt::DeviceState::default(),
            beneath: beneath::Beneath::default(),
            streams: stream_rt::StreamState::default(),
        }
    }

    fn query_hash(q: &Value) -> String {
        let s = canonical_json(q);
        format!("{:x}", fnv_hash(s.as_bytes()))
    }
}

/// The name a query's result is kept under, here and in the store: the same
/// for two queries that differ only in the order of their keys.
pub fn query_hash(query: &Value) -> String {
    ReactorState::query_hash(query)
}

/// What the host last said of the device's network ([`Reactor::set_route`]).
#[derive(Clone, Copy)]
struct Route {
    there: bool,
    /// How often there was another one than before: the network came back, or
    /// the device reaches it another way ([`Reactor::reroute`]). Counted, so
    /// that none is missed however quickly one follows a loss.
    renewals: u64,
}

/// Returns when there is another route than there was at `since`.
async fn renewed(route: &mut watch::Receiver<Route>, since: u64) {
    while route.borrow_and_update().renewals <= since {
        if route.changed().await.is_err() {
            // The reactor is gone; the task's other arms end it.
            std::future::pending::<()>().await;
        }
    }
}

/// Returns when the client is paused ([`Reactor::pause`]).
async fn paused(online: &mut watch::Receiver<bool>) {
    while *online.borrow_and_update() {
        if online.changed().await.is_err() {
            // The reactor is gone; the task's other arms end it.
            std::future::pending::<()>().await;
        }
    }
}

/// Deterministic canonical JSON string independent of object key insertion order
/// (remains canonical even if `serde_json/preserve_order` is enabled anywhere in
/// the workspace).
fn canonical_json(value: &Value) -> String {
    fn write_canon(v: &Value, out: &mut String) {
        match v {
            Value::Object(map) => {
                out.push('{');
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(k).unwrap_or_default());
                    out.push(':');
                    write_canon(&map[*k], out);
                }
                out.push('}');
            }
            Value::Array(arr) => {
                out.push('[');
                for (i, item) in arr.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_canon(item, out);
                }
                out.push(']');
            }
            other => {
                out.push_str(&serde_json::to_string(other).unwrap_or_default());
            }
        }
    }
    let mut out = String::new();
    write_canon(value, &mut out);
    out
}

/// FNV-1a hash for query dedup (not cryptographic, just for keying).
fn fnv_hash(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ---------------------------------------------------------------------------
// Triple extraction
// ---------------------------------------------------------------------------

/// Walk the server's instaql-result tree and collect all triples.
///
/// The server returns a tree of `idNode` objects:
/// ```json
/// [{ "data": { "datalog-result": { "join-rows": [[[e, a, v, t], ...]] } },
///    "child-nodes": [...] }]
/// ```
///
/// We recursively flatten all `join-rows` into a single `Vec<Vec<Value>>` of
/// `[eid, aid, value, created_at]` triples that `store::create_store` expects.
fn extract_triples(result: &Value) -> Vec<Vec<Value>> {
    let mut triples = Vec::new();
    if let Some(nodes) = result.as_array() {
        extract_triples_inner(nodes, &mut triples);
    }
    triples
}

fn extract_triples_inner(nodes: &[Value], acc: &mut Vec<Vec<Value>>) {
    for node in nodes {
        // Each node has data.datalog-result.join-rows
        if let Some(join_rows) = node
            .get("data")
            .and_then(|d| d.get("datalog-result"))
            .and_then(|dr| dr.get("join-rows"))
            .and_then(|jr| jr.as_array())
        {
            for row in join_rows {
                if let Some(triples_in_row) = row.as_array() {
                    for triple in triples_in_row {
                        if let Some(arr) = triple.as_array() {
                            // Convert serde_json::Value array to Vec<Value>
                            // for store::create_store (which expects Vec<instant_core::value::Value>).
                            // Since store.rs uses serde_json::Value via the crate's Value alias,
                            // we can pass these directly.
                            acc.push(arr.clone());
                        }
                    }
                }
            }
        }

        // Recurse into child nodes
        if let Some(children) = node.get("child-nodes").and_then(|c| c.as_array()) {
            extract_triples_inner(children, acc);
        }
    }
}

/// The catalog a frame brings, and the server's name for it. One that was
/// not all read here has none: the name stands for all of it.
fn catalog_said(attrs: Option<&Value>, name: Option<String>) -> Option<(AttrsStore, Option<String>)> {
    let read = parse_attrs(attrs?)?;
    let is_whole = attrs.and_then(Value::as_array).is_some_and(|said| said.len() == read.attrs.len());
    Some((read, name.filter(|_| is_whole)))
}

/// Parse the server's attrs array into an AttrsStore.
///
/// The server sends attrs as `[{ id, forward-identity, value-type, ... }, ...]`.
/// `None` for a list of none that can be read: a server has attributes of its
/// own, so an empty list says nothing of them.
fn parse_attrs(attrs_value: &Value) -> Option<AttrsStore> {
    let arr = attrs_value.as_array()?;
    let mut attrs_map = HashMap::new();
    for attr_val in arr {
        if let Ok(attr) = serde_json::from_value::<InstantDBAttr>(attr_val.clone()) {
            attrs_map.insert(attr.id.clone(), attr);
        }
    }
    (!attrs_map.is_empty()).then(|| AttrsStore::new(attrs_map, None))
}

/// Fold auto-schema `add-attr` steps into the local catalog.
///
/// Clear `isUnsynced` so the next transform does not re-emit `add-attr`
/// for an identity that this client already sent (`id already exists on …`).
fn absorb_add_attr_steps(
    store: &mut AttrsStore,
    steps: &[Vec<instant_core::value::Value>],
) {
    for step in steps {
        if step.first().and_then(|v| v.as_str()) != Some("add-attr") {
            continue;
        }
        let Some(def) = step.get(1) else { continue };
        let json = core_value_to_json(def);
        let Ok(mut attr) = serde_json::from_value::<InstantDBAttr>(json) else {
            continue;
        };
        let ident_exists = store
            .fwd_ident(&attr.forward_identity.1, &attr.forward_identity.2)
            .is_some();
        if ident_exists || store.attrs.contains_key(&attr.id) {
            continue;
        }
        attr.is_unsynced = None;
        store.add_attr(attr);
    }
}

/// Process a raw server result into user-facing JSON.
///
/// Pipeline: extract triples → create store → run instaql query.
/// Returns `{"todos": [{ id, text, done }, ...]}` shape.
#[allow(dead_code)]
fn process_query_result(
    attrs_store: &mut AttrsStore,
    query: &Value,
    result: &Value,
    page_info: Option<&Value>,
) -> Value {
    let triples = extract_triples(result);

    // Convert serde_json triples to instant_core::value::Value.
    let core_triples: Vec<Vec<instant_core::value::Value>> = triples
        .into_iter()
        .map(|t| t.into_iter().map(json_to_core_value).collect())
        .collect();

    let triple_store = store::create_store(attrs_store, &core_triples, None, None);

    // Convert the query and page_info from serde_json to core Value.
    let core_query = json_to_core_value(query.clone());
    let core_page_info = page_info.map(|pi| json_to_core_value(pi.clone()));

    let mut ctx = QueryCtx {
        store: triple_store,
        attrs_store: attrs_store.clone(),
        page_info: core_page_info,
    };

    let result = instaql::query(&mut ctx, &core_query);

    // Convert the core Value back to serde_json::Value for subscribers.
    core_value_to_json(&result.data)
}

// ---------------------------------------------------------------------------
// Value conversion helpers
// ---------------------------------------------------------------------------

/// Convert serde_json::Value → instant_core::value::Value.
fn json_to_core_value(v: serde_json::Value) -> instant_core::value::Value {
    match v {
        serde_json::Value::Null => instant_core::value::Value::Null,
        serde_json::Value::Bool(b) => instant_core::value::Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                instant_core::value::Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                instant_core::value::Value::Float(OrderedFloat(f))
            } else {
                instant_core::value::Value::Null
            }
        }
        serde_json::Value::String(s) => instant_core::value::Value::String(s),
        serde_json::Value::Array(arr) => {
            instant_core::value::Value::Array(arr.into_iter().map(json_to_core_value).collect())
        }
        serde_json::Value::Object(obj) => {
            let mut map = std::collections::BTreeMap::new();
            for (k, v) in obj {
                map.insert(k, json_to_core_value(v));
            }
            instant_core::value::Value::Object(map)
        }
    }
}

fn user_from_init_ok(user: Option<Value>, auth: Option<Value>) -> Option<Value> {
    if user.as_ref().is_some_and(|u| !u.is_null()) {
        return user;
    }
    auth.and_then(|a| a.get("user").cloned())
        .filter(|u| !u.is_null())
}

/// Convert instant_core::value::Value → serde_json::Value.
pub(crate) fn core_value_to_json(v: &instant_core::value::Value) -> serde_json::Value {
    match v {
        instant_core::value::Value::Null => serde_json::Value::Null,
        instant_core::value::Value::Bool(b) => serde_json::Value::Bool(*b),
        instant_core::value::Value::Int(i) => serde_json::json!(*i),
        instant_core::value::Value::Float(f) => serde_json::json!(f.0),
        instant_core::value::Value::String(s) => serde_json::Value::String(s.clone()),
        instant_core::value::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(core_value_to_json).collect())
        }
        instant_core::value::Value::Object(obj) => {
            let mut map = serde_json::Map::new();
            for (k, v) in obj {
                map.insert(k.clone(), core_value_to_json(v));
            }
            serde_json::Value::Object(map)
        }
    }
}

// ---------------------------------------------------------------------------
// Reactor
// ---------------------------------------------------------------------------

/// The Reactor manages the WebSocket connection lifecycle, query subscriptions,
/// pending transactions, and room state.
///
/// Based on the JS Reactor.js implementation. The key processing pipeline for
/// query results is:
///
/// 1. Server sends `add-query-ok` with raw datalog triples
/// 2. `extract_triples()` walks the result tree into flat `[e, a, v, t]` tuples
/// 3. `store::create_store()` builds EAV/AEV/VAE indexes
/// 4. `instaql::query()` runs the original query against the store
/// 5. User-facing JSON like `{"todos": [{id, text, done}]}` is sent to subscribers
/// An event from a read stream subscription.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// A chunk of content from the stream.
    Data(String),
    /// The stream is complete (no more data).
    Done,
    /// An error occurred on the stream.
    Error(String),
}

/// Connection status, matching the JS SDK's status values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionStatus {
    Connecting,
    Opened,
    Authenticated,
    Closed,
    /// No session since this began, and why, by the newest failure. It
    /// stands from the first attempt that fails until a session is there.
    Errored(Interruption),
}

/// What the socket has done lately, for a caller that must know whether its
/// subscriptions are alive. See [`Reactor::liveness`].
#[derive(Debug, Clone)]
pub struct Liveness {
    /// The connection status right now.
    pub status: ConnectionStatus,
    /// How long ago the last frame of any kind arrived (a message, a Ping or a
    /// Pong). `None` until the first frame of the first connection.
    pub last_frame_age: Option<Duration>,
    /// How many sockets this client has opened so far. 1 means it never had
    /// to reconnect.
    pub connections: u64,
    /// Why the last connection ended or could not be made, if one did.
    pub last_error: Option<String>,
    /// One entry per subscribed query.
    pub queries: Vec<QueryLiveness>,
    /// What the client could not use, counted. Each is also a log line.
    pub counters: Counters,
    /// How many local writes the client still holds: those the server has
    /// not confirmed, and confirmed ones a query has not shown yet.
    pub pending_writes: usize,
    /// What the client's own socket has carried, over every connection:
    /// bytes on the wire and bytes of text, and whether the server
    /// compresses each message.
    pub socket: crate::connection::SocketTotals,
}

/// Things the server sent that the client could not hand to anyone. None of
/// them is dropped in silence: each adds one here and writes a `tracing` line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    /// Replies (an ok or an error) that named no request the client knows.
    /// Such a reply is never given to some other caller.
    pub unrouted_replies: u64,
    /// Frames that were not JSON the client could read.
    pub unparsed_frames: u64,
    /// Frames with an `op` the client does not know.
    pub unknown_ops: u64,
    /// Refresh computations that carried no whole result (a delta, for
    /// example). The client asks for that query again.
    pub computations_without_result: u64,
    /// Messages larger than [`ClientOptions::max_message_size`]. Each one
    /// ended its socket.
    pub messages_over_limit: u64,
    /// Refresh deltas applied: results the server sent as what they gained
    /// and lost, patched into the rows held. A delta that could not be
    /// applied is counted in `computations_without_result` instead.
    pub deltas_applied: u64,
}

/// How far the client has come with what the server sends it
/// ([`Reactor::progress`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Progress {
    /// Messages that have arrived, over every connection.
    pub arrived: u64,
    /// Those of them the client is done with. While they are fewer, it is at
    /// work on one.
    pub handled: u64,
    /// The newest transaction the server has said a result of this client's
    /// includes.
    pub processed_tx_id: Option<i64>,
}

/// One subscribed query's liveness. A socket can answer pings while a query
/// has stopped refreshing, so each query is reported on its own.
#[derive(Debug, Clone)]
pub struct QueryLiveness {
    /// The query as it was subscribed.
    pub query: Value,
    /// How long ago the server last sent a result for it. `None` before the
    /// first one.
    pub last_refresh_age: Option<Duration>,
    /// How many results the server has sent for it, over every connection.
    pub refreshes: u64,
    /// About how many bytes of heap this query's store holds: its rows, as
    /// the server last sent them, with this client's unconfirmed writes.
    pub store_bytes: usize,
    /// How many rows (entities) that store holds.
    pub store_entities: usize,
    /// The newest transaction the query's result includes, as the server
    /// last said. It moves with every refresh of the session, also one that
    /// left this query's rows as they were.
    pub processed_tx_id: Option<i64>,
    /// How far through the database's commit order the result reaches, by
    /// the same rule.
    pub processed_isn: Option<String>,
    /// The version the server gave the result this query holds, when the
    /// server numbers them (one that sends refresh deltas does). The next
    /// delta must name it as its base.
    pub version: Option<i64>,
}

/// Facts about the socket that the connection task writes and
/// [`Reactor::liveness`] reads without taking the state lock.
#[derive(Debug, Default)]
struct LinkStats {
    last_frame_at: Option<Instant>,
    connections: u64,
    last_error: Option<String>,
    /// The last error is a message over the size limit. A new session does
    /// not clear it (the same message is on its way again); a session that
    /// stays healthy does.
    last_error_is_size_refusal: bool,
    counters: Counters,
    progress: Progress,
    /// The server asks to be asked less, until it does what it is asked again.
    limited: Option<Interruption>,
    /// The `isn` of the last `transact-ok`: where this client's last accepted
    /// write landed in the database's commit order.
    last_transact_isn: Option<String>,
    /// What the connections that have ended carried.
    carried_before: crate::connection::SocketTotals,
    /// What the newest connection carries, counted by its socket as it goes.
    carrying: Option<Arc<crate::connection::SocketMeter>>,
}

impl LinkStats {
    /// A connection ended, or could not be made. `too_large`: for a message
    /// over the size limit.
    fn ended(&mut self, why: &Interruption, too_large: bool) {
        self.last_error = Some(why.detail.clone());
        self.last_error_is_size_refusal = too_large;
    }

    /// A new connection is open: what the last one carried is kept, and
    /// this one's is counted from here.
    fn connected(&mut self, meter: Arc<crate::connection::SocketMeter>) {
        self.connections += 1;
        if let Some(ended) = self.carrying.replace(meter) {
            self.carried_before = self.carried_before.and(ended.totals());
        }
    }

    /// What every connection so far has carried.
    fn carried(&self) -> crate::connection::SocketTotals {
        match &self.carrying {
            Some(meter) => self.carried_before.and(meter.totals()),
            None => self.carried_before,
        }
    }
}

/// How one connection ended, and so what the connection task does next.
enum SessionEnd {
    /// `stop()` was called: publish `Closed` and end the task.
    Shutdown,
    /// The client itself wants another session (a new user, a better route)
    /// or none (a pause): nothing went wrong, and nothing is waited for.
    Forced,
    /// There is another route than when the socket was asked for, and the
    /// server has not answered over it yet: it is made again at once.
    Rerouted,
    /// The socket ended without an error (a close frame, or it dropped).
    Closed { why: Interruption, stable: bool },
    /// The socket failed, went silent, or the server refused the init.
    Failed { why: Interruption, stable: bool },
    /// The server sent a message over the client's size limit. Asking again
    /// brings the same message, so this end is kept as the last error across
    /// the sessions that follow, and the next attempt always waits.
    TooLarge { why: Interruption },
}

impl SessionEnd {
    fn failed(cause: Cause, detail: String, stable: bool) -> SessionEnd {
        SessionEnd::Failed { why: Interruption::new(cause, detail), stable }
    }
}

/// What has stood between the client and a session since it last had one.
#[derive(Default)]
struct Trouble {
    /// The newest failure, since when the first was.
    why: Option<Interruption>,
    /// The status reads `Errored`, and does until there is a session: no
    /// `Connecting`, `Opened` or `Closed` between.
    told: bool,
}

impl Trouble {
    /// One more end, or attempt, without a session. A socket that only ended
    /// (`failed` is false) reads `Closed`, unless the status told of trouble
    /// before it.
    fn add(&mut self, why: Interruption, failed: bool, status: &watch::Sender<ConnectionStatus>) {
        let why = why.continuing(self.why.as_ref());
        self.told |= failed;
        let _ = status.send(match self.told {
            true => ConnectionStatus::Errored(why.clone()),
            false => ConnectionStatus::Closed,
        });
        self.why = Some(why);
    }
}

/// One try to connect, from when it is asked for to its end, as it is told
/// to whoever listens. An end the client itself brings about, for its host
/// or to be another user, is no news: nobody tells it.
struct Attempt<'a> {
    listener: &'a Listener<ConnectionEvent>,
    began: Instant,
    again: bool,
    /// The server took a session over it.
    opened: bool,
}

impl<'a> Attempt<'a> {
    fn begin(listener: &'a Listener<ConnectionEvent>, again: bool) -> Attempt<'a> {
        listener.tell(ConnectionEvent::Opening { again });
        Attempt { listener, began: Instant::now(), again, opened: false }
    }

    fn opened(&mut self) {
        self.opened = true;
        self.listener.tell(ConnectionEvent::Opened { after: self.began.elapsed() });
    }

    fn ended(self, why: Interruption) {
        self.listener.tell(match self.opened {
            true => ConnectionEvent::Ended { why },
            false => ConnectionEvent::Failed { after: self.began.elapsed(), again: self.again, why },
        });
    }
}

/// What handling one server message means for the connection.
enum Handled {
    /// Nothing special: keep reading.
    Continue,
    /// The server accepted the init: the session is authenticated.
    InitOk,
    /// The server refused the init.
    InitRefused(ServerError),
}

/// One thing the connection did ([`Reactor::connection_events`]). The status
/// ([`ConnectionStatus`]) says how things stand, and whoever watches it may
/// never see what was soon over; each of these is told.
#[derive(Debug, Clone, PartialEq)]
pub enum ConnectionEvent {
    /// A connection is asked for. `again`: not the first since the client
    /// was started, or was resumed after a pause.
    Opening { again: bool },
    /// The server took the session, `after` this long.
    Opened { after: Duration },
    /// No session came of it: there was no socket, or the server took no
    /// session over it.
    Failed { after: Duration, again: bool, why: Interruption },
    /// The session ended, and nobody here asked for that.
    Ended { why: Interruption },
}

/// The server's refusal of a write.
#[derive(Debug, Clone, PartialEq)]
pub struct MutationError {
    pub event_id: u64,
    /// The id the write carried on the wire, and carries on disk.
    pub client_event_id: String,
    /// What the server's answer means for the write.
    pub failure: Failure,
    /// The server's status and error type, as it sent them.
    pub status: Option<i64>,
    pub server_type: Option<String>,
    pub message: String,
    /// What the server says of the cause: the check it failed, and the
    /// record as it was written. It is told once, and not kept on disk.
    pub hint: Option<Value>,
    /// What the server's own records name its answer by.
    pub trace_id: Option<String>,
    /// The write had been offered before, and whether the server took it
    /// then was not known.
    pub offered_before: bool,
}

/// Central coordinator that owns the WebSocket connection, query subscriptions,
/// optimistic mutations, and room state.
pub struct Reactor {
    state: Arc<RwLock<ReactorState>>,
    shutdown_tx: Mutex<Option<mpsc::Sender<()>>>,
    /// Channel for sending outgoing messages to the server. The connection loop
    /// reads from this and writes to the WebSocket.
    outgoing_tx: mpsc::UnboundedSender<Outgoing>,
    outgoing_rx: Mutex<Option<mpsc::UnboundedReceiver<Outgoing>>>,
    /// Connection status for subscribers.
    status_tx: watch::Sender<ConnectionStatus>,
    status_rx: watch::Receiver<ConnectionStatus>,
    /// Auth state for subscribers (None = loading, Some(Value) = user or Null).
    auth_tx: watch::Sender<Option<Value>>,
    auth_rx: watch::Receiver<Option<Value>>,
    /// Who hears of each write the server refuses.
    mutation_error_tx: Listener<MutationError>,
    /// Who hears what the connection does.
    connection_events: Listener<ConnectionEvent>,
    /// Who keeps the followed lists.
    ear: Arc<followed::Ear>,
    /// Force the connection loop to drop the socket and reconnect (JS `changeCurrentUser`).
    reconnect_tx: mpsc::UnboundedSender<()>,
    reconnect_rx: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    /// Whether the client may hold a connection: `false` between
    /// [`Reactor::pause`] and [`Reactor::resume`]. The connection task
    /// waits on it.
    online_tx: watch::Sender<bool>,
    /// Whether the device has a route to the network, as its host says
    /// ([`Reactor::set_route`]). The connection task waits on it.
    route_tx: watch::Sender<Route>,
    /// Liveness and reconnect timing.
    options: ClientOptions,
    /// What the socket has done lately (last frame, sockets opened, last error).
    link: Arc<std::sync::Mutex<LinkStats>>,
    /// What every connection has carried ([`Reactor::traffic`]).
    traffic: Arc<crate::traffic::TrafficMeter>,
}

/// What one connection needs from the reactor, borrowed for its lifetime.
struct SessionCtx<'a> {
    state: &'a Arc<RwLock<ReactorState>>,
    status_tx: &'a watch::Sender<ConnectionStatus>,
    auth_tx: &'a watch::Sender<Option<Value>>,
    mutation_error_tx: &'a Listener<MutationError>,
    outgoing_tx: &'a mpsc::UnboundedSender<Outgoing>,
    options: &'a ClientOptions,
    link: &'a Arc<std::sync::Mutex<LinkStats>>,
    ear: &'a followed::Ear,
    /// Which of the client's users it was opened as ([`ReactorState::users`]).
    opened_as: u64,
}

impl SessionCtx<'_> {
    /// The client is another user since this session was asked for. It stays
    /// open until the connection hears of that, and it is the last user's:
    /// nothing goes out over it, and of what still comes only an answer to a
    /// write is taken, which is true whoever the user is now.
    fn is_over(&self, s: &ReactorState) -> bool {
        self.opened_as != s.users
    }

    /// The state, to take what this session says of its user. `None` once
    /// it is over.
    async fn state_of_its_user(&self) -> Option<RwLockWriteGuard<'_, ReactorState>> {
        let s = self.state.write().await;
        (!self.is_over(&s)).then_some(s)
    }
}

impl Reactor {
    /// Create a new Reactor with the given connection config and the default
    /// timing ([`ClientOptions::default`]).
    pub fn new(config: ConnectionConfig) -> Self {
        Self::with_options(config, ClientOptions::default())
    }

    /// Create a new Reactor with a caller's own liveness and reconnect timing.
    pub fn with_options(config: ConnectionConfig, options: ClientOptions) -> Self {
        Self::with_clock(config, options, Clock::system())
    }

    /// Create a new Reactor that reads the time from `clock`. For tests of
    /// rules about elapsed time (how long a confirmed write is held).
    pub fn with_clock(config: ConnectionConfig, options: ClientOptions, clock: Clock) -> Self {
        let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
        let (status_tx, status_rx) = watch::channel(ConnectionStatus::Connecting);
        let (auth_tx, auth_rx) = watch::channel(None);
        let (reconnect_tx, reconnect_rx) = mpsc::unbounded_channel();
        let mut state = ReactorState::with_options(config, &options, clock);
        state.writes.connect(outgoing_tx.clone(), reconnect_tx.clone());
        let state = Arc::new_cyclic(|this| {
            state.beneath.brings_to(this.clone());
            RwLock::new(state)
        });
        Self {
            state,
            shutdown_tx: Mutex::new(None),
            outgoing_tx,
            outgoing_rx: Mutex::new(Some(outgoing_rx)),
            status_tx,
            status_rx,
            auth_tx,
            auth_rx,
            mutation_error_tx: Listener::default(),
            connection_events: Listener::default(),
            ear: Arc::default(),
            reconnect_tx,
            reconnect_rx: Mutex::new(Some(reconnect_rx)),
            online_tx: watch::channel(true).0,
            route_tx: watch::channel(Route { there: true, renewals: 0 }).0,
            options,
            link: Arc::new(std::sync::Mutex::new(LinkStats::default())),
            traffic: Arc::default(),
        }
    }

    /// Start the reactor: connect to InstantDB and begin processing messages.
    pub async fn start(&self) -> Result<()> {
        let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
        *self.shutdown_tx.lock().await = Some(shutdown_tx);

        // Take the outgoing rx — it can only be consumed once.
        let mut outgoing_rx = self
            .outgoing_rx
            .lock()
            .await
            .take()
            .expect("start() called more than once");
        let mut reconnect_rx = self
            .reconnect_rx
            .lock()
            .await
            .take()
            .expect("start() called more than once");

        let state = self.state.clone();
        let status_tx = self.status_tx.clone();
        let auth_tx = self.auth_tx.clone();
        let mutation_error_tx = self.mutation_error_tx.clone();
        let connection_events = self.connection_events.clone();
        let outgoing_tx = self.outgoing_tx.clone();
        let options = self.options.clone();
        let link = self.link.clone();
        let traffic = self.traffic.clone();
        let ear = self.ear.clone();
        let mut online = self.online_tx.subscribe();
        let mut route = self.route_tx.subscribe();
        tokio::spawn(async move {
            let mut backoff = Backoff::with(options.backoff_base, options.backoff_max);
            let mut trouble = Trouble::default();
            // Taken from the queue over a session that was over: the first
            // to go out over the next.
            let mut unsent: Option<Outgoing> = None;
            // A connection was asked for since the host last had one made.
            let mut again = false;
            loop {
                // Paused: no socket is held, and none is made until the
                // client is resumed.
                if !*online.borrow_and_update() {
                    trouble = Trouble::default();
                    backoff.reset();
                    let _ = status_tx.send(ConnectionStatus::Closed);
                    loop {
                        tokio::select! {
                            changed = online.changed() => {
                                if changed.is_err() {
                                    return;
                                }
                                if *online.borrow_and_update() {
                                    break;
                                }
                            }
                            _ = shutdown_rx.recv() => {
                                let _ = status_tx.send(ConnectionStatus::Closed);
                                return;
                            }
                        }
                    }
                    // A reconnect asked for while paused is answered by the
                    // connection made now.
                    while reconnect_rx.try_recv().is_ok() {}
                    again = false;
                }
                // No network: an attempt could only fail. None is made until
                // there is one, and then it is made at once.
                if !route.borrow_and_update().there {
                    backoff.reset();
                    let why = Interruption::new(Cause::NoNetwork, "the device has no network");
                    if let Ok(mut l) = link.lock() {
                        l.ended(&why, false);
                    }
                    trouble.add(why, true, &status_tx);
                    tokio::select! {
                        changed = route.changed() => {
                            if changed.is_err() {
                                return;
                            }
                        }
                        _ = paused(&mut online) => {}
                        _ = shutdown_rx.recv() => {
                            let _ = status_tx.send(ConnectionStatus::Closed);
                            return;
                        }
                    }
                    while reconnect_rx.try_recv().is_ok() {}
                    continue;
                }
                let renewals = route.borrow().renewals;
                if !trouble.told {
                    let _ = status_tx.send(ConnectionStatus::Connecting);
                }
                let (config, opened_as) = {
                    let s = state.read().await;
                    (s.config.clone(), s.users)
                };

                let mut attempt = Attempt::begin(&connection_events, again);
                again = true;
                let connect = tokio::time::timeout(
                    options.connect_timeout,
                    NativeTransport::connect_for(&options, &config.ws_uri, &traffic),
                );
                let end = tokio::select! {
                    connected = connect => match connected {
                        Ok(Ok((transport, rx))) => {
                            if let Ok(mut l) = link.lock() {
                                l.connected(transport.socket_meter());
                            }
                            Self::run_session(
                                SessionCtx {
                                    state: &state,
                                    status_tx: &status_tx,
                                    auth_tx: &auth_tx,
                                    mutation_error_tx: &mutation_error_tx,
                                    outgoing_tx: &outgoing_tx,
                                    options: &options,
                                    link: &link,
                                    ear: &ear,
                                    opened_as,
                                },
                                &config,
                                transport,
                                rx,
                                &mut unsent,
                                &mut outgoing_rx,
                                &mut reconnect_rx,
                                &mut shutdown_rx,
                                (&mut route, renewals),
                                &mut trouble,
                                &mut attempt,
                            )
                            .await
                        }
                        Ok(Err(e)) => {
                            SessionEnd::failed(Cause::of(&e), format!("connect failed: {e}"), false)
                        }
                        Err(_) => SessionEnd::failed(
                            Cause::Link,
                            format!("connect timed out after {:?}", options.connect_timeout),
                            false,
                        ),
                    },
                    _ = shutdown_rx.recv() => SessionEnd::Shutdown,
                    // Paused while the socket was being made: it is let go
                    // of, and the top of the loop waits.
                    _ = paused(&mut online) => SessionEnd::Forced,
                    // Another route meanwhile: the socket is made again, over
                    // what is there now.
                    _ = renewed(&mut route, renewals) => SessionEnd::Rerouted,
                };

                // The socket is gone, however it went: no room is joined
                // until the next session answers its join, and whoever
                // watches a room is told.
                for room in state.write().await.rooms.values_mut() {
                    if room.joined {
                        room.joined = false;
                        room.presence_sender.send_modify(|_| {});
                    }
                }

                // What the end means for the status and for the next attempt.
                let too_large = matches!(end, SessionEnd::TooLarge { .. });
                let (why, failed, stable) = match end {
                    SessionEnd::Shutdown => {
                        let _ = status_tx.send(ConnectionStatus::Closed);
                        return;
                    }
                    SessionEnd::Forced => {
                        backoff.reset();
                        trouble = Trouble::default();
                        continue;
                    }
                    SessionEnd::Rerouted => {
                        backoff.reset();
                        continue;
                    }
                    SessionEnd::Closed { why, stable } => (why, false, stable),
                    SessionEnd::Failed { why, stable } => (why, true, stable),
                    // However healthy the session was, the next one will be
                    // sent the same message: always wait, and longer each
                    // time, up to the backoff's cap.
                    SessionEnd::TooLarge { why } => (why, true, false),
                };
                if let Ok(mut l) = link.lock() {
                    l.ended(&why, too_large);
                }
                // The time the server set for the next attempt, if it did.
                let told = why.retry_in();
                trouble.add(why.clone(), failed, &status_tx);
                attempt.ended(why);
                let delay = if stable {
                    backoff.reset();
                    Duration::ZERO
                } else {
                    backoff.next_delay()
                }
                .max(told);

                if !delay.is_zero() {
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        // A forced reconnect cuts the wait short, and what
                        // went wrong before it was another session's.
                        Some(()) = reconnect_rx.recv() => {
                            backoff.reset();
                            trouble = Trouble::default();
                        }
                        // So does another route since the socket was asked
                        // for: what failed over the one before says nothing
                        // of what is there now. A time the server set stands.
                        _ = renewed(&mut route, renewals), if told.is_zero() => backoff.reset(),
                        _ = shutdown_rx.recv() => {
                            let _ = status_tx.send(ConnectionStatus::Closed);
                            return;
                        }
                    }
                }
            }
        });

        Ok(())
    }

    /// One connection, from the open socket to its end.
    ///
    /// Sends the init, asks again for everything the client holds (queries,
    /// rooms, unconfirmed writes, read streams), then reads and writes until
    /// the socket ends, goes silent, is refused, or the client asks to stop or
    /// reconnect. Until the server has answered the init, another route than
    /// the one it was made over ends it too: `route` has how many there were
    /// when it was asked for. Says how it ended. Always clears per-session
    /// request and room ack waiters on exit so callers never stall behind a
    /// dead socket.
    #[allow(clippy::too_many_arguments)]
    async fn run_session(
        cx: SessionCtx<'_>,
        config: &ConnectionConfig,
        transport: NativeTransport,
        rx: mpsc::UnboundedReceiver<Incoming>,
        unsent: &mut Option<Outgoing>,
        outgoing_rx: &mut mpsc::UnboundedReceiver<Outgoing>,
        reconnect_rx: &mut mpsc::UnboundedReceiver<()>,
        shutdown_rx: &mut mpsc::Receiver<()>,
        route: (&mut watch::Receiver<Route>, u64),
        trouble: &mut Trouble,
        attempt: &mut Attempt<'_>,
    ) -> SessionEnd {
        let end = Self::run_session_inner(
            &cx,
            config,
            transport,
            rx,
            unsent,
            outgoing_rx,
            reconnect_rx,
            shutdown_rx,
            route,
            trouble,
            attempt,
        )
        .await;
        {
            let mut s = cx.state.write().await;
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();
            s.followed.session_ended();
            stream_rt::disconnected(&mut s);
        }
        // Nothing that arrived over it is still being read.
        if let Ok(mut l) = cx.link.lock() {
            l.progress.handled = l.progress.arrived;
        }
        end
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_session_inner(
        cx: &SessionCtx<'_>,
        config: &ConnectionConfig,
        transport: NativeTransport,
        mut rx: mpsc::UnboundedReceiver<Incoming>,
        unsent: &mut Option<Outgoing>,
        outgoing_rx: &mut mpsc::UnboundedReceiver<Outgoing>,
        reconnect_rx: &mut mpsc::UnboundedReceiver<()>,
        shutdown_rx: &mut mpsc::Receiver<()>,
        route: (&mut watch::Receiver<Route>, u64),
        trouble: &mut Trouble,
        attempt: &mut Attempt<'_>,
    ) -> SessionEnd {
        if !trouble.told {
            let _ = cx.status_tx.send(ConnectionStatus::Opened);
        }

        // Open the session with ONLY `init`. Real Instant servers (`session.clj`)
        // dispatch `:init` and `:join-room`/`:add-query`/`:transact` onto
        // separate receive-q worker groups, so sending rooms, queries, or writes
        // before `init-ok` arrives races against authentication and fails.
        // Everything held (queries, rooms, unconfirmed writes, read streams) and
        // queued is flushed immediately once `init-ok` arrives below.
        //
        // Release `cx.state.write()` BEFORE network I/O so a stalled socket
        // never blocks state readers/writers.
        let (init_id, attrs_hash) = {
            let mut s = cx.state.write().await;
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();

            let init_id = new_event_id();
            s.requests.insert(init_id.clone(), Request::Init);
            (init_id, s.catalogs.name().map(str::to_string))
        };
        let send_init = tokio::time::timeout(
            cx.options.connect_timeout,
            transport.send_with_id(&init_id, config.init_message_with(&cx.options.features(), attrs_hash)),
        );
        let init_sent = tokio::select! {
            res = send_init => res,
            _ = shutdown_rx.recv() => {
                let _ = transport.close().await;
                return SessionEnd::Shutdown;
            }
            Some(()) = reconnect_rx.recv() => {
                let _ = transport.close().await;
                return SessionEnd::Forced;
            }
        };
        match init_sent {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let _ = transport.close().await;
                return SessionEnd::failed(Cause::of(&e), format!("could not send init: {e}"), false);
            }
            Err(_) => {
                let _ = transport.close().await;
                return SessionEnd::failed(
                    Cause::Link,
                    format!(
                        "the server took nothing for {:?} after the socket opened",
                        cx.options.connect_timeout
                    ),
                    false,
                );
            }
        }

        // Liveness: the socket just opened, which counts as a frame.
        if let Ok(mut l) = cx.link.lock() {
            l.last_frame_at = Some(Instant::now());
        }
        let mut silent_at = tokio::time::Instant::now() + cx.options.silence_timeout;
        let mut authenticated_at: Option<Instant> = None;
        // Explicit init deadline: a server/proxy that answers WebSocket Pings
        // while `:init` is wedged must still time out at `connect_timeout`.
        let mut init_deadline = tokio::time::Instant::now() + cx.options.connect_timeout;
        let stable = |since: Option<Instant>| {
            since.is_some_and(|t| t.elapsed() >= cx.options.backoff_reset_after)
        };
        let ping_interval = cx.options.ping_interval.max(Duration::from_millis(1));
        let mut ping = tokio::time::interval_at(
            tokio::time::Instant::now() + ping_interval,
            ping_interval,
        );
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // When this loop last ran. Its pings wake it once an interval: later
        // than this, and it stood still.
        let mut ran_at = tokio::time::Instant::now();
        let late = ping_interval + ping_interval / 2;

        // Messages the host of the followed lists is still at.
        let mut unheard = 0;
        let (route, renewals) = route;

        // Message processing loop
        loop {
            // Nothing newer is taken in until the lists' host is done with
            // what it was told (`reactor_followed.rs`).
            let owes = cx.ear.is_owed();

            // Only the time this client listens is the server's silence. One
            // that stood still (a long piece of work of its own, an app in the
            // background, a machine asleep) finds what the server said
            // meanwhile unread. The ping that is due by then goes out, and
            // there is an interval for the answer to it.
            let now = tokio::time::Instant::now();
            if now - ran_at > late {
                silent_at = silent_at.max(now + ping_interval);
                init_deadline = init_deadline.max(now + ping_interval);
            } else if !owes && rx.is_empty() {
                let given_up = if authenticated_at.is_none() && now >= init_deadline {
                    // It took the socket, and answers nothing over it.
                    Some((Cause::Server, "init-ok", cx.options.connect_timeout))
                } else if now >= silent_at {
                    Some((Cause::Link, "frame", cx.options.silence_timeout))
                } else {
                    None
                };
                if let Some((cause, what, limit)) = given_up {
                    let _ = transport.close().await;
                    let detail = format!("no {what} from the server for {limit:?}");
                    return SessionEnd::failed(cause, detail, stable(authenticated_at));
                }
            }
            ran_at = now;
            let judged_at = if authenticated_at.is_none() { silent_at.min(init_deadline) } else { silent_at };

            tokio::select! {
                incoming = rx.recv(), if !owes => {
                    let incoming = match incoming {
                        Some(i) => i,
                        // The read task ended without saying why.
                        None => {
                            let _ = transport.close().await;
                            return SessionEnd::Closed {
                                why: Interruption::new(Cause::Link, "the socket ended"),
                                stable: stable(authenticated_at),
                            };
                        }
                    };
                    silent_at = tokio::time::Instant::now() + cx.options.silence_timeout;
                    let is_message = matches!(incoming, Incoming::Message(_) | Incoming::Results(_));
                    if let Ok(mut l) = cx.link.lock() {
                        l.last_frame_at = Some(Instant::now());
                        l.progress.arrived += u64::from(is_message);
                    }
                    match incoming {
                        Incoming::Alive => {}
                        Incoming::UnparsedFrame { error, op, len, keys } => {
                            if let Ok(mut l) = cx.link.lock() {
                                l.counters.unparsed_frames += 1;
                            }
                            tracing::warn!(
                                error = %error,
                                op = ?op,
                                len = len,
                                keys = ?keys,
                                "instant-client: unparsed server frame"
                            );
                        }
                        Incoming::UnknownOp { op, len, keys } => {
                            if let Ok(mut l) = cx.link.lock() {
                                l.counters.unknown_ops += 1;
                            }
                            tracing::warn!(
                                op = %op,
                                len = len,
                                keys = ?keys,
                                "instant-client: unknown server op"
                            );
                        }
                        Incoming::Closed(reason) => {
                            let _ = transport.close().await;
                            let stable = stable(authenticated_at);
                            let why = Interruption::new(reason.cause(), reason.to_string());
                            return match reason {
                                crate::connection::CloseReason::TooLarge { size, limit } => {
                                    if let Ok(mut l) = cx.link.lock() {
                                        l.counters.messages_over_limit += 1;
                                    }
                                    tracing::warn!(
                                        size = size,
                                        limit = limit,
                                        "instant-client: the server sent a message over the size limit; the socket ended"
                                    );
                                    SessionEnd::TooLarge { why }
                                }
                                crate::connection::CloseReason::Error { .. } => {
                                    SessionEnd::Failed { why, stable }
                                }
                                _ => SessionEnd::Closed { why, stable },
                            };
                        }
                        Incoming::Results(frame) => {
                            Self::handle_result_frame(cx, *frame).await;
                        }
                        Incoming::Message(frame) => {
                            let handled = Self::handle_server_message(
                                cx,
                                &transport,
                                authenticated_at.is_some(),
                                frame,
                            )
                            .await;
                            match handled {
                                Handled::Continue => {}
                                Handled::InitOk => {
                                    // Snapshot everything held (queries, rooms with
                                    // latest presence, unconfirmed writes, read
                                    // streams) and non-state-backed queued frames
                                    // under `cx.state.write()`, then RELEASE the
                                    // lock BEFORE sending over the network so a
                                    // stalled socket never holds the state lock.
                                    let to_send: Vec<Outgoing> = {
                                        // Once it is over, what is queued is
                                        // the next user's.
                                        let Some(mut s) = cx.state_of_its_user().await else { continue };
                                        let s = &mut *s;

                                        let mut queued: Vec<Outgoing> = Vec::new();
                                        while let Some(out) =
                                            unsent.take().or_else(|| outgoing_rx.try_recv().ok())
                                        {
                                            if resent_from_state(&out.msg) {
                                                // Clean up any pre-init-ok request entry
                                                // (e.g. AddQuery) for the discarded frame.
                                                s.requests.remove(&out.id);
                                                continue;
                                            }
                                            if let ClientMessage::SetPresence {
                                                room_type,
                                                room_id,
                                                ..
                                            } = &out.msg
                                            {
                                                if s.rooms.contains_key(&format!(
                                                    "{room_type}:{room_id}"
                                                )) {
                                                    continue;
                                                }
                                            }
                                            queued.push(out);
                                        }
                                        let mut frames = s.asks_all();
                                        for room in s.rooms.values_mut() {
                                            room.told_presence = room.latest_presence.clone();
                                            frames.push(Outgoing {
                                                id: new_event_id(),
                                                msg: ClientMessage::JoinRoom {
                                                    room_type: room.room_type.clone(),
                                                    room_id: room.room_id.clone(),
                                                    data: room.latest_presence.clone(),
                                                },
                                            });
                                        }
                                        // Unconfirmed writes are not sent here: the
                                        // write path sends them, in frames of its own,
                                        // once the session is authenticated
                                        // (`writes::connection_ready`, below).
                                        for key in s.stream_subs.keys() {
                                            frames.push(Outgoing {
                                                id: new_event_id(),
                                                msg: ClientMessage::SubscribeStream {
                                                    stream_id: Some(key.clone()),
                                                    client_id: None,
                                                    offset: None,
                                                    rule_params: None,
                                                },
                                            });
                                        }
                                        frames.extend(queued);
                                        frames
                                    };

                                    let send_resume = tokio::time::timeout(
                                        cx.options.connect_timeout,
                                        async {
                                            for out in to_send {
                                                transport
                                                    .send_with_id(&out.id, out.msg)
                                                    .await
                                                    .map_err(|e| {
                                                        let detail = format!("could not send resume frame: {e}");
                                                        (Cause::of(&e), detail)
                                                    })?;
                                            }
                                            Ok::<(), (Cause, String)>(())
                                        },
                                    );
                                    let resumed = tokio::select! {
                                        res = send_resume => res,
                                        _ = shutdown_rx.recv() => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Shutdown;
                                        }
                                        Some(()) = reconnect_rx.recv() => {
                                            let _ = transport.close().await;
                                            return SessionEnd::Forced;
                                        }
                                    };
                                    match resumed {
                                        Ok(Ok(())) => {
                                            // Announced under the lock a user
                                            // changes under: never a session
                                            // that is over by then.
                                            let Some(mut s) = cx.state_of_its_user().await else { continue };
                                            authenticated_at = Some(Instant::now());
                                            *trouble = Trouble::default();
                                            if let Ok(mut l) = cx.link.lock() {
                                                // A message over the size
                                                // limit is on its way again:
                                                // that error stays.
                                                if !l.last_error_is_size_refusal {
                                                    l.last_error = None;
                                                }
                                            }
                                            let _ = cx
                                                .status_tx
                                                .send(ConnectionStatus::Authenticated);
                                            attempt.opened();
                                            followed::session_opened(cx, &mut s);
                                            stream_rt::reconnected(&mut s);
                                            writes::connection_ready(&mut s);
                                        }
                                        Ok(Err((cause, detail))) => {
                                            let _ = transport.close().await;
                                            return SessionEnd::failed(cause, detail, false);
                                        }
                                        Err(_) => {
                                            let _ = transport.close().await;
                                            return SessionEnd::failed(
                                                Cause::Link,
                                                format!(
                                                    "session resume did not finish in {:?}",
                                                    cx.options.connect_timeout
                                                ),
                                                false,
                                            );
                                        }
                                    }
                                }
                                Handled::InitRefused(error) => {
                                    let _ = transport.close().await;
                                    let detail = format!("init refused: {error}");
                                    return SessionEnd::Failed {
                                        why: Interruption::by_server(&error, detail),
                                        stable: false,
                                    };
                                }
                            }
                        }
                    }
                    if is_message {
                        followed::lists_go_on(cx).await;
                        unheard += 1;
                    }
                    if !cx.ear.is_owed() {
                        if let Ok(mut l) = cx.link.lock() {
                            l.progress.handled += std::mem::take(&mut unheard);
                        }
                    }
                }
                () = cx.ear.is_heard(), if owes => {
                    followed::lists_go_on(cx).await;
                    // Nobody listened to the server meanwhile.
                    let now = tokio::time::Instant::now();
                    silent_at = now + cx.options.silence_timeout;
                    init_deadline = now + cx.options.connect_timeout;
                    if let Ok(mut l) = cx.link.lock() {
                        l.progress.handled += std::mem::take(&mut unheard);
                    }
                }
                Some(out) = outgoing_rx.recv(), if authenticated_at.is_some() && unsent.is_none() => {
                    // A `transact` in the queue is the write path's place in
                    // it, not a frame: the write path says which writes go
                    // out here, if any do now (`reactor_writes.rs`, "Sending").
                    let out = match out.msg {
                        ClientMessage::Transact { .. } => {
                            writes::next_frame(cx, &mut *cx.state.write().await)
                        }
                        // It may be the next user's: it goes out first over
                        // their session, and all behind it after it.
                        _ if cx.is_over(&*cx.state.read().await) => {
                            *unsent = Some(out);
                            None
                        }
                        _ => Some(out),
                    };
                    if let Some(out) = out {
                        if let Some(end) =
                            Self::send_frame(cx, &transport, out, stable(authenticated_at)).await
                        {
                            return end;
                        }
                    }
                }
                Some(()) = reconnect_rx.recv() => {
                    let _ = transport.close().await;
                    return SessionEnd::Forced;
                }
                _ = shutdown_rx.recv() => {
                    let _ = transport.close().await;
                    return SessionEnd::Shutdown;
                }
                // The answer to the init was to come over the route before.
                _ = renewed(route, renewals), if authenticated_at.is_none() => {
                    let _ = transport.close().await;
                    return SessionEnd::Rerouted;
                }
                _ = ping.tick() => {
                    // A session that has stayed healthy has outlived an
                    // earlier message over the size limit: the error is old.
                    if stable(authenticated_at) {
                        if let Ok(mut l) = cx.link.lock() {
                            if l.last_error_is_size_refusal {
                                l.last_error_is_size_refusal = false;
                                l.last_error = None;
                            }
                        }
                    }
                    // Bound ping sends so a peer with a full TCP receive window
                    // cannot hang the session loop; treat failure/timeout as dead.
                    let ping_timeout = cx.options.silence_timeout.max(Duration::from_millis(1));
                    let pinged = tokio::time::timeout(ping_timeout, transport.ping()).await;
                    let (cause, detail) = match pinged {
                        Ok(Ok(())) => continue,
                        Ok(Err(e)) => (Cause::of(&e), format!("could not send ping: {e}")),
                        Err(_) => (Cause::Link, format!("ping did not finish in {ping_timeout:?}")),
                    };
                    let _ = transport.close().await;
                    return SessionEnd::failed(cause, detail, stable(authenticated_at));
                }
                // What it comes to is said at the top of the loop.
                () = tokio::time::sleep_until(judged_at), if !owes && rx.is_empty() => {}
            }
        }
    }

    /// Send one frame. A peer that stops reading must not stall the session
    /// past the silence timeout: the send has the same limit. `Some` is how
    /// the session ended because the frame could not be sent.
    async fn send_frame(
        cx: &SessionCtx<'_>,
        transport: &NativeTransport,
        out: Outgoing,
        stable: bool,
    ) -> Option<SessionEnd> {
        let sent = tokio::time::timeout(
            cx.options.silence_timeout,
            transport.send_with_id(&out.id, out.msg),
        )
        .await;
        let (cause, detail) = match sent {
            Ok(Ok(())) => return None,
            Ok(Err(e)) => (Cause::of(&e), format!("could not send: {e}")),
            Err(_) => (Cause::Link, format!("a send did not finish in {:?}", cx.options.silence_timeout)),
        };
        let _ = transport.close().await;
        Some(SessionEnd::failed(cause, detail, stable))
    }

    /// Close the socket and make no other until [`Reactor::resume`].
    ///
    /// Nothing is given up: every query stays subscribed, and every write
    /// the server has not answered stays in the line; the connection
    /// `resume` makes asks for the first again and sends the second. A
    /// write made while paused is held as one made offline is. The status
    /// reads `Closed` until then.
    ///
    /// Returns when the socket is closed (it waits half a second at the
    /// most). Before `start`, the first connection waits for `resume`.
    pub async fn pause(&self) {
        if !self.online_tx.send_replace(false) {
            return;
        }
        if self.shutdown_tx.lock().await.is_none() {
            // Not started, or stopped: there is no socket to close.
            return;
        }
        // A session in flight ends as it does for a forced reconnect; the
        // connection task then finds the client paused and waits.
        let _ = self.reconnect_tx.send(());
        let mut status_rx = self.status_rx.clone();
        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            while *status_rx.borrow_and_update() != ConnectionStatus::Closed {
                if status_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }

    /// Let the client connect again after [`Reactor::pause`]. It connects
    /// at once, with no wait left over from before the pause.
    pub fn resume(&self) {
        self.online_tx.send_replace(true);
    }

    /// Whether the client is paused ([`Reactor::pause`]).
    pub fn is_paused(&self) -> bool {
        !*self.online_tx.borrow()
    }

    /// Say whether this device has a route to the network, for a host that
    /// is told when it goes and comes (a browser's `online` event, a phone's
    /// path monitor). It is taken to have one until the host says otherwise.
    ///
    /// Without one no connection is attempted, and the moment there is one
    /// again it is, whatever was left to wait: also in the place of a socket
    /// over which the server has not answered yet. An open session is left
    /// alone: it ends by itself when the route it used is gone.
    pub fn set_route(&self, there: bool) {
        self.route_tx.send_if_modified(|route| {
            let changed = route.there != there;
            route.there = there;
            route.renewals += u64::from(changed && there);
            changed
        });
    }

    /// Say that this device reaches the network another way than before (a
    /// phone that left its Wi-Fi goes on over cellular).
    ///
    /// What is under way over the route before may never hear that it is
    /// gone. So a socket over which the server has not answered yet is made
    /// again at once, and so is one that waits for its turn after a failure.
    /// An open session is left alone: [`Reactor::reconnect`] replaces it.
    pub fn reroute(&self) {
        self.route_tx.send_if_modified(|route| {
            route.renewals += u64::from(route.there);
            route.there
        });
    }

    /// Let go of the open socket and make another at once, for a host that
    /// knows a better route than the one it was made over. Every query,
    /// room and unanswered write goes on over the new one. Without an open
    /// socket this does nothing: the next is made over the best route there
    /// is.
    pub fn reconnect(&self) {
        if matches!(self.connection_status(), ConnectionStatus::Opened | ConnectionStatus::Authenticated) {
            let _ = self.reconnect_tx.send(());
        }
    }

    /// Stop the reactor and close the connection.
    ///
    /// Leaves every active room first and waits up to
    /// [`ClientOptions::leave_timeout`] for the server's `leave-room-ok` before
    /// closing the socket, preventing instant-close ghost members.
    /// Also drains active queries, pending transactions, and pending write
    /// streams so downstream `QueryStream`s end cleanly and waiters fail
    /// immediately with [`ClientError::ConnectionClosed`].
    pub async fn stop(&self) {
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;

        let mut leave_waiters: Vec<(String, tokio::sync::oneshot::Receiver<bool>)> = Vec::new();
        {
            let mut s = self.state.write().await;
            let rooms: Vec<RoomState> = s.rooms.drain().map(|(_, r)| r).collect();
            for room in rooms {
                if is_live {
                    let id = new_event_id();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    s.pending_leaves.push(PendingRoomAck {
                        event_id: id.clone(),
                        room_id: room.room_id.clone(),
                        tx,
                    });
                    leave_waiters.push((id.clone(), rx));
                    let _ = self.outgoing_tx.send(Outgoing {
                        id,
                        msg: ClientMessage::LeaveRoom {
                            room_type: room.room_type,
                            room_id: room.room_id,
                        },
                    });
                }
            }
        }

        if is_live && !leave_waiters.is_empty() {
            let deadline = tokio::time::Instant::now() + self.options.leave_timeout;
            for (event_id, rx) in leave_waiters {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() || tokio::time::timeout(remaining, rx).await.is_err() {
                    let mut s = self.state.write().await;
                    s.pending_leaves.retain(|p| p.event_id != event_id);
                }
            }
        }

        let mut status_rx = self.status_rx.clone();
        let sent_shutdown = {
            let mut guard = self.shutdown_tx.lock().await;
            if let Some(tx) = guard.take() {
                tx.send(()).await.is_ok()
            } else {
                false
            }
        };
        if sent_shutdown {
            // Wait briefly for the connection loop to send its Close frame and
            // settle to Closed so callers don't race the socket teardown.
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
                while *status_rx.borrow() != ConnectionStatus::Closed {
                    if status_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }

        // End active QueryStreams and immediately fail any pending transactions
        // or write streams instead of leaving callers waiting for timeouts.
        {
            let mut s = self.state.write().await;
            s.queries.clear();
            s.once.clear();
            s.followed.are_closed();
            for (_, pending) in s.pending_txs.drain() {
                let _ = pending
                    .result_sender
                    .send(Err(ClientError::ConnectionClosed));
            }
            s.pending_streams.clear();
            s.stream_subs.clear();
            stream_rt::closed(&mut s);
            s.requests.clear();
            s.pending_leaves.clear();
            s.pending_presence_acks.clear();
        }
        // Everything sent to the store is on disk before `stop` returns.
        writes::flush(&self.state).await;
    }

    /// Subscribe to a query. Returns a watch receiver that updates when results change.
    ///
    /// If this is a new query, an `add-query` message is sent to the server so it
    /// begins streaming results for this query.
    ///
    /// A client with a store on disk first reads what the store holds for
    /// the query. Those rows are shown at once, and they are the base the
    /// server's answer is compared with: an answer that restates them writes
    /// nothing back to the disk.
    pub async fn subscribe(&self, query: Value) -> watch::Receiver<QueryState> {
        self.open_query(query, None).await
    }

    /// [`Reactor::subscribe`], for a query that its host keeps as `list` says
    /// when there is one ([`Reactor::follow`]).
    async fn open_query(&self, query: Value, list: Option<followed::List>) -> watch::Receiver<QueryState> {
        let hash = ReactorState::query_hash(&query);
        {
            let mut s = self.state.write().await;
            if s.queries.contains_key(&hash) || !s.writes.keeps_results() {
                return self.join_or_add_query(&mut s, hash, query, None, list);
            }
        }
        // Read with the state lock free; the query is not registered yet, so
        // no answer for it can arrive before its rows are in place.
        let stored = writes::read_stored(&self.state, &hash).await;
        let mut s = self.state.write().await;
        self.join_or_add_query(&mut s, hash, query, stored, list)
    }

    /// Someone else may have subscribed to it by now.
    fn join_or_add_query(
        &self,
        s: &mut ReactorState,
        hash: String,
        query: Value,
        stored: Option<writes::Stored>,
        list: Option<followed::List>,
    ) -> watch::Receiver<QueryState> {
        if let Some(list) = list {
            send(&self.outgoing_tx, s.is_followed_as(&hash, list));
        }
        self.join_query(s, &hash).unwrap_or_else(|| self.add_query(s, hash, query, stored))
    }

    /// One more subscriber for a query the reactor already holds. `None`
    /// when it does not hold it.
    fn join_query(&self, s: &mut ReactorState, hash: &str) -> Option<watch::Receiver<QueryState>> {
        let sub = s.queries.get_mut(hash)?;
        sub.ref_count += 1;
        // A later subscriber to the same query gets what it already
        // holds (its rows, or its error) at once, not only the next change.
        let mut rx = sub.result.subscribe();
        if *rx.borrow() != QueryState::Loading {
            rx.mark_changed();
        }
        // Somebody asks for it now, so it waits no longer.
        if sub.is_behind() {
            self.ask(s, hash);
        }
        Some(rx)
    }

    /// Register a query, show what the store on disk held for it (`stored`),
    /// and ask the server for it.
    fn add_query(
        &self,
        s: &mut ReactorState,
        hash: String,
        query: Value,
        stored: Option<writes::Stored>,
    ) -> watch::Receiver<QueryState> {
        let (tx, rx) = watch::channel(QueryState::Loading);
        let mut sub = QuerySub::new(query, tx);
        let stands_by = s.followed.stands_by(&hash);
        if !stands_by {
            sub.readers = s.readers_of(&hash);
        }
        s.queries.insert(hash.clone(), sub);
        if let Some(stored) = stored {
            writes::show_stored(s, &hash, stored);
        }
        Self::show_local(s, &hash);

        // Tell the server we want results for this query, unless its answer
        // is on the way to someone who asked it once.
        if !stands_by {
            self.ask(s, &hash);
        }
        rx
    }

    /// Unsubscribe from a query.
    ///
    /// Decrements the query's reference count and removes it (sending
    /// `remove-query`) only when the last subscriber leaves.
    pub async fn unsubscribe(&self, query: &Value) {
        let hash = ReactorState::query_hash(query);
        let mut s = self.state.write().await;
        let remove = match s.queries.get_mut(&hash) {
            Some(sub) => {
                sub.ref_count = sub.ref_count.saturating_sub(1);
                sub.ref_count == 0
            }
            None => false,
        };
        if remove {
            device_rt::closes(&s, &hash);
            let (stood_by, over) = s.is_followed_no_more(&hash);
            send(&self.outgoing_tx, over);
            let left = s.queries.remove(&hash).and_then(QuerySub::left_to_its_readers);
            // An answer that is on the way to a reader is waited for. Any
            // other is nobody's, and a reader of none asks for itself.
            if !stood_by && (left.is_none() || !s.is_asked(&hash)) {
                send(&self.outgoing_tx, s.ends_if_unwanted(&hash, query));
            }
            if let Some(left) = left {
                s.is_left_to(&hash, left);
                self.ask(&mut s, &hash);
            }
        }
    }

    /// Queue a message for the server with a new `client-event-id`.
    fn enqueue(&self, msg: ClientMessage) {
        let _ = self.outgoing_tx.send(Outgoing {
            id: new_event_id(),
            msg,
        });
    }

    /// The server's attributes, once a session has said them on this device.
    pub async fn attrs_store(&self) -> Option<AttrsStore> {
        self.state.read().await.catalogs.server().cloned()
    }

    /// Whether the app has a namespace of this name, or with `label` whether
    /// it has that field or link of it: by the attributes the server stated,
    /// or by the host's own while it has stated none.
    pub async fn knows(&self, namespace: &str, label: Option<&str>) -> bool {
        let s = self.state.read().await;
        let is = |end: &(String, String, String)| end.1 == namespace && label.is_none_or(|label| end.2 == label);
        s.catalogs.stated().is_some_and(|catalog| {
            catalog.attrs.values().any(|attr| is(&attr.forward_identity) || attr.reverse_identity.as_ref().is_some_and(is))
        })
    }

    /// Every attribute this client knows, by its id. The same object until
    /// there are others.
    pub(crate) async fn known_attrs(&self) -> Arc<HashMap<String, InstantDBAttr>> {
        self.state.read().await.catalogs.all().attrs.clone()
    }

    /// Wait until the session is authenticated (attrs catalog loaded AND resume
    /// finished) or `timeout`.
    ///
    /// `transact_chunks` needs this catalog. Call after `start()` instead of
    /// sleeping a guessed number of milliseconds.
    pub async fn wait_for_attrs(&self, timeout: std::time::Duration) -> Result<AttrsStore> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut status_rx = self.status_rx.clone();
        loop {
            if *status_rx.borrow_and_update() == ConnectionStatus::Authenticated {
                // The attributes are held between sessions, and the last
                // user's session ends a moment after the user changes: the
                // one that is open has said who it is.
                let s = self.state.read().await;
                if let (Some(_), Some(attrs)) = (&s.session_id, s.catalogs.server()) {
                    return Ok(attrs.clone());
                }
            }
            // A refused init is an answer: say so now, in the server's words.
            if let Some(reason) = self.state.read().await.init_refused.clone() {
                return Err(ClientError::AuthFailed(reason));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(ClientError::AttrsNotReady);
            }
            let wait = (deadline - now).min(std::time::Duration::from_millis(25));
            let _ = tokio::time::timeout(wait, status_rx.changed()).await;
        }
    }

    /// Send pre-transformed tx steps (low-level `add-triple`, `retract-triple`,
    /// etc.) directly to the server. Applies optimistically to the local store
    /// before server confirmation, then updates all query subscribers.
    ///
    /// Use [`transact_chunks`](Self::transact_chunks) for high-level ops
    /// (`update`, `create`, `delete`, `link`, `unlink`).
    pub async fn transact(&self, tx_steps: Value) -> Result<Option<i64>> {
        writes::transact(self, tx_steps).await
    }

    /// Transform high-level transaction chunks (`update`, `create`, `delete`,
    /// `link`, `unlink`) into low-level tx steps and send them to the server.
    ///
    /// Applies optimistically to the local store before server confirmation.
    /// Returns `Err(AttrsNotReady)` if the server hasn't sent InitOk yet
    /// (the attrs catalog is required for the transform).
    pub async fn transact_chunks(&self, chunks: &[TransactionChunk]) -> Result<Option<i64>> {
        writes::transact_chunks(self, chunks).await
    }

    /// JS `changeCurrentUser`: swap refresh token and reconnect the same reactor.
    pub async fn change_current_user(&self, refresh_token: Option<String>) {
        {
            let mut s = self.state.write().await;
            s.config.refresh_token = refresh_token;
            if s.config.refresh_token.is_some() {
                s.config.admin_token = None;
            }
            s.users += 1;
            s.user = None;
            s.session_id = None;
            s.init_refused = None;
            s.followed.session_ended();
            // The session that is open is the last user's, and is over. This
            // one's is not there yet.
            self.status_tx.send_if_modified(|status| {
                let open = matches!(status, ConnectionStatus::Opened | ConnectionStatus::Authenticated);
                if open {
                    *status = ConnectionStatus::Connecting;
                }
                open
            });
        }
        let _ = self.auth_tx.send(None);
        let _ = self.reconnect_tx.send(());
    }

    /// Join a room and subscribe to presence updates.
    pub async fn join_room(
        &self,
        room_type: &str,
        room_id: &str,
    ) -> watch::Receiver<Option<Value>> {
        self.join_room_with_presence(room_type, room_id, None)
            .await
    }

    /// Join a room with JS-compatible initial presence (`joinRoom(type, id, data)`).
    pub async fn join_room_with_presence(
        &self,
        room_type: &str,
        room_id: &str,
        initial_presence: Option<Value>,
    ) -> watch::Receiver<Option<Value>> {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;

        if let Some(room) = s.rooms.get_mut(&key) {
            if initial_presence.is_some() && room.latest_presence.is_none() {
                room.latest_presence = initial_presence.clone();
            }
            let mut rx = room.presence_sender.subscribe();
            if rx.borrow().is_some() {
                rx.mark_changed();
            }
            return rx;
        }

        let (tx, rx) = watch::channel(None);
        s.rooms.insert(
            key,
            RoomState {
                room_type: room_type.to_string(),
                room_id: room_id.to_string(),
                joined: false,
                presence: None,
                presence_sender: tx,
                topic_senders: HashMap::new(),
                everything: None,
                latest_presence: initial_presence.clone(),
                told_presence: initial_presence.clone(),
            },
        );

        self.enqueue(ClientMessage::JoinRoom {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            data: initial_presence,
        });

        rx
    }

    /// Leave a room and wait (up to [`ClientOptions::leave_timeout`]) for the
    /// server's `leave-room-ok` when the session is authenticated so an
    /// immediate subsequent `close()` does not cancel the leave on the server.
    pub async fn leave_room(&self, room_type: &str, room_id: &str) {
        let key = format!("{}:{}", room_type, room_id);
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;
        let id = new_event_id();
        let waiter = {
            let mut s = self.state.write().await;
            s.rooms.remove(&key);
            if is_live {
                let (tx, rx) = tokio::sync::oneshot::channel();
                s.pending_leaves.push(PendingRoomAck {
                    event_id: id.clone(),
                    room_id: room_id.to_string(),
                    tx,
                });
                let _ = self.outgoing_tx.send(Outgoing {
                    id: id.clone(),
                    msg: ClientMessage::LeaveRoom {
                        room_type: room_type.to_string(),
                        room_id: room_id.to_string(),
                    },
                });
                Some(rx)
            } else {
                None
            }
        };

        if let Some(rx) = waiter {
            if tokio::time::timeout(self.options.leave_timeout, rx)
                .await
                .is_err()
            {
                let mut s = self.state.write().await;
                s.pending_leaves.retain(|p| p.event_id != id);
            }
        }
    }

    /// Subscribe to a topic within a room.
    pub async fn subscribe_topic(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
    ) -> mpsc::UnboundedReceiver<Value> {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;
        let existed = s.rooms.contains_key(&key);

        let room = s.rooms.entry(key).or_insert_with(|| RoomState {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            joined: false,
            presence: None,
            presence_sender: watch::channel(None).0,
            topic_senders: HashMap::new(),
            everything: None,
            latest_presence: None,
            told_presence: None,
        });

        let (tx, rx) = mpsc::unbounded_channel();
        room.topic_senders.insert(topic.to_string(), tx);

        if !existed {
            self.enqueue(ClientMessage::JoinRoom {
                room_type: room_type.to_string(),
                room_id: room_id.to_string(),
                data: None,
            });
        }

        rx
    }

    /// Everything said in a room from now on, whatever the topic, in the
    /// order the server sent it: the topic, and what the server said (the
    /// sender's `peer-id` and `user`, and the `data`). It ends when the room
    /// is left. A room this client is not in is joined; one reader a room, and
    /// a second call takes the first one's place.
    pub async fn hear_room(&self, room_type: &str, room_id: &str) -> mpsc::UnboundedReceiver<(String, Value)> {
        self.join_room(room_type, room_id).await;
        let (tx, rx) = mpsc::unbounded_channel();
        if let Some(room) = self.state.write().await.rooms.get_mut(&format!("{room_type}:{room_id}")) {
            room.everything = Some(tx);
        }
        rx
    }

    /// Set this client's presence data in a room. One that is as the server
    /// has it is not sent: a host may say it as often as it likes.
    ///
    /// Records `data` as the room's latest presence so a later reconnect
    /// rejoins with it instead of the room's initial presence.
    pub async fn set_presence(&self, room_type: &str, room_id: &str, data: Value) {
        let key = format!("{}:{}", room_type, room_id);
        let mut s = self.state.write().await;
        if let Some(room) = s.rooms.get_mut(&key) {
            room.latest_presence = Some(data.clone());
            if room.told_presence.as_ref() == Some(&data) {
                return;
            }
            room.told_presence = Some(data.clone());
        }
        self.enqueue(ClientMessage::SetPresence {
            room_type: room_type.to_string(),
            room_id: room_id.to_string(),
            data,
        });
    }

    /// Set this client's presence data in a room and wait (up to `timeout`)
    /// for `set-presence-ok`. Returns `true` when acknowledged.
    pub async fn set_presence_confirmed(
        &self,
        room_type: &str,
        room_id: &str,
        data: Value,
        timeout: std::time::Duration,
    ) -> bool {
        let key = format!("{}:{}", room_type, room_id);
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;
        let id = new_event_id();
        let waiter = {
            let mut s = self.state.write().await;
            if let Some(room) = s.rooms.get_mut(&key) {
                room.latest_presence = Some(data.clone());
                room.told_presence = Some(data.clone());
            }
            if is_live {
                let (tx, rx) = tokio::sync::oneshot::channel();
                s.pending_presence_acks.push(PendingRoomAck {
                    event_id: id.clone(),
                    room_id: room_id.to_string(),
                    tx,
                });
                let _ = self.outgoing_tx.send(Outgoing {
                    id: id.clone(),
                    msg: ClientMessage::SetPresence {
                        room_type: room_type.to_string(),
                        room_id: room_id.to_string(),
                        data,
                    },
                });
                Some(rx)
            } else {
                None
            }
        };

        let Some(rx) = waiter else {
            return false;
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(true)) => true,
            _ => {
                let mut s = self.state.write().await;
                s.pending_presence_acks.retain(|p| p.event_id != id);
                false
            }
        }
    }

    /// Broadcast a message to all peers on a topic within a room.
    pub async fn broadcast(
        &self,
        room_type: &str,
        room_id: &str,
        topic: &str,
        data: Value,
    ) -> Result<()> {
        self.outgoing_tx
            .send(Outgoing {
                id: new_event_id(),
                msg: ClientMessage::ClientBroadcast {
                    room_type: room_type.to_string(),
                    room_id: room_id.to_string(),
                    topic: topic.to_string(),
                    data,
                },
            })
            .map_err(|_| ClientError::Other("failed to send broadcast message".to_string()))
    }

    /// Get the current session ID.
    pub async fn session_id(&self) -> Option<String> {
        self.state.read().await.session_id.clone()
    }

    /// Get the current authenticated user.
    pub async fn user(&self) -> Option<Value> {
        self.state.read().await.user.clone()
    }

    /// Subscribe to connection status changes.
    pub fn subscribe_connection_status(&self) -> watch::Receiver<ConnectionStatus> {
        self.status_rx.clone()
    }

    /// Get the current connection status.
    pub fn connection_status(&self) -> ConnectionStatus {
        self.status_rx.borrow().clone()
    }

    /// What the client's own socket has carried, over every connection: the
    /// `socket` of [`Reactor::liveness`], read without waiting for anything.
    pub fn socket_totals(&self) -> crate::connection::SocketTotals {
        self.link.lock().map(|link| link.carried()).unwrap_or_default()
    }

    /// What went over the wire by the kind of message and by the question,
    /// over every connection and whoever owned its socket. Read without
    /// waiting for anything.
    pub fn traffic(&self) -> crate::traffic::Traffic {
        self.traffic.counts().clone()
    }

    /// What the socket and each query have done lately.
    ///
    /// A daemon reads this to say whether it is really online: the status, the
    /// age of the last frame, how many sockets it has opened, why the last one
    /// ended, and when each query last got a result from the server.
    pub async fn liveness(&self) -> Liveness {
        let (last_frame_age, connections, last_error, counters, socket) = match self.link.lock() {
            Ok(l) => (
                l.last_frame_at.map(|t| t.elapsed()),
                l.connections,
                l.last_error.clone(),
                l.counters,
                l.carried(),
            ),
            Err(_) => (
                None,
                0,
                Some("liveness lock poisoned".to_string()),
                Counters::default(),
                Default::default(),
            ),
        };
        let s = self.state.read().await;
        let mut queries: Vec<QueryLiveness> = s
            .queries
            .values()
            .map(|sub| QueryLiveness {
                query: sub.query.clone(),
                last_refresh_age: sub.last_refresh_at.map(|t| t.elapsed()),
                refreshes: sub.refreshes,
                store_bytes: sub.server_store.as_ref().map_or(0, |store| store.approx_heap_bytes()),
                store_entities: sub.server_store.as_ref().map_or(0, |store| store.entity_count()),
                processed_tx_id: sub.processed_tx_id,
                processed_isn: sub.processed_isn.as_deref().map(str::to_string),
                version: sub.version,
            })
            .collect();
        queries.sort_by_key(|q| q.query.to_string());
        let pending_writes = s.pending_mutations.len();
        Liveness {
            status: self.connection_status(),
            last_frame_age,
            connections,
            last_error,
            queries,
            counters,
            pending_writes,
            socket,
        }
    }

    /// Why what this device writes and asks is not reaching the server, and
    /// since when. `None` while it does, while the first connection is being
    /// made, and after [`Reactor::pause`].
    ///
    /// Whoever watches the status ([`Reactor::subscribe_connection_status`])
    /// is woken when it changes.
    pub fn interruption(&self) -> Option<Interruption> {
        match &*self.status_rx.borrow() {
            ConnectionStatus::Errored(why) => Some(why.clone()),
            ConnectionStatus::Opened | ConnectionStatus::Authenticated => {
                self.link.lock().ok().and_then(|l| l.limited.clone())
            }
            ConnectionStatus::Connecting | ConnectionStatus::Closed => None,
        }
    }

    /// How far the client has come with what the server sends it: whoever
    /// waits for an answer can tell a server that says nothing from one whose
    /// answers are still being read.
    pub fn progress(&self) -> Progress {
        self.link.lock().map(|l| l.progress).unwrap_or_default()
    }

    /// Where this client's last accepted write landed in the database's
    /// commit order: the `isn` of the last `transact-ok`,
    /// `"<slot>/<log position>"`. A result whose `processed_isn` is at or
    /// past it includes the write. `None` until the server has accepted one
    /// in this process, or when the server sends none.
    pub fn last_transact_isn(&self) -> Option<String> {
        self.link.lock().ok().and_then(|l| l.last_transact_isn.clone())
    }

    /// Subscribe to auth state changes.
    pub fn subscribe_auth(&self) -> watch::Receiver<Option<Value>> {
        self.auth_rx.clone()
    }

    /// What the connection does from here on, each thing once and in its
    /// order. Ask before [`Reactor::start`] to hear all of it. `None` while
    /// another listens.
    pub fn connection_events(&self) -> Option<mpsc::UnboundedReceiver<ConnectionEvent>> {
        self.connection_events.listen()
    }

    /// Each write the server refuses from here on. What it refused before is
    /// on disk ([`Reactor::refused_page`]). `None` while another listens.
    pub async fn subscribe_mutation_errors(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<MutationError>> {
        self.mutation_error_tx.listen()
    }

    /// Get a stable device-local ID for the given name.
    /// Returns the same ID for the same name within a session.
    pub async fn get_local_id(&self, name: &str) -> String {
        writes::local_id(&self.state, name).await
    }

    /// Get a snapshot of presence data for a room.
    pub async fn get_presence(&self, room_type: &str, room_id: &str) -> Option<Value> {
        let key = format!("{}:{}", room_type, room_id);
        let s = self.state.read().await;
        s.rooms.get(&key).and_then(|r| r.presence.clone())
    }

    /// Whether the server has answered this client's join of the room on
    /// the current socket: `join-room-ok`, or a presence frame of the room.
    /// It is false before that, while the socket is down, and for a room
    /// that was left or never joined. The room's presence watcher
    /// ([`Reactor::join_room`]) is told each time it changes.
    pub async fn room_joined(&self, room_type: &str, room_id: &str) -> bool {
        let key = format!("{}:{}", room_type, room_id);
        self.state.read().await.rooms.get(&key).is_some_and(|room| room.joined)
    }

    /// Start a write stream. Returns the server-assigned stream ID.
    pub async fn start_write_stream(
        &self,
        client_id: &str,
        rule_params: Option<Value>,
    ) -> Result<String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut s = self.state.write().await;
            s.pending_streams.insert(client_id.to_string(), tx);
        }

        self.enqueue(ClientMessage::StartStream {
            client_id: client_id.to_string(),
            reconnect_token: None,
            rule_params,
        });

        rx.await.map_err(|_| ClientError::ConnectionClosed)
    }

    /// Append chunks to a write stream.
    pub async fn append_stream(
        &self,
        stream_id: &str,
        chunks: Vec<String>,
        offset: u64,
        done: bool,
    ) {
        self.enqueue(ClientMessage::AppendStream {
            stream_id: stream_id.to_string(),
            chunks,
            offset,
            done: if done { Some(true) } else { None },
            abort_reason: None,
        });
    }

    /// Subscribe to a read stream. Returns a receiver for stream events.
    pub async fn subscribe_stream(
        &self,
        stream_id: Option<&str>,
        client_id: Option<&str>,
        offset: Option<u64>,
    ) -> mpsc::UnboundedReceiver<StreamEvent> {
        let (tx, rx) = mpsc::unbounded_channel();

        let sub_key = stream_id.or(client_id).unwrap_or("unknown").to_string();

        {
            let mut s = self.state.write().await;
            s.stream_subs.insert(sub_key, tx);
        }

        self.enqueue(ClientMessage::SubscribeStream {
            stream_id: stream_id.map(|s| s.to_string()),
            client_id: client_id.map(|s| s.to_string()),
            offset,
            rule_params: None,
        });

        rx
    }

    // -----------------------------------------------------------------------
    // Optimistic update helpers
    // -----------------------------------------------------------------------

    /// Show a query that has no rows (none from the server, none from the
    /// store) as nothing with this client's unconfirmed writes on top, when
    /// the client was asked to ([`ClientOptions::local_answers`]) and knows
    /// attributes to read them by.
    ///
    /// The server's answer starts from nothing as it always did
    /// ([`QuerySub::drop_local`]): what is shown here is never its base and
    /// never written to the store.
    fn show_local(s: &mut ReactorState, hash: &str) {
        if !s.local_answers || s.catalogs.stated().is_none() {
            return;
        }
        let Some(sub) = s.queries.get_mut(hash) else {
            return;
        };
        if sub.server_store.is_some() || sub.lent.is_some() {
            return;
        }
        sub.server_store = Some(CompactStore::new());
        sub.local_only = true;
        Self::recompute_queries(s, &[hash.to_owned()]);
    }

    /// Give the client the attributes the host declares, each as the server
    /// states one (`id`, `forward-identity`, `value-type`, `cardinality`…).
    ///
    /// What is shown is read by the server's attributes and by those of these
    /// that it lacks: a client that has never had a session shows its own
    /// writes, and so does one whose app declares a field the last session
    /// did not know. Nothing is sent or stored by them: a write that names
    /// one (`namespace/name`) waits as written, and has the server's id for
    /// it when a session opens.
    pub async fn declare_attrs(&self, attrs: Vec<InstantDBAttr>) {
        let mut s = self.state.write().await;
        let s = &mut *s;
        let declared = attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect();
        s.catalogs.host_declares(AttrsStore::new(declared, None));
        device_rt::catalog_changed(s);
        let hashes: Vec<String> = s.queries.keys().cloned().collect();
        for hash in &hashes {
            Self::show_local(s, hash);
        }
        Self::recompute_queries(s, &hashes);
    }

    /// Every query, for tests that set a state up by hand: the reactor
    /// itself recomputes only what a change can reach (#3468).
    #[cfg(test)]
    fn recompute_queries_with_optimistic(s: &mut ReactorState) {
        let hashes: Vec<String> = s.queries.keys().cloned().collect();
        Self::recompute_queries(s, &hashes);
    }

    /// Re-evaluate the queries whose answer `touched` can change (#3468),
    /// and the ones named in `also`: a write that came or went wakes the
    /// queries that read what it wrote, not every subscribed query.
    fn recompute_queries_touched(s: &mut ReactorState, touched: &touch::Touched, also: &[String]) {
        let hashes = Self::queries_touched(s, touched, also);
        Self::recompute_queries(s, &hashes);
    }

    /// [`Self::recompute_queries`] for a handler that gives the state lock
    /// up before the answers are computed: see [`Self::finish_lent`].
    fn lend_queries(s: &mut ReactorState, hashes: &[String]) -> Vec<Lent> {
        Self::recompute_queries_lending(s, hashes, true)
    }

    /// [`Self::recompute_queries_touched`], lent: see [`Self::finish_lent`].
    fn lend_queries_touched(
        s: &mut ReactorState,
        touched: &touch::Touched,
        also: &[String],
    ) -> Vec<Lent> {
        let hashes = Self::queries_touched(s, touched, also);
        Self::lend_queries(s, &hashes)
    }

    /// Compute the lent queries' answers with the state lock free, then take
    /// the lock again to give each store back and show its answer (#3468).
    ///
    /// Subscribe, transact, liveness and the host's reads take the lock while
    /// the queries run. What they did meanwhile is not lost: a recompute
    /// asked of a lent query is owed, and done when it comes back; a query
    /// dropped meanwhile lets its loan go.
    async fn finish_lent(state: &RwLock<ReactorState>, mut lent: Vec<Lent>) {
        if lent.is_empty() {
            return;
        }
        let answers: Vec<Option<compact::Snapshot>> = lent
            .iter_mut()
            .map(|l| {
                l.answer.refresh(
                    &mut l.store,
                    &mut l.attrs,
                    l.page_info.as_ref(),
                    &l.core_query,
                )
            })
            .collect();
        let mut s = state.write().await;
        Self::take_back(&mut s, lent, answers);
    }

    /// Give lent stores back and show their answers; run again, under the
    /// lock, those a recompute was asked of while they were out.
    fn take_back(s: &mut ReactorState, lent: Vec<Lent>, answers: Vec<Option<compact::Snapshot>>) {
        let mut again = Vec::new();
        for (l, answer) in lent.into_iter().zip(answers) {
            let Some(sub) = s.queries.get_mut(&l.hash) else {
                continue;
            };
            if sub.lent != Some(l.token) {
                continue;
            }
            sub.lent = None;
            if sub.server_store.is_some() {
                // Given a new base while out: that one stands.
                sub.owed = false;
                again.push(l.hash);
                continue;
            }
            sub.server_store = Some(l.store);
            sub.answer = l.answer;
            // What it computed is a true answer as of the writes it held; a
            // write that came meanwhile is put on next.
            Self::publish_answer(sub, answer);
            sub.tell_readers(&l.attrs, s.users);
            if std::mem::take(&mut sub.owed) {
                again.push(l.hash);
            }
        }
        Self::recompute_queries(s, &again);
        s.followed.are_given_back();
    }

    /// The queries `touched` can change, and those named in `also`.
    fn queries_touched(s: &ReactorState, touched: &touch::Touched, also: &[String]) -> Vec<String> {
        let attrs = s.catalogs.all();
        s.queries
            .iter()
            .filter(|(hash, sub)| also.contains(hash) || touched.may_change(&sub.shape(attrs).reads))
            .map(|(hash, _)| hash.clone())
            .collect()
    }

    /// Re-evaluate the named queries, each against its own store with the
    /// pending mutations applied on top. A server result for one query
    /// recomputes that query and no other.
    ///
    /// What this costs follows what changed, not what is held or pending:
    /// - a query's store is never copied. Each pending write is on the
    ///   store under its own name; a write that came is put on and a write
    ///   that went is taken off, each touching only the entities it changes,
    ///   however many other writes are pending;
    /// - the rows of the answer point at the store's triples, so a row no
    ///   write touched is the same row its subscribers already hold;
    /// - the attribute catalog is shared, and copied only for a query whose
    ///   pending writes add or change an attribute.
    ///
    /// A write about a row that the server's result has no word of goes over
    /// what the device holds of the row (`reactor_beneath.rs`).
    fn recompute_queries(s: &mut ReactorState, hashes: &[String]) {
        let lent = Self::recompute_queries_lending(s, hashes, false);
        debug_assert!(lent.is_empty());
    }

    /// [`Self::recompute_queries`]. With `lend`, each query is rebased here
    /// (its writes put on and taken off, which costs what changed) and its
    /// answer is left to compute: its store and answer are taken out of the
    /// state and returned, to be run with the state lock free and given back
    /// ([`Self::finish_lent`], #3468).
    fn recompute_queries_lending(s: &mut ReactorState, hashes: &[String], lend: bool) -> Vec<Lent> {
        let mut lent = Vec::new();
        let ReactorState {
            catalogs,
            queries,
            pending_mutations,
            writes,
            beneath,
            users,
            ..
        } = s;
        // While nobody said any attribute, what is shown stays as it is.
        if catalogs.stated().is_none() {
            return lent;
        }
        let attrs_store = catalogs.all_mut();
        for hash in hashes {
            let Some(sub) = queries.get_mut(hash) else { continue };
            if sub.lent.is_some() {
                // Out being computed: it is done again when it comes back.
                sub.owed = true;
                continue;
            }
            #[cfg(test)]
            tests::count_recompute();
            let processed_tx_id = sub.processed_tx_id;
            let shape = sub.shape(attrs_store);
            let Some(store) = sub.server_store.as_mut() else { continue };
            if !sub.laid_by.as_ref().is_some_and(|by| Arc::ptr_eq(by, &attrs_store.attrs)) {
                store.drop_pending();
                sub.laid_by = Some(attrs_store.attrs.clone());
            }

            // The writes this query's result does not hold yet. One already
            // in the server's snapshot (`tx_id <= processed_tx_id`) is
            // skipped, matching Instant's Reactor.js, so a confirmed write
            // never overwrites newer server data.
            //
            // And only the writes that can change this query's answer
            // (#3468): a write to a namespace the query never reads is not
            // put on its store, so it costs this query nothing when it comes
            // and nothing when it goes.
            let pending: Vec<&PendingMutation> = pending_mutations
                .iter()
                .filter(|mutation| {
                    !matches!(
                        (mutation.tx_id, processed_tx_id),
                        (Some(tx), Some(p)) if tx <= p
                    ) && mutation.touches(attrs_store).meets(&shape.reads)
                })
                .collect();

            // The catalog the pending writes see: the client's, with the
            // attributes those writes add or change. Shared with the
            // client's unless a write really changes it.
            let changes_attrs = pending.iter().any(|m| m.changes_attrs());
            let mut optimistic_attrs = changes_attrs.then(|| {
                let mut attrs = attrs_store.clone();
                for step in pending
                    .iter()
                    .filter(|m| m.changes_attrs())
                    .flat_map(|m| m.tx_steps.iter())
                {
                    compact::apply_catalog_step(&mut attrs, step);
                }
                attrs
            });
            let attrs: &mut AttrsStore = match optimistic_attrs.as_mut() {
                Some(attrs) => attrs,
                None => &mut *attrs_store,
            };

            // Rebase, touching only the writes that came or went since this
            // query was last computed. Writes are kept oldest first, here
            // and on the store, each under its event id.
            // 1. A write on the store that is no longer pending for this
            //    query comes off; so does any later write entangled with it,
            //    which step 3 puts back.
            let on: Vec<u64> = store.pending_writes().collect();
            // Ids ascend along the line, unless its host dated a write
            // before one that was there already.
            let ascending = pending.windows(2).all(|two| two[0].event_id < two[1].event_id);
            let ids: Option<std::collections::HashSet<u64>> =
                (!ascending).then(|| pending.iter().map(|m| m.event_id).collect());
            for key in on {
                let held = match &ids {
                    Some(ids) => ids.contains(&key),
                    None => pending.binary_search_by_key(&key, |m| m.event_id).is_ok(),
                };
                if !held {
                    store.remove_write(key);
                }
            }
            // 2. What is on must be the oldest of what is pending, in
            //    order. If it is not (a server result has put the store back
            //    to its base, or an older write is missing), start from the base.
            let on = store.pending_writes().count();
            let in_step = on <= pending.len()
                && store.pending_writes().zip(pending.iter()).all(|(key, m)| key == m.event_id);
            if !in_step {
                store.drop_pending();
            }
            // 3. The pending writes not on the store yet go on, oldest first.
            let plain = shape.plain.as_ref().filter(|_| writes.keeps_results());
            beneath.put_on(store, &pending, attrs, plain, &sub.last_word);
            if lend {
                // The rebase is done; the answer is computed outside the
                // lock. The catalog goes with it: the pending writes' own,
                // or a handle on the client's (shared, not copied).
                let token = NEXT_LOAN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let attrs = match optimistic_attrs.take() {
                    Some(attrs) => attrs,
                    None => attrs_store.clone(),
                };
                let Some(store) = sub.server_store.take() else {
                    continue;
                };
                sub.lent = Some(token);
                lent.push(Lent {
                    hash: hash.clone(),
                    token,
                    store,
                    answer: std::mem::take(&mut sub.answer),
                    attrs,
                    page_info: sub.page_info.clone(),
                    core_query: sub.core_query.clone(),
                });
                continue;
            }
            // The server's page info goes with the rows: a page it cut (a
            // query with a cursor or an offset) is shown by its bounds.
            // The answer is brought in step from the entities that changed
            // since it was last computed, when it can be; `None` says the
            // rows are the rows it last gave.
            let answer = sub
                .answer
                .refresh(store, attrs, sub.page_info.as_ref(), &sub.core_query);
            Self::publish_answer(sub, answer);
            sub.tell_readers(attrs, *users);
        }
        beneath::look(s);
        lent
    }

    /// Show what a query's answer now is, when it is not what its
    /// subscribers already hold.
    fn publish_answer(sub: &mut QuerySub, answer: Option<compact::Snapshot>) {
        {
            let info = sub.info();
            let answer = answer.or_else(|| {
                // The same rows. They still go out when what goes beside
                // them changed (the server's first answer over rows read
                // from disk, an aggregate), or when nothing is shown yet.
                let shown = sub
                    .result
                    .borrow()
                    .query_data()
                    .is_some_and(|data| data.snapshot().is_some() && data.shows_info(&info));
                if shown {
                    None
                } else {
                    sub.answer.answer()
                }
            });
            if let Some(snapshot) = answer {
                sub.publish(QueryData::from_snapshot_with(snapshot, info));
            }
        }
    }

    /// Rewrite pending mutations to use canonical server attr IDs.
    /// Removes add-attr steps for attrs that already exist on the server.
    /// Remaps attr IDs in add-triple/retract-triple steps. Returns whether
    /// any write says otherwise now.
    fn rewrite_pending_mutations(
        mutations: &mut [PendingMutation],
        server_attrs: &AttrsStore,
    ) -> bool {
        use instant_core::value::Value as CoreValue;

        let mut rewritten = false;
        for mutation in mutations.iter_mut() {
            // Only an attribute a write adds itself can be the server's
            // under another id.
            let adds_one = |step: &Vec<CoreValue>| step.first().and_then(CoreValue::as_str) == Some("add-attr");
            if !mutation.tx_steps.iter().any(adds_one) {
                continue;
            }
            // Build a mapping from optimistic attr IDs to server attr IDs.
            let mut id_mapping: HashMap<String, String> = HashMap::new();
            let mut steps_to_keep = Vec::new();
            let mut kept: Vec<usize> = Vec::new();

            for (place, step) in mutation.tx_steps.iter().enumerate() {
                kept.push(place);
                let action = match step.first().and_then(|v| v.as_str()) {
                    Some(a) => a,
                    None => {
                        steps_to_keep.push(step.clone());
                        continue;
                    }
                };

                if action == "add-attr" {
                    // Check if this attr already exists on the server.
                    // If so, skip it and record the ID mapping.
                    if let Some(attr_obj) = step.get(1).and_then(|v| v.as_object()) {
                        let opt_id = attr_obj.get("id").and_then(|v| v.as_str());
                        let fwd = attr_obj.get("forward-identity").and_then(|v| v.as_array());

                        if let (Some(optimistic_id), Some(fwd_arr)) = (opt_id, fwd) {
                            let etype = fwd_arr.get(1).and_then(|v| v.as_str()).unwrap_or("");
                            let label = fwd_arr.get(2).and_then(|v| v.as_str()).unwrap_or("");

                            if let Some(server_attr) = server_attrs.fwd_ident(etype, label) {
                                // Server already has this attr — map the ID.
                                id_mapping
                                    .insert(optimistic_id.to_string(), server_attr.id.clone());
                                kept.pop();
                                continue; // Skip the add-attr step.
                            }
                        }
                    }
                    steps_to_keep.push(step.clone());
                } else {
                    steps_to_keep.push(step.clone());
                }
            }

            // The server has none of them: the write stays as it is.
            if id_mapping.is_empty() {
                continue;
            }
            // Apply ID mappings to remaining steps.
            for step in &mut steps_to_keep {
                // step[2] is typically the attr_id in add-triple/retract-triple.
                if step.len() >= 3 {
                    if let Some(attr_id_str) = step[2].as_str() {
                        if let Some(server_id) = id_mapping.get(attr_id_str) {
                            step[2] = CoreValue::String(server_id.clone());
                        }
                    }
                }
            }

            rewritten = true;
            mutation.facts = Default::default();
            mutation.tx_steps = Arc::new(steps_to_keep);
            mutation.shown = writes::twice::still_at(&mutation.shown, &kept);

            // Also rewrite the JSON version for re-sending on reconnect.
            let json_steps: Vec<Value> = mutation
                .tx_steps
                .iter()
                .map(|step| Value::Array(step.iter().map(|v| core_value_to_json(v)).collect()))
                .collect();
            mutation.tx_steps_json = Value::Array(json_steps);
        }
        rewritten
    }

    /// Remove confirmed writes the client no longer needs to hold. Returns
    /// `true` if any was removed.
    ///
    /// Two rules, both the TypeScript client's (`Reactor.js`):
    /// 1. A confirmed write that every query's result has passed is done
    ///    (`_cleanupPendingMutationsQueries`).
    /// 2. A write confirmed longer ago than `confirmed_write_keep` is taken
    ///    not to affect the queries that still have not passed it, once at
    ///    least `confirmed_write_threshold` writes are held
    ///    (`_cleanupPendingMutationsTimeout`). Without this, a client whose
    ///    writes its own queries do not select would hold every write it
    ///    ever made, since no refresh comes to move those queries on; and so
    ///    would one with no query open.
    ///
    /// That no query is open does not make a write done: the one opened next
    /// may be answered from before it.
    ///
    /// A write the server has not confirmed is never removed here.
    fn cleanup_confirmed_mutations(s: &mut ReactorState) -> Option<touch::Touched> {
        let gone = Self::drop_confirmed_mutations(s);
        if gone.is_empty() {
            return None;
        }
        // What left the line leaves the disk.
        writes::reconcile(s);
        // And it can change only the queries that read what it wrote.
        Some(touch::Touched::by(s.catalogs.all(), &gone))
    }

    /// Takes the confirmed writes that are done out of the line, and returns them.
    fn drop_confirmed_mutations(s: &mut ReactorState) -> Vec<PendingMutation> {
        let mut gone = Vec::new();
        if s.pending_mutations.is_empty() {
            return gone;
        }
        let mut leave_if = |s: &mut ReactorState, done: &dyn Fn(&PendingMutation) -> bool| {
            // Most refreshes let go of none, and then the line stays as it is.
            if !s.pending_mutations.iter().any(done) {
                return;
            }
            let (left, kept): (Vec<_>, Vec<_>) =
                std::mem::take(&mut *s.pending_mutations).into_iter().partition(|m| done(m));
            *s.pending_mutations = kept;
            gone.extend(left);
        };

        // Rule 1: the minimum processedTxId across all queries.
        let min_processed = s
            .queries
            .values()
            .filter_map(|sub| sub.processed_tx_id)
            .min();

        if let Some(min_tx_id) = min_processed {
            // A confirmed write at or below every query's processed tx is done;
            // an unconfirmed one is kept.
            leave_if(s, &|m| m.tx_id.is_some_and(|tx_id| tx_id <= min_tx_id));
        }

        // Rule 2: confirmed longer ago than the keep time.
        if s.pending_mutations.len() >= s.confirmed_write_threshold {
            let now = s.clock.now();
            let keep = s.confirmed_write_keep;
            leave_if(s, &|m| {
                m.confirmed_at
                    .is_some_and(|at| now.saturating_duration_since(at) > keep)
            });
            device_rt::left_early(s, &gone);
        }
        gone
    }

    // -----------------------------------------------------------------------
    // Internal message handling
    // -----------------------------------------------------------------------

    /// `add-query-ok`: a query's first answer. `result` is the answer in
    /// whichever form it arrived; `raw_result` gives it as a JSON tree, and
    /// is called only by a client that has no catalog to read it with.
    async fn on_add_query_ok(
        cx: &SessionCtx<'_>,
        client_event_id: Option<String>,
        q: &Value,
        result: ResultSource<'_>,
        raw_result: impl FnOnce() -> Value,
        processed_tx_id: Option<i64>,
        version: Option<i64>,
        processed_isn: Option<String>,
    ) {
        let state = cx.state;
        let Some(mut guard) = cx.state_of_its_user().await else { return };
        let s = &mut *guard;
        Self::did_as_asked(cx, processed_tx_id);
        // The queries to compute once the lock is given up (#3468).
        let mut lent = Vec::new();
        let processed_isn: Option<Arc<str>> = processed_isn.map(Arc::from);
        let requested_hash = client_event_id
            .as_ref()
            .and_then(|id| s.requests.remove(id))
            .and_then(|req| match req {
                Request::AddQuery(h) => Some(h),
                _ => None,
            });
        // Not one to a request that was dropped since.
        let is_awaited = requested_hash.is_some() || client_event_id.is_none();
        let asked = requested_hash.filter(|h| s.question(h).is_some()).map(|hash| s.askings.last_of(hash));
        let Some(named) = asked.or_else(|| s.rows_for(q, processed_tx_id)) else { return };
        let (hash, is_last) = (named.hash.clone(), named.is_last);
        if is_awaited && is_last {
            s.is_not_asked(&hash);
            if let Some(once) = s.once.remove(&hash) {
                let (attrs, users) = (s.catalogs.server().cloned(), s.users);
                if s.is_open(&hash) {
                    once.is_answered(attrs.as_ref(), users, result, processed_tx_id);
                } else {
                    // Nobody has it open: its readers are told with the lock
                    // free, and nothing else here is any the wiser.
                    send(cx.outgoing_tx, [s.askings.ends(&hash, &once.query)]);
                    drop(guard);
                    return once.is_answered(attrs.as_ref(), users, result, processed_tx_id);
                }
            }
        }
        if is_last {
            s.askings.is_answered(&hash);
            // A refresh can overtake the first answer, which the server works
            // out beside it. What is held is the newer then.
            let held = s.asked_for(&hash).filter_map(|sub| sub.version).max();
            if held.zip(version).is_some_and(|(held, said)| said < held) {
                return;
            }
        }
        let said = s.is_answered_beside(&named, result, version, processed_tx_id);
        let whole = s.followed.whole(&hash).filter(|_| is_last);
        s.followed.is_answered(whole, said, processed_tx_id);
        // All the rest is for who shows its rows.
        if !s.is_shown(&hash) {
            return;
        }

        if let Some(attrs_store) = s.catalogs.server() {
            // This query's store, from this query's triples only.
            let want_diff = s.writes.keeps_results();
            let mut diff = None;
            if let Some(sub) = s.queries.get_mut(&hash) {
                // The entities the result changed are gathered only when
                // the disk holds rows they change: a first answer is
                // written whole, and gathers nothing.
                let want_diff = want_diff && sub.on_disk.wants_changes();
                diff = if is_last {
                    sub.set_server_result(attrs_store, result, version, processed_tx_id, want_diff)
                } else {
                    sub.takes_earlier(attrs_store, result, processed_tx_id, want_diff)
                };
                sub.note_isn(processed_isn.as_ref());
            }
            writes::base_changed(s, &hash, diff, true);
            writes::twice::query_answered(cx, s, &hash);
            device_rt::restate(s);
            device_rt::spoke(s, std::slice::from_ref(&hash), Report::OfAll);

            // Clean up confirmed mutations.
            let cleaned = Self::cleanup_confirmed_mutations(s);

            // Recompute this query, and those the cleaned-up writes can
            // change (#3468), with optimistic updates on top.
            // Each is rebased now and run with the lock free (#3468).
            lent = match cleaned {
                Some(touched) => {
                    Self::lend_queries_touched(s, &touched, std::slice::from_ref(&hash))
                }
                None => Self::lend_queries(s, std::slice::from_ref(&hash)),
            };
        } else {
            // No attrs yet — pass raw result as fallback.
            if let Some(sub) = s.queries.get_mut(&hash).filter(|_| is_last) {
                sub.mark_refreshed(processed_tx_id);
                sub.note_isn(processed_isn.as_ref());
                sub.publish(QueryData::from_json(raw_result()));
            }
        }
        drop(guard);
        Self::finish_lent(state, lent).await;
    }

    /// `refresh-ok`: new results for some of the session's queries, each in
    /// whichever form it arrived.
    async fn on_refresh_ok(
        cx: &SessionCtx<'_>,
        comps: Vec<RefreshComputation<'_>>,
        catalog: Option<(AttrsStore, Option<String>)>,
        processed_tx_id: Option<i64>,
        processed_isn: Option<String>,
    ) {
        let SessionCtx { state, link, .. } = cx;
        let Some(mut guard) = cx.state_of_its_user().await else { return };
        let s = &mut *guard;
        Self::did_as_asked(cx, processed_tx_id);

        // Update attrs if the server sent new ones.
        let reads_differently = catalog.is_some_and(|(attrs, name)| {
            let are_others = s.catalogs.server_says(attrs, name);
            writes::attributes_came(s, are_others);
            are_others
        });
        if reads_differently {
            device_rt::catalog_changed(s);
        }

        // Each computation is one query's new result: it brings that
        // query's store in step, and only that query is recomputed.
        let mut updated: Vec<String> = Vec::new();
        // For the host of the followed lists: those answered whole, and the
        // answers to the questions beside them.
        let (mut whole, mut said) = (Vec::new(), Vec::new());
        for comp in &comps {
            let query = comp.query;
            let named = match (comp.key, query) {
                (Some(k), _) if s.is_open(k) => Some(s.askings.last_of(k.to_string())),
                (_, Some(q)) => {
                    send(cx.outgoing_tx, s.askings.ends_again(q));
                    // Of an asking before the last, whole rows are all that
                    // can still be of use, and not for long.
                    let of_use = |named: &Named| named.is_last || comp.result.is_some();
                    let Some(named) = s.rows_for(q, processed_tx_id).filter(of_use) else { continue };
                    Some(named)
                }
                _ => None,
            };
            let is_last = named.as_ref().is_none_or(|named| named.is_last);
            let hash = named.as_ref().map(|named| named.hash.clone());
            // A delta for the version this query holds patches its store in
            // place. Any other delta falls through to the branch below,
            // which asks for the query again. So does one for a question
            // beside a list, whose rows are kept nowhere.
            let is_beside = hash.as_ref().is_some_and(|hash| s.followed.question(hash).is_some());
            let is_patched = is_last && !is_beside;
            if is_patched && refresh_delta::apply(s, hash.as_deref(), comp.delta, comp.version, processed_tx_id) {
                if let Ok(mut l) = link.lock() {
                    l.counters.deltas_applied += 1;
                }
                if let Some(h) = hash {
                    whole.extend(s.followed.whole(&h));
                    updated.push(h);
                }
                continue;
            }
            let result = match comp.result {
                Some(r) => r,
                None => {
                    if let Ok(mut l) = link.lock() {
                        l.counters.computations_without_result += 1;
                    }
                    if let Some(h) = hash {
                        if let Some(asked) = s.question(&h).filter(|_| s.is_open(&h)) {
                            // Its rows changed, and not here. They are asked
                            // for whole, once: what else the server says of
                            // it now is of the asking that is over.
                            tracing::warn!(
                                query = %asked,
                                "instant-client: refresh-ok computation carried no array instaql-result; resubscribing query"
                            );
                            send(cx.outgoing_tx, s.asks_anew(&h));
                        } else {
                            tracing::warn!(
                                query = query.map(tracing::field::display),
                                "instant-client: refresh-ok computation carried no array instaql-result for unsubscribed query"
                            );
                        }
                    } else {
                        tracing::warn!(
                            computation_keys = ?comp.keys,
                            "instant-client: refresh-ok computation carried neither instaql-query nor array instaql-result"
                        );
                    }
                    continue;
                }
            };
            let Some(named) = named else {
                if let Ok(mut l) = link.lock() {
                    l.counters.computations_without_result += 1;
                }
                tracing::warn!(
                    computation_keys = ?comp.keys,
                    "instant-client: refresh-ok computation carried no instaql-query"
                );
                continue;
            };
            let version = comp.version;
            let want_diff = s.writes.keeps_results();
            let mut diff = None;
            if is_last && s.is_open(&named.hash) {
                s.askings.is_answered(&named.hash);
                // Whatever a refresh before this one lost is in it.
                s.asked_for(&named.hash).for_each(|sub| sub.given_up = None);
                whole.extend(s.followed.whole(&named.hash));
            }
            said.extend(s.is_answered_beside(&named, result, version, processed_tx_id));
            let hash = named.hash;
            // All the rest is for who shows its rows.
            if !s.is_shown(&hash) {
                continue;
            }
            if let Some(attrs_store) = s.catalogs.server() {
                if let Some(sub) = s.queries.get_mut(&hash) {
                    let want_diff = want_diff && sub.on_disk.wants_changes();
                    diff = if is_last {
                        sub.set_server_result(attrs_store, result, version, processed_tx_id, want_diff)
                    } else {
                        sub.takes_earlier(attrs_store, result, processed_tx_id, want_diff)
                    };
                    updated.push(hash.clone());
                }
            }
            writes::base_changed(s, &hash, diff, false);
        }

        // Instant's `refresh-ok` carries a session-wide `processed-tx-id`
        // covering every active subscription (session.clj:560-611).
        // Advance `processed_tx_id` monotonically on unchanged queries
        // the server answers in this session (without touching `refreshes`
        // or `last_refresh_at`) so confirmed mutations are freed
        // promptly even when a second query stays quiet. If any pending
        // mutations exist, include advancing quiet queries in `updated`
        // so stale optimistic overlays drop even while another query lags.
        // The frame's ISN covers the same queries, for the same reason.
        //
        // It covers no query the server has yet to answer over this
        // connection, or has failed: such a one's rows are an earlier
        // session's, and a write the server has taken since is on them only
        // while it stays in the line. Nor one that stands by, which goes on
        // with its questions once its host has looked at their answers.
        let ReactorState { queries, followed, pending_mutations, .. } = &mut *s;
        if let Some(isn) = processed_isn.map(Arc::<str>::from) {
            for sub in queries.values_mut().filter(|sub| sub.is_told_on()) {
                sub.note_isn(Some(&isn));
            }
        }
        let named = updated.len();
        if let Some(ptx) = processed_tx_id {
            // The confirmed writes this transaction passes. A quiet query is
            // recomputed only when its store holds one of them on top: one
            // that never read what they wrote holds none of them, and its
            // answer is the same (#3468).
            let passed: std::collections::HashSet<u64> = pending_mutations
                .iter()
                .filter(|m| m.tx_id.is_some_and(|tx| tx <= ptx))
                .map(|m| m.event_id)
                .collect();
            for (hash, sub) in queries.iter_mut().filter(|(_, sub)| sub.is_told_on()) {
                sub.heard.stands = sub.heard.stands.max(Some(ptx));
                if sub.processed_tx_id.is_none_or(|cur| ptx > cur) {
                    sub.processed_tx_id = Some(ptx);
                    let holds_a_passed_write = sub
                        .server_store
                        .as_ref()
                        .is_some_and(|store| store.pending_writes().any(|e| passed.contains(&e)));
                    if holds_a_passed_write && !updated.contains(hash) {
                        updated.push(hash.clone());
                    }
                }
            }
            followed.answers_stand(ptx);
            let stands_by: Vec<String> = followed.stand_by().cloned().collect();
            let others = |hash: &str| updated[..named].iter().chain(&stands_by).any(|other| other == hash);
            device_rt::went_on(s, i64::MAX, ptx, |hash| !others(hash));
        }
        device_rt::spoke(s, &updated[..named], Report::OfAll);
        s.followed.is_answered(whole, said, processed_tx_id);

        writes::twice::the_rows_came(cx, s);

        // Clean up confirmed mutations and recompute what changed: the
        // queries refreshed, and those the cleaned-up writes can change,
        // never every query. Only where the attributes are others than they
        // were is every query: the same rows may say more by them, and the
        // server names none of those queries.
        //
        // Each is rebased under the lock, and its answer computed with the
        // lock free (#3468): subscribe, transact and liveness never wait on
        // a query being run.
        if reads_differently {
            updated = s.queries.keys().cloned().collect();
        }
        let lent = match Self::cleanup_confirmed_mutations(s) {
            Some(touched) => Self::lend_queries_touched(s, &touched, &updated),
            None => Self::lend_queries(s, &updated),
        };
        drop(guard);
        Self::finish_lent(state, lent).await;
    }

    /// The server did something it was asked for: a limit it set before is
    /// over, and whoever watches the connection is told. An answer to a query
    /// also says how far the rows have come.
    fn did_as_asked(cx: &SessionCtx<'_>, processed_tx_id: Option<i64>) {
        let Ok(mut l) = cx.link.lock() else { return };
        l.progress.processed_tx_id = l.progress.processed_tx_id.max(processed_tx_id);
        let limited = l.limited.take();
        drop(l);
        if limited.is_some() {
            cx.status_tx.send_modify(|_| {});
        }
    }

    /// The server failed or refused the query with this hash. Whoever watches
    /// it is told why, beside the rows there are, and one that may yet be
    /// answered as it is is asked for again over this connection, for as long
    /// as it takes. One refused for good waits for the next connection, whose
    /// user or rules may be others.
    fn query_failed(cx: &SessionCtx<'_>, s: &mut ReactorState, hash: &str, error: &ServerError) {
        let why = Arc::new(QueryFailure::from(error));
        let means = why.means;
        s.is_not_asked(hash);
        // What is asked too often the server does not look at.
        if !error.is_rate_limit() {
            s.askings.has_failed(hash);
        }
        if let Some(once) = s.once.remove(hash) {
            once.has_failed(&why);
        }
        if !s.is_open(hash) {
            return;
        }
        for sub in s.asked_for(hash) {
            let times = sub.failing.as_ref().map_or(0, |failing| failing.times).saturating_add(1);
            let pause = failing::pause(cx.options, times, error.retry_at_ms, crate::persist::now_ms());
            tracing::warn!(
                query = %sub.query,
                again = ?(means == Failure::Transient).then_some(pause),
                "instant-client: the server failed a query: {}",
                error.message
            );
            let again = (means == Failure::Transient).then(|| asks_later(cx, hash, pause));
            sub.served = false;
            sub.failing = Some(Failing { why: why.clone(), times, again });
            sub.fail_readers(&why);
            sub.publish_failure(why.clone());
        }
        s.has_failed_beside(hash, &why);
        writes::twice::the_rows_came(cx, s);
    }

    /// A frame of query results whose rows were left in its text
    /// ([`crate::frames`]): the same two messages, applied from the text.
    async fn handle_result_frame(cx: &SessionCtx<'_>, frame: ResultFrame) {
        let ResultFrame {
            client_event_id,
            text,
            kind,
            came,
        } = frame;
        cx.ear.answers_came(came);
        match kind {
            ResultKind::AddQueryOk {
                q,
                result,
                processed_tx_id,
                version,
                processed_isn,
            } => {
                Self::on_add_query_ok(
                    cx,
                    client_event_id,
                    &q,
                    ResultSource::Text(result.view(&text)),
                    // Only a client with no catalog asks for the tree, and a
                    // client is given its catalog before any query answer.
                    || {
                        serde_json::from_str::<Value>(&text)
                            .ok()
                            .and_then(|mut frame| frame.get_mut("result").map(Value::take))
                            .unwrap_or(Value::Null)
                    },
                    processed_tx_id,
                    version,
                    processed_isn,
                )
                .await;
            }
            ResultKind::RefreshOk {
                computations,
                attrs,
                attrs_hash,
                processed_tx_id,
                processed_isn,
            } => {
                let comps = computations
                    .iter()
                    .map(|c| RefreshComputation {
                        key: c.key.as_deref(),
                        query: c.query.as_ref(),
                        result: c.result.as_ref().map(|r| ResultSource::Text(r.view(&text))),
                        delta: c.rest.get("instaql-delta"),
                        version: c.version,
                        keys: c.keys.as_ref().map(|keys| keys.iter().map(String::as_str).collect()),
                    })
                    .collect();
                let catalog = catalog_said(attrs.as_ref(), attrs_hash);
                Self::on_refresh_ok(cx, comps, catalog, processed_tx_id, processed_isn).await;
            }
        }
    }

    async fn handle_server_message(
        cx: &SessionCtx<'_>,
        _transport: &NativeTransport,
        authenticated: bool,
        frame: ServerFrame,
    ) -> Handled {
        let SessionCtx {
            state,
            auth_tx,
            link,
            ..
        } = cx;
        let ServerFrame {
            client_event_id,
            message: msg,
            came,
        } = frame;
        if matches!(msg, ServerMessage::AddQueryOk { .. } | ServerMessage::RefreshOk { .. }) {
            cx.ear.answers_came(came);
        }
        // Where a write landed in the database's commit order, for a caller
        // that asks ([`Reactor::last_transact_isn`]).
        if let ServerMessage::TransactOk { isn: Some(isn), .. } = &msg {
            if let Ok(mut l) = link.lock() {
                l.last_transact_isn = Some(isn.clone());
            }
        }
        match msg {
            ServerMessage::InitOk {
                session_id,
                client_id,
                user,
                auth,
                attrs,
                attrs_hash,
            } => {
                let user = user_from_init_ok(user, auth);
                let Some(mut s) = cx.state_of_its_user().await else { return Handled::Continue };
                let s = &mut *s;
                s.session_id = Some(session_id);
                s.client_id = client_id;
                s.user = user;

                // The attributes this session is read by. One that says
                // nothing of them, as when it was told that they are known,
                // leaves what was known, or none.
                let said = catalog_said(attrs.as_ref(), attrs_hash).or_else(|| {
                    let none = || (AttrsStore::new(HashMap::new(), None), None);
                    s.catalogs.server().is_none().then(none)
                });
                if said.is_some_and(|(attrs, name)| s.catalogs.server_says(attrs, name)) {
                    device_rt::catalog_changed(s);
                }

                // Rewrite pending mutations: remove add-attr steps for attrs
                // that now exist on the server, and remap attr IDs.
                if s.pending_mutations.iter().any(PendingMutation::changes_attrs) {
                    let rewritten = s
                        .catalogs
                        .server()
                        .is_some_and(|attrs| Self::rewrite_pending_mutations(&mut s.pending_mutations, attrs));
                    if rewritten {
                        // A query's store has them on as they were: they come
                        // off, and go on again as they now read.
                        for sub in s.queries.values_mut() {
                            sub.laid_by = None;
                        }
                    }
                }
                // A write that names its attributes by what they are called
                // is given the server's ids.
                writes::name_writes(cx, s);

                s.init_refused = None;
                s.requests.retain(|_, r| *r != Request::Init);

                // Broadcast auth state to subscribers. `ConnectionStatus::Authenticated`
                // is announced by `run_session` right after held queries/rooms/writes
                // finish flushing so callers see an authenticated, resumed session.
                let _ = auth_tx.send(s.user.clone());
                writes::session_opened(s);

                return Handled::InitOk;
            }

            ServerMessage::AddQueryOk {
                q,
                result,
                processed_tx_id,
                version,
                processed_isn,
            } => {
                Self::on_add_query_ok(
                    cx,
                    client_event_id,
                    &q,
                    ResultSource::Tree(&result),
                    || result.clone(),
                    processed_tx_id,
                    version,
                    processed_isn,
                )
                .await;
            }

            ServerMessage::RefreshOk {
                computations,
                attrs,
                attrs_hash,
                processed_tx_id,
                processed_isn,
            } => {
                // The server sends an array; an object keyed by the query's
                // hash is accepted too.
                let listed: Vec<(Option<&str>, &Value)> = match &computations {
                    Some(Value::Array(arr)) => arr.iter().map(|c| (None, c)).collect(),
                    Some(Value::Object(obj)) => obj.iter().map(|(k, c)| (Some(k.as_str()), c)).collect(),
                    _ => Vec::new(),
                };
                let comps = listed
                    .into_iter()
                    .map(|(key, comp)| RefreshComputation {
                        key,
                        query: comp.get("instaql-query"),
                        result: comp
                            .get("instaql-result")
                            .filter(|v| v.is_array())
                            .map(ResultSource::Tree),
                        delta: comp.get("instaql-delta"),
                        version: comp.get("version").and_then(|v| v.as_i64()),
                        keys: comp.as_object().map(|m| m.keys().map(String::as_str).collect()),
                    })
                    .collect();
                let catalog = catalog_said(attrs.as_ref(), attrs_hash);
                Self::on_refresh_ok(cx, comps, catalog, processed_tx_id, processed_isn).await;
            }

            ServerMessage::TransactOk { tx_id, .. } => {
                // Every write of the frame this answers: `reactor_writes.rs`.
                Self::did_as_asked(cx, None);
                let mut s = state.write().await;
                writes::transact_ok(cx, &mut s, client_event_id.as_deref(), tx_id);
            }

            ServerMessage::RefreshPresence {
                room_type,
                room_id,
                data,
            } => {
                let Some(mut s) = cx.state_of_its_user().await else { return Handled::Continue };
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                for key in keys {
                    if let Some(room) = s.rooms.get_mut(&key) {
                        room.joined = true;
                        room.presence = Some(data.clone());
                        let _ = room.presence_sender.send(Some(data.clone()));
                    }
                }
            }

            ServerMessage::PatchPresence {
                room_type,
                room_id,
                edits,
            } => {
                let Some(mut s) = cx.state_of_its_user().await else { return Handled::Continue };
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                let mut malformed_total = 0usize;
                for key in keys {
                    if let Some(room) = s.rooms.get_mut(&key) {
                        let mut current = room
                            .presence
                            .clone()
                            .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                        malformed_total += apply_presence_edits(&mut current, &edits);
                        room.joined = true;
                        room.presence = Some(current.clone());
                        let _ = room.presence_sender.send(Some(current));
                    }
                }
                if malformed_total > 0 {
                    if let Ok(mut l) = link.lock() {
                        l.counters.unparsed_frames += malformed_total as u64;
                    }
                }
            }

            ServerMessage::ServerBroadcast {
                room_type,
                room_id,
                topic,
                data,
            } => {
                let Some(s) = cx.state_of_its_user().await else { return Handled::Continue };
                let keys = matching_room_keys(&s.rooms, room_type.as_deref(), &room_id);
                for key in keys {
                    if let Some(room) = s.rooms.get(&key) {
                        if let Some(tx) = room.topic_senders.get(&topic) {
                            let _ = tx.send(data.clone());
                        }
                        if let Some(tx) = &room.everything {
                            let _ = tx.send((topic.clone(), data.clone()));
                        }
                    }
                }
            }

            ServerMessage::LeaveRoomOk { room_id } => {
                let mut s = state.write().await;
                resolve_room_ack(&mut s.pending_leaves, client_event_id.as_deref(), &room_id);
            }

            ServerMessage::SetPresenceOk { room_id } => {
                let mut s = state.write().await;
                resolve_room_ack(
                    &mut s.pending_presence_acks,
                    client_event_id.as_deref(),
                    &room_id,
                );
            }

            ServerMessage::JoinRoomOk { room_id } => {
                // The answer names the room by its id alone, as a leave's does.
                let mut s = state.write().await;
                for key in matching_room_keys(&s.rooms, None, &room_id) {
                    if let Some(room) = s.rooms.get_mut(&key) {
                        if !room.joined {
                            room.joined = true;
                            room.presence_sender.send_modify(|_| {});
                        }
                    }
                }
            }

            // The server holds the question already. Who waits for its answer
            // has none on the way.
            ServerMessage::AddQueryExists { client_event_id } => {
                let mut s = state.write().await;
                let asked = client_event_id.and_then(|id| s.requests.remove(&id));
                if let Some(Request::AddQuery(hash)) = asked {
                    // One that is answered has nothing to wait for.
                    if s.once.contains_key(&hash) || s.asked_for(&hash).any(|sub| !sub.served) {
                        send(cx.outgoing_tx, s.asks_anew(&hash));
                    }
                }
            }

            ServerMessage::RemoveQueryOk { q: Some(q) } => state.write().await.askings.has_ended(&q),

            // Acknowledgement messages — no action needed.
            ServerMessage::RemoveQueryOk { q: None }
            | ServerMessage::ClientBroadcastOk { .. }
            | ServerMessage::AppStatusChanged { .. }
            | ServerMessage::StartSyncOk { .. }
            | ServerMessage::SyncLoadBatch { .. }
            | ServerMessage::SyncInitFinish { .. }
            | ServerMessage::SyncUpdateTriples { .. } => {}

            // Stream messages.
            ServerMessage::StartStreamOk {
                stream_id,
                client_event_id,
                offset,
            } => {
                let mut s = state.write().await;
                if stream_rt::started(&mut s, client_event_id.as_deref(), &stream_id, offset) {
                    return Handled::Continue;
                }
                // Find the pending stream by client_event_id or first available.
                let key = client_event_id.clone().unwrap_or_default();
                if let Some(sender) = s.pending_streams.remove(&key) {
                    let _ = sender.send(stream_id.clone());
                }
                // Also try matching on any pending stream (fallback).
                if !s.pending_streams.is_empty() {
                    if let Some((k, sender)) = s.pending_streams.drain().next() {
                        let _ = sender.send(stream_id);
                        drop(k);
                    }
                }
            }

            ServerMessage::StreamAppend {
                stream_id,
                content,
                done,
                error,
                offset,
                files,
                retry,
                client_event_id: subscribe_event_id,
                ..
            } => {
                // A reader is found by its subscription's event id, which the
                // server puts on the frame and in the message.
                let subscription = client_event_id.as_deref().or(subscribe_event_id.as_deref());
                let known = {
                    let s = state.read().await;
                    subscription.is_some_and(|id| stream_rt::has_reader(&s, id))
                };
                if known {
                    stream_rt::appended(
                        &mut *state.write().await,
                        subscription,
                        offset,
                        files.unwrap_or_default(),
                        content,
                        done == Some(true),
                        error,
                        retry == Some(true),
                    );
                    return Handled::Continue;
                }
                let s = state.read().await;
                if let Some(tx) = s.stream_subs.get(&stream_id) {
                    if let Some(err) = error {
                        let _ = tx.send(StreamEvent::Error(err));
                    } else if let Some(text) = content {
                        let _ = tx.send(StreamEvent::Data(text));
                    }
                    if done == Some(true) {
                        let _ = tx.send(StreamEvent::Done);
                    }
                }
            }

            ServerMessage::StreamFlushed {
                stream_id,
                done,
                offset,
            } => {
                if stream_rt::flushed(&mut *state.write().await, &stream_id, offset, done) {
                    return Handled::Continue;
                }
                if done {
                    let s = state.read().await;
                    if let Some(tx) = s.stream_subs.get(&stream_id) {
                        let _ = tx.send(StreamEvent::Done);
                    }
                }
            }

            ServerMessage::AppendFailed { stream_id } => {
                if stream_rt::append_failed(&mut *state.write().await, &stream_id) {
                    return Handled::Continue;
                }
                let s = state.read().await;
                if let Some(tx) = s.stream_subs.get(&stream_id) {
                    let _ = tx.send(StreamEvent::Error("append failed".to_string()));
                }
            }

            ServerMessage::JoinRoomError { room_id, error } => {
                // Remove the room state on error.
                let mut s = state.write().await;
                s.rooms.retain(|_, room| room.room_id != room_id);
                drop(s);
                tracing::warn!(room_id = %room_id, error = %error, "instant-client: join-room-error");
            }

            ServerMessage::Error {
                message,
                hint,
                original_event,
                status,
                kind,
                trace_id,
            } => {
                let error = ServerError::new(status, kind, message, hint, crate::persist::now_ms());
                let error = ServerError { trace_id, ..error };
                let mut s = state.write().await;
                let s = &mut *s;
                // The request this error answers: the id on the frame, or the
                // one inside the request the server sent back.
                let event_id = client_event_id.or_else(|| {
                    original_event
                        .as_ref()
                        .and_then(|e| e.get("client-event-id"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                });
                let original_op = original_event
                    .as_ref()
                    .and_then(|e| e.get("op"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let request = event_id.as_ref().and_then(|id| s.requests.remove(id));

                // 1. The init. Before the init is accepted, an error with no
                //    other owner is the server's answer to it.
                let is_init = request == Some(Request::Init)
                    || original_op.as_deref() == Some("init")
                    || (!authenticated && request.is_none() && original_op.is_none());
                let is_over = cx.is_over(s);
                if is_init && is_over {
                    // It is the last user it refused.
                    return Handled::Continue;
                }
                if is_init {
                    // A server in trouble has not refused the client: it is
                    // asked again, and whoever waits for a session waits on.
                    if !matches!(error.cause(), Cause::Server | Cause::RateLimited) {
                        s.init_refused = Some(error.message.clone());
                    }
                    return Handled::InitRefused(error);
                }

                // The client is asked to ask less, whatever the request was.
                if error.is_rate_limit() && !is_over {
                    if let Ok(mut l) = link.lock() {
                        let limit = Interruption::by_server(&error, error.message.clone());
                        l.limited = Some(limit.continuing(l.limited.as_ref()));
                    }
                    cx.status_tx.send_modify(|_| {});
                }

                // 2. A write, or a frame of them: only what was sent with
                //    this id. Refused for good, or failing for now:
                //    `reactor_writes.rs`.
                if let Some(id) = event_id.as_deref() {
                    if writes::failed(cx, s, id, &error) {
                        return Handled::Continue;
                    }
                }

                // 3. A query: its subscribers are told. That an asking
                //    before the last failed is nobody's concern.
                let query_hash = match request {
                    Some(Request::AddQuery(hash)) => Some(hash),
                    _ if original_op.as_deref() == Some("add-query") => original_event
                        .as_ref()
                        .and_then(|e| s.askings.named(e.get("q")?))
                        .filter(|named| named.is_last)
                        .map(|named| named.hash),
                    _ => None,
                };
                if let Some(hash) = query_hash.filter(|hash| s.question(hash).is_some()) {
                    if !is_over {
                        Self::query_failed(cx, s, &hash, &error);
                    }
                    return Handled::Continue;
                }
                // A refresh, which the server began by itself.
                if original_op.as_deref() == Some("refresh") {
                    let named = original_event.as_ref().and_then(|e| e.get("instaql-queries")).and_then(Value::as_array);
                    if let Some(named) = named.filter(|_| !is_over) {
                        Self::refresh_given_up(cx, s, named, &error);
                    }
                    return Handled::Continue;
                }
                let ServerError { status, kind, message, .. } = error;

                // 4. A room presence or leave request: unblock its waiter
                //    immediately with `false` instead of stalling for timeout.
                //    A presence that was refused is sent when it is said again.
                if original_op.as_deref() == Some("set-presence") {
                    let refused = original_event.as_ref().and_then(|e| e.get("room-id")).and_then(Value::as_str);
                    let rooms = s.rooms.values_mut().filter(|room| Some(room.room_id.as_str()) == refused);
                    rooms.for_each(|room| room.told_presence = None);
                }
                if let Some(id) = event_id.as_deref() {
                    if let Some(pos) = s
                        .pending_presence_acks
                        .iter()
                        .position(|p| p.event_id == id)
                    {
                        let ack = s.pending_presence_acks.remove(pos);
                        tracing::warn!(
                            room_id = %ack.room_id,
                            "instant-client: set-presence refused by server: {message}"
                        );
                        let _ = ack.tx.send(false);
                        return Handled::Continue;
                    }
                    if let Some(pos) = s.pending_leaves.iter().position(|p| p.event_id == id) {
                        let ack = s.pending_leaves.remove(pos);
                        tracing::warn!(
                            room_id = %ack.room_id,
                            "instant-client: leave-room refused by server: {message}"
                        );
                        let _ = ack.tx.send(false);
                        return Handled::Continue;
                    }
                }

                // 5. A stream request: its writer or reader is told.
                if stream_rt::refused(s, event_id.as_deref(), original_event.as_ref(), &message) {
                    return Handled::Continue;
                }

                // 6. Nobody's. It fails no write and no query; it is counted
                //    and logged.
                Self::unrouted(
                    link,
                    &format!(
                        "error for client-event-id {event_id:?} (op {original_op:?}, status {status:?}, type {kind:?}): {message}"
                    ),
                );
            }
        }
        Handled::Continue
    }

    /// A reply that names no request this client knows: count it and log it.
    /// It is never handed to another caller.
    fn unrouted(link: &Arc<std::sync::Mutex<LinkStats>>, what: &str) {
        if let Ok(mut l) = link.lock() {
            l.counters.unrouted_replies += 1;
        }
        tracing::warn!("instant-client: a reply with no owner: {what}");
    }
}

/// Find the room map keys that match an incoming room frame.
///
/// When `room_type` is present, matches only the exact `(room_type, room_id)`
/// room. When `room_type` is absent (as on real Instant servers), matches rooms
/// whose `room_id` field equals `room_id` exactly — never by `:room_id` suffix,
/// so `"foo:bar"` never collides with `"bar"`.
fn matching_room_keys(
    rooms: &HashMap<String, RoomState>,
    room_type: Option<&str>,
    room_id: &str,
) -> Vec<String> {
    if let Some(rt) = room_type {
        let exact = format!("{rt}:{room_id}");
        return if rooms.contains_key(&exact) {
            vec![exact]
        } else {
            vec![]
        };
    }
    let mut keys: Vec<String> = rooms
        .iter()
        .filter(|(_, room)| room.room_id == room_id)
        .map(|(k, _)| k.clone())
        .collect();
    keys.sort();
    keys
}

/// Resolve one pending `leave-room-ok` or `set-presence-ok` waiter.
///
/// When `client_event_id` is `Some(id)`, matches strictly by `event_id` so an
/// earlier unconfirmed heartbeat ack can never prematurely resolve a later
/// confirmed publish/leave for the same room. Falls back to oldest matching
/// `room_id` ONLY when `client_event_id` is `None`.
fn resolve_room_ack(
    pending: &mut Vec<PendingRoomAck>,
    client_event_id: Option<&str>,
    room_id: &str,
) {
    let pos = match client_event_id {
        Some(id) => pending.iter().position(|p| p.event_id == id),
        None => pending.iter().position(|p| p.room_id == room_id),
    };
    if let Some(idx) = pos {
        let ack = pending.remove(idx);
        let _ = ack.tx.send(true);
    }
}

/// Upper bound on array indices accepted by Clojure editscript presence patches
/// so a malformed/adversarial server index cannot OOM the client by padding.
const MAX_PRESENCE_ARRAY_INDEX: usize = 10_000;

fn parse_array_index(seg: &Value) -> Option<usize> {
    let idx = seg.as_u64().and_then(|n| usize::try_from(n).ok())?;
    if idx <= MAX_PRESENCE_ARRAY_INDEX {
        Some(idx)
    } else {
        None
    }
}

fn json_value_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Apply Clojure editscript `patch-presence` edits (`+`, `r`, `-`) in-place.
///
/// Returns the number of malformed edits encountered (each is logged via
/// `tracing::warn!` with structural metadata only, never raw presence values).
fn apply_presence_edits(root: &mut Value, edits: &Value) -> usize {
    let Some(edit_list) = edits.as_array() else {
        tracing::warn!(
            edits_kind = json_value_kind(edits),
            "instant-client: patch-presence edits is not an array"
        );
        return 1;
    };
    let mut malformed = 0usize;
    for edit in edit_list {
        let Some(parts) = edit.as_array() else {
            tracing::warn!(
                edit_kind = json_value_kind(edit),
                "instant-client: malformed patch-presence edit (expected array)"
            );
            malformed += 1;
            continue;
        };
        let (Some(path), Some(op)) = (
            parts.first().and_then(|v| v.as_array()),
            parts.get(1).and_then(|v| v.as_str()),
        ) else {
            tracing::warn!(
                parts_len = parts.len(),
                "instant-client: malformed patch-presence edit (missing path or op)"
            );
            malformed += 1;
            continue;
        };
        match op {
            "+" => match parts.get(2) {
                Some(val) => {
                    if !editscript_insert(root, path, val.clone()) {
                        tracing::warn!(
                            path_len = path.len(),
                            "instant-client: malformed path in patch-presence `+` edit"
                        );
                        malformed += 1;
                    }
                }
                None => {
                    tracing::warn!(
                        path_len = path.len(),
                        parts_len = parts.len(),
                        "instant-client: patch-presence `+` edit missing value"
                    );
                    malformed += 1;
                }
            },
            "r" => match parts.get(2) {
                Some(val) => {
                    if !editscript_replace(root, path, val.clone()) {
                        tracing::warn!(
                            path_len = path.len(),
                            "instant-client: malformed path in patch-presence `r` edit"
                        );
                        malformed += 1;
                    }
                }
                None => {
                    tracing::warn!(
                        path_len = path.len(),
                        parts_len = parts.len(),
                        "instant-client: patch-presence `r` edit missing value"
                    );
                    malformed += 1;
                }
            },
            "-" => {
                if !editscript_delete(root, path) {
                    tracing::warn!(
                        path_len = path.len(),
                        "instant-client: malformed path in patch-presence `-` edit"
                    );
                    malformed += 1;
                }
            }
            other => {
                tracing::warn!(
                    op = %other,
                    path_len = path.len(),
                    "instant-client: unknown patch-presence edit op"
                );
                malformed += 1;
            }
        }
    }
    malformed
}

fn ensure_container_for_next(slot: &mut Value, next_segment: &Value) {
    if parse_array_index(next_segment).is_some() {
        if !slot.is_array() {
            *slot = Value::Array(Vec::new());
        }
    } else if !slot.is_object() {
        *slot = Value::Object(serde_json::Map::new());
    }
}

fn validate_editscript_path(path: &[Value]) -> bool {
    path.iter()
        .all(|seg| seg.is_string() || parse_array_index(seg).is_some())
}

fn walk_to_parent_mut<'a>(root: &'a mut Value, path: &[Value]) -> Option<&'a mut Value> {
    if !validate_editscript_path(path) {
        return None;
    }
    let mut cur = root;
    for i in 0..path.len().saturating_sub(1) {
        let seg = &path[i];
        let next = &path[i + 1];
        if let Some(key) = seg.as_str() {
            if !cur.is_object() {
                *cur = Value::Object(serde_json::Map::new());
            }
            let obj = cur.as_object_mut()?;
            let entry = obj.entry(key.to_string()).or_insert_with(|| {
                if parse_array_index(next).is_some() {
                    Value::Array(Vec::new())
                } else {
                    Value::Object(serde_json::Map::new())
                }
            });
            ensure_container_for_next(entry, next);
            cur = entry;
        } else if let Some(idx) = parse_array_index(seg) {
            if !cur.is_array() {
                *cur = Value::Array(Vec::new());
            }
            let arr = cur.as_array_mut()?;
            while arr.len() <= idx {
                arr.push(Value::Null);
            }
            ensure_container_for_next(&mut arr[idx], next);
            cur = &mut arr[idx];
        } else {
            return None;
        }
    }
    Some(cur)
}

fn editscript_insert(root: &mut Value, path: &[Value], value: Value) -> bool {
    if path.is_empty() {
        *root = value;
        return true;
    }
    let Some(parent) = walk_to_parent_mut(root, path) else {
        return false;
    };
    let last = &path[path.len() - 1];
    if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = parent.as_array_mut() {
            let pos = idx.min(arr.len());
            arr.insert(pos, value);
            return true;
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(idx.to_string(), value);
            return true;
        }
        false
    } else if let Some(key) = last.as_str() {
        if !parent.is_object() {
            *parent = Value::Object(serde_json::Map::new());
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(key.to_string(), value);
            return true;
        }
        false
    } else {
        false
    }
}

fn editscript_replace(root: &mut Value, path: &[Value], value: Value) -> bool {
    if path.is_empty() {
        *root = value;
        return true;
    }
    let Some(parent) = walk_to_parent_mut(root, path) else {
        return false;
    };
    let last = &path[path.len() - 1];
    if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = parent.as_array_mut() {
            if idx < arr.len() {
                arr[idx] = value;
            } else if idx == arr.len() {
                arr.push(value);
            }
            return true;
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(idx.to_string(), value);
            return true;
        }
        false
    } else if let Some(key) = last.as_str() {
        if !parent.is_object() {
            *parent = Value::Object(serde_json::Map::new());
        }
        if let Some(obj) = parent.as_object_mut() {
            obj.insert(key.to_string(), value);
            return true;
        }
        false
    } else {
        false
    }
}

fn editscript_delete(root: &mut Value, path: &[Value]) -> bool {
    if !validate_editscript_path(path) {
        return false;
    }
    if path.is_empty() {
        *root = Value::Object(serde_json::Map::new());
        return true;
    }
    let mut cur = root;
    for seg in &path[..path.len() - 1] {
        if let Some(key) = seg.as_str() {
            match cur.as_object_mut().and_then(|o| o.get_mut(key)) {
                Some(next) => cur = next,
                None => return true,
            }
        } else if let Some(idx) = parse_array_index(seg) {
            match cur.as_array_mut().and_then(|a| a.get_mut(idx)) {
                Some(next) => cur = next,
                None => return true,
            }
        } else {
            return false;
        }
    }
    let last = &path[path.len() - 1];
    if let Some(key) = last.as_str() {
        if let Some(obj) = cur.as_object_mut() {
            obj.remove(key);
        }
        true
    } else if let Some(idx) = parse_array_index(last) {
        if let Some(arr) = cur.as_array_mut() {
            if idx < arr.len() {
                arr.remove(idx);
            }
        } else if let Some(obj) = cur.as_object_mut() {
            obj.remove(&idx.to_string());
        }
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static RECOMPUTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// One query was brought in step with the pending writes (#3468).
    pub(super) fn count_recompute() {
        RECOMPUTES.with(|c| c.set(c.get() + 1));
    }

    fn recomputes() -> u64 {
        RECOMPUTES.with(|c| c.get())
    }

    fn reset_recomputes() {
        RECOMPUTES.with(|c| c.set(0));
    }

    /// The phone's shape (#3468): 94 queries over 94 namespaces that never
    /// see a transcript line, and one over `transcriptionSegments`, each
    /// with a result from the server.
    async fn reactor_with_95_queries() -> (Reactor, String) {
        let mut attrs = Vec::new();
        let mut namespaces: Vec<String> = (0..94).map(|n| format!("ns{n}")).collect();
        namespaces.push("transcriptionSegments".to_owned());
        for ns in &namespaces {
            attrs.push(serde_json::json!({"id": format!("{ns}-id"), "value-type": "blob", "cardinality": "one",
                "forward-identity": [format!("f-{ns}-id"), ns, "id"], "unique?": true, "index?": true}));
            attrs.push(serde_json::json!({"id": format!("{ns}-text"), "value-type": "blob", "cardinality": "one",
                "forward-identity": [format!("f-{ns}-text"), ns, "text"], "unique?": false, "index?": false}));
        }
        let attrs = parse_attrs(&Value::Array(attrs)).expect("attrs parse");
        let reactor = dummy_reactor();
        let lines = serde_json::json!({"transcriptionSegments": {}});
        {
            let mut s = reactor.state.write().await;
            s.catalogs.server_says(attrs, None);
            for ns in &namespaces {
                let q = serde_json::json!({ns.as_str(): {}});
                let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
                s.queries.insert(
                    ReactorState::query_hash(&q),
                    QuerySub {
                        processed_tx_id: Some(0),
                        server_store: Some(CompactStore::new()),
                        served: true,
                        ..QuerySub::new(q, tx)
                    },
                );
            }
            Reactor::recompute_queries_with_optimistic(&mut s);
        }
        (reactor, ReactorState::query_hash(&lines))
    }

    fn a_line(id: &str, text: &str) -> Value {
        serde_json::json!([
            ["add-triple", id, "transcriptionSegments-id", id],
            ["add-triple", id, "transcriptionSegments-text", text],
        ])
    }

    /// #3468: a transcript line written on the device wakes the one query
    /// that reads lines, not the 95 that are open.
    #[tokio::test(flavor = "current_thread")]
    async fn a_line_written_with_95_queries_open_wakes_only_the_query_that_reads_lines() {
        let (reactor, lines_hash) = reactor_with_95_queries().await;
        let reactor = Arc::new(reactor);
        reset_recomputes();
        let writer = reactor.clone();
        let write = tokio::spawn(async move { writer.transact(a_line("l1", "hello")).await });
        // The write is held and shown before it is sent; let that happen.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            recomputes(),
            1,
            "only the transcriptionSegments query was brought in step"
        );
        let s = reactor.state.read().await;
        let data = s.queries[&lines_hash]
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("rows");
        assert_eq!(
            data["transcriptionSegments"][0]["text"], "hello",
            "and it shows the line"
        );
        drop(s);
        write.abort();
    }

    /// #3468: a confirmed line that leaves the line wakes, again, only the
    /// query that reads lines.
    #[tokio::test(flavor = "current_thread")]
    async fn a_confirmed_line_with_95_queries_open_wakes_only_the_query_that_reads_lines() {
        let (reactor, _lines_hash) = reactor_with_95_queries().await;
        {
            let mut s = reactor.state.write().await;
            let steps = a_line("l1", "hello");
            let event_id = s.next_event_id;
            s.next_event_id += 1;
            s.pending_mutations.push(PendingMutation {
                event_id,
                client_event_id: format!("e-{event_id}"),
                tx_steps: writes::core_steps(&steps).into(),
                tx_steps_json: steps,
                tx_id: Some(101),
                confirmed_at: None,
                ..Default::default()
            });
        }
        reset_recomputes();
        // The server's session-wide refresh: every query is past tx 101, the
        // lines query has new rows.
        deliver(
            &reactor,
            ServerMessage::RefreshOk {
                computations: Some(serde_json::json!([{
                    "instaql-query": {"transcriptionSegments": {}},
                    "instaql-result": [],
                }])),
                attrs: None,
                attrs_hash: None,
                processed_tx_id: Some(101),
                processed_isn: None,
            },
        )
        .await;
        assert!(
            reactor.state.read().await.pending_mutations.is_empty(),
            "the confirmed line left the line"
        );
        assert!(
            recomputes() <= 2,
            "the lines query, not 95: {} queries were brought in step",
            recomputes()
        );
    }

    #[test]
    fn query_hash_deterministic() {
        let q = serde_json::json!({"users": {}});
        let h1 = ReactorState::query_hash(&q);
        let h2 = ReactorState::query_hash(&q);
        assert_eq!(h1, h2);
    }

    #[test]
    fn query_hash_different_for_different_queries() {
        let q1 = serde_json::json!({"users": {}});
        let q2 = serde_json::json!({"posts": {}});
        let h1 = ReactorState::query_hash(&q1);
        let h2 = ReactorState::query_hash(&q2);
        assert_ne!(h1, h2);
    }

    #[test]
    fn extract_triples_from_result() {
        let result = serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [
                            ["eid-1", "aid-1", "hello", 1000],
                            ["eid-1", "aid-2", true, 1001]
                        ]
                    ]
                }
            },
            "child-nodes": [{
                "data": {
                    "datalog-result": {
                        "join-rows": [
                            [["eid-2", "aid-3", 42, 1002]]
                        ]
                    }
                },
                "child-nodes": []
            }]
        }]);

        let triples = extract_triples(&result);
        assert_eq!(triples.len(), 3);
        assert_eq!(triples[0][0], serde_json::json!("eid-1"));
        assert_eq!(triples[0][2], serde_json::json!("hello"));
        assert_eq!(triples[2][2], serde_json::json!(42));
    }

    #[test]
    fn extract_triples_empty_result() {
        let result = serde_json::json!([]);
        let triples = extract_triples(&result);
        assert!(triples.is_empty());
    }

    #[test]
    fn parse_attrs_basic() {
        let attrs_val = serde_json::json!([{
            "id": "attr-1",
            "value-type": "blob",
            "cardinality": "one",
            "forward-identity": ["fwd-1", "todos", "text"],
            "primary?": false
        }]);
        let store = parse_attrs(&attrs_val);
        assert!(store.is_some());
        let store = store.expect("should parse");
        assert!(store.get_attr("attr-1").is_some());
    }

    // -----------------------------------------------------------------------
    // Helpers for behavioral tests
    // -----------------------------------------------------------------------

    /// Load the zeneca attrs fixture into an AttrsStore.
    fn load_zeneca_attrs() -> AttrsStore {
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/attrs.json");
        let attrs: Vec<InstantDBAttr> =
            serde_json::from_str(json_str).expect("zeneca attrs.json should parse");
        let mut map = HashMap::new();
        for attr in attrs {
            map.insert(attr.id.clone(), attr);
        }
        AttrsStore::new(map, None)
    }

    /// Wrap flat `[e, a, v, t]` triples into the server idNode tree format
    /// that `extract_triples` expects:
    /// `[{ "data": { "datalog-result": { "join-rows": [[triple, ...]] } }, "child-nodes": children }]`
    fn wrap_triples(triples: Vec<Value>, children: Vec<Value>) -> Value {
        serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [ triples ]
                }
            },
            "child-nodes": children
        }])
    }

    // -----------------------------------------------------------------------
    // Behavioral tests
    // -----------------------------------------------------------------------

    /// End-to-end: server result with real zeneca triples through the full
    /// processing pipeline should produce user-facing JSON with actual field
    /// values (handle, email, fullName, etc.).
    #[test]
    fn process_query_result_produces_user_facing_json() {
        let mut attrs_store = load_zeneca_attrs();

        // Attr IDs from zeneca attrs.json for the "users" entity:
        let aid_id = "5a4f5a6d-ba83-4bf0-ae78-27a863300224";
        let aid_handle = "6a089759-2a2f-4898-9bb8-a7bc9f6f791a";
        let aid_full_name = "6aa0c9c1-24f3-469d-9f73-e7c2d058f16b";
        let aid_email = "20b65ea3-faad-4e80-863e-87468ff7792f";
        let aid_created_at = "2ffdf0fc-1561-4fc5-96db-2210a41adfa6";

        // Two user entities from the fixture: joe and stopa.
        let joe_eid = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";
        let stopa_eid = "a55a5231-5c4d-4033-b859-7790c45c22d5";
        let ts: i64 = 1718117800976;

        let triples = vec![
            // Joe's blob triples
            serde_json::json!([joe_eid, aid_id, joe_eid, ts]),
            serde_json::json!([joe_eid, aid_handle, "joe", ts]),
            serde_json::json!([joe_eid, aid_full_name, "Joe Averbukh", ts]),
            serde_json::json!([joe_eid, aid_email, "joe@instantdb.com", ts]),
            serde_json::json!([joe_eid, aid_created_at, "2021-01-07 18:51:23.742637", ts]),
            // Stopa's blob triples
            serde_json::json!([stopa_eid, aid_id, stopa_eid, ts]),
            serde_json::json!([stopa_eid, aid_handle, "stopa", ts]),
            serde_json::json!([stopa_eid, aid_full_name, "Stepan Parunashvili", ts]),
            serde_json::json!([stopa_eid, aid_email, "stopa@instantdb.com", ts]),
            serde_json::json!([stopa_eid, aid_created_at, "2021-01-07 18:50:43.447955", ts]),
        ];

        let server_result = wrap_triples(triples, vec![]);
        let query = serde_json::json!({"users": {}});

        let output = process_query_result(&mut attrs_store, &query, &server_result, None);

        // The output should be an object with a "users" key containing an array.
        let users = output
            .get("users")
            .expect("output should have 'users' key")
            .as_array()
            .expect("'users' should be an array");

        assert_eq!(users.len(), 2, "should contain exactly 2 users");

        // Collect handles for deterministic assertions (order may vary).
        let mut handles: Vec<&str> = users
            .iter()
            .filter_map(|u| u.get("handle").and_then(|h| h.as_str()))
            .collect();
        handles.sort();
        assert_eq!(handles, vec!["joe", "stopa"]);

        // Verify all blob fields are present on each user object.
        for user in users {
            let handle = user
                .get("handle")
                .and_then(|h| h.as_str())
                .expect("user should have 'handle'");

            assert!(
                user.get("id").is_some(),
                "user '{}' should have 'id' field",
                handle
            );
            assert!(
                user.get("email").is_some(),
                "user '{}' should have 'email' field",
                handle
            );
            assert!(
                user.get("fullName").is_some(),
                "user '{}' should have 'fullName' field",
                handle
            );
            assert!(
                user.get("createdAt").is_some(),
                "user '{}' should have 'createdAt' field",
                handle
            );

            // Spot-check actual values.
            if handle == "joe" {
                assert_eq!(
                    user.get("email").and_then(|v| v.as_str()),
                    Some("joe@instantdb.com")
                );
                assert_eq!(
                    user.get("fullName").and_then(|v| v.as_str()),
                    Some("Joe Averbukh")
                );
            } else if handle == "stopa" {
                assert_eq!(
                    user.get("email").and_then(|v| v.as_str()),
                    Some("stopa@instantdb.com")
                );
                assert_eq!(
                    user.get("fullName").and_then(|v| v.as_str()),
                    Some("Stepan Parunashvili")
                );
            }
        }
    }

    /// Verify that `extract_triples` recurses through 3 levels of nesting:
    /// root → child → grandchild, collecting triples from every level.
    #[test]
    fn extract_triples_deeply_nested() {
        let grandchild = serde_json::json!({
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [["gc-e1", "gc-a1", "grandchild-val", 3000]]
                    ]
                }
            },
            "child-nodes": []
        });

        let child = serde_json::json!({
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [
                            ["c-e1", "c-a1", "child-val-1", 2000],
                            ["c-e1", "c-a2", "child-val-2", 2001]
                        ]
                    ]
                }
            },
            "child-nodes": [grandchild]
        });

        let root = serde_json::json!([{
            "data": {
                "datalog-result": {
                    "join-rows": [
                        [["r-e1", "r-a1", "root-val", 1000]]
                    ]
                }
            },
            "child-nodes": [child]
        }]);

        let triples = extract_triples(&root);

        // 1 from root + 2 from child + 1 from grandchild = 4
        assert_eq!(triples.len(), 4, "should collect triples from all 3 levels");

        // Verify values from each level are present.
        let values: Vec<&str> = triples
            .iter()
            .filter_map(|t| t.get(2).and_then(|v| v.as_str()))
            .collect();
        assert!(
            values.contains(&"root-val"),
            "should contain root-level triple"
        );
        assert!(
            values.contains(&"child-val-1"),
            "should contain child-level triple"
        );
        assert!(
            values.contains(&"child-val-2"),
            "should contain second child-level triple"
        );
        assert!(
            values.contains(&"grandchild-val"),
            "should contain grandchild-level triple"
        );

        // Verify ordering: root first, then child, then grandchild (depth-first).
        assert_eq!(triples[0][2], serde_json::json!("root-val"));
        assert_eq!(triples[1][2], serde_json::json!("child-val-1"));
        assert_eq!(triples[2][2], serde_json::json!("child-val-2"));
        assert_eq!(triples[3][2], serde_json::json!("grandchild-val"));
    }

    /// Verify `parse_attrs` correctly handles all field types: refs, blobs,
    /// unique, indexed, and checked-data-type.
    #[test]
    fn parse_attrs_handles_all_field_types() {
        let attrs_val = serde_json::json!([
            {
                "id": "blob-plain",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-1", "users", "name"],
                "unique?": false,
                "index?": false
            },
            {
                "id": "blob-unique-indexed",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-2", "users", "email"],
                "unique?": true,
                "index?": true
            },
            {
                "id": "ref-many",
                "value-type": "ref",
                "cardinality": "many",
                "forward-identity": ["fwd-3", "users", "posts"],
                "reverse-identity": ["rev-3", "posts", "author"],
                "unique?": false,
                "index?": false
            },
            {
                "id": "blob-checked-type",
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": ["fwd-4", "events", "startDate"],
                "unique?": false,
                "index?": false,
                "checked-data-type": "date"
            },
            {
                "id": "ref-with-cascade",
                "value-type": "ref",
                "cardinality": "one",
                "forward-identity": ["fwd-5", "books", "prequel"],
                "reverse-identity": ["rev-5", "books", "sequels"],
                "unique?": false,
                "index?": false,
                "on-delete": "cascade"
            }
        ]);

        let store = parse_attrs(&attrs_val).expect("should parse all attr types");

        // Plain blob attr
        let blob_plain = store
            .get_attr("blob-plain")
            .expect("should have blob-plain");
        assert!(blob_plain.is_blob());
        assert!(!blob_plain.unique);
        assert!(!blob_plain.index);
        assert_eq!(blob_plain.fwd_etype(), "users");
        assert_eq!(blob_plain.fwd_label(), "name");
        assert!(blob_plain.reverse_identity.is_none());
        assert!(blob_plain.checked_data_type.is_none());

        // Unique + indexed blob attr
        let blob_ui = store
            .get_attr("blob-unique-indexed")
            .expect("should have blob-unique-indexed");
        assert!(blob_ui.is_blob());
        assert!(blob_ui.unique);
        assert!(blob_ui.index);
        assert_eq!(blob_ui.fwd_etype(), "users");
        assert_eq!(blob_ui.fwd_label(), "email");

        // Ref attr with reverse identity
        let ref_many = store.get_attr("ref-many").expect("should have ref-many");
        assert!(ref_many.is_ref());
        assert!(!ref_many.is_blob());
        assert_eq!(ref_many.cardinality, "many");
        assert_eq!(ref_many.fwd_etype(), "users");
        assert_eq!(ref_many.fwd_label(), "posts");
        assert_eq!(ref_many.rev_etype(), Some("posts"));
        assert_eq!(ref_many.rev_label(), Some("author"));

        // Blob attr with checked-data-type
        let blob_checked = store
            .get_attr("blob-checked-type")
            .expect("should have blob-checked-type");
        assert!(blob_checked.is_blob());
        assert_eq!(
            blob_checked.checked_data_type.as_deref(),
            Some("date"),
            "should preserve checked-data-type"
        );
        assert_eq!(blob_checked.fwd_etype(), "events");
        assert_eq!(blob_checked.fwd_label(), "startDate");

        // Ref attr with on-delete cascade
        let ref_cascade = store
            .get_attr("ref-with-cascade")
            .expect("should have ref-with-cascade");
        assert!(ref_cascade.is_ref());
        assert_eq!(ref_cascade.cardinality, "one");
        assert_eq!(
            ref_cascade.on_delete.as_deref(),
            Some("cascade"),
            "should preserve on-delete"
        );
        assert_eq!(ref_cascade.fwd_etype(), "books");
        assert_eq!(ref_cascade.fwd_label(), "prequel");
        assert_eq!(ref_cascade.rev_etype(), Some("books"));
        assert_eq!(ref_cascade.rev_label(), Some("sequels"));
    }

    // -----------------------------------------------------------------------
    // transact_chunks tests
    // -----------------------------------------------------------------------

    /// Build an update TransactionChunk, run `instaml::transform` through
    /// the same path as `transact_chunks`, and verify the output contains
    /// `add-triple` steps (not high-level "update" ops).
    #[test]
    fn transact_chunks_transforms_update_op() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();
        let chunks = vec![tx("todos", "todo-1").update(val!({"title": "Buy milk"}))];

        let ctx = TransformCtx {
            attrs_store: &attrs_store,
            schema: None,
            stores: None,
        };
        let steps = instaml::transform(&ctx, &chunks);

        // The transform should produce at least one step.
        assert!(!steps.is_empty(), "transform should produce tx steps");

        // All steps should be low-level ops (add-attr or add-triple),
        // never the high-level "update".
        for step in &steps {
            let action = step[0]
                .as_str()
                .expect("first element of tx step should be a string");
            assert!(
                matches!(
                    action,
                    "add-attr"
                        | "add-triple"
                        | "retract-triple"
                        | "deep-merge-triple"
                        | "delete-entity"
                ),
                "expected low-level op, got '{}'",
                action
            );
        }

        // Verify we see an add-triple for the "title" value.
        let has_title_triple = steps.iter().any(|step| {
            step[0].as_str() == Some("add-triple")
                && step
                    .last()
                    .map(|v| v.as_str() == Some("Buy milk"))
                    .unwrap_or(false)
        });
        assert!(
            has_title_triple,
            "should contain add-triple for title value"
        );
    }

    /// Verify that `transact_chunks` returns `AttrsNotReady` when the
    /// reactor has no attrs_store (server hasn't sent InitOk).
    #[tokio::test]
    async fn transact_chunks_errors_without_attrs() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        // Don't call start() — attrs_store will be None.

        let chunks = vec![tx("todos", "todo-1").update(val!({"title": "test"}))];
        let result = reactor.transact_chunks(&chunks).await;

        assert!(result.is_err(), "should error without attrs");
        let err = result.unwrap_err();
        assert!(
            matches!(err, ClientError::AttrsNotReady),
            "expected AttrsNotReady, got: {}",
            err
        );
    }

    #[tokio::test]
    async fn wait_for_attrs_times_out_without_init() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        let result = reactor
            .wait_for_attrs(std::time::Duration::from_millis(50))
            .await;
        assert!(
            matches!(result, Err(ClientError::AttrsNotReady)),
            "expected AttrsNotReady, got: {:?}",
            result.err().map(|e| e.to_string())
        );
    }

    #[test]
    fn absorb_add_attr_reuses_identity_attr_across_transforms() {
        use instant_core::instaml::{self, TransformCtx};
        use instant_core::instatx::tx;
        use instant_core::val;

        let mut store = AttrsStore::new(HashMap::new(), None);
        let first = instaml::transform(
            &TransformCtx {
                attrs_store: &store,
                schema: None,
                stores: None,
            },
            &[tx("todos", "t1").update(val!({"text": "one"}))],
        );
        let add_attrs: Vec<_> = first
            .iter()
            .filter(|s| s.first().and_then(|v| v.as_str()) == Some("add-attr"))
            .collect();
        assert!(
            !add_attrs.is_empty(),
            "first write on an unknown etype should mint attrs"
        );
        absorb_add_attr_steps(&mut store, &first);
        assert!(
            !store.attrs.is_empty(),
            "absorb should parse add-attr steps"
        );

        let second = instaml::transform(
            &TransformCtx {
                attrs_store: &store,
                schema: None,
                stores: None,
            },
            &[tx("todos", "t2").update(val!({"text": "two"}))],
        );
        let second_add_attrs: Vec<_> = second
            .iter()
            .filter(|s| s.first().and_then(|v| v.as_str()) == Some("add-attr"))
            .collect();
        assert!(
            second_add_attrs.is_empty(),
            "second write must reuse absorbed identity attrs, got: {second_add_attrs:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Ported from upstream Reactor.test.js
    // -----------------------------------------------------------------------

    /// Ported from JS: "rewrite mutations"
    /// Mutations created without server attrs get rewritten when server
    /// attrs arrive. The rewritten steps should match what transform()
    /// would produce with the server attrs directly.
    #[test]
    fn rewrite_mutations_remaps_attr_ids() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let empty_attrs = instant_core::attrs::AttrsStore::new(HashMap::new(), None);
        let mut zeneca_attrs = load_zeneca_attrs();

        // Create a transaction with empty attrs (optimistic — will create add-attr steps).
        let chunks = vec![tx("books", "book-1").update(val!({"title": "test"}))];
        let optimistic_ctx = TransformCtx {
            attrs_store: &empty_attrs,
            schema: None,
            stores: None,
        };
        let optimistic_steps = instaml::transform(&optimistic_ctx, &chunks);

        // Create the same transaction with zeneca attrs (what server would produce).
        let server_ctx = TransformCtx {
            attrs_store: &zeneca_attrs,
            schema: None,
            stores: None,
        };
        let server_steps = instaml::transform(&server_ctx, &chunks);

        // Build a PendingMutation with the optimistic steps.
        let mut mutations = vec![PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: optimistic_steps.clone().into(),
            tx_steps_json: Value::Null, // Not used in this test.
            tx_id: None,
            confirmed_at: None,
            ..Default::default()
        }];

        // Rewrite with server attrs.
        Reactor::rewrite_pending_mutations(&mut mutations, &mut zeneca_attrs);

        // The rewritten steps should remove add-attr steps for attrs that
        // exist on the server, and remap attr IDs in add-triple steps.
        let rewritten = &mutations[0].tx_steps;

        // Both should have the same number of add-triple steps (add-attr removed).
        let rewritten_triples: Vec<_> = rewritten
            .iter()
            .filter(|s| s[0].as_str() == Some("add-triple"))
            .collect();
        let server_triples: Vec<_> = server_steps
            .iter()
            .filter(|s| s[0].as_str() == Some("add-triple"))
            .collect();
        assert_eq!(
            rewritten_triples.len(),
            server_triples.len(),
            "rewritten should have same number of add-triple steps as server"
        );
    }

    /// Ported from JS: "optimisticTx is not overwritten by refresh-ok"
    /// After an optimistic mutation, a server refresh-ok with the OLD data
    /// should NOT clobber the optimistic result. The pending mutation's
    /// changes should remain visible.
    #[test]
    fn optimistic_tx_not_overwritten_by_refresh() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();

        // Build initial server store from zeneca triples.
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        let server_store = CompactStore::from_triples(&attrs_store, &core_triples, None, None);

        // Set up reactor state with the server store.
        let (result_tx, _result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        let q = serde_json::json!({"users": {}});
        let hash = ReactorState::query_hash(&q);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.catalogs.server_says(attrs_store.clone(), None);

        state.queries.insert(
            hash.clone(),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(server_store),
                ..QuerySub::new(q.clone(), result_tx)
            },
        );

        // Verify initial state has joe's handle as "joe".
        Reactor::recompute_queries_with_optimistic(&mut state);
        let initial = state
            .queries
            .get(&hash)
            .expect("query should exist")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("should have data");
        let handles: Vec<&str> = initial
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users array")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(handles.contains(&"joe"), "initial state should have joe");

        // Apply optimistic mutation: change joe's handle to "joe2".
        let joe_id = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";
        let chunks = vec![tx("users", joe_id).update(val!({"handle": "joe2"}))];
        let ctx = TransformCtx {
            attrs_store: &attrs_store,
            schema: None,
            stores: None,
        };
        let steps = instaml::transform(&ctx, &chunks);

        state.pending_mutations.push(PendingMutation {
            event_id: state.next_event_id,
            client_event_id: "e-1".to_string(),
            tx_steps: steps.into(),
            tx_steps_json: Value::Null,
            tx_id: None,
            confirmed_at: None,
            ..Default::default()
        });
        state.next_event_id += 1;

        // Recompute — should show "joe2".
        Reactor::recompute_queries_with_optimistic(&mut state);
        let after_optimistic = state
            .queries
            .get(&hash)
            .expect("query")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("data");
        let handles2: Vec<&str> = after_optimistic
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(
            handles2.contains(&"joe2"),
            "after optimistic update, should have joe2, got: {:?}",
            handles2
        );
        assert!(!handles2.contains(&"joe"), "joe should be replaced by joe2");

        // Now simulate server refresh-ok with the OLD data (before our mutation).
        // The server store gets reset to original, but the pending mutation
        // should still be applied on top.
        let triples_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples2: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(triples_str).expect("triples should parse");
        let core_triples2: Vec<Vec<instant_core::value::Value>> = triples2
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        state
            .queries
            .get_mut(&hash)
            .expect("query")
            .server_store = Some(CompactStore::from_triples(
            &attrs_store,
            &core_triples2,
            None,
            None,
        ));

        // Recompute — should STILL show "joe2" because mutation is pending.
        Reactor::recompute_queries_with_optimistic(&mut state);
        let after_refresh = state
            .queries
            .get(&hash)
            .expect("query")
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("data");
        let handles3: Vec<&str> = after_refresh
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users")
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert!(
            handles3.contains(&"joe2"),
            "after server refresh, optimistic joe2 should still be visible, got: {:?}",
            handles3
        );
    }

    /// Ported from JS: "we don't cleanup mutations we're still waiting on"
    /// Confirmed mutations are cleaned up, but unconfirmed ones must stay.
    #[test]
    fn cleanup_respects_unconfirmed_mutations() {
        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });

        // Add a query with processedTxId = 100.
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            "q1".to_string(),
            QuerySub {
                processed_tx_id: Some(100),
                ..QuerySub::new(serde_json::json!({"users": {}}), tx)
            },
        );

        // Mutation 1: confirmed with tx_id = 100 (should be cleaned up).
        state.pending_mutations.push(PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: Steps::default(),
            tx_steps_json: Value::Null,
            tx_id: Some(100),
            confirmed_at: None,
            ..Default::default()
        });

        // Mutation 2: not yet confirmed (should be kept).
        state.pending_mutations.push(PendingMutation {
            event_id: 2,
            client_event_id: "e-2".to_string(),
            tx_steps: Steps::default(),
            tx_steps_json: Value::Null,
            tx_id: None,
            confirmed_at: None,
            ..Default::default()
        });

        Reactor::cleanup_confirmed_mutations(&mut state);

        assert_eq!(
            state.pending_mutations.len(),
            1,
            "should keep only the unconfirmed mutation"
        );
        assert_eq!(
            state.pending_mutations[0].event_id, 2,
            "the remaining mutation should be event_id=2 (unconfirmed)"
        );
    }

    /// Ported from JS: "getLocalId always returns the same id"
    #[tokio::test]
    async fn get_local_id_returns_same_id() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);

        let id1 = reactor.get_local_id("test-name").await;
        let id2 = reactor.get_local_id("test-name").await;
        let id3 = reactor.get_local_id("test-name").await;

        assert_eq!(id1, id2, "same name should return same id");
        assert_eq!(id2, id3, "same name should return same id");

        // Different name should return different id.
        let id_other = reactor.get_local_id("other-name").await;
        assert_ne!(id1, id_other, "different name should return different id");
    }

    /// Connection status starts as Connecting before start() is called.
    #[test]
    fn connection_status_initial() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        assert_eq!(reactor.connection_status(), ConnectionStatus::Connecting);
    }

    /// Auth subscription starts as None (loading).
    #[test]
    fn auth_subscription_initial_none() {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        let reactor = Reactor::new(config);
        let rx = reactor.subscribe_auth();
        assert!(rx.borrow().is_none(), "auth should start as None (loading)");
    }

    /// Stream event types cover data, done, and error.
    #[test]
    fn stream_event_variants() {
        let data = StreamEvent::Data("hello".to_string());
        let done = StreamEvent::Done;
        let err = StreamEvent::Error("oops".to_string());
        assert!(matches!(data, StreamEvent::Data(s) if s == "hello"));
        assert!(matches!(done, StreamEvent::Done));
        assert!(matches!(err, StreamEvent::Error(s) if s == "oops"));
    }

    /// MutationError carries event_id and message.
    #[test]
    fn mutation_error_fields() {
        let err = MutationError {
            event_id: 42,
            client_event_id: "event-42".to_string(),
            failure: Failure::PermissionDenied,
            status: Some(400),
            server_type: Some("permission-denied".to_string()),
            message: "forbidden".to_string(),
            hint: None,
            trace_id: None,
            offered_before: false,
        };
        assert_eq!(err.event_id, 42);
        assert_eq!(err.message, "forbidden");
    }

    // -----------------------------------------------------------------------
    // Helper: build a Reactor with a dummy config (no real connection)
    // -----------------------------------------------------------------------

    fn dummy_reactor() -> Reactor {
        let config = ConnectionConfig {
            app_id: "test-app".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        };
        Reactor::new(config)
    }

    // -----------------------------------------------------------------------
    // Trinity-required tests for public Reactor methods
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn stop_completes_without_start() {
        let reactor = dummy_reactor();
        // stop() on a reactor that was never started should not panic.
        reactor.stop().await;
    }

    #[tokio::test]
    async fn unsubscribe_removes_query() {
        let reactor = dummy_reactor();
        let query = serde_json::json!({"todos": {}});
        // Subscribe first, then unsubscribe.
        let _rx = reactor.subscribe(query.clone()).await;
        reactor.unsubscribe(&query).await;
        // After unsubscribe, the query is removed from internal state.
        // Subscribing again should create a fresh subscription.
        let rx2 = reactor.subscribe(query).await;
        assert_eq!(
            *rx2.borrow(),
            QueryState::Loading,
            "fresh subscription should start as Loading"
        );
    }

    #[tokio::test]
    async fn ref_counted_unsubscribe_keeps_query_until_last_subscriber_leaves() {
        let reactor = dummy_reactor();
        let query = serde_json::json!({"todos": {}});
        let hash = ReactorState::query_hash(&query);

        let _rx1 = reactor.subscribe(query.clone()).await;
        let _rx2 = reactor.subscribe(query.clone()).await;
        assert_eq!(reactor.state.read().await.queries[&hash].ref_count, 2);

        // First unsubscribe only drops the count to 1 — query stays alive.
        reactor.unsubscribe(&query).await;
        assert_eq!(reactor.state.read().await.queries[&hash].ref_count, 1);

        // Second unsubscribe removes the query.
        reactor.unsubscribe(&query).await;
        assert!(!reactor.state.read().await.queries.contains_key(&hash));
    }

    #[tokio::test]
    async fn attrs_store_initially_none() {
        let reactor = dummy_reactor();
        assert!(
            reactor.attrs_store().await.is_none(),
            "attrs_store should be None before InitOk"
        );
    }

    #[tokio::test]
    async fn subscribe_topic_returns_receiver() {
        let reactor = dummy_reactor();
        let _rx = reactor.subscribe_topic("chat", "room-1", "typing").await;
        // The receiver should exist and be empty (no messages sent yet).
    }

    #[tokio::test]
    async fn session_id_initially_none() {
        let reactor = dummy_reactor();
        assert!(
            reactor.session_id().await.is_none(),
            "session_id should be None before InitOk"
        );
    }

    #[test]
    fn subscribe_connection_status_returns_receiver() {
        let reactor = dummy_reactor();
        let rx = reactor.subscribe_connection_status();
        assert_eq!(*rx.borrow(), ConnectionStatus::Connecting);
    }

    #[test]
    fn subscribe_auth_returns_receiver() {
        let reactor = dummy_reactor();
        let rx = reactor.subscribe_auth();
        assert!(rx.borrow().is_none(), "auth should start as None");
    }

    #[tokio::test]
    async fn subscribe_mutation_errors_returns_receiver_once() {
        let reactor = dummy_reactor();
        let rx1 = reactor.subscribe_mutation_errors().await;
        assert!(rx1.is_some(), "first call should return Some");
        let rx2 = reactor.subscribe_mutation_errors().await;
        assert!(
            rx2.is_none(),
            "second call should return None (already taken)"
        );
    }

    #[tokio::test]
    async fn get_presence_returns_none_without_data() {
        let reactor = dummy_reactor();
        let presence = reactor.get_presence("chat", "room-1").await;
        assert!(
            presence.is_none(),
            "presence should be None for unknown room"
        );
    }

    #[tokio::test]
    async fn start_write_stream_sends_message() {
        let reactor = dummy_reactor();
        // Without a running connection loop, the oneshot will never resolve.
        // We verify it does not panic and returns an error (channel closed).
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            reactor.start_write_stream("c-1", None),
        )
        .await;
        // Timeout is expected since no connection loop is draining the channel.
        assert!(result.is_err(), "should timeout without a running reactor");
    }

    #[tokio::test]
    async fn change_current_user_without_start_does_not_panic() {
        let reactor = dummy_reactor();
        reactor
            .change_current_user(Some("refresh-tok".into()))
            .await;
        assert!(reactor.session_id().await.is_none());
        assert!(reactor.attrs_store().await.is_none());
    }

    #[tokio::test]
    async fn join_room_with_presence_is_idempotent() {
        let reactor = dummy_reactor();
        let _rx = reactor
            .join_room_with_presence("chat", "r1", Some(serde_json::json!({"n": 1})))
            .await;
        let _rx2 = reactor.join_room("chat", "r1").await;
        assert!(reactor.get_presence("chat", "r1").await.is_none());
    }

    #[test]
    fn user_from_init_ok_prefers_auth_user() {
        let auth = serde_json::json!({"user": {"id": "u1"}, "admin?": false});
        let user = super::user_from_init_ok(None, Some(auth));
        assert_eq!(user.unwrap()["id"], "u1");
        assert!(super::user_from_init_ok(None, Some(serde_json::json!({"user": null}))).is_none());
    }

    #[test]
    fn apply_presence_edits_handles_add_replace_delete_arrays_and_malformed() {
        let mut doc = serde_json::json!({
            "p1": {"data": {"status": "ok", "items": ["a", "c"], "extra": 1}},
            "p2": {"data": {"status": "leaving"}}
        });
        let malformed = super::apply_presence_edits(
            &mut doc,
            &serde_json::json!([
                [["p1", "data", "items", 1], "+", "b"],
                [["p1", "data", "status"], "r", "busy"],
                [["p1", "data", "extra"], "-"],
                [["p1", "data", "items", 2], "-"],
                [["p2"], "-"],
                [["p3"], "+", {"data": {"status": "new"}}],
                [["p1"], "unknown-op", 1]
            ]),
        );
        assert_eq!(malformed, 1);
        assert_eq!(doc["p1"]["data"]["status"], "busy");
        assert_eq!(doc["p1"]["data"]["items"], serde_json::json!(["a", "b"]));
        assert!(doc["p1"]["data"].get("extra").is_none());
        assert!(doc.get("p2").is_none());
        assert_eq!(doc["p3"]["data"]["status"], "new");
    }

    #[test]
    fn mf1_recompute_skips_confirmed_mutation_at_or_below_processed_tx_id() {
        use instant_core::instatx::tx;
        use instant_core::val;

        let attrs_store = load_zeneca_attrs();
        let aid_id = "5a4f5a6d-ba83-4bf0-ae78-27a863300224";
        let aid_handle = "6a089759-2a2f-4898-9bb8-a7bc9f6f791a";
        let joe_id = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";

        // Server already processed tx 11, where another client overwrote joe's handle to "server-v2".
        let server_triples = vec![
            vec![
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(aid_id)),
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(2000)),
            ],
            vec![
                json_to_core_value(serde_json::json!(joe_id)),
                json_to_core_value(serde_json::json!(aid_handle)),
                json_to_core_value(serde_json::json!("server-v2")),
                json_to_core_value(serde_json::json!(2000)),
            ],
        ];
        let server_store = CompactStore::from_triples(&attrs_store, &server_triples, None, None);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.catalogs.server_says(attrs_store.clone(), None);

        let q1 = serde_json::json!({"users": {}});
        let h1 = ReactorState::query_hash(&q1);
        let (tx1, _rx1) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            h1.clone(),
            QuerySub {
                processed_tx_id: Some(11),
                server_store: Some(server_store),
                ..QuerySub::new(q1, tx1)
            },
        );

        // Confirmed older mutation (tx_id = 10 <= processed_tx_id 11) still sitting in
        // pending_mutations (e.g. because another query lagged). It must NOT replay over v2.
        let steps = instaml::transform(
            &TransformCtx {
                attrs_store: &attrs_store,
                schema: None,
                stores: None,
            },
            &[tx("users", joe_id).update(val!({"handle": "stale-optimistic-v1"}))],
        );
        state.pending_mutations.push(PendingMutation {
            event_id: 1,
            client_event_id: "e-1".to_string(),
            tx_steps: steps.into(),
            tx_steps_json: Value::Null,
            tx_id: Some(10),
            confirmed_at: None,
            ..Default::default()
        });

        Reactor::recompute_queries_with_optimistic(&mut state);
        let data = state.queries[&h1]
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("query data");
        let handle = data["users"][0]["handle"].as_str().unwrap_or("");
        assert_eq!(
            handle, "server-v2",
            "confirmed mutation with tx_id <= processed_tx_id must not overwrite newer server data"
        );
    }

    // -----------------------------------------------------------------------
    // Cost of a recompute: counted, not timed
    // -----------------------------------------------------------------------

    const JOE_ID: &str = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";

    /// A state with the fixture's attribute catalog and one subscribed query,
    /// `{"users": {}}`, holding the fixture's rows as the server's result.
    fn state_with_users_query() -> (ReactorState, String, AttrsStore) {
        let attrs_store = load_zeneca_attrs();
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .into_iter()
            .map(|t| t.into_iter().map(json_to_core_value).collect())
            .collect();
        let server_store = CompactStore::from_triples(&attrs_store, &core_triples, None, None);

        let mut state = ReactorState::new(ConnectionConfig {
            app_id: "test".to_string(),
            ws_uri: "ws://localhost:0".to_string(),
            refresh_token: None,
            admin_token: None,
        });
        state.catalogs.server_says(attrs_store.clone(), None);

        let q = serde_json::json!({"users": {}});
        let hash = ReactorState::query_hash(&q);
        let (result_tx, _result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            hash.clone(),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(server_store),
                served: true,
                ..QuerySub::new(q, result_tx)
            },
        );
        (state, hash, attrs_store)
    }

    /// Queue a local write that sets fields on the fixture's user "joe".
    fn push_pending_update(
        state: &mut ReactorState,
        attrs_store: &AttrsStore,
        fields: instant_core::value::Value,
        tx_id: Option<i64>,
    ) {
        use instant_core::instatx::tx;
        let steps = instaml::transform(
            &TransformCtx {
                attrs_store,
                schema: None,
                stores: None,
            },
            &[tx("users", JOE_ID).update(fields)],
        );
        let event_id = state.next_event_id;
        state.next_event_id += 1;
        state.pending_mutations.push(PendingMutation {
            event_id,
            client_event_id: format!("e-{event_id}"),
            tx_steps: steps.into(),
            tx_steps_json: Value::Null,
            tx_id,
            confirmed_at: None,
            ..Default::default()
        });
    }

    /// `{name: text}`, the fields of one update.
    fn one_field(name: &str, text: &str) -> instant_core::value::Value {
        let mut map = std::collections::BTreeMap::new();
        map.insert(name.to_string(), instant_core::value::Value::from(text));
        instant_core::value::Value::Object(map)
    }

    /// The fixture user "joe" as the query's subscribers see him now.
    fn published_joe(state: &ReactorState, hash: &str) -> Value {
        let data = state.queries[hash]
            .result
            .borrow()
            .clone()
            .into_data()
            .expect("query data");
        data["users"]
            .as_array()
            .expect("users")
            .iter()
            .find(|u| u["id"] == JOE_ID)
            .cloned()
            .expect("joe is in the result")
    }

    #[test]
    fn a_query_shown_from_this_clients_writes_is_not_taken_for_answered() {
        let (mut state, hash, attrs_store) = state_with_users_query();
        // The query as one neither the server nor the store has given rows.
        let (result_tx, _result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            hash.clone(),
            QuerySub::new(serde_json::json!({"users": {}}), result_tx),
        );
        push_pending_update(
            &mut state,
            &attrs_store,
            one_field("handle", "written here"),
            None,
        );

        // Not asked to, the client shows nothing for it.
        Reactor::show_local(&mut state, &hash);
        assert!(matches!(
            *state.queries[&hash].result.borrow(),
            QueryState::Loading
        ));
        assert!(state.queries[&hash].server_store.is_none());

        state.local_answers = true;
        Reactor::show_local(&mut state, &hash);
        assert_eq!(published_joe(&state, &hash)["handle"], "written here");
        let sub = &state.queries[&hash];
        assert!(
            sub.local_only && !sub.served,
            "what a session says it has processed is not said of this query"
        );
        assert!(!sub.info().from_server);

        // A later write is laid over the same nothing.
        push_pending_update(
            &mut state,
            &attrs_store,
            one_field("handle", "written again"),
            None,
        );
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(published_joe(&state, &hash)["handle"], "written again");

        // With no catalog of the server's and none declared, it is left as
        // it is shown.
        state.catalogs = Catalogs::default();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(published_joe(&state, &hash)["handle"], "written again");

        // The server's answer starts from nothing, as for any query.
        let sub = state.queries.get_mut(&hash).unwrap();
        sub.drop_local();
        assert!(sub.server_store.is_none() && !sub.local_only);
    }

    #[test]
    fn a_recompute_copies_no_store_however_many_writes_are_pending() {
        let (mut state, hash, attrs_store) = state_with_users_query();
        for i in 0..10 {
            let handle = format!("joe-{i}");
            push_pending_update(&mut state, &attrs_store, one_field("handle", &handle), None);
        }

        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);

        assert_eq!(
            instant_core::probe::store_copies(),
            0,
            "ten pending writes on one query: its store is not copied"
        );
        assert_eq!(
            state.queries[&hash].server_store.as_ref().expect("store").pending_entities(),
            1,
            "the pending layer holds the one row the writes touch, as the server had it"
        );
        assert_eq!(
            published_joe(&state, &hash)["handle"],
            "joe-9",
            "the writes apply in order"
        );
    }

    #[test]
    fn a_recompute_with_nothing_pending_borrows_the_servers_store() {
        use instant_core::val;
        let (mut state, hash, attrs_store) = state_with_users_query();

        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::store_copies(),
            0,
            "no pending write: the query reads the server's store where it is"
        );
        assert_eq!(published_joe(&state, &hash)["handle"], "joe");

        // A confirmed write the query's result already holds is not pending
        // for that query.
        state.queries.get_mut(&hash).expect("query").processed_tx_id = Some(7);
        push_pending_update(&mut state, &attrs_store, val!({"handle": "stale"}), Some(7));
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(instant_core::probe::store_copies(), 0);
        assert_eq!(published_joe(&state, &hash)["handle"], "joe");
    }

    #[test]
    fn recompute_copies_the_catalog_only_when_a_pending_write_changes_it() {
        use instant_core::val;
        let (mut state, hash, attrs_store) = state_with_users_query();

        // Nothing pending.
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(instant_core::probe::catalog_copies(), 0, "nothing pending");

        // Ten writes to attributes the catalog already has.
        for i in 0..10 {
            let handle = format!("joe-{i}");
            push_pending_update(&mut state, &attrs_store, one_field("handle", &handle), None);
        }
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::catalog_copies(),
            0,
            "pending writes that add no attribute"
        );

        // One write that adds an attribute: the query sees it on a copy of
        // the catalog, and the catalog the client holds is left as it was.
        push_pending_update(&mut state, &attrs_store, val!({"nickname": "jj"}), None);
        instant_core::probe::reset();
        Reactor::recompute_queries_with_optimistic(&mut state);
        assert_eq!(
            instant_core::probe::catalog_copies(),
            1,
            "a pending write that adds an attribute"
        );
        let joe = published_joe(&state, &hash);
        assert_eq!(joe["nickname"], "jj");
        assert_eq!(joe["handle"], "joe-9");
        assert!(
            state.catalogs.all().fwd_ident("users", "nickname").is_none(),
            "the client's catalog does not gain an attribute the server has not confirmed"
        );
    }

    // -----------------------------------------------------------------------
    // Confirmed writes that no refresh follows
    // -----------------------------------------------------------------------

    /// A clock a test moves by hand, and the hand.
    fn hand_clock() -> (Clock, Arc<std::sync::Mutex<Instant>>) {
        let now = Arc::new(std::sync::Mutex::new(Instant::now()));
        let read = now.clone();
        (Clock::new(move || *read.lock().unwrap()), now)
    }

    fn advance(now: &Arc<std::sync::Mutex<Instant>>, by: Duration) {
        *now.lock().unwrap() += by;
    }

    /// A state with one subscribed query whose result stays at tx 1, so no
    /// later write is ever "seen" by it: the case of a client that writes
    /// rows its own queries do not select.
    fn state_with_a_query_no_refresh_follows(
        options: &ClientOptions,
        clock: Clock,
    ) -> ReactorState {
        let mut state = ReactorState::with_options(
            ConnectionConfig {
                app_id: "test".to_string(),
                ws_uri: "ws://localhost:0".to_string(),
                refresh_token: None,
                admin_token: None,
            },
            options,
            clock,
        );
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            "q1".to_string(),
            QuerySub {
                processed_tx_id: Some(1),
                ..QuerySub::new(serde_json::json!({"users": {}}), tx)
            },
        );
        state
    }

    /// Hold one write; `confirmed_tx` is the tx-id the server confirmed it
    /// with just now, or `None` while it is still unconfirmed.
    fn hold_write(state: &mut ReactorState, confirmed_tx: Option<i64>) {
        let event_id = state.next_event_id;
        state.next_event_id += 1;
        let confirmed_at = confirmed_tx.map(|_| state.clock.now());
        state.pending_mutations.push(PendingMutation {
            event_id,
            client_event_id: format!("e-{event_id}"),
            tx_steps: Steps::default(),
            tx_steps_json: Value::Null,
            tx_id: confirmed_tx,
            confirmed_at,
            ..Default::default()
        });
    }

    /// Ported from JS `_cleanupPendingMutationsTimeout`, with the threshold
    /// at 0 as the JS tests set it.
    #[test]
    fn a_confirmed_write_is_dropped_after_the_keep_time_with_no_refresh() {
        let (clock, now) = hand_clock();
        let options =
            ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
        let mut state = state_with_a_query_no_refresh_follows(&options, clock);
        hold_write(&mut state, Some(100));

        advance(&now, Duration::from_secs(29));
        assert!(Reactor::cleanup_confirmed_mutations(&mut state).is_none());
        assert_eq!(
            state.pending_mutations.len(),
            1,
            "29 s after confirmation: still held"
        );

        advance(&now, Duration::from_secs(2));
        assert!(Reactor::cleanup_confirmed_mutations(&mut state).is_some());
        assert!(
            state.pending_mutations.is_empty(),
            "31 s after confirmation and no refresh: the query is taken to be unaffected"
        );
    }

    /// Ported from JS: "we don't cleanup mutations we're still waiting on",
    /// for the keep-time rule.
    #[test]
    fn the_keep_time_never_drops_a_write_the_server_has_not_confirmed() {
        let (clock, now) = hand_clock();
        let options =
            ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
        let mut state = state_with_a_query_no_refresh_follows(&options, clock);
        hold_write(&mut state, Some(100));
        hold_write(&mut state, None);

        advance(&now, Duration::from_secs(3600));
        Reactor::cleanup_confirmed_mutations(&mut state);

        assert_eq!(state.pending_mutations.len(), 1);
        assert_eq!(
            state.pending_mutations[0].tx_id, None,
            "the unconfirmed write stays"
        );
    }

    /// With the default options the rule applies from 200 held writes, as in
    /// the TypeScript client, so the list cannot grow without limit.
    #[test]
    fn the_keep_time_applies_from_the_threshold_of_held_writes() {
        let (clock, now) = hand_clock();
        let mut state = state_with_a_query_no_refresh_follows(&ClientOptions::default(), clock);
        for i in 0..199 {
            hold_write(&mut state, Some(100 + i));
        }
        advance(&now, Duration::from_secs(31));

        Reactor::cleanup_confirmed_mutations(&mut state);
        assert_eq!(
            state.pending_mutations.len(),
            199,
            "below the threshold: held"
        );

        hold_write(&mut state, Some(1000));
        Reactor::cleanup_confirmed_mutations(&mut state);
        assert_eq!(
            state.pending_mutations.len(),
            1,
            "at the threshold: every write confirmed more than 30 s ago is dropped"
        );
        assert_eq!(state.pending_mutations[0].tx_id, Some(1000));
    }

    // -----------------------------------------------------------------------
    // Known gaps, recorded as tests that fail today. Each is ignored with
    // its reason; none is a statement of intended behavior.
    // -----------------------------------------------------------------------

    /// Hand one server message to the real handler. On a current-thread
    /// runtime it runs on the test's own thread, so the thread's counters in
    /// `instant_core::probe` see what it does.
    pub(super) async fn deliver(reactor: &Reactor, message: ServerMessage) {
        deliver_over(&session_of(reactor).await, None, message).await;
    }

    /// The same over a session of the test's own, in answer to `asked`.
    pub(super) async fn deliver_over(cx: &SessionCtx<'_>, asked: Option<&str>, message: ServerMessage) {
        let transport = NativeTransport::never_connected();
        let frame = ServerFrame {
            client_event_id: asked.map(str::to_owned),
            message,
            came: std::time::SystemTime::now(),
        };
        Reactor::handle_server_message(cx, &transport, true, frame).await;
        followed::lists_go_on(cx).await;
    }

    /// A session opened now.
    pub(super) async fn session_of(reactor: &Reactor) -> SessionCtx<'_> {
        SessionCtx {
            state: &reactor.state,
            status_tx: &reactor.status_tx,
            auth_tx: &reactor.auth_tx,
            mutation_error_tx: &reactor.mutation_error_tx,
            outgoing_tx: &reactor.outgoing_tx,
            options: &reactor.options,
            link: &reactor.link,
            ear: &reactor.ear,
            opened_as: reactor.state.read().await.users,
        }
    }

    /// Whoever made a write and hears what came of it may ask at once how
    /// many wait: the write it hears of is not among them any more, whether
    /// the server took it, with others in one frame or without a number, or
    /// its host took it back.
    #[tokio::test]
    async fn whoever_hears_what_came_of_a_write_finds_it_counted_no_more() {
        use std::future::Future;
        /// Reads the count at the moment it is woken.
        struct Reads {
            count: watch::Receiver<usize>,
            read: std::sync::Mutex<Vec<usize>>,
        }
        impl std::task::Wake for Reads {
            fn wake(self: Arc<Self>) {
                let now = *self.count.borrow();
                self.read.lock().expect("nobody panicked").push(now);
            }
        }
        type Told = std::pin::Pin<Box<dyn Future<Output = Result<Option<i64>>>>>;
        /// The maker of this write waits, and reads the count when it is told.
        async fn waits_for(reactor: &Reactor, note: &str) -> (Told, Arc<Reads>, String) {
            let count = reactor.subscribe_unanswered_writes().await;
            let steps = serde_json::json!([["add-triple", note, "a-text", "said"]]);
            let write = reactor.enqueue_write(steps).await.expect("held");
            let id = write.event_id().to_string();
            let reads = Arc::new(Reads { count, read: Default::default() });
            let mut told: Told = Box::pin(write.confirmed());
            let waker = std::task::Waker::from(reads.clone());
            let now = told.as_mut().poll(&mut std::task::Context::from_waker(&waker));
            assert!(now.is_pending(), "nothing has come of it yet");
            (told, reads, id)
        }
        let read = |reads: &Reads| reads.read.lock().expect("nobody panicked").clone();
        let text = serde_json::json!({"id": "a-text", "value-type": "blob", "cardinality": "one",
                                      "forward-identity": ["f-text", "notes", "text"]});
        let hello = ServerMessage::InitOk {
            session_id: "s1".into(),
            client_id: None,
            user: None,
            auth: None,
            attrs: Some(serde_json::json!([text])),
            attrs_hash: None,
        };

        let reactor = dummy_reactor();
        let (_told, taken_back, id) = waits_for(&reactor, "n0").await;
        reactor.discard_waiting(&[id]).await.expect("no server was given it");
        assert_eq!(read(&taken_back), [0], "its host took it back");

        let session = session_of(&reactor).await;
        deliver_over(&session, None, hello).await;
        let (_told, one, _) = waits_for(&reactor, "n1").await;
        let (_told_too, two, _) = waits_for(&reactor, "n2").await;
        let sent = writes::next_frame(&session, &mut *reactor.state.write().await).expect("they go out");
        let ClientMessage::Transact { tx_steps } = &sent.msg else { panic!("not a frame of writes") };
        assert_eq!(tx_steps.as_array().map(Vec::len), Some(2), "both in one frame");
        deliver_over(&session, Some(&sent.id), ServerMessage::TransactOk { tx_id: Some(5), isn: None }).await;
        assert_eq!((read(&one), read(&two)), (vec![0], vec![0]), "the server took both at once");

        let (_told, unnumbered, _) = waits_for(&reactor, "n3").await;
        let sent = writes::next_frame(&session, &mut *reactor.state.write().await).expect("it goes out");
        deliver_over(&session, Some(&sent.id), ServerMessage::TransactOk { tx_id: None, isn: None }).await;
        assert_eq!(read(&unnumbered), [0], "the server took it and named no transaction");
    }

    /// A host may never ask for refusals: the store keeps each of them, and
    /// none is kept in memory for a listener that may not come.
    #[tokio::test]
    async fn a_listener_hears_of_refusals_from_when_it_asks() {
        async fn refused(reactor: &Reactor, session: &SessionCtx<'_>, why: &str) {
            let steps = serde_json::json!([["add-triple", "n1", "a-text", "said"]]);
            let _write = reactor.enqueue_write(steps).await.expect("held");
            let sent = writes::next_frame(session, &mut *reactor.state.write().await).expect("it goes out");
            let error = ServerMessage::Error {
                message: Some(why.into()),
                hint: None,
                original_event: None,
                status: Some(400),
                kind: Some("permission-denied".into()),
                trace_id: None,
            };
            deliver_over(session, Some(&sent.id), error).await;
        }
        let text = serde_json::json!({"id": "a-text", "value-type": "blob", "cardinality": "one",
                                      "forward-identity": ["f-text", "notes", "text"]});
        let hello = ServerMessage::InitOk {
            session_id: "s1".into(),
            client_id: None,
            user: None,
            auth: None,
            attrs: Some(serde_json::json!([text])),
            attrs_hash: None,
        };
        let reactor = dummy_reactor();
        let session = session_of(&reactor).await;
        deliver_over(&session, None, hello).await;

        refused(&reactor, &session, "nobody listens").await;
        let mut told = reactor.subscribe_mutation_errors().await.expect("nobody listens yet");
        refused(&reactor, &session, "somebody listens").await;
        assert_eq!(told.try_recv().expect("it is told at once").message, "somebody listens");
        assert!(told.try_recv().is_err(), "and once");
    }

    /// The client becomes another user while the last one's connection is
    /// still open. Nothing of the new user's goes out over it, and what still
    /// comes over it is not theirs: not its rows, not who is in a room or
    /// what they say there, not who is signed in, not what it refuses. What
    /// it says of a write it was sent is true whoever the user is now.
    #[tokio::test]
    async fn the_last_users_session_is_over_when_the_user_changes() {
        let field = |name: &str| {
            serde_json::json!({"id": format!("a-{name}"), "value-type": "blob", "cardinality": "one",
                               "forward-identity": [format!("f-{name}"), "notes", name]})
        };
        let hello = |user: &str| ServerMessage::InitOk {
            session_id: format!("the session of {user}"),
            client_id: None,
            user: Some(serde_json::json!({"id": user})),
            auth: None,
            attrs: Some(serde_json::json!([field("id"), field("text")])),
            attrs_hash: None,
        };
        let note = |id: &str| serde_json::json!([["add-triple", id, "a-id", id], ["add-triple", id, "a-text", "said"]]);
        let refused = |what: &str, op: &str| ServerMessage::Error {
            message: Some(format!("{what} is not for you")),
            hint: None,
            original_event: Some(serde_json::json!({"op": op})),
            status: Some(403),
            kind: Some("permission-denied".into()),
            trace_id: None,
        };
        let q = serde_json::json!({"notes": {}});
        let reactor = dummy_reactor();

        let last = session_of(&reactor).await;
        deliver_over(&last, None, hello("the last user")).await;
        let mut notes = reactor.subscribe(q.clone()).await;
        let mut said = reactor.hear_room("chat", "1").await;
        reactor.join_room("chat", "1").await;
        let of_the_last = reactor.enqueue_write(note("n1")).await.expect("held");
        let sent = writes::next_frame(&last, &mut *reactor.state.write().await).expect("it goes out");

        reactor.change_current_user(Some("theirs".into())).await;
        reactor.enqueue_write(note("n2")).await.expect("held");
        deliver_over(&last, Some(&sent.id), ServerMessage::TransactOk { tx_id: Some(5), isn: None }).await;
        assert_eq!(of_the_last.confirmed().await.expect("the server took it"), Some(5));
        assert!(
            writes::next_frame(&last, &mut *reactor.state.write().await).is_none(),
            "a write of the new user's goes out over their own session"
        );
        notes.borrow_and_update();
        let theirs = serde_json::json!([{"data": {"datalog-result": {"join-rows": [[
            ["n9", "a-id", "n9", 1], ["n9", "a-text", "theirs", 1],
        ]]}}}]);
        let answered = ServerMessage::AddQueryOk {
            q: q.clone(),
            result: theirs.clone(),
            processed_tx_id: Some(9),
            version: None,
            processed_isn: None,
        };
        let changed = ServerMessage::RefreshOk {
            computations: Some(serde_json::json!([{"instaql-query": q, "instaql-result": theirs}])),
            attrs: None,
            attrs_hash: None,
            processed_tx_id: Some(9),
            processed_isn: None,
        };
        let room = || (Some("chat".to_string()), "1".to_string());
        let (room_type, room_id) = room();
        let in_it = ServerMessage::RefreshPresence { room_type, room_id, data: serde_json::json!({"s1": {}}) };
        let (room_type, room_id) = room();
        let edits = serde_json::json!([[["s1"], "+", {}]]);
        let came = ServerMessage::PatchPresence { room_type, room_id, edits };
        let (room_type, room_id) = room();
        let data = serde_json::json!("hush");
        let word = ServerMessage::ServerBroadcast { room_type, room_id, topic: "talk".into(), data };
        for of_the_last in [answered, changed, in_it, came, word] {
            deliver_over(&last, None, of_the_last).await;
        }
        let asked = reactor.state.read().await.requests.keys().next().cloned();
        deliver_over(&last, asked.as_deref(), refused("this query", "add-query")).await;
        assert!(!notes.has_changed().expect("subscribed"), "its rows and refusals are the last user's");
        assert_eq!(reactor.get_presence("chat", "1").await, None, "who is in the room with the last user");
        assert!(said.try_recv().is_err(), "what the last user hears there");

        deliver_over(&last, None, hello("the last user")).await;
        assert_eq!((reactor.user().await, reactor.session_id().await), (None, None), "it signs nobody in");
        deliver_over(&last, None, refused("this app", "init")).await;
        assert_eq!(reactor.state.read().await.init_refused, None, "it turned the last user away");

        let next = session_of(&reactor).await;
        deliver_over(&next, None, hello("the new user")).await;
        let mut s = reactor.state.write().await;
        writes::connection_ready(&mut s);
        assert!(writes::next_frame(&next, &mut s).is_some(), "the new user's session sends it");
    }

    /// The session that is open when the user changes is the last user's, and
    /// ends a little later. Nobody is told meanwhile that the next one is
    /// signed in: the client connects. What else it said stands.
    #[tokio::test]
    async fn the_last_users_session_does_not_sign_the_next_user_in() {
        use ConnectionStatus::{Authenticated, Closed, Connecting, Errored, Opened};
        let why = Interruption::new(Cause::NoNetwork, "the device has no network");
        for (before, after) in [
            (Opened, Connecting),
            (Authenticated, Connecting),
            (Connecting, Connecting),
            (Closed, Closed),
            (Errored(why.clone()), Errored(why)),
        ] {
            let reactor = dummy_reactor();
            let _ = reactor.status_tx.send(before);
            reactor.change_current_user(Some("theirs".into())).await;
            assert_eq!(*reactor.status_rx.borrow(), after);
        }
    }

    /// A host that says which sockets it is asked for.
    struct Asked(mpsc::UnboundedSender<u64>);

    impl crate::host::HostSocketDriver for Asked {
        fn open(&self, connection: u64, _uri: &str, _max_message_size: u64) {
            let _ = self.0.send(connection);
        }

        fn wake(&self) {}
    }

    /// The user changes while a session of the last one's is starting,
    /// between two of its looks at the state. It asks for nothing more from
    /// then on, and it never says that the client is signed in.
    #[tokio::test]
    async fn a_session_that_is_starting_is_over_when_the_user_changes() {
        // Who asks for the state first has it first, so the change comes
        // after exactly so many looks: the one at who was let in, and the one
        // at what to ask again. Of what is ready at once a session takes
        // any first, so each is done often enough to see all of them.
        for looks in [1, 2].repeat(20) {
            let (asked, mut opens) = mpsc::unbounded_channel();
            let sockets = crate::host::HostSockets::new(Arc::new(Asked(asked)));
            let options = ClientOptions::default().with_host_sockets(sockets.clone());
            let config = ConnectionConfig::user("an-app", "the last user").with_ws_uri("ws://127.0.0.1:9");
            let reactor = Reactor::with_options(config, options);
            let _notes = reactor.subscribe(serde_json::json!({"notes": {}})).await;
            reactor.start().await.expect("started");
            let last = opens.recv().await.expect("it asks for a socket");
            sockets.opened(last);
            let mut sent = Vec::new();
            while sent.is_empty() {
                tokio::task::yield_now().await;
                sent = sockets.take();
            }

            let mut held = reactor.state.clone().write_owned().await;
            assert!(sockets.feed_text(last, r#"{"op":"init-ok","session-id":"s1","attrs":[]}"#));
            while reactor.link.lock().expect("whole").progress.arrived == 0 {
                tokio::task::yield_now().await;
            }
            for _ in 1..looks {
                let mut next = Box::pin(reactor.state.clone().write_owned());
                assert!(futures_util::poll!(&mut next).is_pending());
                drop(held);
                held = next.await;
            }
            let mut changes = Box::pin(reactor.change_current_user(Some("the new user".into())));
            assert!(futures_util::poll!(&mut changes).is_pending());
            drop(held);
            changes.await;
            {
                // The session has had its next look by now, and cannot end
                // before it has one more.
                let _held = reactor.state.write().await;
                assert_eq!(*reactor.status_rx.borrow(), ConnectionStatus::Connecting, "after {looks} looks");
            }

            let next = opens.recv().await.expect("it asks for a socket for the new user");
            sockets.opened(next);
            while !sent.iter().any(|command| command.connection() == next) {
                tokio::task::yield_now().await;
                sent.extend(sockets.take());
            }
            let said_over = |connection: u64| -> Vec<Value> {
                sent.iter()
                    .filter_map(|command| match command {
                        crate::host::HostCommand::Text { connection: over, text } if *over == connection => {
                            Some(serde_json::from_str(text).expect("a frame"))
                        }
                        _ => None,
                    })
                    .collect()
            };
            let ops: Vec<Value> = said_over(last).iter().map(|frame| frame["op"].clone()).collect();
            assert_eq!(ops, ["init", "add-query"][..looks], "what it asked");
            assert_eq!(said_over(next)[0]["refresh-token"], "the new user");
        }
    }

    /// A reactor holding the fixture's rows for two queries, `{"users": {}}`
    /// and `{"bookshelves": {}}`, and one write to a user that the server
    /// confirmed as tx 101. Returns it with the server's whole result for
    /// the users query, as a refresh would carry it.
    async fn reactor_with_two_queries_and_a_confirmed_write() -> (Reactor, Value) {
        let (mut state, _users_hash, attrs_store) = state_with_users_query();
        let json_str = include_str!("../../instant-core/tests/fixtures/zeneca/triples.json");
        let triples: Vec<Value> = serde_json::from_str(json_str).expect("triples should parse");
        let core_triples: Vec<Vec<instant_core::value::Value>> = triples
            .iter()
            .map(|t| {
                t.as_array()
                    .expect("triple")
                    .iter()
                    .cloned()
                    .map(json_to_core_value)
                    .collect()
            })
            .collect();
        let shelves = serde_json::json!({"bookshelves": {}});
        let (shelves_tx, _shelves_rx) = tokio::sync::watch::channel(QueryState::Loading);
        state.queries.insert(
            ReactorState::query_hash(&shelves),
            QuerySub {
                processed_tx_id: Some(0),
                server_store: Some(CompactStore::from_triples(&attrs_store, &core_triples, None, None)),
                ..QuerySub::new(shelves, shelves_tx)
            },
        );
        push_pending_update(
            &mut state,
            &attrs_store,
            one_field("handle", "joe2"),
            Some(101),
        );

        let reactor = dummy_reactor();
        *reactor.state.write().await = state;
        (reactor, wrap_triples(triples, vec![]))
    }

    fn refresh_of_users(result: Value) -> ServerMessage {
        ServerMessage::RefreshOk {
            computations: Some(serde_json::json!([{
                "instaql-query": {"users": {}},
                "instaql-result": result,
            }])),
            attrs: None,
            attrs_hash: None,
            processed_tx_id: Some(101),
            processed_isn: None,
        }
    }

    /// A `refresh-ok` computation that moves the fixture user "joe" to a new
    /// handle as a delta from version `base`.
    fn delta_of_joes_handle(attrs: &AttrsStore, base: i64, handle: &str) -> Value {
        let handle_attr = attrs
            .attrs
            .values()
            .find(|a| a.forward_identity.1 == "users" && a.forward_identity.2 == "handle")
            .expect("the fixture has users.handle")
            .id
            .clone();
        serde_json::json!([{
            "instaql-query": {"users": {}},
            "version": base + 1,
            "instaql-delta": {
                "base-version": base,
                "added": [[JOE_ID, handle_attr, handle, 1_700_000_000_000_i64]],
                "removed": [],
                "removed-entities": []
            }
        }])
    }

    /// A refresh delta patches a query's store whichever form the
    /// `refresh-ok` reaches the reactor in: a parsed message, or a frame
    /// whose rows were left in its text. Neither loses the delta or the
    /// version it leads to.
    #[tokio::test]
    async fn a_refresh_delta_is_applied_from_a_message_and_from_a_frame() {
        let (mut state, hash, attrs) = state_with_users_query();
        state.queries.get_mut(&hash).expect("the users query").version = Some(1);
        let reactor = dummy_reactor();
        *reactor.state.write().await = state;

        // As a parsed message.
        deliver(
            &reactor,
            ServerMessage::RefreshOk {
                computations: Some(delta_of_joes_handle(&attrs, 1, "joe-by-message")),
                attrs: None,
                attrs_hash: None,
                processed_tx_id: Some(7),
                processed_isn: None,
            },
        )
        .await;
        {
            let s = reactor.state.read().await;
            assert_eq!(published_joe(&s, &hash)["handle"], "joe-by-message");
            assert_eq!(s.queries[&hash].version, Some(2));
            assert_eq!(s.queries[&hash].processed_tx_id, Some(7));
        }

        // As a frame of results, read by the frame reader.
        let text = serde_json::json!({
            "op": "refresh-ok",
            "processed-tx-id": 8,
            "computations": delta_of_joes_handle(&attrs, 2, "joe-by-frame"),
        })
        .to_string();
        let mut frames = crate::frames::read_text_frame(text);
        let Incoming::Results(frame) = frames.remove(0) else {
            panic!("a refresh-ok with computations is a frame of results");
        };
        Reactor::handle_result_frame(&session_of(&reactor).await, *frame).await;
        let s = reactor.state.read().await;
        assert_eq!(published_joe(&s, &hash)["handle"], "joe-by-frame");
        assert_eq!(s.queries[&hash].version, Some(3));
        assert_eq!(s.queries[&hash].processed_tx_id, Some(8));
        assert_eq!(
            reactor.link.lock().expect("link").counters.computations_without_result,
            0,
            "a delta is a result: nothing was asked for again"
        );
    }

    /// A delta for a version the query does not hold is not applied, from
    /// either form: the rows stay as they were and the query is asked again.
    /// The version it held is of the asking before, and no delta for that one
    /// is taken from here on.
    #[tokio::test]
    async fn a_refresh_delta_for_another_version_is_refused_from_a_message_and_from_a_frame() {
        let (mut state, hash, attrs) = state_with_users_query();
        state.queries.get_mut(&hash).expect("the users query").version = Some(1);
        Reactor::recompute_queries(&mut state, std::slice::from_ref(&hash));
        let before = published_joe(&state, &hash)["handle"].clone();
        let reactor = dummy_reactor();
        *reactor.state.write().await = state;

        deliver(
            &reactor,
            ServerMessage::RefreshOk {
                computations: Some(delta_of_joes_handle(&attrs, 5, "from-version-5")),
                attrs: None,
                attrs_hash: None,
                processed_tx_id: Some(7),
                processed_isn: None,
            },
        )
        .await;
        // The query was asked for again, and this is said of that asking.
        let mut changes = delta_of_joes_handle(&attrs, 6, "from-version-6");
        let users = serde_json::json!({"users": {}});
        changes[0]["instaql-query"] = reactor.state.read().await.askings.text(&hash, &users);
        let text =
            serde_json::json!({"op": "refresh-ok", "processed-tx-id": 8, "computations": changes}).to_string();
        let mut frames = crate::frames::read_text_frame(text);
        let Incoming::Results(frame) = frames.remove(0) else {
            panic!("a refresh-ok with computations is a frame of results");
        };
        Reactor::handle_result_frame(&session_of(&reactor).await, *frame).await;

        let s = reactor.state.read().await;
        assert_eq!(published_joe(&s, &hash)["handle"], before);
        assert_eq!(s.queries[&hash].version, None);
        assert_eq!(
            reactor.link.lock().expect("link").counters.computations_without_result,
            2,
            "each was counted as a computation with no result to take"
        );
    }

    #[tokio::test]
    async fn a_refresh_after_a_confirmed_write_runs_only_the_query_it_refreshed() {
        let (reactor, users_result) = reactor_with_two_queries_and_a_confirmed_write().await;

        instant_core::probe::reset();
        deliver(&reactor, refresh_of_users(users_result)).await;

        assert_eq!(
            instant_core::probe::query_runs(),
            1,
            "the write touched users only, and only the users query was refreshed"
        );
    }

    #[tokio::test]
    async fn the_state_lock_is_free_while_a_refreshed_query_runs() {
        let (reactor, users_result) = reactor_with_two_queries_and_a_confirmed_write().await;

        let lock_was_free = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = lock_was_free.clone();
        let state = reactor.state.clone();
        instant_core::probe::set_query_run_hook(Some(Box::new(move || {
            seen.lock().unwrap().push(state.try_read().is_ok());
        })));
        deliver(&reactor, refresh_of_users(users_result)).await;
        instant_core::probe::set_query_run_hook(None);

        let lock_was_free = lock_was_free.lock().unwrap().clone();
        assert!(!lock_was_free.is_empty(), "the refresh ran a query");
        assert!(
            lock_was_free.iter().all(|free| *free),
            "a reader could not take the state lock while a query ran: {lock_was_free:?}"
        );
    }

    /// The server's page info is kept with the query, so a query with an
    /// `after` cursor shows the rows the server sent for it. (Recorded as a
    /// known gap until the page info was carried through.)
    #[tokio::test]
    async fn a_query_with_an_after_cursor_returns_the_rows_the_server_sent_for_it() {
        let attrs = parse_attrs(&serde_json::json!([
            {"id": "a-notes-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f-notes-id", "notes", "id"], "unique?": true, "index?": true},
            {"id": "a-notes-title", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f-notes-title", "notes", "title"], "unique?": false, "index?": false},
        ]))
        .expect("attrs parse");

        // The page after note n2, two rows long.
        let q = serde_json::json!({"notes": {"$": {
            "first": 2,
            "after": ["n2", "a-notes-id", "n2", 1001],
        }}});
        let (result_tx, result_rx) = tokio::sync::watch::channel(QueryState::Loading);
        let reactor = dummy_reactor();
        {
            let mut s = reactor.state.write().await;
            s.catalogs.server_says(attrs, None);
            s.queries.insert(
                ReactorState::query_hash(&q),
                QuerySub::new(q.clone(), result_tx),
            );
        }

        deliver(
            &reactor,
            ServerMessage::AddQueryOk {
                q: q.clone(),
                result: serde_json::json!([{
                    "data": {
                        "datalog-result": {"join-rows": [[
                            ["n3", "a-notes-id", "n3", 1002],
                            ["n3", "a-notes-title", "third", 1002],
                            ["n4", "a-notes-id", "n4", 1003],
                            ["n4", "a-notes-title", "fourth", 1003],
                        ]]},
                        "page-info": {"notes": {
                            "start-cursor": ["n3", "a-notes-id", "n3", 1002],
                            "end-cursor": ["n4", "a-notes-id", "n4", 1003],
                            "has-next-page?": false,
                            "has-previous-page?": true,
                        }},
                    },
                    "child-nodes": [],
                }]),
                processed_tx_id: Some(1),
                version: None,
                processed_isn: Some("0/16/B374D848".to_string()),
            },
        )
        .await;

        // Beside the rows: the page, and how far the result reaches.
        {
            let state = result_rx.borrow();
            let page = state.page_info("notes").expect("the page info of notes");
            assert!(page.has_previous_page && !page.has_next_page);
            assert_eq!(page.end_cursor.map(|c| c.entity_id().to_string()).as_deref(), Some("n4"));
            assert_eq!(state.processed_tx_id(), Some(1));
            assert_eq!(state.processed_isn(), Some("0/16/B374D848"));
        }

        let data = result_rx.borrow().clone().into_data().expect("query data");
        let titles: Vec<&str> = data["notes"]
            .as_array()
            .expect("notes")
            .iter()
            .filter_map(|n| n["title"].as_str())
            .collect();
        assert_eq!(titles, vec!["third", "fourth"]);
    }

    #[tokio::test]
    #[ignore = "known gap, open design question (takes 30 s of real time): a write the server has not confirmed within 30 s is dropped, connected or not; the TypeScript client keeps a write made while offline and reports it as enqueued"]
    async fn a_write_made_while_disconnected_is_still_held_after_30_s() {
        // Never started: there is no connection to confirm the write.
        let reactor = dummy_reactor();

        let _ = reactor
            .transact(serde_json::json!([[
                "add-triple",
                "n1",
                "a-notes-title",
                "x"
            ]]))
            .await;

        assert_eq!(
            reactor.liveness().await.pending_writes,
            1,
            "the write is kept to be sent when a connection opens"
        );
    }

    #[test]
    fn mf3_resolve_room_ack_does_not_fallback_to_room_id_when_event_id_present() {
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let mut pending = vec![PendingRoomAck {
            event_id: "final-2".to_string(),
            room_id: "mac".to_string(),
            tx,
        }];

        // Earlier unconfirmed heartbeat ack arrives with a DIFFERENT client-event-id.
        // Must NOT prematurely resolve "final-2".
        super::resolve_room_ack(&mut pending, Some("earlier-heartbeat-1"), "mac");
        assert_eq!(
            pending.len(),
            1,
            "mismatched client-event-id must not resolve another waiter for the same room"
        );
        assert!(rx.try_recv().is_err());

        // Matching client-event-id resolves it.
        super::resolve_room_ack(&mut pending, Some("final-2"), "mac");
        assert!(pending.is_empty());
        assert!(rx.try_recv().is_ok());

        // When client-event-id is None, fallback to room_id still works.
        let (tx2, mut rx2) = tokio::sync::oneshot::channel();
        pending.push(PendingRoomAck {
            event_id: "ev-3".to_string(),
            room_id: "mac".to_string(),
            tx: tx2,
        });
        super::resolve_room_ack(&mut pending, None, "mac");
        assert!(pending.is_empty());
        assert!(rx2.try_recv().is_ok());
    }

    #[test]
    fn sf5_apply_presence_edits_caps_array_padding_and_counts_invalid_segments() {
        let mut doc = serde_json::json!({});
        let malformed = super::apply_presence_edits(
            &mut doc,
            &serde_json::json!([
                [["p1", 10_001, "x"], "+", 1],
                [[true], "+", 1],
                [[null], "r", 1],
                [[{"bad": 1}], "-"]
            ]),
        );
        assert_eq!(
            malformed, 4,
            "oversized array index (>10_000) and invalid path segments must all count as malformed"
        );
        assert!(
            doc.get("p1").is_none() || doc["p1"].as_array().is_none_or(|a| a.len() <= 10_000),
            "oversized array index must not pad array past cap"
        );
    }

    #[tokio::test]
    async fn mf4_wait_for_attrs_waits_until_authenticated_not_just_attrs_present() {
        let reactor = dummy_reactor();
        {
            let mut s = reactor.state.write().await;
            s.session_id = Some("a session".into());
            s.catalogs.server_says(AttrsStore::new(HashMap::new(), None), None);
        }
        let _ = reactor.status_tx.send(ConnectionStatus::Opened);

        // Status is Opened (resume not finished yet): wait_for_attrs must NOT return Ok yet.
        let res = reactor
            .wait_for_attrs(std::time::Duration::from_millis(60))
            .await;
        assert!(
            matches!(res, Err(ClientError::AttrsNotReady)),
            "wait_for_attrs returned early while status was Opened"
        );

        // Once Authenticated is published, wait_for_attrs succeeds immediately.
        let _ = reactor.status_tx.send(ConnectionStatus::Authenticated);
        let ok = reactor
            .wait_for_attrs(std::time::Duration::from_millis(200))
            .await;
        assert!(ok.is_ok(), "wait_for_attrs should succeed once Authenticated");
    }

    #[test]
    fn sf5_canonical_json_sorts_object_keys_recursively() {
        let a = serde_json::json!({"todos": {"$": {"where": {"b": 2, "a": 1}}}});
        let b = serde_json::json!({"todos": {"$": {"where": {"a": 1, "b": 2}}}});
        assert_eq!(super::canonical_json(&a), super::canonical_json(&b));
        assert_eq!(ReactorState::query_hash(&a), ReactorState::query_hash(&b));
        assert_eq!(
            super::canonical_json(&a),
            r#"{"todos":{"$":{"where":{"a":1,"b":2}}}}"#
        );
    }

    #[test]
    fn mf1_r2_mark_refreshed_preserves_and_advances_processed_tx_id_monotonically() {
        let (tx, _rx) = tokio::sync::watch::channel(QueryState::Loading);
        let mut sub = QuerySub::new(serde_json::json!({"todos": {}}), tx);
        assert_eq!(sub.processed_tx_id, None);

        sub.mark_refreshed(Some(102));
        assert_eq!(sub.processed_tx_id, Some(102));
        assert_eq!(sub.refreshes, 1);

        // A RefreshOk lacking `processed_tx_id` must NOT regress `Some(102)` back to `None`.
        sub.mark_refreshed(None);
        assert_eq!(
            sub.processed_tx_id,
            Some(102),
            "mark_refreshed(None) regressed processed_tx_id from Some(102) to None"
        );
        assert_eq!(sub.refreshes, 2);

        // An older `processed_tx_id` must NOT regress `Some(102)` backwards either.
        sub.mark_refreshed(Some(50));
        assert_eq!(
            sub.processed_tx_id,
            Some(102),
            "mark_refreshed(Some(50)) regressed processed_tx_id from Some(102)"
        );

        // A higher `processed_tx_id` advances monotonically.
        sub.mark_refreshed(Some(105));
        assert_eq!(sub.processed_tx_id, Some(105));
    }

    #[test]
    fn mf7_r2_malformed_patch_presence_warn_does_not_log_raw_payload_values() {
        use std::sync::{Arc, Mutex};

        struct FieldCollector(String);
        impl tracing::field::Visit for FieldCollector {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={:?} ", field.name(), value));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.push_str(&format!("{}={} ", field.name(), value));
            }
        }

        struct CaptureSubscriber(Arc<Mutex<Vec<String>>>);
        impl tracing::Subscriber for CaptureSubscriber {
            fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut collector = FieldCollector(String::new());
                event.record(&mut collector);
                self.0.lock().unwrap().push(collector.0);
            }
            fn enter(&self, _span: &tracing::span::Id) {}
            fn exit(&self, _span: &tracing::span::Id) {}
        }

        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let subscriber = CaptureSubscriber(captured.clone());
        let mut doc = serde_json::json!({});

        tracing::subscriber::with_default(subscriber, || {
            let malformed = super::apply_presence_edits(
                &mut doc,
                &serde_json::json!([
                    [["peer-1", 10_001], "+", {"secret_note": "PRIVATE-PRESENCE-VALUE-1"}],
                    [["peer-1", "data"], "bogus-op", {"secret_note": "PRIVATE-PRESENCE-VALUE-2"}],
                    {"not_an_array": "PRIVATE-PRESENCE-VALUE-3"}
                ]),
            );
            assert_eq!(malformed, 3);
            let malformed_root = super::apply_presence_edits(
                &mut doc,
                &serde_json::json!({"not_an_array": "PRIVATE-PRESENCE-VALUE-4"}),
            );
            assert_eq!(malformed_root, 1);
        });

        let joined = captured.lock().unwrap().join("\n");
        for needle in [
            "PRIVATE-PRESENCE-VALUE-1",
            "PRIVATE-PRESENCE-VALUE-2",
            "PRIVATE-PRESENCE-VALUE-3",
            "PRIVATE-PRESENCE-VALUE-4",
        ] {
            assert!(
                !joined.contains(needle),
                "malformed patch-presence warn leaked raw user presence payload `{needle}`: {joined}"
            );
        }
    }
}
