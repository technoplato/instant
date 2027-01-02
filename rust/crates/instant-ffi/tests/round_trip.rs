//! The store as a host sees it: every call a host makes, against the
//! in-process fake Instant server over a loopback socket, with the client's
//! store in a SQLite file.
//!
//! ```text
//!   this test (the host)            FfiStore                 fake server
//!   ────────────────────            ────────                 ───────────
//!   subscribe ────────────────────▶ add-query ─────────────▶
//!   queryChanged ◀───────────────── rows ◀────────────────── add-query-ok
//!   pullPatch(since) ─────────────▶ bytes: only what changed
//!   transact(id, bytes) ──────────▶ outbox on disk, then ──▶ transact
//!   mutationChanged(id) ◀────────── ◀─────────────────────── transact-ok / error
//! ```
//!
//! The tests read patches with the crate's own reader (`wire::decode_patch`)
//! into a mirror, as a host's reader does with its own row type.

// A build without its own socket runs two of these tests; the rest of the
// helpers are then unused, and are not faults.
#![cfg_attr(not(feature = "rust-socket"), allow(dead_code, unused_imports))]

#[path = "../../instant-client/tests/support/deflate_relay.rs"]
mod deflate_relay;
#[path = "../../instant-client/tests/support/fake_server.rs"]
#[allow(dead_code)]
mod fake_server;
#[path = "../../instant-client/tests/support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;

use deflate_relay::{Relay, Wire};
use fake_server::{Ctl, Mock, Opts};
use futures_util::{SinkExt, StreamExt};
use instant_client::{Failure, HostCommand, QueryFailure};
use instant_core::value::Value;
use instant_ffi::wire::{self, DecodedChange, DecodedPage, DecodedPatch, DecodedRow, WriteBuffer};
use instant_ffi::{
    FfiAnswer, FfiCarried, FfiCause, FfiConnectionEvent, FfiConnectionState, FfiDurability, FfiError, FfiFailure,
    FfiHeldFrame, FfiJoin, FfiJoined, FfiListChange, FfiListWord, FfiLogLevel, FfiLogLine, FfiMutationState,
    FfiOpenOptions, FfiPageInfo, FfiPageOrder, FfiPushOutcome, FfiQueryFailure, FfiRefusal, FfiRow, FfiRowChange,
    FfiRowChangeListener, FfiSaid, FfiSavedRow, FfiServerAnswer,
    FfiSignals, FfiSocketFailure, FfiSocketTotals, FfiStore, FfiTransportMode, FfiWriteAnswer,
};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

// ---------------------------------------------------------------------------
// The host's side
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Signal {
    Query(u64),
    Connection,
    Did(FfiConnectionEvent),
    Outbox(u64),
    Mutation(String, FfiMutationState),
    HostOpen(u64, String),
    HostWake,
    Said(FfiLogLine),
}

/// The signals a store sent, in order, and a way to wait for one.
#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Signal>>,
    more: Condvar,
    /// A host that owns the socket, when the test plays one.
    host: OnceLock<Arc<Host>>,
    /// What the host does inside the next `query_changed`, given its
    /// subscription.
    inside: Mutex<Option<Box<dyn FnOnce(u64) + Send>>>,
    /// The next `connection_event` finds the host at something else, until
    /// this says that it is done with it.
    is_busy: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl Recorder {
    fn note(&self, signal: Signal) {
        self.seen.lock().unwrap().push(signal);
        self.more.notify_all();
    }

    fn seen(&self) -> Vec<Signal> {
        self.seen.lock().unwrap().clone()
    }

    fn does_inside_the_next(&self, does: impl FnOnce(u64) + Send + 'static) {
        *self.inside.lock().unwrap() = Some(Box::new(does));
    }

    /// Wait until `ready` answers, 10 seconds at the most. It is asked
    /// after every signal, and every 20 ms for what no signal announces.
    fn until<T>(&self, what: &str, mut ready: impl FnMut(&[Signal]) -> Option<T>) -> T {
        // What comes is asked here, not how soon: on a busy machine the store
        // and the server wait for a processor too.
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut seen = self.seen.lock().unwrap();
        loop {
            if let Some(found) = ready(&seen) {
                return found;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                panic!("never within 60 s: {what}; the signals were {:?}", &*seen);
            };
            seen = self
                .more
                .wait_timeout(seen, left.min(Duration::from_millis(20)))
                .unwrap()
                .0;
        }
    }

    fn until_true(&self, what: &str, mut check: impl FnMut() -> bool) {
        self.until(what, |_| check().then_some(()));
    }
}

impl FfiSignals for Recorder {
    fn query_changed(&self, subscription: u64) {
        let does = self.inside.lock().unwrap().take();
        if let Some(does) = does {
            does(subscription);
        }
        self.note(Signal::Query(subscription));
    }

    fn connection_changed(&self) {
        self.note(Signal::Connection);
    }

    fn connection_event(&self, event: FfiConnectionEvent) {
        let is_busy = self.is_busy.lock().unwrap().take();
        if let Some(until) = is_busy {
            let _ = until.recv();
        }
        self.note(Signal::Did(event));
    }

    fn outbox_changed(&self, unanswered: u64) {
        self.note(Signal::Outbox(unanswered));
    }

    fn mutation_changed(&self, mutation_id: String, state: FfiMutationState) {
        self.note(Signal::Mutation(mutation_id, state));
    }

    fn host_open(&self, connection: u64, uri: String, _max_message_size: u64) {
        self.note(Signal::HostOpen(connection, uri.clone()));
        if let Some(host) = self.host.get() {
            host.open(connection, uri);
        }
    }

    fn host_wake(&self) {
        self.note(Signal::HostWake);
        if let Some(host) = self.host.get() {
            host.wake.notify_one();
        }
    }

    fn said(&self, line: FfiLogLine) {
        self.note(Signal::Said(line));
    }
}

/// The lines of the client's log among these signals that `are`.
fn said<'a>(seen: &'a [Signal], are: impl Fn(&FfiLogLine) -> bool) -> Vec<&'a FfiLogLine> {
    let line = |signal: &'a Signal| match signal {
        Signal::Said(line) => Some(line),
        _ => None,
    };
    seen.iter().filter_map(line).filter(|line| are(line)).collect()
}

/// A host that owns the socket: what Swift does with URLSessionWebSocketTask,
/// done here with a tokio-tungstenite client. It opens a socket when asked,
/// feeds each frame it receives into the store, and sends what the store
/// hands it, in order, from one task.
struct Host {
    runtime: tokio::runtime::Handle,
    store: OnceLock<Weak<FfiStore>>,
    wake: tokio::sync::Notify,
    sockets: Mutex<HashMap<u64, tokio::sync::mpsc::UnboundedSender<Message>>>,
    /// Set: every frame is held for the store and not lent to it, and
    /// these count the frames held and the frames let go.
    holds: OnceLock<Arc<Holds>>,
}

/// How many frames a host held for the store, and how many of them the
/// store has let go.
#[derive(Default)]
struct Holds {
    held: AtomicUsize,
    let_go: AtomicUsize,
}

impl Holds {
    fn counts(&self) -> (usize, usize) {
        (
            self.held.load(Ordering::SeqCst),
            self.let_go.load(Ordering::SeqCst),
        )
    }

    /// Hand `bytes` to the store as a frame the host holds: the store reads
    /// them where they are, and says when it reads them no longer.
    fn feed(self: &Arc<Self>, store: &FfiStore, connection: u64, bytes: &[u8]) -> bool {
        self.held.fetch_add(1, Ordering::SeqCst);
        let frame = Arc::new(HeldFrame {
            bytes: bytes.to_vec(),
            holds: self.clone(),
        });
        let (address, length) = (frame.bytes.as_ptr() as u64, frame.bytes.len() as u64);
        store.host_feed_held(connection, address, length, frame)
    }
}

/// A frame's bytes in the host's own memory. Dropped when the store lets
/// go of it, and never before.
struct HeldFrame {
    bytes: Vec<u8>,
    holds: Arc<Holds>,
}

impl FfiHeldFrame for HeldFrame {}

impl Drop for HeldFrame {
    fn drop(&mut self) {
        // The bytes are wiped first: a reader that still had them would
        // read nonsense and fail its test.
        self.bytes.fill(0xff);
        self.holds.let_go.fetch_add(1, Ordering::SeqCst);
    }
}

fn broke(cause: FfiCause, error: impl std::fmt::Display) -> FfiSocketFailure {
    FfiSocketFailure { cause, detail: error.to_string() }
}

impl Host {
    fn new(runtime: &tokio::runtime::Runtime) -> Arc<Host> {
        Arc::new(Host {
            runtime: runtime.handle().clone(),
            store: OnceLock::new(),
            wake: tokio::sync::Notify::new(),
            sockets: Mutex::new(HashMap::new()),
            holds: OnceLock::new(),
        })
    }

    fn store(&self) -> Option<Arc<FfiStore>> {
        self.store.get().and_then(Weak::upgrade)
    }

    fn open(self: &Arc<Self>, connection: u64, uri: String) {
        let host = self.clone();
        self.runtime.spawn(async move {
            let Some(store) = host.store() else { return };
            let socket = match tokio_tungstenite::connect_async(uri.as_str()).await {
                Ok((socket, _)) => socket,
                Err(e) => return store.host_closed(connection, Some(broke(FfiCause::Server, e))),
            };
            let (mut write, mut read) = socket.split();
            let (outgoing, mut to_send) = tokio::sync::mpsc::unbounded_channel();
            host.sockets.lock().unwrap().insert(connection, outgoing);
            store.host_opened(connection);
            loop {
                tokio::select! {
                    frame = read.next() => match frame {
                        Some(Ok(Message::Text(text))) => match host.holds.get() {
                            Some(holds) => {
                                holds.feed(&store, connection, text.as_str().as_bytes());
                            }
                            None => {
                                store.host_feed_frame(connection, text.as_str().as_bytes());
                            }
                        },
                        Some(Ok(Message::Pong(_))) => store.host_alive(connection),
                        Some(Ok(Message::Close(_))) | None => {
                            store.host_closed(connection, None);
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            store.host_closed(connection, Some(broke(FfiCause::Link, e)));
                            break;
                        }
                    },
                    message = to_send.recv() => match message {
                        // The client asked for the close: nothing to report.
                        Some(Message::Close(_)) | None => {
                            let _ = write.close().await;
                            break;
                        }
                        Some(message) => {
                            if let Err(e) = write.send(message).await {
                                store.host_closed(connection, Some(broke(FfiCause::Link, e)));
                                break;
                            }
                        }
                    },
                }
            }
            host.sockets.lock().unwrap().remove(&connection);
        });
    }

    /// The one task that drains the store after each wake. Its buffer
    /// starts too small for any frame, so the "this much is needed" answer
    /// is taken on every run.
    fn pump(self: &Arc<Self>) {
        let host = self.clone();
        self.runtime.spawn(async move {
            let mut buffer = vec![0u8; 16];
            loop {
                host.wake.notified().await;
                let Some(store) = host.store() else { return };
                loop {
                    let written = store.host_drain(&mut buffer);
                    if written == 0 {
                        break;
                    }
                    if written < 0 {
                        buffer.resize(written.unsigned_abs() as usize, 0);
                        continue;
                    }
                    let commands = wire::decode_host_commands(&buffer[..written as usize])
                        .expect("host commands");
                    for command in commands {
                        let message = match &command {
                            HostCommand::Text { text, .. } => Message::text(text.clone()),
                            HostCommand::Ping { .. } => Message::Ping(Default::default()),
                            HostCommand::Close { .. } => Message::Close(None),
                        };
                        if let Some(socket) =
                            host.sockets.lock().unwrap().get(&command.connection())
                        {
                            let _ = socket.send(message);
                        }
                    }
                }
            }
        });
    }
}

/// What a host keeps of one subscription: its rows and the version they
/// are at, brought up to date by patches alone.
#[derive(Default)]
struct Mirror {
    epoch: u64,
    version: u64,
    rows: Vec<DecodedRow>,
    /// Where the server says the rows start and end.
    page: Option<FfiPageInfo>,
    failure: Option<QueryFailure>,
    patches: Vec<DecodedPatch>,
    buffer: Vec<u8>,
}

impl Mirror {
    /// Pull until the store has nothing newer, applying each patch.
    fn pull(&mut self, store: &FfiStore, subscription: u64) {
        loop {
            let written =
                store.pull_patch(subscription, self.epoch, self.version, &mut self.buffer);
            if written == 0 {
                return;
            }
            if written < 0 {
                self.buffer.resize(written.unsigned_abs() as usize, 0);
                continue;
            }
            let patch = wire::decode_patch(&self.buffer[..written as usize])
                .expect("a patch the reader takes");
            assert!(
                (patch.epoch, patch.version) != (self.epoch, self.version),
                "a pull brought the version the host already holds"
            );
            (self.epoch, self.version) = (patch.epoch, patch.version);
            self.failure = patch.failure.clone();
            match patch.collections.first() {
                Some(collection) => {
                    assert!(
                        collection.change.apply(&mut self.rows, collection.rows),
                        "a patch did not fit the rows it was made for: {patch:?}"
                    );
                    if let DecodedPage::Is(page) = &collection.page {
                        self.page = page.clone();
                    }
                }
                None => {
                    self.rows.clear();
                    self.page = None;
                }
            }
            self.patches.push(patch);
        }
    }

    fn titles(&self) -> Vec<(String, String)> {
        let mut titles: Vec<(String, String)> = self
            .rows
            .iter()
            .map(|row| (row.id.clone(), text_of(row, "title")))
            .collect();
        titles.sort();
        titles
    }
}

fn field<'a>(row: &'a DecodedRow, name: &str) -> Option<&'a Value> {
    row.fields
        .iter()
        .find(|(held, _)| held == name)
        .map(|(_, value)| value)
}

fn text_of(row: &DecodedRow, name: &str) -> String {
    match field(row, name) {
        Some(Value::String(text)) => text.clone(),
        other => format!("{other:?}"),
    }
}

fn pairs(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    rows.iter()
        .map(|(id, title)| (id.to_string(), title.to_string()))
        .collect()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("the test's runtime")
}

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-ffi-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn options(path: &Path, url: &str, transport: FfiTransportMode) -> FfiOpenOptions {
    FfiOpenOptions {
        app_id: "app".to_owned(),
        ws_uri: url.to_owned(),
        sqlite_path: path.to_str().unwrap().to_owned(),
        durability: FfiDurability::Normal,
        transport,
        refresh_delta: false,
        emit_whole_result: false,
        refresh_token: None,
        runtime_threads: 0,
        // Quick reconnects, so a test that cuts the socket does not wait.
        reconnect_base_ms: 20,
        reconnect_max_ms: 60,
        connect_timeout_ms: 0,
        socket_compression: true,
        local_answers: false,
        declared_attrs: None,
        retire_superseded_refusals: false,
        sqlite_vfs: None,
    }
}

fn open(options: FfiOpenOptions) -> (Arc<FfiStore>, Arc<Recorder>) {
    let signals = Arc::new(Recorder::default());
    let store = FfiStore::open(options, signals.clone()).expect("open the store");
    (store, signals)
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn wait_for_state(store: &FfiStore, signals: &Recorder, state: FfiConnectionState) {
    signals.until_true(&format!("the connection is {state:?}"), || {
        store.connection_health().state == state
    });
}

/// A second, read-only connection to the store's file, as a host's own
/// probe opens beside the client's.
fn read_only(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("a second connection")
}

fn outbox_on_disk(path: &Path) -> Vec<(String, String)> {
    let db = read_only(path);
    let mut rows = db
        .prepare("SELECT event_id, state FROM outbox WHERE state IS NOT NULL ORDER BY created_at_ms, event_id")
        .unwrap();
    let read = rows
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    read.map(Result::unwrap).collect()
}

fn transacts_seen(mock: &Mock) -> Vec<String> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| {
            frame["client-event-id"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The device's own copy of every entity
// ---------------------------------------------------------------------------

#[derive(Default)]
struct DeviceHeard(AtomicUsize);

impl instant_ffi::FfiDeviceListener for DeviceHeard {
    fn device_changed(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn device_titles(bytes: &[u8]) -> Vec<(String, String)> {
    let rows = wire::decode_device_rows(bytes).expect("device rows");
    let mut titles: Vec<(String, String)> = rows
        .entities
        .iter()
        .map(|(id, facts)| {
            let title = facts
                .iter()
                .find(|(name, _, _)| name == "todos/title")
                .and_then(|(_, value, _)| value.as_str().map(str::to_owned))
                .unwrap_or_default();
            (id.clone(), title)
        })
        .collect();
    titles.sort();
    titles
}

#[cfg(feature = "rust-socket")]
#[test]
fn what_the_device_holds_is_read_with_no_query_open_and_its_changes_are_named() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "done"}));
    let path = temp_store("device");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let heard = Arc::new(DeviceHeard::default());
    store.watch_device(heard.clone()).unwrap();
    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();

    // The query's rows reach the device's copy, and the listener hears it.
    let all = json!({"ns": "todos"}).to_string();
    signals.until_true("the device holds both rows", || {
        device_titles(&store.device_read(all.clone()).unwrap()) == pairs(&[("t1", "one"), ("t2", "two")])
    });
    signals.until_true("the listener hears the rows arrive", || heard.0.load(Ordering::SeqCst) > 0);
    let changed = store.device_changes(false).unwrap();
    assert!(!changed.all);
    let mut named = changed.ids.clone();
    named.sort();
    named.dedup();
    assert_eq!(named, ["t1", "t2"]);

    // With the query closed, the rows are still read: by a value, by ids.
    store.unsubscribe(subscription);
    let done = json!({"ns": "todos", "where": ["todos/status", "done"], "follow": []}).to_string();
    assert_eq!(device_titles(&store.device_read(done).unwrap()), pairs(&[("t2", "two")]));
    let by_ids = wire::decode_device_rows(&store.device_entities(vec!["t1".into(), "t9".into()], Vec::new()).unwrap()).unwrap();
    assert_eq!(by_ids.entities.len(), 1);
    assert_eq!((by_ids.gone, by_ids.left_out), (vec!["t9".to_owned()], vec![]));

    // For a question, a read by ids says what the question leaves out. One
    // that no scope was read for has its scopes read first.
    let question = instant_ffi::question_key(json!({"todos": {}}).to_string()).unwrap();
    let ask = || {
        let ids = vec!["t1".into(), "t9".into(), "t2".into()];
        let rows = store.device_entities(ids, vec![question.clone(), "never read for".into()]).unwrap();
        wire::decode_device_rows(&rows).unwrap().left_out
    };
    assert_eq!(ask(), [None, None]);
    store.device_read(json!({"ns": "todos", "asked": {"key": question}}).to_string()).unwrap();
    assert_eq!(ask(), [Some(vec![]), None]);

    // A host that uses some of the facts is handed those, of the same rows:
    // by a scope, and by ids, for a question or for none.
    let named = |rows: Vec<u8>| -> Vec<(String, Vec<String>)> {
        let rows = wire::decode_device_rows(&rows).unwrap();
        let mut named: Vec<(String, Vec<String>)> = rows
            .entities
            .into_iter()
            .map(|(id, facts)| (id, facts.into_iter().map(|(attr, _, _)| attr).collect()))
            .collect();
        named.sort();
        named
    };
    let titles = json!({"ns": "todos", "where": ["todos/status", "done"], "fields": ["todos/title"]}).to_string();
    assert_eq!(named(store.device_read(titles).unwrap()), [("t2".to_owned(), vec!["todos/title".to_owned()])]);
    let by_ids = |fields: Option<Vec<String>>, asked: Vec<String>| {
        store.device_entities_projected(vec!["t1".into(), "t9".into(), "t2".into()], asked, fields).unwrap()
    };
    let status = || Some(vec!["todos/status".to_owned()]);
    for asked in [vec![], vec![question.clone()]] {
        let rows = by_ids(status(), asked.clone());
        let left_out = wire::decode_device_rows(&rows).unwrap().left_out;
        assert_eq!(left_out, vec![Some(vec![]); asked.len()]);
        assert_eq!(named(rows), [("t1".to_owned(), status().unwrap()), ("t2".to_owned(), status().unwrap())]);
    }
    let whole = store.device_entities(vec!["t1".into(), "t9".into(), "t2".into()], vec![]).unwrap();
    assert_eq!(by_ids(None, vec![]), whole);

    // A scope that is not one is refused, not read as everything.
    assert!(matches!(store.device_read("[]".to_owned()), Err(FfiError::BadInput { .. })));
    store.close();
}

/// A host has two rows out of a file of its own. The store holds one of them,
/// and takes the other: it is read and written like any row of the device's.
#[cfg(feature = "rust-socket")]
#[test]
fn a_host_puts_in_the_rows_it_has_by_itself() {
    use swift_ops::*;
    let declared = json!([{"id": "todos/title", "forward-identity": ["todos/title", "todos", "title"],
                           "value-type": "blob", "cardinality": "one"}]);
    let (store, _signals) = open(FfiOpenOptions {
        local_answers: true,
        declared_attrs: Some(declared.to_string()),
        ..options(&temp_store("by-itself"), "ws://127.0.0.1:9", FfiTransportMode::RustSocket)
    });
    let titled = |id: &str, title: &str| insert(id, "todos/title", &text(title));
    let titles = || device_titles(&store.device_read(json!({"ns": "todos"}).to_string()).unwrap());
    assert_eq!(store.take_rows(all(&[titled("t1", "one")])).unwrap(), ["t1"]);
    assert_eq!(store.take_rows(all(&[titled("t1", "older"), titled("t2", "two")])).unwrap(), ["t2"]);
    assert_eq!(titles(), pairs(&[("t1", "one"), ("t2", "two")]));
    store.transact_stored(new_id(), all(&[titled("t2", "renamed")]), None).unwrap();
    assert_eq!(titles(), pairs(&[("t1", "one"), ("t2", "renamed")]));

    // Text that states more than rows is refused whole.
    for other in [all(&[titled("t3", "three"), merge("t1", "todos/title", &text("merged"))]), "{}".to_owned()] {
        assert!(matches!(store.take_rows(other), Err(FfiError::BadInput { .. })));
    }
    assert_eq!(titles().len(), 2);
    assert_eq!(store.pending_count(), 1, "only the write waits to be sent");
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn rows_kept_of_an_earlier_answer_are_not_said_to_be_only_this_devices() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("kept-not-device-only");
    let local = || FfiOpenOptions {
        local_answers: true,
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    };
    {
        let (store, signals) = open(local());
        store.connect().unwrap();
        let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
        let mut mirror = Mirror::default();
        signals.until_true("the server's row", || {
            mirror.pull(&store, subscription);
            mirror.titles() == pairs(&[("t1", "one")])
        });
        assert!(from_server(&mirror) && !device_only(&mirror));
        store.flush().unwrap();
        store.close();
    }
    // The next process never connects: the rows are the ones kept.
    let (store, signals) = open(local());
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the kept row", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one")])
    });
    assert!(!from_server(&mirror), "no server said them in this process");
    assert!(!device_only(&mirror), "a server said them in an earlier one");
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_large_swift_stores_rows_are_brought_behind_an_open_store() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("older-rows");
    let swift = path.parent().unwrap().join("large-swift.sqlite");
    // 16,700 notes of three facts: more than a launch brings.
    const NOTES: usize = 16_700;
    {
        let mut db = rusqlite::Connection::open(&swift).expect("a new file");
        db.execute_batch(swift_store::SWIFT_SCHEMA).unwrap();
        db.execute_batch(
            r#"INSERT INTO instant_attributes VALUES
                 ('notes/id', '{"cardinality":"one","id":"notes/id","name":"id","namespace":"notes","valueType":"string"}'),
                 ('notes/title', '{"cardinality":"one","id":"notes/title","name":"title","namespace":"notes","valueType":"string"}'),
                 ('notes/n', '{"cardinality":"one","id":"notes/n","name":"n","namespace":"notes","valueType":"number"}');"#,
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        {
            let mut insert = tx.prepare("INSERT INTO instant_triples VALUES (?1, ?2, ?3, '1', 1)").unwrap();
            for n in 0..NOTES {
                let id = format!("00000000-0000-4000-8000-{n:012}");
                insert.execute((&id, "notes/id", format!(r#"{{"string":{{"_0":"{id}"}}}}"#))).unwrap();
                insert.execute((&id, "notes/title", format!(r#"{{"string":{{"_0":"note {n}"}}}}"#))).unwrap();
                insert.execute((&id, "notes/n", format!(r#"{{"number":{{"_0":{n}}}}}"#))).unwrap();
            }
        }
        tx.commit().unwrap();
    }
    let as_it_was = std::fs::read(&swift).unwrap();

    let done = instant_ffi::migrate_from_swift_sqlite(
        swift.to_str().unwrap().to_owned(),
        path.to_str().unwrap().to_owned(),
        "app".to_owned(),
        mock.url(),
    )
    .expect("the migration");
    assert_eq!((done.attributes, done.older_entities), (3, 0));
    assert!(done.older_rows_waiting, "50,100 facts are more than a launch brings");

    // The store opens with none of them, brings them behind, and says so.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let heard = Arc::new(DeviceHeard::default());
    store.watch_device(heard.clone()).unwrap();
    signals.until_true("every older row brought", || !store.older_rows_waiting().unwrap());
    let all = json!({"ns": "notes"}).to_string();
    let rows = wire::decode_device_rows(&store.device_read(all.clone()).unwrap()).expect("device rows");
    assert_eq!(rows.entities.len(), NOTES);
    signals.until_true("the listener hears the rows are in", || heard.0.load(Ordering::SeqCst) > 0);
    assert!(store.device_changes(false).unwrap().all, "any entity may have changed");
    store.close();

    // The next launch has nothing to bring, and the Swift file is as it was.
    let (store, _signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert!(!store.older_rows_waiting().unwrap());
    let rows = wire::decode_device_rows(&store.device_read(all).unwrap()).expect("device rows");
    assert_eq!(rows.entities.len(), NOTES);
    store.close();
    assert_eq!(std::fs::read(&swift).unwrap(), as_it_was, "the Swift file was written");
}

// ---------------------------------------------------------------------------
// Queries: every row once, then only what changed
// ---------------------------------------------------------------------------

#[cfg(feature = "rust-socket")]
#[test]
fn a_subscription_pulls_every_row_once_and_then_only_what_changed() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one", "n": 1}));
    mock.put("todos", "t2", json!({"title": "two", "n": 2.5}));
    // A text where the others hold a number: it crosses as the text it is.
    mock.put("todos", "t3", json!({"title": "three", "n": "three"}));
    let path = temp_store("deltas");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(store.connection_health().state, FfiConnectionState::Idle);
    assert!(
        !store.connection_health().is_open,
        "nothing is open before connect"
    );

    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();

    // The first pull into a buffer too small says how big a buffer it
    // wants, and the same patch is handed over on the retry.
    let needed = signals.until("a first result", |_| {
        let answer = store.pull_patch(subscription, 0, 0, &mut [0u8; 8]);
        (answer != 0).then_some(answer)
    });
    assert!(
        needed < 0,
        "8 bytes hold no patch, and the store said {needed}"
    );
    let mut mirror = Mirror::default();
    mirror.buffer = vec![0; needed.unsigned_abs() as usize];
    mirror.pull(&store, subscription);
    let first = &mirror.patches[0];
    assert_eq!((first.kind, first.base_version), (wire::PATCH_WHOLE, 0));
    let after_first = store.telemetry();
    assert_eq!(
        after_first.patches_whole, 1,
        "the retry is the same patch, not a second one"
    );
    assert_eq!(after_first.bytes_out, needed.unsigned_abs());

    signals.until_true("the three rows", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one"), ("t2", "two"), ("t3", "three")])
    });
    let by_id = |mirror: &Mirror, id: &str| {
        mirror
            .rows
            .iter()
            .find(|row| row.id == id)
            .cloned()
            .unwrap()
    };
    assert_eq!(field(&by_id(&mirror, "t1"), "n"), Some(&Value::Int(1)));
    assert_eq!(
        field(&by_id(&mirror, "t2"), "n"),
        Some(&Value::Float(instant_core::value::OrderedFloat(2.5)))
    );
    assert_eq!(
        field(&by_id(&mirror, "t3"), "n"),
        Some(&Value::from("three"))
    );
    assert_eq!(
        store.pull_patch(subscription, mirror.epoch, mirror.version, &mut [0u8; 8]),
        0,
        "nothing newer"
    );

    // One row more at the server: one row crosses.
    let (before, patches_before) = (store.telemetry(), mirror.patches.len());
    mock.put("todos", "t4", json!({"title": "four", "n": 4}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("the fourth row", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == 4
    });
    assert!(mirror.patches[patches_before..]
        .iter()
        .all(|patch| patch.kind == wire::PATCH_DELTA));
    assert_eq!(
        store.telemetry().rows_encoded - before.rows_encoded,
        1,
        "an append crosses as one row, not four"
    );

    // One row edited: one row crosses, in its place.
    let (before, patches_before) = (store.telemetry(), mirror.patches.len());
    mock.put("todos", "t2", json!({"title": "TWO", "n": 2.5}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("the edit", || {
        mirror.pull(&store, subscription);
        text_of(&by_id(&mirror, "t2"), "title") == "TWO"
    });
    assert!(mirror.patches[patches_before..]
        .iter()
        .all(|patch| patch.kind == wire::PATCH_DELTA));
    assert_eq!(store.telemetry().rows_encoded - before.rows_encoded, 1);

    // One row gone: no row crosses, only its position.
    let (before, patches_before) = (store.telemetry(), mirror.patches.len());
    mock.delete("todos", "t1");
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("the removal", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == 3
    });
    assert_eq!(store.telemetry().rows_encoded - before.rows_encoded, 0);
    assert!(mirror.patches[patches_before..].iter().any(|patch| matches!(
        &patch.collections[0].change,
        DecodedChange::Delta { removed, inserted, updated } if removed.len() == 1 && inserted.is_empty() && updated.is_empty()
    )));

    // The rows built from patches are the query's rows, in its order.
    let mut fresh = Mirror::default();
    fresh.pull(&store, subscription);
    assert_eq!(mirror.rows, fresh.rows);
    assert_eq!(
        mirror.titles(),
        pairs(&[("t2", "TWO"), ("t3", "three"), ("t4", "four")])
    );

    let telemetry = store.telemetry();
    assert_eq!(telemetry.whole_fallbacks, 0);
    assert_eq!(
        telemetry.patches_whole, 2,
        "the first pull and the check just above"
    );
    assert_eq!(
        telemetry.crossings,
        telemetry.calls_in + telemetry.signals_out
    );
    assert!(telemetry.signals_out > 0 && telemetry.bytes_out > 0);

    // A host that lost a patch names the version it really holds.
    mock.put("todos", "t5", json!({"title": "five", "n": 5}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("the fifth row", || {
        fresh.pull(&store, subscription);
        fresh.rows.len() == 4
    });
    let mut behind = vec![0u8; 1 << 16];
    let written = store.pull_patch(subscription, mirror.epoch, mirror.version, &mut behind);
    let patch = wire::decode_patch(&behind[..written as usize]).unwrap();
    assert_eq!(
        patch.kind,
        wire::PATCH_WHOLE,
        "the store cannot patch from a version it no longer holds"
    );
    assert_eq!(store.telemetry().whole_fallbacks, 1);

    store.unsubscribe(subscription);
    assert_eq!(
        store.pull_patch(subscription, 0, 0, &mut behind),
        0,
        "an ended subscription has nothing"
    );
    signals.until_true("the server is told", || {
        mock.frames_with_op("remove-query").len() == 1
    });
    store.close();
}

// ---------------------------------------------------------------------------
// Push notes
// ---------------------------------------------------------------------------

/// A push note of sender `seq`, whose ops are of a moment after every fact
/// of the fake server's.
fn push_note(seq: i64, ops: serde_json::Value) -> Vec<u8> {
    let delta = json!({
        "v": 1, "deltaId": format!("delta-{seq}"), "originDeviceId": "server-a", "seq": seq,
        "sentAtMs": PUSHED_AT, "ops": ops,
    });
    json!({"aps": {"content-available": 1}, "instant_delta": delta}).to_string().into_bytes()
}

const PUSHED_AT: i64 = 1_800_000_000_000;

#[cfg(feature = "rust-socket")]
#[test]
fn a_push_note_is_shown_with_no_connection_and_found_by_the_next_process() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two"}));
    let path = temp_store("push");
    let query = json!({"todos": {}}).to_string();
    {
        let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
        let early = store.apply_push_delta(&push_note(1, json!([])), None).unwrap();
        assert!(matches!(early, FfiPushOutcome::Failed { .. }), "{early:?}");
        store.connect().unwrap();
        let (todos, notes) = (store.subscribe(query.clone()).unwrap(), store.subscribe(json!({"notes": {}}).to_string()).unwrap());
        let mut mirror = Mirror::default();
        signals.until_true("the two rows", || {
            mirror.pull(&store, todos);
            mirror.titles() == pairs(&[("t1", "one"), ("t2", "two")])
        });
        let mut of_notes = Mirror::default();
        signals.until_true("the notes are answered", || {
            of_notes.pull(&store, notes);
            of_notes.patches.last().is_some_and(|patch| patch.from_server)
        });
        store.disconnect().unwrap();

        let (before, patches) = (signals.seen().len(), mirror.patches.len());
        let note = push_note(
            2,
            json!([
                {"op": "patch", "entity": "todos", "id": "t1", "attrs": {"title": "pushed"}, "updatedAtMs": PUSHED_AT},
                {"op": "upsert", "entity": "todos", "id": "t3", "attrs": {"title": "three", "n": 3}, "updatedAtMs": PUSHED_AT},
                {"op": "delete", "entity": "todos", "id": "t2", "updatedAtMs": PUSHED_AT},
            ]),
        );
        assert_eq!(store.apply_push_delta(&note, Some(PUSHED_AT)).unwrap(), FfiPushOutcome::NewData { entity_count: 3 });
        mirror.pull(&store, todos);
        assert_eq!(mirror.titles(), pairs(&[("t1", "pushed"), ("t3", "three")]), "at once");
        assert!(mirror.patches[patches..].iter().all(|patch| patch.kind == wire::PATCH_DELTA));
        signals.until("the host hears of the list", |seen| seen[before..].contains(&Signal::Query(todos)).then_some(()));
        assert!(!signals.seen()[before..].contains(&Signal::Query(notes)), "and of no other");

        assert_eq!(store.apply_push_delta(&note, None).unwrap(), FfiPushOutcome::Duplicate);
        let late = json!([{"op": "patch", "entity": "todos", "id": "t1", "attrs": {"title": "late"}, "updatedAtMs": PUSHED_AT - 1}]);
        assert_eq!(store.apply_push_delta(&push_note(3, late), None).unwrap(), FfiPushOutcome::StaleWatermark);
        assert_eq!(store.apply_push_delta(br#"{"aps":{"badge":1}}"#, None).unwrap(), FfiPushOutcome::NoData);
        for broken in [&b"\xff"[..], b"", b"{\"instant_delta\":{\"v\":1}}"] {
            let outcome = store.apply_push_delta(broken, None).unwrap();
            assert!(matches!(outcome, FfiPushOutcome::Failed { .. }), "{outcome:?}");
        }
        mirror.pull(&store, todos);
        assert_eq!(mirror.titles(), pairs(&[("t1", "pushed"), ("t3", "three")]));
        store.close();
        assert!(matches!(store.apply_push_delta(&note, None), Err(FfiError::Unavailable { .. })));
    }

    // The next process, which never connects.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let todos = store.subscribe(query).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("what the note told, from the disk", || {
        mirror.pull(&store, todos);
        mirror.titles() == pairs(&[("t1", "pushed"), ("t3", "three")])
    });
    let marks = store.push_marks().unwrap();
    let of = |id: &str| marks.iter().find(|mark| mark.id == id).expect("a mark").clone();
    assert_eq!((of("t1").entity.as_str(), of("t1").updated_at_ms, of("t1").applied_at_ms), ("todos", PUSHED_AT, PUSHED_AT));
    assert!(of("t1").is_push_hydrated && of("t2").is_deleted && !of("t3").needs_full_hydration);
    store.close();
}

// ---------------------------------------------------------------------------
// The rows of a query, as events
// ---------------------------------------------------------------------------

/// What a listener of rows was told, as text, and by which watch.
#[derive(Default)]
struct RowsHeard {
    told: Mutex<Vec<(u64, String)>>,
    calls: AtomicUsize,
}

impl RowsHeard {
    fn of(&self, watch: u64) -> Vec<String> {
        self.told.lock().unwrap().iter().filter(|(by, _)| *by == watch).map(|(_, text)| text.clone()).collect()
    }
}

fn row_text(row: &FfiRow) -> String {
    let decoded = wire::decode_row(&row.bytes).expect("a row the reader takes");
    assert_eq!(decoded.id, row.id);
    format!("{} {}", row.id, text_of(&decoded, "title"))
}

impl FfiRowChangeListener for RowsHeard {
    fn rows_changed(&self, watch: u64, changes: Vec<FfiRowChange>) {
        assert!(!changes.is_empty(), "a result that changed no row is not told");
        self.calls.fetch_add(1, Ordering::SeqCst);
        let text = |change: FfiRowChange| match change {
            FfiRowChange::Added { row } => format!("added {}", row_text(&row)),
            FfiRowChange::Changed { before, after } => format!("changed {} -> {}", row_text(&before), row_text(&after)),
            FfiRowChange::Deleted { before } => format!("deleted {}", row_text(&before)),
            FfiRowChange::Invalid { row_id, reason } => format!("invalid {row_id} {reason}"),
        };
        self.told.lock().unwrap().extend(changes.into_iter().map(|change| (watch, text(change))));
    }

    fn query_failed(&self, watch: u64, failure: FfiQueryFailure) {
        self.told.lock().unwrap().push((watch, format!("failed {}", failure.message)));
    }
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_host_is_told_of_each_row_that_comes_changes_and_goes() {
    let rt = runtime();
    let count = json!({
        "id": "a-todos-count", "value-type": "blob", "cardinality": "one", "checked-data-type": "number",
        "forward-identity": ["f-todos-count", "todos", "count"],
    });
    let mock = rt.block_on(Mock::start(Opts {
        refuse_writes_touching: Some("bad".into()),
        error_for_ns: Some("notes".into()),
        extra_attrs: vec![count],
        ..Opts::default()
    }));
    mock.put("todos", "bad", json!({"title": "one", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "open"}));
    mock.put("todos", "t3", json!({"title": "three", "status": "done"}));
    let (store, signals) = open(options(&temp_store("row-events"), &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let heard = Arc::new(RowsHeard::default());
    let is_open = json!({"todos": {"$": {"where": {"status": "open"}}}}).to_string();
    let watch = store.watch_rows(is_open, heard.clone()).unwrap();
    let mut expected: Vec<String> = Vec::new();
    let mut until = |more: &[&str]| {
        expected.extend(more.iter().map(|text| text.to_string()));
        signals.until("the listener is told", |_| (heard.of(watch).len() >= expected.len()).then_some(()));
        assert_eq!(heard.of(watch), expected);
    };
    until(&["added bad one", "added t2 two"]);

    // One edited, one that meets the condition now, one that does not.
    mock.put("todos", "bad", json!({"title": "ONE", "status": "open"}));
    mock.put("todos", "t3", json!({"title": "three", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "done"}));
    mock.send(Ctl::Refresh { only: vec![] });
    until(&["changed bad one -> bad ONE", "added t3 three", "deleted t2 two"]);

    // A write the server refuses, there and back.
    let refused = WriteBuffer::new().update("todos", "bad", &[("title", Value::from("mine"))]).finish();
    store.transact(new_id(), &refused).unwrap();
    until(&["changed bad ONE -> bad mine", "changed bad mine -> bad ONE"]);

    // A new connection says the same again: nothing to tell.
    mock.send(Ctl::DropAll);
    signals.until_true("asked again", || {
        mock.conn_count() == 2 && mock.frames_with_op("add-query").iter().any(|(conn, _)| *conn == 1)
    });
    mock.put("todos", "t4", json!({"title": "four", "status": "open", "count": "many"}));
    mock.put("todos", "t5", json!({"title": "five", "status": "open", "count": 5}));
    mock.send(Ctl::Refresh { only: vec![] });
    until(&["invalid t4 count: expected number, found string", "added t5 five"]);

    // What the server fails is told beside what stands.
    let of_notes = store.watch_rows(json!({"notes": {}}).to_string(), heard.clone()).unwrap();
    signals.until_true("the failure", || !heard.of(of_notes).is_empty());
    assert!(heard.of(of_notes)[0].starts_with("failed ") && heard.of(of_notes)[0].contains("bad query on notes"));

    for several in [json!({"todos": {}, "notes": {}}), json!({})] {
        assert!(matches!(store.watch_rows(several.to_string(), heard.clone()), Err(FfiError::BadInput { .. })));
    }

    let asked_to_end = || mock.frames_with_op("remove-query").len();
    store.unwatch_rows(watch);
    signals.until_true("the query is ended at the server", || asked_to_end() >= 1);
    mock.delete("todos", "t3");
    mock.send(Ctl::Refresh { only: vec![] });
    store.close();
    until(&[]);
    assert!(matches!(store.watch_rows(json!({"todos": {}}).to_string(), heard), Err(FfiError::Unavailable { .. })));
}

// ---------------------------------------------------------------------------
// What is nested under a row
// ---------------------------------------------------------------------------

/// A host needs no second read for what a query finds across a link: each
/// row's patch has it, whole, whichever of the two changed.
#[cfg(feature = "rust-socket")]
#[test]
fn a_patch_has_what_is_nested_under_a_row_also_when_only_that_changed() {
    let rt = runtime();
    let link = |name: &str, holds: &str, back: &str| {
        json!({
            "id": format!("a-todos-{name}"), "value-type": "ref", "cardinality": holds,
            "forward-identity": [format!("f-todos-{name}"), "todos", name],
            "reverse-identity": [format!("r-todos-{name}"), "notes", back],
        })
    };
    let mock = rt.block_on(Mock::start(Opts {
        drop_add_query_ok: true,
        extra_attrs: vec![link("notes", "many", "todos"), link("main", "one", "mainOf")],
        ..Opts::default()
    }));
    let (store, signals) = open(options(&temp_store("nested"), &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let fact = |id: &str, attr: &str, value: &str| json!([id, format!("a-{attr}"), value, 1]);
    let rows = json!([
        fact("t1", "todos-id", "t1"), fact("t1", "todos-title", "one"),
        fact("t1", "todos-notes", "n1"), fact("t1", "todos-notes", "n2"), fact("t1", "todos-main", "n2"),
        fact("t2", "todos-id", "t2"), fact("t2", "todos-title", "two"),
        fact("n1", "notes-id", "n1"), fact("n1", "notes-title", "a note"),
        fact("n2", "notes-id", "n2"), fact("n2", "notes-title", "another"),
    ]);
    // The notes whole, and as ids alone: a link's value, as a field has one.
    for (form, title) in [(json!({}), Some("a note")), (json!({"$": {"fields": ["id"]}}), None)] {
        let query = json!({"todos": {"notes": form, "main": form}});
        let asked = mock.frames_with_op("add-query").len();
        let subscription = store.subscribe(query.to_string()).unwrap();
        signals.until_true("asked", || mock.frames_with_op("add-query").len() > asked);
        mock.send(Ctl::SendRaw(json!({
            "op": "add-query-ok", "q": mock.frames_with_op("add-query")[asked].1["q"], "processed-tx-id": 1,
            "result": [{"data": {"datalog-result": {"join-rows": [rows]}}, "child-nodes": []}],
        })));
        let mut mirror = Mirror::default();
        signals.until_true("the rows", || {
            mirror.pull(&store, subscription);
            mirror.rows.len() == 2
        });
        let under = |mirror: &Mirror, of: &str, label: &str| {
            let row = mirror.rows.iter().find(|row| row.id == of).expect("the row").clone();
            let child = row.children.into_iter().find(|child| child.label == label).expect("each row names each link");
            let of_row = |row: &DecodedRow| (row.id.clone(), field(row, "title").map(|_| text_of(row, "title")));
            let mut rows: Vec<_> = child.rows.iter().map(of_row).collect();
            rows.sort();
            (child.singular, rows)
        };
        let note = |id: &str, text: &str| (id.to_owned(), title.map(|_| text.to_owned()));
        assert_eq!(under(&mirror, "t1", "notes"), (false, vec![note("n1", "a note"), note("n2", "another")]));
        assert_eq!(under(&mirror, "t1", "main"), (true, vec![note("n2", "another")]));
        assert_eq!(under(&mirror, "t2", "notes"), (false, vec![]), "none is said, and is not left out");
        assert_eq!(under(&mirror, "t2", "main"), (true, vec![]));
        if title.is_none() {
            continue;
        }

        let (before, patches) = (store.telemetry(), mirror.patches.len());
        let edit = WriteBuffer::new().update("notes", "n1", &[("title", Value::from("edited"))]).finish();
        store.transact(new_id(), &edit).unwrap();
        mirror.pull(&store, subscription);
        assert_eq!(under(&mirror, "t1", "notes").1[0], note("n1", "edited"));
        assert!(mirror.patches[patches..].iter().all(|patch| patch.kind == wire::PATCH_DELTA));
        // The row above it and the three under that, and not the other row.
        assert_eq!(store.telemetry().rows_encoded - before.rows_encoded, 4);
    }
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn the_foil_restates_every_row_on_every_pull() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    for n in 1..=3 {
        mock.put(
            "todos",
            &format!("t{n}"),
            json!({"title": format!("todo {n}"), "n": n}),
        );
    }
    let path = temp_store("foil");
    let mut foil = options(&path, &mock.url(), FfiTransportMode::RustSocket);
    foil.emit_whole_result = true;
    let (store, signals) = open(foil);
    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the three rows", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == 3
    });

    let before = store.telemetry();
    mock.put("todos", "t4", json!({"title": "todo 4", "n": 4}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("the fourth row", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == 4
    });
    let after = store.telemetry();
    assert!(mirror
        .patches
        .iter()
        .all(|patch| patch.kind == wire::PATCH_WHOLE));
    assert_eq!(
        after.rows_encoded - before.rows_encoded,
        4,
        "an append restates all four rows"
    );
    assert_eq!(
        (after.patches_delta, after.whole_fallbacks),
        (0, 0),
        "restating was asked for, nothing fell back"
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_query_the_server_refuses_is_told_once() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        error_for_ns: Some("notes".into()),
        ..Opts::default()
    }));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("failed-query");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();

    assert!(matches!(
        store.subscribe("not json".to_owned()),
        Err(FfiError::BadInput { .. })
    ));
    assert!(matches!(
        store.subscribe("[1]".to_owned()),
        Err(FfiError::BadInput { .. })
    ));

    let refused = store.subscribe(json!({"notes": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the refusal", || {
        mirror.pull(&store, refused);
        mirror.failure.is_some()
    });
    assert_eq!(
        mirror.failure,
        Some(QueryFailure {
            status: Some(400),
            server_type: Some("validation-failed".to_owned()),
            ..QueryFailure::new(Failure::Invalid, "bad query on notes")
        })
    );
    assert_eq!(
        store.pull_patch(refused, mirror.epoch, mirror.version, &mut [0u8; 512]),
        0,
        "a failure is told once"
    );

    // Another query on the same store is not touched by it.
    let fine = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    assert_ne!(fine, refused);
    let mut todos = Mirror::default();
    signals.until_true("the other query's row", || {
        todos.pull(&store, fine);
        todos.titles() == pairs(&[("t1", "one")])
    });
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_query_the_server_fails_keeps_its_rows_and_says_so_until_it_is_answered() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("failed-over-rows");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    let todos = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's row", || {
        mirror.pull(&store, todos);
        mirror.titles() == pairs(&[("t1", "one")])
    });

    let (_, asked) = mock.frames_with_op("add-query").remove(0);
    mock.send(Ctl::SendRaw(json!({
        "op": "error", "status": 503, "type": "sql-exception", "message": "the database is restarting",
        "hint": {"sql-state": "57P03"}, "trace-id": "a-trace",
        "client-event-id": asked["client-event-id"], "original-event": asked,
    })));
    signals.until_true("the failure", || {
        mirror.pull(&store, todos);
        mirror.failure.is_some()
    });
    assert_eq!(
        mirror.failure,
        Some(QueryFailure {
            status: Some(503),
            server_type: Some("sql-exception".to_owned()),
            hint: Some(json!({"sql-state": "57P03"})),
            trace_id: Some("a-trace".to_owned()),
            ..QueryFailure::new(Failure::Transient, "the database is restarting")
        })
    );
    assert_eq!(mirror.titles(), pairs(&[("t1", "one")]));
    let told = mirror.patches.last().unwrap();
    assert_eq!(told.collections[0].change, DecodedChange::Unchanged, "no row was sent again for it");

    // The store asks again by itself.
    signals.until_true("the answer", || {
        mirror.pull(&store, todos);
        mirror.failure.is_none()
    });
    assert_eq!(mirror.titles(), pairs(&[("t1", "one")]));
    assert_eq!(mirror.patches.last().unwrap().collections[0].change, DecodedChange::Unchanged);
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_host_is_told_what_is_in_the_way_and_how_far_the_store_has_come() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("in-the-way");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(store.connection_health().interruption, None, "a store nobody connected is not interrupted");

    store.network_route(false);
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Errored);
    let health = store.connection_health();
    assert!(!health.is_open);
    assert_eq!(health.interruption.map(|why| why.cause), Some(FfiCause::NoNetwork));

    store.network_route(true);
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    assert_eq!(store.connection_health().interruption, None);
    let before = store.connection_health().arrived;
    let todos = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's row", || {
        mirror.pull(&store, todos);
        mirror.titles() == pairs(&[("t1", "one")])
    });
    signals.until_true("the store is done with what came", || {
        let now = store.connection_health();
        now.arrived > before && now.handled == now.arrived && now.processed_tx_id == Some(1)
    });
    store.close();
    assert_eq!(store.connection_health().interruption, None);
}

/// Only the host knows why its own socket failed.
#[test]
fn why_a_hosts_socket_failed_is_told_in_the_hosts_words() {
    let path = temp_store("hosts-words");
    let (store, signals) = open(options(&path, "ws://127.0.0.1:9/runtime/session", FfiTransportMode::HostTransport));
    store.connect().unwrap();
    let connection = signals.until("the host is asked for a socket", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::HostOpen(connection, _) => Some(*connection),
            _ => None,
        })
    });
    let offline = broke(FfiCause::NoNetwork, "The Internet connection appears to be offline.");
    store.host_closed(connection, Some(offline.clone()));
    wait_for_state(&store, &signals, FfiConnectionState::Errored);
    let why = store.connection_health().interruption.expect("what is in the way");
    assert_eq!(why.cause, FfiCause::NoNetwork);
    assert!(why.detail.contains(&offline.detail), "{why:?}");
    store.close();
}

/// Only the host sees which networks there are. The socket it was asked for
/// is on the way over one of them: once the device goes another way that
/// one is closed, and the host is asked for the next at once.
#[test]
fn a_host_that_goes_another_way_is_asked_for_another_socket() {
    let path = temp_store("another-way");
    let (store, signals) = open(options(&path, "ws://127.0.0.1:9/runtime/session", FfiTransportMode::HostTransport));
    let asked = |after: u64| {
        signals.until("the host is asked for a socket", |seen| {
            seen.iter().find_map(|signal| match signal {
                Signal::HostOpen(connection, _) if *connection > after => Some(*connection),
                _ => None,
            })
        })
    };
    store.connect().unwrap();
    let first = asked(0);

    store.network_rerouted();
    let second = asked(first);
    let mut buffer = vec![0u8; 4_096];
    let written = store.host_drain(&mut buffer);
    assert!(written > 0, "the host is told what to do with the first: {written}");
    let commands = wire::decode_host_commands(&buffer[..written as usize]).expect("host commands");
    assert_eq!(commands, vec![HostCommand::Close { connection: first }]);
    assert_eq!(store.connection_health().interruption, None, "nothing has failed");

    // What the first one's end says is no word about the second.
    store.host_closed(first, Some(broke(FfiCause::Link, "The network connection was lost.")));
    store.host_opened(second);
    signals.until_true("the second is spoken over", || {
        let written = store.host_drain(&mut buffer);
        written > 0
            && wire::decode_host_commands(&buffer[..written as usize])
                .expect("host commands")
                .iter()
                .any(|command| matches!(command, HostCommand::Text { connection, .. } if *connection == second))
    });
    assert_eq!(store.connection_health().interruption, None);
    store.close();
}

/// A host that has a say in the next attempt decides by how the last one
/// went. So by the time it is asked for a socket it has heard all of that.
#[test]
fn what_the_connection_did_is_told_before_the_host_is_asked_for_the_next_socket() {
    let path = temp_store("told-first");
    let (store, signals) = open(options(&path, "ws://127.0.0.1:9/runtime/session", FfiTransportMode::HostTransport));
    let told = |seen: &[Signal]| -> Vec<String> {
        let words = |signal: &Signal| match signal {
            Signal::Did(FfiConnectionEvent::Opening { again }) => Some(format!("opening, again: {again}")),
            Signal::Did(FfiConnectionEvent::Failed { why, .. }) => why.detail.rsplit(": ").next().map(str::to_owned),
            Signal::HostOpen(connection, _) => Some(format!("asked for {connection}")),
            _ => None,
        };
        seen.iter().filter_map(words).collect()
    };
    let mut expected = Vec::new();
    store.connect().unwrap();
    for attempt in 1..=20 {
        expected.push(format!("opening, again: {}", attempt > 1));
        expected.push(format!("asked for {attempt}"));
        let seen = signals.until("the host is asked for the next socket", |seen| {
            let seen = told(seen);
            seen.contains(&format!("asked for {attempt}")).then_some(seen)
        });
        assert_eq!(seen, expected);
        let end = format!("{attempt} broke");
        store.host_closed(attempt, Some(broke(FfiCause::Link, &end)));
        expected.push(end);
    }
    store.close();
}

/// Once a host has closed the connection, it has heard all that this one did:
/// what came later it would take for the doings of the next. Here it is slow
/// to hear of the first thing.
#[cfg(feature = "rust-socket")]
#[test]
fn a_host_that_disconnects_has_heard_all_that_the_connection_did() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("heard-all");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let (is_done, until) = std::sync::mpsc::channel();
    *signals.is_busy.lock().unwrap() = Some(until);
    store.connect().unwrap();
    signals.until_true("a session", || store.connection_health().state == FfiConnectionState::Authenticated);

    let (tell, told) = std::sync::mpsc::channel();
    let (closes, hears) = (store.clone(), signals.clone());
    let closing = std::thread::spawn(move || {
        closes.disconnect().unwrap();
        let did = |signal| matches!(signal, Signal::Did(did) if !matches!(did, FfiConnectionEvent::Opening { .. }));
        tell.send(hears.seen().into_iter().filter(|signal| did(signal.clone())).count()).unwrap();
    });
    assert!(told.recv_timeout(Duration::from_millis(500)).is_err(), "it is closed, and more is to be told of it");
    is_done.send(()).unwrap();
    assert_eq!(told.recv_timeout(Duration::from_secs(60)), Ok(1), "that it opened");
    closing.join().unwrap();
    store.close();
}

/// Nobody opens the socket that this client asks for.
#[test]
fn an_attempt_takes_no_longer_than_the_host_says() {
    let path = temp_store("how-long");
    let mut options = options(&path, "ws://127.0.0.1:9/runtime/session", FfiTransportMode::HostTransport);
    options.connect_timeout_ms = 200;
    let (store, signals) = open(options);
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Errored);
    let why = store.connection_health().interruption.expect("what is in the way");
    assert_eq!((why.cause, why.detail.as_str()), (FfiCause::Link, "connect timed out after 200ms"));
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_blocking_call_from_inside_a_signal_is_refused_and_a_pull_is_not() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("inside-a-signal");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let (tell, told) = std::sync::mpsc::channel();
    let host = Arc::downgrade(&store);
    signals.does_inside_the_next(move |subscription| {
        let store = host.upgrade().unwrap();
        let refused = matches!(store.flush(), Err(FfiError::Unavailable { .. }));
        tell.send((refused, store.pull_patch(subscription, 0, 0, &mut []))).unwrap();
    });
    store.connect().unwrap();
    store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let (refused, pulled) = told.recv_timeout(Duration::from_secs(60)).expect("the calls made inside the signal");
    assert!(
        refused,
        "flush waits on the client's runtime: from one of its threads it is refused, not hung"
    );
    assert!(
        pulled < 0,
        "a pull never waits: it answered {pulled} (a size) from inside the signal"
    );
    // From the host's own thread the same call goes through.
    store.flush().unwrap();
    store.close();
    assert!(
        matches!(store.flush(), Err(FfiError::Unavailable { .. })),
        "a closed store refuses"
    );
}

// ---------------------------------------------------------------------------
// Writes: durable before the call returns, answered later
// ---------------------------------------------------------------------------

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_is_on_disk_and_shown_when_transact_returns_and_accepted_later() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("write");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));

    // No catalog yet: the store says so, and keeps nothing.
    let early = WriteBuffer::new()
        .update("todos", &new_id(), &[("title", Value::from("too early"))])
        .finish();
    assert!(matches!(
        store.transact(new_id(), &early),
        Err(FfiError::NotReady { .. })
    ));
    assert!(matches!(
        store.transact(new_id(), b"not a write"),
        Err(FfiError::BadInput { .. })
    ));

    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    assert!(store.connection_health().is_open);
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's row", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one")])
    });

    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update(
            "todos",
            &row,
            &[("title", Value::from("written here")), ("n", Value::Int(7))],
        )
        .finish();
    let before = store.telemetry();
    store.transact(mutation.clone(), &write).unwrap();

    // On disk under the id the host chose, read by a second connection.
    assert_eq!(
        outbox_on_disk(&path),
        vec![(mutation.clone(), "pending".to_owned())]
    );
    assert_eq!(store.pending_count(), 1);
    assert_eq!(
        store.telemetry().bytes_in - before.bytes_in,
        write.len() as u64
    );
    // The store is the WAL file of 4,096-byte pages the client's own
    // `Durability::Normal` makes.
    let db = read_only(&path);
    let journal: String = db
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    let page_size: i64 = db
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    assert_eq!((journal.as_str(), page_size), ("wal", 4096));
    // The store says so itself, with what a second connection cannot see:
    // how the client's own connection syncs, checkpoints and caches.
    let settings = store.store_settings().unwrap();
    assert_eq!(
        (
            settings.journal_mode.as_str(),
            settings.synchronous,
            settings.wal_autocheckpoint,
            settings.checkpoint_fullfsync,
            settings.cache_size,
            settings.page_size,
        ),
        ("wal", 1, 4000, true, -2048, 4096)
    );
    assert_eq!(settings.sqlite_version, rusqlite::version());
    let integrity: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");

    // Shown over the query's rows before the server has said anything.
    let (before, patches_before) = (store.telemetry(), mirror.patches.len());
    signals.until_true("the written row", || {
        mirror.pull(&store, subscription);
        mirror.rows.iter().any(|shown| shown.id == row)
    });
    assert!(mirror.patches[patches_before..]
        .iter()
        .all(|patch| patch.kind == wire::PATCH_DELTA));
    assert_eq!(
        store.telemetry().rows_encoded - before.rows_encoded,
        1,
        "the write crosses as one row"
    );
    let shown = mirror.rows.iter().find(|shown| shown.id == row).unwrap();
    assert_eq!(
        (text_of(shown, "title").as_str(), field(shown, "n")),
        ("written here", Some(&Value::Int(7)))
    );
    signals.until_true("the server holds the write", || {
        transacts_seen(&mock) == vec![mutation.clone()]
    });
    assert!(
        !signals
            .seen()
            .iter()
            .any(|signal| matches!(signal, Signal::Mutation(..))),
        "the server has not answered"
    );

    // A second write under the id of one the server has not answered is
    // refused, and the first is untouched.
    let again = store.transact(mutation.clone(), &write);
    assert!(matches!(again, Err(FfiError::Store { .. })), "{again:?}");
    assert_eq!(store.pending_count(), 1);
    assert_eq!(
        outbox_on_disk(&path),
        vec![(mutation.clone(), "pending".to_owned())]
    );

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    let answer = signals.until("the server's answer", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::Mutation(id, state) if *id == mutation => Some(state.clone()),
            _ => None,
        })
    });
    assert!(
        matches!(answer, FfiMutationState::Accepted { tx_id: Some(_) }),
        "{answer:?}"
    );
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    // The signal follows the count: it is waited for, not read at once.
    let outbox = signals.until("the outbox's two signals", |seen| {
        let counts: Vec<u64> = seen
            .iter()
            .filter_map(|signal| match signal {
                Signal::Outbox(unanswered) => Some(*unanswered),
                _ => None,
            })
            .collect();
        (counts.len() >= 2).then_some(counts)
    });
    assert_eq!(
        outbox,
        vec![1, 0],
        "the host heard the outbox fill and empty"
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_made_offline_waits_on_disk_and_the_next_process_sends_it() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let addr = mock.addr;
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("offline");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's row", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one")])
    });

    // The server goes away.
    rt.block_on(mock.stop_listening());
    mock.send(Ctl::CloseAll);
    signals.until_true("the connection is seen to be down", || {
        !store.connection_health().is_open
    });

    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update("todos", &row, &[("title", Value::from("made offline"))])
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    assert_eq!(store.pending_count(), 1);
    assert_eq!(
        outbox_on_disk(&path),
        vec![(mutation.clone(), "pending".to_owned())]
    );
    signals.until_true("the row is shown offline", || {
        mirror.pull(&store, subscription);
        mirror.rows.iter().any(|shown| shown.id == row)
    });
    assert!(
        transacts_seen(&mock).is_empty(),
        "nothing reached the server"
    );

    // The process ends with the write unanswered.
    store.close();
    assert!(signals.seen().contains(&Signal::Mutation(
        mutation.clone(),
        FfiMutationState::Unanswered
    )));
    drop(store);

    // The next process: the write is there before any connection, and the
    // rows the last process showed are shown from the disk.
    let mock = rt.block_on(Mock::start_at(addr, Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(
        store.pending_count(),
        1,
        "read back from the outbox at open"
    );
    assert_eq!(store.connection_health().state, FfiConnectionState::Idle);
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the rows from the disk, the unsent write over them", || {
        mirror.pull(&store, subscription);
        mirror
            .titles()
            .iter()
            .any(|(id, title)| *id == row && title == "made offline")
            && mirror.titles().iter().any(|(id, _)| id == "t1")
    });
    assert!(
        transacts_seen(&mock).is_empty(),
        "nothing is sent before connect"
    );

    store.connect().unwrap();
    signals.until_true("the write is sent under the id it was made with", || {
        transacts_seen(&mock) == vec![mutation.clone()]
    });
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    signals.until("the host is told, though an earlier process made it", |seen| {
        accepted(seen, &mutation).map(|_| ())
    });
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn what_the_connection_does_reaches_its_host_each_thing_once() {
    use FfiConnectionEvent::{Ended, Opened, Opening};
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("connection-events");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let did = |seen: &[Signal]| -> Vec<FfiConnectionEvent> {
        let event = |signal: &Signal| match signal {
            Signal::Did(event) => Some(event.clone()),
            _ => None,
        };
        seen.iter().filter_map(event).collect()
    };
    store.connect().unwrap();
    signals.until("a session", |seen| {
        matches!(&did(seen)[..], [Opening { again: false }, Opened { .. }]).then_some(())
    });
    mock.send(Ctl::DropAll);
    let ended = signals.until("its end, and another", |seen| match &did(seen)[..] {
        [_, _, Ended { why }, Opening { again: true }, Opened { .. }] => Some(why.clone()),
        _ => None,
    });
    assert_eq!(ended.cause, FfiCause::Link);
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_refused_write_is_kept_listed_sent_again_and_discarded() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        refuse_writes_touching: Some("bad".into()),
        ..Opts::default()
    }));
    let path = temp_store("refusal");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    assert_eq!(
        (
            store.failed_count().unwrap(),
            store.quarantined_count().unwrap()
        ),
        (0, 0)
    );

    let mutation = new_id();
    let write = WriteBuffer::new()
        .update("todos", "bad-1", &[("title", Value::from("refused"))])
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    let refusals = |seen: &[Signal]| -> Vec<FfiRefusal> {
        seen.iter()
            .filter_map(|signal| match signal {
                Signal::Mutation(id, FfiMutationState::Refused { refusal }) if *id == mutation => {
                    Some(refusal.clone())
                }
                _ => None,
            })
            .collect()
    };
    let told = signals.until("the refusal", |seen| refusals(seen).first().cloned());
    let all_of_it = FfiRefusal {
        message: "Permission denied: not perms-pass?".to_owned(),
        status: Some(400),
        server_type: Some("permission-denied".to_owned()),
        hint: Some(r#"{"expected":"perms-pass?"}"#.to_owned()),
        trace_id: Some("a-trace".to_owned()),
        offered_before: false,
    };
    assert_eq!(told, all_of_it);
    signals.until_true("the refusal is kept", || store.failed_count().unwrap() == 1);
    signals.until_true("the outbox lets it go", || store.pending_count() == 0);

    let page = store
        .failed_page(FfiPageOrder::NewestFirst, None, 10)
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(
        (
            page[0].mutation_id.as_str(),
            page[0].kind.as_str(),
            page[0].status
        ),
        (mutation.as_str(), "permission-denied", Some(400))
    );
    assert!(
        page[0].message.contains("Permission denied"),
        "{}",
        page[0].message
    );
    assert_eq!(store.failed_write(mutation.clone()).unwrap().as_ref(), page.first());
    assert_eq!(store.failed_write(new_id()).unwrap(), None);
    assert!(
        store
            .failed_page(FfiPageOrder::NewestFirst, Some(page[0].id), 10)
            .unwrap()
            .is_empty(),
        "nothing is older than the only one"
    );
    assert!(
        store
            .failed_page(FfiPageOrder::OldestFirst, Some(page[0].id), 10)
            .unwrap()
            .is_empty(),
        "and nothing is newer"
    );
    assert!(matches!(
        store.failed_page(FfiPageOrder::NewestFirst, None, 0),
        Err(FfiError::BadInput { .. })
    ));
    assert!(matches!(
        store.failed_page(FfiPageOrder::OldestFirst, None, 501),
        Err(FfiError::BadInput { .. })
    ));

    // Sent again as it was, under the same id; the server refuses it again
    // and it is kept again.
    assert!(store.retry_failed(mutation.clone()).unwrap());
    signals.until("the second refusal", |seen| {
        (refusals(seen).len() == 2).then_some(())
    });
    signals.until_true("kept again", || store.failed_count().unwrap() == 1);
    assert_eq!(
        transacts_seen(&mock),
        vec![mutation.clone(), mutation.clone()]
    );

    assert!(store.discard_failed(mutation.clone()).unwrap());
    assert_eq!(store.failed_count().unwrap(), 0);
    assert!(
        !store.discard_failed(mutation.clone()).unwrap(),
        "it is gone"
    );
    assert!(
        !store.retry_failed(mutation.clone()).unwrap(),
        "nothing to send again"
    );
    assert!(
        !store.retry_failed(new_id()).unwrap(),
        "a write the store never refused"
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn refused_writes_are_paged_from_either_end() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        refuse_writes_touching: Some("bad".into()),
        ..Opts::default()
    }));
    let path = temp_store("refusal-pages");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    // Five refusals, one after the other, so their order is the order made.
    let mut made = Vec::new();
    for n in 0..5 {
        let mutation = new_id();
        let write = WriteBuffer::new()
            .update(
                "todos",
                &format!("bad-{n}"),
                &[("title", Value::from("refused"))],
            )
            .finish();
        store.transact(mutation.clone(), &write).unwrap();
        signals.until_true("the refusal is kept", || {
            store.failed_count().unwrap() == made.len() as u64 + 1
        });
        made.push(mutation);
    }

    let walk = |order: FfiPageOrder| -> Vec<String> {
        let (mut seen, mut from) = (Vec::new(), None);
        loop {
            let page = store.failed_page(order, from, 2).unwrap();
            if page.is_empty() {
                return seen;
            }
            assert!(page.len() <= 2);
            from = page.last().map(|refused| refused.id);
            seen.extend(page.into_iter().map(|refused| refused.mutation_id));
        }
    };
    assert_eq!(
        walk(FfiPageOrder::OldestFirst),
        made,
        "the order refused in"
    );
    let mut backwards = made.clone();
    backwards.reverse();
    assert_eq!(walk(FfiPageOrder::NewestFirst), backwards);
    store.close();
}

// ---------------------------------------------------------------------------
// Disconnected, and connected again
// ---------------------------------------------------------------------------

#[cfg(feature = "rust-socket")]
#[test]
fn a_store_disconnected_keeps_what_it_holds_and_connects_again() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("reconnect");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's row", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one")])
    });

    // The socket is closed when `disconnect` returns.
    store.disconnect().unwrap();
    let health = store.connection_health();
    assert_eq!(
        (health.state, health.is_open),
        (FfiConnectionState::Closed, false)
    );

    // A write made while disconnected is held, and shown by the
    // subscription made before.
    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update(
            "todos",
            &row,
            &[("title", Value::from("made while disconnected"))],
        )
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    assert_eq!(store.pending_count(), 1);
    mirror.pull(&store, subscription);
    assert!(
        mirror.rows.iter().any(|shown| shown.id == row),
        "the subscription lives on while disconnected"
    );

    // Several times the longest wait between attempts: no socket is made,
    // and the write is waiting, not given up.
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(
        mock.conn_count(),
        1,
        "a disconnected store does not reconnect"
    );
    assert_eq!(store.connection_health().state, FfiConnectionState::Closed);
    assert!(transacts_seen(&mock).is_empty());
    assert!(
        !signals
            .seen()
            .iter()
            .any(|signal| matches!(signal, Signal::Mutation(..))),
        "nothing is said of a write that is still waiting"
    );
    // Disconnecting twice is disconnecting once.
    store.disconnect().unwrap();

    // Connected again: the write is sent under its id, and the same
    // subscription is fed over the new socket.
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let answer = signals.until("the server's answer", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::Mutation(id, state) if *id == mutation => Some(state.clone()),
            _ => None,
        })
    });
    assert!(
        matches!(answer, FfiMutationState::Accepted { tx_id: Some(_) }),
        "{answer:?}"
    );
    assert_eq!(transacts_seen(&mock), vec![mutation.clone()]);
    assert_eq!(mock.conn_count(), 2);
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("a row sent over the second socket", || {
        mirror.pull(&store, subscription);
        mirror.titles().iter().any(|(id, _)| id == "t3")
    });
    store.close();
}

/// A host closes the connection before it goes away, and its next process, or
/// a copy of the file, finds everything the server had said by then: a write
/// it took is not one that waits.
///
/// Here another connection to the file keeps the store from writing just as
/// the server answers. The host hears of the answer at once, and the close
/// waits until the disk has it.
#[cfg(feature = "rust-socket")]
#[test]
fn what_the_server_said_is_on_disk_when_the_connection_is_closed() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    let path = temp_store("closed-with-it-all");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let taken = set_title(&store, &signals, &mock, "t1", 1);
    store.flush().unwrap();
    assert_eq!(outbox_on_disk(&path), vec![(taken.clone(), "pending".to_owned())]);

    let another = rusqlite::Connection::open(&path).unwrap();
    another.execute_batch("BEGIN IMMEDIATE").unwrap();
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    signals.until("the host hears that it was taken", |seen| accepted(seen, &taken));
    let lets_go = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        another.execute_batch("COMMIT").unwrap();
    });
    store.disconnect().unwrap();
    let waiting: Vec<_> = outbox_on_disk(&path)
        .into_iter()
        .filter(|(_, state)| state == "pending")
        .collect();
    lets_go.join().unwrap();
    assert_eq!(waiting, vec![], "the server took it before the close");
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_names_the_subscriptions_it_changed_and_each_is_ready_to_pull() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    mock.put("todos", "t1", json!({"title": "one"}));
    mock.put("notes", "n1", json!({"title": "a note"}));
    let path = temp_store("write-names");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let todos = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let notes = store.subscribe(json!({"notes": {}}).to_string()).unwrap();
    let (mut todo_rows, mut note_rows) = (Mirror::default(), Mirror::default());
    signals.until_true("both results", || {
        todo_rows.pull(&store, todos);
        note_rows.pull(&store, notes);
        todo_rows.titles() == pairs(&[("t1", "one")])
            && note_rows.titles() == pairs(&[("n1", "a note")])
    });

    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update("todos", &row, &[("title", Value::from("written here"))])
        .finish();
    let changed = store.transact(mutation, &write).unwrap();
    assert_eq!(changed, vec![todos], "the one query the write shows in");

    // No waiting and no signal: the row is there to pull the moment
    // `transact` has returned.
    let note_patches = note_rows.patches.len();
    todo_rows.pull(&store, todos);
    note_rows.pull(&store, notes);
    assert!(todo_rows.rows.iter().any(|shown| shown.id == row));
    assert_eq!(
        note_rows.patches.len(),
        note_patches,
        "the other query has nothing new"
    );

    // A write over both names both, lowest number first.
    let both = WriteBuffer::new()
        .update("todos", &new_id(), &[("title", Value::from("a"))])
        .update("notes", &new_id(), &[("title", Value::from("b"))])
        .finish();
    assert_eq!(store.transact(new_id(), &both).unwrap(), vec![todos, notes]);
    store.close();
}

// ---------------------------------------------------------------------------
// A Swift client's store, brought across
// ---------------------------------------------------------------------------

/// A store as the Swift client leaves one: two writes the server has not
/// answered, one it refused, one held aside. Written in no order: the
/// Swift client reads them by the time they were made.
fn swift_file(dir: &Path) -> PathBuf {
    use swift_store::{body, failure, insert, text, SWIFT_SCHEMA};
    let path = dir.join("swift.sqlite");
    let db = rusqlite::Connection::open(&path).expect("a new file");
    db.execute_batch(SWIFT_SCHEMA).unwrap();
    let refused = "Permission denied: not perms-pass?";
    for (id, status, made_at, delivery, message) in [
        (
            "m-3-refused",
            "failed",
            3000,
            Some("terminal"),
            Some(refused),
        ),
        ("m-2", "pending", 2000, None, None),
        ("m-1", "pending", 1000, None, None),
    ] {
        db.execute(
            "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, delivery_state, failure_message)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![id, status, made_at, delivery, message],
        )
        .unwrap();
        let extra = message
            .map(|message| failure("permission-denied", message))
            .unwrap_or_default();
        let stored = body(
            id,
            made_at,
            &[insert(&format!("e-{id}"), "todos/title", &text(id))],
            &extra,
        );
        db.execute(
            "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)",
            rusqlite::params![id, stored],
        )
        .unwrap();
    }
    db.execute_batch(
        r#"INSERT INTO instant_outbox_quarantined
             (quarantine_id, mutation_id, reason, quarantined_at_ms, created_at_ms, status, json, outbox_row_json, resolution)
           VALUES
             (1, 'q-held', 'no-preparation-receipt', 700, 500, 'pending', '{"id":"q-held"}', '{"mutation_id":"q-held"}', NULL);"#,
    )
    .unwrap();
    path
}

/// Every step the server was sent, in order, over every frame: the entity
/// it is on and the attribute it sets, by the server's id. (Writes waiting
/// together leave in one frame.)
fn steps_sent(mock: &Mock) -> Vec<(String, String)> {
    mock.frames_with_op("transact")
        .into_iter()
        .flat_map(|(_, frame)| frame["tx-steps"].as_array().cloned().unwrap_or_default())
        .map(|step| {
            let text = |at: usize| step[at].as_str().unwrap_or_default().to_owned();
            (text(1), text(2))
        })
        .collect()
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_swift_clients_store_comes_across_and_its_writes_are_sent_in_the_order_made() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("from-swift");
    let swift = swift_file(path.parent().unwrap());
    let as_it_was = std::fs::read(&swift).unwrap();
    let migrate = || {
        instant_ffi::migrate_from_swift_sqlite(
            swift.to_str().unwrap().to_owned(),
            path.to_str().unwrap().to_owned(),
            "app".to_owned(),
            mock.url(),
        )
    };

    let done = migrate().expect("the migration");
    assert!(!done.already_migrated);
    assert_eq!(
        (
            done.writes_found,
            done.found_pending,
            done.found_failed,
            done.found_quarantined
        ),
        (4, 2, 1, 1)
    );
    assert_eq!(
        (
            done.to_outbox,
            done.to_refused,
            done.to_quarantined,
            done.archived_only,
            done.already_held
        ),
        (2, 1, 1, 0, 0),
        "every write found went somewhere"
    );
    assert_eq!(done.archive_sha256.len(), 64);
    assert_eq!(
        std::fs::read(&swift).unwrap(),
        as_it_was,
        "the Swift file is the same bytes after"
    );

    // A second run reads and writes nothing, and says so.
    let again = migrate().expect("the second run");
    assert!(again.already_migrated);
    assert_eq!(again.archive_sha256, done.archive_sha256);
    assert_eq!((again.to_outbox, again.to_refused), (2, 1));

    // The store opens over what came across, before any connection.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(store.pending_count(), 2);
    assert_eq!(store.failed_count().unwrap(), 1);
    assert_eq!(store.quarantined_count().unwrap(), 1);
    let receipt = store
        .swift_migration()
        .unwrap()
        .expect("the store keeps the receipt");
    assert!(receipt.already_migrated);
    assert_eq!(receipt.archive_sha256, done.archive_sha256);
    let refused = store
        .failed_page(FfiPageOrder::OldestFirst, None, 10)
        .unwrap();
    assert_eq!(refused.len(), 1);
    assert_eq!(
        (refused[0].mutation_id.as_str(), refused[0].kind.as_str()),
        ("m-3-refused", "permission-denied")
    );

    // Connected: the two unanswered writes go out, the older first, their
    // attribute named by the server's id. The held one is never sent.
    store.connect().unwrap();
    signals.until_true("both writes are sent, in the order they were made", || {
        steps_sent(&mock)
            == vec![
                ("e-m-1".to_owned(), fake_server::attr_id("todos", "title")),
                ("e-m-2".to_owned(), fake_server::attr_id("todos", "title")),
            ]
    });
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    assert_eq!(store.quarantined_count().unwrap(), 1);
    assert_eq!(store.failed_count().unwrap(), 1);
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_swift_client_that_returns_is_handed_what_was_done_since_its_store_was_copied() {
    use instant_ffi::FfiStands;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"id": "t1", "title": "the server's"}));
    let path = temp_store("handed-back");
    let swift = swift_file(path.parent().unwrap());
    let [from, to] = [&swift, &path].map(|path| path.to_str().unwrap().to_owned());
    let hand_back = || {
        instant_ffi::hand_back(from.clone(), to.clone(), "app".to_owned(), mock.url()).expect("open the way back")
    };
    assert!(hand_back().is_none(), "nothing was copied");
    let copied = instant_ffi::migrate_from_swift_sqlite(from.clone(), to.clone(), "app".to_owned(), mock.url())
        .expect("the migration");

    // A session: the two writes that waited are taken, a row of the server's
    // comes, and one refused before is let go of.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let todos = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    store.connect().unwrap();
    signals.until_true("both writes are answered", || store.pending_count() == 0);
    let mut mirror = Mirror::default();
    signals.until_true("the server's row is shown", || {
        mirror.pull(&store, todos);
        mirror.titles().contains(&("t1".to_owned(), "the server's".to_owned()))
    });
    store.disconnect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Closed);
    // One made since, with no server to answer it.
    let made_here = new_id();
    let write = WriteBuffer::new().update("todos", "t2", &[("title", Value::from("waits"))]).finish();
    store.transact(made_here.clone(), &write).unwrap();
    let named = store.local_id("a name of this device's".to_owned()).unwrap();
    store.set_user(Some(json!({"id": "u1", "refresh_token": "token-1"}).to_string())).unwrap();
    store.flush().unwrap();
    store.close();

    let back = hand_back().expect("the store is the newer of the two");
    let about = back.about().unwrap();
    assert_eq!(about.mark, copied.migrated_at_ms.to_string());
    assert_eq!(about.taken, format!("taken-back {}", about.mark));
    assert_eq!((about.begun, about.all, about.signed_in_at_copy), (false, false, false));
    let user: serde_json::Value = serde_json::from_str(&about.user_json.expect("signed in since")).unwrap();
    assert_eq!(user["refresh_token"], "token-1");
    assert_eq!(back.local_ids().unwrap().get("a name of this device's"), Some(&named));

    let writes = back.writes().unwrap();
    let told: Vec<_> = writes.iter().map(|w| (w.mutation_id.as_str(), w.held_as.as_deref(), w.stands)).collect();
    assert_eq!(
        told,
        [
            (made_here.as_str(), None, FfiStands::Waiting),
            ("m-1", Some("pending"), FfiStands::Settled),
            ("m-2", Some("pending"), FfiStands::Settled),
        ],
        "not the refused one nor the one held aside: they are as that store holds them"
    );
    let body = back.write_body(made_here).unwrap().expect("it waits");
    assert!(body.steps.contains("waits") && body.answer.is_none() && body.created_at_ms == writes[0].created_at_ms);
    assert_eq!(back.refusal("m-1".to_owned()).unwrap(), None);

    let part = back.rows(None, 1_000).unwrap();
    assert_eq!(part.before, None);
    let titles = device_titles(&part.rows);
    assert_eq!(titles, pairs(&[("e-m-1", "m-1"), ("e-m-2", "m-2"), ("t1", "the server's")]));
    assert_eq!(device_titles(&back.entities(vec!["t1".into(), "t9".into()]).unwrap()), pairs(&[("t1", "the server's")]));
    assert_eq!(back.touched(None).unwrap(), ["t2"], "by the write that waits");
    let answers = back.answers().unwrap();
    assert_eq!(answers.iter().map(|answer| answer.query.as_str()).collect::<Vec<_>>(), [r#"{"todos":{}}"#]);
    let answer = back.answer_rows(answers[0].key.clone()).unwrap().expect("the last one is kept");
    assert_eq!(device_titles(&answer), pairs(&[("t1", "the server's")]));
    assert!(back.gone().unwrap().is_empty());
    let files = back.files(None, 100).unwrap();
    assert_eq!((files.changed, files.gone, files.after), (vec![], vec![], None));
    drop(back);

    // The Swift client used its file: the store is put aside at the next
    // copy, and the host is told which file it is and what waits in it.
    rusqlite::Connection::open(&swift)
        .unwrap()
        .execute("INSERT OR REPLACE INTO instant_sync_metadata VALUES ('store_revision', '99', 1)", [])
        .unwrap();
    assert!(hand_back().is_none(), "the file is the newer");
    let again = instant_ffi::migrate_from_swift_sqlite(from.clone(), to.clone(), "app".to_owned(), mock.url())
        .expect("the copy is made again");
    let aside = again.set_aside.expect("the store was put aside");
    assert_eq!((aside.waiting, aside.refused, aside.migrated_at_ms), (1, 0, copied.migrated_at_ms));
    assert_eq!(std::fs::metadata(path.with_file_name(&aside.file)).unwrap().len(), aside.bytes);
    assert_eq!(instant_ffi::taking_back_key(), "rust.taking-back");
}

#[test]
fn a_store_that_was_never_migrated_holds_nothing_aside_and_no_receipt() {
    let path = temp_store("never-migrated");
    let nowhere = "ws://127.0.0.1:9/runtime/session";
    let (store, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    assert_eq!(store.quarantined_count().unwrap(), 0);
    assert_eq!(store.swift_migration().unwrap(), None);
    assert!(matches!(
        instant_ffi::migrate_from_swift_sqlite(
            path.with_file_name("no-such.sqlite")
                .to_str()
                .unwrap()
                .to_owned(),
            path.with_file_name("other.sqlite")
                .to_str()
                .unwrap()
                .to_owned(),
            "app".to_owned(),
            nowhere.to_owned(),
        ),
        Err(FfiError::Store { .. })
    ));
    store.close();
}

// ---------------------------------------------------------------------------
// Rows from a trusted peer
// ---------------------------------------------------------------------------

fn line_key(n: u32) -> Vec<u8> {
    format!("e{n:05}").into_bytes()
}

fn rows_in(path: &Path, table: &str) -> i64 {
    read_only(path)
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn a_peers_frame_is_read_through_at_once_and_kept_when_asked() {
    use instant_client::persist::{OpenOptions, PeerDeltaBuilder, QueryMeta, Store};
    let path = temp_store("peer");
    let nowhere = "ws://127.0.0.1:9/runtime/session";
    let query = json!({"lines": {}});
    let asked = query.to_string();
    // The store holds a result of 100 entities at version 7, as a session
    // before left it.
    {
        let mut seeded = Store::open(&path, OpenOptions::default()).unwrap();
        let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
            .map(|n| (line_key(n), format!("line {n}").into_bytes()))
            .collect();
        let meta = QueryMeta {
            query: asked.clone(),
            version: Some(7),
            processed_tx_id: Some(1),
            whole_tx_id: None,
            page_info: None,
            aggregate: None,
        };
        seeded
            .write(|tx| {
                tx.save_query(
                    &instant_client::query_hash(&query),
                    &meta,
                    rows.iter().map(|(e, d)| (e.as_slice(), d.as_slice())),
                )
            })
            .unwrap();
    }
    let (store, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    assert_eq!(store.peer_version(asked.clone()).unwrap(), Some(7));
    assert!(matches!(
        store.peer_version("{\"never\":{}}".to_owned()),
        Err(FfiError::NotReady { .. })
    ));
    assert!(matches!(
        store.peer_version("not json".to_owned()),
        Err(FfiError::BadInput { .. })
    ));

    // A frame from version 7 to 8: one entity said again, one removed, two
    // new.
    let mut frame = PeerDeltaBuilder::new(7, 8);
    frame
        .upsert(&line_key(5), b"line 5, said again", false)
        .remove(&line_key(9))
        .upsert(&line_key(100), b"line 100", true)
        .upsert(&line_key(101), b"line 101", true);
    let frame = frame.build().unwrap();
    let applied = store.peer_lay_over(asked.clone(), &frame).unwrap();
    assert_eq!(
        (
            applied.rows,
            applied.added,
            applied.removed,
            applied.version,
            applied.frame_bytes
        ),
        (4, 2, 1, 8, frame.len() as u64)
    );

    // Read through the frame at once, with nothing written.
    let read = |store: &FfiStore| {
        assert_eq!(store.peer_version(asked.clone()).unwrap(), Some(8));
        assert_eq!(store.peer_count(asked.clone()).unwrap(), 101);
        let get = |n: u32| store.peer_get(asked.clone(), &line_key(n)).unwrap();
        assert_eq!(get(5).as_deref(), Some(&b"line 5, said again"[..]));
        assert_eq!(get(9), None, "removed by the frame");
        assert_eq!(get(4).as_deref(), Some(&b"line 4"[..]), "untouched");
        assert_eq!(get(100).as_deref(), Some(&b"line 100"[..]));
        let newest: Vec<Vec<u8>> = store
            .peer_newest(asked.clone(), 3)
            .unwrap()
            .into_iter()
            .map(|row| row.entity)
            .collect();
        assert_eq!(newest, vec![line_key(101), line_key(100), line_key(99)]);
    };
    read(&store);
    assert_eq!(rows_in(&path, "peer_segments"), 0, "laid over, not kept");

    // A frame made on another version, and a damaged one, change nothing.
    assert!(
        matches!(
            store.peer_lay_over(asked.clone(), &frame),
            Err(FfiError::BadInput { .. })
        ),
        "made on version 7, and the result is at 8"
    );
    let mut damaged = frame.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x40;
    assert!(matches!(
        store.peer_lay_over(asked.clone(), &damaged),
        Err(FfiError::BadInput { .. })
    ));
    read(&store);

    // Kept in one commit, once.
    assert_eq!(store.peer_keep(asked.clone()).unwrap(), 1);
    assert_eq!(store.peer_keep(asked.clone()).unwrap(), 0);
    assert_eq!(rows_in(&path, "peer_segments"), 1);
    read(&store);
    store.close();

    // The next launch reads the result with the frame over it.
    let (again, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    read(&again);
    again.close();
}

#[test]
fn a_host_that_owns_the_socket_carries_every_frame_both_ways() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    mock.put("todos", "t2", json!({"title": "two"}));
    let path = temp_store("host-socket");

    let signals = Arc::new(Recorder::default());
    let host = Host::new(&rt);
    let _ = signals.host.set(host.clone());
    let store = FfiStore::open(
        options(&path, &mock.url(), FfiTransportMode::HostTransport),
        signals.clone(),
    )
    .expect("open the store");
    let _ = host.store.set(Arc::downgrade(&store));
    host.pump();
    assert_eq!(mock.conn_count(), 0, "no socket before connect");

    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let first = signals.until("the host was asked for a socket", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::HostOpen(connection, uri) => Some((*connection, uri.clone())),
            _ => None,
        })
    });
    assert_eq!(
        first.1,
        mock.url(),
        "the host opens the address the store was given"
    );

    // Rows arrive as frames the host fed in.
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the two rows", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one"), ("t2", "two")])
    });

    // A write leaves as a frame the host drained and sent.
    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update("todos", &row, &[("title", Value::from("through the host"))])
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    let answer = signals.until("the server's answer", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::Mutation(id, state) if *id == mutation => Some(state.clone()),
            _ => None,
        })
    });
    assert!(
        matches!(answer, FfiMutationState::Accepted { tx_id: Some(_) }),
        "{answer:?}"
    );
    assert_eq!(transacts_seen(&mock), vec![mutation.clone()]);
    let telemetry = store.telemetry();
    assert!(
        telemetry.bytes_in > write.len() as u64,
        "frames were fed in: {telemetry:?}"
    );
    assert!(
        telemetry.bytes_out > 0,
        "frames were drained: {telemetry:?}"
    );
    assert_eq!(
        store.socket_totals(),
        FfiSocketTotals::default(),
        "a socket the host owns is the host's to count"
    );
    // What went over it is told by the kind of message all the same.
    let traffic = store.traffic();
    let once = |counts: &HashMap<String, FfiCarried>| {
        let mut names: Vec<_> = counts.iter().map(|(name, of)| (name.clone(), of.messages)).collect();
        names.sort();
        names
    };
    let named = |names: &[&str]| names.iter().map(|name| (name.to_string(), 1)).collect::<Vec<_>>();
    assert_eq!(once(&traffic.sent), named(&["add-query", "init", "transact"]));
    assert_eq!(once(&traffic.received), named(&["add-query-ok", "init-ok", "transact-ok"]));
    assert_eq!(once(&traffic.answers), named(&["todos"]));

    // The server cuts the socket: the host says so, is asked for another,
    // and the subscription lives on over it.
    mock.send(Ctl::CloseAll);
    let second = signals.until("the host was asked for a second socket", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::HostOpen(connection, _) if *connection != first.0 => Some(*connection),
            _ => None,
        })
    });
    assert!(
        second > first.0,
        "connections are numbered upward: {} then {second}",
        first.0
    );
    signals.until_true("authenticated over the second socket", || {
        mock.conn_count() == 2
            && store.connection_health().state == FfiConnectionState::Authenticated
    });
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("a row sent over the second socket", || {
        mirror.pull(&store, subscription);
        mirror.titles().iter().any(|(id, _)| id == "t3")
    });

    // A frame from the socket the client has left is dropped.
    assert!(!store.host_feed_frame(first.0, b"{\"op\":\"refresh-ok\"}"));
    assert!(
        !store.host_feed_frame(second, &[0xff, 0xfe]),
        "bytes that are not UTF-8 are no frame"
    );
    store.close();
}

/// A host that has a frame in memory of its own need not lend it for a
/// copy: it holds the frame, and the store reads it there until it is done.
#[test]
fn a_frame_the_host_holds_is_read_where_it_lies_and_let_go_when_it_is_read() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    mock.put("todos", "t2", json!({"title": "two"}));
    let path = temp_store("host-holds");

    let signals = Arc::new(Recorder::default());
    let host = Host::new(&rt);
    let holds = Arc::new(Holds::default());
    let _ = host.holds.set(holds.clone());
    let _ = signals.host.set(host.clone());
    let store = FfiStore::open(
        options(&path, &mock.url(), FfiTransportMode::HostTransport),
        signals.clone(),
    )
    .expect("open the store");
    let _ = host.store.set(Arc::downgrade(&store));
    host.pump();
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let connection = signals.until("the host was asked for a socket", |seen| {
        seen.iter().find_map(|signal| match signal {
            Signal::HostOpen(connection, _) => Some(*connection),
            _ => None,
        })
    });

    // Rows come out of frames the host held, the same rows as out of
    // frames it lends.
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the two rows", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "one"), ("t2", "two")])
    });
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::Refresh { only: vec![] });
    signals.until_true("a third row", || {
        mirror.pull(&store, subscription);
        mirror.titles().iter().any(|(id, _)| id == "t3")
    });
    assert!(
        holds.counts().0 >= 3,
        "frames were held: {:?}",
        holds.counts()
    );

    // A frame with no result in it is let go before the call returns: there
    // is nothing in it to read later.
    signals.until_true("the frames read so far were let go", || {
        let (held, let_go) = holds.counts();
        held == let_go
    });
    let (before, _) = holds.counts();
    assert!(
        holds.feed(&store, connection, b"[]"),
        "an empty batch is a frame"
    );
    assert_eq!(
        holds.counts(),
        (before + 1, before + 1),
        "held past the call"
    );

    // A frame that is refused is let go at once too: one of a socket the
    // client has left, and one that is not UTF-8.
    assert!(!holds.feed(&store, connection + 1, b"{\"op\":\"refresh-ok\"}"));
    assert!(
        !holds.feed(&store, connection, &[0xff, 0xfe]),
        "bytes that are not UTF-8 are no frame"
    );
    assert_eq!(
        holds.counts(),
        (before + 3, before + 3),
        "a refused frame was kept"
    );

    // A closed store holds nothing of the host's.
    store.close();
    drop(store);
    signals.until_true("every frame was let go", || {
        let (held, let_go) = holds.counts();
        held == let_go
    });
}

#[cfg(not(feature = "rust-socket"))]
#[test]
fn a_build_without_its_own_socket_opens_only_with_the_hosts() {
    let path = temp_store("no-socket");
    let signals = Arc::new(Recorder::default());
    let refused = FfiStore::open(
        options(
            &path,
            "ws://127.0.0.1:9/runtime/session",
            FfiTransportMode::RustSocket,
        ),
        signals,
    );
    assert!(matches!(refused, Err(FfiError::Unavailable { .. })));
}

// ---------------------------------------------------------------------------
// Compressed messages
// ---------------------------------------------------------------------------

/// A title with characters of one, two, three and four bytes.
fn wide_title(n: usize) -> String {
    format!("line {n}: \u{201c}it\u{2019}s d\u{e9}j\u{e0} vu\u{201d} \u{65e5}\u{672c}\u{8a9e} \u{1f600}")
}

/// What the relay counted, as the store counts it.
#[cfg(feature = "rust-socket")]
fn counted_by(relay: &Relay, compressed: bool) -> FfiSocketTotals {
    let read = |count: &std::sync::atomic::AtomicU64| count.load(Ordering::SeqCst);
    FfiSocketTotals {
        compressed,
        wire_bytes_in: read(&relay.seen.wire_to_client),
        wire_bytes_out: read(&relay.seen.wire_from_client),
        text_bytes_in: read(&relay.seen.text_to_client),
        text_bytes_out: read(&relay.seen.text_from_client),
    }
}

/// The server compresses each message for a client that asks. A store that
/// opens its own socket asks, unless it is told not to, and says what the
/// socket carried: a host can see that it pays for a tenth of the bytes.
#[cfg(feature = "rust-socket")]
#[test]
fn the_stores_own_socket_asks_for_compressed_messages_and_says_what_it_carried() {
    const ROWS: usize = 400;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    for n in 0..ROWS {
        mock.put(
            "todos",
            &format!("t{n:03}"),
            json!({"title": wide_title(n), "n": n}),
        );
    }
    let relay = rt.block_on(Relay::start(&mock.url(), Wire::agreeing()));
    let path = temp_store("compressed");
    let (store, signals) = open(options(&path, &relay.url(), FfiTransportMode::RustSocket));
    assert_eq!(
        store.socket_totals(),
        FfiSocketTotals::default(),
        "nothing is carried before connect"
    );

    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("every row", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == ROWS
    });
    let mut titles = mirror.titles();
    titles.sort();
    let written: Vec<(String, String)> = (0..ROWS)
        .map(|n| (format!("t{n:03}"), wide_title(n)))
        .collect();
    assert_eq!(titles, written, "every character as it was written");
    assert_eq!(
        *relay.seen.offers.lock().unwrap(),
        vec![Some("permessage-deflate".to_owned())],
        "the store asked, with no parameter"
    );

    // A write leaves compressed, and the server reads it as written.
    let (row, mutation) = (new_id(), new_id());
    let write = WriteBuffer::new()
        .update("todos", &row, &[("title", Value::from(wide_title(ROWS)))])
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    signals.until_true("the server has the write", || {
        transacts_seen(&mock) == vec![mutation.clone()]
    });
    let sent = mock.frames_with_op("transact")[0].1.to_string();
    assert!(
        sent.contains(&serde_json::to_string(&wide_title(ROWS)).unwrap()),
        "the server read another title: {sent}"
    );

    // The store's count is the relay's, to the byte.
    signals.until_true("the store counted what the relay did", || {
        store.socket_totals() == counted_by(&relay, true)
    });
    let totals = store.socket_totals();
    assert!(totals.compressed);
    assert!(
        totals.wire_bytes_in * 4 < totals.text_bytes_in,
        "rows that repeat each other take a quarter of their bytes at most: {totals:?}"
    );
    assert!(totals.text_bytes_out > 0 && totals.wire_bytes_out > 0);
    // And what the messages were adds up to it.
    let traffic = store.traffic();
    let bytes = |counts: &HashMap<String, FfiCarried>| counts.values().map(|of| of.bytes).sum::<u64>();
    assert_eq!((bytes(&traffic.received), bytes(&traffic.sent)), (totals.text_bytes_in, totals.text_bytes_out));
    assert!(traffic.answers["todos"].bytes * 10 > totals.text_bytes_in * 9, "the rows are most of it: {traffic:?}");
    let written = store.written();
    assert!(written["open"].pages > 0 && written.len() > 2, "{written:?}");
    assert_eq!(
        relay.seen.plain_from_client.load(Ordering::SeqCst),
        0,
        "every message of the store's was compressed"
    );
    assert_eq!(relay.seen.faults(), Vec::<String>::new());
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_store_told_not_to_compress_offers_nothing_and_reads_plain_frames() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    for n in 0..50 {
        mock.put(
            "todos",
            &format!("t{n:02}"),
            json!({"title": wide_title(n)}),
        );
    }
    let relay = rt.block_on(Relay::start(&mock.url(), Wire::agreeing()));
    let path = temp_store("not-compressed");
    let told = FfiOpenOptions {
        socket_compression: false,
        ..options(&path, &relay.url(), FfiTransportMode::RustSocket)
    };
    let (store, signals) = open(told);

    store.connect().unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("every row", || {
        mirror.pull(&store, subscription);
        mirror.rows.len() == 50
    });
    assert_eq!(
        *relay.seen.offers.lock().unwrap(),
        vec![None],
        "nothing was offered"
    );
    signals.until_true("the store counted what the relay did", || {
        store.socket_totals() == counted_by(&relay, false)
    });
    let totals = store.socket_totals();
    assert!(
        totals.wire_bytes_in > totals.text_bytes_in,
        "plain frames carry the text and their headers: {totals:?}"
    );
    assert_eq!(relay.seen.compressed_to_client.load(Ordering::SeqCst), 0);
    assert_eq!(relay.seen.compressed_from_client.load(Ordering::SeqCst), 0);
    assert_eq!(relay.seen.faults(), Vec::<String>::new());
    store.close();
}

// ---------------------------------------------------------------------------
// The host's file layer
// ---------------------------------------------------------------------------

/// The store goes through the file layer its host names: this one opens
/// nothing.
#[test]
fn a_store_goes_through_the_file_layer_its_host_names() {
    use rusqlite::ffi;
    unsafe extern "C" fn opens_nothing(
        _: *mut ffi::sqlite3_vfs,
        _: *const std::ffi::c_char,
        file: *mut ffi::sqlite3_file,
        _: std::ffi::c_int,
        _: *mut std::ffi::c_int,
    ) -> std::ffi::c_int {
        (*file).pMethods = std::ptr::null();
        ffi::SQLITE_CANTOPEN
    }
    unsafe {
        let mut layer = *ffi::sqlite3_vfs_find(std::ptr::null());
        layer.zName = c"opens nothing".as_ptr();
        layer.pNext = std::ptr::null_mut();
        layer.xOpen = Some(opens_nothing);
        assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(layer)), 0), ffi::SQLITE_OK);
    }
    let path = temp_store("hosts-layer");
    let through = |vfs: Option<&str>| {
        let nowhere = "ws://127.0.0.1:9/runtime/session";
        let named = FfiOpenOptions {
            sqlite_vfs: vfs.map(str::to_owned),
            ..options(&path, nowhere, FfiTransportMode::HostTransport)
        };
        FfiStore::open(named, Arc::new(Recorder::default())).map(|store| store.close())
    };
    assert!(matches!(through(Some("opens nothing")), Err(FfiError::Store { .. })));
    assert!(!path.exists());
    through(None).expect("SQLite's own");
    through(Some("nobody's")).expect("SQLite's own, for want of one of that name");
}

// ---------------------------------------------------------------------------
// Closing
// ---------------------------------------------------------------------------

#[test]
fn a_closed_store_refuses_and_its_file_opens_again() {
    let path = temp_store("closed");
    let nowhere = "ws://127.0.0.1:9/runtime/session";
    let (store, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    let subscription = store
        .subscribe("{\"todos\":{}}".to_owned())
        .expect("a subscription");
    assert!(matches!(
        store.subscribe("not json".to_owned()),
        Err(FfiError::BadInput { .. })
    ));
    assert!(matches!(
        store.subscribe("[]".to_owned()),
        Err(FfiError::BadInput { .. })
    ));

    store.close();
    assert!(matches!(
        store.subscribe("{\"todos\":{}}".to_owned()),
        Err(FfiError::Unavailable { .. })
    ));
    assert!(matches!(store.connect(), Err(FfiError::Unavailable { .. })));
    assert!(matches!(store.flush(), Err(FfiError::Unavailable { .. })));
    let mut out = [0u8; 64];
    assert_eq!(
        store.pull_patch(subscription, 0, 0, &mut out),
        0,
        "a closed store has nothing to pull"
    );
    // Closing twice is closing once.
    store.close();

    let (again, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    assert_eq!(again.pending_count(), 0);
    again.close();
}
// ---------------------------------------------------------------------------
// A host that was the Swift client: its device, its user, its writes
// ---------------------------------------------------------------------------

/// Operations as the Swift client codes them (`[InstantTripleOperation]`).
mod swift_ops {
    pub(crate) fn text(value: &str) -> String {
        format!(r#"{{"string":{{"_0":"{value}"}}}}"#)
    }

    fn triple(entity: &str, attribute: &str, value: &str) -> String {
        format!(
            r#"{{"attributeID":"{attribute}","entityID":"{entity}","txID":"t","txTime":{{"milliseconds":1}},"value":{value}}}"#
        )
    }

    pub(crate) fn insert(entity: &str, attribute: &str, value: &str) -> String {
        format!(
            r#"{{"insert":{{"_0":{}}}}}"#,
            triple(entity, attribute, value)
        )
    }

    pub(crate) fn merge(entity: &str, attribute: &str, value: &str) -> String {
        format!(
            r#"{{"merge":{{"_0":{}}}}}"#,
            triple(entity, attribute, value)
        )
    }

    pub(crate) fn retract(entity: &str, attribute: &str, value: &str) -> String {
        format!(
            r#"{{"retract":{{"_0":{}}}}}"#,
            triple(entity, attribute, value)
        )
    }

    pub(crate) fn missing(entity: &str, namespace: &str) -> String {
        format!(r#"{{"requireEntityMissing":{{"entityID":"{entity}","namespace":"{namespace}"}}}}"#)
    }

    pub(crate) fn exists(entity: &str, namespace: &str) -> String {
        format!(r#"{{"requireEntityExists":{{"entityID":"{entity}","namespace":"{namespace}"}}}}"#)
    }

    pub(crate) fn delete(entity: &str, namespace: &str) -> String {
        format!(
            r#"{{"deleteEntityInNamespace":{{"entityID":"{entity}","namespace":"{namespace}"}}}}"#
        )
    }

    pub(crate) fn insert_by(attribute: &str, of: &str, set: &str, value: &str) -> String {
        format!(
            r#"{{"insertByLookup":{{"entity":{{"attributeID":"{attribute}","value":{of}}},"attributeID":"{set}","value":{value},"txID":"t","txTime":{{"milliseconds":1}}}}}}"#
        )
    }

    pub(crate) fn rule_params(entity: &str, namespace: &str) -> String {
        format!(
            r#"{{"ruleParams":{{"entityID":"{entity}","namespace":"{namespace}","params":{{"object":{{"_0":{{"k":{{"string":{{"_0":"v"}}}}}}}}}}}}}}"#
        )
    }

    pub(crate) fn all(operations: &[String]) -> String {
        format!("[{}]", operations.join(","))
    }
}

/// The transaction a host heard that this write was accepted in.
fn accepted(seen: &[Signal], mutation: &str) -> Option<Option<i64>> {
    seen.iter().find_map(|signal| match signal {
        Signal::Mutation(id, FfiMutationState::Accepted { tx_id }) if id == mutation => Some(*tx_id),
        _ => None,
    })
}

/// Every transaction the server was sent, as its steps.
fn frames_of_steps(mock: &Mock) -> Vec<serde_json::Value> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| frame["tx-steps"].clone())
        .collect()
}

#[test]
fn the_device_keeps_one_id_for_a_name_on_every_launch() {
    let path = temp_store("local-id");
    let nowhere = "ws://127.0.0.1:9/runtime/session";
    let (store, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    let device = store.local_id("device".to_owned()).unwrap();
    assert_eq!(device.len(), 36, "a UUID: {device}");
    assert_eq!(store.local_id("device".to_owned()).unwrap(), device);
    let other = store.local_id("another".to_owned()).unwrap();
    assert_ne!(other, device);
    store.close();
    assert!(matches!(
        store.local_id("device".to_owned()),
        Err(FfiError::Unavailable { .. })
    ));

    let (again, _signals) = open(options(&path, nowhere, FfiTransportMode::HostTransport));
    assert_eq!(again.local_id("device".to_owned()).unwrap(), device);
    assert_eq!(again.local_id("another".to_owned()).unwrap(), other);
    again.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_as_the_swift_client_codes_it_is_sent_as_that_client_sends_it() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("stored-write");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the server's answer", || {
        mirror.pull(&store, subscription);
        mirror.version > 0
    });

    // A create, a merge, a retraction, a guarded update, a write addressed
    // by a lookup, rule parameters and a delete: one transaction each.
    let writes = [
        all(&[
            missing("e1", "todos"),
            insert("e1", "todos/id", &text("e1")),
            insert("e1", "todos/title", &text("made")),
        ]),
        all(&[merge(
            "e1",
            "todos/status",
            r#"{"json":{"_0":{"object":{"_0":{"done":{"bool":{"_0":true}}}}}}}"#,
        )]),
        all(&[retract(
            "e1",
            "todos/n",
            r#"{"number":{"_0":0.008567385895756813}}"#,
        )]),
        all(&[
            exists("e1", "todos"),
            insert("e1", "todos/title", &text("changed")),
        ]),
        all(&[insert_by(
            "todos/title",
            &text("changed"),
            "todos/status",
            &text("found"),
        )]),
        all(&[
            rule_params("e1", "todos"),
            insert("e1", "todos/n", r#"{"number":{"_0":7}}"#),
        ]),
        all(&[delete("e1", "todos")]),
    ];
    let mut ids = Vec::new();
    for write in &writes {
        let id = new_id();
        store.transact_stored(id.clone(), write.clone(), None).unwrap();
        // Writes waiting together leave in one frame: each is answered
        // before the next is made, so each is a frame of its own.
        signals.until_true("the write is answered", || store.pending_count() == 0);
        ids.push(id);
    }
    assert_eq!(
        transacts_seen(&mock),
        ids,
        "each under the id the host made, in order"
    );

    let (id, title, status, n) = (
        fake_server::attr_id("todos", "id"),
        fake_server::attr_id("todos", "title"),
        fake_server::attr_id("todos", "status"),
        fake_server::attr_id("todos", "n"),
    );
    let sent = frames_of_steps(&mock);
    assert_eq!(
        sent,
        vec![
            json!([["add-triple", "e1", id, "e1", {"mode": "create"}], ["add-triple", "e1", title, "made", {"mode": "create"}]]),
            json!([["deep-merge-triple", "e1", status, {"done": true}]]),
            json!([["retract-triple", "e1", n, 0.008567385895756813]]),
            json!([["add-triple", "e1", title, "changed", {"mode": "update"}]]),
            json!([["add-triple", [title, "changed"], status, "found"]]),
            json!([["rule-params", "e1", "todos", {"k": "v"}], ["add-triple", "e1", n, 7]]),
            json!([["delete-entity", "e1", "todos"]]),
        ],
        "every attribute by the server's id, as the Swift client sends it"
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_made_before_the_first_connection_waits_and_is_sent_when_one_opens() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("before-connecting");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));

    // No catalog yet: a write given as chunks cannot be built.
    let chunks = WriteBuffer::new()
        .update("todos", "t0", &[("title", Value::from("chunks"))])
        .finish();
    assert!(matches!(
        store.transact(new_id(), &chunks),
        Err(FfiError::NotReady { .. })
    ));

    // One coded as the Swift client codes it names its attributes, and
    // needs none.
    let (first, second) = (new_id(), new_id());
    store
        .transact_stored(
            first.clone(),
            all(&[
                missing("t1", "todos"),
                insert("t1", "todos/title", &text("offline")),
            ]),
            None,
        )
        .unwrap();
    store
        .transact_stored(
            second.clone(),
            all(&[merge("t1", "todos/status", &text("kept"))]),
            None,
        )
        .unwrap();
    assert_eq!(store.pending_count(), 2);
    assert_eq!(
        outbox_on_disk(&path),
        vec![
            (first.clone(), "pending".to_owned()),
            (second.clone(), "pending".to_owned())
        ]
    );
    assert!(
        matches!(
            store.transact_stored(first.clone(), all(&[delete("t1", "todos")]), None),
            Err(FfiError::Store { .. })
        ),
        "an id is one write's"
    );
    assert!(matches!(
        store.transact_stored(new_id(), "not json".to_owned(), None),
        Err(FfiError::BadInput { .. })
    ));
    assert!(matches!(
        store.transact_stored(new_id(), r#"[{"teleport":{}}]"#.to_owned(), None),
        Err(FfiError::BadInput { .. })
    ));
    assert_eq!(
        store.pending_count(),
        2,
        "a write that could not be read kept nothing"
    );

    // The process ends before any connection; the next one connects.
    store.close();
    drop(store);
    drop(signals);
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(store.pending_count(), 2);
    assert!(transacts_seen(&mock).is_empty());
    store.connect().unwrap();
    signals.until_true("both are answered", || store.pending_count() == 0);
    let (title, status) = (
        fake_server::attr_id("todos", "title"),
        fake_server::attr_id("todos", "status"),
    );
    // Writes waiting together leave in one frame, in the order made.
    let steps: Vec<serde_json::Value> = frames_of_steps(&mock)
        .into_iter()
        .flat_map(|frame| frame.as_array().cloned().unwrap_or_default())
        .collect();
    assert_eq!(
        steps,
        vec![
            json!(["add-triple", "t1", title, "offline", {"mode": "create"}]),
            json!(["deep-merge-triple", "t1", status, "kept"]),
        ]
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_write_keeps_what_the_host_made_it_from_until_it_is_done_with() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        refuse_writes_touching: Some("bad".into()),
        ..Opts::default()
    }));
    let path = temp_store("host-body");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let bodies = || rows_in(&path, "host_bodies");

    // Refused: the write is listed with the text the host made it from.
    let refused = new_id();
    let refused_ops = all(&[
        missing("bad-1", "todos"),
        merge("bad-1", "todos/title", &text("refused")),
    ]);
    store
        .transact_stored(refused.clone(), refused_ops.clone(), None)
        .unwrap();
    signals.until_true("the refusal is kept", || {
        store.failed_count().unwrap() == 1 && store.pending_count() == 0
    });
    let body = store
        .write_body(refused.clone())
        .unwrap()
        .expect("a refused write");
    assert_eq!(
        body.operations.as_deref(),
        Some(refused_ops.as_str()),
        "the host's text, as it was"
    );
    assert_eq!(body.answer, Some(FfiWriteAnswer::Refused));
    let steps: serde_json::Value = serde_json::from_str(&body.steps).unwrap();
    assert_eq!(
        steps,
        json!([["deep-merge-triple", "bad-1", "todos/title", "refused", {"mode": "create"}]]),
        "its steps name each attribute as a host names it"
    );
    assert_eq!(
        store.write_body(new_id()).unwrap(),
        None,
        "a write the store does not hold"
    );
    assert_eq!(bodies(), 1);

    // Sent again and refused again, it still has it; discarded, it is gone.
    assert!(store.retry_failed(refused.clone()).unwrap());
    signals.until("the second refusal", |seen| {
        (seen
            .iter()
            .filter(|signal| matches!(signal, Signal::Mutation(id, FfiMutationState::Refused { .. }) if *id == refused))
            .count()
            == 2)
            .then_some(())
    });
    signals.until_true("kept again", || store.failed_count().unwrap() == 1);
    assert_eq!(
        store
            .write_body(refused.clone())
            .unwrap()
            .and_then(|b| b.operations)
            .as_deref(),
        Some(refused_ops.as_str())
    );
    assert!(store.discard_failed(refused.clone()).unwrap());
    assert_eq!(store.write_body(refused.clone()).unwrap(), None);
    assert_eq!(bodies(), 0);

    // Waiting, with no connection: listed oldest first, each with what it
    // was made from.
    store.disconnect().unwrap();
    let (waiting, plain) = (new_id(), new_id());
    let waiting_ops = all(&[
        exists("ok-1", "todos"),
        insert("ok-1", "todos/title", &text("waits")),
    ]);
    store
        .transact_stored(waiting.clone(), waiting_ops.clone(), None)
        .unwrap();
    let chunks = WriteBuffer::new()
        .update("todos", "ok-2", &[("title", Value::from("chunks"))])
        .finish();
    store.transact(plain.clone(), &chunks).unwrap();
    let line = store.pending_writes(vec![], None).unwrap();
    assert_eq!(
        line.iter()
            .map(|w| w.mutation_id.as_str())
            .collect::<Vec<_>>(),
        vec![waiting.as_str(), plain.as_str()]
    );
    assert!(line.iter().all(|w| w.created_at_ms > 0));
    assert_eq!(store.pending_writes(vec!["ok-2".into()], None).unwrap(), line[1..], "those that name an entity");
    let body = store
        .write_body(waiting.clone())
        .unwrap()
        .expect("a waiting write");
    assert_eq!(body.operations.as_deref(), Some(waiting_ops.as_str()));
    assert_eq!(body.answer, None);
    // A write made of chunks has only its steps.
    let body = store
        .write_body(plain.clone())
        .unwrap()
        .expect("a waiting write");
    assert_eq!(body.operations, None);
    let steps: serde_json::Value = serde_json::from_str(&body.steps).unwrap();
    assert!(
        steps
            .as_array()
            .unwrap()
            .contains(&json!(["add-triple", "ok-2", "todos/title", "chunks"])),
        "{steps}"
    );
    assert_eq!(bodies(), 0, "a waiting write has it in its own row");
    // A page of them is one call: in the order asked, with a place for each.
    let one = |id: &str| store.write_body(id.to_owned()).unwrap();
    assert_eq!(
        store.write_bodies(vec![plain.clone(), new_id(), waiting.clone()]).unwrap(),
        [one(&plain), None, one(&waiting)]
    );

    // Accepted: it is kept, and says so, until the answer of an open list has
    // come to it. Then nothing is.
    store.connect().unwrap();
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    store.flush().unwrap();
    let body = store.write_body(waiting.clone()).unwrap().expect("no list has it yet");
    assert_eq!(body.operations.as_deref(), Some(waiting_ops.as_str()));
    assert!(matches!(body.answer, Some(FfiWriteAnswer::Accepted { tx_id: Some(_) })), "{:?}", body.answer);
    store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    signals.until_true("the list is asked for", || !mock.frames_with_op("add-query").is_empty());
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id: i64::MAX });
    signals.until_true("nothing is kept of a write that is done", || {
        store.flush().unwrap();
        outbox_on_disk(&path).is_empty()
    });
    assert_eq!(store.write_body(waiting.clone()).unwrap(), None);
    store.close();
}

/// Lines a host kept for itself and writes later, each made when it was
/// spoken; and a title typed in twice, of which the server needs one.
#[cfg(feature = "rust-socket")]
#[test]
fn a_host_says_when_a_write_was_made_and_hears_what_came_of_each() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("made-when");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    store.disconnect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Closed);

    let titled = |todo: &str, title: &str| {
        all(&[insert(todo, "todos/id", &text(todo)), insert(todo, "todos/title", &text(title))])
    };
    let spoken_at = |minute: i64| Some(1_790_000_000_000 + minute * 60_000);
    let made = |todo: &str, title: &str, at: Option<i64>| {
        let mutation = new_id();
        store.transact_stored(mutation.clone(), titled(todo, title), at).unwrap();
        mutation
    };
    let second = made("t2", "two", spoken_at(2));
    let first = made("t1", "one", spoken_at(1));
    let draft = made("t3", "a draft", None);
    let last = made("t3", "the title", None);
    let line = store.pending_writes(vec![], None).unwrap();
    let listed: Vec<&String> = line.iter().map(|write| &write.mutation_id).collect();
    assert_eq!(listed, [&first, &second, &last], "in the order made, the draft's place taken");
    assert_eq!(line[0].created_at_ms, spoken_at(1).unwrap());
    assert_eq!(store.pending_writes(vec![], Some(2)).unwrap(), line[..2]);

    store.connect().unwrap();
    signals.until_true("the outbox is answered", || store.pending_count() == 0);
    for mutation in [&first, &second, &draft, &last] {
        signals.until("the host is told of each", |seen| accepted(seen, mutation).map(|_| ()));
    }
    let seen = signals.seen();
    assert_eq!(accepted(&seen, &draft), accepted(&seen, &last), "one answer for the two");
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_host_takes_back_a_write_no_server_was_given_and_is_told_so() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"id": "t1", "title": "the server's"}));
    let path = temp_store("taken-back");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let mut mirror = Mirror::default();
    let titled = |title: &str| vec![("t1".to_owned(), title.to_owned())];
    let todos = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    store.connect().unwrap();
    signals.until_true("the server's row is shown", || {
        mirror.pull(&store, todos);
        mirror.titles() == titled("the server's")
    });
    store.disconnect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Closed);

    let mistake = new_id();
    let chunks = WriteBuffer::new().update("todos", "t1", &[("title", Value::from("a mistake"))]).finish();
    assert_eq!(store.transact(mistake.clone(), &chunks).unwrap(), [todos]);
    mirror.pull(&store, todos);
    assert_eq!(mirror.titles(), titled("a mistake"));
    assert!(!store.pending_writes(vec!["t1".into()], None).unwrap()[0].offered);

    let done = store.discard_pending(vec![mistake.clone(), new_id()]).unwrap();
    assert_eq!((done.discarded, done.kept), (vec![mistake.clone()], vec![]));
    assert_eq!(done.changed, [todos], "and the row is ready to be pulled now");
    mirror.pull(&store, todos);
    assert_eq!(mirror.titles(), titled("the server's"));
    assert_eq!(store.pending_count(), 0);
    assert!(outbox_on_disk(&path).is_empty());
    signals.until("the host is told", |heard| {
        heard.contains(&Signal::Mutation(mistake.clone(), FfiMutationState::TakenBack)).then_some(())
    });
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    store.flush().unwrap();
    assert!(mock.frames_with_op("transact").is_empty(), "it is never sent");
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_refusal_brought_from_a_swift_store_has_the_body_that_store_held() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("migrated-body");
    let swift = swift_file(path.parent().unwrap());
    instant_ffi::migrate_from_swift_sqlite(
        swift.to_str().unwrap().to_owned(),
        path.to_str().unwrap().to_owned(),
        "app".to_owned(),
        mock.url(),
    )
    .expect("the migration");
    let (store, _signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let body = store
        .write_body("m-3-refused".to_owned())
        .unwrap()
        .expect("the refusal that came across");
    assert_eq!(body.answer, Some(FfiWriteAnswer::Refused));
    let operations: serde_json::Value =
        serde_json::from_str(body.operations.as_deref().expect("the Swift store's body")).unwrap();
    assert_eq!(
        operations["transaction"]["operations"][0]["insert"]["_0"]["attributeID"], "todos/title",
        "the whole write as the Swift client stored it: {operations}"
    );
    let waiting = store
        .write_body("m-1".to_owned())
        .unwrap()
        .expect("a waiting write");
    assert_eq!(waiting.answer, None);
    assert!(waiting
        .operations
        .is_some_and(|text| text.contains("\"transaction\"")));
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn the_signed_in_user_is_kept_changed_and_removed() {
    let rt = runtime();
    let path = temp_store("user");
    let tokens = |mock: &Mock| -> Vec<Option<String>> {
        mock.frames_with_op("init")
            .into_iter()
            .map(|(_, frame)| {
                frame
                    .get("refresh-token")
                    .and_then(|t| t.as_str())
                    .map(String::from)
            })
            .collect()
    };
    let kept = |store: &FfiStore| -> Option<serde_json::Value> {
        store
            .stored_user()
            .unwrap()
            .map(|text| serde_json::from_str(&text).expect("the user is JSON"))
    };
    // A server that names `user` as the one a session's token belongs to.
    let serving = |at: Option<std::net::SocketAddr>, user: Option<serde_json::Value>| {
        let opts = Opts {
            user,
            ..Opts::default()
        };
        match at {
            Some(at) => rt.block_on(Mock::start_at(at, opts)),
            None => rt.block_on(Mock::start(opts)),
        }
    };
    let gone = |mock: &Mock| {
        rt.block_on(mock.stop_listening());
        mock.send(Ctl::CloseAll);
    };

    let first =
        json!({"id": "u1", "refresh_token": "token-1", "email": "a@example.com", "isGuest": false});
    let mock = serving(None, Some(first.clone()));
    let addr = mock.addr;
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(kept(&store), None, "nobody yet");
    assert!(matches!(
        store.set_user(Some("not json".to_owned())),
        Err(FfiError::BadInput { .. })
    ));

    // Signed in before any connection: kept at once, and the first session
    // opens as that user.
    store.set_user(Some(first.to_string())).unwrap();
    assert_eq!(kept(&store), Some(first.clone()));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    assert_eq!(tokens(&mock), vec![Some("token-1".to_owned())]);
    store.close();
    drop(store);

    // The next process is that user without being told.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(kept(&store), Some(first.clone()));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    assert_eq!(
        tokens(&mock).last().cloned().flatten().as_deref(),
        Some("token-1")
    );

    // Another user signs in: kept at once, and a session opens as them.
    gone(&mock);
    let second = json!({"id": "u2", "refresh_token": "token-2", "isGuest": true});
    let mock = serving(Some(addr), Some(second.clone()));
    store.set_user(Some(second.to_string())).unwrap();
    assert_eq!(kept(&store), Some(second.clone()));
    signals.until_true("a session as the second user", || {
        tokens(&mock).last().cloned().flatten().as_deref() == Some("token-2")
            && store.connection_health().state == FfiConnectionState::Authenticated
    });
    assert_eq!(kept(&store), Some(second.clone()));

    // Signed out: nobody is kept, and the next session carries no token.
    gone(&mock);
    let mock = serving(Some(addr), None);
    store.set_user(None).unwrap();
    assert_eq!(kept(&store), None);
    signals.until_true("a session as nobody", || {
        tokens(&mock).last() == Some(&None)
            && store.connection_health().state == FfiConnectionState::Authenticated
    });
    assert_eq!(kept(&store), None);
    store.close();
    drop(store);
    let (store, _signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    assert_eq!(kept(&store), None, "and the next process is nobody");
    store.close();
}

// ---------------------------------------------------------------------------
// A query the server has not answered
// ---------------------------------------------------------------------------

/// What every row shows of itself and one more field.
fn shown(mirror: &Mirror, name: &str) -> Vec<(String, String)> {
    let mut shown: Vec<(String, String)> = mirror
        .rows
        .iter()
        .map(|row| (row.id.clone(), text_of(row, name)))
        .collect();
    shown.sort();
    shown
}

/// Whether the newest patch pulled says its rows are the server's.
fn from_server(mirror: &Mirror) -> bool {
    mirror.patches.last().expect("a patch").from_server
}

/// Whether the newest patch pulled says no server ever answered its query:
/// the rows are this device's unanswered writes, over nothing.
fn device_only(mirror: &Mirror) -> bool {
    mirror.patches.last().expect("a patch").device_only
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_query_the_server_has_not_answered_shows_what_this_device_wrote() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    mock.put("todos", "t9", json!({"title": "the server's"}));
    let path = temp_store("local-answers");
    let local = || FfiOpenOptions {
        local_answers: true,
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    };

    // One session, so that the store holds the server's catalog. It asks
    // for nothing: the store holds no result of any query.
    let (store, signals) = open(local());
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    store.close();
    drop(store);
    drop(signals);

    // The next process never connects. What it writes is what its queries
    // show, said not to be the server's.
    let (store, signals) = open(local());
    store
        .transact_stored(
            new_id(),
            all(&[
                insert("t1", "todos/id", &text("t1")),
                insert("t1", "todos/title", &text("written offline")),
            ]),
            None,
        )
        .unwrap();
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the row written offline", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "written offline")])
    });
    assert!(!from_server(&mirror), "no server has said these rows");
    assert!(device_only(&mirror), "nor did one in an earlier session");

    // A query with nothing written for it shows no row, and says so at once.
    let notes = store.subscribe(json!({"notes": {}}).to_string()).unwrap();
    let mut none = Mirror::default();
    signals.until_true("an answer with no row", || {
        none.pull(&store, notes);
        !none.patches.is_empty()
    });
    assert!(none.rows.is_empty() && none.failure.is_none() && !from_server(&none));

    // A later write changes the rows shown.
    store
        .transact_stored(
            new_id(),
            all(&[merge("t1", "todos/title", &text("written again"))]),
            None,
        )
        .unwrap();
    signals.until_true("the row as it was last written", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "written again")])
    });
    assert!(!from_server(&mirror));
    assert!(mock.frames_with_op("add-query").is_empty());

    // Connected, the query is asked like any other, and the server's rows
    // take the place of none, under the writes it has not answered.
    store.connect().unwrap();
    signals.until_true("the server's row and this device's", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "written again"), ("t9", "the server's")])
    });
    assert!(from_server(&mirror));
    assert_eq!(
        store.pending_count(),
        2,
        "both writes still wait for their answer"
    );
    let asked: Vec<serde_json::Value> = mock
        .frames_with_op("add-query")
        .into_iter()
        .map(|(_, frame)| frame["q"].clone())
        .collect();
    assert!(
        asked.contains(&json!({"todos": {}})) && asked.contains(&json!({"notes": {}})),
        "a query answered here is still asked of the server: {asked:?}"
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_store_that_never_connected_shows_its_writes_by_the_attributes_the_host_declared() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    mock.put("todos", "t9", json!({"title": "the server's"}));
    let path = temp_store("declared-attrs");
    // As a host that names each attribute `namespace/name` declares them.
    // `todos/status` is the server's too, and this host did not declare it.
    let declared = json!([
        {"id": "todos/id", "forward-identity": ["todos/id", "todos", "id"],
         "value-type": "blob", "cardinality": "one", "unique?": true, "index?": true},
        {"id": "todos/title", "forward-identity": ["todos/title", "todos", "title"],
         "value-type": "blob", "cardinality": "one"},
    ]);
    let (store, signals) = open(FfiOpenOptions {
        local_answers: true,
        declared_attrs: Some(declared.to_string()),
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    });

    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("an answer with no row", || {
        mirror.pull(&store, subscription);
        !mirror.patches.is_empty()
    });
    assert!(mirror.rows.is_empty() && !from_server(&mirror) && device_only(&mirror));

    store
        .transact_stored(
            new_id(),
            all(&[
                insert("t1", "todos/id", &text("t1")),
                insert("t1", "todos/title", &text("never connected")),
            ]),
            None,
        )
        .unwrap();
    // One that names an attribute the host did not declare shows nothing of
    // itself, and is kept to be sent.
    store
        .transact_stored(
            new_id(),
            all(&[insert("t1", "todos/status", &text("kept"))]),
            None,
        )
        .unwrap();
    signals.until_true("the row written before any connection", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "never connected")])
    });
    assert!(!from_server(&mirror));
    assert_eq!(
        shown(&mirror, "status"),
        vec![("t1".to_owned(), "None".to_owned())],
        "nothing is shown of an attribute the host did not declare"
    );
    assert_eq!(store.pending_count(), 2);

    // The first session names both writes by the server's ids, and its
    // answer is shown under them.
    store.connect().unwrap();
    signals.until_true("the server's row and this device's", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "never connected"), ("t9", "the server's")])
            && shown(&mirror, "status").contains(&("t1".to_owned(), "kept".to_owned()))
    });
    assert!(from_server(&mirror) && !device_only(&mirror));
    let steps = || -> Vec<serde_json::Value> {
        frames_of_steps(&mock)
            .into_iter()
            .flat_map(|frame| frame.as_array().cloned().unwrap_or_default())
            .collect()
    };
    signals.until_true("both writes are sent", || steps().len() == 3);
    assert_eq!(
        steps(),
        vec![
            json!([
                "add-triple",
                "t1",
                fake_server::attr_id("todos", "id"),
                "t1"
            ]),
            json!([
                "add-triple",
                "t1",
                fake_server::attr_id("todos", "title"),
                "never connected"
            ]),
            json!([
                "add-triple",
                "t1",
                fake_server::attr_id("todos", "status"),
                "kept"
            ]),
        ]
    );
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_store_not_asked_to_answer_here_shows_nothing_until_the_server_answers() {
    use swift_ops::*;
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("no-local-answers");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    store.close();
    drop(store);
    drop(signals);

    let (store, _signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let subscription = store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    store
        .transact_stored(
            new_id(),
            all(&[
                insert("t1", "todos/id", &text("t1")),
                insert("t1", "todos/title", &text("written offline")),
            ]),
            None,
        )
        .unwrap();
    // The write is held and the query registered when those two return.
    assert_eq!(store.pending_count(), 1);
    assert_eq!(
        store.pull_patch(subscription, 0, 0, &mut [0u8; 64]),
        0,
        "nothing to show for a query no server has answered"
    );
    store.close();
}

// ---------------------------------------------------------------------------
// Refusals a later write has covered
// ---------------------------------------------------------------------------

/// Set one todo's title, and wait until the server holds the write: the
/// `sent`th it was sent in this test.
#[cfg(feature = "rust-socket")]
fn set_title(store: &FfiStore, signals: &Recorder, mock: &Mock, todo: &str, sent: usize) -> String {
    let mutation = new_id();
    let write = WriteBuffer::new()
        .update("todos", todo, &[("title", Value::from("a title"))])
        .finish();
    store.transact(mutation.clone(), &write).unwrap();
    signals.until_true("the server holds the write", || {
        transacts_seen(mock).len() == sent
    });
    mutation
}

/// What the client says of its own work is said to nobody in a process that
/// is not Rust's, unless its host hears it.
#[cfg(feature = "rust-socket")]
#[test]
fn what_the_client_says_reaches_its_host() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("says");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    // The server answers what nobody asked. A thread of the client's reads it.
    mock.send(Ctl::SendRaw(json!({
        "op": "error",
        "status": 400,
        "type": "validation-failed",
        "message": "no such thing",
        "client-event-id": "nobodys",
    })));
    let line = signals.until("the client says so", |seen| {
        said(seen, |line| line.message.contains("nobodys")).first().map(|line| (*line).clone())
    });
    assert_eq!(line.level, FfiLogLevel::Warning);
    assert_eq!(line.event, None);
    assert!(line.message.contains("no such thing"), "{line:?}");
    assert!(line.file.is_some_and(|file| file.ends_with("reactor.rs")));
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_store_asked_to_lets_go_of_each_refusal_a_later_accepted_write_covers() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    let path = temp_store("retire-covered");
    let refusals = |store: &FfiStore| -> Vec<(String, bool)> {
        store
            .failed_page(FfiPageOrder::OldestFirst, None, 10)
            .unwrap()
            .into_iter()
            .map(|refused| (refused.mutation_id, refused.superseded))
            .collect()
    };

    // Not asked to: a refusal a later accepted write covers is marked, and
    // stays.
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let refused = set_title(&store, &signals, &mock, "t1", 1);
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    signals.until_true("the refusal is kept", || store.failed_count().unwrap() == 1);
    set_title(&store, &signals, &mock, "t1", 2);
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    signals.until_true("the later write covers it", || {
        refusals(&store) == vec![(refused.clone(), true)]
    });
    store.close();
    drop(store);
    drop(signals);

    // Asked to at the next launch: the one already covered is gone when the
    // store is open.
    let (store, signals) = open(FfiOpenOptions {
        retire_superseded_refusals: true,
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    });
    assert_eq!(store.failed_count().unwrap(), 0);
    assert_eq!(refusals(&store), vec![]);
    // Its host is told which, for its log: the only trace that is left of it.
    let let_go = |seen: &[Signal]| -> Vec<String> {
        said(seen, |line| line.event.as_deref() == Some("outbox.mutation.retired"))
            .into_iter()
            .inspect(|line| assert_eq!(line.level, FfiLogLevel::Notice))
            .map(|line| line.fields["mutation_ids"].clone())
            .collect()
    };
    assert_eq!(let_go(&signals.seen()), [refused.clone()], "said while the store opened");

    // From then on each goes when the write that covers it is accepted. One
    // nothing covers is the only copy of what was written, and stays.
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    let alone = set_title(&store, &signals, &mock, "t2", 3);
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    signals.until_true("the refusal is kept", || store.failed_count().unwrap() == 1);
    let overtaken = set_title(&store, &signals, &mock, "t3", 4);
    mock.send(Ctl::ReplyTransact { idx: 1, ok: false });
    signals.until_true("and the next", || store.failed_count().unwrap() == 2);
    let covering = set_title(&store, &signals, &mock, "t3", 5);
    mock.send(Ctl::ReplyTransact { idx: 2, ok: true });
    signals.until("the covering write is accepted", |seen| {
        seen.iter()
            .any(|signal| {
                matches!(signal, Signal::Mutation(id, FfiMutationState::Accepted { .. }) if *id == covering)
            })
            .then_some(())
    });
    assert_eq!(refusals(&store), vec![(alone, false)]);
    assert_eq!(store.failed_count().unwrap(), 1);
    let both = signals.until("said by the store's own thread", |seen| Some(let_go(seen)).filter(|gone| gone.len() > 1));
    assert_eq!(both, [refused, overtaken]);
    store.close();
}

/// A refused write lost nothing when the server itself holds what it wrote:
/// a result the server sent after the write was made states the same value.
///
/// ```text
///   write t1.title = "one" ──▶ server says t1.title = "one" ──▶ refused   covered
///   write t2.title = "two" ──▶ refused ──▶ server says t2.title = "two"   covered
///   write t3.title = "three" ─▶ server says t3.title = "other"            still the only copy
/// ```
#[cfg(feature = "rust-socket")]
#[test]
fn a_refusal_is_covered_once_the_server_itself_shows_what_it_wrote() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    }));
    let path = temp_store("covered-by-the-server");
    let refusals = |store: &FfiStore| -> Vec<(String, bool)> {
        store
            .failed_page(FfiPageOrder::OldestFirst, None, 10)
            .unwrap()
            .into_iter()
            .map(|refused| (refused.mutation_id, refused.superseded))
            .collect()
    };
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);
    store.subscribe(json!({"todos": {}}).to_string()).unwrap();
    signals.until_true("the query was asked", || !mock.frames_with_op("add-query").is_empty());
    let q = mock.frames_with_op("add-query")[0].1["q"].clone();

    let write = |todo: &str, title: &str, sent: usize| -> String {
        let mutation = new_id();
        let steps = WriteBuffer::new()
            .update("todos", todo, &[("title", Value::from(title))])
            .finish();
        store.transact(mutation.clone(), &steps).unwrap();
        signals.until_true("the server holds the write", || transacts_seen(&mock).len() == sent);
        mutation
    };
    // The server states these titles, and nothing else, of the query.
    let server_says = |titles: &[(&str, &str)], tx: i64| {
        let (id, title) = (fake_server::attr_id("todos", "id"), fake_server::attr_id("todos", "title"));
        let triples: Vec<serde_json::Value> = titles
            .iter()
            .flat_map(|(todo, said)| [json!([todo, id, todo, 1000 + tx]), json!([todo, title, said, 1000 + tx])])
            .collect();
        mock.send(Ctl::SendRaw(json!({
            "op": "refresh-ok",
            "computations": [{
                "instaql-query": q,
                "instaql-result": [{"data": {"datalog-result": {"join-rows": [triples]}}, "child-nodes": []}],
            }],
            "processed-tx-id": tx,
        })));
    };

    // Shown while the write still waited for its answer.
    let one = write("t1", "one", 1);
    server_says(&[("t1", "one")], 10);
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    signals.until_true("the server's own row covers the refusal", || {
        refusals(&store) == vec![(one.clone(), true)]
    });

    // The server shows another value: the refusal is the only copy of what
    // was written, and stays open.
    let three = write("t3", "three", 2);
    server_says(&[("t1", "one"), ("t3", "other")], 11);
    mock.send(Ctl::ReplyTransact { idx: 1, ok: false });
    signals.until_true("the second refusal is kept", || store.failed_count().unwrap() == 2);
    assert_eq!(refusals(&store), vec![(one.clone(), true), (three.clone(), false)]);

    // Shown after the refusal.
    let two = write("t2", "two", 3);
    mock.send(Ctl::ReplyTransact { idx: 2, ok: false });
    signals.until_true("the third refusal is kept", || store.failed_count().unwrap() == 3);
    assert_eq!(
        refusals(&store),
        vec![(one.clone(), true), (three.clone(), false), (two.clone(), false)]
    );
    server_says(&[("t1", "one"), ("t3", "else"), ("t2", "two")], 12);
    signals.until_true("the server's later row covers it", || {
        refusals(&store) == vec![(one.clone(), true), (three.clone(), false), (two.clone(), true)]
    });
    store.close();
    drop(store);
    drop(signals);

    // Kept across a launch: asked to let go of what is covered, the store
    // keeps the one refusal nothing covers.
    let (store, _signals) = open(FfiOpenOptions {
        retire_superseded_refusals: true,
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    });
    assert_eq!(refusals(&store), vec![(three, false)]);
    assert_eq!(store.failed_count().unwrap(), 1);
    store.close();
}

// ---------------------------------------------------------------------------
// What a host reads beside a query's rows, and keeps beside the rows
// ---------------------------------------------------------------------------

#[cfg(feature = "rust-socket")]
#[test]
fn a_paged_querys_bounds_are_read_beside_its_rows() {
    let rt = runtime();
    // The server answers no query by itself: the test sends the answer.
    let mock = rt.block_on(Mock::start(Opts { drop_add_query_ok: true, ..Opts::default() }));
    let path = temp_store("page-info");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let q = json!({"todos": {"$": {"first": 2, "order": {"serverCreatedAt": "asc"}}}});
    let subscription = store.subscribe(q.to_string()).unwrap();
    assert!(store.page_info(subscription).unwrap().is_none(), "nothing is said before an answer");
    signals.until_true("the query was asked", || !mock.frames_with_op("add-query").is_empty());

    let id = fake_server::attr_id("todos", "id");
    let title = fake_server::attr_id("todos", "title");
    let page_of = |todos: [(&str, &str, i64); 2], has_next_page: bool| {
        let triples = todos.iter().flat_map(|(todo, said, at)| [json!([todo, id, todo, at]), json!([todo, title, said, at])]);
        let place = |(todo, _, at): (&str, &str, i64)| json!([todo, id, todo, at]);
        json!([{
            "data": {
                "datalog-result": {"join-rows": [triples.collect::<Vec<_>>()]},
                "page-info": {"todos": {
                    "start-cursor": place(todos[0]),
                    "end-cursor": place(todos[1]),
                    "has-next-page?": has_next_page,
                    "has-previous-page?": false,
                }},
            },
            "child-nodes": [],
        }])
    };
    let (one, two, three) = (("t1", "one", 1001), ("t2", "two", 1002), ("t3", "three", 1003));
    mock.send(Ctl::SendRaw(json!({
        "op": "add-query-ok", "q": q, "result": page_of([one, two], true), "processed-tx-id": 40,
    })));

    let info = signals.until("the page's bounds", |_| store.page_info(subscription).unwrap());
    assert!(info.has_next_page && !info.has_previous_page);
    let (start, end) = (info.start_cursor.clone().expect("a first row"), info.end_cursor.clone().expect("a last row"));
    // A cursor is the server's own, to hand back as it came.
    assert_eq!(serde_json::from_str::<serde_json::Value>(&start).unwrap(), json!(["t1", id, "t1", 1001]));
    assert_eq!(serde_json::from_str::<serde_json::Value>(&end).unwrap(), json!(["t2", id, "t2", 1002]));

    // The rows bring them too. What a host goes on from is never of another
    // answer than the rows it shows.
    let mut mirror = Mirror::default();
    let mut shows = |titles: &[(&str, &str)], has_next_page: bool| {
        signals.until_true("the answer", || {
            mirror.pull(&store, subscription);
            mirror.titles() == pairs(titles) && mirror.patches.last().is_some_and(|patch| patch.from_server)
        });
        let page = mirror.page.clone().expect("where its rows start and end");
        let end: serde_json::Value = serde_json::from_str(page.end_cursor.as_deref().expect("a last row")).unwrap();
        assert_eq!((end[0].as_str(), page.has_next_page), (titles.last().map(|(id, _)| *id), has_next_page));
        page
    };
    assert_eq!(shows(&[("t1", "one"), ("t2", "two")], true), info);
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "computations": [{"instaql-query": q, "instaql-result": page_of([two, three], false)}],
        "processed-tx-id": 41,
    })));
    let moved = shows(&[("t2", "two"), ("t3", "three")], false);
    assert_eq!(store.page_info(subscription).unwrap(), Some(moved));

    // A query that is neither ordered nor paged has none, and a subscription
    // that never was is an error.
    assert!(matches!(store.page_info(subscription + 100), Err(FfiError::BadInput { .. })));
    store.close();
}

/// Whoever asked a question once.
struct Asker(std::sync::mpsc::Sender<FfiAnswer>);

impl instant_ffi::FfiAnswerReader for Asker {
    fn answered(&self, answer: FfiAnswer) {
        let _ = self.0.send(answer);
    }
}

/// A question asked once: its reader hears the server's rows with the marks
/// of their page, one time, and nothing of them is kept. One that is refused
/// hears why, one that is given up hears nothing, and one that still waits
/// when the store closes hears that.
#[cfg(feature = "rust-socket")]
#[test]
fn a_question_asked_once_is_answered_to_its_reader_and_nothing_of_it_is_kept() {
    let rt = runtime();
    // The server answers no query by itself: the test sends each answer.
    let mock = rt.block_on(Mock::start(Opts { drop_add_query_ok: true, ..Opts::default() }));
    let path = temp_store("answer-once");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let page = |first: u32| json!({"todos": {"$": {"first": first, "order": {"serverCreatedAt": "asc"}}}});
    let (tell, told) = std::sync::mpsc::channel();
    let asks = |q: serde_json::Value| store.answer_once(q.to_string(), Arc::new(Asker(tell.clone())));
    let hears = || told.recv_timeout(Duration::from_secs(60)).expect("the reader is told");
    // The `n`th question the server was asked, and the `n`th it was told to
    // go on with no longer, once it was.
    let frame = |op: &'static str, n: usize| {
        signals.until(op, |_| mock.frames_with_op(op).get(n).map(|(_, frame)| frame.clone()))
    };

    asks(page(2)).unwrap();
    let id = fake_server::attr_id("todos", "id");
    let title = fake_server::attr_id("todos", "title");
    mock.send(Ctl::SendRaw(json!({
        "op": "add-query-ok",
        "client-event-id": frame("add-query", 0)["client-event-id"],
        "q": page(2),
        "result": [{
            "data": {
                "datalog-result": {"join-rows": [[
                    ["t1", id, "t1", 1001], ["t1", title, "one", 1001],
                    ["t2", id, "t2", 1002], ["t2", title, "two", 1002],
                ]]},
                "page-info": {"todos": {
                    "start-cursor": ["t1", id, "t1", 1001],
                    "end-cursor": ["t2", id, "t2", 1002],
                    "has-next-page?": true,
                    "has-previous-page?": false,
                }},
            },
            "child-nodes": [],
        }],
        "processed-tx-id": 40,
    })));
    let answer = hears();
    let FfiAnswer::Rows { rows, page_info } = answer else { panic!("the server answered: {answer:?}") };
    assert_eq!(device_titles(&rows), pairs(&[("t1", "one"), ("t2", "two")]));
    let info = page_info.expect("the page's bounds");
    assert!(info.has_next_page && !info.has_previous_page);
    let end = info.end_cursor.expect("a last row");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&end).unwrap(), json!(["t2", id, "t2", 1002]));

    assert_eq!(frame("remove-query", 0)["q"], page(2), "the server need not go on with it");
    store.flush().unwrap();
    assert!(store.kept_page_info(page(2).to_string()).unwrap().is_none(), "no answer is kept");
    let held = store.device_read(json!({"ns": "todos"}).to_string()).unwrap();
    assert!(device_titles(&held).is_empty(), "and no row");

    asks(page(3)).unwrap();
    mock.send(Ctl::SendRaw(json!({
        "op": "error",
        "client-event-id": frame("add-query", 1)["client-event-id"],
        "original-event": {"op": "add-query", "q": page(3)},
        "status": 403,
        "type": "permission-denied",
        "message": "not yours",
        "hint": {"input": "todos"},
        "trace-id": "a-trace",
    })));
    match hears() {
        FfiAnswer::Failed { why } => assert_eq!(
            why,
            FfiQueryFailure {
                means: FfiFailure::PermissionDenied,
                message: "not yours".to_owned(),
                status: Some(403),
                server_type: Some("permission-denied".to_owned()),
                hint: Some(json!({"input": "todos"}).to_string()),
                trace_id: Some("a-trace".to_owned()),
            }
        ),
        other => panic!("the server refused it: {other:?}"),
    }

    let given_up = asks(page(4)).unwrap();
    frame("add-query", 2);
    store.give_up_answer(given_up);
    signals.until_true("the server need not go on with it", || {
        mock.frames_with_op("remove-query").iter().any(|(_, frame)| frame["q"] == page(4))
    });

    asks(page(5)).unwrap();
    frame("add-query", 3);
    store.close();
    assert!(matches!(hears(), FfiAnswer::Closed));
    assert!(told.try_recv().is_err(), "each is told once, and the one given up nothing");
    assert!(matches!(asks(page(6)), Err(FfiError::Unavailable { .. })));
    assert!(told.try_recv().is_err(), "a call that failed asked nothing");
}

/// What a client said to the server, connection by connection.
#[cfg(feature = "rust-socket")]
fn heard(mock: &Mock) -> String {
    let said = |frame: &serde_json::Value| format!("{} {} {}", frame["op"], frame["client-event-id"], frame["q"]);
    let conns = mock.conns();
    let of = |(n, conn): (usize, &fake_server::ConnRecord)| {
        let frames: Vec<String> = conn.frames.iter().map(|(_, frame)| said(frame)).collect();
        format!("\n{n}, ended {:?}:\n  {}", conn.ended.as_ref().map(|(_, how)| how), frames.join("\n  "))
    };
    conns.iter().enumerate().map(of).collect()
}

/// Who waits for a subscription's answer finds it in the subscription's rows:
/// the one of the connection that is open now. What an earlier connection
/// brought is old, and a question the server failed is asked again at once.
#[cfg(feature = "rust-socket")]
#[test]
fn whoever_waits_for_a_subscriptions_answer_finds_it_in_its_rows() {
    let rt = runtime();
    // The server answers no query by itself: the test sends each answer.
    let mock = rt.block_on(Mock::start(Opts { drop_add_query_ok: true, ..Opts::default() }));
    let path = temp_store("when-answered");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let (tell, told) = std::sync::mpsc::channel();
    let waits = |subscription| store.when_answered(subscription, Arc::new(Asker(tell.clone())));
    let hears_within = |time: Duration| told.recv_timeout(time).ok();
    let hears = || hears_within(Duration::from_secs(60)).unwrap_or_else(|| panic!("the server heard {}", heard(&mock)));
    let q = json!({"todos": {}});
    // Waits until the server was asked another time than those it has replied to.
    let replied = std::cell::Cell::new(0);
    let is_asked = || {
        let asked = || mock.frames_with_op("add-query").len() > replied.get();
        signals.until_true("the question", asked);
    };
    // The server replies to each asking so.
    let replies = |with: &dyn Fn(&serde_json::Value) -> serde_json::Value| {
        for (_, asked) in mock.frames_with_op("add-query").iter().skip(replied.get()) {
            mock.send(Ctl::SendRaw(with(&asked["client-event-id"])));
            replied.set(replied.get() + 1);
        }
    };
    // It goes on so until the reader is told. The reader comes to its question on another thread: on a busy machine the
    // server may have replied by then, and is asked once more for the reader's sake.
    let hears_from = |with: &dyn Fn(&serde_json::Value) -> serde_json::Value| {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            replies(with);
            match hears_within(Duration::from_millis(5)) {
                Some(answer) => return answer,
                None => assert!(Instant::now() < deadline, "the reader is told; the server heard {}", heard(&mock)),
            }
        }
    };
    let rows = |title: &'static str, tx_id: i64| {
        let (q, [id, name]) = (q.clone(), ["id", "title"].map(|field| fake_server::attr_id("todos", field)));
        move |asked: &serde_json::Value| {
            json!({
                "op": "add-query-ok",
                "client-event-id": asked,
                "q": q,
                "result": [{
                    "data": {"datalog-result": {"join-rows": [[["t1", id, "t1", 1001], ["t1", name, title, tx_id]]]}},
                    "child-nodes": [],
                }],
                "processed-tx-id": tx_id,
            })
        }
    };
    let mut mirror = Mirror::default();
    let subscription = store.subscribe(q.to_string()).unwrap();

    // Its answer is on the way.
    waits(subscription).unwrap();
    is_asked();
    assert!(matches!(hears_from(&rows("one", 40)), FfiAnswer::Rows { .. }));
    mirror.pull(&store, subscription);
    assert_eq!(mirror.titles(), pairs(&[("t1", "one")]));

    // It has its answer: the server is asked nothing.
    waits(subscription).unwrap();
    assert!(matches!(hears(), FfiAnswer::Rows { .. }));
    assert_eq!(mock.frames_with_op("add-query").len(), 1);

    // Over the next connection that answer is an old one.
    mock.send(Ctl::DropAll);
    is_asked();
    waits(subscription).unwrap();
    let failed = |asked: &serde_json::Value| {
        json!({
            "op": "error",
            "client-event-id": asked,
            "original-event": {"op": "add-query", "q": q},
            "status": 500,
            "type": "operation-timed-out",
            "message": "Operation timed out",
        })
    };
    match hears_from(&failed) {
        FfiAnswer::Failed { why } => {
            assert_eq!((why.means, why.status), (FfiFailure::Transient, Some(500)));
            assert_eq!(why.message, "Operation timed out");
        }
        other => panic!("the server failed it: {other:?}"),
    }

    // Whoever comes now asks now, and the subscription hears the answer too.
    waits(subscription).unwrap();
    assert!(matches!(hears_from(&rows("two", 41)), FfiAnswer::Rows { .. }));
    mirror.pull(&store, subscription);
    assert_eq!(mirror.titles(), pairs(&[("t1", "two")]));
    assert!(mirror.failure.is_none());

    // One that gives up hears nothing, and the subscription goes on.
    mock.send(Ctl::DropAll);
    is_asked();
    store.give_up_answer(waits(subscription).unwrap());
    replies(&rows("three", 42));
    signals.until_true("the subscription's answer", || {
        mirror.pull(&store, subscription);
        mirror.titles() == pairs(&[("t1", "three")])
    });
    assert!(told.try_recv().is_err());

    // A subscription that ends keeps nobody waiting for it from its answer.
    mock.send(Ctl::DropAll);
    is_asked();
    waits(subscription).unwrap();
    store.unsubscribe(subscription);
    assert!(matches!(waits(subscription), Err(FfiError::BadInput { .. })));
    assert!(matches!(hears_from(&rows("four", 43)), FfiAnswer::Rows { .. }));
    store.close();
}

/// A subscription's own task may come late to its question. Here the host
/// opened it from inside the store's word about another, and is in there
/// still: no other thread takes over what waits for that one. Whoever waits
/// for the answer lets the subscription open its question first. One that
/// asked for itself was gone again before that task came: the question was
/// closed and asked anew, and what a new one shows before its answer, which
/// may be nothing, took the place of the answer its reader was told of.
#[cfg(feature = "rust-socket")]
#[test]
fn a_subscription_that_opens_late_keeps_the_answer_its_reader_is_told_of() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts { drop_add_query_ok: true, ..Opts::default() }));
    let path = temp_store("opens-late");
    let (store, signals) = open(FfiOpenOptions {
        local_answers: true,
        ..options(&path, &mock.url(), FfiTransportMode::RustSocket)
    });
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let q = json!({"todos": {}});
    let (tell, opened) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel();
    let (host, question) = (Arc::downgrade(&store), q.to_string());
    signals.does_inside_the_next(move |_| {
        let subscription = host.upgrade().unwrap().subscribe(question).unwrap();
        tell.send(subscription).unwrap();
        may_go_on.recv_timeout(Duration::from_secs(60)).unwrap();
    });
    let another = json!({"todos": {"$": {"limit": 1}}});
    store.subscribe(another.to_string()).unwrap();
    let late = opened.recv_timeout(Duration::from_secs(60)).expect("the host opens another");
    let (tell, told) = std::sync::mpsc::channel();
    store.when_answered(late, Arc::new(Asker(tell))).unwrap();

    let answer = std::thread::scope(|scope| {
        // The server answers the question once, whoever asks and whenever.
        scope.spawn(|| {
            let event = signals.until("the question", |_| {
                mock.frames_with_op("add-query").get(1).map(|(_, frame)| frame["client-event-id"].clone())
            });
            let [id, title] = ["id", "title"].map(|field| fake_server::attr_id("todos", field));
            mock.send(Ctl::SendRaw(json!({
                "op": "add-query-ok",
                "client-event-id": event,
                "q": q,
                "result": [{
                    "data": {"datalog-result": {"join-rows": [[["t1", id, "t1", 1001], ["t1", title, "one", 1002]]]}},
                    "child-nodes": [],
                }],
                "processed-tx-id": 40,
            })));
        });
        let early = told.recv_timeout(Duration::from_millis(500));
        let before = signals.seen().len();
        go_on.send(()).unwrap();
        signals.until("what its own task found", |seen| {
            seen[before..].contains(&Signal::Query(late)).then_some(())
        });
        early.or_else(|_| told.recv_timeout(Duration::from_secs(60)))
    });
    assert!(matches!(answer, Ok(FfiAnswer::Rows { .. })), "{answer:?}");
    let mut mirror = Mirror::default();
    mirror.pull(&store, late);
    assert_eq!(mirror.titles(), pairs(&[("t1", "one")]));

    // The server has heard all that came before the next thing it hears.
    let (tell, _told) = std::sync::mpsc::channel();
    let next = json!({"todos": {"$": {"limit": 2}}});
    store.answer_once(next.to_string(), Arc::new(Asker(tell))).unwrap();
    let asked = signals.until("the next question", |_| {
        let asked = Vec::from_iter(mock.frames_with_op("add-query").into_iter().map(|(_, frame)| frame["q"].clone()));
        asked.contains(&next).then_some(asked)
    });
    assert_eq!(asked, [another, q, next], "each is asked once");
    assert!(mock.frames_with_op("remove-query").is_empty(), "and nobody closed one");
    store.close();
}

/// Who keeps the lists of a store: each thing it is told, for the test to go
/// about.
struct Keeper(std::sync::mpsc::Sender<(u64, Vec<FfiListWord>)>);

/// What the clock of whoever keeps the lists says.
const KEEPERS_TIME: i64 = 1_000_000_000;

impl instant_ffi::FfiListKeeper for Keeper {
    fn told(&self, number: u64, words: Vec<FfiListWord>) {
        let _ = self.0.send((number, words));
    }

    fn now_ms(&self) -> i64 {
        KEEPERS_TIME
    }
}

/// A host keeps a list by a question beside it. The server is asked for the
/// list once. When rows change the question tells of them, and the host joins
/// them to the list, which shows them as it shows any.
#[cfg(feature = "rust-socket")]
#[test]
fn a_host_keeps_a_list_by_what_it_asks_beside_it() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let todo = |id: &str, title: &str, status: &str| mock.put("todos", id, json!({"title": title, "status": status}));
    todo("t1", "one", "old");
    todo("t2", "two", "old");
    let path = temp_store("keeper");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let (tell, told) = std::sync::mpsc::channel();
    let hears = || told.recv_timeout(Duration::from_secs(60)).expect("the keeper is told");
    assert!(store.keep_lists(Arc::new(Keeper(tell.clone()))).unwrap());
    assert!(!store.keep_lists(Arc::new(Keeper(tell))).unwrap(), "one keeper at a time");
    store.connect().unwrap();
    let (number, words) = hears();
    let [FfiListWord::Opened { session, heard_at_ms: None }] = words[..] else { panic!("{words:?}") };
    store.lists_heard(number);

    // It is asked for whole at first, and its keeper hears when its rows are
    // here.
    let every = json!({"todos": {}});
    let list = store.follow(every.to_string(), "title".into(), false).unwrap();
    let mut mirror = Mirror::default();
    let mut shows = |titles: &[(&str, &str)]| {
        signals.until_true(&format!("the list shows {titles:?}"), || {
            mirror.pull(&store, list);
            mirror.titles() == pairs(titles)
        });
    };
    let (number, words) = hears();
    let is_the_list = |whole: &[u64], said: &[FfiSaid]| whole == [list] && said.is_empty();
    assert!(matches!(&words[..], [FfiListWord::Answers { whole, said, .. }] if is_the_list(whole, said)), "{words:?}");
    shows(&[("t1", "one"), ("t2", "two")]);
    let held = |field: &str| {
        let rows = store.held_rows(list, field.into(), "todos".into()).unwrap().expect("it holds an answer");
        let rows = wire::decode_device_rows(&rows).unwrap().entities;
        let value = |(id, facts): (String, Vec<(String, Value, i64)>)| {
            (id, facts.first().map(|(_, value, _)| value.as_str().unwrap_or_default().to_owned()))
        };
        let mut rows = Vec::from_iter(rows.into_iter().map(value));
        rows.sort();
        rows
    };
    let of = |id: &str, value: Option<&str>| (id.to_owned(), value.map(str::to_owned));
    assert_eq!(held("title"), [of("t1", Some("one")), of("t2", Some("two"))]);
    assert_eq!(held("a field that nobody wrote"), [of("t1", None), of("t2", None)]);
    let of_no_table = store.held_rows(list, "title".into(), "a table that nobody has".into()).unwrap();
    assert!(wire::decode_device_rows(&of_no_table.expect("it holds an answer")).unwrap().entities.is_empty());

    // It stands by, and is kept by a question for what is new.
    let news = json!({"todos": {"$": {"where": {"status": "new"}}}});
    store.ask_beside(list, "what is new".into(), news.to_string()).unwrap();
    store.stand_by(list).unwrap();
    store.lists_heard(number);
    let its_answer = |words: Vec<FfiListWord>| match &words[..] {
        [FfiListWord::Answers { whole, said, .. }] if whole.is_empty() && said.len() == 1 => {
            assert_eq!(said[0].asked_as, ["what is new"]);
            said[0].answer.clone()
        }
        _ => panic!("the question is answered: {words:?}"),
    };
    let (number, words) = hears();
    assert!(device_titles(&its_answer(words).rows()).is_empty(), "nothing is new");
    store.list_is_current(list, session).unwrap();
    store.lists_heard(number);
    let (tell_reader, read) = std::sync::mpsc::channel();
    store.when_answered(list, Arc::new(Asker(tell_reader))).unwrap();
    let answer = read.recv_timeout(Duration::from_secs(60)).expect("it is as the server has it");
    assert!(matches!(answer, FfiAnswer::Rows { .. }), "{answer:?}");

    // A row changes, and another comes.
    todo("t1", "ONE", "new");
    todo("t3", "three", "new");
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id: 90 });
    let (number, words) = hears();
    let said = its_answer(words);
    assert_eq!(device_titles(&said.rows()), pairs(&[("t1", "ONE"), ("t3", "three")]));
    assert_eq!((said.processed_tx_id(), said.page_info("todos".into())), (Some(90), None));
    shows(&[("t1", "one"), ("t2", "two")]);
    let joins = |note: &str| {
        let notes = HashMap::from([("the list".into(), note.into())]);
        let (rows, leaving) = (vec!["t1".into(), "t3".into()], vec!["t2".into()]);
        let change = FfiListChange { rows, leaving, ..FfiListChange::default() };
        let join = store.join_list(list, said.clone(), change, notes).unwrap();
        assert!(join.left_out.is_empty(), "{join:?}");
        join.joined
    };
    assert_eq!(joins("up to 90"), FfiJoined::Here);
    shows(&[("t1", "ONE"), ("t3", "three")]);
    assert_eq!(joins("up to 91"), FfiJoined::NothingNew);
    assert_eq!(store.host_note("the list".into()).unwrap().as_deref(), Some("up to 90"), "kept with the rows");
    store.lists_heard(number);
    // A question asked again has the number of its asking beside it.
    let asked_for = |op: &str, query: &serde_json::Value| {
        let is_it = |frame: &serde_json::Value| {
            let mut asked = frame["q"].clone();
            if let Some(asked) = asked.as_object_mut() {
                asked.remove("$$ruleParams");
            }
            asked == *query
        };
        mock.frames_with_op(op).iter().filter(|(_, frame)| is_it(frame)).count()
    };
    assert_eq!(asked_for("add-query", &every), 1, "the server was asked for the list once");

    // Another screen is told of a row, and the list is told nothing of it.
    // Who reads the device for the list is shown the row, until the keeper has
    // counted the list's rows as of then.
    let screen = store.subscribe(json!({"todos": {"$": {"where": {"status": "other"}}}}).to_string()).unwrap();
    let mut seen = Mirror::default();
    signals.until_true("the screen is answered", || {
        seen.pull(&store, screen);
        !seen.patches.is_empty()
    });
    todo("t4", "four", "other");
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id: 95 });
    store.lists_heard(hears().0);
    signals.until_true("the screen has the row", || {
        seen.pull(&store, screen);
        seen.titles() == pairs(&[("t4", "four")])
    });
    store.unsubscribe(screen);
    let asked = json!({"key": instant_ffi::question_key(every.to_string()).unwrap()});
    let for_the_list = json!({"ns": "todos", "asked": asked}).to_string();
    let reads = |titles: &[(&str, &str)]| {
        signals.until_true(&format!("read for the list: {titles:?}"), || {
            device_titles(&store.device_read(for_the_list.clone()).unwrap()) == pairs(titles)
        });
    };
    for upto in [None, Some(94)] {
        upto.map(|upto| store.list_is_counted(list, upto).unwrap());
        reads(&[("t1", "ONE"), ("t3", "three"), ("t4", "four")]);
    }
    store.list_is_counted(list, 95).unwrap();
    reads(&[("t1", "ONE"), ("t3", "three")]);

    // A write of this device's is told of when the server took it, by the
    // rows it changed and what it left them with.
    set_title(&store, &signals, &mock, "t3", 1);
    let (number, words) = hears();
    let row = FfiSavedRow { table: "todos".into(), id: "t3".into(), stamp: Some("\"a title\"".into()) };
    let [FfiListWord::Saved { rows, taken: Some(taken), said }] = &words[..] else { panic!("{words:?}") };
    assert_eq!((rows, said.processed_tx_id()), (&vec![row], Some(*taken)));
    assert_eq!(device_titles(&said.rows()), pairs(&[("t3", "a title")]));
    store.lists_heard(number);

    // Over the next session it is asked again. Nothing was missed until the
    // last answers came, by the keeper's clock.
    todo("t3", "a title", "new");
    mock.send(Ctl::DropAll);
    let (number, words) = hears();
    let [FfiListWord::Opened { session: 2, heard_at_ms: Some(at) }] = words[..] else { panic!("{words:?}") };
    assert!((KEEPERS_TIME - 60_000..=KEEPERS_TIME).contains(&at), "{at}");
    store.lists_heard(number);
    let (number, words) = hears();
    assert_eq!(device_titles(&its_answer(words).rows()), pairs(&[("t1", "ONE"), ("t3", "a title")]));
    store.lists_heard(number);

    // A question that is let go of ends, and a list that nobody keeps is
    // asked for whole.
    store.let_go_of("what is new".into()).unwrap();
    signals.until_true("the question ends", || asked_for("remove-query", &news) == 1);
    store.unfollow(list).unwrap();
    signals.until_true("the list is asked for", || asked_for("add-query", &every) == 2);
    shows(&[("t1", "ONE"), ("t2", "two"), ("t3", "a title"), ("t4", "four")]);

    // What follows no list cannot be kept, nor what has ended.
    let plain = store.subscribe(json!({"notes": {}}).to_string()).unwrap();
    assert!(matches!(store.stand_by(plain), Err(FfiError::BadInput { .. })));
    store.unsubscribe(list);
    assert!(matches!(store.ask_whole(list), Err(FfiError::BadInput { .. })));
    store.close();
    assert!(matches!(store.follow(every.to_string(), "title".into(), true), Err(FfiError::Unavailable { .. })));
}

/// Another screen was told something else of a row, by an answer that is as
/// new. The keeper hears that the row stayed out. It asks for the row by
/// itself, and what it is told then joins.
#[cfg(feature = "rust-socket")]
#[test]
fn a_keeper_is_named_the_rows_that_stay_out() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let todo = |title: &str| mock.put("todos", "t1", json!({"title": title, "status": "new"}));
    todo("1");
    let path = temp_store("stays-out");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let (tell, told) = std::sync::mpsc::channel();
    let hears = || told.recv_timeout(Duration::from_secs(60)).expect("the keeper is told");
    assert!(store.keep_lists(Arc::new(Keeper(tell))).unwrap());
    store.connect().unwrap();
    store.lists_heard(hears().0);
    let list = store.follow(json!({"todos": {}}).to_string(), "title".into(), false).unwrap();
    store.lists_heard(hears().0);
    todo("3");
    let other = store.subscribe(json!({"todos": {"$": {"limit": 5}}}).to_string()).unwrap();
    let mut mirror = Mirror::default();
    signals.until_true("the other screen is told", || {
        mirror.pull(&store, other);
        mirror.titles() == pairs(&[("t1", "3")])
    });

    let asks = |name: &str, question: serde_json::Value| {
        store.ask_beside(list, name.into(), question.to_string()).unwrap();
        let (number, words) = hears();
        let [FfiListWord::Answers { said, .. }] = &words[..] else { panic!("{words:?}") };
        (number, said[0].answer.clone())
    };
    let joins = |said: &Arc<FfiServerAnswer>, decided: &HashMap<String, i64>| {
        let change = FfiListChange { rows: vec!["t1".into()], decided: decided.clone(), ..FfiListChange::default() };
        store.join_list(list, said.clone(), change, HashMap::new()).unwrap()
    };
    todo("2");
    let (number, said) = asks("what is new", json!({"todos": {"$": {"where": {"status": "new"}}}}));
    let FfiJoin { joined, left_out } = joins(&said, &HashMap::new());
    assert_eq!(joined, FfiJoined::NothingNew, "the row stays out");
    assert!(left_out.contains_key("t1"), "{left_out:?}");
    store.lists_heard(number);
    let (number, said) = asks("the row", json!({"todos": {"$": {"where": {"title": "2"}}}}));
    assert_eq!(joins(&said, &left_out), FfiJoin { joined: FfiJoined::Here, left_out: HashMap::new() });
    store.lists_heard(number);
    store.close();
}

/// A keeper knows of a row what an answer leaves out of it, and says so: with
/// that it joins the list whole. The one that made room for it is named with
/// the number of the answer that lacked it.
#[cfg(feature = "rust-socket")]
#[test]
fn a_keeper_says_what_an_answer_leaves_out_of_a_row() {
    use swift_ops::{all, insert, merge, text};
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("leaves-out");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let (tell, told) = std::sync::mpsc::channel();
    let hears = || told.recv_timeout(Duration::from_secs(60)).expect("the keeper is told");
    assert!(store.keep_lists(Arc::new(Keeper(tell))).unwrap());
    store.connect().unwrap();
    store.lists_heard(hears().0);
    let list = store.follow(json!({"todos": {}}).to_string(), "title".into(), false).unwrap();
    store.lists_heard(hears().0);

    mock.put("todos", "t2", json!({"title": "two"}));
    let called_two = json!({"todos": {"$": {"where": {"title": "two"}}}});
    store.ask_beside(list, "the names".into(), called_two.to_string()).unwrap();
    store.stand_by(list).unwrap();
    let (number, words) = hears();
    let [FfiListWord::Answers { said, .. }] = &words[..] else { panic!("{words:?}") };
    let names = said[0].answer.clone();
    let five = |row: &str, attribute: &str| insert(row, attribute, &text("5"));
    let whole = names.saying(all(&[five("t2", "todos/title"), five("t2", "todos/n")])).unwrap();
    let rows = wire::decode_device_rows(&whole.rows()).unwrap().entities;
    let [(id, facts)] = &rows[..] else { panic!("{rows:?}") };
    let facts = facts.iter().map(|(attribute, value, _)| (attribute.as_str(), value.as_str().unwrap_or_default()));
    let facts = BTreeMap::from_iter(facts);
    assert_eq!(id, "t2");
    assert_eq!(facts, BTreeMap::from([("todos/id", "t2"), ("todos/n", "5"), ("todos/title", "two")]));
    assert_eq!(whole.processed_tx_id(), names.processed_tx_id());
    for (what, refused) in [
        ("it states more than rows", all(&[merge("t2", "todos/n", &text("5"))])),
        ("a row that the answer does not name", all(&[five("t1", "todos/n")])),
        ("an attribute that it is not read by", all(&[five("t2", "todos/nobody knows")])),
        ("no operations", "not json".to_owned()),
    ] {
        assert!(matches!(names.saying(refused), Err(FfiError::BadInput { .. })), "{what}");
    }

    let passed = HashMap::from([("t1".into(), names.processed_tx_id().expect("it has a number"))]);
    let change = FfiListChange { rows: vec!["t2".into()], passed, ..FfiListChange::default() };
    let join = store.join_list(list, whole, change, HashMap::new()).unwrap();
    assert_eq!(join, FfiJoin { joined: FfiJoined::Here, left_out: HashMap::new() });
    store.lists_heard(number);
    let mut mirror = Mirror::default();
    signals.until_true("the one is in the other's place", || {
        mirror.pull(&store, list);
        mirror.titles() == pairs(&[("t2", "two")])
    });
    let here = store.device_read(json!({"ns": "todos"}).to_string()).unwrap();
    assert_eq!(device_titles(&here), pairs(&[("t2", "two")]), "and the device has nothing else of the other");
    store.close();
}

#[derive(Default)]
struct RoomHeard {
    changes: Mutex<Vec<(String, String)>>,
    said: Mutex<Vec<(String, serde_json::Value)>>,
}

impl instant_ffi::FfiRoomListener for RoomHeard {
    fn room_changed(&self, room_type: String, room_id: String) {
        self.changes.lock().unwrap().push((room_type, room_id));
    }

    fn topic_said(&self, room_type: String, room_id: String, topic: String, said: String) {
        assert_eq!((room_type.as_str(), room_id.as_str()), ("daemon", "mac"));
        self.said.lock().unwrap().push((topic, serde_json::from_str(&said).unwrap()));
    }
}

#[cfg(feature = "rust-socket")]
#[test]
fn a_room_is_joined_its_presence_set_and_read_and_left() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("rooms");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    store.connect().unwrap();
    wait_for_state(&store, &signals, FfiConnectionState::Authenticated);

    let room = store.room("daemon".into(), "mac".into()).unwrap();
    assert!(!room.joined && room.presence.is_none(), "a room nobody joined");

    // Joined with the presence published before the join.
    let heard = Arc::new(RoomHeard::default());
    store
        .join_room("daemon".into(), "mac".into(), Some(json!({"status": "starting"}).to_string()), heard.clone())
        .unwrap();
    signals.until_true("the join was sent", || !mock.frames_with_op("join-room").is_empty());
    assert_eq!(mock.frames_with_op("join-room")[0].1["data"], json!({"status": "starting"}));
    signals.until_true("the server answered the join", || store.room("daemon".into(), "mac".into()).unwrap().joined);
    signals.until_true("the listener was told", || !heard.changes.lock().unwrap().is_empty());
    assert_eq!(heard.changes.lock().unwrap()[0], ("daemon".to_owned(), "mac".to_owned()));

    // A second join of the same room is refused: one listener a room.
    assert!(matches!(
        store.join_room("daemon".into(), "mac".into(), None, heard.clone()),
        Err(FfiError::BadInput { .. })
    ));

    store.set_presence("daemon".into(), "mac".into(), json!({"status": "available"}).to_string()).unwrap();
    signals.until_true("the presence was sent", || !mock.frames_with_op("set-presence").is_empty());
    assert_eq!(mock.frames_with_op("set-presence")[0].1["data"], json!({"status": "available"}));
    assert!(matches!(
        store.set_presence("daemon".into(), "mac".into(), "not json".into()),
        Err(FfiError::BadInput { .. })
    ));

    // What the server says of the room's sessions is read whole, with this
    // session's own id beside it.
    let told = heard.changes.lock().unwrap().len();
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-presence",
        "room-id": "mac",
        "data": {"peer-2": {"peer-id": "peer-2", "user": null, "data": {"status": "watching"}}},
    })));
    signals.until_true("the listener was told of the peers", || heard.changes.lock().unwrap().len() > told);
    let room = signals.until("the peers", |_| {
        let room = store.room("daemon".into(), "mac".into()).unwrap();
        room.presence.as_deref().is_some_and(|p| p.contains("peer-2")).then_some(room)
    });
    let presence: serde_json::Value = serde_json::from_str(room.presence.as_deref().unwrap()).unwrap();
    assert_eq!(presence["peer-2"]["data"]["status"], "watching");
    assert!(room.session_id.is_some(), "this session's id, to tell its own entry from a peer's");

    store.leave_room("daemon".into(), "mac".into()).unwrap();
    assert!(!mock.frames_with_op("leave-room").is_empty(), "the leave was sent before the call returned");
    let room = store.room("daemon".into(), "mac".into()).unwrap();
    assert!(!room.joined && room.presence.is_none(), "a room that was left");
    // Leaving a room nobody is in sends nothing and is no error.
    store.leave_room("daemon".into(), "mac".into()).unwrap();
    assert_eq!(mock.frames_with_op("leave-room").len(), 1);
    store.close();
}

#[cfg(feature = "rust-socket")]
#[test]
fn what_is_said_in_a_room_is_heard_once_and_in_order_whatever_the_topic() {
    let rt = runtime();
    let mock = rt.block_on(Mock::start(Opts::default()));
    let path = temp_store("topics");
    let (store, signals) = open(options(&path, &mock.url(), FfiTransportMode::RustSocket));
    let heard = Arc::new(RoomHeard::default());
    store.join_room("daemon".into(), "mac".into(), None, heard.clone()).unwrap();

    // Said before there was a connection: it goes out after the join.
    store.publish_topic("daemon".into(), "mac".into(), "words".into(), json!("early").to_string()).unwrap();
    store.connect().unwrap();
    signals.until_true("it was said", || !mock.frames_with_op("client-broadcast").is_empty());
    let frames: Vec<String> = mock.conns()[0]
        .frames
        .iter()
        .filter_map(|(_, frame)| frame["op"].as_str().map(str::to_owned))
        .collect();
    let at = |op: &str| frames.iter().position(|o| o == op).unwrap_or_else(|| panic!("no {op} in {frames:?}"));
    assert!(at("join-room") < at("client-broadcast"), "{frames:?}");
    let sent = &mock.frames_with_op("client-broadcast")[0].1;
    assert_eq!((&sent["topic"], &sent["data"], &sent["room-id"]), (&json!("words"), &json!("early"), &json!("mac")));

    // Another session's words, on two topics.
    for (topic, word) in [("words", "one"), ("signs", "a wave"), ("words", "two")] {
        mock.send(Ctl::SendRaw(json!({
            "op": "server-broadcast", "room-id": "mac", "topic": topic,
            "data": {"peer-id": "peer-2", "user": {"id": "u-2"}, "data": word},
        })));
    }
    signals.until_true("all three were heard", || heard.said.lock().unwrap().len() == 3);
    let said = heard.said.lock().unwrap().clone();
    assert_eq!(
        said.iter().map(|(topic, said)| (topic.as_str(), said["data"].as_str().unwrap())).collect::<Vec<_>>(),
        [("words", "one"), ("signs", "a wave"), ("words", "two")]
    );
    assert_eq!((&said[0].1["peer-id"], &said[0].1["user"]["id"]), (&json!("peer-2"), &json!("u-2")));

    assert!(matches!(
        store.publish_topic("daemon".into(), "mac".into(), "words".into(), "not json".into()),
        Err(FfiError::BadInput { .. })
    ));
    store.close();
}

#[test]
fn what_the_host_notes_and_the_devices_names_are_there_at_the_next_open() {
    let path = temp_store("host-notes");
    let open_it = || open(options(&path, "ws://127.0.0.1:9/never", FfiTransportMode::HostTransport)).0;
    let store = open_it();
    assert_eq!(store.host_note("code".into()).unwrap(), None);
    store.keep_host_note("code".into(), Some("one".into())).unwrap();
    store.keep_host_note("code".into(), Some("two".into())).unwrap();
    // A note named like one of the store's own keys is still the host's.
    store.keep_host_note("user".into(), Some("not a user".into())).unwrap();
    assert_eq!(store.stored_user().unwrap(), None);
    let id = store.local_id("session".into()).unwrap();
    store.close();

    let store = open_it();
    assert_eq!(store.host_note("code".into()).unwrap().as_deref(), Some("two"));
    assert_eq!(store.host_note("user".into()).unwrap().as_deref(), Some("not a user"));
    assert_eq!(store.local_ids().unwrap().get("session"), Some(&id));
    store.keep_host_note("code".into(), None).unwrap();
    assert_eq!(store.host_note("code".into()).unwrap(), None);
    store.close();
}

#[test]
fn the_hosts_notes_of_one_kind_are_read_together() {
    let path = temp_store("host-notes-of-a-kind");
    let open_it = || open(options(&path, "ws://127.0.0.1:9/never", FfiTransportMode::HostTransport)).0;
    let store = open_it();
    for name in ["list:b", "list:a", "list:", "list", "lis", "lists", "list;c", "LIST:d"] {
        store.keep_host_note(name.into(), Some(format!("of {name}"))).unwrap();
    }
    store.close();

    let store = open_it();
    let lists = |names: &[&str]| -> HashMap<String, String> {
        names.iter().map(|name| (name.to_string(), format!("of {name}"))).collect()
    };
    assert_eq!(store.host_notes("list:".into()).unwrap(), lists(&["list:", "list:a", "list:b"]));
    store.keep_host_note("list:a".into(), None).unwrap();
    assert_eq!(store.host_notes("list:".into()).unwrap(), lists(&["list:", "list:b"]));
    assert_eq!(store.host_notes("page:".into()).unwrap(), HashMap::new());
    store.close();
}

fn ffi_file(id: &str, created_at_ms: i64, local_path: &str) -> instant_ffi::FfiFile {
    instant_ffi::FfiFile {
        app_id: "app".into(),
        id: id.into(),
        name: format!("{id}.m4a"),
        content_type: Some("audio/mp4".into()),
        byte_count: 12,
        local_path: local_path.into(),
        owner_user_id: "user-1".into(),
        created_at_ms,
        updated_at_ms: created_at_ms,
        remote_url: None,
    }
}

#[test]
fn file_records_free_pages_and_held_writes_are_the_hosts_to_read_with_no_connection() {
    let path = temp_store("host-records");
    let (store, _signals) = open(options(&path, "ws://127.0.0.1:9/never", FfiTransportMode::HostTransport));

    // File records, by app, in the order made.
    store.file_put(ffi_file("f-2", 200, "/files/app/f-2/f-2.m4a")).unwrap();
    store.file_put(ffi_file("f-1", 100, "")).unwrap();
    let listed = store.files("app".into(), None).unwrap();
    assert_eq!(listed.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(), ["f-1", "f-2"]);
    assert_eq!(store.files("app".into(), Some(vec!["f-2".into(), "f-9".into()])).unwrap().len(), 1);
    assert_eq!(store.file("app".into(), "f-2".into()).unwrap().map(|f| f.local_path), Some("/files/app/f-2/f-2.m4a".into()));
    let copies = store.file_copies("app".into()).unwrap();
    assert_eq!((copies.count, copies.bytes), (1, 12));
    assert!(store.file_delete("app".into(), "f-2".into()).unwrap());
    assert!(!store.file_delete("app".into(), "f-2".into()).unwrap());
    assert!(store.file("app".into(), "f-2".into()).unwrap().is_none());

    // The file's pages, and one VACUUM.
    let pages = store.store_file().unwrap();
    assert!(pages.page_size >= 512 && pages.page_count > 0, "{pages:?}");
    let after = store.vacuum().unwrap();
    assert_eq!(after.free_page_count, 0, "{after:?}");

    // Nothing is held aside in a store no older client wrote.
    assert!(store.held_writes(10).unwrap().is_empty());
    assert!(store.held_write("nobody".into()).unwrap().is_none());
    assert!(!store.settle_held_write("nobody".into(), "sent-again".into()).unwrap());
    assert!(matches!(store.held_writes(0), Err(FfiError::BadInput { .. })));
    store.close();
}

#[test]
fn a_host_that_asks_for_its_files_at_once_is_answered_from_every_record_an_older_store_held() {
    const NOWHERE: &str = "ws://127.0.0.1:9/never";
    // More records than a launch brings, and enough that bringing the rest
    // takes longer than a host takes to ask.
    const FILES: usize = 40_000;
    let swift = temp_store("older-files-swift").parent().unwrap().join("many-files-swift.sqlite");
    {
        let mut db = rusqlite::Connection::open(&swift).expect("a new file");
        db.execute_batch(swift_store::SWIFT_SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        {
            let mut insert =
                tx.prepare("INSERT INTO instant_files (app_id, file_id, json) VALUES ('app', ?1, ?2)").unwrap();
            for n in 0..FILES {
                let id = format!("file-{n:05}");
                let json = format!(
                    r#"{{"appID":"app","byteCount":{n},"contentType":"audio/mp4","createdAt":{{"milliseconds":{}}},"id":"{id}","localPath":"/old/files/app/{id}/a.m4a","name":"a.m4a","ownerUserID":"user-1","remoteURL":"https://files.example.test/{id}","updatedAt":{{"milliseconds":{}}}}}"#,
                    1_000 + n,
                    2_000 + n,
                );
                insert.execute((&id, json)).unwrap();
            }
        }
        tx.commit().unwrap();
    }
    let as_it_was = std::fs::read(&swift).unwrap();
    let opened = |name: &str| {
        let path = temp_store(name);
        let done = instant_ffi::migrate_from_swift_sqlite(
            swift.to_str().unwrap().to_owned(),
            path.to_str().unwrap().to_owned(),
            "app".to_owned(),
            NOWHERE.to_owned(),
        )
        .expect("the migration");
        assert_eq!(done.files, 0, "40,000 records are more than a launch brings");
        assert!(done.older_rows_waiting);
        open(options(&path, NOWHERE, FfiTransportMode::HostTransport)).0
    };
    let last = format!("file-{:05}", FILES - 1);

    // Whichever a host asks first, with no wait after the open: the list,
    let store = opened("older-files-list");
    assert_eq!(store.files("app".into(), None).unwrap().len(), FILES);
    assert!(!store.older_rows_waiting().unwrap());
    store.close();

    // one record and the count of copies,
    let store = opened("older-files-one");
    assert_eq!(store.file("app".into(), last.clone()).unwrap().map(|file| file.id), Some(last.clone()));
    assert_eq!(store.file_copies("app".into()).unwrap().count, FILES as u64);
    store.close();

    // or a removal, which finds the record there to remove,
    let store = opened("older-files-remove");
    assert!(store.file_delete("app".into(), last.clone()).unwrap());
    assert!(store.files("app".into(), Some(vec![last.clone()])).unwrap().is_empty());
    assert_eq!(store.file_copies("app".into()).unwrap().count, FILES as u64 - 1);
    store.close();

    // or a record of the host's own, which stands over the older store's.
    let store = opened("older-files-own");
    store.file_put(ffi_file(&last, 9_000, "/new/files/app/own/own.m4a")).unwrap();
    assert_eq!(
        store.file("app".into(), last.clone()).unwrap().map(|file| file.local_path),
        Some("/new/files/app/own/own.m4a".into())
    );
    assert_eq!(store.files("app".into(), None).unwrap().len(), FILES);
    store.close();
    assert_eq!(std::fs::read(&swift).unwrap(), as_it_was, "the Swift file was written");
}
