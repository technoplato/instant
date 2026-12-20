//! The `live-line` suite: four workloads of a caption session growing by one
//! final line at a time, run through the real client (`InstantAsync`) against
//! the shared wire fixture, with one result shape every SDK prints
//! (`live-line-bench/1`).
//!
//!   refresh-apply   one `refresh-ok` restating the whole result plus one new
//!                   line, into a result that already holds N lines
//!   refresh-delta   the same line as an `instaql-delta`: what the result
//!                   gained, into a result that already holds N lines
//!   transact-ack    one final line transacted, until its `transact-ok` has
//!                   arrived and a subscriber holds the line
//!   presence-apply  one interim `refresh-presence` frame of the session's room
//!
//! A run ends `ok: false` when the client's final state does not hash to the
//! fixture's, so a client that is fast because it is wrong is not ranked.
//!
//! Two kinds of lane (`--persistence`):
//!
//!   none            the client keeps nothing on disk. Compare it only with
//!                   another client's in-memory lane.
//!   sqlite-normal   the full stack: a real SQLite file under the client
//!   sqlite-full     (`Durable::open`), rows and writes kept in it. An
//!                   operation ends when the subscriber holds the result
//!                   *and* the store has committed everything it was sent
//!                   (`Durable::flush`). `normal` syncs at checkpoints
//!                   (`synchronous = NORMAL`); `full` syncs on every
//!                   commit, the client's own default. What the store wrote
//!                   is in the result's `sqlite`, and the rows it holds at
//!                   the end are read back with no socket and must hash to
//!                   the fixture's state too.

pub mod fixture;
pub mod meter;
pub mod player;
pub mod state;

#[cfg(test)]
mod tests;

use fixture::{pinned_hash, step_file, Fixture};
use futures_util::{SinkExt, StreamExt};
use instant_client::durable::{Durability, Durable, DurableOptions};
use instant_client::{ClientOptions, ConnectionConfig, InstantAsync, PersistMetrics};
use instant_core::instatx::{tx, TransactionChunk};
use player::{Fault, Player};
use serde::Serialize;
use serde_json::Value;
use state::{canonical_sha256, state_hashes, StateHashes};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

pub const RESULT_SCHEMA: &str = "live-line-bench/1";
pub const CONTRACT_VERSION: u32 = 1;
/// The fixture's app id is synthetic; the client only needs one to say `init`.
const APP_ID: &str = "00000000-0000-4000-8000-000000000000";
/// Client worker threads. Two is enough for one client and keeps runs alike.
const CLIENT_WORKERS: usize = 2;
/// A presence frame costs about 0.2 M instructions and a whole run of them
/// ends within a millisecond, so anything a client still does after connecting
/// would be most of the count. Every client waits this long first.
const SETTLE_BEFORE_PRESENCE: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Workload {
    RefreshApply,
    RefreshDelta,
    TransactAck,
    PresenceApply,
}

impl Workload {
    pub fn name(self) -> &'static str {
        match self {
            Workload::RefreshApply => "refresh-apply",
            Workload::RefreshDelta => "refresh-delta",
            Workload::TransactAck => "transact-ack",
            Workload::PresenceApply => "presence-apply",
        }
    }

    pub fn parse(name: &str) -> Option<Workload> {
        [
            Workload::RefreshApply,
            Workload::RefreshDelta,
            Workload::TransactAck,
            Workload::PresenceApply,
        ]
        .into_iter()
        .find(|w| w.name() == name)
    }
}

/// Where the client keeps its rows and its writes.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Persistence {
    /// Nowhere: in memory only.
    #[default]
    None,
    /// A SQLite file synced at checkpoints (`synchronous = NORMAL`).
    SqliteNormal,
    /// A SQLite file synced on every commit (`synchronous = FULL`).
    SqliteFull,
}

impl Persistence {
    pub fn name(self) -> &'static str {
        match self {
            Persistence::None => "none",
            Persistence::SqliteNormal => "sqlite-normal",
            Persistence::SqliteFull => "sqlite-full",
        }
    }

    pub fn parse(name: &str) -> Option<Persistence> {
        [Persistence::None, Persistence::SqliteNormal, Persistence::SqliteFull]
            .into_iter()
            .find(|p| p.name() == name)
    }

    /// How hard a commit is pushed to the disk; `None` with no disk.
    fn durability(self) -> Option<(Durability, &'static str)> {
        match self {
            Persistence::None => None,
            Persistence::SqliteNormal => Some((Durability::Normal, "normal")),
            Persistence::SqliteFull => Some((Durability::Full, "full")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Options {
    pub fixture_dir: PathBuf,
    pub workload: Workload,
    /// `pins.json`: when given, the fixture's hash must be the pinned one.
    pub pins: Option<PathBuf>,
    pub commit: String,
    /// How long a step may take before the run fails.
    pub timeout: Duration,
    pub fault: Fault,
    /// Measure what the loopback socket alone costs for this workload's frames.
    pub transport_floor: bool,
    /// Count allocations. Off, a run shows what the counting itself costs in time.
    pub count_allocations: bool,
    /// How the run's subscriber takes each result.
    pub observer: Observer,
    /// Where the client keeps its rows and its writes.
    pub persistence: Persistence,
}

/// How a subscriber takes a query's results.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Observer {
    /// Each result as its own JSON value (`QueryStream::next`): a copy of
    /// every row, as this client has always handed results over.
    #[default]
    Json,
    /// Each result as shared rows (`QueryStream::next_rows`): the store's
    /// own rows, nothing copied.
    Rows,
}

impl Observer {
    pub fn name(self) -> &'static str {
        match self {
            Observer::Json => "json",
            Observer::Rows => "rows",
        }
    }
}

impl Options {
    pub fn new(fixture_dir: PathBuf, workload: Workload) -> Options {
        Options {
            fixture_dir,
            workload,
            pins: None,
            commit: "unknown".to_string(),
            timeout: Duration::from_secs(60),
            fault: Fault::None,
            transport_floor: true,
            count_allocations: true,
            observer: Observer::Json,
            persistence: Persistence::None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ClientInfo {
    pub sdk: &'static str,
    pub version: String,
    pub commit: String,
    pub build: &'static str,
    /// Where results and writes are kept: `none` (in memory only) or
    /// `sqlite` (a real file under the client).
    pub persistence: &'static str,
    /// `memory` or `sqlite`.
    pub lane: &'static str,
    /// How hard a SQLite lane pushes a commit to the disk: `normal` (synced
    /// at checkpoints) or `full` (synced on every commit).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub durability: Option<&'static str>,
    /// How the run's subscriber took each result: `json` or `rows`.
    pub observer: &'static str,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct FixtureInfo {
    pub schema: String,
    pub seed: u64,
    pub lines: usize,
    pub steps: usize,
    pub sha256: String,
    /// Whether the hash was checked against `pins.json`.
    pub pinned: bool,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Correctness {
    pub state_sha256: Option<String>,
    pub expected_state_sha256: Option<String>,
    pub window_sha256: Option<String>,
    pub expected_window_sha256: Option<String>,
    /// The ids in the order the client returned the rows. Reported, not a
    /// failure: contract version 1 does not fix a result's order.
    pub order_sha256: Option<String>,
    pub expected_order_sha256: Option<String>,
    pub order_matches: Option<bool>,
    pub rows: Option<usize>,
    /// How many times the client asked for the query. More than once means it
    /// could not apply a frame and started over.
    pub add_queries: u64,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Timing {
    pub unit: &'static str,
    pub samples: Vec<u64>,
    pub min_nanoseconds: u64,
    pub p50_nanoseconds: u64,
    pub max_nanoseconds: u64,
}

impl Timing {
    fn of(samples: Vec<u64>) -> Timing {
        let mut sorted = samples.clone();
        sorted.sort_unstable();
        Timing {
            unit: "ns",
            min_nanoseconds: sorted.first().copied().unwrap_or(0),
            p50_nanoseconds: median(&sorted),
            max_nanoseconds: sorted.last().copied().unwrap_or(0),
            samples,
        }
    }
}

fn median(sorted: &[u64]) -> u64 {
    if sorted.is_empty() {
        0
    } else {
        sorted[(sorted.len() - 1) / 2]
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportFloor {
    /// How the frames reach the client: this client has no in-process seam,
    /// so they cross a loopback WebSocket.
    pub kind: &'static str,
    /// The same frames to a socket that only receives them (no decode, no
    /// apply): what the time per operation includes that is not the client's.
    pub p50_nanoseconds: Option<u64>,
    /// The most heap the process held while that socket received them: the
    /// player's copy of a frame and a bare socket's buffers and message.
    /// What the run's heap peak holds that no client could avoid while a
    /// frame arrives whole over this socket library.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heap_peak_bytes: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PerOperation {
    /// Median over the operations of this run.
    pub count_per_operation: u64,
    pub bytes_per_operation: u64,
    pub scope: &'static str,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Instructions {
    pub per_operation: Option<u64>,
    pub scope: &'static str,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Memory {
    /// Before the client connects, with the player up.
    pub footprint_baseline_bytes: u64,
    /// The process's largest footprint over the whole run.
    pub footprint_peak_bytes: u64,
    pub footprint_end_bytes: u64,
    pub resident_peak_bytes: u64,
    /// Heap the whole process held before the client connected (the player
    /// and the fixture's small frames), in a run that counts allocations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heap_baseline_bytes: Option<i64>,
    /// The most heap the process held from then to the end of the run, less
    /// that baseline: the client's own heap plus one copy of the frame the
    /// player holds while it sends.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heap_peak_over_baseline_bytes: Option<i64>,
    /// Heap still held when the last operation was done and the client still
    /// connected, less the baseline: what the client keeps for the result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heap_held_over_baseline_bytes: Option<i64>,
    /// About how many bytes the client's stores hold when the last operation
    /// is done, by the client's own count (`Liveness`): the rows themselves,
    /// without the socket's buffers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_bytes: Option<u64>,
}

/// What the client's store wrote, counted by the store itself
/// (`instant_client::PersistMetrics`).
#[derive(Debug, Clone, Copy, Serialize, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StoreWrites {
    /// Transactions the store committed, as the store counts them: one for
    /// each, whatever it wrote. The wait that ends an operation
    /// (`Durable::flush`) is itself a transaction, an empty one, so it is
    /// among them although SQLite writes nothing for it.
    pub commits: u64,
    /// Entities of query results written (new or changed).
    pub entity_upserts: u64,
    pub entity_deletes: u64,
    /// Bytes of entity ids and entity data written.
    pub blob_bytes_written: u64,
}

impl StoreWrites {
    fn of(metrics: &PersistMetrics) -> StoreWrites {
        StoreWrites {
            commits: metrics.commits,
            entity_upserts: metrics.entity_upserts,
            entity_deletes: metrics.entity_deletes,
            blob_bytes_written: metrics.blob_bytes_written,
        }
    }
}

/// A SQLite lane's figures: what was written, and what the file is at the end.
#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Sqlite {
    pub durability: &'static str,
    /// The database file's size when the last operation was on disk.
    pub db_bytes_end: u64,
    /// The write-ahead log's size then.
    pub wal_bytes_end: u64,
    /// The same two sizes under the names the Swift client's result uses.
    pub database_bytes_end: u64,
    pub log_bytes_end: u64,
    /// Over the measured operations together (the first answer is apart).
    pub commits: u64,
    pub entity_upserts: u64,
    pub entity_deletes: u64,
    pub blob_bytes_written: u64,
    pub outbox_enqueues: u64,
    pub outbox_confirms: u64,
    pub outbox_removals: u64,
    /// The median over the measured operations.
    pub per_operation: StoreWrites,
    /// What the first answer (the whole result of N lines) wrote.
    pub first_answer: StoreWrites,
    /// The rows the file holds at the end, read back by a client with no
    /// socket: how many, and their state hash. The run fails when it is not
    /// the fixture's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_state_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Wire {
    /// Median size of the frame an operation applies or sends.
    pub frame_bytes: u64,
    pub frames_in: u64,
    pub bytes_in: u64,
    pub frames_out: u64,
    pub bytes_out: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveLineResult {
    pub schema: &'static str,
    pub suite: &'static str,
    pub contract_version: u32,
    pub client: ClientInfo,
    pub machine: meter::Machine,
    pub fixture: FixtureInfo,
    pub workload: &'static str,
    pub ok: bool,
    pub failures: Vec<String>,
    pub correctness: Correctness,
    pub operations: usize,
    pub time: Timing,
    pub transport_floor: TransportFloor,
    pub instructions: Instructions,
    pub allocations: PerOperation,
    pub memory: Memory,
    pub wire: Wire,
    /// What the client's store wrote and holds; a SQLite lane only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqlite: Option<Sqlite>,
    /// What the first answer cost: the fixture's lines, all of them, into a
    /// client that held none (the initial sync). One sample, not a median.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_answer: Option<FirstAnswer>,
    pub not_measured: Vec<&'static str>,
    pub timestamp_ms: u128,
}

/// The cost of a query's first answer, from the subscription to the moment
/// a subscriber holds every row (and, on a SQLite lane, the store has
/// committed them).
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FirstAnswer {
    pub nanoseconds: u64,
    /// Instructions retired by the whole process meanwhile.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<u64>,
    /// Heap allocations by the client's threads, and their bytes; 0 in a run
    /// that does not count them.
    pub allocations: u64,
    pub allocated_bytes: u64,
}

/// What a workload hands back to be put in the result.
#[derive(Default)]
struct Outcome {
    first_answer_cost: Option<FirstAnswer>,
    samples: Vec<u64>,
    counters: Vec<meter::Counters>,
    frame_bytes: Vec<u64>,
    correctness: Correctness,
    failures: Vec<String>,
    /// Heap the process held after the last operation, the client still up.
    heap_held: Option<i64>,
    /// What the client's stores hold then, by its own count.
    store_bytes: Option<u64>,
    /// What the store wrote for each measured operation; a SQLite lane only.
    store_writes: Vec<PersistMetrics>,
    /// What the store wrote for the first answer.
    first_answer: Option<PersistMetrics>,
    /// The database's and the log's sizes after the last operation.
    file_bytes: Option<(u64, u64)>,
}

/// The client of a run, with its store when the lane has one.
struct Client {
    instant: InstantAsync,
    store: Option<Store>,
}

/// A SQLite lane's store: a file of this run's own, in a folder of its own.
#[derive(Clone)]
struct Store {
    durable: Durable,
    path: PathBuf,
}

impl Store {
    /// A new file for this run. Under the system's temporary folder, on the
    /// same disk a real client's store would be on.
    fn create(durability: Durability) -> Result<Store, String> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("live-line-bench-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).map_err(|e| format!("cannot make a folder for the store: {e}"))?;
        let path = dir.join("store.sqlite");
        Store::open(path, durability)
    }

    fn open(path: PathBuf, durability: Durability) -> Result<Store, String> {
        let durable = Durable::open(
            &path,
            DurableOptions {
                durability,
                ..DurableOptions::default()
            },
        )
        .map_err(|e| format!("the store did not open: {e}"))?;
        Ok(Store { durable, path })
    }

    /// The database file's size and its write-ahead log's.
    fn file_bytes(&self) -> (u64, u64) {
        let size = |path: &std::path::Path| std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        let mut log = self.path.clone().into_os_string();
        log.push("-wal");
        (size(&self.path), size(std::path::Path::new(&log)))
    }

    fn remove(&self) {
        if let Some(dir) = self.path.parent() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

impl Client {
    /// Wait until the store has committed everything it was sent. The end of
    /// an operation for a lane that keeps rows on disk; nothing for one that
    /// does not.
    async fn persisted(&self) -> Result<(), String> {
        match &self.store {
            Some(store) => store.durable.flush().await.map_err(|e| format!("the store did not commit: {e}")),
            None => Ok(()),
        }
    }

    fn written(&self) -> Option<PersistMetrics> {
        self.store.as_ref().map(|store| store.durable.metrics())
    }

    /// Record what the store wrote since `before` as one operation's.
    fn note_written(&self, before: Option<PersistMetrics>, outcome: &mut Outcome) {
        if let (Some(before), Some(now)) = (before, self.written()) {
            outcome.store_writes.push(now.since(&before));
        }
    }
}

pub fn run(options: &Options) -> LiveLineResult {
    let mut result = LiveLineResult {
        schema: RESULT_SCHEMA,
        suite: "live-line",
        contract_version: CONTRACT_VERSION,
        client: ClientInfo {
            sdk: "rust",
            version: env!("CARGO_PKG_VERSION").to_string(),
            commit: options.commit.clone(),
            build: if cfg!(debug_assertions) { "debug" } else { "release" },
            persistence: if options.persistence == Persistence::None { "none" } else { "sqlite" },
            lane: if options.persistence == Persistence::None { "memory" } else { "sqlite" },
            durability: options.persistence.durability().map(|(_, name)| name),
            observer: options.observer.name(),
        },
        machine: meter::machine(),
        fixture: FixtureInfo::default(),
        workload: options.workload.name(),
        ok: false,
        failures: Vec::new(),
        correctness: Correctness::default(),
        operations: 0,
        time: Timing::of(Vec::new()),
        transport_floor: TransportFloor {
            kind: "loopback-websocket",
            p50_nanoseconds: None,
            heap_peak_bytes: None,
        },
        instructions: Instructions {
            per_operation: None,
            scope: "process",
        },
        allocations: PerOperation {
            scope: "client threads",
            ..PerOperation::default()
        },
        memory: Memory::default(),
        wire: Wire::default(),
        sqlite: None,
        first_answer: None,
        not_measured: match options.persistence {
            Persistence::None => vec![
                "sqlite: this lane keeps nothing on disk (run with --persistence sqlite-normal or sqlite-full)",
                "energy",
                "instructions of the client alone: the figure is the whole process, the player's send included",
            ],
            _ => vec![
                "energy",
                "instructions of the client alone: the figure is the whole process, the player's send and the store's thread included",
                "syncs of the disk: not counted here; with full durability there is one for each commit that wrote something",
            ],
        },
        timestamp_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0),
    };

    let fixture = match Fixture::load(&options.fixture_dir) {
        Ok(fixture) => fixture,
        Err(reason) => {
            result.failures.push(format!("fixture: {reason}"));
            return result;
        }
    };
    result.fixture = FixtureInfo {
        schema: fixture.manifest.schema.clone(),
        seed: fixture.manifest.seed,
        lines: fixture.manifest.lines,
        steps: fixture.manifest.steps,
        sha256: fixture.manifest.sha256.clone(),
        pinned: false,
    };
    if let Some(pins) = &options.pins {
        match pinned_hash(pins, &fixture.pin_key()) {
            Ok(pinned) if pinned == fixture.manifest.sha256 => result.fixture.pinned = true,
            Ok(pinned) => {
                result.failures.push(format!(
                    "fixture: its hash {} is not the pinned {pinned}",
                    fixture.manifest.sha256
                ));
                return result;
            }
            Err(reason) => {
                result.failures.push(format!("fixture: {reason}"));
                return result;
            }
        }
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(CLIENT_WORKERS)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            result.failures.push(format!("runtime: {e}"));
            return result;
        }
    };
    // A run of deltas is played by a server that numbers its results.
    let player = match Player::start_with(fixture.clone(), options.workload == Workload::RefreshDelta) {
        Ok(player) => player,
        Err(reason) => {
            result.failures.push(format!("player: {reason}"));
            return result;
        }
    };

    if options.transport_floor {
        let heap_before = meter::live_heap().map(|(now, _)| now);
        meter::reset_live_heap_peak();
        match runtime.block_on(transport_floor(&player, &fixture, options)) {
            Ok(floor) => result.transport_floor.p50_nanoseconds = Some(floor),
            Err(reason) => result.failures.push(format!("transport floor: {reason}")),
        }
        result.transport_floor.heap_peak_bytes = heap_before
            .zip(meter::live_heap())
            .map(|(before, (_, peak))| peak - before);
    }

    if options.count_allocations {
        meter::enable_counting();
    }
    let baseline = meter::process();
    let heap_baseline = meter::live_heap().map(|(now, _)| now);
    meter::reset_live_heap_peak();
    let store = match options.persistence.durability() {
        Some((durability, _)) => match Store::create(durability) {
            Ok(store) => Some(store),
            Err(reason) => {
                result.failures.push(reason);
                return result;
            }
        },
        None => None,
    };
    let mut outcome = runtime.block_on(async {
        let mut outcome = Outcome::default();
        // The calibration's frames are the player's, not the run's.
        let calibration = player.report().await.unwrap_or_default();
        if let Err(reason) = run_workload(&player, &fixture, options, store.clone(), &mut outcome).await {
            outcome.failures.push(reason);
        }
        if let Ok(report) = player.report().await {
            outcome.correctness.add_queries = report.ops.get("add-query").copied().unwrap_or(0) as u64;
            // Named from the client's side: `in` is what the client received.
            result.wire.frames_in = report.frames_out - calibration.frames_out;
            result.wire.bytes_in = report.bytes_out - calibration.bytes_out;
            result.wire.frames_out = report.frames_in - calibration.frames_in;
            result.wire.bytes_out = report.bytes_in - calibration.bytes_in;
        }
        outcome
    });
    let end = meter::process();
    let heap_at_end = meter::live_heap();

    // A SQLite lane: what it wrote, and whether the file holds the result.
    // Read after the run's memory was taken, so it is not in those figures.
    if let (Some(store), Some((_, durability))) = (&store, options.persistence.durability()) {
        let mut sqlite = sqlite_report(durability, &outcome);
        // A presence run asks for no query, so its file holds no rows to read.
        if options.workload != Workload::PresenceApply {
            match runtime.block_on(read_back(store, &player.url(), &fixture, options)) {
                Ok(on_disk) => {
                    let expected = fixture.manifest.expected.state.get(fixture.manifest.steps);
                    if outcome.failures.is_empty() && expected.is_some_and(|e| e.state_sha256 != on_disk.state) {
                        outcome.failures.push(format!(
                            "the rows on disk ({}) do not hash to the fixture's state",
                            on_disk.rows
                        ));
                    }
                    sqlite.disk_rows = Some(on_disk.rows);
                    sqlite.disk_state_sha256 = Some(on_disk.state);
                }
                Err(reason) => outcome.failures.push(format!("the store could not be read back: {reason}")),
            }
        }
        store.remove();
        result.sqlite = Some(sqlite);
    }

    result.first_answer = outcome.first_answer_cost;
    result.operations = outcome.samples.len();
    result.time = Timing::of(outcome.samples);
    let mut allocations: Vec<u64> = outcome.counters.iter().map(|c| c.allocations).collect();
    let mut bytes: Vec<u64> = outcome.counters.iter().map(|c| c.allocated_bytes).collect();
    let mut instructions: Vec<u64> = outcome.counters.iter().map(|c| c.instructions).collect();
    let mut frames = outcome.frame_bytes;
    allocations.sort_unstable();
    bytes.sort_unstable();
    instructions.sort_unstable();
    frames.sort_unstable();
    result.allocations.count_per_operation = median(&allocations);
    result.allocations.bytes_per_operation = median(&bytes);
    result.instructions.per_operation = Some(median(&instructions)).filter(|n| *n > 0);
    result.wire.frame_bytes = median(&frames);
    result.memory = Memory {
        footprint_baseline_bytes: baseline.footprint_bytes,
        footprint_peak_bytes: end.footprint_peak_bytes,
        footprint_end_bytes: end.footprint_bytes,
        resident_peak_bytes: end.resident_peak_bytes,
        heap_baseline_bytes: heap_baseline,
        heap_peak_over_baseline_bytes: heap_baseline.zip(heap_at_end).map(|(base, (_, peak))| peak - base),
        heap_held_over_baseline_bytes: heap_baseline.zip(outcome.heap_held).map(|(base, held)| held - base),
        store_bytes: outcome.store_bytes,
    };
    result.correctness = outcome.correctness;
    result.failures.extend(outcome.failures);
    let expected_operations = fixture.manifest.operations(options.workload == Workload::PresenceApply);
    if result.operations != expected_operations {
        result.failures.push(format!(
            "ran {} of the fixture's {} operations",
            result.operations, expected_operations
        ));
    }
    if result.correctness.add_queries > 1 {
        result.failures.push(format!(
            "the client asked for the query {} times: it could not apply a frame and started over",
            result.correctness.add_queries
        ));
    }
    result.ok = result.failures.is_empty();
    result
}

async fn connect(player: &Player) -> Result<InstantAsync, String> {
    let config = ConnectionConfig::anonymous(APP_ID).with_ws_uri(&player.url());
    InstantAsync::new(config).await.map_err(|e| format!("the client did not connect: {e}"))
}

/// The run's client: with `store`, the full stack, its rows and writes kept
/// in that file.
async fn connect_with(player: &Player, store: Option<Store>) -> Result<Client, String> {
    let Some(store) = store else {
        return Ok(Client {
            instant: connect(player).await?,
            store: None,
        });
    };
    let config = ConnectionConfig::anonymous(APP_ID).with_ws_uri(&player.url());
    let instant = InstantAsync::open(config, ClientOptions::default(), store.durable.clone())
        .await
        .map_err(|e| format!("the client did not open its store: {e}"))?;
    instant
        .wait_until_ready()
        .await
        .map_err(|e| format!("the client did not connect: {e}"))?;
    Ok(Client {
        instant,
        store: Some(store),
    })
}

async fn run_workload(
    player: &Player,
    fixture: &Fixture,
    options: &Options,
    store: Option<Store>,
    outcome: &mut Outcome,
) -> Result<(), String> {
    let client = connect_with(player, store).await?;
    let result = workload_steps(&client, player, fixture, options, outcome).await;
    if result.is_err() {
        // Why a step never arrived is often the socket's story, not the store's.
        let liveness = client.instant.liveness().await;
        outcome.failures.push(format!(
            "the client's socket: status {:?}, {} connections, last error {}",
            liveness.status,
            liveness.connections,
            liveness.last_error.as_deref().unwrap_or("none")
        ));
    }
    // The file's sizes while the client still holds it open: the log is
    // folded into the database when the last connection closes.
    if let Some(store) = &client.store {
        let _ = client.persisted().await;
        outcome.file_bytes = Some(store.file_bytes());
    }
    client.instant.shutdown().await;
    result
}

/// Subscribe, and take the query's first answer: every line the fixture
/// starts with, into a client that holds none. What that cost (the initial
/// sync) and what the store wrote for it are noted.
async fn first_answer(
    client: &Client,
    query: &Value,
    options: &Options,
    outcome: &mut Outcome,
) -> Result<(instant_client::async_api::QueryStream, Held), String> {
    let before = client.written();
    let counters = meter::counters();
    let asked = Instant::now();
    let mut results = client.instant.subscribe(query).await;
    let held = next_held(&mut results, options, "the first answer").await?;
    client.persisted().await?;
    let cost = meter::counters().since(&counters);
    outcome.first_answer_cost = Some(FirstAnswer {
        nanoseconds: asked.elapsed().as_nanos() as u64,
        instructions: Some(cost.instructions).filter(|n| *n > 0),
        allocations: cost.allocations,
        allocated_bytes: cost.allocated_bytes,
    });
    if let (Some(before), Some(now)) = (before, client.written()) {
        outcome.first_answer = Some(now.since(&before));
    }
    Ok((results, held))
}

async fn workload_steps(
    full: &Client,
    player: &Player,
    fixture: &Fixture,
    options: &Options,
    outcome: &mut Outcome,
) -> Result<(), String> {
    let client = &full.instant;
    let manifest = &fixture.manifest;
    let last = manifest.operations(options.workload == Workload::PresenceApply);
    let fault_at = |step: usize| if step == last { options.fault } else { Fault::None };
    match options.workload {
        Workload::RefreshApply | Workload::RefreshDelta => {
            let deltas = options.workload == Workload::RefreshDelta;
            let (mut results, mut last) = first_answer(full, &manifest.query, options, outcome).await?;
            for step in 1..=manifest.steps {
                let size = if deltas {
                    player.load_delta(step, fault_at(step)).await?
                } else {
                    player.load(&step_file("refresh-ok", step), fault_at(step)).await?
                };
                let written = full.written();
                let before = meter::counters();
                let sent = player.send_staged()?;
                last = next_held(&mut results, options, "a refresh").await?;
                // A lane that keeps rows on disk is done when they are there.
                full.persisted().await?;
                let observed = Instant::now();
                let after = meter::counters();
                let sent = sent.await.map_err(|_| "the player did not send the frame".to_string())?;
                outcome.samples.push(observed.saturating_duration_since(sent).as_nanos() as u64);
                outcome.counters.push(after.since(&before));
                outcome.frame_bytes.push(size as u64);
                full.note_written(written, outcome);
            }
            // What is kept is read while the subscriber still holds its last
            // result, as a subscriber does between two refreshes.
            note_what_is_kept(client, outcome).await;
            // The hash is taken from the result's JSON, after the last operation
            // is timed: a subscriber of rows never built it.
            check_state(manifest, &last.into_json(), manifest.steps, outcome)
        }
        Workload::TransactAck => {
            let (mut results, _) = first_answer(full, &manifest.query, options, outcome).await?;
            for step in 1..=manifest.steps {
                let input = fixture.read(&step_file("transact", step))?;
                let chunk = transaction_chunk(&input)?;
                let written = full.written();
                let before = meter::counters();
                let called = Instant::now();
                client
                    .transact_chunks(std::slice::from_ref(&chunk))
                    .await
                    .map_err(|e| format!("transact {step} was not acknowledged: {e}"))?;
                // The operation ends when the write is acknowledged and a
                // subscriber holds the line, as it does for every client.
                loop {
                    let shown = next_held(&mut results, options, "a written line").await?;
                    if shown.row_count() >= manifest.lines + step {
                        break;
                    }
                }
                // On disk too: the write in the outbox, and marked accepted.
                full.persisted().await?;
                let acknowledged = Instant::now();
                let after = meter::counters();
                outcome.samples.push(acknowledged.saturating_duration_since(called).as_nanos() as u64);
                outcome.counters.push(after.since(&before));
                outcome.frame_bytes.push(input.len() as u64);
                // Not timed: the server's refresh that covers the write, as it
                // follows every accepted transaction, so no write stays pending.
                player.load(&step_file("refresh-ok", step), fault_at(step)).await?;
                let _ = player.send_staged()?;
                wait_for_refreshes(client, 1 + step as u64, options.timeout).await?;
                // What the write cost the disk, its covering refresh included.
                full.persisted().await?;
                full.note_written(written, outcome);
            }
            note_what_is_kept(client, outcome).await;
            let last = client
                .query(&manifest.query)
                .await
                .map_err(|e| format!("the final result could not be read: {e}"))?;
            check_state(manifest, &last, manifest.steps, outcome)
        }
        Workload::PresenceApply => {
            let mut presence = client.join_room(&manifest.room_type, &manifest.room_id).await;
            let mut last = Value::Null;
            tokio::time::sleep(SETTLE_BEFORE_PRESENCE).await;
            for step in 1..=manifest.operations(true) {
                let size = player.load(&step_file("presence", step), fault_at(step)).await?;
                let written = full.written();
                let before = meter::counters();
                let sent = player.send_staged()?;
                last = tokio::time::timeout(options.timeout, presence.next())
                    .await
                    .map_err(|_| format!("no presence within {:?}", options.timeout))?
                    .ok_or("the presence stream ended")?;
                let observed = Instant::now();
                let after = meter::counters();
                let sent = sent.await.map_err(|_| "the player did not send the frame".to_string())?;
                outcome.samples.push(observed.saturating_duration_since(sent).as_nanos() as u64);
                outcome.counters.push(after.since(&before));
                outcome.frame_bytes.push(size as u64);
                // Presence is not kept: this shows the store wrote nothing.
                full.note_written(written, outcome);
            }
            let expected = manifest
                .expected
                .presence
                .get(manifest.operations(true) - 1)
                .map(|e| e.sha256.clone())
                .ok_or("the manifest names no presence hash")?;
            let actual = peer_presence_sha256(&last, &manifest.peer_session_id)?;
            if actual != expected {
                outcome.failures.push("the peer's presence does not hash to the fixture's".to_string());
            }
            outcome.correctness.state_sha256 = Some(actual);
            outcome.correctness.expected_state_sha256 = Some(expected);
            Ok(())
        }
    }
}

/// The fixture's line as this client's own transaction.
fn transaction_chunk(input: &str) -> Result<TransactionChunk, String> {
    let value: Value = serde_json::from_str(input).map_err(|e| format!("a transact input does not parse: {e}"))?;
    let namespace = value["namespace"].as_str().ok_or("a transact input has no namespace")?;
    let id = value["id"].as_str().ok_or("a transact input has no id")?;
    let fields = instant_core::value::Value::from(value["fields"].clone());
    Ok(tx(namespace, id.to_string()).update(fields))
}

async fn next_result(
    results: &mut instant_client::async_api::QueryStream,
    timeout: Duration,
    what: &str,
) -> Result<Value, String> {
    tokio::time::timeout(timeout, results.next())
        .await
        .map_err(|_| format!("no result for {what} within {timeout:?}"))?
        .ok_or_else(|| format!("the result stream ended before {what}"))?
        .map_err(|e| format!("the query failed: {e}"))
}

/// A SQLite lane's figures from what its operations wrote.
fn sqlite_report(durability: &'static str, outcome: &Outcome) -> Sqlite {
    let total = |field: fn(&PersistMetrics) -> u64| outcome.store_writes.iter().map(field).sum::<u64>();
    let middle = |field: fn(&PersistMetrics) -> u64| {
        let mut values: Vec<u64> = outcome.store_writes.iter().map(field).collect();
        values.sort_unstable();
        median(&values)
    };
    let (db_bytes, wal_bytes) = outcome.file_bytes.unwrap_or((0, 0));
    Sqlite {
        durability,
        db_bytes_end: db_bytes,
        wal_bytes_end: wal_bytes,
        database_bytes_end: db_bytes,
        log_bytes_end: wal_bytes,
        commits: total(|m| m.commits),
        entity_upserts: total(|m| m.entity_upserts),
        entity_deletes: total(|m| m.entity_deletes),
        blob_bytes_written: total(|m| m.blob_bytes_written),
        outbox_enqueues: total(|m| m.outbox_enqueues),
        outbox_confirms: total(|m| m.outbox_confirms),
        outbox_removals: total(|m| m.outbox_removals),
        per_operation: StoreWrites {
            commits: middle(|m| m.commits),
            entity_upserts: middle(|m| m.entity_upserts),
            entity_deletes: middle(|m| m.entity_deletes),
            blob_bytes_written: middle(|m| m.blob_bytes_written),
        },
        first_answer: outcome.first_answer.as_ref().map(StoreWrites::of).unwrap_or_default(),
        disk_rows: None,
        disk_state_sha256: None,
    }
}

/// What the file holds, read by a client that opens it and never connects.
struct OnDisk {
    rows: usize,
    state: String,
}

async fn read_back(store: &Store, server: &str, fixture: &Fixture, options: &Options) -> Result<OnDisk, String> {
    let manifest = &fixture.manifest;
    let (durability, _) = options.persistence.durability().ok_or("this lane has no store")?;
    // A new handle on the same file: what the first one wrote is what a
    // second process would find.
    let reopened = Store::open(store.path.clone(), durability)?;
    // The store is bound to the app and server it was made for, so the same
    // server is named; the client is never started, and nothing connects.
    let config = ConnectionConfig::anonymous(APP_ID).with_ws_uri(server);
    let reactor = instant_client::Reactor::open(config, ClientOptions::default(), reopened.durable.clone())
        .await
        .map_err(|e| format!("the store did not open a second time: {e}"))?;
    let mut results = reactor.subscribe(manifest.query.clone()).await;
    let held = tokio::time::timeout(options.timeout, async {
        loop {
            if let Some(data) = results.borrow_and_update().query_data().cloned() {
                return Some(data);
            }
            if results.changed().await.is_err() {
                return None;
            }
        }
    })
    .await;
    let on_disk = match held {
        // The file holds no result for the query.
        Err(_) | Ok(None) => OnDisk {
            rows: 0,
            state: String::new(),
        },
        Ok(Some(data)) => {
            let hashes = hashes_of(manifest, &data.into_json())?;
            OnDisk {
                rows: hashes.rows,
                state: hashes.state,
            }
        }
    };
    reactor.stop().await;
    Ok(on_disk)
}

/// Reads what the client keeps once the last operation is done: the heap the
/// process holds and, by the client's own count, the size of its stores.
/// Called while the query is still subscribed, after a moment's wait, because
/// the last frame is let go a moment after its result is published.
async fn note_what_is_kept(client: &InstantAsync, outcome: &mut Outcome) {
    tokio::time::sleep(Duration::from_millis(100)).await;
    outcome.heap_held = meter::live_heap().map(|(now, _)| now);
    outcome.store_bytes = Some(client.liveness().await.queries.iter().map(|q| q.store_bytes as u64).sum());
}

/// What a subscriber holds of one result: its own JSON value, or shared rows.
enum Held {
    Json(Value),
    Rows(instant_client::QueryData),
}

impl Held {
    fn row_count(&self) -> usize {
        match self {
            Held::Json(value) => value
                .as_object()
                .map(|o| o.values().filter_map(Value::as_array).map(Vec::len).sum())
                .unwrap_or(0),
            Held::Rows(data) => data.row_count(),
        }
    }

    fn into_json(self) -> Value {
        match self {
            Held::Json(value) => value,
            Held::Rows(data) => data.into_json(),
        }
    }
}

/// The next result, taken as the run's subscriber takes results.
async fn next_held(
    results: &mut instant_client::async_api::QueryStream,
    options: &Options,
    what: &str,
) -> Result<Held, String> {
    match options.observer {
        Observer::Json => next_result(results, options.timeout, what).await.map(Held::Json),
        Observer::Rows => tokio::time::timeout(options.timeout, results.next_rows())
            .await
            .map_err(|_| format!("no result for {what} within {:?}", options.timeout))?
            .ok_or_else(|| format!("the result stream ended before {what}"))?
            .map(Held::Rows)
            .map_err(|e| format!("the query failed: {e}")),
    }
}

/// Returns once the server's results for the query number at least `count`.
async fn wait_for_refreshes(client: &InstantAsync, count: u64, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        let liveness = client.liveness().await;
        if liveness.queries.iter().map(|q| q.refreshes).max().unwrap_or(0) >= count {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("result {count} of the query was not applied within {timeout:?}"));
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The rows of the fixture's namespace in a query result.
fn rows<'a>(result: &'a Value, namespace: &str) -> &'a [Value] {
    result.get(namespace).and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[])
}

fn hashes_of(manifest: &fixture::Manifest, result: &Value) -> Result<StateHashes, String> {
    state_hashes(rows(result, &manifest.namespace), &manifest.fields, manifest.window)
}

/// Compares the client's final result with the fixture's state after `step`.
fn check_state(
    manifest: &fixture::Manifest,
    result: &Value,
    step: usize,
    outcome: &mut Outcome,
) -> Result<(), String> {
    let actual = hashes_of(manifest, result)?;
    let expected = manifest
        .expected
        .state
        .get(step)
        .ok_or_else(|| format!("the manifest names no state after step {step}"))?;
    if actual.state != expected.state_sha256 {
        outcome.failures.push(format!(
            "the final state ({} rows) does not hash to the fixture's ({} rows)",
            actual.rows, expected.lines
        ));
    }
    if actual.window != expected.window_sha256 {
        outcome.failures.push(format!(
            "the final window (the newest {} lines) does not hash to the fixture's",
            manifest.window
        ));
    }
    outcome.correctness.order_matches = Some(actual.order == expected.order_sha256);
    outcome.correctness.rows = Some(actual.rows);
    outcome.correctness.state_sha256 = Some(actual.state);
    outcome.correctness.expected_state_sha256 = Some(expected.state_sha256.clone());
    outcome.correctness.window_sha256 = Some(actual.window);
    outcome.correctness.expected_window_sha256 = Some(expected.window_sha256.clone());
    outcome.correctness.order_sha256 = Some(actual.order);
    outcome.correctness.expected_order_sha256 = Some(expected.order_sha256.clone());
    Ok(())
}

/// The hash of what the room's other member published, as this client holds it.
fn peer_presence_sha256(presence: &Value, peer: &str) -> Result<String, String> {
    let data = presence
        .get(peer)
        .and_then(|p| p.get("data"))
        .ok_or("the room's presence does not hold the peer")?;
    canonical_sha256(data)
}

/// What the loopback socket alone costs for this workload: the same frames to
/// a socket that only receives them, or one small round trip for a write.
async fn transport_floor(player: &Player, fixture: &Fixture, options: &Options) -> Result<u64, String> {
    // No size limit here: the floor is the socket's cost, whatever the frame's size.
    let mut config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default();
    config.max_frame_size = None;
    config.max_message_size = None;
    let (mut socket, _) = tokio_tungstenite::connect_async_with_config(player.url(), Some(config), false)
        .await
        .map_err(|e| format!("the calibration socket did not connect: {e}"))?;
    let steps = fixture.manifest.operations(options.workload == Workload::PresenceApply).min(5);
    let mut samples = Vec::new();
    for step in 1..=steps {
        match options.workload {
            Workload::RefreshApply | Workload::RefreshDelta | Workload::PresenceApply => {
                match options.workload {
                    Workload::RefreshDelta => player.load_delta(step, Fault::None).await?,
                    Workload::RefreshApply => player.load(&step_file("refresh-ok", step), Fault::None).await?,
                    _ => player.load(&step_file("presence", step), Fault::None).await?,
                };
                let sent = player.send_staged()?;
                let received = tokio::time::timeout(options.timeout, socket.next())
                    .await
                    .map_err(|_| "the calibration frame did not arrive".to_string())?;
                let at = Instant::now();
                if !matches!(received, Some(Ok(Message::Text(_)))) {
                    return Err("the calibration socket closed".to_string());
                }
                let sent = sent.await.map_err(|_| "the player did not send the frame".to_string())?;
                samples.push(at.saturating_duration_since(sent).as_nanos() as u64);
            }
            Workload::TransactAck => {
                let input = fixture.read(&step_file("transact", step))?;
                let frame = format!("{{\"op\":\"echo\",\"pad\":{input}}}");
                let at = Instant::now();
                socket.send(Message::Text(frame.into())).await.map_err(|e| e.to_string())?;
                let received = tokio::time::timeout(options.timeout, socket.next())
                    .await
                    .map_err(|_| "the calibration reply did not arrive".to_string())?;
                if !matches!(received, Some(Ok(Message::Text(_)))) {
                    return Err("the calibration socket closed".to_string());
                }
                samples.push(at.elapsed().as_nanos() as u64);
            }
        }
    }
    let _ = socket.close(None).await;
    samples.sort_unstable();
    Ok(median(&samples))
}

// ---------------------------------------------------------------------------
// Conformance: every frame of the committed fixture, decoded and answered
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub name: String,
    pub expected: String,
    pub actual: String,
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConformanceReport {
    pub sdk: &'static str,
    pub fixture_sha256: String,
    pub checks: Vec<Check>,
    /// What the client did with the `refresh-delta` frame: `applied`,
    /// `resubscribed` (it asked for the query again) or `ignored`.
    pub refresh_delta: String,
    pub ok: bool,
}

/// Plays the committed conformance frames to the client and records, frame by
/// frame, whether it ends where the fixture says every client must.
pub fn conformance(fixture_dir: &std::path::Path, timeout: Duration) -> Result<ConformanceReport, String> {
    let fixture = Fixture::load(fixture_dir)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(CLIENT_WORKERS)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let player = Player::start(fixture.clone())?;
    runtime.block_on(conformance_steps(&player, &fixture, timeout))
}

async fn conformance_steps(player: &Player, fixture: &Fixture, timeout: Duration) -> Result<ConformanceReport, String> {
    let manifest = &fixture.manifest;
    let client = connect(player).await?;
    let mut checks: Vec<Check> = Vec::new();
    let mut check = |name: &str, expected: &str, actual: &str| {
        checks.push(Check {
            name: name.to_string(),
            expected: expected.to_string(),
            actual: actual.to_string(),
            ok: expected == actual,
        });
    };

    let mut results = client.subscribe(&manifest.query).await;
    let first = next_result(&mut results, timeout, "add-query-ok").await?;
    let state = hashes_of(manifest, &first)?;
    check("add-query-ok: state", &manifest.expected.state[0].state_sha256, &state.state);
    check("add-query-ok: window", &manifest.expected.state[0].window_sha256, &state.window);

    for step in 1..=manifest.steps {
        let expected = &manifest.expected.state[step];
        let input = fixture.read(&step_file("transact", step))?;
        client
            .transact_chunks(std::slice::from_ref(&transaction_chunk(&input)?))
            .await
            .map_err(|e| format!("transact {step} was not acknowledged: {e}"))?;
        let state = hashes_of(manifest, &current(&client, &manifest.query).await?)?;
        check(&format!("transact {step} acknowledged: state"), &expected.state_sha256, &state.state);

        player.load(&step_file("refresh-ok", step), Fault::None).await?;
        let _ = player.send_staged()?;
        wait_for_refreshes(&client, 1 + step as u64, timeout).await?;
        let state = hashes_of(manifest, &current(&client, &manifest.query).await?)?;
        check(&format!("refresh-ok {step}: state"), &expected.state_sha256, &state.state);
        check(&format!("refresh-ok {step}: window"), &expected.window_sha256, &state.window);
    }

    // What the client sent for each line: the same facts the fixture names.
    let report = player.report().await?;
    let attribute_names = attribute_names(&fixture.read("init-ok.json")?)?;
    for step in 1..=manifest.steps {
        let input: Value = serde_json::from_str(&fixture.read(&step_file("transact", step))?).map_err(|e| e.to_string())?;
        let sent = report.transacts.get(step - 1).cloned().unwrap_or(Value::Null);
        check(
            &format!("transact {step}: the facts sent"),
            &expected_facts(&input)?,
            &sent_facts(&sent, &attribute_names)?,
        );
    }

    let mut presence = client.join_room(&manifest.room_type, &manifest.room_id).await;
    let mut last = Value::Null;
    for step in 1..=manifest.operations(true) {
        player.load(&step_file("presence", step), Fault::None).await?;
        let _ = player.send_staged()?;
        last = tokio::time::timeout(timeout, presence.next())
            .await
            .map_err(|_| "no presence".to_string())?
            .ok_or("the presence stream ended")?;
        check(
            &format!("refresh-presence {step}"),
            &manifest.expected.presence[step - 1].sha256,
            &peer_presence_sha256(&last, &manifest.peer_session_id)?,
        );
    }
    if let Some(patch) = &manifest.expected.patch_presence {
        player.load("patch-presence.json", Fault::None).await?;
        let _ = player.send_staged()?;
        if let Ok(Some(value)) = tokio::time::timeout(timeout, presence.next()).await {
            last = value;
        }
        check("patch-presence", &patch.sha256, &peer_presence_sha256(&last, &manifest.peer_session_id)?);
    }

    // The refresh delta: no client applies one yet (the manifest says
    // `expected-to-fail`). Record what this client does with it.
    let mut refresh_delta = "absent".to_string();
    if let Some(delta) = &manifest.expected.refresh_delta {
        let before = player.report().await?.ops.get("add-query").copied().unwrap_or(0);
        player.load("refresh-delta.json", Fault::None).await?;
        let _ = player.send_staged()?;
        let deadline = Instant::now() + Duration::from_millis(750).min(timeout);
        refresh_delta = "ignored".to_string();
        while Instant::now() < deadline {
            let state = hashes_of(manifest, &current(&client, &manifest.query).await?)?;
            if state.state == delta.applied_state_sha256 {
                refresh_delta = "applied".to_string();
                break;
            }
            if player.report().await?.ops.get("add-query").copied().unwrap_or(0) > before {
                refresh_delta = "resubscribed".to_string();
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    client.shutdown().await;
    let ok = checks.iter().all(|c| c.ok);
    Ok(ConformanceReport {
        sdk: "rust",
        fixture_sha256: manifest.sha256.clone(),
        checks,
        refresh_delta,
        ok,
    })
}

/// What the query holds now, read as a second subscriber would read it.
async fn current(client: &InstantAsync, query: &Value) -> Result<Value, String> {
    client.query(query).await.map_err(|e| format!("the result could not be read: {e}"))
}

/// Attribute id to field name, from `init-ok`'s catalog.
fn attribute_names(init_ok: &str) -> Result<std::collections::BTreeMap<String, String>, String> {
    let frame: Value = serde_json::from_str(init_ok).map_err(|e| e.to_string())?;
    Ok(frame["attrs"]
        .as_array()
        .ok_or("init-ok has no attrs")?
        .iter()
        .filter_map(|a| Some((a["id"].as_str()?.to_string(), a["forward-identity"][2].as_str()?.to_string())))
        .collect())
}

/// The facts of a fixture line, one per line of text, sorted: `id field value`.
fn expected_facts(input: &Value) -> Result<String, String> {
    let id = input["id"].as_str().ok_or("a transact input has no id")?;
    let mut facts = vec![format!("{id} id {}", canonical_text(&Value::String(id.to_string()))?)];
    for (field, value) in input["fields"].as_object().ok_or("a transact input has no fields")? {
        facts.push(format!("{id} {field} {}", canonical_text(value)?));
    }
    facts.sort();
    Ok(facts.join("\n"))
}

/// The facts a client's `transact` frame adds, in the same form. A step that
/// is not an `add-triple` of a known attribute is listed as it was sent, so a
/// client that sends anything else differs visibly.
fn sent_facts(frame: &Value, names: &std::collections::BTreeMap<String, String>) -> Result<String, String> {
    let mut facts = Vec::new();
    for step in frame["tx-steps"].as_array().ok_or("the client sent no tx-steps")? {
        let op = step[0].as_str().unwrap_or("");
        let attribute = step[2].as_str().and_then(|id| names.get(id));
        match (op, step[1].as_str(), attribute) {
            ("add-triple", Some(entity), Some(field)) => {
                facts.push(format!("{entity} {field} {}", canonical_text(&step[3])?));
            }
            _ => facts.push(format!("unexpected step {step}")),
        }
    }
    facts.sort();
    facts.dedup();
    Ok(facts.join("\n"))
}

fn canonical_text(value: &Value) -> Result<String, String> {
    let mut out = String::new();
    state::canonical(value, &mut out)?;
    Ok(out)
}

// ---------------------------------------------------------------------------
// Command line
// ---------------------------------------------------------------------------

const USAGE: &str = "usage: cross-sdk-core-benchmark --suite live-line --fixture <dir> \
--workload <refresh-apply|refresh-delta|transact-ack|presence-apply> [--pins <pins.json>] [--commit <sha>] \
[--timeout-ms <n>] [--no-transport-floor] [--no-allocation-count] [--observer <json|rows>] \
[--persistence <none|sqlite-normal|sqlite-full>]\n       cross-sdk-core-benchmark --suite live-line --conformance <dir>";

/// Runs the suite from the process arguments, prints the JSON result, and
/// returns the exit code: 0 when the run is `ok`, 1 when it is not, 64 for a
/// bad command line.
pub fn main_from_args() -> i32 {
    let args: Vec<String> = std::env::args().collect();
    let value = |name: &str| args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone());
    if let Some(dir) = value("--conformance") {
        return match conformance(std::path::Path::new(&dir), Duration::from_secs(10)) {
            Ok(report) => {
                println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
                if report.ok { 0 } else { 1 }
            }
            Err(reason) => {
                eprintln!("live-line conformance: {reason}");
                1
            }
        };
    }
    let (Some(dir), Some(workload)) = (value("--fixture"), value("--workload").and_then(|w| Workload::parse(&w))) else {
        eprintln!("{USAGE}");
        return 64;
    };
    let mut options = Options::new(PathBuf::from(dir), workload);
    options.pins = value("--pins").map(PathBuf::from);
    if let Some(commit) = value("--commit") {
        options.commit = commit;
    }
    if let Some(ms) = value("--timeout-ms").and_then(|v| v.parse().ok()) {
        options.timeout = Duration::from_millis(ms);
    }
    options.transport_floor = !args.iter().any(|a| a == "--no-transport-floor");
    options.count_allocations = !args.iter().any(|a| a == "--no-allocation-count");
    match value("--observer").as_deref() {
        None | Some("json") => {}
        Some("rows") => options.observer = Observer::Rows,
        Some(_) => {
            eprintln!("{USAGE}");
            return 64;
        }
    }
    match value("--persistence") {
        None => {}
        Some(name) => match Persistence::parse(&name) {
            Some(persistence) => options.persistence = persistence,
            None => {
                eprintln!("{USAGE}");
                return 64;
            }
        },
    }
    if options.count_allocations {
        meter::track_live_heap();
    }
    let result = run(&options);
    println!("{}", serde_json::to_string_pretty(&result).unwrap_or_default());
    if result.ok { 0 } else { 1 }
}
