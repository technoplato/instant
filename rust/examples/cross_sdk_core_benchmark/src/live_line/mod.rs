//! The `live-line` suite: three workloads of a caption session growing by one
//! final line at a time, run through the real client (`InstantAsync`) against
//! the shared wire fixture, with one result shape every SDK prints
//! (`live-line-bench/1`).
//!
//!   refresh-apply   one `refresh-ok` restating the whole result plus one new
//!                   line, into a result that already holds N lines
//!   transact-ack    one final line transacted, until its `transact-ok` has
//!                   arrived and a subscriber holds the line
//!   presence-apply  one interim `refresh-presence` frame of the session's room
//!
//! A run ends `ok: false` when the client's final state does not hash to the
//! fixture's, so a client that is fast because it is wrong is not ranked.
//!
//! This client keeps nothing on disk (`persistence: "none"`): compare it only
//! with another client's in-memory lane.

pub mod fixture;
pub mod meter;
pub mod player;
pub mod state;

#[cfg(test)]
mod tests;

use fixture::{pinned_hash, step_file, Fixture};
use futures_util::{SinkExt, StreamExt};
use instant_client::{ConnectionConfig, InstantAsync};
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
    TransactAck,
    PresenceApply,
}

impl Workload {
    pub fn name(self) -> &'static str {
        match self {
            Workload::RefreshApply => "refresh-apply",
            Workload::TransactAck => "transact-ack",
            Workload::PresenceApply => "presence-apply",
        }
    }

    pub fn parse(name: &str) -> Option<Workload> {
        [Workload::RefreshApply, Workload::TransactAck, Workload::PresenceApply]
            .into_iter()
            .find(|w| w.name() == name)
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
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ClientInfo {
    pub sdk: &'static str,
    pub version: String,
    pub commit: String,
    pub build: &'static str,
    /// Where results and writes are kept: this client keeps them in memory only.
    pub persistence: &'static str,
    pub lane: &'static str,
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
    pub not_measured: Vec<&'static str>,
    pub timestamp_ms: u128,
}

/// What a workload hands back to be put in the result.
#[derive(Default)]
struct Outcome {
    samples: Vec<u64>,
    counters: Vec<meter::Counters>,
    frame_bytes: Vec<u64>,
    correctness: Correctness,
    failures: Vec<String>,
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
            persistence: "none",
            lane: "memory",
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
        not_measured: vec![
            "sqlite: this client keeps nothing on disk",
            "energy",
            "instructions of the client alone: the figure is the whole process, the player's send included",
        ],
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
    let player = match Player::start(fixture.clone()) {
        Ok(player) => player,
        Err(reason) => {
            result.failures.push(format!("player: {reason}"));
            return result;
        }
    };

    if options.transport_floor {
        match runtime.block_on(transport_floor(&player, &fixture, options)) {
            Ok(floor) => result.transport_floor.p50_nanoseconds = Some(floor),
            Err(reason) => result.failures.push(format!("transport floor: {reason}")),
        }
    }

    if options.count_allocations {
        meter::enable_counting();
    }
    let baseline = meter::process();
    let outcome = runtime.block_on(async {
        let mut outcome = Outcome::default();
        // The calibration's frames are the player's, not the run's.
        let calibration = player.report().await.unwrap_or_default();
        if let Err(reason) = run_workload(&player, &fixture, options, &mut outcome).await {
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

async fn run_workload(
    player: &Player,
    fixture: &Fixture,
    options: &Options,
    outcome: &mut Outcome,
) -> Result<(), String> {
    let client = connect(player).await?;
    let result = workload_steps(&client, player, fixture, options, outcome).await;
    if result.is_err() {
        // Why a step never arrived is often the socket's story, not the store's.
        let liveness = client.liveness().await;
        outcome.failures.push(format!(
            "the client's socket: status {:?}, {} connections, last error {}",
            liveness.status,
            liveness.connections,
            liveness.last_error.as_deref().unwrap_or("none")
        ));
    }
    client.shutdown().await;
    result
}

async fn workload_steps(
    client: &InstantAsync,
    player: &Player,
    fixture: &Fixture,
    options: &Options,
    outcome: &mut Outcome,
) -> Result<(), String> {
    let manifest = &fixture.manifest;
    let last = manifest.operations(options.workload == Workload::PresenceApply);
    let fault_at = |step: usize| if step == last { options.fault } else { Fault::None };
    match options.workload {
        Workload::RefreshApply => {
            let mut results = client.subscribe(&manifest.query).await;
            let mut last = next_result(&mut results, options.timeout, "the first answer").await?;
            for step in 1..=manifest.steps {
                let size = player.load(&step_file("refresh-ok", step), fault_at(step)).await?;
                let before = meter::counters();
                let sent = player.send_staged()?;
                last = next_result(&mut results, options.timeout, "a refresh").await?;
                let observed = Instant::now();
                let after = meter::counters();
                let sent = sent.await.map_err(|_| "the player did not send the frame".to_string())?;
                outcome.samples.push(observed.saturating_duration_since(sent).as_nanos() as u64);
                outcome.counters.push(after.since(&before));
                outcome.frame_bytes.push(size as u64);
            }
            check_state(manifest, &last, manifest.steps, outcome)
        }
        Workload::TransactAck => {
            let mut results = client.subscribe(&manifest.query).await;
            next_result(&mut results, options.timeout, "the first answer").await?;
            for step in 1..=manifest.steps {
                let input = fixture.read(&step_file("transact", step))?;
                let chunk = transaction_chunk(&input)?;
                let before = meter::counters();
                let called = Instant::now();
                client
                    .transact_chunks(std::slice::from_ref(&chunk))
                    .await
                    .map_err(|e| format!("transact {step} was not acknowledged: {e}"))?;
                // The operation ends when the write is acknowledged and a
                // subscriber holds the line, as it does for every client.
                loop {
                    let shown = next_result(&mut results, options.timeout, "a written line").await?;
                    if rows(&shown, &manifest.namespace).len() >= manifest.lines + step {
                        break;
                    }
                }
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
            }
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
            Workload::RefreshApply | Workload::PresenceApply => {
                let stem = if options.workload == Workload::RefreshApply { "refresh-ok" } else { "presence" };
                player.load(&step_file(stem, step), Fault::None).await?;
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
--workload <refresh-apply|transact-ack|presence-apply> [--pins <pins.json>] [--commit <sha>] \
[--timeout-ms <n>] [--no-transport-floor] [--no-allocation-count]\n       cross-sdk-core-benchmark --suite live-line --conformance <dir>";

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
    let result = run(&options);
    println!("{}", serde_json::to_string_pretty(&result).unwrap_or_default());
    if result.ok { 0 } else { 1 }
}
