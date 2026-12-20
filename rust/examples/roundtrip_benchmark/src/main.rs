//! Round-trip benchmark for the Rust InstantDB client port.
//!
//! Reproduces the same workload shape used in the prior Swift and Node runs:
//! one writer client, one reader subscription, an ephemeral app, and a burst
//! of create/update mutations against a `segments` collection.

use futures_util::StreamExt;
use instant_admin::client::DEFAULT_API_URI;
use instant_admin::ephemeral::EphemeralApp;
use instant_admin::AdminClient;
use instant_client::reactor::ConnectionStatus;
use instant_client::{Auth, ConnectionConfig, InstantAsync};
use instant_core::instatx::tx;
use instant_core::val;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, Mutex};
use uuid::Uuid;

type DynError = Box<dyn Error + Send + Sync>;
type DynResult<T> = Result<T, DynError>;
type TxFuture = Pin<Box<dyn Future<Output = instant_client::Result<Option<i64>>> + Send>>;
type TxResult = instant_client::Result<Option<i64>>;

#[derive(Debug)]
struct BenchmarkError(String);

impl std::fmt::Display for BenchmarkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for BenchmarkError {}

#[derive(Debug, Clone)]
struct BenchmarkConfig {
    entity_count: usize,
    update_rounds: usize,
    payload_bytes: usize,
    timeout: Duration,
    api_uri: String,
    ws_uri: String,
}

#[derive(Debug, Clone)]
struct SegmentSeed {
    id: String,
    run_id: String,
    created_at: usize,
    revision: usize,
    text: String,
}

#[derive(Debug, Clone)]
struct PendingUpdate {
    id: String,
    revision: usize,
    text: String,
}

#[derive(Debug, Clone)]
struct SegmentSnapshot {
    id: String,
    revision: usize,
    text: String,
}

#[derive(Debug, Clone, Default)]
struct ReaderState {
    segments: Vec<SegmentSnapshot>,
    callback_count: usize,
    last_error: Option<String>,
}

#[derive(Debug, Serialize)]
struct BenchmarkMetrics {
    entity_count: usize,
    update_rounds: usize,
    total_updates: usize,
    payload_bytes: usize,
    create_issue_ms: f64,
    create_ack_ms: f64,
    create_round_trip_ms: f64,
    update_issue_ms: f64,
    update_ack_ms: f64,
    post_issue_convergence_ms: f64,
    total_round_trip_ms: f64,
    ops_per_second: f64,
    payload_mb_per_second: f64,
    remote_callback_count: usize,
    remote_count: usize,
    memory_delta_mb: f64,
}

fn boxed_error(message: impl Into<String>) -> DynError {
    Box::new(BenchmarkError(message.into()))
}

fn env_int(name: &str, default_value: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(default_value)
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|raw| raw.trim().to_owned())
        .filter(|raw| !raw.is_empty())
}

fn debug_enabled() -> bool {
    matches!(
        env_string("INSTANT_BENCH_DEBUG").as_deref(),
        Some("1" | "true" | "TRUE" | "yes" | "YES")
    )
}

fn default_websocket_uri(api_uri: &str) -> String {
    let api_uri = api_uri.trim_end_matches('/');
    if let Some(rest) = api_uri.strip_prefix("https://") {
        return format!("wss://{rest}/runtime/session");
    }
    if let Some(rest) = api_uri.strip_prefix("http://") {
        return format!("ws://{rest}/runtime/session");
    }
    "wss://api.instantdb.com/runtime/session".to_owned()
}

fn make_payload(entity_index: usize, round: usize, bytes: usize) -> String {
    let prefix = format!("entity:{entity_index};round:{round};");
    if prefix.len() >= bytes {
        return prefix.chars().take(bytes).collect();
    }

    let pad_count = bytes - prefix.len();
    let pad_character = ((entity_index + round) % 10).to_string();
    format!("{prefix}{}", pad_character.repeat(pad_count))
}

fn minimal_benchmark_schema() -> Value {
    fn data_attr(value_type: &str, required: bool, indexed: bool, unique: bool) -> Value {
        json!({
            "valueType": value_type,
            "required": required,
            "isIndexed": indexed,
            "config": {
                "indexed": indexed,
                "unique": unique,
            },
            "metadata": {},
        })
    }

    json!({
        "entities": {
            "segments": {
                "attrs": {
                    "createdAt": data_attr("number", true, true, false),
                    "revision": data_attr("number", true, false, false),
                    "runID": data_attr("string", true, true, false),
                    "text": data_attr("string", true, false, false),
                },
                "links": {},
            }
        },
        "links": {},
        "rooms": {},
    })
}

fn open_rules(entities: &[&str]) -> Value {
    let mut rules = serde_json::Map::new();
    for entity in entities {
        rules.insert(
            (*entity).to_owned(),
            json!({
                "allow": {
                    "view": "true",
                    "create": "true",
                    "update": "true",
                    "delete": "true",
                }
            }),
        );
    }
    Value::Object(rules)
}

fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1_000.0
}

fn current_memory_bytes() -> i64 {
    let pid = std::process::id().to_string();
    let output = match Command::new("ps").args(["-o", "rss=", "-p", &pid]).output() {
        Ok(output) => output,
        Err(_) => return 0,
    };
    if !output.status.success() {
        return 0;
    }

    let rss_kb = match String::from_utf8(output.stdout) {
        Ok(raw) => raw.trim().parse::<i64>().ok(),
        Err(_) => None,
    };

    rss_kb.unwrap_or(0) * 1024
}

fn parse_segments(data: &Value) -> Result<Vec<SegmentSnapshot>, String> {
    let Some(segments) = data.get("segments").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };

    segments
        .iter()
        .map(|segment| {
            let id = segment
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "segment is missing string id".to_owned())?;
            let revision = segment
                .get("revision")
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("segment {id} is missing numeric revision"))?;
            let text = segment
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("segment {id} is missing string text"))?;

            Ok(SegmentSnapshot {
                id: id.to_owned(),
                revision: revision as usize,
                text: text.to_owned(),
            })
        })
        .collect()
}

async fn await_authenticated(
    client: &InstantAsync,
    label: &str,
    timeout: Duration,
) -> DynResult<()> {
    let mut status_rx = client.subscribe_connection_status();
    let start = Instant::now();

    loop {
        match status_rx.borrow().clone() {
            ConnectionStatus::Authenticated => return Ok(()),
            ConnectionStatus::Errored(message) => {
                return Err(boxed_error(format!(
                    "{label} entered errored connection state: {message}"
                )))
            }
            ConnectionStatus::Closed => {
                return Err(boxed_error(format!(
                    "{label} connection closed before authentication finished"
                )))
            }
            ConnectionStatus::Connecting | ConnectionStatus::Opened => {}
        }

        if start.elapsed() >= timeout {
            return Err(boxed_error(format!(
                "{label} failed to authenticate within {} ms",
                timeout.as_millis()
            )));
        }

        status_rx.changed().await.map_err(|_| {
            boxed_error(format!(
                "{label} stopped reporting connection status before authentication finished"
            ))
        })?;
    }
}

async fn reader_snapshot(
    reader: &InstantAsync,
    reader_state: &Arc<Mutex<ReaderState>>,
) -> Result<ReaderState, String> {
    match reader.connection_status() {
        ConnectionStatus::Errored(message) => {
            return Err(format!("reader connection errored: {message}"))
        }
        ConnectionStatus::Closed => {
            return Err("reader connection closed unexpectedly".to_owned())
        }
        ConnectionStatus::Connecting | ConnectionStatus::Opened | ConnectionStatus::Authenticated => {
        }
    }

    let snapshot = reader_state.lock().await.clone();
    if let Some(error) = snapshot.last_error.clone() {
        return Err(error);
    }
    Ok(snapshot)
}

async fn wait_for_remote_count(
    reader: &InstantAsync,
    reader_state: &Arc<Mutex<ReaderState>>,
    expected_count: usize,
    timeout: Duration,
) -> DynResult<f64> {
    let start = Instant::now();

    while start.elapsed() < timeout {
        let snapshot = reader_snapshot(reader, reader_state)
            .await
            .map_err(boxed_error)?;
        if snapshot.segments.len() == expected_count {
            return Ok(elapsed_ms(start));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    Err(boxed_error(
        "Expected all benchmark entities to appear on the remote reader.",
    ))
}

async fn wait_for_final_state(
    reader: &InstantAsync,
    reader_state: &Arc<Mutex<ReaderState>>,
    expected_count: usize,
    final_revision: usize,
    expected_final_text_by_id: &HashMap<String, String>,
    timeout: Duration,
) -> DynResult<f64> {
    let start = Instant::now();

    while start.elapsed() < timeout {
        let snapshot = reader_snapshot(reader, reader_state)
            .await
            .map_err(boxed_error)?;

        if snapshot.segments.len() == expected_count
            && snapshot.segments.iter().all(|segment| {
                expected_final_text_by_id
                    .get(&segment.id)
                    .map(|expected_text| {
                        segment.revision == final_revision && segment.text == *expected_text
                    })
                    .unwrap_or(false)
            })
        {
            return Ok(elapsed_ms(start));
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    Err(boxed_error(
        "Expected reader client to observe the final revision for every entity.",
    ))
}

async fn wait_for_schema_ready(admin: &AdminClient, timeout: Duration) -> DynResult<()> {
    let probe_query = json!({
        "segments": {
            "$": {
                "where": { "runID": "schema-probe" },
                "order": { "createdAt": "asc" },
            }
        }
    });
    let start = Instant::now();

    while start.elapsed() < timeout {
        match admin.query(&probe_query).await {
            Ok(_) => return Ok(()),
            Err(instant_admin::AdminError::Api { message, .. })
                if message.contains("segments.createdAt")
                    && (message.contains("not indexed") || message.contains("not typed")) =>
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(error) => return Err(Box::new(error)),
        }
    }

    Err(boxed_error(
        "Timed out waiting for the benchmark schema to become queryable.",
    ))
}

async fn create_benchmark_app(api_uri: &str) -> DynResult<EphemeralApp> {
    let api_uri = api_uri.trim_end_matches('/');
    let response = reqwest::Client::new()
        .post(format!("{api_uri}/dash/apps/ephemeral"))
        .json(&json!({
            "title": format!("rust-roundtrip-{}", Uuid::new_v4().simple()),
            "schema": minimal_benchmark_schema(),
            "rules": {
                "code": open_rules(&["segments"]),
            },
        }))
        .send()
        .await?;

    let status = response.status();
    let payload: Value = response.json().await?;
    if !status.is_success() {
        let message = payload
            .get("message")
            .or_else(|| payload.get("error"))
            .and_then(Value::as_str)
            .unwrap_or("unknown error");
        return Err(boxed_error(format!(
            "Failed to create benchmark app ({status}): {message}"
        )));
    }

    let id = payload
        .get("app")
        .and_then(|app| app.get("id"))
        .and_then(Value::as_str)
        .ok_or_else(|| boxed_error("ephemeral app response is missing app.id"))?;
    let admin_token = payload
        .get("app")
        .and_then(|app| app.get("admin-token"))
        .and_then(Value::as_str)
        .ok_or_else(|| boxed_error("ephemeral app response is missing app.admin-token"))?;
    let title = payload
        .get("app")
        .and_then(|app| app.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("rust-roundtrip");

    Ok(EphemeralApp {
        id: id.to_owned(),
        admin_token: admin_token.to_owned(),
        title: title.to_owned(),
    })
}

async fn await_transact_tasks(
    ready_results: Vec<TxResult>,
    inflight_futures: Vec<TxFuture>,
) -> DynResult<()> {
    for result in ready_results {
        let _ = result?;
    }
    for future in inflight_futures {
        let tx_id = future.await?;
        let _ = tx_id;
    }
    Ok(())
}

async fn poll_once(future: &mut TxFuture) -> Option<TxResult> {
    futures_util::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        std::task::Poll::Ready(result) => std::task::Poll::Ready(Some(result)),
        std::task::Poll::Pending => std::task::Poll::Ready(None),
    })
    .await
}

fn benchmark_config() -> BenchmarkConfig {
    let api_uri = env_string("INSTANT_TEST_API_ORIGIN")
        .or_else(|| env_string("INSTANT_BENCH_API_URI"))
        .unwrap_or_else(|| DEFAULT_API_URI.to_owned());
    let ws_uri = env_string("INSTANT_BENCH_WS_URI").unwrap_or_else(|| default_websocket_uri(&api_uri));

    BenchmarkConfig {
        entity_count: env_int("INSTANT_BENCH_ENTITY_COUNT", 32),
        update_rounds: env_int("INSTANT_BENCH_UPDATE_ROUNDS", 16),
        payload_bytes: env_int("INSTANT_BENCH_PAYLOAD_BYTES", 512),
        timeout: Duration::from_secs(env_int("INSTANT_BENCH_TIMEOUT_SECONDS", 30) as u64),
        api_uri,
        ws_uri,
    }
}

#[tokio::main]
async fn main() -> DynResult<()> {
    let config = benchmark_config();

    let app = create_benchmark_app(&config.api_uri).await?;
    let admin = AdminClient::with_api_uri(&app.id, &app.admin_token, &config.api_uri);

    wait_for_schema_ready(&admin, config.timeout).await?;

    let writer_user = Auth::with_api_uri(&app.id, &config.api_uri)
        .sign_in_as_guest()
        .await?;
    let reader_user = Auth::with_api_uri(&app.id, &config.api_uri)
        .sign_in_as_guest()
        .await?;

    let writer = Arc::new(
        InstantAsync::new(
            ConnectionConfig::user(&app.id, &writer_user.refresh_token)
                .with_ws_uri(&config.ws_uri),
        )
        .await?,
    );
    let reader = Arc::new(
        InstantAsync::new(
            ConnectionConfig::user(&app.id, &reader_user.refresh_token)
                .with_ws_uri(&config.ws_uri),
        )
        .await?,
    );

    await_authenticated(writer.as_ref(), "writer", Duration::from_secs(15)).await?;
    await_authenticated(reader.as_ref(), "reader", Duration::from_secs(15)).await?;

    let run_id = Uuid::new_v4().to_string().to_lowercase();
    let ids: Vec<String> = (0..config.entity_count)
        .map(|_| Uuid::new_v4().to_string().to_lowercase())
        .collect();
    let initial_segments: Vec<SegmentSeed> = ids
        .iter()
        .enumerate()
        .map(|(index, id)| SegmentSeed {
            id: id.clone(),
            run_id: run_id.clone(),
            created_at: index,
            revision: 0,
            text: make_payload(index, 0, config.payload_bytes),
        })
        .collect();
    let updates: Vec<PendingUpdate> = ids
        .iter()
        .enumerate()
        .flat_map(|(index, id)| {
            (1..=config.update_rounds).map(move |round| PendingUpdate {
                id: id.clone(),
                revision: round,
                text: make_payload(index, round, config.payload_bytes),
            })
        })
        .collect();
    let expected_final_text_by_id: HashMap<String, String> = ids
        .iter()
        .enumerate()
        .map(|(index, id)| {
            (
                id.clone(),
                make_payload(index, config.update_rounds, config.payload_bytes),
            )
        })
        .collect();

    let reader_state = Arc::new(Mutex::new(ReaderState::default()));
    let query = json!({
        "segments": {
            "$": {
                "where": { "runID": run_id },
                "order": { "createdAt": "asc" },
            }
        }
    });
    let mut stream = reader.subscribe(&query).await;
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let reader_state_task = Arc::clone(&reader_state);
    let reader_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                maybe_data = stream.next() => {
                    match maybe_data {
                        Some(Ok(data)) => {
                            let mut state = reader_state_task.lock().await;
                            match parse_segments(&data) {
                                Ok(segments) => {
                                    state.callback_count += 1;
                                    state.segments = segments;
                                    state.last_error = None;
                                }
                                Err(error) => {
                                    state.last_error = Some(error);
                                }
                            }
                        }
                        Some(Err(error)) => {
                            let mut state = reader_state_task.lock().await;
                            state.last_error = Some(error.to_string());
                        }
                        None => {
                            let mut state = reader_state_task.lock().await;
                            if state.last_error.is_none() {
                                state.last_error = Some("reader subscription closed unexpectedly".to_owned());
                            }
                            break;
                        }
                    }
                }
            }
        }
    });

    let start_memory_bytes = current_memory_bytes();

    let create_start = Instant::now();
    let mut create_ready = Vec::new();
    let mut create_inflight = Vec::new();
    for segment in &initial_segments {
        let writer = Arc::clone(&writer);
        let chunk = tx("segments", segment.id.as_str()).update(val!({
            "runID": (segment.run_id.as_str()),
            "createdAt": (segment.created_at as i64),
            "revision": (segment.revision as i64),
            "text": (segment.text.as_str()),
        }));
        let mut future: TxFuture = Box::pin(async move {
            let chunks = [chunk];
            writer.transact_chunks(&chunks).await
        });
        if let Some(result) = poll_once(&mut future).await {
            create_ready.push(result);
        } else {
            create_inflight.push(future);
        }
    }
    let create_issue_ms = elapsed_ms(create_start);
    await_transact_tasks(create_ready, create_inflight).await?;
    let create_ack_ms = elapsed_ms(create_start);

    if debug_enabled() {
        let admin_data = admin.query(&query).await?;
        let admin_count = admin_data["segments"]
            .as_array()
            .map(|segments| segments.len())
            .unwrap_or(0);
        eprintln!("[debug] admin query count after create ack: {admin_count}");
    }

    let create_round_trip_ms = wait_for_remote_count(
        reader.as_ref(),
        &reader_state,
        config.entity_count,
        config.timeout,
    )
    .await?;

    let update_start = Instant::now();
    let mut update_ready = Vec::new();
    let mut update_inflight = Vec::new();
    for update in &updates {
        let writer = Arc::clone(&writer);
        let chunk = tx("segments", update.id.as_str()).update(val!({
            "revision": (update.revision as i64),
            "text": (update.text.as_str()),
        }));
        let mut future: TxFuture = Box::pin(async move {
            let chunks = [chunk];
            writer.transact_chunks(&chunks).await
        });
        if let Some(result) = poll_once(&mut future).await {
            update_ready.push(result);
        } else {
            update_inflight.push(future);
        }
    }
    let update_issue_ms = elapsed_ms(update_start);
    await_transact_tasks(update_ready, update_inflight).await?;
    let update_ack_ms = elapsed_ms(update_start);

    if debug_enabled() {
        let live_snapshot = reader_state.lock().await.clone();
        let live_min_revision = live_snapshot
            .segments
            .iter()
            .map(|segment| segment.revision)
            .min()
            .unwrap_or(0);
        let live_max_revision = live_snapshot
            .segments
            .iter()
            .map(|segment| segment.revision)
            .max()
            .unwrap_or(0);
        eprintln!(
            "[debug] live snapshot after update ack: count={}, callbacks={}, min_revision={}, max_revision={}",
            live_snapshot.segments.len(),
            live_snapshot.callback_count,
            live_min_revision,
            live_max_revision,
        );

        let admin_data = admin.query(&query).await?;
        let admin_segments = parse_segments(&admin_data).map_err(boxed_error)?;
        let admin_min_revision = admin_segments
            .iter()
            .map(|segment| segment.revision)
            .min()
            .unwrap_or(0);
        let admin_max_revision = admin_segments
            .iter()
            .map(|segment| segment.revision)
            .max()
            .unwrap_or(0);
        eprintln!(
            "[debug] admin snapshot after update ack: count={}, min_revision={}, max_revision={}",
            admin_segments.len(),
            admin_min_revision,
            admin_max_revision,
        );
    }

    let post_issue_wait_start = Instant::now();
    let _ = wait_for_final_state(
        reader.as_ref(),
        &reader_state,
        config.entity_count,
        config.update_rounds,
        &expected_final_text_by_id,
        config.timeout,
    )
    .await?;
    let post_issue_convergence_ms = elapsed_ms(post_issue_wait_start);
    let total_round_trip_ms = elapsed_ms(update_start);

    let end_memory_bytes = current_memory_bytes();
    let memory_delta_mb = (end_memory_bytes - start_memory_bytes) as f64 / 1_000_000.0;
    let snapshot = reader_state.lock().await.clone();
    let total_updates = updates.len();
    let ops_per_second = total_updates as f64 / (update_issue_ms / 1_000.0).max(0.001);
    let payload_mb_per_second = (total_updates * config.payload_bytes) as f64
        / 1_000_000.0
        / (update_issue_ms / 1_000.0).max(0.001);

    let metrics = BenchmarkMetrics {
        entity_count: config.entity_count,
        update_rounds: config.update_rounds,
        total_updates,
        payload_bytes: config.payload_bytes,
        create_issue_ms,
        create_ack_ms,
        create_round_trip_ms,
        update_issue_ms,
        update_ack_ms,
        post_issue_convergence_ms,
        total_round_trip_ms,
        ops_per_second,
        payload_mb_per_second,
        remote_callback_count: snapshot.callback_count,
        remote_count: snapshot.segments.len(),
        memory_delta_mb,
    };

    println!(
        "RUST_BENCHMARK_RESULT {}",
        serde_json::to_string(&metrics)?
    );

    let _ = shutdown_tx.send(());
    let _ = reader_task.await;
    writer.close().await;
    reader.close().await;

    Ok(())
}
