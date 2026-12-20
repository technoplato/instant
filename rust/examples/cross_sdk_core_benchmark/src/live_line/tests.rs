//! The live-line suite against the committed conformance fixture
//! (`protocol/fixtures/live-line/conformance`: 8 lines, 2 steps). No network
//! beyond 127.0.0.1, no generator needed.

use super::fixture::Fixture;
use super::player::Fault;
use super::state::canonical;
use super::{conformance, run, Options, Persistence, Workload};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../protocol/fixtures/live-line")
}

fn conformance_dir() -> PathBuf {
    fixtures().join("conformance")
}

fn options(workload: Workload) -> Options {
    let mut options = Options::new(conformance_dir(), workload);
    options.timeout = Duration::from_secs(5);
    options
}

fn manifest() -> Value {
    serde_json::from_str(&std::fs::read_to_string(conformance_dir().join("manifest.json")).unwrap()).unwrap()
}

#[test]
fn the_result_carries_sdk_contract_version_and_a_state_hash() {
    let result = run(&options(Workload::RefreshApply));
    let json = serde_json::to_value(&result).unwrap();
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(json["schema"], "live-line-bench/1");
    assert_eq!(json["suite"], "live-line");
    assert_eq!(json["contractVersion"], 1);
    assert_eq!(json["client"]["sdk"], "rust");
    assert_eq!(json["client"]["persistence"], "none");
    assert_eq!(json["workload"], "refresh-apply");
    assert_eq!(json["fixture"]["sha256"], manifest["sha256"]);
    assert_eq!(json["fixture"]["lines"], 8);
    assert_eq!(json["operations"], 2);
    assert_eq!(json["correctness"]["stateSha256"], manifest["expected"]["state"][2]["stateSha256"]);
    assert_eq!(json["correctness"]["windowSha256"], manifest["expected"]["state"][2]["windowSha256"]);
    assert_eq!(json["correctness"]["rows"], 10);
    assert_eq!(json["correctness"]["addQueries"], 1);
    assert_eq!(json["time"]["samples"].as_array().unwrap().len(), 2);
    assert!(json["time"]["minNanoseconds"].as_u64().unwrap() > 0);
    assert!(json["allocations"]["countPerOperation"].as_u64().unwrap() > 0);
    assert!(json["memory"]["footprintPeakBytes"].as_u64().unwrap() > 0);
    assert!(json["memory"]["residentPeakBytes"].as_u64().unwrap() > 0);
    assert!(json["wire"]["frameBytes"].as_u64().unwrap() > 10_000);
    assert!(json["machine"]["cores"].as_u64().unwrap() > 0);
}

#[test]
fn a_wrong_final_window_fails_the_run() {
    let mut options = options(Workload::RefreshApply);
    options.fault = Fault::StaleNewestLine;
    let result = run(&options);

    assert!(!result.ok, "a run whose newest line is stale must not be ok");
    assert!(
        result.failures.iter().any(|f| f.contains("window")),
        "failures: {:?}",
        result.failures
    );
    assert_ne!(result.correctness.window_sha256, result.correctness.expected_window_sha256);
    assert_ne!(result.correctness.state_sha256, result.correctness.expected_state_sha256);
}

#[test]
fn a_transacted_line_is_acknowledged_and_ends_at_the_fixture_state() {
    let result = run(&options(Workload::TransactAck));
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(result.operations, 2);
    assert_eq!(
        result.correctness.state_sha256.as_deref(),
        manifest["expected"]["state"][2]["stateSha256"].as_str()
    );
    assert_eq!(result.correctness.rows, Some(10));
}

#[test]
fn an_interim_presence_frame_ends_at_the_fixture_presence() {
    let result = run(&options(Workload::PresenceApply));
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(result.operations, 2);
    assert_eq!(
        result.correctness.state_sha256.as_deref(),
        manifest["expected"]["presence"][1]["sha256"].as_str()
    );
}

#[test]
fn a_stale_interim_fails_the_run() {
    let mut options = options(Workload::PresenceApply);
    options.fault = Fault::StaleNewestLine;
    let result = run(&options);

    assert!(!result.ok);
    assert!(result.failures.iter().any(|f| f.contains("presence")), "failures: {:?}", result.failures);
}

#[test]
fn the_conformance_frames_are_decoded_and_answered_as_the_fixture_says() {
    let report = conformance(&conformance_dir(), Duration::from_secs(5)).expect("the conformance run");
    let wrong: Vec<_> = report.checks.iter().filter(|c| !c.ok).collect();

    assert!(wrong.is_empty(), "frames this client answers differently: {wrong:#?}");
    // add-query-ok (2), then per step: the acknowledged write, its refresh (2),
    // the facts sent, a presence frame; then the presence patch.
    assert_eq!(report.checks.len(), 2 + 2 * 5 + 1);
    assert_eq!(report.fixture_sha256, manifest()["sha256"].as_str().unwrap());
}

/// The fixture marks its `refresh-delta` frame `expected-to-fail`: no client
/// applies one yet. When this client learns to, this test fails: change the
/// status to `must-pass` in the generator and assert `applied` here.
#[test]
fn a_refresh_delta_is_not_applied_yet() {
    assert_eq!(manifest()["expected"]["refreshDelta"]["status"], "expected-to-fail");
    let report = conformance(&conformance_dir(), Duration::from_secs(5)).expect("the conformance run");

    assert_ne!(report.refresh_delta, "applied");
    assert!(
        ["resubscribed", "ignored"].contains(&report.refresh_delta.as_str()),
        "what the client did with the delta: {}",
        report.refresh_delta
    );
}

// ---------------------------------------------------------------------------
// Refresh deltas, and the lanes that keep rows in SQLite
// ---------------------------------------------------------------------------

/// The `refresh-delta` workload: the same lines arriving as deltas, a
/// numbered first answer and then one `instaql-delta` per line. The client
/// ends at the fixture's state, having asked for the query once.
#[test]
fn a_run_of_refresh_deltas_ends_at_the_fixture_state() {
    let whole = run(&options(Workload::RefreshApply));
    let result = run(&options(Workload::RefreshDelta));
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(result.workload, "refresh-delta");
    assert_eq!(result.operations, 2);
    assert_eq!(result.correctness.rows, Some(10));
    assert_eq!(
        result.correctness.state_sha256.as_deref(),
        manifest["expected"]["state"][2]["stateSha256"].as_str()
    );
    assert_eq!(
        result.correctness.window_sha256.as_deref(),
        manifest["expected"]["state"][2]["windowSha256"].as_str()
    );
    assert_eq!(result.correctness.add_queries, 1, "a delta the client could not apply makes it ask again");
    // A delta carries one line; a whole result carries all of them.
    assert!(
        result.wire.frame_bytes * 4 < whole.wire.frame_bytes,
        "a delta frame is {} bytes, a whole result {}",
        result.wire.frame_bytes,
        whole.wire.frame_bytes
    );
}

#[test]
fn a_stale_line_in_a_delta_fails_the_run() {
    let mut options = options(Workload::RefreshDelta);
    options.fault = Fault::StaleNewestLine;
    let result = run(&options);

    assert!(!result.ok, "a run whose newest line is stale must not be ok");
    assert!(result.failures.iter().any(|f| f.contains("window")), "failures: {:?}", result.failures);
}

/// A lane that keeps nothing on disk says so, and reports no SQLite figures.
#[test]
fn a_memory_lane_reports_no_sqlite() {
    let json = serde_json::to_value(run(&options(Workload::RefreshApply))).unwrap();
    assert_eq!(json["client"]["persistence"], "none");
    assert_eq!(json["client"]["lane"], "memory");
    assert!(json.get("sqlite").is_none());
    assert!(json["client"].get("durability").is_none());
}

fn sqlite(workload: Workload, persistence: Persistence) -> (super::LiveLineResult, Value) {
    let mut options = options(workload);
    options.persistence = persistence;
    let result = run(&options);
    let json = serde_json::to_value(&result).unwrap();
    (result, json)
}

/// The full-stack lane: the real client with a real SQLite file under it.
/// Each refresh restates the whole result; the disk is written where the
/// result changed, which is one line. What is on disk afterwards, read back
/// with no socket, hashes to the fixture's state.
#[test]
fn a_sqlite_lane_keeps_the_rows_on_disk_and_counts_what_it_wrote() {
    let (result, json) = sqlite(Workload::RefreshApply, Persistence::SqliteNormal);
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(json["client"]["persistence"], "sqlite");
    assert_eq!(json["client"]["lane"], "sqlite");
    assert_eq!(json["client"]["durability"], "normal");
    assert_eq!(json["correctness"]["stateSha256"], manifest["expected"]["state"][2]["stateSha256"]);

    let sqlite = &json["sqlite"];
    assert_eq!(sqlite["durability"], "normal");
    assert!(sqlite["dbBytesEnd"].as_u64().unwrap() > 0, "{sqlite}");
    assert!(sqlite["walBytesEnd"].is_u64(), "{sqlite}");
    // Swift's names for the same two sizes, so one table reads both clients.
    assert_eq!(sqlite["databaseBytesEnd"], sqlite["dbBytesEnd"]);
    assert_eq!(sqlite["logBytesEnd"], sqlite["walBytesEnd"]);
    // Two refreshes, one new line each: two entities written, none removed.
    assert_eq!(sqlite["entityUpserts"], 2, "{sqlite}");
    assert_eq!(sqlite["entityDeletes"], 0, "{sqlite}");
    assert!(sqlite["commits"].as_u64().unwrap() >= 2, "{sqlite}");
    assert!(sqlite["blobBytesWritten"].as_u64().unwrap() > 1_000, "{sqlite}");
    assert_eq!(sqlite["perOperation"]["entityUpserts"], 1, "{sqlite}");
    assert!(sqlite["perOperation"]["commits"].as_u64().unwrap() >= 1, "{sqlite}");
    // The first answer wrote every line once.
    assert_eq!(sqlite["firstAnswer"]["entityUpserts"], 8, "{sqlite}");
    // And the file holds the result: read back offline, it is the fixture's.
    assert_eq!(sqlite["diskRows"], 10, "{sqlite}");
    assert_eq!(sqlite["diskStateSha256"], manifest["expected"]["state"][2]["stateSha256"], "{sqlite}");
    assert!(
        !result.not_measured.iter().any(|n| n.starts_with("sqlite")),
        "a SQLite lane measures SQLite: {:?}",
        result.not_measured
    );
}

/// Deltas into SQLite, synced on every commit: one entity written per line.
#[test]
fn refresh_deltas_into_sqlite_write_one_entity_a_line() {
    let (result, json) = sqlite(Workload::RefreshDelta, Persistence::SqliteFull);
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(json["client"]["durability"], "full");
    assert_eq!(json["correctness"]["addQueries"], 1);
    let sqlite = &json["sqlite"];
    assert_eq!(sqlite["durability"], "full");
    assert_eq!(sqlite["entityUpserts"], 2, "{sqlite}");
    assert_eq!(sqlite["perOperation"]["entityUpserts"], 1, "{sqlite}");
    assert_eq!(sqlite["diskRows"], 10, "{sqlite}");
    assert_eq!(sqlite["diskStateSha256"], manifest["expected"]["state"][2]["stateSha256"], "{sqlite}");
}

/// A write through the full stack: kept in the outbox before it is sent,
/// marked when the server takes it, and its line on disk after the refresh.
#[test]
fn a_transacted_line_goes_through_the_outbox_on_disk() {
    let (result, json) = sqlite(Workload::TransactAck, Persistence::SqliteNormal);
    let manifest = manifest();

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(result.operations, 2);
    let sqlite = &json["sqlite"];
    assert_eq!(sqlite["outboxEnqueues"], 2, "{sqlite}");
    assert_eq!(sqlite["outboxConfirms"], 2, "{sqlite}");
    assert_eq!(sqlite["diskRows"], 10, "{sqlite}");
    assert_eq!(sqlite["diskStateSha256"], manifest["expected"]["state"][2]["stateSha256"], "{sqlite}");
}

/// A presence frame touches no row: a SQLite lane applies it and writes
/// nothing.
#[test]
fn a_presence_frame_writes_nothing_to_sqlite() {
    let (result, json) = sqlite(Workload::PresenceApply, Persistence::SqliteNormal);

    assert!(result.ok, "failures: {:?}", result.failures);
    assert_eq!(json["sqlite"]["entityUpserts"], 0);
    assert_eq!(json["sqlite"]["perOperation"]["commits"], 0);
}

#[test]
fn the_workloads_and_lanes_are_named_on_the_command_line() {
    for name in ["refresh-apply", "refresh-delta", "transact-ack", "presence-apply"] {
        assert_eq!(Workload::parse(name).map(Workload::name), Some(name));
    }
    assert_eq!(Workload::parse("refresh"), None);
    assert_eq!(Persistence::parse("none"), Some(Persistence::None));
    assert_eq!(Persistence::parse("sqlite-normal"), Some(Persistence::SqliteNormal));
    assert_eq!(Persistence::parse("sqlite-full"), Some(Persistence::SqliteFull));
    assert_eq!(Persistence::parse("sqlite"), None);
}

#[test]
fn a_fixture_whose_bytes_changed_is_refused() {
    let copy = std::env::temp_dir().join(format!("live-line-fixture-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&copy);
    std::fs::create_dir_all(&copy).unwrap();
    for entry in std::fs::read_dir(conformance_dir()).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), copy.join(entry.file_name())).unwrap();
    }
    assert!(Fixture::load(&copy).is_ok());

    let frame = copy.join("refresh-ok-002.json");
    let changed = std::fs::read_to_string(&frame).unwrap().replacen("speaker-", "speaker_", 1);
    std::fs::write(&frame, changed).unwrap();
    let result = run(&Options::new(copy.clone(), Workload::RefreshApply));
    let _ = std::fs::remove_dir_all(&copy);

    assert!(!result.ok);
    assert!(result.failures.iter().any(|f| f.starts_with("fixture:")), "failures: {:?}", result.failures);
    assert_eq!(result.operations, 0);
}

#[test]
fn a_fixture_that_is_not_the_pinned_one_is_refused() {
    // The conformance fixture is not one of the pinned benchmark sizes.
    let mut options = options(Workload::RefreshApply);
    options.pins = Some(fixtures().join("pins.json"));
    let result = run(&options);

    assert!(!result.ok);
    assert!(result.failures.iter().any(|f| f.starts_with("fixture:")), "failures: {:?}", result.failures);
}

#[test]
fn canonical_json_is_the_generators() {
    // The same value and bytes as `generate.test.mjs`.
    let mut out = String::new();
    canonical(&json!({"b": 1, "a": "x\"y\\z", "B": [true, null]}), &mut out).unwrap();
    assert_eq!(out, r#"{"B":[true,null],"a":"x\"y\\z","b":1}"#);

    let mut whole = String::new();
    canonical(&json!(1700000000000.0), &mut whole).unwrap();
    assert_eq!(whole, "1700000000000");
    assert!(canonical(&json!(1.5), &mut String::new()).is_err());
}
