//! The live-line suite against the committed conformance fixture
//! (`protocol/fixtures/live-line/conformance`: 8 lines, 2 steps). No network
//! beyond 127.0.0.1, no generator needed.

use super::fixture::Fixture;
use super::player::Fault;
use super::state::canonical;
use super::{conformance, run, Options, Workload};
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
