//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  CONFIRMED WRITES THAT NO REFRESH FOLLOWS                                   │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  A client that writes rows its own queries do not select gets no refresh    │
//! │  for those writes. The writes it holds must not grow without limit.         │
//! │                                                                             │
//! │  Against the fake server: one subscribed query on `todos`, writes to        │
//! │  `notes`, each confirmed, no refresh sent. The clock is the test's own.     │
//! │                                                                             │
//! │  WHY: a confirmed write left the client's list only when every query's      │
//! │  result had passed it, and a result moves only when a refresh arrives. The  │
//! │  TypeScript client also drops a confirmed write 30 s after confirmation     │
//! │  (`_cleanupPendingMutationsTimeout` in client/packages/core/src/Reactor.js).│
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/confirmed_writes.rs                          │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use instant_client::{ClientOptions, Clock, ConnectionConfig, Reactor};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;

/// One write to `notes`: a new row with a title.
fn note_steps(id: &str) -> serde_json::Value {
    json!([
        ["add-triple", id, attr_id("notes", "id"), id],
        ["add-triple", id, attr_id("notes", "title"), "x"],
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_writes_stay_bounded_when_writes_are_confirmed_and_no_refresh_follows() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));

    let now = Arc::new(Mutex::new(Instant::now()));
    let read = now.clone();
    let clock = Clock::new(move || *read.lock().unwrap());
    // The TypeScript client's 30 s, from the first held write (its tests set
    // the threshold to 0 too).
    let options = ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_clock(cfg, options, clock);
    reactor.start().await.expect("start");
    reactor
        .wait_for_attrs(Duration::from_secs(10))
        .await
        .expect("attrs");

    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        todos.wait_for(|s| s.data().is_some()),
    )
    .await
    .expect("todos answered in time")
    .expect("todos channel open");

    // Six confirmed writes to a collection the query does not select.
    for i in 0..6 {
        let tx = reactor
            .transact(note_steps(&format!("n{i}")))
            .await
            .expect("write confirmed");
        assert!(tx.is_some(), "the fake server confirms with a tx-id");
    }
    let held_before = reactor.liveness().await.pending_writes;
    assert!(
        held_before >= 5,
        "no refresh followed, so the confirmed writes are still held: {held_before}"
    );

    // 31 s later, by the test's clock, one more confirmed write.
    *now.lock().unwrap() += Duration::from_secs(31);
    reactor
        .transact(note_steps("n-last"))
        .await
        .expect("write confirmed");

    let held_after = reactor.liveness().await.pending_writes;
    println!("MEASURED held writes: before the 30 s passed {held_before}, after {held_after}");
    assert_eq!(
        held_after, 1,
        "writes confirmed more than 30 s ago are dropped; the one just confirmed is held"
    );

    reactor.stop().await;
}
