//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  CONFIRMED WRITES THAT NO REFRESH FOLLOWS                                   │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  A client that writes rows its own queries do not select gets no refresh    │
//! │  for those writes, nor does one with no query open. The writes it holds     │
//! │  must not grow without limit.                                               │
//! │                                                                             │
//! │  Against the fake server: a subscribed query on `todos` or none, writes to  │
//! │  `notes`, each confirmed, no refresh sent. The clock is the test's own.     │
//! │                                                                             │
//! │  WHY: a confirmed write left the client's list only when every query's      │
//! │  result had passed it, and a result moves only when a refresh arrives. The  │
//! │  TypeScript client also drops a confirmed write 30 s after confirmation     │
//! │  (`_cleanupPendingMutationsTimeout` in client/packages/core/src/Reactor.js).│
//! │                                                                             │
//! │  With no query open a confirmed write was let go of at once. The query      │
//! │  opened next may be answered from before the write, by a server that reads  │
//! │  a copy of its database a little behind: the row was gone until a refresh.  │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/confirmed_writes.rs                          │
//! └─────────────────────────────────────────────────────────────────────────────┘

#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;
mod support;

use instant_client::{ClientOptions, Clock, ConnectionConfig, QueryState, Reactor};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;
use tokio::sync::watch;

/// One write to `notes`: a new row with a title.
fn note_steps(id: &str) -> serde_json::Value {
    json!([
        ["add-triple", id, attr_id("notes", "id"), id],
        ["add-triple", id, attr_id("notes", "title"), "x"],
    ])
}

/// A client of `mock`, connected.
async fn client(mock: &Mock, options: ClientOptions, clock: Clock) -> Reactor {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_clock(cfg, options, clock);
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    reactor
}

/// Wait until the query is answered, and it holds these notes.
async fn holds(notes: &mut watch::Receiver<QueryState>, ids: &[&str]) {
    let shown = |state: &QueryState| state.data().map(|data| row_ids(data, "notes"));
    let there = notes.wait_for(|state| shown(state).is_some_and(|shown| shown == ids));
    if tokio::time::timeout(Duration::from_secs(5), there).await.is_err() {
        panic!("the query holds {:?}, not {ids:?}", shown(&notes.borrow()));
    }
}

/// The fake server answers a query as of its transaction 1, and keeps no
/// write it is sent. So what the query shows of the write is the client's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_confirmed_with_no_query_open_is_in_the_query_opened_next() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = client(&mock, ClientOptions::default(), Clock::system()).await;
    let written = reactor.transact(note_steps("n1")).await.expect("confirmed").expect("a tx-id");

    let mut notes = reactor.subscribe(json!({"notes": {}})).await;
    holds(&mut notes, &["n1"]).await;

    // An answer from before the write, and then one that has come to it.
    mock.put("notes", "n2", json!({"title": "someone else's"}));
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id: written - 1 });
    holds(&mut notes, &["n1", "n2"]).await;
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id: written });
    holds(&mut notes, &["n2"]).await;
    assert_eq!(reactor.liveness().await.pending_writes, 0, "every query has come to it");
    reactor.stop().await;
}

/// What the store keeps of a list is what it was answered last. A write that
/// was taken after the list closed is in no answer: the next start, with no
/// server to ask, shows it all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_confirmed_after_its_list_closed_is_there_at_the_next_start() {
    let home = line::Home::new("confirmed-unseen").await;
    let mock = home.serve(Opts::default()).await;
    mock.put("todos", "t0", json!({"title": "answered"}));
    let (reactor, durable) = home.started().await;
    line::shows(&mut line::todos(&reactor).await, &[("t0", "answered")]).await;
    reactor.unsubscribe(&json!({"todos": {}})).await;
    line::write(&reactor, "t1", "taken").await;
    line::eventually("the server takes it", async || line::waiting(&reactor).await.is_empty()).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    mock.stop_listening().await;
    home.closed().await;

    let (reactor, _durable) = home.started().await;
    line::shows(&mut line::todos(&reactor).await, &[("t0", "answered"), ("t1", "taken")]).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_writes_stay_bounded_when_no_query_is_open() {
    let mock = Mock::start(Opts::default()).await;
    let now = Arc::new(Mutex::new(Instant::now()));
    let read = now.clone();
    let options = ClientOptions::default().with_confirmed_write_cleanup(Duration::from_secs(30), 0);
    let reactor = client(&mock, options, Clock::new(move || *read.lock().unwrap())).await;
    for i in 0..6 {
        reactor.transact(note_steps(&format!("n{i}"))).await.expect("write confirmed");
    }
    assert_eq!(reactor.liveness().await.pending_writes, 6);
    *now.lock().unwrap() += Duration::from_secs(31);
    reactor.transact(note_steps("n-last")).await.expect("write confirmed");
    assert_eq!(reactor.liveness().await.pending_writes, 1, "only the one just confirmed is held");
    reactor.stop().await;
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
    let reactor = client(&mock, options, clock).await;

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
