//! What keeping a query's rows on disk costs the disk, measured through a
//! real client against the in-process fake server.
//!
//! The rule under test: the disk is written where the result changed and
//! nowhere else. A result of 300 rows in which one changed writes one row,
//! whether the server sent a delta or restated all 300 (as a server that
//! knows no deltas always does); a result restated unchanged writes none;
//! and the first answer after a launch writes only what changed while the
//! client was away.

mod support;

use instant_client::durable::{Durable, DurableOptions};
use instant_client::{ClientOptions, ConnectionConfig, PersistMetrics, QueryState, Reactor};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use support::*;

const ROWS: usize = 300;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-incremental-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn quick() -> ClientOptions {
    ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60))
}

async fn open(path: &PathBuf, mock: &Mock) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable.clone())
        .await
        .expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

fn todos_query() -> Value {
    json!({"todos": {}})
}

fn row_id(n: usize) -> String {
    format!("t{n:04}")
}

fn seed(mock: &Mock) {
    for n in 0..ROWS {
        mock.put("todos", &row_id(n), json!({"title": format!("row {n}"), "n": n}));
    }
}

/// The title of each row the subscriber holds, by id.
fn titles(state: &QueryState) -> Rows {
    state
        .data()
        .and_then(|d| d.get("todos"))
        .and_then(|t| t.as_array())
        .map(|rows| {
            rows.iter()
                .map(|r| {
                    (
                        r["id"].as_str().unwrap_or_default().to_string(),
                        r["title"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

type Rows = std::collections::BTreeMap<String, String>;

/// A row's title, or nothing when the row is not held.
fn title<'a>(rows: &'a Rows, id: &str) -> &'a str {
    rows.get(id).map(String::as_str).unwrap_or("")
}

async fn wait_for(
    rx: &mut tokio::sync::watch::Receiver<QueryState>,
    what: &str,
    mut holds: impl FnMut(&Rows) -> bool,
) {
    let timed_out = tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|state| holds(&titles(state))))
        .await
        .is_err();
    if timed_out {
        panic!("never true within 10 s: {what} (the subscriber holds {} rows)", titles(&rx.borrow()).len());
    }
}

/// How many results the server has sent for the client's one query.
async fn refreshes(reactor: &Reactor) -> u64 {
    reactor.liveness().await.queries.first().map_or(0, |q| q.refreshes)
}

async fn wait_for_refresh(reactor: &Reactor, after: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while refreshes(reactor).await <= after {
        assert!(tokio::time::Instant::now() < deadline, "no refresh reached the client within 10 s");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What the store has written since `before`, once everything sent to it is
/// on disk.
async fn written_since(durable: &Durable, before: &PersistMetrics) -> PersistMetrics {
    durable.flush().await.expect("flush");
    durable.metrics().since(before)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_restated_whole_writes_only_the_rows_that_changed() {
    let path = temp_store("restated");
    let mock = Mock::start(Opts::default()).await;
    seed(&mock);
    let (reactor, durable) = open(&path, &mock).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for(&mut todos, "every row arrived", |rows| rows.len() == ROWS).await;

    // The first answer is all of it: there was nothing on disk.
    let first = written_since(&durable, &PersistMetrics::default()).await;
    assert_eq!(first.entity_upserts, ROWS as u64);
    assert_eq!(first.entity_deletes, 0);

    // One row changes. This server knows no deltas: it restates all 300.
    let before = durable.metrics();
    mock.put("todos", &row_id(7), json!({"title": "row 7, edited", "n": 7}));
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for(&mut todos, "the edit arrived", |rows| title(rows, &row_id(7)) == "row 7, edited").await;
    let cost = written_since(&durable, &before).await;
    assert_eq!(cost.entity_upserts, 1, "one row changed: one row is written, not {ROWS}");
    assert_eq!(cost.entity_deletes, 0);
    assert!(
        cost.blob_bytes_written < 200,
        "one row is some eighty bytes, not {}",
        cost.blob_bytes_written
    );

    // One row leaves and one arrives, in one restated result.
    let before = durable.metrics();
    mock.delete("todos", &row_id(8));
    mock.put("todos", "t-new", json!({"title": "new", "n": 1}));
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for(&mut todos, "one left and one came", |rows| {
        !rows.contains_key(&row_id(8)) && rows.contains_key("t-new")
    })
    .await;
    let cost = written_since(&durable, &before).await;
    assert_eq!((cost.entity_upserts, cost.entity_deletes), (1, 1));

    // Restated with nothing changed: no row is written.
    let before = durable.metrics();
    let seen = refreshes(&reactor).await;
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for_refresh(&reactor, seen).await;
    let cost = written_since(&durable, &before).await;
    assert_eq!(
        (cost.entity_upserts, cost.entity_deletes, cost.blob_bytes_written),
        (0, 0, 0),
        "a result that changed nothing writes no row"
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_writes_the_rows_it_touched() {
    let path = temp_store("delta");
    let mock = Mock::start(Opts {
        send_versions: true,
        ..Opts::default()
    })
    .await;
    seed(&mock);
    let (reactor, durable) = open(&path, &mock).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for(&mut todos, "every row arrived", |rows| rows.len() == ROWS).await;
    durable.flush().await.expect("flush");

    // Row 1 is edited, row 2 leaves, a new row arrives.
    let before = durable.metrics();
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 3,
        "computations": [{
            "instaql-query": todos_query(),
            "version": 2,
            "instaql-delta": {
                "base-version": 1,
                "added": [
                    [row_id(1), attr_id("todos", "title"), "row 1, edited", 30],
                    ["t-new", attr_id("todos", "id"), "t-new", 31],
                    ["t-new", attr_id("todos", "title"), "new", 31]
                ],
                "removed": [],
                "removed-entities": [row_id(2)]
            }
        }]
    })));
    wait_for(&mut todos, "the delta arrived", |rows| {
        title(rows, &row_id(1)) == "row 1, edited" && !rows.contains_key(&row_id(2)) && rows.contains_key("t-new")
    })
    .await;
    let cost = written_since(&durable, &before).await;
    assert_eq!((cost.entity_upserts, cost.entity_deletes), (2, 1));
    reactor.stop().await;

    // What the disk holds is the patched result: the next launch, with no
    // server, shows it.
    mock.stop_listening().await;
    let (reactor, _durable) = open(&path, &mock).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    wait_for(&mut todos, "the patched rows are shown from disk", |rows| {
        rows.len() == ROWS && title(rows, &row_id(1)) == "row 1, edited" && rows.contains_key("t-new")
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_answer_after_a_launch_writes_only_what_changed_while_away() {
    let path = temp_store("relaunch");
    let mock = Mock::start(Opts::default()).await;
    seed(&mock);
    {
        let (reactor, _durable) = open(&path, &mock).await;
        let mut todos = reactor.subscribe(todos_query()).await;
        wait_for(&mut todos, "every row arrived", |rows| rows.len() == ROWS).await;
        reactor.stop().await;
    }

    // While the client is away one row changes.
    mock.put("todos", &row_id(5), json!({"title": "changed while away", "n": 5}));

    // The next launch reads the 300 rows from disk before it asks the
    // server, so the server's whole answer is compared with them: 299 rows
    // are found as held and one is written.
    let (reactor, durable) = open(&path, &mock).await;
    let mut todos = reactor.subscribe(todos_query()).await;
    assert_eq!(
        titles(&todos.borrow()).len(),
        ROWS,
        "the rows the disk holds are shown as soon as the query is subscribed"
    );
    wait_for(&mut todos, "the server's answer arrived", |rows| {
        title(rows, &row_id(5)) == "changed while away"
    })
    .await;
    let cost = written_since(&durable, &PersistMetrics::default()).await;
    assert_eq!(
        (cost.entity_upserts, cost.entity_deletes),
        (1, 0),
        "a launch must not write back the rows it has just read"
    );
    reactor.stop().await;
}

/// The store's file, its log and its shared-memory file, copied aside while
/// the client that wrote them still holds them open: what a process that is
/// killed leaves behind.
fn copy_as_a_killed_process_leaves_it(path: &PathBuf, name: &str) -> PathBuf {
    let copy = temp_store(name);
    for suffix in ["", "-wal", "-shm"] {
        let from = PathBuf::from(format!("{}{suffix}", path.display()));
        if from.exists() {
            std::fs::copy(&from, format!("{}{suffix}", copy.display())).expect("copy the store");
        }
    }
    copy
}

/// The store's database and its log, byte for byte.
fn on_disk(path: &PathBuf) -> (Vec<u8>, Vec<u8>) {
    let log = PathBuf::from(format!("{}-wal", path.display()));
    (
        std::fs::read(path).expect("the database"),
        std::fs::read(log).unwrap_or_default(),
    )
}

/// What the store has written since it was opened, once every job sent to
/// it has run. The wait is a read, which goes through the store's queue in
/// its turn and commits nothing itself.
async fn written_so_far(durable: &Durable) -> PersistMetrics {
    durable.read(|_| Ok(())).await.expect("the store answers");
    durable.metrics()
}

/// A launch over rows the disk already holds reads them and writes nothing:
/// not to say whose store it is (it says so already), not to note that the
/// rows were used, not the catalog it has just read back, and not the
/// server's answer when that restates what the disk holds. No commit, and
/// neither the database nor its log changes by a byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_launch_over_rows_already_on_disk_writes_nothing() {
    const MANY: usize = 1_000;
    let path = temp_store("cold-launch");
    let mock = Mock::start(Opts::default()).await;
    for n in 0..MANY {
        mock.put("todos", &row_id(n), json!({"title": format!("row {n}, with a title of some length"), "n": n}));
    }
    // The first session: every row arrives and is on disk. It is never
    // closed, as a process that is killed never closes its store.
    let (first_reactor, first_durable) = open(&path, &mock).await;
    let mut todos = first_reactor.subscribe(todos_query()).await;
    wait_for(&mut todos, "every row arrived", |rows| rows.len() == MANY).await;
    first_durable.flush().await.expect("flush");
    assert_eq!(first_durable.metrics().entity_upserts, MANY as u64);

    // A launch the server answers, restating the rows the disk holds.
    {
        let copy = copy_as_a_killed_process_leaves_it(&path, "cold-launch-online");
        let before = on_disk(&copy);
        let (reactor, durable) = open(&copy, &mock).await;
        let mut todos = reactor.subscribe(todos_query()).await;
        assert_eq!(titles(&todos.borrow()).len(), MANY, "the rows the disk holds are shown at once");
        wait_for_refresh(&reactor, 0).await;
        // Counted as it comes, and shown once it is applied.
        let answered = todos.wait_for(|shown| shown.query_data().is_some_and(|data| data.from_server()));
        tokio::time::timeout(Duration::from_secs(10), answered)
            .await
            .expect("the server's answer is shown within 10 s")
            .expect("the query is still there");

        let wrote = written_so_far(&durable).await;
        assert_eq!(wrote.commits, 0, "a launch over a store that is already this client's commits nothing");
        assert_eq!(
            wrote,
            PersistMetrics::default(),
            "the server restated what the disk holds: there is nothing to write"
        );
        let after = on_disk(&copy);
        assert_eq!(after.1.len(), before.1.len(), "the log did not grow");
        assert!(after == before, "neither the database nor its log changed by a byte");
        reactor.stop().await;
    }

    // A launch with no server to answer: the same store, the same address,
    // and nothing listening there.
    mock.stop_listening().await;
    {
        let copy = copy_as_a_killed_process_leaves_it(&path, "cold-launch-offline");
        let before = on_disk(&copy);
        let (reactor, durable) = open(&copy, &mock).await;
        let todos = reactor.subscribe(todos_query()).await;
        assert_eq!(titles(&todos.borrow()).len(), MANY, "the rows the disk holds are shown at once");

        let wrote = written_so_far(&durable).await;
        assert_eq!(wrote.commits, 0, "a launch over a store that is already this client's commits nothing");
        assert_eq!(wrote, PersistMetrics::default());
        let after = on_disk(&copy);
        assert_eq!(after.1.len(), before.1.len(), "the log did not grow");
        assert!(after == before, "neither the database nor its log changed by a byte");
        reactor.stop().await;
    }
    first_reactor.stop().await;
}
