//! Two things an app meets in the field, each run for real:
//!
//! - **A process killed with writes on disk.** A child process makes writes
//!   with no server, and is ended with SIGKILL: no destructor runs, no file
//!   is closed, SQLite's log is left as it was. The next process sends each
//!   write once, under the id it was made with.
//! - **A store full of refusals.** A thousand writes of 4 KB each are
//!   refused by the server. Coming back to that store (opening it, counting
//!   the refusals, reading a page of them) is timed three times and must
//!   take under 50 ms at its fastest, and a write made after them goes
//!   straight out.
//!
//! Both run a real client against the in-process fake server over a
//! loopback socket, with the client's store in a SQLite file.

mod support;

use instant_client::durable::{Durable, DurableOptions, PageLimit, RefusalKind};
use instant_client::persist::WriteState;
use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use support::*;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn url_of(addr: SocketAddr) -> String {
    format!("ws://{addr}/runtime/session")
}

fn quick() -> ClientOptions {
    ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60))
}

/// SQLite's log beside the store's file. It is there while a connection is
/// open, and after one that ended without closing.
fn log_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", path.display()))
}

fn row(n: usize) -> String {
    format!("t{n:04}")
}

fn todo(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

/// The writes on disk that no server has taken yet. One that was taken stays
/// beside them until every query has come to it.
async fn outbox_ids(durable: &Durable) -> Vec<String> {
    durable
        .run(|tx| tx.load_outbox())
        .await
        .expect("read the outbox")
        .into_iter()
        .filter(|row| row.state == WriteState::Pending)
        .map(|row| row.event_id)
        .collect()
}

/// Each transact frame the server received: its connection, its id, and the
/// rows its steps write, in order.
fn frames(mock: &Mock) -> Vec<(usize, String, Vec<String>)> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(conn, frame)| {
            let mut rows: Vec<String> = Vec::new();
            for step in frame["tx-steps"].as_array().into_iter().flatten() {
                let row = step[1].as_str().unwrap_or_default().to_string();
                if rows.last() != Some(&row) {
                    rows.push(row);
                }
            }
            (conn, frame["client-event-id"].as_str().unwrap_or_default().to_string(), rows)
        })
        .collect()
}

async fn eventually(within: Duration, what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never true within {within:?}: {what}");
}

// ---------------------------------------------------------------------------
// A process that is killed
// ---------------------------------------------------------------------------

const CHILD_STORE: &str = "INSTANT_TEST_KILLED_PROCESS_STORE";
const CHILD_URL: &str = "INSTANT_TEST_KILLED_PROCESS_URL";
const CHILD_WRITES: &str = "INSTANT_TEST_KILLED_PROCESS_WRITES";

/// The process that is killed. The test below runs this test binary again
/// with the three variables set and this test alone selected; run with the
/// rest of the suite, without them, it does nothing.
///
/// It makes its writes with no server, says each one's id once the write is
/// on disk, says `READY`, and then waits to be killed.
#[test]
fn the_process_that_is_killed() {
    let (Ok(store), Ok(url), Ok(writes)) = (
        std::env::var(CHILD_STORE),
        std::env::var(CHILD_URL),
        std::env::var(CHILD_WRITES),
    ) else {
        return;
    };
    let writes: usize = writes.parse().expect("a number of writes");
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let durable = Durable::open(&store, DurableOptions::default()).expect("open the store");
        let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&url);
        let reactor = Reactor::open(cfg, quick(), durable).await.expect("open the client");
        reactor.start().await.expect("start");
        let mut out = std::io::stdout();
        for n in 0..writes {
            // Returns once the write is on disk.
            let held = reactor.enqueue_write(todo(&row(n), "made before the kill")).await.expect("held");
            writeln!(out, "HELD {}", held.event_id()).unwrap();
        }
        writeln!(out, "READY").unwrap();
        out.flush().unwrap();
        std::future::pending::<()>().await;
    });
}

/// Run the process above, wait until its writes are on disk, and kill it.
/// Returns the ids it said it holds, in the order it made them.
async fn make_writes_and_be_killed(path: &Path, url: &str, writes: usize) -> Vec<String> {
    let mut child = Command::new(std::env::current_exe().expect("this test binary"))
        .args(["the_process_that_is_killed", "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_STORE, path)
        .env(CHILD_URL, url)
        .env(CHILD_WRITES, writes.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("run the process to be killed");
    let stdout = child.stdout.take().expect("its output");
    let reading = tokio::task::spawn_blocking(move || {
        let mut held = Vec::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.expect("a line of its output");
            // The test harness writes the test's name on the line the
            // first id lands on, so the id is what follows the word.
            if let Some((_, id)) = line.rsplit_once("HELD ") {
                held.push(id.to_string());
            } else if line.ends_with("READY") {
                break;
            }
        }
        held
    });
    let held = tokio::time::timeout(Duration::from_secs(60), reading).await;
    // SIGKILL. Nothing in the process gets to run again.
    child.kill().expect("kill it");
    let status = child.wait().expect("it ended");
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9),
        "the process ended by SIGKILL, not by itself: {status:?}"
    );
    held.expect("the process made its writes in time").expect("its output was read")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_made_by_a_process_that_is_killed_are_sent_once_each_by_the_next() {
    // One write, which goes out under its own id; and enough to share frames.
    for writes in [1usize, 25] {
        let addr = Mock::free_addr().await;
        let path = temp_store(&format!("killed-with-{writes}"));
        let held = make_writes_and_be_killed(&path, &url_of(addr), writes).await;
        assert_eq!(held.len(), writes, "the process said which writes it holds");
        // What a kill leaves: the log beside the file, never checkpointed.
        assert!(log_of(&path).exists(), "the killed process closed nothing");

        // The next process, over the same file. Every write the killed one
        // was told is held is there, under the same id, in the same order.
        let durable = Durable::open(&path, DurableOptions::default()).expect("open the store after the kill");
        assert_eq!(outbox_ids(&durable).await, held);
        let integrity: String = durable
            .run(|tx| Ok(tx.settings()?.journal_mode))
            .await
            .expect("the store reads after the kill");
        assert_eq!(integrity, "wal");

        // And now there is a server.
        let mock = Mock::start_at(addr, Opts::default()).await;
        let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&url_of(addr));
        let reactor = Reactor::open(cfg, quick(), durable.clone()).await.expect("open the client");
        assert_eq!(reactor.liveness().await.pending_writes, writes);
        reactor.start().await.expect("start");
        eventually(Duration::from_secs(10), "none waits any more", async || {
            outbox_ids(&durable).await.is_empty()
        })
        .await;

        // The server got each write once, in the order they were made.
        let sent = frames(&mock);
        let rows: Vec<String> = sent.iter().flat_map(|(_, _, rows)| rows.clone()).collect();
        assert_eq!(rows, (0..writes).map(row).collect::<Vec<_>>());
        if writes == 1 {
            // A write sent alone carries the id it was made with, in the
            // process that made it and in this one.
            assert_eq!(sent[0].1, held[0]);
        }
        // Nothing is sent a second time.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(frames(&mock).len(), sent.len());
        println!(
            "MEASURED after SIGKILL: {writes} writes read back under their ids and sent in {} frame(s), each once",
            sent.len()
        );
        reactor.stop().await;
    }
}

// ---------------------------------------------------------------------------
// A thousand refusals
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thousand_refusals_are_cheap_to_come_back_to_and_hold_no_write_up() {
    const REFUSED: usize = 1000;
    let body = "x".repeat(4096);
    let mock = Mock::start(Opts {
        refuse_writes_touching: Some("bad".into()),
        ..Opts::default()
    })
    .await;
    let path = temp_store("thousand-refusals");
    let cfg = || ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());

    // The storm: a thousand writes of 4 KB, each refused by the server.
    {
        let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
        let reactor = Reactor::open(cfg(), quick(), durable.clone()).await.expect("open the client");
        reactor.start().await.expect("start");
        reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
        let started = Instant::now();
        for n in 0..REFUSED {
            reactor
                .enqueue_write(json!([["add-triple", format!("bad{n:04}"), attr_id("todos", "title"), body]]))
                .await
                .expect("held");
        }
        eventually(Duration::from_secs(120), "every write is refused", async || {
            reactor.refused_counts().await.unwrap().total == REFUSED as u64
                && outbox_ids(&durable).await.is_empty()
        })
        .await;
        let storm = started.elapsed();

        // Each refused write was refused in a frame of its own, once. The
        // frames that held several were refused whole and cost nothing but
        // themselves: there are at most two of them.
        let sent = frames(&mock);
        let alone = sent.iter().filter(|(_, _, rows)| rows.len() == 1).count();
        assert_eq!(alone, REFUSED, "one frame for each refused write");
        assert!(sent.len() <= REFUSED + 2, "{} frames for {REFUSED} refused writes", sent.len());
        println!(
            "MEASURED storm: {REFUSED} refused writes of 4 KB in {} frames, {:.0} ms from the first write to the last refusal",
            sent.len(),
            storm.as_secs_f64() * 1e3
        );
        reactor.stop().await;
    }
    // The store is closed: its thread has ended and SQLite has folded the
    // log into the file.
    eventually(Duration::from_secs(10), "the store's file is closed", async || !log_of(&path).exists()).await;
    let on_disk = std::fs::metadata(&path).expect("the store's file").len();

    // Coming back to it, three times over: a new connection to the file and
    // a new client each time, with nothing kept in memory from the last.
    // (The operating system's own cache of the file is warm.)
    let mut cold_opens = Vec::new();
    for _ in 0..3 {
        let opened = Instant::now();
        let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
        let reactor = Reactor::open(cfg(), quick(), durable.clone()).await.expect("open the client");
        let counts = reactor.refused_counts().await.expect("count");
        let page = reactor
            .refused_page(None, PageLimit::new(20).unwrap())
            .await
            .expect("a page");
        let cold = opened.elapsed();

        assert_eq!((counts.total, counts.superseded), (REFUSED as u64, 0));
        assert_eq!(page.len(), 20);
        assert!(page.iter().all(|r| r.kind == RefusalKind::PermissionDenied && r.byte_count > 4096));
        assert_eq!(reactor.liveness().await.pending_writes, 0, "no refused write is in the line");
        cold_opens.push(cold.as_secs_f64() * 1e3);
        reactor.stop().await;
        drop((reactor, durable));
        eventually(Duration::from_secs(10), "the store's file is closed", async || !log_of(&path).exists()).await;
    }
    println!(
        "MEASURED cold open over {REFUSED} refusals ({:.1} MB on disk): open the store and the client, count the refusals, read a page of 20: {:.2} ms, {:.2} ms, {:.2} ms",
        on_disk as f64 / (1 << 20) as f64,
        cold_opens[0],
        cold_opens[1],
        cold_opens[2]
    );
    // The limit is held to the fastest of the three: that is what the work
    // costs. On a machine busy with other work, a slower one also counts the
    // wait for a processor, which is not the store's.
    let fastest = cold_opens.iter().copied().fold(f64::INFINITY, f64::min);
    assert!(
        fastest < 50.0,
        "coming back to {REFUSED} refusals took {cold_opens:?} ms; the limit is 50"
    );

    // A write made now goes straight out: no refused write is ahead of it,
    // and none is sent again.
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let reactor = Reactor::open(cfg(), quick(), durable.clone()).await.expect("open the client");
    let before = frames(&mock).len();
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    let made = Instant::now();
    let valid = reactor.enqueue_write(todo("good", "the one after the storm")).await.expect("held");
    let valid_id = valid.event_id().to_string();
    let tx_id = tokio::time::timeout(Duration::from_secs(10), valid.confirmed())
        .await
        .expect("answered in time")
        .expect("accepted");
    let landed = made.elapsed();
    assert!(tx_id.is_some());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let after: Vec<(usize, String, Vec<String>)> = frames(&mock).into_iter().skip(before).collect();
    assert_eq!(
        after.iter().map(|(_, id, rows)| (id.as_str(), rows.clone())).collect::<Vec<_>>(),
        vec![(valid_id.as_str(), vec!["good".to_string()])],
        "the only write sent after the storm is the new one"
    );
    assert_eq!(reactor.refused_counts().await.unwrap().total, REFUSED as u64);
    println!(
        "MEASURED the write after the storm: made, on disk, sent and accepted in {:.2} ms, with {REFUSED} refusals held",
        landed.as_secs_f64() * 1e3
    );
    reactor.stop().await;
}
