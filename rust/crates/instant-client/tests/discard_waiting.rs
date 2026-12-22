//! A host takes back writes it made by mistake, while they wait.
//!
//! ```text
//!   never given to a server ─▶ gone: off the disk, off the screen, never sent
//!   given to one, unanswered ─▶ kept: the server may hold it already
//! ```
//!
//! Whether a write was ever given to a server is kept on disk before the
//! first frame that carries it goes out, so a process that ends with the
//! frame on the wire leaves the next one knowing.

mod support;

use instant_client::durable::{Durable, DurableOptions, PageLimit};
use instant_client::reactor::Waiting;
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::*;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-discard-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn url_of(addr: SocketAddr) -> String {
    format!("ws://{addr}/runtime/session")
}

/// Quick reconnects, and a frame for each write, so that what is on the wire
/// is one write by its own id.
fn quick() -> ClientOptions {
    let mut options = ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_write_retry(3, Duration::from_millis(10));
    options.max_batch_writes = 1;
    options
}

async fn open(path: &Path, url: &str) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

fn titled(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

/// Hold a write of a todo's title, and return its id.
async fn write(reactor: &Reactor, id: &str, title: &str) -> String {
    reactor.enqueue_write(titled(id, title)).await.expect("held").event_id().to_string()
}

fn texts(ids: &[&String]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

fn page(rows: u16) -> PageLimit {
    PageLimit::new(rows).expect("a page")
}

async fn waiting(reactor: &Reactor) -> Vec<String> {
    reactor
        .waiting_page(None, page(100), &[])
        .await
        .expect("list the waiting writes")
        .into_iter()
        .map(|write| write.event_id)
        .collect()
}

fn sent(mock: &Mock) -> Vec<String> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| frame["client-event-id"].as_str().unwrap_or_default().to_string())
        .collect()
}

fn titles(state: &QueryState) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = state
        .data()
        .and_then(|data| data.get("todos"))
        .and_then(|todos| todos.as_array())
        .into_iter()
        .flatten()
        .map(|row| {
            let text = |field: &str| row[field].as_str().unwrap_or_default().to_string();
            (text("id"), text("title"))
        })
        .collect();
    rows.sort();
    rows
}

async fn shows(rows: &mut tokio::sync::watch::Receiver<QueryState>, expected: &[(&str, &str)]) {
    let expected: Vec<(String, String)> =
        expected.iter().map(|(id, title)| (id.to_string(), title.to_string())).collect();
    if tokio::time::timeout(Duration::from_secs(5), rows.wait_for(|state| titles(state) == expected)).await.is_err() {
        panic!("the screen shows {:?}, not {expected:?}", titles(&rows.borrow()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_no_server_was_given_are_taken_back_whole_and_the_others_stand() {
    let path = temp_store("never-given");
    // A store is kept for one server: whatever opens it has the same address.
    let addr = Mock::free_addr().await;
    let everything = json!({"todos": {}});
    // A first process shows a row of the server's, and keeps it.
    {
        let mock = Mock::start_at(addr, Opts::default()).await;
        mock.put("todos", "t1", json!({"id": "t1", "title": "the server's"}));
        let (reactor, durable) = open(&path, &mock.url()).await;
        let mut rows = reactor.subscribe(everything.clone()).await;
        shows(&mut rows, &[("t1", "the server's")]).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
        mock.stop_listening().await;
    }

    // The next has no server, and writes over that row and beside it.
    let (reactor, durable) = open(&path, &url_of(addr)).await;
    let mut rows = reactor.subscribe(everything.clone()).await;
    let mistake = write(&reactor, "t1", "a mistake").await;
    let other = write(&reactor, "t2", "meant").await;
    let later = write(&reactor, "t1", "a later mistake").await;
    shows(&mut rows, &[("t1", "a later mistake"), ("t2", "meant")]).await;

    // Those that name the row, by what a discard would do with each.
    let of_the_row: Vec<Waiting> =
        reactor.waiting_page(None, page(100), &["t1".to_string()]).await.expect("list");
    let listed: Vec<(&String, bool)> = of_the_row.iter().map(|write| (&write.event_id, write.offered)).collect();
    assert_eq!(listed, [(&mistake, false), (&later, false)]);

    let taken = reactor.discard_waiting(&texts(&[&mistake, &later])).await.expect("discard");
    assert_eq!(taken.discarded, texts(&[&mistake, &later]));
    assert!(taken.kept.is_empty());
    shows(&mut rows, &[("t1", "the server's"), ("t2", "meant")]).await;
    assert_eq!(waiting(&reactor).await, texts(&[&other]));
    assert_eq!(reactor.liveness().await.pending_writes, 1);

    // Again: there is nothing to take back, and nothing is written.
    let before = durable.metrics();
    let again = reactor.discard_waiting(&texts(&[&mistake, &later])).await.expect("discard again");
    assert_eq!((again.discarded, again.kept), (vec![], vec![]));
    assert_eq!(durable.metrics().since(&before).commits, 0);

    // A server comes: it is given the write that was meant, and no other.
    let mock = Mock::start_at(addr, Opts::default()).await;
    wait_until(5_000, || sent(&mock) == [other.clone()]).await.expect("the other write is sent");
    reactor.stop().await;
    assert_eq!(sent(&mock), [other]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_the_wire_is_kept_and_one_behind_it_is_not() {
    let path = temp_store("on-the-wire");
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let on_the_wire = write(&reactor, "t1", "sent").await;
    wait_until(5_000, || !sent(&mock).is_empty()).await.expect("the write is sent");
    let behind = write(&reactor, "t1", "behind it").await;

    let taken = reactor.discard_waiting(&texts(&[&on_the_wire, &behind])).await.expect("discard");
    assert_eq!(taken.kept, texts(&[&on_the_wire]));
    assert_eq!(taken.discarded, texts(&[&behind]));

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    let mut unanswered = reactor.subscribe_unanswered_writes().await;
    tokio::time::timeout(Duration::from_secs(5), unanswered.wait_for(|left| *left == 0))
        .await
        .expect("answered in time")
        .expect("the client lives");
    assert_eq!(sent(&mock), texts(&[&on_the_wire]), "what was taken back is never sent");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_a_server_was_given_is_known_as_given_by_the_next_process() {
    let addr = Mock::free_addr().await;
    let path = temp_store("given-then-ended");
    // Made with no server: nobody was given it.
    let (reactor, _durable) = open(&path, &url_of(addr)).await;
    let given = write(&reactor, "t1", "given").await;
    let listed = reactor.waiting_page(None, page(10), &[]).await.expect("list");
    assert!(!listed[0].offered);

    // A server is given it and does not answer. The process ends at that
    // moment: what the next one finds is the store as it is now.
    let mock = Mock::start_at(addr, Opts { hold_transacts: true, ..Opts::default() }).await;
    wait_until(5_000, || sent(&mock) == [given.clone()]).await.expect("the write is sent");
    let next = temp_store("given-then-ended-next");
    for end in ["", "-wal"] {
        let file = |path: &Path| PathBuf::from(format!("{}{end}", path.display()));
        std::fs::copy(file(&path), file(&next)).expect("copy the store as it is");
    }
    reactor.stop().await;
    mock.stop_listening().await;

    let (reactor, _durable) = open(&next, &url_of(addr)).await;
    let never_given = write(&reactor, "t1", "never given").await;
    let listed = reactor.waiting_page(None, page(10), &[]).await.expect("list");
    let listed: Vec<(&String, bool)> = listed.iter().map(|write| (&write.event_id, write.offered)).collect();
    assert_eq!(listed, [(&given, true), (&never_given, false)]);
    let taken = reactor.discard_waiting(&texts(&[&given, &never_given])).await.expect("discard");
    assert_eq!((taken.kept, taken.discarded), (texts(&[&given]), texts(&[&never_given])));
    assert_eq!(waiting(&reactor).await, texts(&[&given]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_waiting_write_is_listed_a_page_at_a_time() {
    let path = temp_store("pages");
    let (reactor, _durable) = open(&path, &url_of(Mock::free_addr().await)).await;
    let mut made = Vec::new();
    for n in 0..25 {
        made.push(write(&reactor, &format!("t{}", n % 5), &format!("write {n}")).await);
    }
    let mut listed: Vec<Waiting> = Vec::new();
    loop {
        let next = reactor
            .waiting_page(listed.last().map(|write| write.place), page(10), &[])
            .await
            .expect("the next page");
        if next.is_empty() {
            break;
        }
        assert!(next.len() <= 10);
        listed.extend(next);
    }
    let ids: Vec<&String> = listed.iter().map(|write| &write.event_id).collect();
    assert_eq!(ids, made.iter().collect::<Vec<_>>());
    assert!(listed.iter().all(|write| write.created_at_ms > 1_600_000_000_000));

    let of_two = reactor
        .waiting_page(None, page(100), &["t1".to_string(), "t3".to_string()])
        .await
        .expect("the writes of two entities");
    let expected: Vec<&String> = (0..25).filter(|n| n % 5 == 1 || n % 5 == 3).map(|n| &made[n]).collect();
    assert_eq!(of_two.iter().map(|write| &write.event_id).collect::<Vec<_>>(), expected);
    reactor.stop().await;
}
