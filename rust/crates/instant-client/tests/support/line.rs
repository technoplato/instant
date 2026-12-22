//! A client that keeps its writes in a store, against the fake server: what
//! the tests of the line of waiting writes share.

use crate::support::*;
use instant_client::durable::{Durable, DurableOptions};
use instant_client::{ClientOptions, ConnectionConfig, ConnectionStatus, QueryState, Reactor};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::watch;

/// How long a test waits for what must come.
pub(crate) const SOON: Duration = Duration::from_secs(5);

/// A store of this test's own, in a new folder.
pub(crate) fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-line-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

/// Copy a store as it is on disk now: what a process that ends at this
/// moment leaves the next.
pub(crate) fn copy_store(from: &Path, to: &Path) {
    for end in ["", "-wal"] {
        let file = |path: &Path| PathBuf::from(format!("{}{end}", path.display()));
        std::fs::copy(file(from), file(to)).expect("copy the store as it is");
    }
}

pub(crate) fn url_of(addr: SocketAddr) -> String {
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

/// A client of the store at `path`, not started yet.
pub(crate) async fn opened(path: &Path, url: &str) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.expect("open the client");
    (reactor, durable)
}

pub(crate) async fn started(path: &Path, url: &str) -> (Reactor, Durable) {
    let (reactor, durable) = opened(path, url).await;
    reactor.start().await.expect("start");
    (reactor, durable)
}

/// A client with no server to reach.
pub(crate) async fn offline(path: &Path) -> (Reactor, Durable) {
    started(path, &url_of(Mock::free_addr().await)).await
}

/// Wait until a session is open.
pub(crate) async fn connected(reactor: &Reactor) {
    let mut status = reactor.subscribe_connection_status();
    tokio::time::timeout(SOON, status.wait_for(|now| *now == ConnectionStatus::Authenticated))
        .await
        .expect("connected in time")
        .expect("the client lives");
}

/// A new store that a client of the fake server has had, so it holds the
/// catalog: a client that opens it with no server knows what a todo is.
pub(crate) async fn used_store(name: &str) -> PathBuf {
    let path = temp_store(name);
    let mock = Mock::start(Opts::default()).await;
    let (reactor, durable) = started(&path, &mock.url()).await;
    connected(&reactor).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    path
}

/// The steps of a write of a todo's title.
pub(crate) fn titled(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

/// Hold a write of a todo's title, and return its id.
pub(crate) async fn write(reactor: &Reactor, id: &str, title: &str) -> String {
    reactor.enqueue_write(titled(id, title)).await.expect("held").event_id().to_string()
}

pub(crate) fn texts(ids: &[&String]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// The ids of the writes a server was sent, in the order they came.
pub(crate) fn sent(mock: &Mock) -> Vec<String> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| frame["client-event-id"].as_str().unwrap_or_default().to_string())
        .collect()
}

/// The ids of the writes waiting, in the order of the line.
pub(crate) async fn waiting(reactor: &Reactor) -> Vec<String> {
    reactor.waiting(&[]).await.into_iter().map(|write| write.event_id).collect()
}

/// A query of every todo, and what it shows.
pub(crate) async fn todos(reactor: &Reactor) -> watch::Receiver<QueryState> {
    reactor.subscribe(json!({"todos": {}})).await
}

fn titles(state: &QueryState) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = state
        .data()
        .and_then(|data| data.get("todos"))
        .and_then(Value::as_array)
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

/// Wait until the screen shows these todos, by id and title.
pub(crate) async fn shows(rows: &mut watch::Receiver<QueryState>, expected: &[(&str, &str)]) {
    let expected: Vec<(String, String)> =
        expected.iter().map(|(id, title)| (id.to_string(), title.to_string())).collect();
    if tokio::time::timeout(SOON, rows.wait_for(|state| titles(state) == expected)).await.is_err() {
        panic!("the screen shows {:?}, not {expected:?}", titles(&rows.borrow()));
    }
}
