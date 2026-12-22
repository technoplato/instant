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

/// A folder of this test's own, made new.
fn new_folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-line-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A store and the server it is kept for. A store is bound to one server, so
/// whatever opens it next, and whatever answers it, has the same address.
pub(crate) struct Home {
    pub(crate) path: PathBuf,
    addr: SocketAddr,
}

impl Home {
    /// A new store, and an address nobody answers at.
    pub(crate) async fn new(name: &str) -> Home {
        Home { path: new_folder(name).join("store.sqlite"), addr: Mock::free_addr().await }
    }

    /// A store at `path`, whether there is one yet or not.
    pub(crate) async fn at(path: &Path) -> Home {
        Home { path: path.to_path_buf(), addr: Mock::free_addr().await }
    }

    /// A store that a client of the server has had, so it holds the catalog:
    /// a client that opens it with no server knows what a todo is.
    pub(crate) async fn used(name: &str) -> Home {
        let home = Home::new(name).await;
        let mock = home.serve(Opts::default()).await;
        let (reactor, durable) = home.started().await;
        connected(&reactor).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
        mock.stop_listening().await;
        home
    }

    /// The store as it is on disk now, in a folder of its own: what a process
    /// that ends at this moment leaves the next.
    pub(crate) fn as_it_is(&self, name: &str) -> Home {
        let path = new_folder(name).join("store.sqlite");
        for end in ["", "-wal"] {
            let file = |path: &Path| PathBuf::from(format!("{}{end}", path.display()));
            std::fs::copy(file(&self.path), file(&path)).expect("copy the store as it is");
        }
        Home { path, addr: self.addr }
    }

    fn config(&self) -> ConnectionConfig {
        ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{}/runtime/session", self.addr))
    }

    /// The server's address, as a store names it.
    pub(crate) fn origin(&self) -> String {
        self.config().api_uri()
    }

    /// Wait until nothing in this process has the store open: the last to
    /// close it puts the log into the file.
    pub(crate) async fn closed(&self) {
        let log = PathBuf::from(format!("{}-wal", self.path.display()));
        eventually("the store is closed", async || !log.exists()).await;
    }

    /// The server comes.
    pub(crate) async fn serve(&self, opts: Opts) -> Mock {
        Mock::start_at(self.addr, opts).await
    }

    /// A client of the store, not started yet.
    pub(crate) async fn opened(&self) -> (Reactor, Durable) {
        // Quick reconnects, and a frame for each write, so that what is on
        // the wire is one write by its own id. A query no server has
        // answered shows what the device holds, as an app opens it.
        let mut options = ClientOptions::default()
            .with_local_answers(true)
            .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
            .with_retry(Duration::from_millis(10), Duration::from_millis(40));
        options.max_batch_writes = 1;
        let durable = Durable::open(&self.path, DurableOptions::default()).expect("open the store");
        let reactor = Reactor::open(self.config(), options, durable.clone()).await.expect("open the client");
        (reactor, durable)
    }

    pub(crate) async fn started(&self) -> (Reactor, Durable) {
        let (reactor, durable) = self.opened().await;
        reactor.start().await.expect("start");
        (reactor, durable)
    }
}

/// Wait until `check` is true.
pub(crate) async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + SOON;
    while !check().await {
        assert!(tokio::time::Instant::now() < deadline, "never true within {SOON:?}: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Wait until a session is open.
pub(crate) async fn connected(reactor: &Reactor) {
    let mut status = reactor.subscribe_connection_status();
    tokio::time::timeout(SOON, status.wait_for(|now| *now == ConnectionStatus::Authenticated))
        .await
        .expect("connected in time")
        .expect("the client lives");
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
