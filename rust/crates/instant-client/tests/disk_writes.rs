//! What filling a store writes to the disk, held to a number.
//!
//! A row is a few hundred bytes; SQLite writes pages of 8,192, each once to
//! the log and once more when the log is copied into the file. So a store
//! cannot be filled for less than about twice its finished size, and is
//! filled for many times that when rows land all over their tables: a row at
//! a key of its own rewrites a whole page for its few bytes, turn after turn.
//!
//! ```text
//!   an empty store filled ──┬─ by the server's answers      ┐
//!                           ├─ by an older store's rows     ├─ bytes written
//!                           └─ by an older store's writes   ┘  ≤ 3 x the file
//!   a full store opened again ───────────────────────────────  next to nothing
//! ```
//!
//! The bytes are counted in SQLite's own file layer
//! (`support/disk_writes.rs`), so nothing written is missed: the log, the
//! file, and any temporary file.
//!
//! The last test is run by hand on a copy of a real store, at its real size:
//!
//! ```sh
//! INSTANT_OLDER_STORE=<swift.sqlite> INSTANT_OLDER_STORE_INDEXES=<ns/label a line> \
//!   cargo test --release -p instant-client --test disk_writes -- --ignored --nocapture
//! ```

mod support;

use instant_client::durable::{Durability, Durable, DurableOptions};
use instant_client::persist::device::Scope;
use instant_client::persist::page::{Order, Page};
use instant_client::persist::{migrate_from_swift_sqlite, SwiftMigration};
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use support::*;

#[path = "support/disk_writes.rs"]
mod disk;
#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use disk::DiskWrites;
use swift_store::{body, failure, insert, text, SWIFT_SCHEMA};

/// How many times its finished size a store may write while it is filled:
/// twice is SQLite's own floor (the log, then the file), and the rest is for
/// pages that are written again because rows go on arriving.
const TIMES: f64 = 3.0;

/// What an open that changes nothing may write.
const NEXT_TO_NOTHING: u64 = 64 * 1024;

/// Facts a turn, as an app's host asks for them.
const A_TURN: usize = 4_096;

// ---------------------------------------------------------------------------
// Measuring
// ---------------------------------------------------------------------------

/// What filling a store cost, and what it left.
struct Filled {
    written: DiskWrites,
    /// The finished file, its log copied in and gone.
    file: u64,
    /// Rows in every table the fill wrote.
    rows: u64,
}

impl Filled {
    fn times(&self) -> f64 {
        self.written.total() as f64 / self.file as f64
    }

    fn a_row(&self) -> u64 {
        self.written.total() / self.rows.max(1)
    }

    fn say(&self, what: &str, took: Duration) {
        const MB: f64 = 1e6;
        eprintln!(
            "{what}: {:.1} MB written for a file of {:.1} MB, {:.1} times it, {} bytes a row over {} rows \
             (log {:.1} MB, file {:.1} MB, other {:.1} MB, {} syncs, {:.1} s)",
            self.written.total() as f64 / MB,
            self.file as f64 / MB,
            self.times(),
            self.a_row(),
            self.rows,
            self.written.log as f64 / MB,
            self.written.store as f64 / MB,
            self.written.other as f64 / MB,
            self.written.syncs,
            took.as_secs_f64(),
        );
    }
}

fn beside(path: &Path, end: &str) -> PathBuf {
    PathBuf::from(format!("{}{end}", path.display()))
}

/// Wait until the store's thread has closed the file: its last connection
/// copies the log into it and removes the log.
fn closed(path: &Path) {
    let t0 = Instant::now();
    while beside(path, "-wal").exists() {
        assert!(t0.elapsed() < Duration::from_secs(60), "the store was not closed");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn filled(path: &Path, before: DiskWrites) -> Filled {
    closed(path);
    let written = disk::written().since(&before);
    let file = std::fs::metadata(path).expect("the finished file").len();
    let conn = Connection::open(path).expect("read the finished file");
    let rows = [
        "device_entities",
        "device_scopes",
        "device_values",
        "device_index",
        "query_entities",
        "files",
        "refused",
        "refused_bodies",
        "refused_slots",
        "outbox",
        "outbox_slots",
        "migrated_writes",
    ]
    .iter()
    .map(|table| {
        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get::<_, i64>(0))
            .expect("count a table") as u64
    })
    .sum();
    Filled { written, file, rows }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-disk-writes-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// As an app opens its store.
async fn open(path: &Path, url: &str) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions { durability: Durability::Normal, ..DurableOptions::default() })
        .expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let options = ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60));
    let reactor = Reactor::open(cfg, options, durable.clone()).await.expect("open the client");
    (reactor, durable)
}

/// An address nothing listens on, for a client that is not started.
const NOWHERE: &str = "ws://127.0.0.1:9/runtime/session";

/// Read a page of `attr`'s namespace in its order, as a screen does: the
/// store makes an index of the attribute, and keeps it from then on.
async fn show(reactor: &Reactor, attr: &str) -> usize {
    let ns = attr.split_once('/').expect("namespace/label").0;
    let page = Page {
        order: Some(Order { attr: attr.to_string(), descending: true, one: true }),
        keep: Some(50),
        ..Page::default()
    };
    reactor.device_read(Scope::of(ns).paged(page)).await.expect("read a page").entities.len()
}

// ---------------------------------------------------------------------------
// Rows as an account holds them
// ---------------------------------------------------------------------------

/// Numbers in no order, the same ones each run (splitmix64).
struct Mixed(u64);

impl Mixed {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// An id as clients make them: random, so in no order.
    fn id(&mut self) -> String {
        let (a, b) = (self.next(), self.next());
        format!(
            "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
            a >> 32,
            (a >> 16) & 0xffff,
            a & 0xfff,
            (b >> 48) & 0xfff,
            b & 0xffff_ffff_ffff
        )
    }
}

/// A line of text in a list: what an account holds most of. Three of its
/// facts are ids (each finds it), and three are read in order by a screen.
struct Line {
    id: String,
    list: String,
    author: String,
    take: String,
    at: i64,
    n: u64,
    kind: &'static str,
    text: String,
}

const SCREENS: [&str; 4] = ["lines/at", "lines/n", "lines/kind", "lines/take"];

fn lines(count: usize) -> Vec<Line> {
    let mut mixed = Mixed(7);
    let lists: Vec<String> = (0..count / 400 + 1).map(|_| mixed.id()).collect();
    let authors: Vec<String> = (0..40).map(|_| mixed.id()).collect();
    (0..count)
        .map(|at| Line {
            id: mixed.id(),
            list: lists[at / 400].clone(),
            author: authors[mixed.next() as usize % authors.len()].clone(),
            take: mixed.id(),
            at: 1_700_000_000_000 + at as i64 * 1_500,
            n: mixed.next() % 100_000,
            kind: ["said", "seen", "heard", "copied"][mixed.next() as usize % 4],
            text: format!("{:016x} ", mixed.next()).repeat(24),
        })
        .collect()
}

/// A Swift client's store that holds `lines`, as the server gave them.
fn swift_store_of(dir: &Path, lines: &[Line]) -> PathBuf {
    let path = dir.join("swift.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch(SWIFT_SCHEMA).unwrap();
    for (name, kind) in [
        ("id", "string"),
        ("list", "ref"),
        ("author", "string"),
        ("take", "string"),
        ("at", "number"),
        ("n", "number"),
        ("kind", "string"),
        ("text", "string"),
    ] {
        writer
            .execute(
                "INSERT INTO instant_attributes VALUES (?1, ?2)",
                rusqlite::params![
                    format!("lines/{name}"),
                    json!({"cardinality": "one", "id": format!("lines/{name}"), "name": name,
                           "namespace": "lines", "valueType": kind})
                    .to_string()
                ],
            )
            .unwrap();
    }
    writer.execute_batch("BEGIN").unwrap();
    {
        let mut put = writer.prepare("INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', ?4)").unwrap();
        for line in lines {
            for (name, value) in [
                ("id", text(&line.id)),
                ("list", format!(r#"{{"ref":{{"_0":"{}"}}}}"#, line.list)),
                ("author", text(&line.author)),
                ("take", text(&line.take)),
                ("at", format!(r#"{{"number":{{"_0":{}}}}}"#, line.at)),
                ("n", format!(r#"{{"number":{{"_0":{}}}}}"#, line.n)),
                ("kind", text(line.kind)),
                ("text", text(&line.text)),
            ] {
                put.execute(rusqlite::params![line.id, format!("lines/{name}"), value, line.at]).unwrap();
            }
        }
    }
    writer.execute_batch("COMMIT").unwrap();
    path
}

/// Bring an older store across as an app does: the copy a launch makes, then
/// the rest behind the client, with `screens` read before any of it is in.
async fn moved(swift: &Path, rust: &Path, screens: &[String]) -> (SwiftMigration, u64) {
    let receipt = migrate_from_swift_sqlite(swift, rust).expect("bring the store across");
    let (reactor, durable) = open(rust, NOWHERE).await;
    for attr in screens {
        show(&reactor, attr).await;
    }
    let brought = reactor.bring_older_rows(A_TURN).await.expect("bring the rest");
    assert!(!reactor.older_rows_waiting().await.expect("ask"), "every row is in");
    durable.flush().await.expect("flush");
    (receipt, brought)
}

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bringing_an_older_stores_rows_writes_no_more_than_three_times_the_finished_file() {
    let _alone = disk::alone();
    let dir = temp_dir("older");
    let lines = lines(12_000);
    let swift = swift_store_of(&dir, &lines);
    let rust = dir.join("rust.sqlite");

    let (before, t0) = (disk::written(), Instant::now());
    let screens: Vec<String> = SCREENS.iter().map(|attr| attr.to_string()).collect();
    let (receipt, brought) = moved(&swift, &rust, &screens).await;
    let filled = filled(&rust, before);
    filled.say("an older store's rows", t0.elapsed());

    assert!(receipt.older_rows_waiting, "too many rows for a launch: they come behind it");
    assert_eq!(brought, lines.len() as u64);
    assert!(
        filled.times() <= TIMES,
        "{:.1} times the finished file was written, {} bytes for each row moved",
        filled.times(),
        filled.a_row()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filling_an_empty_store_from_the_servers_answers_writes_no_more_than_three_times_the_finished_file() {
    let _alone = disk::alone();
    let dir = temp_dir("answers");
    let path = dir.join("rust.sqlite");
    let lines = lines(12_000);
    // The catalog the server's `init-ok` names, and one answer a list: 400
    // lines each, in no order, as rows of a join come.
    let attribute = |name: &str, kind: &str| {
        json!({"id": format!("a-lines-{name}"), "value-type": kind, "cardinality": "one",
               "forward-identity": [format!("f-lines-{name}"), "lines", name],
               "unique?": name == "id", "index?": name == "id"})
    };
    let catalog: Vec<Value> = ["id", "list", "author", "take", "at", "n", "kind", "text"]
        .iter()
        .map(|name| attribute(name, "blob"))
        .collect();
    let mock = Mock::start(Opts { extra_attrs: catalog, drop_add_query_ok: true, ..Opts::default() }).await;

    let (before, t0) = (disk::written(), Instant::now());
    let (reactor, durable) = open(&path, &mock.url()).await;
    for attr in SCREENS {
        show(&reactor, attr).await;
    }
    reactor.start().await.expect("start");
    let mut open_queries = Vec::new();
    for page in lines.chunks(400) {
        let query = json!({"lines": {"$": {"where": {"list": page[0].list}}}});
        let mut answers = reactor.subscribe(query.clone()).await;
        let asked = || {
            mock.frames_with_op("add-query").into_iter().find(|(_, frame)| frame["q"] == query).map(|(_, frame)| frame)
        };
        wait_until(10_000, || asked().is_some()).await.expect("the query is asked");
        let rows: Vec<Value> = page
            .iter()
            .flat_map(|line| {
                [
                    json!([line.id, "a-lines-id", line.id, line.at]),
                    json!([line.id, "a-lines-list", line.list, line.at]),
                    json!([line.id, "a-lines-author", line.author, line.at]),
                    json!([line.id, "a-lines-take", line.take, line.at]),
                    json!([line.id, "a-lines-at", line.at, line.at]),
                    json!([line.id, "a-lines-n", line.n, line.at]),
                    json!([line.id, "a-lines-kind", line.kind, line.at]),
                    json!([line.id, "a-lines-text", line.text, line.at]),
                ]
            })
            .collect();
        mock.send(Ctl::SendRaw(json!({
            "op": "add-query-ok", "q": query, "processed-tx-id": 1,
            "client-event-id": asked().expect("asked")["client-event-id"],
            "result": [{"data": {"datalog-result": {"join-rows": [rows]}}, "child-nodes": []}],
        })));
        let whole = |state: &QueryState| {
            state.data().and_then(|d| d.get("lines")).and_then(|rows| rows.as_array()).map_or(0, Vec::len) == page.len()
        };
        tokio::time::timeout(Duration::from_secs(20), answers.wait_for(whole))
            .await
            .expect("the answer is shown")
            .expect("the subscription lives");
        open_queries.push(answers);
    }
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((open_queries, reactor, durable));
    let filled = filled(&path, before);
    filled.say("the server's answers", t0.elapsed());

    assert!(
        filled.times() <= TIMES,
        "{:.1} times the finished file was written, {} bytes for each row",
        filled.times(),
        filled.a_row()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bringing_thousands_of_refused_writes_writes_no_more_than_three_times_the_finished_file() {
    let _alone = disk::alone();
    let dir = temp_dir("refused");
    let mut mixed = Mixed(11);
    let swift = dir.join("swift.sqlite");
    {
        let writer = Connection::open(&swift).unwrap();
        writer.execute_batch(SWIFT_SCHEMA).unwrap();
        writer.execute_batch("BEGIN").unwrap();
        for n in 0..6_000i64 {
            let (id, line) = (mixed.id(), mixed.id());
            let steps: Vec<String> =
                (0..13).map(|at| insert(&line, &format!("lines/field{at:02}"), &text(&format!("{:x}", mixed.next())))).collect();
            writer
                .execute(
                    "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, failure_message) VALUES (?1, 'failed', ?2, 'no')",
                    rusqlite::params![id, n],
                )
                .unwrap();
            writer
                .execute(
                    "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)",
                    rusqlite::params![id, body(&id, n, &steps, &failure("permission-denied", "no"))],
                )
                .unwrap();
        }
        writer.execute_batch("COMMIT").unwrap();
    }
    let rust = dir.join("rust.sqlite");

    let (before, t0) = (disk::written(), Instant::now());
    let (receipt, _) = moved(&swift, &rust, &[]).await;
    let filled = filled(&rust, before);
    filled.say("an older store's refused writes", t0.elapsed());

    assert_eq!(receipt.to_refused, 6_000);
    assert!(
        filled.times() <= TIMES,
        "{:.1} times the finished file was written, {} bytes for each row moved",
        filled.times(),
        filled.a_row()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_open_writes_next_to_nothing() {
    let _alone = disk::alone();
    let dir = temp_dir("again");
    let swift = swift_store_of(&dir, &lines(7_000));
    let rust = dir.join("rust.sqlite");
    let screens: Vec<String> = SCREENS.iter().map(|attr| attr.to_string()).collect();
    moved(&swift, &rust, &screens).await;
    closed(&rust);

    let (before, t0) = (disk::written(), Instant::now());
    let (receipt, brought) = moved(&swift, &rust, &screens).await;
    closed(&rust);
    let written = disk::written().since(&before);
    eprintln!("a second open: {written:?} in {:.2} s", t0.elapsed().as_secs_f64());

    assert!(receipt.already_migrated);
    assert_eq!(brought, 0, "nothing is left to bring");
    assert!(written.total() <= NEXT_TO_NOTHING, "{} bytes were written by an open that changed nothing", written.total());
}

/// By hand, on a copy of a real store (see the top of this file).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a copy of a real store: INSTANT_OLDER_STORE"]
async fn a_real_store_at_its_real_size() {
    let _alone = disk::alone();
    let Some(swift) = std::env::var_os("INSTANT_OLDER_STORE").map(PathBuf::from) else {
        eprintln!("INSTANT_OLDER_STORE names no store: nothing was measured");
        return;
    };
    let screens: Vec<String> = std::env::var_os("INSTANT_OLDER_STORE_INDEXES")
        .map(|list| std::fs::read_to_string(list).expect("read the list of indexes"))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.contains('/'))
        .map(str::to_string)
        .collect();
    let dir = swift.parent().expect("a folder").join(format!("moved-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let rust = dir.join("rust.sqlite");

    let (before, t0) = (disk::written(), Instant::now());
    let receipt = migrate_from_swift_sqlite(&swift, &rust).expect("bring the store across");
    let at_launch = disk::written().since(&before);
    eprintln!(
        "the launch copy: {:.1} MB written in {:.2} s ({} writes, {} steps)",
        at_launch.total() as f64 / 1e6,
        t0.elapsed().as_secs_f64(),
        receipt.writes_found,
        receipt.steps
    );
    let t1 = Instant::now();
    let (reactor, durable) = open(&rust, NOWHERE).await;
    for attr in &screens {
        show(&reactor, attr).await;
    }
    let brought = reactor.bring_older_rows(A_TURN).await.expect("bring the rest");
    durable.flush().await.expect("flush");
    let behind = t1.elapsed();
    drop((reactor, durable));
    let filled = filled(&rust, before);
    filled.say(&format!("a real store ({} indexes, {brought} entities behind)", screens.len()), behind);

    let (before, t0) = (disk::written(), Instant::now());
    moved(&swift, &rust, &screens).await;
    closed(&rust);
    let again = disk::written().since(&before);
    eprintln!("a second open: {again:?} in {:.2} s", t0.elapsed().as_secs_f64());

    assert!(
        filled.times() <= TIMES,
        "{:.1} times the finished file was written, {} bytes for each row moved",
        filled.times(),
        filled.a_row()
    );
    assert!(again.total() <= NEXT_TO_NOTHING, "{} bytes were written by a second open", again.total());
}
