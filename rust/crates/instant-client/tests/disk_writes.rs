//! What filling a store writes to the disk, held to a number.
//!
//! A row is a few hundred bytes; SQLite writes pages of 4,096, each once to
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
//!   a save made, taken and done with ────────────────────────  a few pages
//! ```
//!
//! The bytes are counted in SQLite's own file layer
//! (`support/disk_writes.rs`), so nothing written is missed: the log, the
//! file, and any temporary file.
//!
//! The last two are run by hand on a copy of a real store of the Swift
//! client's, at its real size: its rows brought across, and the answers it
//! kept sent again by a server to a store that is empty.
//!
//! ```sh
//! INSTANT_OLDER_STORE=<swift.sqlite> INSTANT_OLDER_STORE_INDEXES=<ns/label a line> \
//!   cargo test --release -p instant-client --test disk_writes -- --ignored --nocapture
//! ```

mod support;

use instant_client::durable::{Durability, Durable, DurableOptions, Written};
use instant_client::persist::device::Scope;
use instant_client::persist::page::{Order, Page};
use instant_client::persist::{self, migrate_from_swift_sqlite, SwiftMigration, PAGE_SIZE};
use instant_client::{ClientOptions, ConnectionConfig, ConnectionStatus, QueryState, Reactor};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use support::*;

#[path = "support/disk_writes.rs"]
mod disk;
#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use disk::DiskWrites;
#[path = "support/processor.rs"]
mod processor;
use processor::Processor;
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
        "device_ids",
        "device_scopes",
        "device_values",
        "device_index",
        "query_entities",
        "files",
        "refused",
        "refused_bodies",
        "refused_slots",
        "outbox",
        "migrated_writes",
    ]
    .iter()
    // An engine from before one of them has no such table.
    .filter(|table| {
        let made = conn.query_row("SELECT 1 FROM sqlite_schema WHERE name = ?1", [table], |_| Ok(()));
        made.is_ok()
    })
    .map(|table| {
        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get::<_, i64>(0))
            .expect("count a table") as u64
    })
    .sum();
    Filled { written, file, rows }
}

/// Copy the log into the file and begin it again, empty.
fn empty_the_log(path: &Path) {
    let busy: i64 = Connection::open(path)
        .and_then(|conn| conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0)))
        .expect("copy the log into the file");
    assert_eq!(busy, 0, "nothing holds the log");
}

/// The pages written to the log since it was last empty, by the tree each is
/// a page of: a table, an index, or none any more.
fn logged(path: &Path) -> BTreeMap<String, u64> {
    let log = std::fs::read(beside(path, "-wal")).expect("read the log");
    let number = |at: &[u8]| u32::from_be_bytes([at[0], at[1], at[2], at[3]]);
    let conn = Connection::open(path).expect("read the trees");
    let trees: HashMap<u32, String> = conn
        .prepare("SELECT pageno, name FROM dbstat")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let (page, salts) = (number(&log[8..]) as usize, &log[16..24]);
    let mut pages = BTreeMap::new();
    for frame in log[32..].chunks_exact(24 + page).take_while(|frame| &frame[8..16] == salts) {
        let tree = trees.get(&number(frame)).cloned().unwrap_or_else(|| "(free)".to_string());
        *pages.entry(tree).or_default() += 1;
    }
    pages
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

/// The attributes of a line, as a server's `init-ok` names them.
fn lines_catalog() -> Vec<Value> {
    ["id", "list", "author", "take", "at", "n", "kind", "text"]
        .iter()
        .map(|name| {
            json!({"id": format!("a-lines-{name}"), "value-type": "blob", "cardinality": "one",
                   "forward-identity": [format!("f-lines-{name}"), "lines", name],
                   "unique?": *name == "id", "index?": *name == "id"})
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
/// `url` is the server the store is kept for from then on.
async fn moved(swift: &Path, rust: &Path, screens: &[String], url: &str) -> (SwiftMigration, u64) {
    let receipt = migrate_from_swift_sqlite(swift, rust).expect("bring the store across");
    let (reactor, durable) = open(rust, url).await;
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
    let (receipt, brought) = moved(&swift, &rust, &screens, NOWHERE).await;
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
    // One answer a list: 400 lines each, in no order, as rows of a join come.
    let mock = Mock::start(Opts { extra_attrs: lines_catalog(), drop_add_query_ok: true, ..Opts::default() }).await;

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
    let (receipt, _) = moved(&swift, &rust, &[], NOWHERE).await;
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
    moved(&swift, &rust, &screens, NOWHERE).await;
    closed(&rust);

    let (before, t0) = (disk::written(), Instant::now());
    let (receipt, brought) = moved(&swift, &rust, &screens, NOWHERE).await;
    closed(&rust);
    let written = disk::written().since(&before);
    eprintln!("a second open: {written:?} in {:.2} s", t0.elapsed().as_secs_f64());

    assert!(receipt.already_migrated);
    assert_eq!(brought, 0, "nothing is left to bring");
    assert!(written.total() <= NEXT_TO_NOTHING, "{} bytes were written by an open that changed nothing", written.total());
}

/// The pages of the table of waiting writes one save may change in its whole
/// life: made, taken by the server, done with.
const PAGES_OF_A_SAVE: f64 = 3.2;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saves_whole_life_is_a_few_pages() {
    let _alone = disk::alone();
    let dir = temp_dir("a-saves-life");
    let held = lines(12_000);
    let swift = swift_store_of(&dir, &held);
    let rust = dir.join("rust.sqlite");
    let screens: Vec<String> = SCREENS.iter().map(|attr| attr.to_string()).collect();
    let mock = Mock::start(Opts { extra_attrs: lines_catalog(), ..Opts::default() }).await;
    moved(&swift, &rust, &screens, &mock.url()).await;
    closed(&rust);

    let (reactor, durable) = open(&rust, &mock.url()).await;
    reactor.start().await.expect("start");
    let mut status = reactor.subscribe_connection_status();
    status.wait_for(|now| *now == ConnectionStatus::Authenticated).await.expect("connected");
    durable.flush().await.expect("flush");
    empty_the_log(&rust);

    // Lines said one after another, each kept with what its host made it
    // from, and the last answered before the next is made.
    const SAVES: usize = 60;
    let before = disk::written();
    let said = lines(12_000 + SAVES);
    for line in &said[12_000..] {
        let fields = json!({"id": line.id, "list": line.list, "author": line.author, "take": line.take,
                            "at": line.at, "n": line.n, "kind": line.kind, "text": line.text});
        let steps: Vec<Value> = (fields.as_object().unwrap().iter())
            .map(|(name, value)| json!(["add-triple", line.id, format!("lines/{name}"), value]))
            .collect();
        let made_from = json!([{"insert": {"_0": fields}}]).to_string();
        let write = reactor.enqueue_named_as(line.take.clone(), json!(steps), Some(made_from), None).await;
        write.expect("held").confirmed().await.expect("taken");
        durable.flush().await.expect("flush");
    }
    let written = disk::written().since(&before);
    let pages = logged(&rust);
    let a_save = |tree: &str| pages.get(tree).copied().unwrap_or(0) as f64 / SAVES as f64;
    let all: f64 = pages.values().sum::<u64>() as f64 / SAVES as f64;
    let by_tree: Vec<String> = pages.keys().map(|tree| format!("{tree} {:.2}", a_save(tree))).collect();
    eprintln!("a save's life: {all:.2} pages, {} bytes of log ({})", written.log / SAVES as u64, by_tree.join(", "));

    reactor.stop().await;
    assert!(a_save("outbox") <= PAGES_OF_A_SAVE, "{:.2} pages of waiting writes", a_save("outbox"));
    // And one for the row the server took, at the end of its table.
    assert!(all <= PAGES_OF_A_SAVE + 2.0, "{all:.2} pages in all");
}

/// What SQLite puts into a log for a page of a store: the page, and 24 bytes
/// that say which it is.
const A_LOGGED_PAGE: u64 = 24 + PAGE_SIZE as u64;

/// Whoever asks what wrote so much is told by the name of the function that
/// did, and what is told is what went into the log.
#[tokio::test]
async fn what_each_kind_of_work_wrote_is_told_by_the_name_of_its_function() {
    async fn keeps(durable: &Durable) {
        let user = "u".repeat(30_000);
        durable.run(move |tx| tx.save_user(Some(&user))).await.expect("kept");
    }
    async fn gives_up(durable: &Durable) {
        let given_up = durable.run(|tx| {
            tx.save_user(Some("nobody"))?;
            Err::<(), _>(persist::Error::Invariant("not after all".to_string()))
        });
        given_up.await.expect_err("it is undone");
    }
    fn begins(durable: &Durable) -> impl std::future::Future<Output = instant_client::Result<()>> {
        durable.begin(|tx| tx.save_fence("notes", "n"))
    }
    fn sends(durable: &Durable) {
        durable.submit("forget a fence", |tx| tx.remove_fence("lines"));
    }

    let _alone = disk::alone();
    let path = temp_dir("by-name").join("store.sqlite");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let opened = durable.written();
    assert_eq!(opened.keys().collect::<Vec<_>>(), ["open"]);
    assert!(opened["open"].pages > 0, "its tables are made");

    let before = disk::written();
    keeps(&durable).await;
    gives_up(&durable).await;
    // These wait together, and share a transaction. Who only reads writes
    // nothing, and is not among them.
    let (go_on, waits) = std::sync::mpsc::channel::<()>();
    let reads = durable.begin_read(move |_| Ok(waits.recv().is_ok()));
    let begun = begins(&durable);
    sends(&durable);
    sends(&durable);
    go_on.send(()).expect("the store waits");
    assert!(reads.await.expect("read"));
    begun.await.expect("kept");
    durable.vacuum().await.expect("written again");

    let written = durable.written();
    assert_eq!(written.keys().collect::<Vec<_>>(), ["begins+sends", "gives_up", "keeps", "open", "vacuum"]);
    assert_eq!(written["open"], opened["open"]);
    assert_eq!(written["gives_up"], Written { transactions: 1, pages: 0 });
    for (work, pages) in [("keeps", 8), ("begins+sends", 1), ("vacuum", 8)] {
        let of_this = written[work];
        assert!(of_this.transactions == 1 && of_this.pages >= pages, "{work}: {of_this:?}");
    }
    let pages = written.values().map(|of_this| of_this.pages).sum::<u64>() - opened["open"].pages;
    assert_eq!(disk::written().since(&before).log, pages * A_LOGGED_PAGE, "{written:?}");
}

/// A host that counts what its files are written has a layer of its own, and
/// names it. One that SQLite does not know is no reason not to open.
#[tokio::test]
async fn a_store_goes_through_the_file_layer_its_host_names() {
    // The one that counts is SQLite's own in this process from here on, and
    // the system's is there under its name.
    let _alone = disk::alone();
    let dir = temp_dir("by-its-hosts-layer");
    let mut counted = Vec::new();
    for vfs in [None, Some("counting"), Some("unix"), Some("nobody's")] {
        let path = dir.join(format!("{}.sqlite", vfs.unwrap_or("its own")));
        let before = disk::written();
        let options = DurableOptions { vfs: vfs.map(str::to_string), ..DurableOptions::default() };
        let durable = Durable::open(&path, options).expect("it opens all the same");
        durable.run(|tx| tx.save_user(Some("somebody"))).await.expect("kept");
        durable.close().await;
        assert!(path.exists(), "{vfs:?}");
        counted.push((vfs, disk::written().since(&before).total() > 0));
    }
    assert_eq!(counted, [(None, true), (Some("counting"), true), (Some("unix"), false), (Some("nobody's"), true)]);
}

/// The attributes a real store's screens read a page by, one to a line of
/// the file `INSTANT_OLDER_STORE_INDEXES` names.
fn screens_named() -> Vec<String> {
    std::env::var_os("INSTANT_OLDER_STORE_INDEXES")
        .map(|list| std::fs::read_to_string(list).expect("read the list of indexes"))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.contains('/'))
        .map(str::to_string)
        .collect()
}

/// The attributes a store of the Swift client's holds, as a server's
/// `init-ok` names them.
fn catalog_of(swift: &Connection) -> Vec<Value> {
    let mut read = swift.prepare("SELECT id, json FROM instant_attributes").unwrap();
    let rows = read.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).unwrap();
    rows.filter_map(|row| {
        let (id, json) = row.unwrap();
        let attr: Value = serde_json::from_str(&json).ok()?;
        let (ns, name) = (attr.get("namespace")?.as_str()?, attr.get("name")?.as_str()?);
        let link = attr.get("valueType").and_then(Value::as_str) == Some("ref");
        let mut said = json!({
            "id": id, "cardinality": attr.get("cardinality").cloned().unwrap_or(json!("one")),
            "value-type": if link { "ref" } else { "blob" },
            "forward-identity": [format!("f-{id}"), ns, name], "unique?": name == "id", "index?": name == "id",
        });
        let far = attr.get("reverseIdentity").and_then(Value::as_str).and_then(|far| far.split_once('/'));
        if let (true, Some((ns, name))) = (link, far) {
            said["reverse-identity"] = json!([format!("r-{id}"), ns, name]);
        }
        Some(said)
    })
    .collect()
}

/// By hand: every answer a real store kept, sent to an empty one, each asked
/// for when the one before it is in, as an account's screens are opened one
/// after another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a copy of a real store: INSTANT_OLDER_STORE"]
async fn the_answers_a_real_store_kept() {
    let _alone = disk::alone();
    let Some(swift) = std::env::var_os("INSTANT_OLDER_STORE").map(PathBuf::from) else {
        eprintln!("INSTANT_OLDER_STORE names no store: nothing was measured");
        return;
    };
    let kept = Connection::open_with_flags(&swift, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let asked: Vec<(i64, String)> = kept
        .prepare("SELECT query_id, query_key FROM instant_live_query_results ORDER BY query_id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mock =
        Mock::start(Opts { extra_attrs: catalog_of(&kept), drop_add_query_ok: true, ..Opts::default() }).await;
    let dir = temp_dir("kept-answers");
    let path = dir.join("rust.sqlite");

    let (before, t0) = (disk::written(), Instant::now());
    let durable = Durable::open(
        &path,
        DurableOptions { durability: Durability::Normal, ..DurableOptions::default() },
    )
    .expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, ClientOptions::default(), durable.clone()).await.expect("open the client");
    for attr in screens_named() {
        show(&reactor, &attr).await;
    }
    reactor.start().await.expect("start");
    let (mut answers, mut facts) = (0, 0);
    for (id, key) in asked {
        let Ok(query) = serde_json::from_str::<Value>(&key) else { continue };
        let rows: Vec<Value> = kept
            .prepare_cached(
                "SELECT entity_id, attribute_id, value_json FROM instant_live_query_triples WHERE query_id = ?1",
            )
            .unwrap()
            .query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .map(|(entity, attribute, coded)| {
                // As the Swift client codes a value: its kind, then the value.
                let coded: Value = serde_json::from_str(&coded).unwrap_or(Value::Null);
                let value = coded.as_object().and_then(|kind| kind.values().next()).and_then(|v| v.get("_0"));
                json!([entity, attribute, value.cloned().unwrap_or(Value::Null), 1_700_000_000_000i64])
            })
            .collect();
        if rows.is_empty() {
            continue;
        }
        (answers, facts) = (answers + 1, facts + rows.len());
        let mut state = reactor.subscribe(query.clone()).await;
        let frame = || {
            let sent = mock.frames_with_op("add-query");
            sent.into_iter().rev().find(|(_, frame)| frame["q"] == query).map(|(_, frame)| frame)
        };
        wait_until(20_000, || frame().is_some()).await.expect("the query is asked");
        mock.send(Ctl::SendRaw(json!({
            "op": "add-query-ok", "q": query, "processed-tx-id": 1,
            "client-event-id": frame().expect("asked")["client-event-id"],
            "result": [{"data": {"datalog-result": {"join-rows": [rows]}}, "child-nodes": []}],
        })));
        let answered = |state: &QueryState| matches!(state, QueryState::Data(data) if data.from_server());
        tokio::time::timeout(Duration::from_secs(60), state.wait_for(answered))
            .await
            .expect("the answer is shown")
            .expect("the subscription lives");
    }
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    let filled = filled(&path, before);
    filled.say(&format!("{answers} answers a real store kept, {facts} facts"), t0.elapsed());
    let _ = std::fs::remove_dir_all(&dir);
    assert!(filled.times() <= TIMES, "{:.1} times the finished file, {} bytes a row", filled.times(), filled.a_row());
}

/// One write of a host's, from when it was sent to when it was kept.
struct Wait {
    all: Duration,
    /// Until the store's thread began it: behind the jobs before it.
    queued: Duration,
    /// Written while it was queued, and in all.
    before_it: DiskWrites,
    written: DiskWrites,
    /// What this process had of the processors meanwhile.
    had: Processor,
    /// When, from the first one.
    at: Duration,
}

impl Wait {
    fn say(&self) {
        eprintln!(
            "  {:.1} ms at {:.1} s: {:.1} ms behind others ({:.2} MB to the log, {:.2} MB to the file), \
             {:.1} ms its own ({:.2} MB, {:.2} MB); meanwhile {:.1} ms worked, {:.1} ms ready with no processor",
            self.all.as_secs_f64() * 1e3,
            self.at.as_secs_f64(),
            self.queued.as_secs_f64() * 1e3,
            self.before_it.log as f64 / 1e6,
            self.before_it.store as f64 / 1e6,
            (self.all - self.queued).as_secs_f64() * 1e3,
            self.written.since(&self.before_it).log as f64 / 1e6,
            self.written.since(&self.before_it).store as f64 / 1e6,
            self.had.worked.as_secs_f64() * 1e3,
            self.had.ready.as_secs_f64() * 1e3,
        );
    }
}

/// By hand, on a copy of a real store (see the top of this file). What it
/// makes beside that copy it removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a copy of a real store: INSTANT_OLDER_STORE"]
async fn a_real_store_at_its_real_size() {
    let _alone = disk::alone();
    let Some(swift) = std::env::var_os("INSTANT_OLDER_STORE").map(PathBuf::from) else {
        eprintln!("INSTANT_OLDER_STORE names no store: nothing was measured");
        return;
    };
    let screens = screens_named();
    let dir = swift.parent().expect("a folder").join(format!("moved-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let rust = dir.join("rust.sqlite");
    let part = |what: &str, since: DiskWrites, t0: Instant| {
        let written = disk::written().since(&since);
        eprintln!(
            "{what}: {:.1} MB written (log {:.1}, file {:.1}, {} syncs) in {:.1} s",
            written.total() as f64 / 1e6,
            written.log as f64 / 1e6,
            written.store as f64 / 1e6,
            written.syncs,
            t0.elapsed().as_secs_f64()
        );
    };

    let (before, t0) = (disk::written(), Instant::now());
    let receipt = migrate_from_swift_sqlite(&swift, &rust).expect("bring the store across");
    part(&format!("the launch copy ({} writes, {} steps)", receipt.writes_found, receipt.steps), before, t0);
    let (reactor, durable) = open(&rust, NOWHERE).await;
    for attr in &screens {
        show(&reactor, attr).await;
    }

    // A host's writes go on meanwhile: how long each waits for its commit,
    // behind what, and how much was written while it did.
    let copying = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let host = tokio::spawn({
        let (durable, copying) = (durable.clone(), copying.clone());
        async move {
            let mut waits: Vec<Wait> = Vec::new();
            let begun = Instant::now();
            while copying.load(std::sync::atomic::Ordering::Relaxed) {
                let (t0, at, had) = (Instant::now(), disk::written(), processor::so_far());
                let (queued, before_it) = durable
                    .run(move |tx| {
                        let queued = (t0.elapsed(), disk::written().since(&at));
                        tx.save_fence("a line", "said")?;
                        Ok(queued)
                    })
                    .await
                    .expect("a host's write");
                waits.push(Wait {
                    all: t0.elapsed(),
                    queued,
                    before_it,
                    written: disk::written().since(&at),
                    had: processor::so_far().since(&had),
                    at: begun.elapsed(),
                });
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            waits
        }
    });
    let (at, t0) = (disk::written(), Instant::now());
    reactor.older_files_brought().await.expect("bring the records of files");
    part("the records of files", at, t0);
    let (at, t1) = (disk::written(), Instant::now());
    let brought = reactor.bring_older_rows(A_TURN).await.expect("bring the rest");
    part("the rows", at, t1);
    let behind = t0.elapsed();
    copying.store(false, std::sync::atomic::Ordering::Relaxed);
    let mut waits = host.await.expect("the host's writes");
    waits.sort_by_key(|wait| wait.all);
    let wait = |part: usize| waits[(waits.len() - 1) * part / 100].all.as_secs_f64() * 1e3;
    eprintln!(
        "{} writes of a host's meanwhile waited {:.1} ms (half), {:.1} ms (95 of 100), {:.1} ms (the longest)",
        waits.len(),
        wait(50),
        wait(95),
        wait(100)
    );
    for long in waits.iter().rev().take(8) {
        long.say();
    }
    durable.flush().await.expect("flush");
    drop((reactor, durable));
    let filled = filled(&rust, before);
    filled.say(&format!("a real store ({} indexes, {brought} entities behind)", screens.len()), behind);

    let (before, t0) = (disk::written(), Instant::now());
    let since = |what: &str, t: Instant| eprintln!("  {what}: {:.1} ms", t.elapsed().as_secs_f64() * 1e3);
    let t = Instant::now();
    assert!(migrate_from_swift_sqlite(&swift, &rust).expect("look at the older store").already_migrated);
    since("the older store looked at", t);
    let t = Instant::now();
    let (reactor, durable) = open(&rust, NOWHERE).await;
    since("opened", t);
    for (nth, attr) in screens.iter().enumerate() {
        let t = Instant::now();
        let rows = show(&reactor, attr).await;
        if nth < 5 || t.elapsed() > Duration::from_millis(50) {
            since(&format!("screen {nth}, {rows} rows"), t);
        }
    }
    let t = Instant::now();
    assert_eq!(reactor.bring_older_rows(A_TURN).await.expect("nothing more to bring"), 0);
    since("nothing left to bring", t);
    let t = Instant::now();
    durable.flush().await.expect("flush");
    drop((reactor, durable));
    closed(&rust);
    since("closed", t);
    let again = disk::written().since(&before);
    part("a second open", before, t0);
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        filled.times() <= TIMES,
        "{:.1} times the finished file was written, {} bytes for each row moved",
        filled.times(),
        filled.a_row()
    );
    assert!(again.total() <= NEXT_TO_NOTHING, "{} bytes were written by a second open", again.total());
}
