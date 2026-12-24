//! An older store's rows brought behind a client, stopped part-way and gone
//! on with, and with writes of the host's sent meanwhile.

use std::path::{Path, PathBuf};

use rusqlite::Connection;
use serde_json::json;

use super::*;
use crate::connection::{ClientOptions, ConnectionConfig};
use crate::durable::{Durable, DurableOptions};
use crate::persist::page::{Order, Page};
use crate::persist::{migrate_from_swift_sqlite_with, KeptResults, SwiftMigrationOptions};
use crate::protocol::ServerMessage;
use crate::reactor::tests::deliver;

#[path = "../tests/support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::{text, SWIFT_SCHEMA};

pub(super) fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-older-behind-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    dir
}

const NOTES: u32 = 90;

/// Notes in five lists, four facts each, as a Swift client's store holds
/// them, and a new store that knows they wait there.
fn waiting_in(dir: &Path) -> PathBuf {
    let swift = dir.join("swift.sqlite");
    let writer = Connection::open(&swift).expect("make the older store");
    writer.execute_batch(SWIFT_SCHEMA).expect("its tables");
    for (name, kind) in [("id", "string"), ("list", "ref"), ("title", "string"), ("at", "number")] {
        let attribute = json!({"cardinality": "one", "id": format!("notes/{name}"), "name": name,
                               "namespace": "notes", "valueType": kind});
        writer
            .execute(
                "INSERT INTO instant_attributes VALUES (?1, ?2)",
                rusqlite::params![format!("notes/{name}"), attribute.to_string()],
            )
            .expect("an attribute");
    }
    for n in 0..NOTES {
        let id = format!("00000000-0000-4000-8000-{n:012}");
        for (name, value) in [
            ("id", text(&id)),
            ("list", format!(r#"{{"ref":{{"_0":"00000000-0000-4000-9000-{:012}"}}}}"#, n % 5)),
            ("title", text(&format!("note {n}"))),
            ("at", format!(r#"{{"number":{{"_0":{}}}}}"#, (n * 37) % NOTES)),
        ] {
            writer
                .execute(
                    "INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', 7)",
                    rusqlite::params![id, format!("notes/{name}"), value],
                )
                .expect("a fact");
        }
    }
    drop(writer);
    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 1 })
        .expect("bring the store across");
    assert!(receipt.older_rows_waiting);
    rust
}

pub(super) async fn open(path: &Path) -> (Arc<Reactor>, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let nowhere = ConnectionConfig::admin("app", "tok").with_ws_uri("ws://127.0.0.1:9/runtime/session");
    let reactor = Reactor::open(nowhere, ClientOptions::default(), durable.clone()).await.expect("open the client");
    (Arc::new(reactor), durable)
}

fn newest() -> Scope {
    let order = Order { attr: "notes/at".to_string(), descending: true, one: true };
    Scope::of("notes").paged(Page { order: Some(order), keep: Some(3), ..Page::default() })
}

/// Everything the device's tables hold, by name, and an entity by its id.
fn tables(path: &Path) -> Vec<String> {
    let conn = Connection::open(path).expect("read the file");
    let mut all = Vec::new();
    for sql in [
        "SELECT 'entity ' || hex(e) || ' ' || local || ' ' || hex(data) FROM device_entities",
        "SELECT 'id ' || hex(i.e) || ' ' || hex(d.e) FROM device_ids i JOIN device_entities d USING (n)",
        "SELECT 'scope ' || name || ' ' || hex(e) FROM device_scopes JOIN device_names ON id = ns \
         JOIN device_entities USING (n)",
        "SELECT 'value ' || name || ' ' || hex(v) || ' ' || hex(e) FROM device_values JOIN device_names ON id = attr \
         JOIN device_entities USING (n)",
        "SELECT 'index ' || name || ' ' || hex(k) || ' ' || hex(e) FROM device_index JOIN device_names ON id = attr \
         JOIN device_entities USING (n)",
        "SELECT 'gone ' || hex(e) FROM device_gone",
        "SELECT 'note ' || key FROM device_notes",
    ] {
        let mut read = conn.prepare(sql).expect(sql);
        let rows = read.query_map([], |r| r.get::<_, String>(0)).expect(sql);
        all.extend(rows.map(|row| row.expect(sql)));
    }
    all.sort();
    all
}

/// Rows of the run before they are written: some four turns of the copy.
const A_RUN: u64 = 40;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_stopped_after_any_commit_goes_on_and_ends_with_the_same_rows() {
    let dir = temp_dir("stopped");
    let waiting = waiting_in(&dir);
    let copy_of = |name: String| {
        let path = dir.join(name);
        std::fs::copy(&waiting, &path).expect("a copy of the new store");
        path
    };

    // One nobody stops, for what it ends with and how many commits it takes.
    let whole = copy_of("whole.sqlite".to_string());
    let commits = {
        let (reactor, durable) = open(&whole).await;
        assert!(reactor.device_read(newest()).await.expect("read").entities.is_empty());
        let before = durable.metrics().commits;
        assert_eq!(reactor.bring_older_rows_once(12, A_RUN).await.expect("bring"), u64::from(NOTES));
        durable.metrics().commits - before
    };
    let whole = tables(&whole);
    assert!(whole.iter().filter(|row| row.starts_with("index ")).count() == NOTES as usize, "{whole:#?}");
    assert!(!whole.iter().any(|row| row.starts_with("note ")), "the copy is over: {whole:#?}");
    assert!(commits > 40, "{commits} commits: turns, and parts of several runs");

    for stop in 1..commits {
        let path = copy_of(format!("stopped-{stop}.sqlite"));
        {
            let (reactor, durable) = open(&path).await;
            reactor.device_read(newest()).await.expect("read");
            let before = durable.metrics().commits;
            let client = reactor.clone();
            let bring = tokio::spawn(async move { client.bring_older_rows_once(12, A_RUN).await });
            while durable.metrics().commits - before < stop && !bring.is_finished() {
                tokio::task::yield_now().await;
            }
            // What the process held in memory goes with it.
            bring.abort();
            let _ = bring.await;
        }
        let (reactor, durable) = open(&path).await;
        // Whatever is in is found, by the page's index too.
        reactor.device_read(newest()).await.expect("read");
        reactor.bring_older_rows_once(12, A_RUN).await.expect("go on");
        assert_eq!(reactor.device_read(newest()).await.expect("read").entities.len(), 3);
        drop((reactor, durable));
        assert_eq!(tables(&path), whole, "stopped after commit {stop} of {commits}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_sent_while_an_older_stores_rows_are_brought_waits_for_one_job_of_them() {
    let dir = temp_dir("meanwhile");
    let waiting = waiting_in(&dir);
    let mut most = 0;
    let mut sent = 0;
    // A quick machine ends a copy within a few writes, so one copy follows
    // another until enough of them were sent during one.
    for copy in 0.. {
        if sent > 20 {
            break;
        }
        let path = dir.join(format!("copy-{copy}.sqlite"));
        std::fs::copy(&waiting, &path).expect("a copy of the new store");
        let (reactor, durable) = open(&path).await;
        let client = reactor.clone();
        let bring = tokio::spawn(async move { client.bring_older_rows_once(4, A_RUN).await });
        while !bring.is_finished() {
            // As a host's write goes in: one job, and the caller waits for
            // it. Both counts are in the store's own order, so that a pause
            // of this test's thread adds nothing: what was committed once the
            // write was queued, and what was when it ran.
            let store = durable.clone();
            let write = durable.begin(move |tx| {
                tx.set_device_note("a write", Some("in"))?;
                Ok(store.metrics().commits)
            });
            let queued_at = durable.metrics().commits;
            let ran_at = write.await.expect("a write");
            most = most.max(ran_at.saturating_sub(queued_at));
            sent += 1;
            tokio::task::yield_now().await;
        }
        assert_eq!(bring.await.expect("the copy ran").expect("bring"), u64::from(NOTES));
    }
    // The job of the copy that ran when the write was queued, and no other.
    assert!(most <= 1, "a write waited for {most} commits");
    let _ = std::fs::remove_dir_all(&dir);
}

/// What finds the entities is gathered in this client's memory over many
/// turns, and another client of the file changes what they are found by. The
/// copy says of no entity that the tables find it when they do not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_ends_with_the_same_rows_whenever_another_client_writes() {
    let dir = temp_dir("another");
    let waiting = waiting_in(&dir);
    let copy_of = |name: String| {
        let path = dir.join(name);
        std::fs::copy(&waiting, &path).expect("a copy of the new store");
        path
    };
    let another = |path: &Path, note: Option<&str>| {
        let mut other = crate::persist::Store::open(path, Default::default()).expect("open it too");
        other.write(|tx| tx.set_device_note("another", note)).expect("a write of another client's");
    };
    let bring = async |path: &Path, after: Option<u64>| {
        let (reactor, durable) = open(path).await;
        reactor.device_read(newest()).await.expect("read");
        let before = durable.metrics().commits;
        let client = reactor.clone();
        let bring = tokio::spawn(async move { client.bring_older_rows_once(12, A_RUN).await });
        if let Some(after) = after {
            while durable.metrics().commits - before < after && !bring.is_finished() {
                tokio::task::yield_now().await;
            }
            another(path, Some("was here"));
        }
        assert_eq!(bring.await.expect("the copy ran").expect("bring"), u64::from(NOTES), "{after:?}");
        assert_eq!(reactor.device_read(newest()).await.expect("read").entities.len(), 3);
        durable.metrics().commits - before
    };
    let alone = copy_of("alone.sqlite".to_string());
    let commits = bring(&alone, None).await;
    let whole = tables(&alone);
    for after in 0..commits {
        let path = copy_of(format!("another-{after}.sqlite"));
        bring(&path, Some(after)).await;
        another(&path, None);
        assert_eq!(tables(&path), whole, "another client wrote after commit {after} of {commits}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// However often another client writes, the copy comes to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_ends_while_another_client_never_stops_writing() {
    let dir = temp_dir("never-stops");
    let waiting = waiting_in(&dir);
    let mut wrote = 0;
    // On a busy machine the other gets few turns before a copy ends, so one
    // copy follows another until it wrote often enough.
    for copy in 0.. {
        if wrote > 20 {
            break;
        }
        let path = dir.join(format!("copy-{copy}.sqlite"));
        std::fs::copy(&waiting, &path).expect("a copy of the new store");
        let (reactor, durable) = open(&path).await;
        // The page is asked for, so what it is found by is kept.
        reactor.device_read(newest()).await.expect("read");
        let over = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writing = {
            let (path, over) = (path.clone(), over.clone());
            std::thread::spawn(move || {
                let mut other = crate::persist::Store::open(&path, Default::default()).expect("open it too");
                let mut n = 0;
                while !over.load(std::sync::atomic::Ordering::Relaxed) {
                    other.write(|tx| tx.set_device_note("another", Some(&n.to_string()))).expect("a write");
                    n += 1;
                    // SQLite has no line for its lock: whoever waits for it
                    // asks again every 100 ms at most, and finds it taken
                    // each time if the other takes it back within
                    // microseconds. No client writes with no pause at all.
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                other.write(|tx| tx.set_device_note("another", None)).expect("the last write");
                n
            })
        };
        let bring = reactor.bring_older_rows_once(4, A_RUN);
        let brought = tokio::time::timeout(std::time::Duration::from_secs(120), bring).await;
        over.store(true, std::sync::atomic::Ordering::Relaxed);
        wrote += writing.join().expect("the other client");
        assert_eq!(brought.expect("the copy ends").expect("bring"), u64::from(NOTES));
        drop((reactor, durable));
        let found = tables(&path);
        for table in ["entity ", "id ", "scope ", "value ", "index "] {
            assert_eq!(found.iter().filter(|row| row.starts_with(table)).count(), NOTES as usize, "{table}");
        }
        assert!(!found.iter().any(|row| row.starts_with("note ")), "the copy is over");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// What a read costs while many writes wait
// ---------------------------------------------------------------------------

/// The board every write below names.
const BOARD: &str = "00000000-0000-4000-a000-000000000001";
/// Notes the board links to in the device's rows.
const LINKED: u32 = 300;
/// Writes that wait: each a note finished on the board, its draft deleted.
const WAITING: u32 = 200;

pub(super) fn note(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn a_note_finished(n: u32) -> serde_json::Value {
    let (note, draft) = (note(n), format!("00000000-0000-4000-9000-{n:012}"));
    json!([
        ["add-triple", note, "notes/id", note],
        ["add-triple", note, "notes/text", format!("note {n}")],
        ["add-triple", note, "notes/at", n],
        ["add-triple", BOARD, "boards/notes", note],
        ["add-triple", BOARD, "boards/count", n],
        ["delete-entity", draft, "drafts"],
    ])
}

/// An attribute as a catalog states it, by the id `space/name`.
pub(super) fn attribute(space: &str, name: &str, kind: &str, holds: &str) -> serde_json::Value {
    json!({"id": format!("{space}/{name}"), "value-type": kind, "cardinality": holds,
           "forward-identity": [format!("f-{space}-{name}"), space, name]})
}

pub(super) fn fact(attr: &str, value: serde_json::Value) -> crate::persist::device::Fact {
    crate::persist::device::Fact {
        attr: Arc::from(attr),
        value: instant_core::compact::SVal::from_value(&CoreValue::from_json(&value)),
        time: 7,
    }
}

/// A client with no server, whose host declares nothing, and its store.
async fn alone() -> (Reactor, Durable) {
    alone_keeping(KeptResults::default()).await
}

/// The same, that keeps no more answers than this.
pub(super) async fn alone_keeping(results: KeptResults) -> (Reactor, Durable) {
    let options = DurableOptions { results, ..DurableOptions::default() };
    let durable = Durable::in_memory(options).expect("open a store");
    let nowhere = ConnectionConfig::admin("app", "tok").with_ws_uri("ws://127.0.0.1:9/runtime/session");
    let reactor = Reactor::open(nowhere, ClientOptions::default(), durable.clone()).await.expect("open the client");
    (reactor, durable)
}

/// The same, whose host declared this catalog.
pub(super) async fn with_no_server(catalog: Vec<serde_json::Value>) -> (Reactor, Durable) {
    let (reactor, durable) = alone().await;
    reactor.declare_attrs(serde_json::from_value(json!(catalog)).expect("a catalog")).await;
    (reactor, durable)
}

/// A session opens, and says this is what the app has.
pub(super) fn hello(catalog: Vec<serde_json::Value>) -> ServerMessage {
    ServerMessage::InitOk {
        session_id: "a session".to_string(),
        client_id: None,
        user: None,
        auth: None,
        attrs: Some(json!(catalog)),
        attrs_hash: None,
    }
}

/// Boards that link to their notes, and drafts of notes.
fn of_boards_and_drafts() -> Vec<serde_json::Value> {
    let mut catalog: Vec<serde_json::Value> = Vec::new();
    for (space, names) in [("boards", ["id", "count"]), ("notes", ["id", "at"]), ("drafts", ["id", "text"])] {
        catalog.extend(names.map(|name| attribute(space, name, "blob", "one")));
    }
    catalog.push(attribute("notes", "text", "blob", "one"));
    let mut link = attribute("boards", "notes", "ref", "many");
    link["reverse-identity"] = json!(["r-boards-notes", "notes", "boards"]);
    catalog.push(link);
    catalog
}

/// A client with no server: a board of `LINKED` notes in its rows, and
/// `WAITING` writes no server has answered.
async fn with_many_waiting() -> (Reactor, Durable, Vec<String>) {
    let (reactor, durable) = with_no_server(of_boards_and_drafts()).await;

    let mut board = vec![fact("boards/id", json!(BOARD)), fact("boards/count", json!(0))];
    board.extend((0..LINKED).map(|n| fact("boards/notes", json!(note(n)))));
    let mut entities = vec![(Eid::of(BOARD), board)];
    entities.extend((0..LINKED).map(|n| {
        let id = note(n);
        (Eid::of(&id), vec![fact("notes/id", json!(id)), fact("notes/text", json!("held")), fact("notes/at", json!(n))])
    }));
    reactor.take_rows(entities).await.expect("the device's rows");
    let mut waiting = Vec::new();
    for n in LINKED..LINKED + WAITING {
        let write = reactor.enqueue_write(a_note_finished(n)).await.expect("a write that waits");
        waiting.push(write.event_id().to_string());
    }
    (reactor, durable, waiting)
}

/// The scopes a host keeps in step with, as it asks which entities each
/// holds now: pages of notes, the board with its notes, the drafts.
fn scopes() -> Vec<Scope> {
    use crate::persist::device::Follow;
    let mut all: Vec<Scope> = (1..=20)
        .map(|keep| {
            let order = Order { attr: "notes/at".to_string(), descending: true, one: true };
            Scope::of("notes").paged(Page { order: Some(order), keep: Some(keep), ..Page::default() })
        })
        .collect();
    all.push(Scope::of("boards"));
    all.push(Scope::of("boards").following(Follow::forward("boards/notes")));
    all.push(Scope::of("notes").following(Follow::reverse("boards/notes")));
    all.push(Scope::of("drafts"));
    all.into_iter().map(|scope| Scope { only_ids: true, ..scope }).collect()
}

/// What a host reads after a change: the entities it named, and which each
/// of its scopes holds now. With what the store's thread read for it, in
/// triples of the entities the writes are laid over.
async fn read_after(reactor: &Reactor, durable: &Durable, named: &[String]) -> (Rows, Vec<Rows>, u64) {
    durable.read(|_| Ok(instant_core::probe::reset())).await.expect("the store's thread");
    let entities = reactor.device_entities(named.to_vec(), Vec::new()).await.expect("read by ids");
    let mut held = Vec::new();
    for scope in scopes() {
        held.push(reactor.device_read(scope).await.expect("read a scope"));
    }
    let read = durable.read(|_| Ok(instant_core::probe::triples_read())).await.expect("the store's thread");
    (entities, held, read)
}

fn count_of(rows: &Rows, attr: &str) -> usize {
    rows.entities.iter().flat_map(|(_, facts)| facts.iter()).filter(|fact| &*fact.attr == attr).count()
}

/// The board's own triples, all told: what one look at it costs.
const THE_BOARD: u64 = (LINKED + WAITING + 3) as u64;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_write_is_laid_once_whatever_waits_and_however_many_scopes_are_read() {
    let (reactor, durable, _) = with_many_waiting().await;
    read_after(&reactor, &durable, &[BOARD.to_string()]).await;

    let last = LINKED + WAITING;
    reactor.enqueue_write(a_note_finished(last)).await.expect("one write more");
    let (named, held, read) = read_after(&reactor, &durable, &[BOARD.to_string(), note(last)]).await;
    assert_eq!(count_of(&named, "boards/notes") as u32, last + 1, "the board links to every note");
    assert!(held[0].entities.iter().any(|(id, _)| *id == Eid::of(&note(last))), "the newest note is in the page");
    assert!(
        read <= 10 * THE_BOARD,
        "one write more on a board of {THE_BOARD} triples, read by 24 scopes, cost {read} triples"
    );
}

/// A board whose count changes with every note while nothing is sent: the
/// sixtieth change is read for no more than the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_of_one_row_costs_the_same_however_many_of_its_changes_wait() {
    const LINKS: u32 = 600;
    let (reactor, durable) = with_no_server(of_boards_and_drafts()).await;
    let mut board = vec![fact("boards/id", json!(BOARD)), fact("boards/count", json!(0))];
    board.extend((0..LINKS).map(|n| fact("boards/notes", json!(note(n)))));
    reactor.take_rows(vec![(Eid::of(BOARD), board)]).await.expect("the device's rows");

    let mut cost = Vec::new();
    for n in 1..=60 {
        let change = json!([["add-triple", BOARD, "boards/count", n]]);
        reactor.enqueue_write(change).await.expect("a write that waits");
        let (named, _, read) = read_after(&reactor, &durable, &[BOARD.to_string()]).await;
        let facts = &named.entities[0].1;
        let count = facts.iter().find(|fact| &*fact.attr == "boards/count").expect("a count");
        assert_eq!(count.value.to_json(), json!(n), "the newest change is the one read");
        assert_eq!(count_of(&named, "boards/notes") as u32, LINKS);
        cost.push(read);
    }
    let twenty = |from: usize| cost[from..from + 20].iter().sum::<u64>();
    let (first, last) = (twenty(0), twenty(40));
    assert!(last * 10 <= first * 11, "twenty changes cost {first} triples, and twenty behind forty more cost {last}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_leaves_is_taken_off_what_it_named_and_nothing_else() {
    let (reactor, durable, waiting) = with_many_waiting().await;
    read_after(&reactor, &durable, &[BOARD.to_string()]).await;

    let one = &waiting[WAITING as usize / 2];
    let gone = note(LINKED + WAITING / 2);
    reactor.discard_waiting(std::slice::from_ref(one)).await.expect("taken back");
    let (named, held, read) = read_after(&reactor, &durable, &[BOARD.to_string(), gone.clone()]).await;
    assert_eq!(count_of(&named, "boards/notes") as u32, LINKED + WAITING - 1, "the board links to every other note");
    assert_eq!(named.gone, [Eid::of(&gone)]);
    assert!(held.iter().all(|rows| rows.entities.iter().all(|(id, _)| *id != Eid::of(&gone))), "no scope holds it");
    assert!(
        read <= 10 * THE_BOARD,
        "one write fewer on a board of {THE_BOARD} triples, read by 24 scopes, cost {read} triples"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reading_again_with_nothing_changed_lays_nothing() {
    let (reactor, durable, _) = with_many_waiting().await;
    let named = [BOARD.to_string(), note(LINKED)];
    let (first, ..) = read_after(&reactor, &durable, &named).await;
    let (again, _, read) = read_after(&reactor, &durable, &named).await;
    assert_eq!(read, 0, "nothing changed, and {read} triples were read to lay the writes again");
    // And a write's own values keep the times they were first shown with.
    assert_eq!(first.entities, again.entities);
}

/// Every session says the app's attributes, and they are seldom others than
/// the last one said.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_says_the_same_attributes_as_the_last_lays_nothing() {
    let (reactor, durable, _) = with_many_waiting().await;
    let named = [BOARD.to_string(), note(LINKED)];
    deliver(&reactor, hello(of_boards_and_drafts())).await;
    let (first, ..) = read_after(&reactor, &durable, &named).await;
    deliver(&reactor, hello(of_boards_and_drafts())).await;
    let (again, _, read) = read_after(&reactor, &durable, &named).await;
    assert_eq!(read, 0, "nothing changed, and {read} triples were read to lay the writes again");
    assert_eq!(first.entities, again.entities);
}

// ---------------------------------------------------------------------------
// What a host is told when a write no server has answered comes, or goes
// ---------------------------------------------------------------------------

const FOLDER: &str = "00000000-0000-4000-b000-000000000001";

/// Folders of boards, and notes that go when their board does.
fn of_folders() -> Vec<serde_json::Value> {
    let link = |space: &str, name: &str, holds: &str, back: &str| {
        let mut link = attribute(space, name, "ref", holds);
        link["reverse-identity"] = json!([format!("r-{space}-{name}"), "boards", back]);
        link
    };
    let mut owner = link("notes", "board", "one", "notes");
    owner["on-delete"] = json!("cascade");
    let mut catalog = vec![owner, link("folders", "boards", "many", "folders")];
    catalog.extend(
        [("folders", "id"), ("boards", "id"), ("notes", "id"), ("notes", "text"), ("notes", "key")]
            .map(|(space, name)| attribute(space, name, "blob", "one")),
    );
    catalog
}

/// ```text
///   folder ──boards──▶ board ◀──board── note 1     goes when its board does
///                                       note 2     stands alone
/// ```
async fn with_a_board_in_a_folder() -> (Reactor, Durable) {
    with_a_board_in_a_folder_of(of_folders()).await
}

async fn with_a_board_in_a_folder_of(declared: Vec<serde_json::Value>) -> (Reactor, Durable) {
    let (reactor, durable) = with_no_server(declared).await;
    let of_note = |n: u32| {
        let id = note(n);
        vec![
            fact("notes/id", json!(id)),
            fact("notes/text", json!("held")),
            fact("notes/key", json!(format!("k-{n}"))),
        ]
    };
    let mut pinned = of_note(1);
    pinned.push(fact("notes/board", json!(BOARD)));
    let rows = vec![
        (Eid::of(FOLDER), vec![fact("folders/id", json!(FOLDER)), fact("folders/boards", json!(BOARD))]),
        (Eid::of(BOARD), vec![fact("boards/id", json!(BOARD))]),
        (Eid::of(&note(1)), pinned),
        (Eid::of(&note(2)), of_note(2)),
    ];
    reactor.take_rows(rows).await.expect("the device's rows");
    reactor.take_device_changes().await;
    (reactor, durable)
}

/// The entities said to have changed since this was last asked, once the
/// store has done all it was sent.
async fn changed(reactor: &Reactor, durable: &Durable) -> Vec<String> {
    durable.read(|_| Ok(())).await.expect("the store's thread");
    let changed = reactor.take_device_changes().await;
    assert!(!changed.all, "so few are named");
    let named: std::collections::BTreeSet<String> = changed.ids.iter().filter_map(Eid::to_text).collect();
    named.into_iter().collect()
}

/// The folder, the board and both notes, as the device holds them.
async fn all_of_it(reactor: &Reactor) -> Rows {
    let ids = vec![FOLDER.to_string(), BOARD.to_string(), note(1), note(2)];
    reactor.device_entities(ids, Vec::new()).await.expect("read by ids")
}

/// What `attr` says of an entity, when it is held and says something.
fn said(rows: &Rows, id: &str, attr: &str) -> Option<serde_json::Value> {
    let (_, facts) = rows.entities.iter().find(|(held, _)| *held == Eid::of(id))?;
    Some(facts.iter().find(|fact| &*fact.attr == attr)?.value.to_json())
}

fn sorted(ids: &[&str]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    ids.sort();
    ids
}

/// A host draws again what it is told has changed. A delete names the board
/// alone, and takes the note on it and the folder's link with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_is_told_at_once_of_all_that_an_unanswered_delete_changes() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let before = all_of_it(&reactor).await;
    let touched = sorted(&[FOLDER, BOARD, &note(1)]);

    let delete = json!([["delete-entity", BOARD, "boards"]]);
    let gone = reactor.enqueue_write(delete).await.expect("held").event_id().to_string();
    assert_eq!(changed(&reactor, &durable).await, touched);
    let now = all_of_it(&reactor).await;
    assert_eq!(now.gone, [Eid::of(BOARD), Eid::of(&note(1))]);
    assert_eq!(said(&now, FOLDER, "folders/boards"), None, "the folder no longer lists it");
    assert_eq!(said(&now, &note(2), "notes/text"), Some(json!("held")));

    // Taken back, it is all as it was, and the host is told of the same.
    reactor.discard_waiting(&[gone]).await.expect("taken back");
    assert_eq!(changed(&reactor, &durable).await, touched);
    let after = all_of_it(&reactor).await;
    assert_eq!((after.entities, after.gone), (before.entities, before.gone));
}

/// A step may find its entity by a value it holds, and names no id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_finds_its_entity_by_a_value_is_told_and_shown_at_once() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let typed = json!([["add-triple", ["notes/key", "k-2"], "notes/text", "typed"]]);
    let write = reactor.enqueue_write(typed).await.expect("held").event_id().to_string();
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    let now = all_of_it(&reactor).await;
    assert_eq!(said(&now, &note(2), "notes/text"), Some(json!("typed")));
    assert_eq!(said(&now, &note(1), "notes/text"), Some(json!("held")));

    reactor.discard_waiting(&[write]).await.expect("taken back");
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/text"), Some(json!("held")));
}

/// A value of an attribute the catalog does not have is shown nowhere. The
/// write that makes the attribute brings it out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_that_waits_for_its_attribute_is_told_and_shown_when_a_write_makes_it() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let mood = "0d0d0d0d-0000-4000-8000-000000000001";
    reactor.enqueue_write(json!([["add-triple", note(2), mood, "calm"]])).await.expect("held");
    changed(&reactor, &durable).await;
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/mood"), None);

    let mut made = attribute("notes", "mood", "blob", "one");
    made["id"] = json!(mood);
    reactor.enqueue_write(json!([["add-attr", made]])).await.expect("held");
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/mood"), Some(json!("calm")));
}

/// A host may name a link from its far end, before any session has said the
/// link's own id. What changes is the row that holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_is_told_of_the_row_that_holds_a_link_named_from_its_far_end() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let pinned = json!([["add-triple", BOARD, "boards/notes", note(2)]]);
    let write = reactor.enqueue_named_as("pinned".into(), pinned, None, None).await.expect("held");
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/board"), Some(json!(BOARD)));

    reactor.discard_waiting(&[write.event_id().to_string()]).await.expect("taken back");
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/board"), None);
}

/// What a waiting delete takes with it goes by the links the app has. The
/// server says that notes go with their board, which this host never heard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_is_told_of_what_reads_differently_when_the_server_says_other_attributes() {
    let without_the_rule = || {
        let mut catalog = of_folders();
        catalog[0].as_object_mut().expect("a link").remove("on-delete");
        catalog
    };
    let said_with_rows = ServerMessage::RefreshOk {
        computations: None,
        attrs: Some(json!(of_folders())),
        attrs_hash: None,
        processed_tx_id: None,
        processed_isn: None,
    };
    for says_so in [hello(of_folders()), said_with_rows] {
        let (reactor, durable) = with_a_board_in_a_folder_of(without_the_rule()).await;
        reactor.enqueue_write(json!([["delete-entity", BOARD, "boards"]])).await.expect("held");
        assert_eq!(changed(&reactor, &durable).await, sorted(&[FOLDER, BOARD, &note(1)]));
        assert_eq!(all_of_it(&reactor).await.gone, [Eid::of(BOARD)]);

        deliver(&reactor, says_so).await;
        assert_eq!(changed(&reactor, &durable).await, [note(1)]);
        assert_eq!(all_of_it(&reactor).await.gone, [Eid::of(BOARD), Eid::of(&note(1))]);
    }
}

/// A server has attributes of its own, so its list is never empty. One that
/// is says nothing, as one that was left out does: what was known stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_of_no_attributes_takes_none_away() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    deliver(&reactor, hello(of_folders())).await;
    changed(&reactor, &durable).await;
    let said_with_rows = ServerMessage::RefreshOk {
        computations: None,
        attrs: Some(json!([])),
        attrs_hash: None,
        processed_tx_id: None,
        processed_isn: None,
    };
    for says_nothing in [said_with_rows, hello(Vec::new())] {
        deliver(&reactor, says_nothing).await;
        assert_eq!(changed(&reactor, &durable).await, Vec::<String>::new());
        let known = reactor.state.read().await.catalogs.server().map(|attrs| attrs.attrs.len());
        assert_eq!(known, Some(of_folders().len()));
    }
}

/// A write that names what neither the host nor the server ever said shows
/// nothing. A session that says it brings the write out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_named_what_nobody_knew_is_told_and_shown_once_a_session_says_it() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let calm = json!([["add-triple", note(2), "notes/mood", "calm"]]);
    reactor.enqueue_named_as("calm".into(), calm, None, None).await.expect("held");
    changed(&reactor, &durable).await;
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/mood"), None);

    let mut catalog = of_folders();
    let mut mood = attribute("notes", "mood", "blob", "one");
    mood["id"] = json!("the server's id for it");
    catalog.push(mood);
    deliver(&reactor, hello(catalog)).await;
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);
    assert_eq!(said(&all_of_it(&reactor).await, &note(2), "notes/mood"), Some(json!("calm")));
}

/// The server may hold a link at the other end than the host declares it.
/// Another row holds it then, and the host is told of both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_is_told_of_both_rows_when_the_server_holds_a_link_the_other_way_round() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    let pinned = json!([["add-triple", note(2), "notes/board", BOARD]]);
    reactor.enqueue_named_as("pinned".into(), pinned, None, None).await.expect("held");
    assert_eq!(changed(&reactor, &durable).await, [note(2)]);

    let mut catalog = of_folders();
    catalog[0] = attribute("boards", "notes", "ref", "many");
    catalog[0]["reverse-identity"] = json!(["r-boards-notes", "notes", "board"]);
    deliver(&reactor, hello(catalog)).await;
    assert_eq!(changed(&reactor, &durable).await, sorted(&[BOARD, &note(2)]));
    let now = all_of_it(&reactor).await;
    assert_eq!(said(&now, BOARD, "boards/notes"), Some(json!(note(2))));
    assert_eq!(said(&now, &note(2), "notes/board"), None);
}

/// A host that declares nothing knows no attribute until a session says
/// them, and shows nothing it wrote. All of it comes out then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_waits_is_told_and_shown_once_the_first_session_says_the_attributes() {
    let (reactor, durable) = alone().await;
    let named = json!([["add-triple", note(1), "notes/text", "by name"]]);
    reactor.enqueue_named_as("named".into(), named, None, None).await.expect("held");
    reactor.enqueue_write(json!([["add-triple", note(2), "an id", "by id"]])).await.expect("held");
    changed(&reactor, &durable).await;
    assert!(all_of_it(&reactor).await.entities.is_empty(), "no attribute is known");

    let mut catalog = of_folders();
    let mut mood = attribute("notes", "mood", "blob", "one");
    mood["id"] = json!("an id");
    catalog.push(mood);
    deliver(&reactor, hello(catalog)).await;
    assert_eq!(changed(&reactor, &durable).await, [note(1), note(2)]);
    let now = all_of_it(&reactor).await;
    assert_eq!(said(&now, &note(1), "notes/text"), Some(json!("by name")));
    assert_eq!(said(&now, &note(2), "notes/mood"), Some(json!("by id")));
}

/// A query's rows are shown before the store has written them. A host that
/// was shown them, and asks what changed on the device next, is told of them
/// whatever else the store is still at. With none on their way it does not
/// wait for what the store is at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_a_host_was_shown_are_among_the_changes_it_waits_for() {
    let (reactor, durable) = with_a_board_in_a_folder().await;
    deliver(&reactor, hello(of_folders())).await;
    let every_note = json!({"notes": {}});
    let shown = reactor.subscribe(every_note.clone()).await;
    changed(&reactor, &durable).await;

    let (let_go, busy) = std::sync::mpsc::channel::<()>();
    let at_something_else = durable.begin_read(move |_| {
        let _ = busy.recv();
        Ok(())
    });
    let at_once = tokio::time::timeout(std::time::Duration::from_secs(5), reactor.settled_device_changes()).await;
    assert!(at_once.expect("it waited for something else").expect("told").ids.is_empty());

    let rows = json!([{"data": {"datalog-result": {"join-rows": [[
        [note(2), "notes/id", note(2), 9], [note(2), "notes/text", "the server's", 9],
    ]]}}}]);
    let answer = ServerMessage::AddQueryOk {
        q: every_note,
        result: rows,
        processed_tx_id: Some(9),
        version: None,
        processed_isn: None,
    };
    deliver(&reactor, answer).await;
    let texts = shown.borrow().clone().into_data().expect("rows")["notes"][0]["text"].clone();
    assert_eq!(texts, json!("the server's"), "the host is shown them");
    assert!(reactor.take_device_changes().await.ids.is_empty(), "and the store has written nothing yet");

    let (told, _) = tokio::join!(reactor.settled_device_changes(), async { let_go.send(()) });
    assert_eq!(told.expect("told").ids, [Eid::of(&note(2))]);
    at_something_else.await.expect("the store goes on");
}
