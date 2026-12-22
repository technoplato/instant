//! An older store's rows brought behind a client, stopped part-way and gone
//! on with, and with writes of the host's sent meanwhile.

use std::path::{Path, PathBuf};

use rusqlite::Connection;
use serde_json::json;

use super::*;
use crate::connection::{ClientOptions, ConnectionConfig};
use crate::durable::{Durable, DurableOptions};
use crate::persist::page::{Order, Page};
use crate::persist::{migrate_from_swift_sqlite_with, SwiftMigrationOptions};

#[path = "../tests/support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::{text, SWIFT_SCHEMA};

fn temp_dir(name: &str) -> PathBuf {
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

async fn open(path: &Path) -> (Arc<Reactor>, Durable) {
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
    let (reactor, durable) = open(&waiting_in(&dir)).await;
    let client = reactor.clone();
    let bring = tokio::spawn(async move { client.bring_older_rows_once(4, A_RUN).await });
    let mut most = 0;
    let mut sent = 0;
    while !bring.is_finished() {
        let before = durable.metrics().commits;
        // As a host's write goes in: one job, and the caller waits for it.
        durable.run(|tx| tx.set_device_note("a write", Some("in"))).await.expect("a write");
        most = most.max(durable.metrics().commits - before);
        sent += 1;
        tokio::task::yield_now().await;
    }
    assert_eq!(bring.await.expect("the copy ran").expect("bring"), u64::from(NOTES));
    assert!(sent > 20, "{sent} writes were sent meanwhile");
    // The job that ran when it was sent, its own, and one more that began
    // before the count was read again.
    assert!(most <= 3, "a write waited for {most} commits");
    let _ = std::fs::remove_dir_all(&dir);
}
