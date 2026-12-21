//! What a host keeps in the client's store beside the rows: the record of
//! each stored file, the store's own free pages, and the writes held aside.
//!
//! ```text
//!   files          one record a file this device uploaded or holds a copy of
//!                  an older store's records come across: a few at the first
//!                  launch, more behind the client, the older file never written
//!   free pages     counted from the file's header; given back by one VACUUM
//!   held writes    listed oldest first, each with its body as it was stored;
//!                  one sent again or settled is no longer listed, and is kept
//! ```
//!
//! The Swift file here is made by the test with that client's tables.

use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::{
    bring_older_files, migrate_from_swift_sqlite, migrate_from_swift_sqlite_with, FileRecord, OpenOptions,
    PageLimit, Store, SwiftMigrationOptions,
};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};

#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::SWIFT_SCHEMA;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-host-records-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn record(id: &str, created_at_ms: i64, local_path: &str, byte_count: i64) -> FileRecord {
    FileRecord {
        app_id: "app".into(),
        id: id.into(),
        name: format!("{id}.m4a"),
        content_type: Some("audio/mp4".into()),
        byte_count,
        local_path: local_path.into(),
        owner_user_id: "user-1".into(),
        created_at_ms,
        updated_at_ms: created_at_ms + 1,
        remote_url: None,
    }
}

fn ids(files: &[FileRecord]) -> Vec<&str> {
    files.iter().map(|file| file.id.as_str()).collect()
}

#[test]
fn a_file_record_is_kept_read_listed_in_the_order_made_and_removed() {
    let mut store = Store::open_in_memory().unwrap();
    let (late, early, other) = (
        record("f-late", 300, "/files/app/f-late/f-late.m4a", 40),
        record("f-early", 100, "", 10),
        FileRecord { app_id: "another".into(), ..record("f-other", 200, "/x", 7) },
    );
    store
        .write(|tx| {
            tx.file_put(&late)?;
            tx.file_put(&early)?;
            tx.file_put(&other)
        })
        .unwrap();

    // One app's records, in the order they were made.
    let listed = store.read(|tx| tx.files("app")).unwrap();
    assert_eq!(listed, [early.clone(), late.clone()]);
    assert_eq!(store.read(|tx| tx.file("app", "f-late")).unwrap(), Some(late.clone()));
    assert_eq!(store.read(|tx| tx.file("app", "f-other")).unwrap(), None, "another app's file");

    // A few by id, and an id nothing is held of.
    let named = store
        .read(|tx| tx.files_named("app", &["f-late".into(), "f-missing".into(), "f-early".into()]))
        .unwrap();
    assert_eq!(ids(&named), ["f-early", "f-late"]);

    // The copies on this device: a record with no path is not one.
    let copies = store.read(|tx| tx.file_copies("app")).unwrap();
    assert_eq!((copies.count, copies.bytes), (1, 40));

    // A record written again replaces the one held.
    let moved = FileRecord { local_path: String::new(), updated_at_ms: 999, ..late.clone() };
    store.write(|tx| tx.file_put(&moved)).unwrap();
    assert_eq!(store.read(|tx| tx.file("app", "f-late")).unwrap(), Some(moved));
    assert_eq!(store.read(|tx| tx.file_copies("app")).unwrap().count, 0);

    assert!(store.write(|tx| tx.file_delete("app", "f-late")).unwrap());
    assert!(!store.write(|tx| tx.file_delete("app", "f-late")).unwrap(), "removed once");
    assert_eq!(ids(&store.read(|tx| tx.files("app")).unwrap()), ["f-early"]);
}

/// A Swift store that holds `files` file records and nothing else, with the
/// columns that client's table has. Everything is still in the log.
fn swift_store_with_files(dir: &Path, files: u32) -> (PathBuf, Connection) {
    let path = dir.join("swift.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer.execute_batch(SWIFT_SCHEMA).unwrap();
    for n in 1..=files {
        let (id, copy) = (format!("file-{n:04}"), if n % 2 == 0 { format!("/old/files/app/file-{n:04}/a.m4a") } else { String::new() });
        let json = format!(
            r#"{{"appID":"app","byteCount":{n},"contentType":"audio/mp4","createdAt":{{"milliseconds":{}}},"id":"{id}","localPath":"{copy}","name":"a.m4a","ownerUserID":"user-1","remoteURL":"https://files.example.test/{id}","updatedAt":{{"milliseconds":{}}}}}"#,
            1_000 + i64::from(n),
            2_000 + i64::from(n),
        );
        writer
            .execute("INSERT INTO instant_files (app_id, file_id, json) VALUES ('app', ?1, ?2)", params![id, json])
            .unwrap();
    }
    // A record this build cannot read, the last of them all, is left where it is.
    writer
        .execute("INSERT INTO instant_files (app_id, file_id, json) VALUES ('app', 'unreadable', 'not json')", [])
        .unwrap();
    (path, writer)
}

fn read_file(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_default()
}

fn log_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", path.display()))
}

#[test]
fn the_file_records_of_a_swift_store_come_across_at_the_first_launch() {
    let dir = temp_dir("files-at-once");
    let (swift, _writer) = swift_store_with_files(&dir, 3);
    let rust = dir.join("rust.sqlite");
    let (before, log_before) = (read_file(&swift), read_file(&log_of(&swift)));

    let receipt = migrate_from_swift_sqlite(&swift, &rust).expect("bring the store across");
    assert_eq!(receipt.files, 3);
    assert!(!receipt.older_files_waiting);
    assert!(!receipt.left_in_source.iter().any(|table| table == "instant_files"), "{:?}", receipt.left_in_source);

    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let files = store.read(|tx| tx.files("app")).unwrap();
    assert_eq!(ids(&files), ["file-0001", "file-0002", "file-0003"]);
    assert_eq!(
        files[1],
        FileRecord {
            app_id: "app".into(),
            id: "file-0002".into(),
            name: "a.m4a".into(),
            content_type: Some("audio/mp4".into()),
            byte_count: 2,
            local_path: "/old/files/app/file-0002/a.m4a".into(),
            owner_user_id: "user-1".into(),
            created_at_ms: 1_002,
            updated_at_ms: 2_002,
            remote_url: Some("https://files.example.test/file-0002".into()),
        }
    );
    assert_eq!(read_file(&swift), before, "the Swift file was written");
    assert_eq!(read_file(&log_of(&swift)), log_before, "the Swift file's log was written");
}

#[test]
fn more_file_records_than_a_launch_brings_come_behind_and_keep_what_the_device_did_since() {
    let dir = temp_dir("files-behind");
    let (swift, _writer) = swift_store_with_files(&dir, 7);
    let rust = dir.join("rust.sqlite");
    let (before, log_before) = (read_file(&swift), read_file(&log_of(&swift)));

    // A launch that brings three rows at most: the eight records wait.
    let receipt = migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 3 })
        .expect("bring the store across");
    assert_eq!(receipt.files, 0);
    assert!(receipt.older_files_waiting);

    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    assert!(store.read(|tx| tx.files("app")).unwrap().is_empty());

    let turn = bring_older_files(&mut store, 3).expect("a turn");
    assert_eq!((turn.records, turn.waiting), (3, true));
    assert_eq!(ids(&store.read(|tx| tx.files("app")).unwrap()), ["file-0001", "file-0002", "file-0003"]);

    // Meanwhile the device removes one record that has come and one that has
    // not, and writes one of its own under an id the older store also holds.
    let mine = record("file-0006", 9_000, "/new/files/app/file-0006/a.m4a", 66);
    store
        .write(|tx| {
            assert!(tx.file_delete("app", "file-0002")?);
            assert!(!tx.file_delete("app", "file-0005")?, "nothing held of it yet");
            tx.file_put(&mine)
        })
        .unwrap();

    // The store is closed mid-way: the next launch goes on from the fourth.
    drop(store);
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let turn = bring_older_files(&mut store, 3).expect("a turn after a relaunch");
    assert_eq!((turn.records, turn.waiting), (1, true), "the removed and the device's own are not written");
    let turn = bring_older_files(&mut store, 3).expect("the last turn");
    assert_eq!((turn.records, turn.waiting), (1, false), "the record that does not read is passed over");

    let files = store.read(|tx| tx.files("app")).unwrap();
    assert_eq!(ids(&files), ["file-0001", "file-0003", "file-0004", "file-0007", "file-0006"]);
    assert_eq!(files[4], mine, "the device's own record stands");

    let turn = bring_older_files(&mut store, 3).expect("a turn with nothing left");
    assert_eq!((turn.records, turn.waiting), (0, false));
    // A record removed after the last turn is removed, with nothing kept of it.
    assert!(store.write(|tx| tx.file_delete("app", "file-0001")).unwrap());

    assert_eq!(read_file(&swift), before, "the Swift file was written");
    assert_eq!(read_file(&log_of(&swift)), log_before, "the Swift file's log was written");
}

#[test]
fn file_records_come_in_the_order_they_are_kept_in_and_a_place_kept_by_row_starts_over() {
    let dir = temp_dir("files-in-order");
    let (swift, writer) = swift_store_with_files(&dir, 0);
    // Made in one order, kept in another.
    for (n, id) in ["file-c", "file-e", "file-a", "file-d", "file-b"].iter().enumerate() {
        writer
            .execute(
                "INSERT INTO instant_files (app_id, file_id, json) VALUES ('app', ?1, ?2)",
                rusqlite::params![
                    id,
                    serde_json::json!({
                        "name": "a.m4a", "byteCount": 1, "localPath": "", "ownerUserID": "user-1",
                        "createdAt": {"milliseconds": n}, "updatedAt": {"milliseconds": n},
                    })
                    .to_string()
                ],
            )
            .unwrap();
    }
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 1 })
        .expect("bring the store across");
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let held = |store: &mut Store| -> Vec<String> {
        let mut held: Vec<String> =
            store.read(|tx| tx.files("app")).unwrap().into_iter().map(|file| file.id).collect();
        held.sort();
        held
    };
    // The record that does not read is under the first key of all.
    bring_older_files(&mut store, 3).expect("a turn");
    assert_eq!(held(&mut store), ["file-a", "file-b"], "each turn fills the pages after the last one's");

    // A build that kept the row it stopped at left a number here.
    drop(store);
    Connection::open(&rust)
        .unwrap()
        .execute("UPDATE device_notes SET value = '4' WHERE key = 'older/files-cursor'", [])
        .unwrap();
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let turn = bring_older_files(&mut store, 3).expect("a turn from the start");
    assert_eq!((turn.records, turn.waiting), (0, true), "both are held");
    while bring_older_files(&mut store, 3).expect("a turn").waiting {}
    assert_eq!(held(&mut store), ["file-a", "file-b", "file-c", "file-d", "file-e"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn free_pages_are_counted_and_one_vacuum_gives_them_back() {
    let dir = temp_dir("vacuum");
    let path = dir.join("rust.sqlite");
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();

    // Records are written and removed: their pages are free, and still in the file.
    durable
        .run(|tx| {
            for n in 0..4_000 {
                tx.file_put(&record(&format!("f-{n:05}"), n, &"p".repeat(600), 1))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    durable
        .run(|tx| {
            for n in 0..4_000 {
                tx.file_delete("app", &format!("f-{n:05}"))?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let before = durable.file_pages().await.unwrap();
    assert!(before.page_size >= 512, "{before:?}");
    assert!(before.free_page_count > 100, "removed records leave free pages: {before:?}");
    assert!(before.page_count > before.free_page_count, "{before:?}");

    let after = durable.vacuum().await.unwrap();
    assert_eq!(after.free_page_count, 0, "{after:?}");
    assert!(after.page_count < before.page_count - before.free_page_count + 8, "{before:?} then {after:?}");
    assert_eq!(after, durable.file_pages().await.unwrap());

    // The store goes on as before.
    durable.run(|tx| tx.file_put(&record("f-after", 1, "", 1))).await.unwrap();
    assert_eq!(durable.read(|tx| tx.files("app")).await.unwrap().len(), 1);
}

#[test]
fn held_writes_are_listed_oldest_first_with_their_bodies_until_one_is_settled() {
    let dir = temp_dir("held");
    let swift = dir.join("swift.sqlite");
    let writer = Connection::open(&swift).unwrap();
    writer.execute_batch(SWIFT_SCHEMA).unwrap();
    writer
        .execute_batch(
            r#"
            INSERT INTO instant_outbox_quarantined
              (quarantine_id, mutation_id, reason, quarantined_at_ms, created_at_ms, status, json, outbox_row_json, resolution)
            VALUES
              (1, 'q-newer', 'no-preparation-receipt', 700, 600, 'failed', '{"id":"q-newer"}', '{"mutation_id":"q-newer"}', NULL),
              (2, 'q-older', 'no-preparation-receipt', 710, 500, 'pending', '{"id":"q-older"}', '{"mutation_id":"q-older"}', NULL),
              (3, 'q-done', 'no-preparation-receipt', 720, 400, 'pending', '{"id":"q-done"}', '{}', 'discarded');
            "#,
        )
        .unwrap();
    drop(writer);
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite(&swift, &rust).expect("bring the store across");

    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let limit = |n: u16| PageLimit::new(n).unwrap();
    assert_eq!(store.read(|tx| tx.quarantined_count()).unwrap(), 2);

    // By when each was made, with the body as that client stored it and the
    // row it was.
    let held = store.read(|tx| tx.held_aside_page(limit(10))).unwrap();
    assert_eq!(held.iter().map(|w| w.event_id.as_str()).collect::<Vec<_>>(), ["q-older", "q-newer"]);
    assert_eq!(held[0].body, br#"{"id":"q-older"}"#);
    assert_eq!(held[0].text.as_deref(), Some(r#"{"id":"q-older"}"#), "the body as text");
    assert_eq!((held[0].state.as_str(), held[0].created_at_ms, held[0].reason.as_str()), ("pending", 500, "no-preparation-receipt"));
    let row: serde_json::Value = serde_json::from_str(held[0].row.as_deref().expect("the row it was")).unwrap();
    assert_eq!(row["outbox_row_json"], r#"{"mutation_id":"q-older"}"#);
    assert_eq!(store.read(|tx| tx.held_aside_page(limit(1))).unwrap().len(), 1);
    assert_eq!(store.read(|tx| tx.held_aside("q-newer")).unwrap().map(|w| w.state), Some("failed".into()));
    assert!(store.read(|tx| tx.held_aside("q-done")).unwrap().is_none(), "settled where it came from");

    // One sent again is no longer held. Its row is kept, with what was done.
    assert!(store.write(|tx| tx.settle_held_aside("q-older", "sent-again")).unwrap());
    assert!(!store.write(|tx| tx.settle_held_aside("q-older", "sent-again")).unwrap(), "settled once");
    assert!(!store.write(|tx| tx.settle_held_aside("q-nobody", "sent-again")).unwrap());
    assert_eq!(store.read(|tx| tx.quarantined_count()).unwrap(), 1);
    let held = store.read(|tx| tx.held_aside_page(limit(10))).unwrap();
    assert_eq!(held.iter().map(|w| w.event_id.as_str()).collect::<Vec<_>>(), ["q-newer"]);
    assert!(store.read(|tx| tx.held_aside("q-older")).unwrap().is_none());
}
