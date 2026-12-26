//! How the store's file is set up: the page size a new file gets, and the
//! SQLite settings each kind of durability runs with.
//!
//! `Durability::Normal` is what Apple's own SQLite gives a WAL file, which is
//! what the Swift client's store runs on: pages of 4,096 bytes, commits
//! synced at checkpoints, a checkpoint every 4,000 pages that asks the drive
//! itself to write, a page cache of 2 MiB and a 10 s wait for a lock. A store
//! opened that way does the disk work that store does, so the two can be
//! compared.

use instant_client::durable::{Durability, Durable, DurableOptions};
use instant_client::persist::{
    OpenOptions, QueryMeta, Settings, Store, CACHE_KIB, CHECKPOINT_PAGES, PAGE_SIZE,
};
use std::path::PathBuf;

fn temp_file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-settings-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn open(path: &PathBuf, durability: Durability) -> Store {
    Store::open(
        path,
        OpenOptions {
            durability,
            ..OpenOptions::default()
        },
    )
    .expect("open the store")
}

fn settings(store: &mut Store) -> Settings {
    store.read(|tx| tx.settings()).expect("read the settings")
}

#[test]
fn normal_durability_is_apples_sqlite_setting_for_setting() {
    let path = temp_file("normal");
    let mut store = open(&path, Durability::Normal);
    assert_eq!(
        settings(&mut store),
        Settings {
            page_size: 4096,
            journal_mode: "wal".into(),
            // NORMAL: a commit is not synced; a checkpoint is.
            synchronous: 1,
            // And the checkpoint's sync asks the drive to write what it holds.
            checkpoint_fullfsync: true,
            wal_autocheckpoint: 4000,
            // Negative is KiB: 2 MiB.
            cache_size: -2048,
            // Memory.
            temp_store: 2,
            busy_timeout_ms: 10_000,
            foreign_keys: true,
        }
    );
    assert_eq!((PAGE_SIZE, CHECKPOINT_PAGES, CACHE_KIB), (4096, 4000, 2048));
}

#[test]
fn full_durability_syncs_every_commit_and_is_the_default() {
    let path = temp_file("full");
    let mut store = Store::open(&path, OpenOptions::default()).expect("open");
    let full = settings(&mut store);
    // FULL: every commit is synced before it returns. What a checkpoint asks
    // of the drive is as the SQLite it runs on was built: Apple's asks it to
    // write what it holds, the one compiled in here does not.
    assert_eq!(full.synchronous, 2);
    // Everything else is the same file and the same cache either way.
    assert_eq!(
        (full.page_size, full.journal_mode.as_str(), full.wal_autocheckpoint, full.cache_size, full.busy_timeout_ms),
        (4096, "wal", 4000, -2048, 10_000)
    );
}

#[tokio::test]
async fn the_clients_store_is_full_unless_asked_and_says_what_it_runs_with() {
    assert_eq!(DurableOptions::default().durability, Durability::Full);
    let durable = Durable::open(temp_file("client-default"), DurableOptions::default()).unwrap();
    assert_eq!(durable.settings().await.unwrap().synchronous, 2);

    let like_swift = Durable::open(
        temp_file("client-normal"),
        DurableOptions {
            durability: Durability::Normal,
            ..DurableOptions::default()
        },
    )
    .unwrap();
    let settings = like_swift.settings().await.unwrap();
    assert_eq!((settings.synchronous, settings.checkpoint_fullfsync), (1, true));

    // A store in memory has pages of the same size and no log to checkpoint.
    let in_memory = Durable::in_memory(DurableOptions::default()).unwrap();
    let settings = in_memory.settings().await.unwrap();
    assert_eq!((settings.page_size, settings.journal_mode.as_str()), (4096, "memory"));
}

#[test]
fn a_file_made_with_other_pages_keeps_them_and_is_read_and_written_as_ever() {
    let path = temp_file("pages-8k");
    {
        // A file as a build before this one made it: larger pages, already
        // in WAL mode.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", 8192).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.execute_batch("CREATE TABLE made_before (x); DROP TABLE made_before;").unwrap();
    }
    let mut store = open(&path, Durability::Full);
    assert_eq!(settings(&mut store).page_size, 8192);
    store
        .write(|tx| {
            tx.enqueue(&instant_client::persist::NewWrite {
                event_id: "kept",
                steps: "[]",
                slots: &[],
            })
        })
        .unwrap();
    drop(store);
    let mut store = open(&path, Durability::Normal);
    assert_eq!(settings(&mut store).page_size, 8192);
    assert_eq!(store.read(|tx| tx.load_outbox()).unwrap().len(), 1);
}

#[test]
fn an_entity_of_two_kilobytes_is_read_from_one_page() {
    // A transcript line with its word timings is a kilobyte or two. In a
    // table that is its own index a row over about 1,000 bytes would keep
    // most of itself on a page of its own, beside the page that holds its
    // key: two pages read for each entity. In an ordinary one it lies whole,
    // two to a page.
    const ENTITIES: usize = 400;
    const BYTES_EACH: usize = 1800;
    let path = temp_file("wide-rows");
    let mut store = open(&path, Durability::Normal);
    let meta = QueryMeta {
        query: "{}".into(),
        version: Some(1),
        processed_tx_id: None,
        whole_tx_id: None,
        page_info: None,
        aggregate: None,
    };
    let rows: Vec<([u8; 16], Vec<u8>)> = (0..ENTITIES)
        .map(|n| ((n as u128).to_be_bytes(), vec![b'x'; BYTES_EACH]))
        .collect();
    let empty: i64 = pages(&path);
    store
        .write(|tx| tx.save_query("wide", &meta, rows.iter().map(|(e, data)| (&e[..], &data[..]))))
        .unwrap();
    let used = pages(&path) - empty;
    // Two rows of 1,816 bytes fit a page of 4,096, and one page finds a few
    // hundred of those. A page of its own for each would be 400 and more.
    assert!(
        (used as usize) <= ENTITIES / 2 + 10,
        "{ENTITIES} entities of {BYTES_EACH} bytes took {used} pages"
    );
    println!("MEASURED {ENTITIES} entities of {BYTES_EACH} bytes: {used} pages of {PAGE_SIZE} bytes");
}

/// How many pages the file holds, as another connection sees it.
fn pages(path: &PathBuf) -> i64 {
    let conn = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap()
}
