//! The way back to the Swift client, and what tells an old copy of its file.
//!
//! ```text
//!   the Swift file ── copied ──▶ the store ── used ──▶ rows, writes, files, a sign-in
//!        │                                                      │
//!        │ used on its own since:                               │ handed back:
//!        ▼                                                      ▼
//!   the copy is put aside, whole, and made again     what is not as that file holds it
//! ```
//!
//! The Swift file is made by the test, with that client's tables and its
//! coding of a value, and is never written by anything under test.

mod support;

use instant_client::persist::{
    bring_older_rows, migrate_from_swift_sqlite, migrate_from_swift_sqlite_with, FileRecord, HandBack, HandedWrite,
    OpenOptions, Stands, Store, SwiftMigrationOptions, TAKING_BACK,
};
use instant_client::persist::device::{Rows, Scope};
use instant_client::Reactor;
use rusqlite::{params, Connection};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use support::*;

#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;
use line::*;

#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::{body, failure, insert, text, SWIFT_SCHEMA};

/// A device that has a Swift file and, once it was copied, a store beside it.
struct Device {
    folder: PathBuf,
    swift: Connection,
    home: Home,
}

impl Device {
    /// A Swift file that holds six todos, two writes no server has answered,
    /// three that one refused, two files and a sign-in. All of it is still in
    /// the file's log.
    async fn new(name: &str) -> Device {
        let folder = std::env::temp_dir().join(format!("instant-client-move-back-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        let swift = Connection::open(folder.join("app.sqlite")).unwrap();
        swift.pragma_update(None, "journal_mode", "WAL").unwrap();
        swift.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        swift.execute_batch(SWIFT_SCHEMA).unwrap();
        swift
            .execute_batch(
                r#"
                INSERT INTO instant_attributes VALUES
                  ('todos/id', '{"cardinality":"one","id":"todos/id","name":"id","namespace":"todos","primaryKey":true,"valueType":"string"}'),
                  ('todos/title', '{"cardinality":"one","id":"todos/title","name":"title","namespace":"todos","valueType":"string"}');
                INSERT INTO instant_auth_sessions VALUES
                  ('auth:app', '{"appID":"app","createdAt":{"milliseconds":1000},"email":"someone@example.test","imageURL":"https://example.test/me.png","isGuest":false,"refreshToken":"refresh-tok-1","type":"user","updatedAt":{"milliseconds":2000},"userID":"user-1"}', 5);
                INSERT INTO instant_local_ids VALUES ('instant.client', 'device-1');
                INSERT INTO instant_sync_metadata VALUES
                  ('sync.processed_transaction_id:app', '991', 1),
                  ('store_revision', '17', 1),
                  ('outbox_revision', '40', 1),
                  ('connection.state:app', '{"state":"open"}', 1);
                "#,
            )
            .unwrap();
        let home = Home::at(&folder.join("app.rust.sqlite")).await;
        let device = Device { folder, swift, home };
        for n in 1..=6 {
            device.swift_row(&format!("t{n}"), &format!("todo {n}"));
        }
        device.swift_write("s-refused", 5, "t4", "refused before", true);
        device.swift_write("s-again", 6, "t5", "refused, and sent again", true);
        device.swift_write("s-cleared", 7, "t6", "refused, and let go of", true);
        device.swift_write("s-taken", 10, "t2", "taken since", false);
        device.swift_write("s-late", 20, "bad-1", "refused since", false);
        for (id, copy) in [("file-1", "/old/file-1/a.m4a"), ("file-2", "/old/file-2/a.m4a")] {
            device.swift_file(id, copy);
        }
        device
    }

    fn swift_path(&self) -> PathBuf {
        self.folder.join("app.sqlite")
    }

    fn swift_row(&self, id: &str, title: &str) {
        for (attribute, value) in [("todos/id", text(id)), ("todos/title", text(title))] {
            self.swift
                .execute("INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', 1000)", params![id, attribute, value])
                .unwrap();
        }
    }

    fn swift_write(&self, id: &str, at_ms: i64, entity: &str, title: &str, failed: bool) {
        let refusal = "Permission denied: not perms-pass?";
        let extra = if failed { failure("permission-denied", refusal) } else { String::new() };
        self.swift
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, delivery_state, failure_message)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    id,
                    if failed { "failed" } else { "pending" },
                    at_ms,
                    failed.then_some("terminal"),
                    failed.then_some(refusal)
                ],
            )
            .unwrap();
        let operations = [insert(entity, "todos/id", &text(entity)), insert(entity, "todos/title", &text(title))];
        self.swift
            .execute(
                "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)",
                params![id, body(id, at_ms, &operations, &extra)],
            )
            .unwrap();
    }

    fn swift_file(&self, id: &str, copy: &str) {
        let json = json!({
            "appID": "app", "byteCount": 7, "contentType": "audio/mp4", "createdAt": {"milliseconds": 100},
            "id": id, "localPath": copy, "name": "a.m4a", "ownerUserID": "user-1", "updatedAt": {"milliseconds": 100},
        });
        self.swift
            .execute("INSERT INTO instant_files VALUES ('app', ?1, ?2)", params![id, json.to_string()])
            .unwrap();
    }

    /// The Swift client moves a counter with every change it makes.
    fn swift_counter(&self, key: &str, value: &str) {
        self.swift
            .execute("INSERT OR REPLACE INTO instant_sync_metadata VALUES (?1, ?2, 9)", params![key, value])
            .unwrap();
    }

    /// The Swift file and its log, as bytes.
    fn swift_bytes(&self) -> [Vec<u8>; 2] {
        ["", "-wal"].map(|end| std::fs::read(format!("{}{end}", self.swift_path().display())).unwrap_or_default())
    }

    fn copy(&self) -> instant_client::persist::SwiftMigration {
        migrate_from_swift_sqlite(self.swift_path(), &self.home.path).expect("bring the store across")
    }

    fn hand_back(&self) -> Option<HandBack> {
        HandBack::open(self.swift_path(), &self.home.path, "app", &self.home.origin()).expect("open the way back")
    }
}

/// The title of each entity, by id.
fn titles_of(rows: &Rows) -> BTreeMap<String, String> {
    rows.entities
        .iter()
        .map(|(id, facts)| {
            let title = facts.iter().find(|fact| &*fact.attr == "todos/title").map(|fact| fact.value.to_json());
            (id.to_text().unwrap_or_default(), title.and_then(|t| t.as_str().map(str::to_string)).unwrap_or_default())
        })
        .collect()
}

fn ids_of(rows: &Rows) -> Vec<String> {
    rows.entities.iter().filter_map(|(id, _)| id.to_text()).collect()
}

/// Each write by its id, how the Swift file holds it and where it stands.
fn told(writes: &[HandedWrite]) -> Vec<(&str, Option<&str>, Stands)> {
    writes.iter().map(|write| (write.event_id.as_str(), write.held_as.as_deref(), write.stands)).collect()
}

/// Wait until no write waits, and the store keeps `refused` refusals.
async fn settled(reactor: &Reactor, refused: u64) {
    eventually("every write is answered", async || {
        reactor.waiting(&[]).await.is_empty() && reactor.refused_counts().await.unwrap().total == refused
    })
    .await;
}

/// The id of the refusal kept under `event_id`.
async fn refusal(reactor: &Reactor, event_id: &str) -> i64 {
    reactor.refused_id(event_id).await.expect("ask").expect("it is held as refused")
}

fn recorded(id: &str, copy: &str) -> FileRecord {
    FileRecord {
        app_id: "app".into(),
        id: id.into(),
        name: "a.m4a".into(),
        content_type: Some("audio/mp4".into()),
        byte_count: 7,
        local_path: copy.into(),
        owner_user_id: "user-1".into(),
        created_at_ms: 100,
        updated_at_ms: 100,
        remote_url: None,
    }
}

// ---------------------------------------------------------------------------
// What is handed back
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_opened_and_not_used_holds_nothing_to_take_back() {
    let device = Device::new("not-used").await;
    let before = device.swift_bytes();
    let receipt = device.copy();
    assert_eq!((receipt.to_outbox, receipt.to_refused, receipt.older_entities, receipt.files), (2, 3, 6, 2));
    // A launch with no server: the two writes wait, as they did.
    let (reactor, _durable) = device.home.started().await;
    assert_eq!(waiting(&reactor).await, ["s-taken", "s-late"]);
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    assert!(!back.begun);
    assert_eq!(back.copy.migrated_at_ms, receipt.migrated_at_ms);
    assert_eq!(back.writes().unwrap(), []);
    let (rows, next) = back.rows(None, 1_000).unwrap();
    assert!(rows.entities.is_empty() && rows.gone.is_empty() && next.is_none(), "{rows:?}");
    assert_eq!(back.gone().unwrap(), []);
    let files = back.files("app", None, 100).unwrap();
    assert_eq!((files.changed, files.gone, files.after), (vec![], vec![], None));
    assert_eq!(back.local_ids().unwrap(), [("instant.client".to_string(), "device-1".to_string())]);
    // The sign-in, with the dates and the picture the Swift client keeps.
    let user: serde_json::Value = serde_json::from_str(&back.user().unwrap().expect("a user")).unwrap();
    assert_eq!(
        user,
        json!({
            "id": "user-1", "refresh_token": "refresh-tok-1", "email": "someone@example.test", "isGuest": false,
            "type": "user", "imageURL": "https://example.test/me.png", "createdAtMs": 1000, "updatedAtMs": 2000,
        })
    );
    assert_eq!(device.swift_bytes(), before, "the Swift file was written");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_the_device_did_since_the_copy_is_handed_back_and_nothing_else() {
    let device = Device::new("used").await;
    device.copy();
    let before = device.swift_bytes();
    let refused = {
        let mock = device.home.serve(Opts { refuse_writes_touching: Some("bad".into()), ..Opts::default() }).await;
        mock.put("todos", "t1", json!({"id": "t1", "title": "the server's newer title"}));
        mock.put("todos", "t7", json!({"id": "t7", "title": "the server's own"}));
        let (reactor, durable) = device.home.started().await;
        connected(&reactor).await;
        // The write that waited is taken, and one is refused.
        settled(&reactor, 4).await;
        let mut rows = todos(&reactor).await;
        shows(
            &mut rows,
            &[("t1", "the server's newer title"), ("t7", "the server's own")],
        )
        .await;

        // Of this device's own: one taken, one that deletes, one refused.
        write(&reactor, "t8", "made here").await;
        let gone = json!([["delete-entity", "t6", "todos"]]);
        reactor.enqueue_write(gone).await.expect("held");
        let refused = write(&reactor, "bad-2", "made here and refused").await;
        settled(&reactor, 5).await;
        reactor.discard_refused(refusal(&reactor, "s-cleared").await).await.expect("let go of it");
        durable
            .run(|tx| {
                tx.file_put(&recorded("file-3", "/new/file-3/a.m4a"))?;
                tx.file_put(&recorded("file-1", "/new/file-1/a.m4a"))?;
                tx.file_delete("app", "file-2")
            })
            .await
            .expect("the records of files");
        durable.flush().await.expect("flush");
        reactor.stop().await;
        mock.stop_listening().await;
        refused
    };
    // Then with no server: one that waits, and one sent again that waits.
    let (reactor, durable) = device.home.started().await;
    let last = write(&reactor, "t2", "made here and waits").await;
    reactor.send_again(refusal(&reactor, "s-again").await).await.expect("sent again").expect("it was held");
    durable.flush().await.expect("flush");
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let writes = back.writes().unwrap();
    assert_eq!(
        told(&writes),
        [
            (last.as_str(), None, Stands::Waiting),
            ("s-again", Some("failed"), Stands::Waiting),
            ("s-late", Some("pending"), Stands::Refused),
            (refused.as_str(), None, Stands::Refused),
            ("s-cleared", Some("failed"), Stands::Settled),
            ("s-taken", Some("pending"), Stands::Settled),
        ],
        "every write but the one refused before the copy, and refused still"
    );
    assert!(writes[0].created_at_ms > 0 && !writes[0].offered, "no server was there to be given it");

    // Each that waits or was refused is read as its host made it, and why.
    assert!(back.write("s-again").unwrap().expect("it waits").steps.contains("refused, and sent again"));
    assert!(back.write(&refused).unwrap().expect("it is kept").steps.contains("made here and refused"));
    let why = back.refusal("s-late").unwrap().expect("it was refused");
    assert_eq!((why.event_id.as_str(), why.message.as_str()), ("s-late", "Permission denied: not perms-pass?"));
    assert!(back.refusal("s-taken").unwrap().is_none() && back.write("s-taken").unwrap().is_none());

    // The rows: what changed, whole and the newest first, a part at a time.
    // Not what a waiting write says: that is laid over them by whoever has
    // the write.
    let mut titles = BTreeMap::new();
    let mut order = Vec::new();
    let mut before_this = None;
    loop {
        let (rows, next) = back.rows(before_this, 2).unwrap();
        assert!(rows.entities.len() <= 1, "two facts an entity, two a part");
        order.extend(ids_of(&rows));
        titles.extend(titles_of(&rows));
        let Some(next) = next else { break };
        before_this = Some(next);
    }
    let expected = [
        ("t1", "the server's newer title"),
        ("t2", "taken since"),
        ("t7", "the server's own"),
        ("t8", "made here"),
    ];
    assert_eq!(titles, expected.map(|(id, title)| (id.to_string(), title.to_string())).into());
    assert_eq!(order[..2], ["t8", "t7"], "the ones that came since are the newest");
    assert_eq!(back.gone().unwrap().iter().filter_map(|id| id.to_text()).collect::<Vec<_>>(), ["t6"]);

    // The same by name, for the entities a write needs first.
    let named = ["t3", "t6", "t8", "never"].map(instant_core::compact::Eid::of);
    let rows = back.named(&named).unwrap();
    assert_eq!(ids_of(&rows), ["t8"]);
    assert_eq!(rows.gone.iter().filter_map(|id| id.to_text()).collect::<Vec<_>>(), ["t6"]);

    // The files, a record at a time.
    let (mut changed, mut gone, mut after) = (Vec::new(), Vec::new(), None);
    loop {
        let part = back.files("app", after.as_deref(), 1).unwrap();
        changed.extend(part.changed);
        gone.extend(part.gone);
        after = part.after;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(changed, [recorded("file-1", "/new/file-1/a.m4a"), recorded("file-3", "/new/file-3/a.m4a")]);
    assert_eq!(gone, ["file-2"]);
    assert_eq!(device.swift_bytes(), before, "the Swift file was written");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_whose_rows_are_still_coming_hands_back_only_what_was_done_since() {
    let device = Device::new("still-coming").await;
    // One fact at the launch at most: every row, and every file, waits.
    let receipt = migrate_from_swift_sqlite_with(
        device.swift_path(),
        &device.home.path,
        None,
        SwiftMigrationOptions { rows_at_once: 1 },
    )
    .expect("bring the store across");
    assert!(receipt.older_rows_waiting && receipt.older_files_waiting);
    {
        let mock = device.home.serve(Opts { refuse_writes_touching: Some("bad".into()), ..Opts::default() }).await;
        let (reactor, durable) = device.home.started().await;
        connected(&reactor).await;
        settled(&reactor, 4).await;
        // Of an entity and of a file that have not come.
        reactor.enqueue_write(json!([["delete-entity", "t5", "todos"]])).await.expect("held");
        settled(&reactor, 4).await;
        durable.run(|tx| tx.file_delete("app", "file-2")).await.expect("removed");
        durable.flush().await.expect("flush");
        reactor.stop().await;
        mock.stop_listening().await;
    }
    // Two come; the rest are still to.
    let mut store = Store::open(&device.home.path, OpenOptions::default()).unwrap();
    assert!(bring_older_rows(&mut store, 4).expect("a turn").waiting);
    drop(store);

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let (rows, _) = back.rows(None, 1_000).unwrap();
    assert_eq!(titles_of(&rows), [("t2".to_string(), "taken since".to_string())].into());
    assert_eq!(back.gone().unwrap().iter().filter_map(|id| id.to_text()).collect::<Vec<_>>(), ["t5"]);
    let files = back.files("app", None, 100).unwrap();
    assert_eq!((files.changed, files.gone), (vec![], vec!["file-2".to_string()]), "one that has not come is not gone");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sign_out_since_the_copy_is_handed_back() {
    let device = Device::new("signed-out").await;
    device.copy();
    let (reactor, durable) = device.home.opened().await;
    reactor.set_stored_user(None, false).await.expect("sign out");
    let id = reactor.get_local_id("a name of this device's").await;
    durable.flush().await.expect("flush");
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    assert!(back.copy.signed_in);
    assert_eq!(back.user().unwrap(), None);
    assert!(back.local_ids().unwrap().contains(&("a name of this device's".to_string(), id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn there_is_nothing_to_take_back_from_no_store_or_from_one_no_swift_file_was_read_into() {
    let device = Device::new("none").await;
    assert!(device.hand_back().is_none(), "no store");
    assert!(!device.home.path.exists(), "and asking makes none");
    let (reactor, durable) = device.home.started().await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    assert!(device.hand_back().is_none(), "a store of its own");
}

// ---------------------------------------------------------------------------
// Whether the copy still stands
// ---------------------------------------------------------------------------

/// Everything the store at `path` has in its tables, as text.
fn tables(path: &Path) -> Vec<String> {
    let store = Connection::open(path).unwrap();
    let names: Vec<String> = store
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut all = Vec::new();
    for name in names {
        let mut read = store.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
        let columns = read.column_count();
        let mut rows = read.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let values: Vec<rusqlite::types::Value> = (0..columns).map(|at| row.get(at).unwrap()).collect();
            all.push(format!("{name} {values:?}"));
        }
    }
    all.sort();
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_the_swift_client_moved_past_is_put_aside_whole_and_the_copy_made_again() {
    let device = Device::new("moved-past").await;
    let first = device.copy();
    assert_eq!(first.set_aside, None);
    // As it was copied, a launch does nothing.
    let again = device.copy();
    assert!(again.already_migrated && again.set_aside.is_none() && !again.taking_back);

    // Writes of this store's own, one that is refused and one that waits.
    {
        let mock = device.home.serve(Opts { refuse_writes_touching: Some("bad".into()), ..Opts::default() }).await;
        let (reactor, _durable) = device.home.started().await;
        connected(&reactor).await;
        write(&reactor, "bad-2", "refused here").await;
        settled(&reactor, 5).await;
        reactor.stop().await;
        mock.stop_listening().await;
    }
    let (reactor, durable) = device.home.started().await;
    let waits = write(&reactor, "t9", "waits here").await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    device.home.closed().await;
    let was = tables(&device.home.path);

    // The host goes back to the Swift client, which knows nothing of that
    // store, and is used.
    device
        .swift
        .execute(
            "UPDATE instant_triples SET value_json = ?1 WHERE entity_id = 't1' AND attribute_id = 'todos/title'",
            [text("changed since")],
        )
        .unwrap();
    device.swift_row("t10", "made since");
    device.swift_counter("store_revision", "18");
    let before = device.swift_bytes();
    assert!(device.hand_back().is_none(), "the file is the newer of the two");

    let receipt = device.copy();
    assert!(!receipt.already_migrated);
    let aside = receipt.set_aside.clone().expect("the store was put aside");
    assert_eq!((aside.migrated_at_ms, aside.waiting, aside.refused), (first.migrated_at_ms, 1, 1));
    assert_eq!(aside.file, format!("app.{}.rust.sqlite", first.migrated_at_ms));
    let kept = device.folder.join(&aside.file);
    assert_eq!(std::fs::metadata(&kept).unwrap().len(), aside.bytes);
    assert_eq!(tables(&kept), was, "it is whole");

    // The new copy is of the file as it is now, with none of that store's.
    let mut store = Store::open(&device.home.path, OpenOptions::default()).unwrap();
    let rows = titles_of(&store.device_read(&Scope::of("todos")).unwrap());
    assert_eq!((rows["t1"].as_str(), rows["t10"].as_str(), rows.len()), ("changed since", "made since", 7));
    let line: Vec<String> = store.read(|tx| tx.load_outbox()).unwrap().into_iter().map(|row| row.event_id).collect();
    assert_eq!(line, ["s-taken", "s-late"]);
    assert!(!line.contains(&waits));
    drop(store);
    assert_eq!(device.swift_bytes(), before, "the Swift file was written");
    // And it stands, until that file is used again.
    assert!(device.copy().already_migrated);
    let stores = std::fs::read_dir(&device.folder).unwrap().flatten();
    assert_eq!(stores.filter(|file| file.file_name().to_string_lossy().ends_with(".rust.sqlite")).count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whatever_the_swift_client_did_to_its_file_counts_as_use() {
    let device = Device::new("counts-as-use").await;
    device.copy();
    let moved_on = |what: &str, change: &dyn Fn()| {
        assert!(device.copy().already_migrated, "{what}: until then the copy stands");
        change();
        assert!(device.hand_back_unbound().is_none(), "{what}: the file is the newer");
        let receipt = device.copy();
        assert!(!receipt.already_migrated && receipt.set_aside.is_some(), "{what}: the store is put aside");
    };
    moved_on("a write", &|| device.swift_counter("outbox_revision", "41"));
    moved_on("an answer", &|| device.swift_counter("sync.processed_transaction_id:app", "992"));
    moved_on("a counter that is new", &|| device.swift_counter("query_result_revision", "1"));
    moved_on("a sign-out", &|| {
        device.swift.execute("DELETE FROM instant_auth_sessions", []).unwrap();
    });
    // What it notes of its connection is not.
    device.swift_counter("connection.state:app", r#"{"state":"closed"}"#);
    assert!(device.copy().already_migrated);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_of_an_earlier_build_is_put_aside_as_that_build_left_it() {
    let device = Device::new("earlier-build").await;
    device.copy();
    // That build's schema, as far as opening it could tell.
    Connection::open(&device.home.path).unwrap().pragma_update(None, "user_version", 10).unwrap();
    device.swift_counter("store_revision", "18");
    let aside = device.copy().set_aside.expect("the store was put aside");
    let kept = Connection::open(device.folder.join(&aside.file)).unwrap();
    let version: i64 = kept.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    assert_eq!(version, 10, "bringing it up to date would be a second copy of all it holds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_back_that_was_begun_comes_first() {
    let device = Device::new("begun").await;
    let first = device.copy();
    // The Swift client says which store it is taking back, and then changes
    // its own file; the process ends there.
    device.swift_counter(TAKING_BACK, &first.migrated_at_ms.to_string());
    device.swift_counter("store_revision", "18");
    let was = tables(&device.home.path);
    let receipt = device.copy();
    assert!(receipt.taking_back && receipt.already_migrated && receipt.set_aside.is_none());
    assert_eq!(tables(&device.home.path), was);
    let back = device.hand_back_unbound().expect("it is still to be taken back");
    assert!(back.begun);
    drop(back);
    // Done, it says so by taking the mark away: the file is the newer now.
    device.swift.execute("DELETE FROM instant_sync_metadata WHERE key = ?1", [TAKING_BACK]).unwrap();
    assert!(device.hand_back_unbound().is_none());
    assert!(device.copy().set_aside.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swift_file_that_is_gone_or_does_not_read_was_not_used() {
    let device = Device::new("file-gone").await;
    device.copy();
    let path = device.swift_path();
    let Device { folder, swift, home } = device;
    drop(swift);
    std::fs::rename(&path, folder.join("elsewhere.sqlite")).unwrap();
    let copy = || migrate_from_swift_sqlite(&path, &home.path).expect("the copy stands");
    assert!(copy().already_migrated);
    std::fs::write(&path, b"not a database, and long enough to be read as one: it is refused by its first bytes").unwrap();
    assert!(copy().already_migrated);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_go_on_coming_after_the_folder_both_files_lie_in_has_moved() {
    let device = Device::new("folder-moved").await;
    let receipt = migrate_from_swift_sqlite_with(
        device.swift_path(),
        &device.home.path,
        None,
        SwiftMigrationOptions { rows_at_once: 1 },
    )
    .expect("bring the store across");
    assert!(receipt.older_rows_waiting && receipt.older_files_waiting);
    // An app that is updated finds its folder under another name.
    let moved = device.folder.with_extension("moved");
    let _ = std::fs::remove_dir_all(&moved);
    std::fs::rename(&device.folder, &moved).unwrap();
    let mut store = Store::open(moved.join("app.rust.sqlite"), OpenOptions::default()).unwrap();
    while bring_older_rows(&mut store, 4).expect("a turn").waiting {}
    while instant_client::persist::bring_older_files(&mut store, 4).expect("a turn").waiting {}
    assert_eq!(titles_of(&store.device_read(&Scope::of("todos")).unwrap()).len(), 6);
    assert_eq!(store.read(|tx| tx.files("app")).unwrap().len(), 2);
}

impl Device {
    /// [`Device::hand_back`], of a store no client has been on: it is not
    /// bound to an app yet.
    fn hand_back_unbound(&self) -> Option<HandBack> {
        HandBack::open(self.swift_path(), &self.home.path, "app", "http://nobody").expect("open the way back")
    }
}
