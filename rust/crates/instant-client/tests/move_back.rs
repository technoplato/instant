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
    bring_older_rows, migrate_from_swift_sqlite, migrate_from_swift_sqlite_with, swift_operations_rows, FileRecord,
    HandBack, HandedWrite, OpenOptions, Stands, Store, SwiftMigrationOptions, TAKING_BACK,
};
use instant_client::persist::device::{Rows, Scope};
use instant_client::Reactor;
use instant_core::attrs::InstantDBAttr;
use instant_core::compact::Eid;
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
use swift_store::{body, failure, insert, retract, rollback, text, SWIFT_SCHEMA};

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
            .execute_batch("ALTER TABLE instant_outbox ADD COLUMN delivery_started INTEGER NOT NULL DEFAULT 1")
            .unwrap();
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
                "INSERT INTO instant_outbox
                   (mutation_id, status, created_at_ms, delivery_state, failure_message, delivery_started)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    id,
                    if failed { "failed" } else { "pending" },
                    at_ms,
                    failed.then_some("terminal"),
                    failed.then_some(refusal),
                    // No server was given the ones that wait.
                    failed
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

    /// A write the Swift client set aside, and nothing was done with since.
    fn swift_held_aside(&self, id: &str, entity: &str, title: &str) {
        let operations = [insert(entity, "todos/id", &text(entity)), insert(entity, "todos/title", &text(title))];
        self.swift
            .execute(
                "INSERT INTO instant_outbox_quarantined
                   (mutation_id, reason, quarantined_at_ms, created_at_ms, status, json, outbox_row_json)
                 VALUES (?1, 'no-preparation-receipt', 700, 30, 'pending', ?2, '{}')",
                params![id, body(id, 30, &operations, "")],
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

    /// The last answer the Swift client had to a query: one todo.
    fn swift_answer(&self, query: &str, todo: &str) {
        let result = "INSERT INTO instant_live_query_results (query_key, triple_count, updated_at_ms, json)
                      VALUES (?1, 1, 100, '{}')";
        self.swift.execute(result, [query]).unwrap();
        self.swift
            .execute(
                "INSERT INTO instant_live_query_triples VALUES (?1, ?2, 'todos/id', ?3)",
                params![self.swift.last_insert_rowid(), todo, text(todo)],
            )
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

fn text_of(ids: &[Eid]) -> Vec<String> {
    ids.iter().filter_map(Eid::to_text).collect()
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
    assert_eq!(back.mark, receipt.migrated_at_ms.to_string());
    assert!(!back.all() && back.answers().unwrap().is_empty());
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
        // This server answers as of before that write: the screen shows it.
        let mut rows = todos(&reactor).await;
        shows(
            &mut rows,
            &[("t1", "the server's newer title"), ("t2", "taken since"), ("t7", "the server's own")],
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
                // Let go of, and recorded again.
                tx.file_delete("app", "file-1")?;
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
    assert_eq!(text_of(&back.gone().unwrap()), ["t6"]);

    // By name, for the entities a write stands on: each as the server left
    // it, changed or not.
    let named = ["t2", "t3", "t6", "t8", "never"].map(Eid::of);
    let rows = back.entities(&named).unwrap();
    let expected = [("t2", "taken since"), ("t3", "todo 3"), ("t8", "made here")];
    assert_eq!(titles_of(&rows), expected.map(|(id, title)| (id.to_string(), title.to_string())).into());
    assert_eq!(text_of(&rows.gone), ["t6", "never"]);

    // The server's names of things, which that client may not have met.
    let attributes = back.attributes().unwrap();
    let known = |name: &str| {
        attributes.iter().any(|attribute| {
            let attribute: serde_json::Value = serde_json::from_str(attribute).unwrap();
            let identity = &attribute["forward-identity"];
            format!("{}/{}", identity[1].as_str().unwrap(), identity[2].as_str().unwrap()) == name
        })
    };
    assert!(known("todos/title") && known("notes/title"), "{attributes:?}");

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

/// A host puts a row into the store that it has from the server by a way of
/// its own. The Swift file knows nothing of it, and is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_the_host_had_by_itself_is_handed_back() {
    let device = Device::new("by-itself").await;
    device.copy();
    let (reactor, durable) = device.home.started().await;
    let titled = |id: &str, title: &str| insert(id, "todos/title", &text(title));
    let stated = format!("[{},{}]", titled("t3", "long ago"), titled("t9", "out of a file"));
    let taken = reactor.take_rows(swift_operations_rows(&stated).expect("two rows")).await.expect("taken");
    assert_eq!(text_of(&taken), ["t9"], "the store has t3");
    durable.flush().await.expect("flush");
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let (rows, next) = back.rows(None, 1_000).unwrap();
    assert_eq!(titles_of(&rows), BTreeMap::from([("t9".to_string(), "out of a file".to_string())]));
    assert!(next.is_none() && back.gone().unwrap().is_empty());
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
    assert_eq!(text_of(&back.gone().unwrap()), ["t5"]);
    // One that has not come is read where it still is.
    let named = ["t1", "t2", "t5"].map(Eid::of);
    let rows = back.entities(&named).unwrap();
    let expected = [("t1", "todo 1"), ("t2", "taken since")];
    assert_eq!(titles_of(&rows), expected.map(|(id, title)| (id.to_string(), title.to_string())).into());
    assert_eq!(text_of(&rows.gone), ["t5"]);
    let files = back.files("app", None, 100).unwrap();
    assert_eq!((files.changed, files.gone), (vec![], vec!["file-2".to_string()]), "one that has not come is not gone");
}

/// The Swift client keeps a write's values in its rows, and beside the write
/// how to take them out again. What it lays its writes over is asked for by
/// name, and is what the server left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entity_is_given_as_the_server_left_it_whatever_waits_on_it() {
    for rows_at_once in [1_000, 1] {
        let device = Device::new(&format!("as-the-server-left-it-{rows_at_once}")).await;
        // The write of t2 that waits is in the rows already.
        let changed = |from: &str, to: &str| {
            let sql = "UPDATE instant_triples SET value_json = ?2 WHERE entity_id = 't2' AND value_json = ?1";
            assert_eq!(device.swift.execute(sql, params![text(from), text(to)]).unwrap(), 1);
        };
        changed("todo 2", "taken since");
        let undo = [
            retract("t2", "todos/title", &text("taken since")),
            insert("t2", "todos/title", &text("todo 2")),
        ];
        let made = [
            insert("t2", "todos/id", &text("t2")),
            insert("t2", "todos/title", &text("taken since")),
        ];
        device
            .swift
            .execute(
                "UPDATE instant_outbox_bodies SET json = ?1 WHERE mutation_id = 's-taken'",
                [body("s-taken", 10, &made, &rollback("s-taken", &undo))],
            )
            .unwrap();
        migrate_from_swift_sqlite_with(
            device.swift_path(),
            &device.home.path,
            None,
            SwiftMigrationOptions { rows_at_once },
        )
        .expect("bring the store across");
        let mut back = device.hand_back_unbound().expect("the store is the newer of the two");
        let rows = back.entities(&[Eid::of("t2")]).unwrap();
        assert_eq!(titles_of(&rows), [("t2".to_string(), "todo 2".to_string())].into(), "{rows_at_once} at once");
    }
}

/// The Swift client lays the whole line over the rows it is given: so it is
/// told every entity a waiting write names, and what a delete takes with it,
/// which no write names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_entity_a_waiting_write_touches_is_told() {
    let device = Device::new("touched").await;
    let id = |n: u32| format!("00000000-0000-4000-8000-{n:012}");
    // Note 2 goes when note 1 does. Note 3 links to the one and note 4 to
    // the other, so each loses a link; note 5 links to neither.
    let link = |to: u32| format!(r#"{{"ref":{{"_0":"{}"}}}}"#, id(to));
    let rows = [
        (1, "notes/title", text("deleted")),
        (2, "notes/owner", link(1)),
        (3, "notes/links", link(1)),
        (4, "notes/links", link(2)),
        (5, "notes/links", link(4)),
    ];
    for (n, attribute, value) in rows {
        let sql = "INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', 1000)";
        device.swift.execute(sql, params![id(n), attribute, value]).unwrap();
    }
    let declared: Vec<InstantDBAttr> = [("links", "linkedFrom", None), ("owner", "owned", Some("cascade"))]
        .map(|(label, back, on_delete)| {
            let attribute = json!({
                "id": format!("a-notes-{label}"), "value-type": "ref", "cardinality": "many",
                "unique?": false, "index?": false, "on-delete": on_delete,
                "forward-identity": [format!("f-notes-{label}"), "notes", label],
                "reverse-identity": [format!("r-notes-{label}"), "notes", back],
            });
            serde_json::from_value(attribute).unwrap()
        })
        .to_vec();
    device.copy();
    let (reactor, durable) = device.home.started().await;
    reactor.enqueue_write(json!([["delete-entity", id(1), "notes"]])).await.expect("held");
    write(&reactor, "t9", "made here").await;
    durable.flush().await.expect("flush");
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let mut touched = |declared| {
        let mut ids = text_of(&back.touched(declared).unwrap());
        ids.sort();
        ids
    };
    // Those of the Swift file's own waiting writes are among them.
    let named = [id(1), "bad-1".into(), "t2".into(), "t9".into()];
    assert_eq!(touched(Vec::new()), named, "no server has stated a link");
    let all = [id(1), id(2), id(3), id(4), "bad-1".into(), "t2".into(), "t9".into()];
    assert_eq!(touched(declared), all);
}

/// A server may have been given a write the Swift file holds as never sent:
/// that client must know, or it would let another write take its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_still_waits_is_told_once_a_server_may_have_been_given_it() {
    let device = Device::new("given").await;
    device.copy();
    let mock = device.home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, durable) = device.home.started().await;
    connected(&reactor).await;
    // One goes at a time, and the disk is told of the whole line before it.
    eventually("the server has the first", async || sent(&mock).len() == 1).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    mock.stop_listening().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let writes = back.writes().unwrap();
    assert_eq!(
        told(&writes),
        [("s-taken", Some("pending"), Stands::Waiting), ("s-late", Some("pending"), Stands::Waiting)]
    );
    assert!(writes.iter().all(|write| write.offered), "{writes:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_done_with_a_write_held_aside_is_told() {
    let device = Device::new("held-aside").await;
    for id in ["a-let-go", "a-again", "a-still"] {
        device.swift_held_aside(id, "t3", "held aside");
    }
    device.copy();
    let (reactor, durable) = device.home.opened().await;
    durable
        .run(|tx| {
            tx.settle_held_aside("a-let-go", "discarded")?;
            tx.settle_held_aside("a-again", "sent-again")
        })
        .await
        .expect("what was done with them");
    reactor
        .enqueue_named_as("a-again".to_string(), titled("t3", "held aside"), None, None)
        .await
        .expect("sent again");
    durable.flush().await.expect("flush");
    reactor.stop().await;

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let writes = back.writes().unwrap();
    let told: Vec<_> = writes
        .iter()
        .map(|write| (write.event_id.as_str(), write.held_as.as_deref(), write.stands, write.resolution.as_deref()))
        .collect();
    assert_eq!(
        told,
        [
            ("a-again", Some("quarantined"), Stands::Waiting, Some("sent-again")),
            ("a-let-go", Some("quarantined"), Stands::Settled, Some("discarded")),
        ],
        "and nothing of the one that is held aside still"
    );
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
    assert!(back.copy.as_ref().is_some_and(|copy| copy.signed_in));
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
    assert!(device.hand_back().is_none(), "the file is not the one it was made from");
}

/// What the Swift client shows at a launch is the last answer to each of the
/// queries it was asked last: those that came while it was away are given to
/// it, or it would show the ones it had. One it kept itself and nobody asked
/// for since is not: this store knows no more of it than what it held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_answer_to_every_query_is_handed_back() {
    let device = Device::new("answers").await;
    device.swift_answer(r#"{"todos":{}}"#, "t3");
    device.swift_answer(r#"{"todos":{"$":{"where":{"title":"todo 1"}}}}"#, "t1");
    device.copy();
    assert_eq!(device.hand_back().expect("it is as it was copied").answers().unwrap(), []);
    let mock = device.home.serve(Opts { hold_transacts: true, ..Opts::default() }).await;
    mock.put("todos", "t1", json!({"id": "t1", "title": "first"}));
    mock.put("todos", "t7", json!({"id": "t7", "title": "the server's own"}));
    mock.put("notes", "n1", json!({"id": "n1", "title": "a note"}));
    let (reactor, durable) = device.home.started().await;
    connected(&reactor).await;
    let mut notes = reactor.subscribe(json!({"notes": {}})).await;
    let answered = |state: &instant_client::QueryState| matches!(state, instant_client::QueryState::Data(data) if data.from_server());
    tokio::time::timeout(SOON, notes.wait_for(answered)).await.expect("an answer").expect("it lives");
    let mut rows = todos(&reactor).await;
    // The writes that wait are shown over the server's answer, and are not in it.
    let waiting = [("bad-1", "refused since"), ("t2", "taken since")];
    shows(&mut rows, &[waiting[0], ("t1", "first"), waiting[1], ("t7", "the server's own")]).await;
    // The answer changes, and one of its rows goes.
    mock.put("todos", "t1", json!({"id": "t1", "title": "second"}));
    mock.delete("todos", "t7");
    mock.send(Ctl::Refresh { only: vec!["todos".into()] });
    shows(&mut rows, &[waiting[0], ("t1", "second"), waiting[1]]).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    mock.stop_listening().await;
    drop((rows, notes, reactor, durable));
    device.home.closed().await;
    let changed = |sql: &str| Connection::open(&device.home.path).unwrap().execute(sql, []).unwrap();
    assert_eq!(changed(r#"UPDATE queries SET page_info = '{"notes":{}}' WHERE query LIKE '%notes%'"#), 1);

    let mut back = device.hand_back().expect("the store is the newer of the two");
    let answers = back.answers().unwrap();
    let queries: Vec<serde_json::Value> =
        answers.iter().map(|answer| serde_json::from_str(&answer.query).unwrap()).collect();
    assert_eq!(queries, [json!({"todos": {}}), json!({"notes": {}})], "the one used last is first");
    assert!(answers.iter().all(|answer| answer.used_at_ms > 0));
    assert_eq!(answers[1].page_info.as_deref(), Some(r#"{"notes":{}}"#));
    let rows = back.answer(&answers[0].key).unwrap().expect("it is kept");
    assert_eq!(titles_of(&rows), [("t1".to_string(), "second".to_string())].into());
    let (_, facts) = &rows.entities[0];
    let named: Vec<&str> = facts.iter().map(|fact| &*fact.attr).collect();
    assert_eq!(named, ["todos/id", "todos/title"]);
    assert!(facts.iter().all(|fact| fact.time > 0), "{facts:?}");
    let rows = back.answer(&answers[1].key).unwrap().expect("it is kept");
    assert_eq!(ids_of(&rows), ["n1"]);
    assert!(back.answer("no such query").unwrap().is_none());
    drop(back);

    // A count is a number and no rows: the Swift client keeps none.
    assert_eq!(changed("UPDATE queries SET aggregate = '{\"count\":1}' WHERE query LIKE '%notes%'"), 1);
    assert_eq!(device.hand_back().expect("it is the newer").answers().unwrap().len(), 1);
}

/// A device whose first launch was on this client never had a Swift file:
/// what it holds is nowhere else, its sign-in and its waiting writes too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_that_never_had_a_swift_file_is_handed_back_whole() {
    let device = Device::new("whole").await;
    let swift = device.folder.join("none.sqlite");
    let open = || HandBack::open(&swift, &device.home.path, "app", &device.home.origin()).expect("open the way back");
    assert!(open().is_none(), "no store");
    let (reactor, durable) = device.home.opened().await;
    durable.flush().await.expect("flush");
    drop((reactor, durable));
    device.home.closed().await;
    assert!(open().is_none(), "a store that holds nothing");

    let (refused, waits) = {
        let mock = device.home.serve(Opts { refuse_writes_touching: Some("bad".into()), ..Opts::default() }).await;
        mock.put("todos", "t1", json!({"id": "t1", "title": "the server's"}));
        let (reactor, durable) = device.home.started().await;
        connected(&reactor).await;
        let mut rows = todos(&reactor).await;
        shows(&mut rows, &[("t1", "the server's")]).await;
        write(&reactor, "t2", "made here").await;
        let refused = write(&reactor, "bad-1", "made here and refused").await;
        settled(&reactor, 1).await;
        durable.run(|tx| tx.file_put(&recorded("file-1", "/new/file-1/a.m4a"))).await.expect("a file");
        reactor.set_stored_user(Some(json!({"id": "user-1", "refresh_token": "tok"})), false).await.expect("sign in");
        reactor.stop().await;
        mock.stop_listening().await;
        drop((rows, reactor, durable));
        let (reactor, durable) = device.home.started().await;
        let waits = write(&reactor, "t3", "made here and waits").await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
        (refused, waits)
    };
    device.home.closed().await;

    let whole = |back: &mut HandBack| {
        assert!(back.all() && back.copy.is_none());
        let writes = back.writes().unwrap();
        assert_eq!(told(&writes), [(waits.as_str(), None, Stands::Waiting), (refused.as_str(), None, Stands::Refused)]);
        let (rows, next) = back.rows(None, 1_000).unwrap();
        let expected = [("t1", "the server's"), ("t2", "made here")];
        assert_eq!(titles_of(&rows), expected.map(|(id, title)| (id.to_string(), title.to_string())).into());
        assert!(next.is_none() && back.gone().unwrap().is_empty());
        assert_eq!(text_of(&back.touched(Vec::new()).unwrap()), ["t3"]);
        let files = back.files("app", None, 100).unwrap();
        assert_eq!((files.changed, files.gone), (vec![recorded("file-1", "/new/file-1/a.m4a")], vec![]));
        assert!(back.user().unwrap().expect("signed in").contains("user-1"));
        assert_eq!(back.answers().unwrap().len(), 1);
    };
    let mut back = open().expect("all it holds is to be taken back");
    assert!(!back.begun);
    whole(&mut back);
    let (mark, taken) = (back.mark.clone(), back.taken());
    drop(back);

    // The Swift client makes its file, and ends before it writes in it.
    for made in ["", "PRAGMA journal_mode = WAL"] {
        std::fs::write(&swift, []).unwrap();
        Connection::open(&swift).unwrap().execute_batch(made).unwrap();
        let mut back = open().expect("it is still to be taken back");
        assert!(!back.begun);
        whole(&mut back);
        drop(back);
        std::fs::remove_file(&swift).unwrap();
    }

    // It makes the file again, says so in it, and ends there.
    device.swift.execute("VACUUM INTO ?1", [swift.to_str().unwrap()]).unwrap();
    let file = Connection::open(&swift).unwrap();
    let says = |mark: &str| {
        let sql = "INSERT OR REPLACE INTO instant_sync_metadata VALUES (?1, ?2, 9)";
        assert_eq!(file.execute(sql, [TAKING_BACK, mark]).unwrap(), 1);
    };
    says(&mark);
    let mut back = open().expect("it is still to be taken back");
    assert!(back.begun);
    whole(&mut back);
    drop(back);
    // The host is back on this client before that was done: it goes on.
    let copy = || migrate_from_swift_sqlite(&swift, &device.home.path).expect("look at the file");
    let receipt = copy();
    assert!(receipt.already_migrated && receipt.taking_back && receipt.set_aside.is_none());

    // Done, the file is the newer of the two, and the store is put aside
    // when the host comes back to this client.
    says(&taken);
    assert!(open().is_none());
    let receipt = copy();
    let aside = receipt.set_aside.expect("the store was put aside");
    assert_eq!((aside.waiting, aside.refused), (0, 0), "its writes are in the file");
    assert!(device.folder.join(&aside.file).exists());
    assert_eq!((receipt.to_outbox, receipt.to_refused), (2, 3), "and the file was copied");
    // The mark stays in the file, and says nothing of the new copy.
    assert!(copy().already_migrated);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_whose_swift_file_is_gone_is_handed_back_whole() {
    for (rows_at_once, made_again) in [(1_000, false), (1, false), (1_000, true)] {
        let device = Device::new(&format!("whole-gone-{rows_at_once}-{made_again}")).await;
        let options = SwiftMigrationOptions { rows_at_once };
        migrate_from_swift_sqlite_with(device.swift_path(), &device.home.path, None, options).expect("copy");
        let Device { folder, swift, home } = device;
        drop(swift);
        std::fs::remove_file(folder.join("app.sqlite")).unwrap();
        if made_again {
            let made = Connection::open(folder.join("app.sqlite")).unwrap();
            made.execute_batch("PRAGMA journal_mode = WAL").unwrap();
        }
        let open = || HandBack::open(folder.join("app.sqlite"), &home.path, "app", "http://nobody").expect("open");
        let mut back = open().expect("what it holds is nowhere else");
        assert!(back.all());
        let writes = back.writes().unwrap();
        assert_eq!(writes.iter().filter(|write| write.stands == Stands::Waiting).count(), 2);
        assert_eq!(writes.iter().filter(|write| write.stands == Stands::Refused).count(), 3);
        assert!(writes.iter().all(|write| write.held_as.is_none()), "no file holds them: {writes:?}");
        // The rows and files that had not come went with the file.
        let (rows, _) = back.rows(None, 1_000).unwrap();
        let files = back.files("app", None, 100).unwrap().changed;
        let come = if rows_at_once == 1 { (0, 0) } else { (6, 2) };
        assert_eq!((rows.entities.len(), files.len()), come, "{rows_at_once} at once");
        let missing = back.entities(&[Eid::of("t1")]).unwrap().gone.len();
        assert_eq!(missing, usize::from(come.0 == 0));
        assert!(back.user().unwrap().expect("signed in").contains("refresh-tok-1"));
    }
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

/// One write made over the store with no server there: it waits.
async fn waits_here(device: &Device, entity: &str) {
    let (reactor, durable) = device.home.started().await;
    write(&reactor, entity, "waits here").await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    device.home.closed().await;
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
    let taken = back.taken();
    drop(back);
    // Done, it says so in the place of the mark: the file is the newer now.
    device.swift_counter(TAKING_BACK, &taken);
    assert!(device.hand_back_unbound().is_none());
    assert!(device.copy().set_aside.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_taken_back_is_said_of_one_copy_and_no_other() {
    let device = Device::new("taken-once").await;
    device.copy();
    waits_here(&device, "t9").await;
    // Taken back whole: the write that waited there is in the file too.
    device.swift_counter(TAKING_BACK, &device.hand_back().expect("to be taken back").taken());
    device.swift_counter("store_revision", "18");
    let aside = device.copy().set_aside.expect("the store was put aside");
    assert_eq!((aside.waiting, aside.refused), (0, 0));

    // The next copy is used too, and this time the file goes on without what
    // it holds: the note of the first time says nothing of it.
    waits_here(&device, "t10").await;
    device.swift_counter("store_revision", "19");
    assert!(device.hand_back().is_none());
    let aside = device.copy().set_aside.expect("the store was put aside");
    assert_eq!((aside.waiting, aside.refused), (1, 0), "a write that is nowhere else is told");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_that_is_open_somewhere_else_is_not_put_aside() {
    let device = Device::new("open-elsewhere").await;
    device.copy();
    let was = tables(&device.home.path);
    // Another client of this process has it, and does nothing with it now.
    let other = Connection::open(&device.home.path).unwrap();
    let _: i64 = other.query_row("SELECT COUNT(*) FROM meta", [], |r| r.get(0)).unwrap();
    device.swift_counter("store_revision", "18");
    let copy = || migrate_from_swift_sqlite(device.swift_path(), &device.home.path);
    let why = copy().expect_err("the other client would go on writing in the file put aside");
    assert!(why.to_string().contains("open somewhere else"), "{why}");
    // What that client writes is still in the store.
    other.execute("INSERT INTO meta (key, value) VALUES ('of the other client', '1')", []).unwrap();
    other.execute("DELETE FROM meta WHERE key = 'of the other client'", []).unwrap();
    assert_eq!(tables(&device.home.path), was);
    drop(other);
    assert!(copy().expect("nobody else has it").set_aside.is_some());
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

/// A device that is still locked, say: which of the two files is the newer is
/// not known, so neither is gone on from.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_that_cannot_be_read_now_is_asked_again_at_the_next_launch() {
    use std::os::unix::fs::PermissionsExt;
    let device = Device::new("file-sealed").await;
    device.copy();
    waits_here(&device, "t9").await;
    let (swift, rust) = (device.swift_path(), device.home.path.clone());
    // A file this process has open is handed out again without the disk being
    // asked. At a launch nobody has it open.
    let Device { swift: client, home, folder: _folder } = device;
    drop(client);
    let sealed = |path: &Path, sealed: bool| {
        let mode = if sealed { 0o000 } else { 0o644 };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let launch = || migrate_from_swift_sqlite(&swift, &rust);
    let launch_back = || HandBack::open(&swift, &rust, "app", &home.origin());
    let was = tables(&rust);
    for file in [&swift, &rust] {
        sealed(file, true);
        for why in [launch().err(), launch_back().err()] {
            let why = why.expect("one of the two did not say how it stands").to_string();
            assert!(why.contains("unable to open database file"), "{why}");
        }
        sealed(file, false);
        assert!(launch().expect("both read").already_migrated);
        assert_eq!(tables(&rust), was);
    }
    assert!(launch_back().expect("both read").is_some(), "what waits there is still the newer word");
    // The other client went on alone since: that is seen, not guessed.
    Connection::open(&swift)
        .unwrap()
        .execute("INSERT OR REPLACE INTO instant_sync_metadata VALUES ('store_revision', '18', 9)", [])
        .unwrap();
    sealed(&swift, true);
    assert!(launch().is_err());
    sealed(&swift, false);
    assert!(launch().expect("both read").set_aside.is_some());
}

/// One that stays shut must not keep an app from opening for good.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swift_file_that_stays_shut_stops_three_launches_in_a_row_and_no_more() {
    use std::os::unix::fs::PermissionsExt;
    let device = Device::new("file-shut").await;
    device.copy();
    let (swift, rust) = (device.swift_path(), device.home.path.clone());
    let Device { swift: client, home: _home, folder: _folder } = device;
    drop(client);
    let was = tables(&rust);
    let mode = |mode| std::fs::set_permissions(&swift, std::fs::Permissions::from_mode(mode)).unwrap();
    let launch = || migrate_from_swift_sqlite(&swift, &rust);
    // The second time as the first: a launch that reads the file begins the count again.
    for _ in 0..2 {
        mode(0o000);
        for at in 1..=3 {
            assert!(launch().is_err(), "launch {at}");
        }
        for _ in 0..2 {
            let gone_on = launch().expect("the store is gone on from as it is");
            assert!(gone_on.already_migrated && gone_on.set_aside.is_none());
        }
        mode(0o644);
        assert!(launch().expect("both read").already_migrated);
        assert_eq!(tables(&rust), was);
    }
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
