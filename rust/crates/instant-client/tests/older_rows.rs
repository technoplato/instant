//! The rows the Swift client held of the server's answers, brought into the
//! device's one copy of every entity.
//!
//! The Swift client kept every row any query brought in one table, and read
//! it with no query open. A device that changes engines must read the same
//! rows at its next launch, before any server has answered:
//!
//! ```text
//!   instant_attributes ─▶ kept whole, at the first launch, whatever the size
//!   instant_triples    ─▶ a store of up to 50,000: at the first launch
//!                         a larger one: behind, a turn at a time, from where
//!                         the last turn stopped; the launch does not wait
//! ```
//!
//! The Swift file here is made by the test with that client's tables and its
//! coding of a value.

mod support;

use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::device::{Follow, Rows, Scope};
use instant_client::persist::{
    bring_older_rows, migrate_from_swift_sqlite, migrate_from_swift_sqlite_with, OpenOptions, Store,
    SwiftMigrationOptions,
};
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::*;

#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::SWIFT_SCHEMA;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-older-rows-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn note(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

/// A link the server gave an id of its own: the Swift client keeps a fact
/// under the id, and the catalog says what it is called.
const LINKS: &str = "0b0b0b0b-0000-4000-8000-000000000001";

/// A Swift store that holds `notes` notes of the server's, three facts each,
/// and nothing in its outbox. Everything is still in the log.
fn swift_store_of(dir: &Path, notes: u32) -> (PathBuf, Connection) {
    let path = dir.join("swift.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer.execute_batch(SWIFT_SCHEMA).unwrap();
    writer
        .execute_batch(&format!(
            r#"
            INSERT INTO instant_attributes VALUES
              ('notes/id', '{{"cardinality":"one","id":"notes/id","name":"id","namespace":"notes","primaryKey":true,"valueType":"string"}}'),
              ('notes/title', '{{"cardinality":"one","id":"notes/title","name":"title","namespace":"notes","valueType":"string"}}'),
              ('notes/n', '{{"cardinality":"one","id":"notes/n","name":"n","namespace":"notes","valueType":"number"}}'),
              ('notes/done', '{{"cardinality":"one","id":"notes/done","name":"done","namespace":"notes","valueType":"boolean"}}'),
              ('notes/at', '{{"cardinality":"one","id":"notes/at","name":"at","namespace":"notes","valueType":"date"}}'),
              ('notes/meta', '{{"cardinality":"one","id":"notes/meta","name":"meta","namespace":"notes","valueType":"json"}}'),
              ('notes/tags', '{{"cardinality":"many","id":"notes/tags","name":"tags","namespace":"notes","valueType":"string"}}'),
              ('{LINKS}', '{{"cardinality":"many","forwardIdentity":"notes/links","id":"{LINKS}","linkNamespace":"notes","name":"links","namespace":"notes","reverseIdentity":"notes/linkedFrom","valueType":"ref"}}'),
              ('broken', 'not json');
            "#
        ))
        .unwrap();
    for n in 1..=notes {
        let id = note(n);
        for (attribute, value) in [
            ("notes/id", format!(r#"{{"string":{{"_0":"{id}"}}}}"#)),
            ("notes/title", format!(r#"{{"string":{{"_0":"note {n}"}}}}"#)),
            ("notes/n", format!(r#"{{"number":{{"_0":{n}.5}}}}"#)),
        ] {
            writer
                .execute(
                    "INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', ?4)",
                    rusqlite::params![id, attribute, value, 1_000 + i64::from(n)],
                )
                .unwrap();
        }
    }
    (path, writer)
}

fn read_file(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_default()
}

fn log_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", path.display()))
}

/// Every value an entity holds of each attribute, by entity then attribute.
fn held(rows: &Rows) -> BTreeMap<String, BTreeMap<String, Vec<Value>>> {
    let mut all = BTreeMap::new();
    for (id, facts) in &rows.entities {
        let entity: &mut BTreeMap<String, Vec<Value>> = all.entry(id.to_text().unwrap_or_default()).or_default();
        for fact in facts {
            entity.entry(fact.attr.to_string()).or_default().push(fact.value.to_json());
        }
    }
    all
}

fn titles(rows: &Rows) -> Vec<String> {
    held(rows)
        .values()
        .filter_map(|entity| entity.get("notes/title")?.first()?.as_str().map(str::to_string))
        .collect()
}

// ---------------------------------------------------------------------------
// A store small enough to bring at the first launch
// ---------------------------------------------------------------------------

#[test]
fn the_rows_a_swift_store_held_are_read_with_no_query_open_each_value_as_the_server_states_it() {
    let dir = temp_dir("small");
    let (swift, writer) = swift_store_of(&dir, 2);
    let (one, two) = (note(1), note(2));
    // Every kind of value the Swift client codes, on the first note.
    writer
        .execute_batch(&format!(
            r#"
            INSERT INTO instant_triples VALUES
              ('{one}', 'notes/done', '{{"bool":{{"_0":true}}}}', '12', 7),
              ('{one}', 'notes/at', '{{"date":{{"_0":788918400}}}}', '12', 7),
              ('{one}', 'notes/meta', '{{"json":{{"_0":{{"object":{{"_0":{{"a":{{"array":{{"_0":[{{"number":{{"_0":1}}}},{{"string":{{"_0":"x"}}}}]}}}}}}}}}}}}}}', '12', 7),
              ('{one}', 'notes/tags', '{{"string":{{"_0":"a"}}}}', '12', 7),
              ('{one}', 'notes/tags', '{{"string":{{"_0":"b"}}}}', '12', 7),
              ('{one}', '{LINKS}', '{{"ref":{{"_0":"{two}"}}}}', '12', 7),
              ('{one}', 'notes/extra', '{{"string":{{"_0":"kept by its own name"}}}}', '12', 7),
              ('{one}', 'mystery', '{{"string":{{"_0":"no name to keep it under"}}}}', '12', 7),
              ('{one}', 'notes/empty', '{{"null":{{}}}}', '12', 7);
            "#
        ))
        .unwrap();
    let rust = dir.join("rust.sqlite");

    let receipt = migrate_from_swift_sqlite(&swift, &rust).expect("bring the store across");
    assert_eq!(receipt.attributes, 9, "every attribute row is kept, the unreadable one too");
    assert_eq!(receipt.older_entities, 2);
    assert!(!receipt.older_rows_waiting, "a small store is brought whole at the first launch");

    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let rows = store.device_read(&Scope::of("notes")).expect("read the device");
    let all = held(&rows);
    assert_eq!(all.keys().cloned().collect::<Vec<_>>(), [one.clone(), two.clone()]);
    let first = &all[&one];
    assert_eq!(first["notes/id"], [json!(one)]);
    assert_eq!(first["notes/title"], [json!("note 1")]);
    assert_eq!(first["notes/n"], [json!(1.5)]);
    assert_eq!(first["notes/done"], [json!(true)]);
    // A date as the Swift client sends one to the server.
    assert_eq!(first["notes/at"], [json!("2026-01-01T00:00:00.000Z")]);
    assert_eq!(first["notes/meta"], [json!({"a": [1, "x"]})]);
    assert_eq!(first["notes/tags"], [json!("a"), json!("b")]);
    // The link is kept by what the catalog calls it, not by the server's id.
    assert_eq!(first["notes/links"], [json!(two)]);
    assert_eq!(first["notes/extra"], [json!("kept by its own name")]);
    assert_eq!(first["notes/empty"], [json!(null)]);
    assert!(!first.contains_key("mystery") && !first.contains_key(LINKS));

    // When the server made a fact comes with it.
    let (_, facts) = rows.entities.iter().find(|(id, _)| id.to_text().as_deref() == Some(one.as_str())).unwrap();
    assert_eq!(facts.iter().find(|fact| &*fact.attr == "notes/title").map(|fact| fact.time), Some(1_001));

    // Read by a value, and across the link from either end.
    let by_title = store.device_read(&Scope::of("notes").with("notes/links", json!(two))).unwrap();
    assert_eq!(titles(&by_title), ["note 1"]);
    let linked = store
        .device_read(&Scope::of("notes").with("notes/id", json!(one)).following(Follow::forward("notes/links")))
        .unwrap();
    assert_eq!(titles(&linked), ["note 1", "note 2"]);
    let linking = store
        .device_read(&Scope::of("notes").with("notes/id", json!(two)).following(Follow::reverse("notes/links")))
        .unwrap();
    assert_eq!(titles(&linking), ["note 1", "note 2"]);
}

// ---------------------------------------------------------------------------
// A store too large to bring at the first launch
// ---------------------------------------------------------------------------

#[test]
fn a_store_too_large_to_bring_at_once_opens_at_once_and_is_brought_a_turn_at_a_time() {
    let dir = temp_dir("large");
    let (swift, _writer) = swift_store_of(&dir, 3);
    let rust = dir.join("rust.sqlite");
    let (before, log_before) = (read_file(&swift), read_file(&log_of(&swift)));

    // Nine facts, and a launch that brings four at most.
    let receipt = migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 4 })
        .expect("bring the store across");
    assert_eq!(receipt.attributes, 9);
    assert_eq!(receipt.older_entities, 0);
    assert!(receipt.older_rows_waiting);

    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    assert!(store.device_read(&Scope::of("notes")).unwrap().entities.is_empty());

    // A turn of four facts reads the first note whole and one fact of the
    // second: only a whole entity is written.
    let turn = bring_older_rows(&mut store, 4).expect("a turn");
    assert_eq!((turn.entities, turn.waiting), (1, true));
    assert_eq!(titles(&store.device_read(&Scope::of("notes")).unwrap()), ["note 1"]);

    // The store is closed mid-way: the next launch goes on from the second.
    drop(store);
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let turn = bring_older_rows(&mut store, 4).expect("a turn after a relaunch");
    assert_eq!((turn.entities, turn.waiting), (1, true));
    let turn = bring_older_rows(&mut store, 4).expect("the last turn");
    assert_eq!((turn.entities, turn.waiting), (1, false));
    assert_eq!(titles(&store.device_read(&Scope::of("notes")).unwrap()), ["note 1", "note 2", "note 3"]);

    // Nothing is left to bring, and asking again reads nothing.
    let turn = bring_older_rows(&mut store, 4).expect("a turn with nothing left");
    assert_eq!((turn.entities, turn.waiting), (0, false));

    // The Swift file and its log are the bytes they were.
    assert_eq!(read_file(&swift), before, "the Swift file was written");
    assert_eq!(read_file(&log_of(&swift)), log_before, "the Swift file's log was written");
}

#[test]
fn an_entity_of_more_facts_than_a_turn_reads_is_brought_whole() {
    let dir = temp_dir("wide");
    let (swift, _writer) = swift_store_of(&dir, 2);
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 1 }).unwrap();
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();

    // Three facts an entity, two a turn.
    let turn = bring_older_rows(&mut store, 2).unwrap();
    assert_eq!((turn.entities, turn.waiting), (1, true));
    let all = held(&store.device_read(&Scope::of("notes")).unwrap());
    assert_eq!(all[&note(1)].len(), 3, "the first note has every fact: {all:?}");
    while bring_older_rows(&mut store, 2).unwrap().waiting {}
    assert_eq!(held(&store.device_read(&Scope::of("notes")).unwrap()).len(), 2);
}

// ---------------------------------------------------------------------------
// Behind a running client
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_brings_the_rest_behind_and_keeps_what_the_server_said_since() {
    let dir = temp_dir("client");
    let (swift, _writer) = swift_store_of(&dir, 40);
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 10 }).unwrap();

    // The server holds the first note under a newer title, and the client
    // asks for it before the older rows are brought.
    let mock = Mock::start(Opts::default()).await;
    mock.put("notes", &note(1), json!({"title": "the server's newer title"}));
    let durable = Durable::open(&rust, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let options = ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60));
    let reactor = Reactor::open(cfg, options, durable.clone()).await.expect("open the client");
    reactor.start().await.expect("start");
    let mut notes = reactor.subscribe(json!({"notes": {}})).await;
    let answered = |state: &QueryState| matches!(state, QueryState::Data(data) if data.from_server());
    tokio::time::timeout(Duration::from_secs(10), notes.wait_for(answered))
        .await
        .expect("the server answers")
        .expect("the subscription lives");

    assert!(reactor.older_rows_waiting().await.expect("ask"));
    let mut turns = reactor.device_changes().await;
    turns.borrow_and_update();
    let brought = reactor.bring_older_rows(30).await.expect("bring the rest");
    assert_eq!(brought, 39, "every note but the one the server already stated");
    assert!(!reactor.older_rows_waiting().await.expect("ask again"));
    assert!(turns.has_changed().unwrap(), "a host is told the device's rows changed");

    let rows = reactor.device_read(Scope::of("notes")).await.expect("read the device");
    let all = held(&rows);
    assert_eq!(all.len(), 40);
    assert_eq!(all[&note(1)]["notes/title"], [json!("the server's newer title")]);
    assert_eq!(all[&note(40)]["notes/title"], [json!("note 40")]);
    reactor.stop().await;
}
