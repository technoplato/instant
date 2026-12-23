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
use instant_client::{ClientOptions, ConnectionConfig, ConnectionStatus, QueryState, Reactor};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::*;

#[path = "support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::{body, insert, retract, rollback, text, SWIFT_SCHEMA};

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
        for fact in facts.iter() {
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

/// The memory the copy gathered in is given back when the last row is in, and
/// what finds a waiting write was beside it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_made_after_the_last_older_row_came_is_held_shown_and_sent() {
    let dir = temp_dir("after");
    let rust = copied_with_its_rows_behind(&dir, 40);
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let reactor = client(&rust, &mock).await;
    connected(&reactor).await;
    let save = async |event: &str, title: &str| {
        let steps = json!([["add-triple", note(30), "notes/title", title]]);
        reactor.enqueue_named_as(event.to_string(), steps, None, None).await.expect("held");
    };
    save("before", "typed before").await;
    assert_eq!(reactor.bring_older_rows(30).await.expect("bring the rest"), 40);
    save("after", "typed after").await;
    assert_eq!(notes_of(&reactor).await[&note(30)]["notes/title"], [json!("typed after")]);
    for (idx, event) in ["before", "after"].into_iter().enumerate() {
        wait_until(5_000, || mock.frames_with_op("transact").len() == idx + 1).await.expect("it is sent");
        assert_eq!(mock.frames_with_op("transact")[idx].1["client-event-id"], json!(event));
        mock.send(Ctl::ReplyTransact { idx, ok: true });
    }
    eventually("both are taken", async || reactor.waiting(&[]).await.is_empty()).await;
    reactor.stop().await;
}

/// Two processes of one app may both be opened on a store whose rows are
/// still behind, and both bring them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_that_bring_the_same_rows_bring_each_once() {
    let dir = temp_dir("two-clients");
    let rust = copied_with_its_rows_behind(&dir, 600);
    let mock = Mock::start(Opts::default()).await;
    let (one, two) = (client(&rust, &mock).await, client(&rust, &mock).await);
    let (first, second) = tokio::join!(one.bring_older_rows(12), two.bring_older_rows(12));
    assert_eq!(first.expect("the first") + second.expect("the second"), 600);
    for reactor in [&one, &two] {
        assert_eq!(notes_of(reactor).await.len(), 600);
        assert!(!reactor.older_rows_waiting().await.expect("ask"));
    }
    one.stop().await;
    two.stop().await;
    // Every one is found by the tables, not only by what a client had in memory.
    let next = client(&rust, &mock).await;
    assert_eq!(notes_of(&next).await.len(), 600);
    next.stop().await;
}

/// A client on the store at `rust`, as an app opens one: a query no server
/// has answered shows what the device holds.
async fn client(rust: &Path, mock: &Mock) -> Reactor {
    let durable = Durable::open(rust, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let mut options = ClientOptions::default()
        .with_local_answers(true)
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60));
    // A frame for each write, answered by itself.
    options.max_batch_writes = 1;
    let reactor = Reactor::open(cfg, options, durable).await.expect("open the client");
    reactor.start().await.expect("start");
    reactor
}

/// Wait until a session is open, and with it the catalog that says what a
/// write names.
async fn connected(reactor: &Reactor) {
    let mut status = reactor.subscribe_connection_status();
    tokio::time::timeout(Duration::from_secs(10), status.wait_for(|now| *now == ConnectionStatus::Authenticated))
        .await
        .expect("connected in time")
        .expect("the client lives");
}

/// Notes by their ids, each value they hold by its attribute.
type Notes = BTreeMap<String, BTreeMap<String, Vec<Value>>>;

/// Whether note `n` is held with this title, its own number and these tags.
fn is(notes: &Notes, n: u32, title: &str, tags: &[Value]) -> bool {
    let Some(held) = notes.get(&note(n)) else { return false };
    let holds = |attr: &str, values: &[Value]| held.get(attr).map_or(&[][..], |held| &held[..]) == values;
    holds("notes/title", &[json!(title)]) && holds("notes/n", &[json!(f64::from(n) + 0.5)]) && holds("notes/tags", tags)
}

/// The device's notes, as a host reads them with no query.
async fn notes_of(reactor: &Reactor) -> Notes {
    held(&reactor.device_read(Scope::of("notes")).await.expect("read the device"))
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !check().await {
        assert!(tokio::time::Instant::now() < deadline, "never true within ten seconds: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A Swift store of `notes` notes, copied, with none of its rows brought.
fn copied_with_its_rows_behind(dir: &Path, notes: u32) -> PathBuf {
    let (swift, _writer) = swift_store_of(dir, notes);
    let rust = dir.join("rust.sqlite");
    let receipt =
        migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 1 }).unwrap();
    assert!(receipt.older_rows_waiting);
    rust
}

// ---------------------------------------------------------------------------
// An entity asked for, or changed, before its rows were brought
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_taken_while_its_entity_is_still_behind_keeps_the_rest_of_the_entity() {
    let dir = temp_dir("write-behind");
    let rust = copied_with_its_rows_behind(&dir, 40);
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let reactor = client(&rust, &mock).await;
    connected(&reactor).await;
    let id = note(30);
    let whole = |title: &str| {
        BTreeMap::from([
            ("notes/id".to_string(), vec![json!(id)]),
            ("notes/n".to_string(), vec![json!(30.5)]),
            ("notes/title".to_string(), vec![json!(title)]),
        ])
    };
    let by_id = async || held(&reactor.device_entities(vec![id.clone()], Vec::new()).await.expect("read by id")).remove(&id);

    // Asked for by its id, it is there before the copy comes to it.
    assert_eq!(by_id().await, Some(whole("note 30")));

    // A write no server has answered is laid over the whole entity.
    let steps = json!([["add-triple", id, "notes/title", "typed"]]);
    reactor.enqueue_named_as("w-1".to_string(), steps, None, None).await.expect("held");
    assert_eq!(by_id().await, Some(whole("typed")));

    // The server takes it, and the entity is written with all it had.
    wait_until(5_000, || mock.frames_with_op("transact").len() == 1).await.expect("it is sent");
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    eventually("the write is taken", async || reactor.waiting(&[]).await.is_empty()).await;
    assert_eq!(by_id().await, Some(whole("typed")));

    reactor.bring_older_rows(30).await.expect("bring the rest");
    let all = notes_of(&reactor).await;
    assert_eq!(all.len(), 40);
    assert_eq!(all[&id], whole("typed"), "the copy came to it after");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_with_some_fields_of_an_entity_still_behind_keeps_the_others() {
    let dir = temp_dir("fields-behind");
    let rust = copied_with_its_rows_behind(&dir, 40);
    let mock = Mock::start(Opts::default()).await;
    mock.put("notes", &note(7), json!({"title": "said since"}));
    mock.put("notes", &note(8), json!({"title": "note 8"}));
    let reactor = client(&rust, &mock).await;
    let mut titles_only = reactor.subscribe(json!({"notes": {"$": {"fields": ["title"]}}})).await;
    let answered = |state: &QueryState| matches!(state, QueryState::Data(data) if data.from_server());
    tokio::time::timeout(Duration::from_secs(10), titles_only.wait_for(answered))
        .await
        .expect("the server answers")
        .expect("the subscription lives");

    // Both are in the rows at once, the one stated as it was held too, and
    // neither lost what the query did not ask for.
    let whole = |notes: &Notes| is(notes, 7, "said since", &[]) && is(notes, 8, "note 8", &[]);
    eventually("both notes are held whole", async || whole(&notes_of(&reactor).await)).await;

    reactor.bring_older_rows(30).await.expect("bring the rest");
    let notes = notes_of(&reactor).await;
    assert_eq!(notes.len(), 40);
    assert!(whole(&notes), "{notes:?}");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_is_still_behind_does_not_come_back_to_an_entity_deleted_meanwhile() {
    let dir = temp_dir("deleted-meanwhile");
    let (swift, writer) = swift_store_of(&dir, 40);
    // Note 35 links to note 3, and note 36 goes when it does.
    for (holder, attribute) in [(35, LINKS), (36, "notes/owner")] {
        writer
            .execute(
                "INSERT INTO instant_triples VALUES (?1, ?2, ?3, '12', 7)",
                params![note(holder), attribute, format!(r#"{{"ref":{{"_0":"{}"}}}}"#, note(3))],
            )
            .unwrap();
    }
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 1 }).unwrap();
    let link = |label: &str, back: &str, cardinality: &str, on_delete: Value| {
        json!({
            "id": format!("a-notes-{label}"), "value-type": "ref", "cardinality": cardinality,
            "unique?": false, "index?": false, "on-delete": on_delete,
            "forward-identity": [format!("f-notes-{label}"), "notes", label],
            "reverse-identity": [format!("r-notes-{label}"), "notes", back],
        })
    };
    let extra_attrs = vec![
        link("links", "linkedFrom", "many", Value::Null),
        link("owner", "owned", "one", json!("cascade")),
    ];
    let mock = Mock::start(Opts { extra_attrs, ..Opts::default() }).await;
    let reactor = client(&rust, &mock).await;
    eventually("a session is open", async || mock.conn_count() > 0).await;
    let gone = json!([["delete-entity", note(3), "notes"]]);
    reactor.enqueue_named_as("w-gone".to_string(), gone, None, None).await.expect("held");
    eventually("the delete is taken", async || reactor.waiting(&[]).await.is_empty()).await;

    reactor.bring_older_rows(30).await.expect("bring the rest");
    let notes = notes_of(&reactor).await;
    assert!(!notes.contains_key(&note(3)), "it was deleted");
    assert!(!notes[&note(35)].contains_key("notes/links"), "the link to it goes: {:?}", notes[&note(35)]);
    assert!(!notes.contains_key(&note(36)), "what it owned goes with it");
    assert_eq!(notes.len(), 38);
    reactor.stop().await;
}

/// A delete the server took is done again when the last older row is in, for
/// the links that came with them. The note it deleted may be back by then: it
/// is another note, and stays, with nothing the older store held of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entity_made_again_since_it_was_deleted_stays_when_the_last_row_is_in() {
    let dir = temp_dir("made-again");
    let rust = copied_with_its_rows_behind(&dir, 40);
    let mock = Mock::start(Opts::default()).await;
    let reactor = client(&rust, &mock).await;
    connected(&reactor).await;
    let again = json!([
        ["add-triple", note(3), "notes/id", note(3)],
        ["add-triple", note(3), "notes/title", "made again"],
    ]);
    for (event, steps) in [("w-gone", json!([["delete-entity", note(3), "notes"]])), ("w-again", again)] {
        reactor.enqueue_named_as(event.to_string(), steps, None, None).await.expect("held");
        eventually("it is taken", async || reactor.waiting(&[]).await.is_empty()).await;
    }

    assert_eq!(reactor.bring_older_rows(30).await.expect("bring the rest"), 39);
    let notes = notes_of(&reactor).await;
    assert_eq!(notes.len(), 40);
    let made = BTreeMap::from([
        ("notes/id".to_string(), vec![json!(note(3))]),
        ("notes/title".to_string(), vec![json!("made again")]),
    ]);
    assert_eq!(notes[&note(3)], made);
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// What the Swift client's own unanswered writes did to its rows
// ---------------------------------------------------------------------------

/// That client writes a write's values into its rows when the write is made,
/// and keeps beside the write how to take them back. Four notes, and what
/// eight writes did to them:
///
/// ```text
///   note 1   typed, then typed again             two unanswered writes, one over the other
///   note 2   tagged                              a second value of many
///            titled twice, the second accepted   the first shows nowhere
///   note 3   deleted                             it is in no row
///   note 4   its number cleared
///   note 9   made
/// ```
fn swift_store_with_unanswered_writes(dir: &Path) -> (PathBuf, Connection) {
    let (path, swift) = swift_store_of(dir, 4);
    let number = |n: &str| format!(r#"{{"number":{{"_0":{n}}}}}"#);
    let (one, two, three, four, nine) = (note(1), note(2), note(3), note(4), note(9));
    let of_three = [
        insert(&three, "notes/id", &text(&three)),
        insert(&three, "notes/n", &number("3.5")),
        insert(&three, "notes/title", &text("note 3")),
    ];
    let missing = |id: &str| format!(r#"{{"requireEntityMissing":{{"entityID":"{id}","namespace":"notes"}}}}"#);
    let title = |id: &str, title: &str| insert(id, "notes/title", &text(title));
    let untitle = |id: &str, title: &str| retract(id, "notes/title", &text(title));
    let writes: Vec<(&str, i64, &str, Vec<String>, Vec<String>)> = vec![
        ("w-typed", 10, "pending", vec![title(&one, "typed")], vec![untitle(&one, "typed"), title(&one, "note 1")]),
        ("w-under", 15, "pending", vec![title(&two, "under")], vec![untitle(&two, "under"), title(&two, "note 2")]),
        (
            "w-again",
            20,
            "pending",
            vec![title(&one, "typed again")],
            vec![untitle(&one, "typed again"), title(&one, "typed")],
        ),
        (
            "w-made",
            30,
            "pending",
            vec![missing(&nine), insert(&nine, "notes/id", &text(&nine)), title(&nine, "made")],
            vec![format!(r#"{{"deleteEntity":{{"_0":"{nine}"}}}}"#)],
        ),
        ("w-taken", 35, "confirmed", vec![title(&two, "taken")], vec![untitle(&two, "taken"), title(&two, "under")]),
        (
            "w-gone",
            40,
            "pending",
            vec![format!(r#"{{"deleteEntityInNamespace":{{"entityID":"{three}","namespace":"notes"}}}}"#)],
            of_three.to_vec(),
        ),
        (
            "w-tagged",
            50,
            "pending",
            vec![insert(&two, "notes/tags", &text("new"))],
            vec![retract(&two, "notes/tags", &text("new"))],
        ),
        (
            "w-cleared",
            60,
            "pending",
            vec![retract(&four, "notes/n", &number("4.5"))],
            vec![insert(&four, "notes/n", &number("4.5"))],
        ),
    ];
    for (id, at_ms, status, operations, back) in &writes {
        let taken = (*status == "confirmed").then_some("50");
        swift
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, server_transaction_id)
                 VALUES (?1, ?2, ?3, ?4)",
                params![id, status, at_ms, taken],
            )
            .unwrap();
        swift
            .execute(
                "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)",
                params![id, body(id, *at_ms, operations, &rollback(id, back))],
            )
            .unwrap();
    }
    swift
        .execute_batch(&format!(
            r#"
            UPDATE instant_triples SET value_json = '{typed}' WHERE entity_id = '{one}' AND attribute_id = 'notes/title';
            UPDATE instant_triples SET value_json = '{taken}' WHERE entity_id = '{two}' AND attribute_id = 'notes/title';
            INSERT INTO instant_triples VALUES ('{two}', 'notes/tags', '{old}', '12', 7), ('{two}', 'notes/tags', '{new}', 't', 50);
            DELETE FROM instant_triples WHERE entity_id = '{three}';
            DELETE FROM instant_triples WHERE entity_id = '{four}' AND attribute_id = 'notes/n';
            INSERT INTO instant_triples VALUES ('{nine}', 'notes/id', '{id}', 't', 30), ('{nine}', 'notes/title', '{made}', 't', 30);
            "#,
            typed = text("typed again"),
            taken = text("taken"),
            old = text("old"),
            new = text("new"),
            id = text(&nine),
            made = text("made"),
        ))
        .unwrap();
    (path, swift)
}

/// The notes of [`swift_store_with_unanswered_writes`] as the server has them.
fn as_the_server_has_them(notes: &Notes) -> bool {
    notes.len() == 4
        && is(notes, 1, "note 1", &[])
        && is(notes, 2, "taken", &[json!("old")])
        && is(notes, 3, "note 3", &[])
        && is(notes, 4, "note 4", &[])
}

#[test]
fn what_an_unanswered_write_did_to_the_rows_is_taken_back_as_they_are_brought() {
    // All at the first launch, and a turn at a time.
    for (name, rows_at_once) in [("back-at-once", 1_000), ("back-behind", 1)] {
        let dir = temp_dir(name);
        let (swift, _writer) = swift_store_with_unanswered_writes(&dir);
        let rust = dir.join("rust.sqlite");
        let receipt = migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once }).unwrap();
        assert_eq!((receipt.to_outbox, receipt.to_confirmed), (7, 1));
        let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
        while bring_older_rows(&mut store, 2).expect("a turn").waiting {}
        let notes = held(&store.device_read(&Scope::of("notes")).unwrap());
        assert!(as_the_server_has_them(&notes), "{name}: {notes:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_of_the_swift_clients_leaves_the_rows_as_the_server_has_them() {
    let dir = temp_dir("back-refused");
    let (swift, _writer) = swift_store_with_unanswered_writes(&dir);
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite(&swift, &rust).unwrap();
    let tags = json!({
        "id": "a-notes-tags", "value-type": "blob", "cardinality": "many", "unique?": false, "index?": false,
        "forward-identity": ["f-notes-tags", "notes", "tags"],
    });
    let mock = Mock::start(Opts { hold_transacts: true, extra_attrs: vec![tags], ..Opts::default() }).await;
    let reactor = client(&rust, &mock).await;
    connected(&reactor).await;

    // While no server has answered, the rows read as the Swift client showed them.
    let notes = notes_of(&reactor).await;
    let first = |n: u32, attr: &str| notes.get(&note(n)).and_then(|held| held.get(attr)?.first().cloned());
    assert_eq!(first(1, "notes/title"), Some(json!("typed again")), "{notes:#?}");
    assert_eq!(first(9, "notes/title"), Some(json!("made")));
    assert_eq!(first(4, "notes/n"), None);
    assert_eq!(first(4, "notes/title"), Some(json!("note 4")));
    assert_eq!(notes[&note(2)]["notes/tags"], [json!("new"), json!("old")]);
    assert!(!notes.contains_key(&note(3)), "{notes:#?}");

    // They go one at a time, each when the one before it is answered. The
    // title given before the one the server took does not: it would go over
    // the newer one.
    for idx in 0..6 {
        wait_until(5_000, || mock.frames_with_op("transact").len() > idx).await.expect("it is sent");
        let (kind, message) = ("permission-denied".to_string(), "Permission denied: not perms-pass?".to_string());
        mock.send(Ctl::ReplyTransactWith { idx, status: 400, kind, message });
    }
    eventually("no write waits", async || reactor.waiting(&[]).await.is_empty()).await;
    assert_eq!(reactor.refused_counts().await.unwrap().total, 6);
    assert!(mock.frames_with_op("transact").iter().all(|(_, sent)| !sent.to_string().contains("under")));
    let notes = notes_of(&reactor).await;
    assert!(as_the_server_has_them(&notes), "{notes:#?}");
    reactor.stop().await;
}

/// A write of the Swift client's that failed for want of an answer still
/// shows there, and that client sends it again by itself: here it waits. One
/// it still showed and would not send again is refused here, and as any
/// refused write it shows nowhere.
#[test]
fn a_write_that_timed_out_waits_and_one_given_up_on_leaves_the_rows() {
    let dir = temp_dir("timed-out");
    let (swift, writer) = swift_store_of(&dir, 2);
    for (n, id, why) in [(1, "w-late", "The operation timed out."), (2, "w-wrong", "Expected a number.")] {
        let made = [insert(&note(n), "notes/title", &text("typed"))];
        let back = [
            retract(&note(n), "notes/title", &text("typed")),
            insert(&note(n), "notes/title", &text(&format!("note {n}"))),
        ];
        writer
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, failure_message)
                 VALUES (?1, 'failed', ?2, ?3)",
                params![id, n, why],
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)",
                params![id, body(id, i64::from(n), &made, &rollback(id, &back))],
            )
            .unwrap();
        writer
            .execute(
                "UPDATE instant_triples SET value_json = ?2 WHERE entity_id = ?1 AND attribute_id = 'notes/title'",
                params![note(n), text("typed")],
            )
            .unwrap();
    }
    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&swift, &rust).unwrap();
    assert_eq!((receipt.to_outbox, receipt.to_refused), (1, 1));
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    let waiting = store.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(waiting.iter().map(|write| write.event_id.as_str()).collect::<Vec<_>>(), ["w-late"]);
    assert!(waiting[0].offered, "a server may have been given it");
    let notes = held(&store.device_read(&Scope::of("notes")).unwrap());
    assert!(is(&notes, 1, "note 1", &[]) && is(&notes, 2, "note 2", &[]), "{notes:#?}");
}

// ---------------------------------------------------------------------------
// What comes first
// ---------------------------------------------------------------------------

#[test]
fn what_the_swift_clients_lists_held_is_brought_before_the_rest() {
    let dir = temp_dir("first");
    let (swift, writer) = swift_store_of(&dir, 40);
    // Three results: the newest loaded, an older one loaded, one let go of.
    for (query, at_ms, unloaded, notes) in
        [(1, 200, None, [31, 33]), (2, 100, None, [35, 31]), (3, 300, Some(300), [20, 21])]
    {
        let question = format!(r#"{{"notes":{{"$":{{"limit":{query}}}}}}}"#);
        writer
            .execute(
                "INSERT INTO instant_live_query_results (query_id, query_key, triple_count, updated_at_ms, json, unloaded_at_ms)
                 VALUES (?1, ?2, 2, ?3, '{}', ?4)",
                params![query, question, at_ms, unloaded],
            )
            .unwrap();
        for n in notes {
            writer
                .execute(
                    "INSERT INTO instant_live_query_triples VALUES (?1, ?2, 'notes/title', ?3)",
                    params![query, note(n), text(&format!("note {n}"))],
                )
                .unwrap();
        }
    }
    let rust = dir.join("rust.sqlite");
    let shown = |store: &mut Store| -> Vec<String> { titles(&store.device_read(&Scope::of("notes")).unwrap()) };

    // Six facts at the launch: the newest result's two notes, whole.
    migrate_from_swift_sqlite_with(&swift, &rust, None, SwiftMigrationOptions { rows_at_once: 6 }).unwrap();
    let mut store = Store::open(&rust, OpenOptions::default()).unwrap();
    assert_eq!(shown(&mut store), ["note 31", "note 33"]);

    // Then the other loaded result's, and after them those of the one that
    // was let go of, though it is the newest.
    assert!(bring_older_rows(&mut store, 6).unwrap().waiting);
    assert_eq!(shown(&mut store), ["note 20", "note 31", "note 33", "note 35"]);
    assert!(bring_older_rows(&mut store, 6).unwrap().waiting);
    assert_eq!(shown(&mut store), ["note 20", "note 21", "note 31", "note 33", "note 35"]);
    // Then all there is, by the order of the ids.
    assert!(bring_older_rows(&mut store, 6).unwrap().waiting);
    assert_eq!(shown(&mut store)[..2], ["note 1", "note 20"]);
    while bring_older_rows(&mut store, 30).unwrap().waiting {}
    assert_eq!(shown(&mut store).len(), 40);
}
