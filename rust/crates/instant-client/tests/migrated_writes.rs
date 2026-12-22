//! Writes the Swift client made, sent by this one.
//!
//! The Swift client names an attribute by what it is called (`todos/title`)
//! and learns the server's id for it on each connection; it stores the name.
//! So a write brought across from its store names its attributes too, and
//! this client has to send it as that one would have: every name replaced by
//! the id the server gave in `init-ok`, a link named from its far end turned
//! to point forward, and a write that names something the server lacks kept
//! as a refusal and never sent.
//!
//! Every test makes a store as the Swift client leaves one, brings it
//! across, and runs a real client on the result against the in-process fake
//! server over a loopback socket.

mod support;

use instant_client::durable::{Durable, DurableOptions, PageLimit, RefusalKind};
use instant_client::persist::migrate_from_swift_sqlite;
use instant_client::{ClientOptions, ConnectionConfig, Failure, Reactor};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::*;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-migrated-writes-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Quick reconnects, and one write a frame: each goes under its own id, so
/// the order of the frames is the order of the writes.
fn one_at_a_time() -> ClientOptions {
    ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_retry(Duration::from_millis(10), Duration::from_millis(40))
        .with_write_batching(1, 1000)
}

fn page() -> PageLimit {
    PageLimit::new(100).unwrap()
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never true within 5 s: {what}");
}

// ---------------------------------------------------------------------------
// A store as the Swift client leaves one
// ---------------------------------------------------------------------------

fn swift_store(dir: &Path) -> Connection {
    let conn = Connection::open(dir.join("swift.sqlite")).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE instant_outbox (
          mutation_id TEXT PRIMARY KEY NOT NULL, status TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
          json TEXT NOT NULL, failure_message TEXT
        );
        CREATE TABLE instant_auth_sessions (key TEXT PRIMARY KEY NOT NULL, json TEXT NOT NULL, updated_at_ms INTEGER NOT NULL);
        CREATE TABLE instant_local_ids (name TEXT PRIMARY KEY NOT NULL, entity_id TEXT NOT NULL);
        "#,
    )
    .unwrap();
    conn
}

/// One write of the Swift client's: when it was made, how it stands, and
/// its operations.
fn add(conn: &Connection, id: &str, status: &str, created_at_ms: i64, operations: &[String]) {
    let failure = match status {
        "failed" => {
            r#","failure":{"code":"x","type":"permission-denied","status":400,"message":"not allowed","hint":"h"},"failureMessage":"not allowed""#
        }
        _ => "",
    };
    let body = format!(
        r#"{{"createdAt":{{"milliseconds":{created_at_ms}}},"id":"{id}","status":"{status}","transaction":{{"id":"{id}","operations":[{}]}}{failure}}}"#,
        operations.join(",")
    );
    conn.execute(
        "INSERT INTO instant_outbox VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            id,
            status,
            created_at_ms,
            body,
            (status == "failed").then_some("not allowed")
        ],
    )
    .unwrap();
}

fn text(value: &str) -> String {
    format!(r#"{{"string":{{"_0":"{value}"}}}}"#)
}

fn insert(entity: &str, attribute: &str, value: &str) -> String {
    format!(
        r#"{{"insert":{{"_0":{{"attributeID":"{attribute}","entityID":"{entity}","txID":"t","txTime":{{"milliseconds":1}},"value":{value}}}}}}}"#
    )
}

/// A lookup of the todo whose title is `t`.
const BY_TITLE: &str = r#"{"attributeID":"todos/title","value":{"string":{"_0":"t"}}}"#;

/// Bring the Swift store in `dir` across and run a client on the result.
async fn open(dir: &Path, url: &str, options: ClientOptions) -> (Reactor, Durable) {
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite(dir.join("swift.sqlite"), &rust).expect("bring the store across");
    let durable = Durable::open(&rust, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::anonymous("app").with_ws_uri(url);
    let reactor = Reactor::open(cfg, options, durable.clone())
        .await
        .expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

/// Every write frame the server was sent, in order: the id it carried and
/// its steps.
fn sent(mock: &Mock) -> Vec<(String, Value)> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| {
            (
                frame["client-event-id"].as_str().unwrap_or_default().to_string(),
                frame["tx-steps"].clone(),
            )
        })
        .collect()
}

async fn stored_steps(durable: &Durable) -> Vec<(String, Value)> {
    durable
        .run(|tx| tx.load_outbox())
        .await
        .expect("read the outbox")
        .into_iter()
        .map(|row| (row.event_id, serde_json::from_str(&row.steps).unwrap()))
        .collect()
}

// ---------------------------------------------------------------------------
// Sent as the Swift client would have sent them
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_left_unsent_go_out_in_the_order_made_under_the_servers_ids() {
    let dir = temp_dir("order");
    let swift = swift_store(&dir);
    // Stored out of order: the order is when each was made.
    add(
        &swift,
        "m-b",
        "pending",
        20,
        &[
            r#"{"requireEntityMissing":{"entityID":"e1","namespace":"todos"}}"#.to_string(),
            insert("e1", "todos/id", &text("e1")),
            insert("e1", "todos/title", &text("one")),
        ],
    );
    add(&swift, "m-c", "pending", 30, &[insert("e1", "todos/status", &text("open"))]);
    add(&swift, "m-a", "pending", 10, &[insert("e0", "notes/title", &text("first"))]);
    drop(swift);

    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let (reactor, durable) = open(&dir, &mock.url(), one_at_a_time()).await;

    let first = json!([["add-triple", "e0", attr_id("notes", "title"), "first"]]);
    let second = json!([
        ["add-triple", "e1", attr_id("todos", "id"), "e1", {"mode": "create"}],
        ["add-triple", "e1", attr_id("todos", "title"), "one", {"mode": "create"}],
    ]);
    let third = json!([["add-triple", "e1", attr_id("todos", "status"), "open"]]);

    eventually("the first write reaches the server", async || sent(&mock).len() == 1).await;
    assert_eq!(sent(&mock), vec![("m-a".to_string(), first.clone())]);
    // The store holds what is sent: the next process sends the same steps
    // with no catalog to ask.
    eventually("the store holds the writes under the server's ids", async || {
        stored_steps(&durable).await
            == vec![
                ("m-a".to_string(), first.clone()),
                ("m-b".to_string(), second.clone()),
                ("m-c".to_string(), third.clone()),
            ]
    })
    .await;

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    eventually("the second write reaches the server", async || sent(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    eventually("the third write reaches the server", async || sent(&mock).len() == 3).await;
    mock.send(Ctl::ReplyTransact { idx: 2, ok: true });
    assert_eq!(
        sent(&mock),
        vec![
            ("m-a".to_string(), first),
            ("m-b".to_string(), second),
            ("m-c".to_string(), third),
        ]
    );
    eventually("the outbox empties", async || stored_steps(&durable).await.is_empty()).await;
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_naming_what_the_server_lacks_is_refused_here_and_never_sent() {
    let dir = temp_dir("lacks");
    let swift = swift_store(&dir);
    add(&swift, "m-lost", "pending", 10, &[insert("e1", "todos/missing", &text("x"))]);
    add(&swift, "m-fine", "pending", 20, &[insert("e2", "todos/title", &text("two"))]);
    drop(swift);

    let mock = Mock::start(Opts::default()).await;
    let (reactor, durable) = open(&dir, &mock.url(), one_at_a_time()).await;
    let mut errors = reactor.subscribe_mutation_errors().await.unwrap();

    let error = tokio::time::timeout(Duration::from_secs(5), errors.recv())
        .await
        .expect("the write's owner is told")
        .unwrap();
    assert_eq!(error.client_event_id, "m-lost");
    assert_eq!(error.failure, Failure::Invalid);
    assert_eq!(error.server_type.as_deref(), Some("validation-failed"));
    assert_eq!(
        error.message,
        "Could not resolve 'todos/missing' from the attrs returned by init-ok."
    );

    // The write behind it is not held up, and goes under the server's id.
    eventually("the write behind it is sent", async || sent(&mock).len() == 1).await;
    eventually("the outbox empties", async || stored_steps(&durable).await.is_empty()).await;
    assert_eq!(
        sent(&mock),
        vec![(
            "m-fine".to_string(),
            json!([["add-triple", "e2", attr_id("todos", "title"), "two"]])
        )]
    );

    // Nothing of the other was sent: not the write, and no attribute made
    // for the name it used.
    let listed = reactor.refused_page(None, page()).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].event_id, "m-lost");
    assert_eq!(listed[0].kind, RefusalKind::Invalid);
    assert_eq!(listed[0].server_type.as_deref(), Some("validation-failed"));
    assert_eq!(listed[0].created_at_ms, 10);
    // It is kept as it was written, to be sent again once the server has
    // the attribute.
    let body: Value =
        serde_json::from_str(&reactor.refused_body(listed[0].id).await.unwrap().unwrap()).unwrap();
    assert_eq!(body, json!([["add-triple", "e1", "todos/missing", "x"]]));
    reactor.stop().await;
}

/// The same of a write made while a session is open: the host names what the
/// server lacks, and the server is never asked about it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_made_in_a_session_naming_what_the_server_lacks_is_refused_here() {
    let dir = temp_dir("lacks-now");
    drop(swift_store(&dir));
    let mock = Mock::start(Opts::default()).await;
    let (reactor, durable) = open(&dir, &mock.url(), one_at_a_time()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
    let mut errors = reactor.subscribe_mutation_errors().await.unwrap();

    let lost = json!([["add-triple", "e1", "todos/missing", "x"]]);
    let fine = json!([["add-triple", "e2", "todos/title", "two"]]);
    reactor.enqueue_named_as("m-lost".into(), lost, None, None).await.expect("held");
    reactor.enqueue_named_as("m-fine".into(), fine, None, None).await.expect("held");

    let error = tokio::time::timeout(Duration::from_secs(5), errors.recv())
        .await
        .expect("the write's owner is told")
        .unwrap();
    assert_eq!((error.client_event_id.as_str(), error.failure), ("m-lost", Failure::Invalid));
    assert_eq!(error.server_type.as_deref(), Some("validation-failed"));
    assert_eq!(error.message, "Could not resolve 'todos/missing' from the attrs returned by init-ok.");

    eventually("the outbox empties", async || stored_steps(&durable).await.is_empty()).await;
    let went = json!([["add-triple", "e2", attr_id("todos", "title"), "two"]]);
    assert_eq!(sent(&mock), vec![("m-fine".to_string(), went)]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_brought_across_is_sent_again_under_the_servers_ids() {
    let dir = temp_dir("again");
    let swift = swift_store(&dir);
    add(&swift, "m-again", "failed", 10, &[insert("e1", "todos/title", &text("again"))]);
    add(&swift, "m-never", "failed", 20, &[insert("e2", "todos/missing", &text("x"))]);
    drop(swift);

    let mock = Mock::start(Opts::default()).await;
    let (reactor, durable) = open(&dir, &mock.url(), one_at_a_time()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
    // A refusal is not sent by itself.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(sent(&mock).is_empty());
    assert_eq!(reactor.refused_counts().await.unwrap().total, 2);

    let again = reactor.refused_id("m-again").await.unwrap().unwrap();
    let queued = reactor
        .send_again(again)
        .await
        .unwrap()
        .expect("the refusal is there to send again");
    assert_eq!(queued.event_id(), "m-again");
    queued.confirmed().await.expect("the server takes it now");
    assert_eq!(
        sent(&mock),
        vec![(
            "m-again".to_string(),
            json!([["add-triple", "e1", attr_id("todos", "title"), "again"]])
        )]
    );

    // One that names what the server lacks cannot be sent: it stays the
    // refusal it was, under the number it had, with the server's old answer.
    let never = reactor.refused_id("m-never").await.unwrap().unwrap();
    let why = match reactor.send_again(never).await {
        Err(why) => why,
        Ok(_) => panic!("a write that cannot be named was put back in the line"),
    };
    assert!(
        why.to_string().contains("Could not resolve 'todos/missing'"),
        "{why}"
    );
    let listed = reactor.refused_page(None, page()).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].id, listed[0].event_id.as_str(), listed[0].kind),
        (never, "m-never", RefusalKind::PermissionDenied)
    );
    assert_eq!(listed[0].message, "not allowed");
    assert!(stored_steps(&durable).await.iter().all(|(id, _)| id != "m-never"));
    assert_eq!(sent(&mock).len(), 1);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_link_named_from_its_far_end_and_a_lookup_are_sent_as_the_server_reads_them() {
    let dir = temp_dir("links");
    let swift = swift_store(&dir);
    add(
        &swift,
        "m-1",
        "pending",
        10,
        &[
            // The user's todos, named from the user: the server holds the
            // link on the todo, as its owner. What was required of the user
            // says nothing of the todo, so it is not sent.
            r#"{"requireEntityExists":{"entityID":"u1","namespace":"users"}}"#.to_string(),
            insert("u1", "users/todos", r#"{"ref":{"_0":"e1"}}"#),
        ],
    );
    add(
        &swift,
        "m-2",
        "pending",
        20,
        &[
            format!(
                r#"{{"insertByLookup":{{"entity":{BY_TITLE},"attributeID":"todos/status","value":{},"txID":"t","txTime":{{"milliseconds":1}}}}}}"#,
                text("new")
            ),
            insert("e8", "todos/owner", &format!(r#"{{"lookupRef":{{"_0":{BY_TITLE}}}}}"#)),
            // Data that only looks like a lookup stays data.
            insert(
                "e8",
                "todos/title",
                r#"{"json":{"_0":{"array":{"_0":[{"string":{"_0":"todos/title"}},{"string":{"_0":"t"}}]}}}}"#,
            ),
            format!(r#"{{"deleteEntityByLookup":{{"_0":{BY_TITLE}}}}}"#),
        ],
    );
    drop(swift);

    let mock = Mock::start(Opts {
        extra_attrs: vec![json!({
            "id": "a-todos-owner",
            "value-type": "ref",
            "cardinality": "one",
            "forward-identity": ["f-todos-owner", "todos", "owner"],
            "reverse-identity": ["r-users-todos", "users", "todos"],
            "unique?": false,
            "index?": false,
        })],
        ..Opts::default()
    })
    .await;
    let (reactor, durable) = open(&dir, &mock.url(), one_at_a_time()).await;

    eventually("both writes are sent", async || sent(&mock).len() == 2).await;
    eventually("the outbox empties", async || stored_steps(&durable).await.is_empty()).await;
    let by_title = json!([attr_id("todos", "title"), "t"]);
    assert_eq!(
        sent(&mock),
        vec![
            (
                "m-1".to_string(),
                json!([["add-triple", "e1", "a-todos-owner", "u1"]])
            ),
            (
                "m-2".to_string(),
                json!([
                    ["add-triple", by_title, attr_id("todos", "status"), "new"],
                    ["add-triple", "e8", "a-todos-owner", by_title],
                    ["add-triple", "e8", attr_id("todos", "title"), ["todos/title", "t"]],
                    ["delete-entity", by_title, "todos"],
                ])
            ),
        ]
    );
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Who the client is
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sign_in_and_the_device_brought_across_are_the_clients_own() {
    let dir = temp_dir("sign-in");
    let swift = swift_store(&dir);
    swift
        .execute_batch(
            r#"
            INSERT INTO instant_auth_sessions VALUES
              ('auth:app', '{"appID":"app","createdAt":788000000.5,"email":"someone@example.test","isGuest":false,"refreshToken":"refresh-tok-1","type":"user","updatedAt":788000001,"userID":"user-1"}', 5);
            INSERT INTO instant_local_ids VALUES ('instant.client', 'device-1');
            "#,
        )
        .unwrap();
    drop(swift);

    let mock = Mock::start(Opts {
        user: Some(json!({"id": "user-1", "email": "someone@example.test", "refresh_token": "refresh-tok-1"})),
        ..Opts::default()
    })
    .await;
    // The client is given no token: it signs in as the user the store names.
    let (reactor, _durable) = open(&dir, &mock.url(), one_at_a_time()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let inits = mock.frames_with_op("init");
    assert_eq!(inits.len(), 1);
    assert_eq!(inits[0].1["refresh-token"], "refresh-tok-1");
    assert_eq!(reactor.get_local_id("instant.client").await, "device-1");
    reactor.stop().await;
}
