//! The failure paths an app meets in the field, drawn into the library:
//! no network when a write is made, a process that ends before the server
//! answered, a write the server refuses for permissions or for its content, a
//! server that fails for a while, and a launch with no server at all.
//!
//! Every test runs a real client against the in-process fake server over a
//! loopback socket, with the client's store in a SQLite file.

mod support;

use instant_client::durable::{Durable, DurableOptions, PageLimit, RefusalKind};
use instant_client::persist::{NewWrite, Refusal, Slot};
use instant_client::reactor::WriteFailure;
use instant_client::{
    ClientError, ClientOptions, ConnectionConfig, ConnectionStatus, QueryState, Reactor,
};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use support::*;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn url_of(addr: SocketAddr) -> String {
    format!("ws://{addr}/runtime/session")
}

/// Quick reconnects, so a test that brings a server up does not wait long.
fn quick() -> ClientOptions {
    ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_write_retry(3, Duration::from_millis(10))
}

async fn open(path: &PathBuf, url: &str, options: ClientOptions) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let reactor = Reactor::open(cfg, options, durable.clone())
        .await
        .expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

fn todo(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

fn title_of(id: &str, title: &str) -> Value {
    json!([["add-triple", id, attr_id("todos", "title"), title]])
}

async fn outbox_ids(durable: &Durable) -> Vec<String> {
    durable
        .run(|tx| tx.load_outbox())
        .await
        .expect("read the outbox")
        .into_iter()
        .map(|row| row.event_id)
        .collect()
}

fn sent_transacts(mock: &Mock) -> Vec<(usize, String)> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(conn, frame)| {
            (
                conn,
                frame["client-event-id"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

fn titles(state: &QueryState) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = state
        .data()
        .and_then(|d| d.get("todos"))
        .and_then(|t| t.as_array())
        .map(|rows| {
            rows.iter()
                .map(|r| {
                    (
                        r["id"].as_str().unwrap_or_default().to_string(),
                        r["title"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    rows.sort();
    rows
}

async fn wait_for_rows(
    rx: &mut tokio::sync::watch::Receiver<QueryState>,
    expected: &[(&str, &str)],
) {
    let expected: Vec<(String, String)> = expected
        .iter()
        .map(|(id, title)| (id.to_string(), title.to_string()))
        .collect();
    let timed_out = tokio::time::timeout(
        Duration::from_secs(5),
        rx.wait_for(|state| titles(state) == expected),
    )
    .await
    .is_err();
    if timed_out {
        panic!("the subscriber holds {:?}, not {expected:?}", titles(&rx.borrow()));
    }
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
// Offline, and back
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_made_with_no_server_is_held_and_sent_when_one_answers() {
    let addr = Mock::free_addr().await;
    let path = temp_store("offline-then-online");
    let (reactor, durable) = open(&path, &url_of(addr), quick()).await;

    // Nothing listens. The write is taken at once: on disk, and in the line.
    let queued = reactor.enqueue_write(todo("t1", "made offline")).await.expect("held");
    let event_id = queued.event_id().to_string();
    assert_eq!(outbox_ids(&durable).await, vec![event_id.clone()]);
    assert_eq!(reactor.liveness().await.pending_writes, 1);

    // The server comes up. The client connects by itself and sends the write
    // with the id it was given when it was made.
    let mock = Mock::start_at(addr, Opts::default()).await;
    let tx_id = tokio::time::timeout(Duration::from_secs(5), queued.confirmed())
        .await
        .expect("answered in time")
        .expect("accepted");
    assert!(tx_id.is_some());
    assert_eq!(sent_transacts(&mock), vec![(0, event_id)]);

    // Accepted, and with no query to wait for: it leaves the disk too.
    eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_outlives_the_process_and_the_next_one_sends_it_under_the_same_id() {
    let addr = Mock::free_addr().await;
    let path = temp_store("restart");

    let event_id = {
        let (reactor, _durable) = open(&path, &url_of(addr), quick()).await;
        let queued = reactor.enqueue_write(todo("t1", "before the restart")).await.unwrap();
        let id = queued.event_id().to_string();
        // The process ends with the write unsent: no server ever answered.
        reactor.stop().await;
        id
    };

    // A new process, the same file, and now a server.
    let mock = Mock::start_at(addr, Opts::default()).await;
    let (reactor, durable) = open(&path, &url_of(addr), quick()).await;
    assert_eq!(reactor.liveness().await.pending_writes, 1, "the write was read back");

    eventually("the write is sent", async || !sent_transacts(&mock).is_empty()).await;
    let frames = mock.frames_with_op("transact");
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].1["client-event-id"], json!(event_id));
    assert_eq!(frames[0].1["tx-steps"], todo("t1", "before the restart"));
    eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transact_gives_up_waiting_offline_but_the_write_is_kept() {
    let addr = Mock::free_addr().await;
    let path = temp_store("transact-offline");
    let options = quick().with_transact_timeout(Duration::from_millis(80));
    let (reactor, durable) = open(&path, &url_of(addr), options).await;

    let result = reactor.transact(todo("t1", "offline")).await;
    assert!(matches!(result, Err(ClientError::Timeout(_))), "{result:?}");
    assert_eq!(reactor.liveness().await.pending_writes, 1);
    assert_eq!(outbox_ids(&durable).await.len(), 1);
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Writes the server will not take
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permission_refusal_is_kept_as_a_refusal_and_never_sent_again() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("permission");
    let (reactor, durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
    let mut errors = reactor.subscribe_mutation_errors().await.unwrap();

    let refused = reactor.enqueue_write(todo("t1", "not allowed")).await.unwrap();
    let behind = reactor.enqueue_write(todo("t2", "allowed")).await.unwrap();
    let refused_id = refused.event_id().to_string();
    let behind_id = behind.event_id().to_string();
    // One frame of writes is on the wire at a time: the first write went at
    // once, and the second waits for its answer.
    eventually("the first write reaches the server", async || {
        sent_transacts(&mock).len() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(sent_transacts(&mock), vec![(0, refused_id.clone())]);

    // The server refuses the first for permissions.
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    let error = tokio::time::timeout(Duration::from_secs(5), errors.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.failure, WriteFailure::PermissionDenied);
    assert_eq!(error.client_event_id, refused_id);
    assert!(matches!(refused.confirmed().await, Err(ClientError::ServerError(_))));

    // It is a refusal now: counted, listed with the server's words, its body
    // there for whoever asks, and out of the outbox.
    let counts = reactor.refused_counts().await.unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 0));
    let listed = reactor
        .refused_page(None, PageLimit::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(listed[0].event_id, refused_id);
    assert_eq!(listed[0].kind, RefusalKind::PermissionDenied);
    assert_eq!(listed[0].status, Some(400));
    let body: Value =
        serde_json::from_str(&reactor.refused_body(listed[0].id).await.unwrap().unwrap()).unwrap();
    assert_eq!(body, todo("t1", "not allowed"));
    assert_eq!(outbox_ids(&durable).await, vec![behind_id.clone()]);

    // The refusal did not hold the write behind it: that one is sent now,
    // alone and under its own id.
    eventually("the write behind the refusal is sent", async || {
        sent_transacts(&mock).len() == 2
    })
    .await;
    assert_eq!(sent_transacts(&mock)[1], (0, behind_id.clone()));

    // The socket drops. On the new connection only the write behind it is
    // sent again: a refused write is not retried by a reconnect.
    mock.send(Ctl::DropAll);
    eventually("the client reconnects and resends", async || {
        sent_transacts(&mock).iter().any(|(conn, _)| *conn == 1)
    })
    .await;
    let on_second: Vec<String> = sent_transacts(&mock)
        .into_iter()
        .filter(|(conn, _)| *conn == 1)
        .map(|(_, id)| id)
        .collect();
    assert_eq!(on_second, vec![behind_id]);

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    assert!(behind.confirmed().await.unwrap().is_some());
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_row_is_refused_as_invalid_and_the_writes_behind_it_go_on() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("invalid");
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
    let mut errors = reactor.subscribe_mutation_errors().await.unwrap();

    let invalid = reactor.enqueue_write(todo("t1", "wrong type")).await.unwrap();
    // Made once the first is on the wire, so that the two never share a frame.
    eventually("the first write reaches the server", async || {
        sent_transacts(&mock).len() == 1
    })
    .await;
    let behind = reactor.enqueue_write(todo("t2", "fine")).await.unwrap();

    mock.send(Ctl::ReplyTransactWith {
        idx: 0,
        status: 400,
        kind: "validation-failed".into(),
        message: "Invalid value type for todos.n. Value must be a number".into(),
    });
    let error = tokio::time::timeout(Duration::from_secs(5), errors.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.failure, WriteFailure::Invalid);
    assert!(invalid.confirmed().await.is_err());

    // The write behind it goes on as soon as the refusal is in.
    eventually("the write behind it reaches the server", async || {
        sent_transacts(&mock).len() == 2
    })
    .await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    assert!(behind.confirmed().await.unwrap().is_some());

    let listed = reactor
        .refused_page(None, PageLimit::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].kind, RefusalKind::Invalid);
    assert_eq!(listed[0].server_type.as_deref(), Some("validation-failed"));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_server_is_tried_again_a_set_number_of_times_and_no_more() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("transient");
    // Three attempts in all (`quick`).
    let (reactor, durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let queued = reactor.enqueue_write(todo("t1", "the server is failing")).await.unwrap();
    let event_id = queued.event_id().to_string();
    for attempt in 0..3 {
        eventually("the attempt reaches the server", async || {
            sent_transacts(&mock).len() == attempt + 1
        })
        .await;
        mock.send(Ctl::ReplyTransactWith {
            idx: attempt,
            status: 500,
            kind: "sql-exception".into(),
            message: "the database is restarting".into(),
        });
    }

    // After the third failure it stops: the write becomes a refusal that says
    // how many times it was tried, and nothing more is sent.
    assert!(queued.confirmed().await.is_err());
    let listed = reactor
        .refused_page(None, PageLimit::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].event_id, event_id);
    assert_eq!(listed[0].kind, RefusalKind::Refused);
    assert!(listed[0].message.contains("3 attempts"), "{}", listed[0].message);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(sent_transacts(&mock).len(), 3);
    assert!(outbox_ids(&durable).await.is_empty());
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_that_passes_is_retried_and_the_write_lands() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("transient-then-ok");
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let queued = reactor.enqueue_write(todo("t1", "second time lucky")).await.unwrap();
    eventually("the write reaches the server", async || sent_transacts(&mock).len() == 1).await;
    mock.send(Ctl::ReplyTransactWith {
        idx: 0,
        status: 429,
        kind: "rate-limited".into(),
        message: "slow down".into(),
    });
    eventually("it is sent again", async || sent_transacts(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });

    assert!(queued.confirmed().await.unwrap().is_some());
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_accepted_write_of_the_same_field_supersedes_the_refusal() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("supersede");
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let refused = reactor.enqueue_write(title_of("t1", "first try")).await.unwrap();
    eventually("the write reaches the server", async || sent_transacts(&mock).len() == 1).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    assert!(refused.confirmed().await.is_err());

    // A write to another row covers nothing of the refusal.
    let other = reactor.enqueue_write(title_of("t2", "another row")).await.unwrap();
    eventually("the second reaches the server", async || sent_transacts(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    other.confirmed().await.unwrap();
    assert_eq!(reactor.refused_counts().await.unwrap().superseded, 0);

    // The later write of the same field is accepted: what the refused one set
    // is on the server now, by a write made after it.
    let later = reactor.enqueue_write(title_of("t1", "second try")).await.unwrap();
    eventually("the third reaches the server", async || sent_transacts(&mock).len() == 3).await;
    mock.send(Ctl::ReplyTransact { idx: 2, ok: true });
    later.confirmed().await.unwrap();
    eventually("the refusal is marked superseded", async || {
        reactor.refused_counts().await.unwrap().superseded == 1
    })
    .await;
    reactor.stop().await;
}

/// What a host lists of the writes a store holds, waiting or refused, is
/// read: no transaction is committed for a count, a page or a page's bodies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_the_writes_a_store_holds_commits_nothing() {
    let path = temp_store("listed");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let name = |n: usize| format!("write-{n}");
    let steps = |n: usize| json!([["add-triple", format!("t{n}"), "todos/title", format!("title {n}")]]).to_string();
    durable
        .run(move |tx| {
            for n in 1..=5 {
                tx.enqueue(&NewWrite {
                    event_id: &name(n),
                    steps: &steps(n),
                    slots: &[],
                })?;
            }
            for n in 1..=3 {
                tx.refuse(
                    &name(n),
                    &Refusal {
                        kind: RefusalKind::PermissionDenied,
                        status: Some(400),
                        server_type: None,
                        message: "Permission denied",
                    },
                )?;
            }
            Ok(())
        })
        .await
        .expect("hold three refusals and two waiting writes");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri("ws://127.0.0.1:1/runtime/session");
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.expect("open the client");

    let before = durable.metrics();
    let ten = PageLimit::new(10).unwrap();
    let ids = |page: &[instant_client::durable::RefusedSummary]| -> Vec<String> {
        page.iter().map(|refused| refused.event_id.clone()).collect()
    };
    assert_eq!(reactor.refused_counts().await.unwrap().total, 3);
    let newest = reactor.refused_page(None, ten).await.unwrap();
    assert_eq!(ids(&newest), [name(3), name(2), name(1)]);
    let oldest = reactor.refused_page_oldest(None, ten).await.unwrap();
    assert_eq!(ids(&oldest), [name(1), name(2), name(3)]);
    assert_eq!(reactor.refused_id(&name(2)).await.unwrap(), Some(newest[1].id));
    assert_eq!(reactor.refused_write(&name(2)).await.unwrap().map(|refused| refused.id), Some(newest[1].id));
    assert_eq!(reactor.refused_body(newest[1].id).await.unwrap(), Some(steps(2)));

    // Each in the place it was asked for in, whether it waits or was
    // refused, and one the store does not hold as nothing.
    let asked = [name(4), name(1), "nobody".to_owned(), name(5)];
    let held = reactor.held_writes(&asked).await.unwrap();
    let held: Vec<Option<(bool, String)>> =
        held.into_iter().map(|held| held.map(|held| (held.refused, held.steps))).collect();
    assert_eq!(held, [Some((false, steps(4))), Some((true, steps(1))), None, Some((false, steps(5)))]);

    assert_eq!(durable.metrics().since(&before).commits, 0, "what is only read is not committed");
}

/// A refusal as an older store's rows leave one here: its steps and its slot
/// name the attribute by what it is called (`todos/title`), as that store
/// kept it. The store is opened, given the refusal, and handed to a client.
async fn open_holding_a_refusal_named(
    path: &PathBuf,
    url: &str,
    steps: &'static str,
    slot: Slot,
) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    durable
        .run(move |tx| {
            tx.enqueue(&NewWrite {
                event_id: "from-the-older-store",
                steps,
                slots: &[slot],
            })?;
            tx.refuse(
                "from-the-older-store",
                &Refusal {
                    kind: RefusalKind::PermissionDenied,
                    status: Some(400),
                    server_type: Some("permission-denied"),
                    message: "Permission denied: not perms-pass?",
                },
            )?;
            Ok(())
        })
        .await
        .expect("hold the refusal");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let reactor = Reactor::open(cfg, quick(), durable.clone())
        .await
        .expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_an_older_store_named_by_attribute_is_superseded_by_a_later_accepted_write() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("supersede-named");
    let (reactor, _durable) = open_holding_a_refusal_named(
        &path,
        &mock.url(),
        r#"[["add-triple","t1","todos/title","first try"]]"#,
        Slot::new("t1", "todos/title"),
    )
    .await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
    let counts = reactor.refused_counts().await.unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 0));

    // Another field of the same row covers nothing of it.
    let other = reactor
        .enqueue_write(json!([["add-triple", "t1", attr_id("todos", "status"), "open"]]))
        .await
        .unwrap();
    eventually("the first reaches the server", async || sent_transacts(&mock).len() == 1).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    other.confirmed().await.unwrap();
    assert_eq!(reactor.refused_counts().await.unwrap().superseded, 0);

    // This client names the attribute by the server's id. It is the slot the
    // refusal names `todos/title`: accepted, it covers it.
    let later = reactor.enqueue_write(title_of("t1", "second try")).await.unwrap();
    eventually("the second reaches the server", async || sent_transacts(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    later.confirmed().await.unwrap();
    eventually("the refusal is marked superseded", async || {
        reactor.refused_counts().await.unwrap().superseded == 1
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_names_its_attribute_sets_the_slot_a_write_by_id_sets() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("supersede-either-name");
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    // Refused as this client wrote it, by the server's id.
    let refused = reactor.enqueue_write(title_of("t1", "first try")).await.unwrap();
    eventually("the write reaches the server", async || sent_transacts(&mock).len() == 1).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    assert!(refused.confirmed().await.is_err());

    // The same field written by name, as a host's stored operations name it.
    let later = reactor
        .enqueue_write(json!([["add-triple", "t1", "todos/title", "second try"]]))
        .await
        .unwrap();
    eventually("the second reaches the server", async || sent_transacts(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    later.confirmed().await.unwrap();
    eventually("the refusal is marked superseded", async || {
        reactor.refused_counts().await.unwrap().superseded == 1
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_can_be_sent_again() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("send-again");
    let (reactor, durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let queued = reactor.enqueue_write(todo("t1", "refused once")).await.unwrap();
    let event_id = queued.event_id().to_string();
    eventually("the write reaches the server", async || sent_transacts(&mock).len() == 1).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: false });
    assert!(queued.confirmed().await.is_err());

    let id = reactor
        .refused_page(None, PageLimit::new(1).unwrap())
        .await
        .unwrap()[0]
        .id;
    let again = reactor.send_again(id).await.unwrap().expect("it was a refusal");
    assert_eq!(again.event_id(), event_id);
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);

    eventually("it is sent a second time", async || sent_transacts(&mock).len() == 2).await;
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    assert!(again.confirmed().await.unwrap().is_some());
    eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Frames of several writes
// ---------------------------------------------------------------------------

/// The rows each transact frame the server received writes, in the order of
/// its steps: one name for every run of steps on the same entity. With one
/// row a write, that is the writes of each frame.
fn frames_of_rows(mock: &Mock) -> Vec<Vec<String>> {
    mock.frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| {
            let mut rows: Vec<String> = Vec::new();
            for step in frame["tx-steps"].as_array().into_iter().flatten() {
                let row = step[1].as_str().unwrap_or_default().to_string();
                if rows.last() != Some(&row) {
                    rows.push(row);
                }
            }
            rows
        })
        .collect()
}

fn row(n: usize) -> String {
    format!("t{n:03}")
}

async fn accepted(queued: instant_client::reactor::QueuedWrite) -> Option<i64> {
    tokio::time::timeout(Duration::from_secs(10), queued.confirmed())
        .await
        .expect("answered in time")
        .expect("accepted")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_writes_made_offline_go_out_in_a_few_frames_not_a_hundred() {
    let addr = Mock::free_addr().await;
    let path = temp_store("offline-hundred");
    let (reactor, durable) = open(&path, &url_of(addr), quick()).await;

    let mut queued = Vec::new();
    for n in 0..100 {
        queued.push(reactor.enqueue_write(todo(&row(n), "made offline")).await.unwrap());
    }
    assert_eq!(outbox_ids(&durable).await.len(), 100);
    let before = durable.metrics();

    let mock = Mock::start_at(addr, Opts::default()).await;
    let mut tx_ids = Vec::new();
    for write in queued {
        tx_ids.push(accepted(write).await);
    }
    eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;

    // Every write reached the server once, in the order it was made.
    let frames = frames_of_rows(&mock);
    let sent: Vec<String> = frames.concat();
    assert_eq!(sent, (0..100).map(row).collect::<Vec<_>>());
    // In a few frames: 64 writes fill one, and the other 36 the next.
    let sizes: Vec<usize> = frames.iter().map(Vec::len).collect();
    assert!(frames.len() <= 4, "100 writes went out in {} frames: {sizes:?}", frames.len());
    // The writes of a frame are one transaction, so they share its id.
    tx_ids.dedup();
    assert_eq!(tx_ids.len(), frames.len(), "one transaction id a frame: {tx_ids:?}");

    // On disk, a frame's writes were marked accepted in one commit, and left
    // in one more.
    let disk = durable.metrics().since(&before);
    assert_eq!((disk.outbox_confirms, disk.outbox_removals), (100, 100));
    assert!(
        disk.commits <= 2 * frames.len() as u64,
        "{} commits for {} frames",
        disk.commits,
        frames.len()
    );
    println!(
        "MEASURED offline drain: 100 writes in {} frames {sizes:?}, {} commits to mark and remove them",
        frames.len(),
        disk.commits
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_made_with_nothing_on_the_wire_goes_at_once_and_later_ones_go_together() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("burst");
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    // Nothing is on the wire: the write is sent at once, alone, under its
    // own id.
    let first = reactor.enqueue_write(todo(&row(0), "first")).await.unwrap();
    let first_id = first.event_id().to_string();
    eventually("the first write is sent", async || sent_transacts(&mock).len() == 1).await;
    assert_eq!(sent_transacts(&mock), vec![(0, first_id.clone())]);

    // Five more are made while the server holds its answer. None is sent.
    let mut later = Vec::new();
    for n in 1..=5 {
        later.push(reactor.enqueue_write(todo(&row(n), "later")).await.unwrap());
    }
    let later_ids: Vec<String> = later.iter().map(|w| w.event_id().to_string()).collect();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(sent_transacts(&mock).len(), 1, "one frame of writes at a time");

    // The answer comes, and the five go in one frame.
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    assert!(accepted(first).await.is_some());
    eventually("the next frame is sent", async || sent_transacts(&mock).len() == 2).await;
    assert_eq!(frames_of_rows(&mock)[1], (1..=5).map(row).collect::<Vec<_>>());
    let frame_id = sent_transacts(&mock)[1].1.clone();
    assert!(
        !later_ids.contains(&frame_id) && frame_id != first_id,
        "a frame of several writes has an id of its own"
    );

    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    let mut tx_ids = Vec::new();
    for write in later {
        tx_ids.push(accepted(write).await);
    }
    tx_ids.dedup();
    assert_eq!(tx_ids.len(), 1, "one frame, one transaction: {tx_ids:?}");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_refused_write_among_twenty_is_found_and_the_other_nineteen_land() {
    // Wherever in the frame the refused write is.
    for bad_at in [0, 9, 14, 19] {
        let addr = Mock::free_addr().await;
        let path = temp_store(&format!("one-bad-at-{bad_at}"));
        let (reactor, durable) = open(&path, &url_of(addr), quick()).await;
        let mut errors = reactor.subscribe_mutation_errors().await.unwrap();

        let name = |n: usize| if n == bad_at { "bad".to_string() } else { row(n) };
        let mut queued = Vec::new();
        for n in 0..20 {
            queued.push(reactor.enqueue_write(todo(&name(n), "one of twenty")).await.unwrap());
        }
        let bad_id = queued[bad_at].event_id().to_string();

        let mock = Mock::start_at(
            addr,
            Opts {
                refuse_writes_touching: Some("bad".into()),
                ..Opts::default()
            },
        )
        .await;
        for (n, write) in queued.into_iter().enumerate() {
            let answer = tokio::time::timeout(Duration::from_secs(10), write.confirmed())
                .await
                .expect("answered in time");
            if n == bad_at {
                assert!(matches!(answer, Err(ClientError::ServerError(_))), "{answer:?}");
            } else {
                assert!(matches!(answer, Ok(Some(_))), "write {n} of a frame with a refused one: {answer:?}");
            }
        }

        // One refusal, and it is the refused write: told once, kept with the
        // server's words and its own steps.
        let error = errors.recv().await.unwrap();
        assert_eq!((error.failure, error.client_event_id.as_str()), (WriteFailure::PermissionDenied, bad_id.as_str()));
        assert!(errors.try_recv().is_err(), "no other write was refused");
        let counts = reactor.refused_counts().await.unwrap();
        assert_eq!(counts.total, 1);
        let listed = reactor.refused_page(None, PageLimit::new(10).unwrap()).await.unwrap();
        assert_eq!((listed[0].event_id.as_str(), listed[0].kind), (bad_id.as_str(), RefusalKind::PermissionDenied));
        let body: Value =
            serde_json::from_str(&reactor.refused_body(listed[0].id).await.unwrap().unwrap()).unwrap();
        assert_eq!(body, todo("bad", "one of twenty"));
        eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;

        // The server applied each of the other nineteen once, in order: the
        // frames it took are the ones without the refused write.
        let frames = frames_of_rows(&mock);
        let applied: Vec<String> = frames
            .iter()
            .filter(|rows| !rows.contains(&"bad".to_string()))
            .flatten()
            .cloned()
            .collect();
        assert_eq!(applied, (0..20).filter(|n| *n != bad_at).map(row).collect::<Vec<_>>());
        // The refused write was refused alone, under its own id, and never
        // sent after that.
        let alone = frames.iter().position(|rows| rows == &["bad".to_string()]).expect("sent alone");
        assert_eq!(sent_transacts(&mock)[alone].1, bad_id);
        assert!(frames[alone + 1..].iter().all(|rows| !rows.contains(&"bad".to_string())));
        let sizes: Vec<usize> = frames.iter().map(Vec::len).collect();
        assert!(frames.len() <= 10, "{} frames to find one refused write in 20: {sizes:?}", frames.len());
        println!(
            "MEASURED one refused write at place {bad_at} of 20: {} frames {sizes:?}",
            frames.len()
        );
        reactor.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_refused_writes_cost_a_frame_each_and_the_write_behind_them_lands() {
    let addr = Mock::free_addr().await;
    let path = temp_store("fifty-refused");
    let (reactor, durable) = open(&path, &url_of(addr), quick()).await;

    let mut queued = Vec::new();
    for n in 0..50 {
        queued.push(reactor.enqueue_write(todo(&format!("bad{n:02}"), "refused")).await.unwrap());
    }
    let valid = reactor.enqueue_write(todo("good", "taken")).await.unwrap();

    let mock = Mock::start_at(
        addr,
        Opts {
            refuse_writes_touching: Some("bad".into()),
            ..Opts::default()
        },
    )
    .await;
    assert!(accepted(valid).await.is_some(), "the write behind fifty refusals lands");
    for write in queued {
        assert!(write.confirmed().await.is_err());
    }
    assert_eq!(reactor.refused_counts().await.unwrap().total, 50);
    eventually("the outbox empties", async || outbox_ids(&durable).await.is_empty()).await;

    // After two refused frames in a row the writes go one at a time. Each
    // refused write is then refused in a frame of its own, once, and not
    // sent again; the good write is taken the first time it is sent alone.
    let frames = frames_of_rows(&mock);
    for n in 0..50 {
        let name = format!("bad{n:02}");
        let alone: Vec<usize> = frames
            .iter()
            .enumerate()
            .filter(|(_, rows)| rows.len() == 1 && rows[0] == name)
            .map(|(at, _)| at)
            .collect();
        assert_eq!(alone.len(), 1, "{name} was sent alone {} times", alone.len());
        assert!(
            frames[alone[0] + 1..].iter().all(|rows| !rows.contains(&name)),
            "{name} was sent again after it was refused"
        );
    }
    assert_eq!(frames.last().unwrap(), &vec!["good".to_string()]);
    assert!(frames.len() <= 53, "{} frames for 50 refused writes and 1 good one", frames.len());
    println!(
        "MEASURED 50 refused writes then 1 good one: {} frames, of which {} held several writes",
        frames.len(),
        frames.iter().filter(|rows| rows.len() > 1).count()
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_the_server_would_read_differently_together_do_not_share_a_frame() {
    let addr = Mock::free_addr().await;
    let path = temp_store("frames-apart");
    let (reactor, _durable) = open(&path, &url_of(addr), quick()).await;
    let title = attr_id("todos", "title");
    let create = json!({"mode": "create"});
    let update = json!({"mode": "update"});

    let writes = [
        // Two plain writes of different rows: one frame.
        json!([["add-triple", "a", title, "one"]]),
        json!([["add-triple", "b", title, "two"]]),
        // A delete is read against the rows as they were before the frame,
        // and run before or after every add of it: alone.
        json!([["delete-entity", "a", "todos"]]),
        // The row made again after its delete: a frame of its own, so the
        // server runs the three in the order they were made.
        json!([["add-triple", "a", title, "again"]]),
        // Made, then made again with `create`: alone the second is refused,
        // so it must not pass by riding with the first.
        json!([["add-triple", "c", title, "made", create]]),
        json!([["add-triple", "c", title, "made twice", create]]),
        // Made, then changed with `update`: the server checks that against
        // the rows before the frame, where there is no such row yet.
        json!([["add-triple", "d", title, "made"]]),
        json!([["add-triple", "d", title, "changed", update]]),
        // A row named by a lookup is found before the frame's rows exist.
        json!([["add-triple", [attr_id("todos", "id"), "e"], title, "by lookup"]]),
        // Plain again, and together again.
        json!([["add-triple", "f", title, "six"]]),
        json!([["add-triple", "g", title, "seven"]]),
    ];
    let mut queued = Vec::new();
    for steps in &writes {
        queued.push(reactor.enqueue_write(steps.clone()).await.unwrap());
    }

    let mock = Mock::start_at(addr, Opts::default()).await;
    for write in queued {
        accepted(write).await;
    }
    let sent: Vec<Vec<Value>> = mock
        .frames_with_op("transact")
        .into_iter()
        .map(|(_, frame)| frame["tx-steps"].as_array().cloned().unwrap_or_default())
        .collect();
    let steps_of = |range: std::ops::Range<usize>| -> Vec<Value> {
        writes[range]
            .iter()
            .flat_map(|steps| steps.as_array().cloned().unwrap_or_default())
            .collect()
    };
    let expected = vec![
        steps_of(0..2),
        steps_of(2..3),
        steps_of(3..5),
        steps_of(5..7),
        steps_of(7..8),
        steps_of(8..9),
        steps_of(9..11),
    ];
    assert_eq!(sent, expected);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frame_the_server_fails_for_now_is_sent_again_one_write_at_a_time() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("frame-fails-for-now");
    let (reactor, durable) = open(&path, &mock.url(), quick()).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let first = reactor.enqueue_write(todo(&row(0), "first")).await.unwrap();
    eventually("the first write is sent", async || sent_transacts(&mock).len() == 1).await;
    let mut later = Vec::new();
    for n in 1..=3 {
        later.push(reactor.enqueue_write(todo(&row(n), "later")).await.unwrap());
    }
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    accepted(first).await;
    eventually("the three go in one frame", async || sent_transacts(&mock).len() == 2).await;
    assert_eq!(frames_of_rows(&mock)[1], (1..=3).map(row).collect::<Vec<_>>());

    // The server cannot take the frame right now. That is no write's fault:
    // none is counted against, none is refused.
    mock.send(Ctl::ReplyTransactWith {
        idx: 1,
        status: 503,
        kind: "timeout".into(),
        message: "the database is busy".into(),
    });
    eventually("the oldest of the three is sent alone", async || sent_transacts(&mock).len() == 3).await;
    assert_eq!(frames_of_rows(&mock)[2], vec![row(1)]);
    assert_eq!(sent_transacts(&mock)[2].1, later[0].event_id());
    let attempts: Vec<u32> = durable
        .run(|tx| tx.load_outbox())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.attempts)
        .collect();
    assert_eq!(attempts, vec![0, 0, 0], "a frame's failure is counted against no write");

    // It is taken, and the frames are full again.
    mock.send(Ctl::ReplyTransact { idx: 2, ok: true });
    eventually("the other two go together", async || sent_transacts(&mock).len() == 4).await;
    assert_eq!(frames_of_rows(&mock)[3], vec![row(2), row(3)]);
    mock.send(Ctl::ReplyTransact { idx: 3, ok: true });
    for write in later {
        accepted(write).await;
    }
    assert_eq!(reactor.refused_counts().await.unwrap().total, 0);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frame_the_server_never_answers_stops_holding_the_writes_behind_it() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let path = temp_store("no-answer");
    let options = quick().with_write_answer_timeout(Duration::from_millis(150));
    let (reactor, _durable) = open(&path, &mock.url(), options).await;
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    let unanswered = reactor.enqueue_write(todo(&row(0), "no answer")).await.unwrap();
    eventually("the first write is sent", async || sent_transacts(&mock).len() == 1).await;
    let behind = reactor.enqueue_write(todo(&row(1), "behind it")).await.unwrap();

    // No answer comes. After the wait the write behind is sent; the
    // unanswered one is not sent a second time on this connection, where the
    // server may yet apply it.
    eventually("the write behind is sent", async || sent_transacts(&mock).len() == 2).await;
    assert_eq!(frames_of_rows(&mock), vec![vec![row(0)], vec![row(1)]]);
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    accepted(behind).await;
    assert_eq!(reactor.liveness().await.pending_writes, 1, "the unanswered write is still held");

    // The answer comes late, and is still taken.
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    accepted(unanswered).await;
    assert_eq!(sent_transacts(&mock).len(), 2);
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Reading with no server
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_seen_before_are_shown_on_a_launch_with_no_server_and_writes_go_on_top() {
    let path = temp_store("cached-rows");
    let mock = Mock::start(Opts::default()).await;
    {
        mock.put("todos", "t1", json!({"title": "from the server"}));
        let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
        let mut todos = reactor.subscribe(json!({"todos": {}})).await;
        wait_for_rows(&mut todos, &[("t1", "from the server")]).await;
        reactor.stop().await;
    }

    // The next launch finds its server gone.
    mock.stop_listening().await;
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    wait_for_rows(&mut todos, &[("t1", "from the server")]).await;

    // A write made now shows over the rows from disk, and waits.
    reactor.enqueue_write(todo("t2", "made offline")).await.unwrap();
    wait_for_rows(&mut todos, &[("t1", "from the server"), ("t2", "made offline")]).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refresh_delta_reaches_the_disk_as_the_rows_it_changed() {
    let path = temp_store("delta-on-disk");
    let mock = Mock::start(Opts {
        send_versions: true,
        ..Opts::default()
    })
    .await;
    {
        mock.put("todos", "t1", json!({"title": "one"}));
        mock.put("todos", "t2", json!({"title": "two"}));
        let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
        let mut todos = reactor.subscribe(json!({"todos": {}})).await;
        wait_for_rows(&mut todos, &[("t1", "one"), ("t2", "two")]).await;

        mock.send(Ctl::SendRaw(json!({
            "op": "refresh-ok",
            "processed-tx-id": 3,
            "computations": [{
                "instaql-query": {"todos": {}},
                "version": 2,
                "instaql-delta": {
                    "base-version": 1,
                    "added": [
                        ["t1", attr_id("todos", "title"), "one, edited", 30],
                        ["t3", attr_id("todos", "id"), "t3", 31],
                        ["t3", attr_id("todos", "title"), "three", 31]
                    ],
                    "removed": [],
                    "removed-entities": ["t2"]
                }
            }]
        })));
        wait_for_rows(&mut todos, &[("t1", "one, edited"), ("t3", "three")]).await;
        reactor.stop().await;
    }

    mock.stop_listening().await;
    let (reactor, _durable) = open(&path, &mock.url(), quick()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    wait_for_rows(&mut todos, &[("t1", "one, edited"), ("t3", "three")]).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_signed_in_user_is_kept_and_the_next_launch_signs_in_as_them_with_no_token_given() {
    let user = json!({"id": "u-1", "email": "someone@example.test", "refresh_token": "the-users-token"});
    let mock = Mock::start(Opts {
        user: Some(user.clone()),
        ..Opts::default()
    })
    .await;
    let path = temp_store("signed-in");
    {
        // A launch that was handed the token, as the one after a sign-in is.
        let durable = Durable::open(&path, DurableOptions::default()).unwrap();
        let cfg = ConnectionConfig::user("app", "the-users-token").with_ws_uri(&mock.url());
        let reactor = Reactor::open(cfg, quick(), durable.clone()).await.unwrap();
        reactor.start().await.unwrap();
        reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();
        assert_eq!(reactor.user().await, Some(user.clone()));
        // The user the server named in its init-ok is in the store.
        eventually("the user is kept", async || {
            let kept = durable.run(|tx| tx.load_user()).await.unwrap();
            kept.and_then(|json| serde_json::from_str::<Value>(&json).ok()) == Some(user.clone())
        })
        .await;
        reactor.stop().await;
    }

    // The next launch is handed no token at all.
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();
    let cfg = ConnectionConfig::anonymous("app").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable).await.unwrap();
    reactor.start().await.unwrap();
    reactor.wait_for_attrs(Duration::from_secs(5)).await.unwrap();

    // Its init carries the kept user's token, so the server knows it as them.
    let inits = mock.frames_with_op("init");
    assert_eq!(inits.len(), 2);
    assert_eq!(inits[0].1["refresh-token"], json!("the-users-token"));
    assert_eq!(inits[1].1["refresh-token"], json!("the-users-token"), "read from the store");
    assert!(inits[1].1.get("__admin-token").is_none());
    assert_eq!(reactor.user().await, Some(user));
    reactor.stop().await;
}

/// #3445 (build 524): the server's hello names the user by its own fields
/// (`id`, `email`, `isGuest`…) and never by the refresh token. The token the
/// session opened with is the only one there is, so the user the store keeps
/// must carry it, or the next launch opens as nobody and every write is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hello_that_names_the_user_without_a_token_keeps_the_token_the_session_opened_with() {
    // The shape the real server sends: no refresh_token.
    let server_user =
        json!({"id": "u-1", "email": "someone@example.test", "isGuest": false, "type": "user"});
    let mock = Mock::start(Opts {
        user: Some(server_user.clone()),
        ..Opts::default()
    })
    .await;
    let path = temp_store("hello-without-token");
    {
        let durable = Durable::open(&path, DurableOptions::default()).unwrap();
        let cfg = ConnectionConfig::user("app", "the-users-token").with_ws_uri(&mock.url());
        let reactor = Reactor::open(cfg, quick(), durable.clone()).await.unwrap();
        reactor.start().await.unwrap();
        reactor
            .wait_for_attrs(Duration::from_secs(5))
            .await
            .unwrap();
        eventually("the user is kept with the session's token", async || {
            let kept = durable.run(|tx| tx.load_user()).await.unwrap();
            kept.and_then(|json| serde_json::from_str::<Value>(&json).ok())
                .is_some_and(|u| u["id"] == "u-1" && u["refresh_token"] == "the-users-token")
        })
        .await;
        reactor.stop().await;
    }

    // Launch 2 is handed no token: it must sign in as him from the store.
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();
    let cfg = ConnectionConfig::anonymous("app").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.unwrap();
    reactor.start().await.unwrap();
    reactor
        .wait_for_attrs(Duration::from_secs(5))
        .await
        .unwrap();
    let inits = mock.frames_with_op("init");
    assert_eq!(inits.len(), 2);
    assert_eq!(
        inits[1].1["refresh-token"],
        json!("the-users-token"),
        "the second launch opens as the user, from the token the store kept"
    );
    // And its own hello does not drop the token again.
    reactor.stop().await;
    let kept: Value = serde_json::from_str(
        &durable
            .run(|tx| tx.load_user())
            .await
            .unwrap()
            .expect("a user is kept"),
    )
    .unwrap();
    assert_eq!(kept["refresh_token"], "the-users-token");
    assert_eq!(
        kept["email"], "someone@example.test",
        "with the server's fields"
    );
}

/// #3445: a session opened with no token is told of no user. That says
/// nothing about who the device belongs to: only a sign-out forgets the
/// stored user, never a hello.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_anonymous_hello_never_erases_the_stored_user() {
    let mock = Mock::start(Opts::default()).await;
    let path = temp_store("anonymous-hello");
    let kept_user = r#"{"id":"u-1","type":"user"}"#;
    {
        let durable = Durable::open(&path, DurableOptions::default()).unwrap();
        durable
            .run(move |tx| tx.save_user(Some(kept_user)))
            .await
            .unwrap();
    }
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();
    let cfg = ConnectionConfig::anonymous("app").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.unwrap();
    reactor.start().await.unwrap();
    reactor
        .wait_for_attrs(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(reactor.user().await, None, "the server named nobody");
    // Give the store's writer its turn, then read what it holds.
    tokio::time::sleep(Duration::from_millis(200)).await;
    reactor.stop().await;
    assert_eq!(
        durable.run(|tx| tx.load_user()).await.unwrap().as_deref(),
        Some(kept_user),
        "the hello of a session with no token left the stored user alone"
    );
}

/// #3445: a session that opens with the stored user's token and is told of
/// no user keeps the user too. Forgetting it made the next launch a new
/// guest, and every write the device held lost its owner (Build 524); only a
/// sign-out forgets the user.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hello_that_names_nobody_to_a_token_keeps_the_stored_user() {
    let mock = Mock::start(Opts::default()).await;
    let path = temp_store("nobody-for-a-token");
    let kept_user = r#"{"id":"u-1","refresh_token":"t-1","type":"user"}"#;
    {
        let durable = Durable::open(&path, DurableOptions::default()).unwrap();
        durable
            .run(move |tx| tx.save_user(Some(kept_user)))
            .await
            .unwrap();
    }
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();
    let cfg = ConnectionConfig::anonymous("app").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.unwrap();
    reactor.start().await.unwrap();
    reactor
        .wait_for_attrs(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(reactor.user().await, None, "the server named nobody");
    // Give the store's writer its turn, then read what it holds.
    tokio::time::sleep(Duration::from_millis(200)).await;
    reactor.stop().await;
    assert_eq!(
        durable.run(|tx| tx.load_user()).await.unwrap().as_deref(),
        Some(kept_user),
        "a hello that named nobody to the stored user's token left the user alone"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_id_is_the_same_after_a_restart() {
    let nowhere = Mock::free_addr().await;
    let path = temp_store("local-id");
    let first = {
        let (reactor, _durable) = open(&path, &url_of(nowhere), quick()).await;
        let id = reactor.get_local_id("device").await;
        reactor.stop().await;
        id
    };
    let (reactor, _durable) = open(&path, &url_of(nowhere), quick()).await;
    assert_eq!(reactor.get_local_id("device").await, first);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_made_for_one_server_is_not_opened_for_another() {
    let path = temp_store("owner");
    let one = Mock::free_addr().await;
    let other = Mock::free_addr().await;
    {
        let (reactor, _durable) = open(&path, &url_of(one), quick()).await;
        reactor.enqueue_write(todo("t1", "for the first server")).await.unwrap();
        reactor.stop().await;
    }
    let durable = Durable::open(&path, DurableOptions::default()).unwrap();
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&url_of(other));
    let opened = Reactor::open(cfg, quick(), durable).await;
    assert!(
        matches!(opened, Err(ClientError::Persistence(_))),
        "a write held for one server must not be sent to another"
    );
}

// ---------------------------------------------------------------------------
// Paused, and resumed
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_client_holds_no_socket_gives_nothing_up_and_goes_on_when_resumed() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("paused");
    let (reactor, durable) = open(&path, &mock.url(), quick()).await;
    let mut rows = reactor.subscribe(json!({"todos": {}})).await;
    wait_for_rows(&mut rows, &[("t1", "one")]).await;
    assert_eq!(mock.conn_count(), 1);
    assert!(!reactor.is_paused());

    reactor.pause().await;
    assert!(reactor.is_paused());
    assert_eq!(
        reactor.connection_status(),
        ConnectionStatus::Closed,
        "the socket is closed when pause returns"
    );

    // A write made while paused is held and shown, as one made offline is.
    let queued = reactor
        .enqueue_write(todo("t2", "made while paused"))
        .await
        .expect("held");
    let event_id = queued.event_id().to_string();
    assert_eq!(outbox_ids(&durable).await, vec![event_id.clone()]);
    wait_for_rows(&mut rows, &[("t1", "one"), ("t2", "made while paused")]).await;

    // Several times the longest wait between attempts: no socket is made.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(mock.conn_count(), 1, "a paused client does not reconnect");
    assert_eq!(reactor.connection_status(), ConnectionStatus::Closed);
    assert!(sent_transacts(&mock).is_empty(), "nothing is sent while paused");
    // Pausing twice is pausing once.
    reactor.pause().await;

    // Resumed: one new socket, and the write is sent over it under its id.
    reactor.resume();
    let tx_id = tokio::time::timeout(Duration::from_secs(5), queued.confirmed())
        .await
        .expect("answered in time")
        .expect("accepted");
    assert!(tx_id.is_some());
    assert_eq!(sent_transacts(&mock), vec![(1, event_id)]);
    assert_eq!(mock.conn_count(), 2);

    // The subscription made before the pause is live over the new socket.
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::Refresh { only: vec![] });
    let timed_out = tokio::time::timeout(
        Duration::from_secs(5),
        rows.wait_for(|state| titles(state).iter().any(|(id, _)| id == "t3")),
    )
    .await
    .is_err();
    assert!(
        !timed_out,
        "the subscriber holds {:?}",
        titles(&rows.borrow())
    );
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_paused_before_it_starts_connects_only_when_resumed() {
    let mock = Mock::start(Opts::default()).await;
    let path = temp_store("paused-first");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, quick(), durable.clone())
        .await
        .expect("open the client");
    reactor.pause().await;
    reactor.start().await.expect("start");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(mock.conn_count(), 0, "no socket until it is resumed");

    reactor.resume();
    eventually("it connects", async || {
        reactor.connection_status() == ConnectionStatus::Authenticated
    })
    .await;
    assert_eq!(mock.conn_count(), 1);

    // Stopped while paused: `stop` returns, and it stays stopped.
    reactor.pause().await;
    tokio::time::timeout(Duration::from_secs(2), reactor.stop())
        .await
        .expect("stop returns while paused");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(mock.conn_count(), 1);
}
