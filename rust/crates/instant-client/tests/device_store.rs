//! The device's one copy of every entity, read through a real client against
//! the in-process fake server.
//!
//! A query's result is kept under that query. A host that asks the device
//! what it holds (a list read with no query open, a page cut another way)
//! must find every entity any query brought and every write of its own, kept
//! once, whichever query brought it:
//!
//! ```text
//!   query A's result ─┐
//!   query B's result ─┼─▶ one row an entity ─▶ read by namespace, by a
//!   this device's     │   (attributes by      value, or by ids, with the
//!   accepted writes  ─┘    what they are      writes the server has not
//!                          called)            answered laid on top
//! ```

mod support;

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;

use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::device::{Rows, Scope};
use instant_client::persist::WriteState;
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;
use support::*;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-device-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn quick() -> ClientOptions {
    ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_retry(Duration::from_millis(10), Duration::from_millis(40))
}

async fn open(path: &PathBuf, url: &str) -> (Reactor, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let reactor = Reactor::open(cfg, quick(), durable.clone()).await.expect("open the client");
    reactor.start().await.expect("start");
    (reactor, durable)
}

fn todo(id: &str, title: &str) -> Value {
    json!([
        ["add-triple", id, attr_id("todos", "id"), id],
        ["add-triple", id, attr_id("todos", "title"), title],
    ])
}

/// Each entity's value of `attr`, by id.
fn values(rows: &Rows, attr: &str) -> BTreeMap<String, String> {
    rows.entities
        .iter()
        .map(|(id, facts)| {
            let value = facts
                .iter()
                .find(|fact| &*fact.attr == attr)
                .map(|fact| fact.value.to_json().as_str().unwrap_or_default().to_string())
                .unwrap_or_default();
            (id.to_text().unwrap_or_default(), value)
        })
        .collect()
}

fn titles(rows: &Rows) -> BTreeMap<String, String> {
    values(rows, "todos/title")
}

fn held(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs.iter().map(|(id, title)| (id.to_string(), title.to_string())).collect()
}

async fn wait_for_count(rx: &mut tokio::sync::watch::Receiver<QueryState>, ns: &str, count: usize) {
    let found = |state: &QueryState| {
        state.data().and_then(|d| d.get(ns)).and_then(|rows| rows.as_array()).map_or(0, Vec::len)
    };
    let timed_out = tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|state| found(state) == count))
        .await
        .is_err();
    if timed_out {
        panic!("the subscriber holds {} rows of {ns}, not {count}", found(&rx.borrow()));
    }
}

/// The device's rows of a namespace, once they are what `expected` says.
async fn eventually_titles(reactor: &Reactor, what: &str, expected: &BTreeMap<String, String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = reactor.device_read(Scope::of("todos")).await.expect("read the device");
        if &titles(&rows) == expected {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{what}: the device holds {:?}, not {expected:?}", titles(&rows));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// What queries brought
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_one_query_brought_is_read_with_no_query_and_after_a_relaunch() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "done"}));
    mock.put("notes", "n1", json!({"title": "a note"}));
    let path = temp_store("brought");
    {
        let (reactor, durable) = open(&path, &mock.url()).await;
        let mut todos = reactor.subscribe(json!({"todos": {}})).await;
        wait_for_count(&mut todos, "todos", 2).await;
        eventually_titles(&reactor, "after the first result", &held(&[("t1", "one"), ("t2", "two")])).await;

        // Read by a value: the rows of the namespace that hold it.
        let done = reactor
            .device_read(Scope::of("todos").with("todos/status", json!("done")))
            .await
            .expect("read by a value");
        assert_eq!(titles(&done), held(&[("t2", "two")]));

        // Another namespace was never asked for: the device holds none of it.
        let notes = reactor.device_read(Scope::of("notes")).await.expect("read notes");
        assert!(notes.entities.is_empty(), "no query brought a note");

        // By ids: what is held, and which ids are not.
        let some = reactor
            .device_entities(vec!["t1".to_string(), "t404".to_string()], Vec::new())
            .await
            .expect("read by ids");
        assert_eq!(titles(&some), held(&[("t1", "one")]));
        assert_eq!(some.gone.iter().filter_map(|id| id.to_text()).collect::<Vec<_>>(), ["t404"]);

        durable.flush().await.expect("flush");
        reactor.stop().await;
    }

    // Relaunched with no server and no query open: the rows are still read.
    mock.stop_listening().await;
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read after a relaunch");
    assert_eq!(titles(&rows), held(&[("t1", "one"), ("t2", "two")]));
    assert_eq!(values(&rows, "todos/status"), held(&[("t1", "open"), ("t2", "done")]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_queries_that_bring_one_entity_keep_it_once_and_a_change_reaches_it() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "done"}));
    let path = temp_store("shared");
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let mut all = reactor.subscribe(json!({"todos": {}})).await;
    let mut done = reactor.subscribe(json!({"todos": {"$": {"where": {"status": "done"}}}})).await;
    wait_for_count(&mut all, "todos", 2).await;
    wait_for_count(&mut done, "todos", 1).await;
    eventually_titles(&reactor, "both results in", &held(&[("t1", "one"), ("t2", "two")])).await;

    mock.put("todos", "t2", json!({"title": "two, again", "status": "done"}));
    mock.send(Ctl::Refresh { only: vec![] });
    eventually_titles(&reactor, "the change", &held(&[("t1", "one"), ("t2", "two, again")])).await;

    // It leaves one query's result and stays in the other's: the device
    // keeps it, with what the server now says of it.
    mock.put("todos", "t2", json!({"title": "two, again", "status": "open"}));
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for_count(&mut done, "todos", 0).await;
    eventually_titles(&reactor, "left one result", &held(&[("t1", "one"), ("t2", "two, again")])).await;

    // Deleted on the server: no query holds it, and the device lets it go.
    mock.delete("todos", "t2");
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for_count(&mut all, "todos", 1).await;
    eventually_titles(&reactor, "deleted on the server", &held(&[("t1", "one")])).await;
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// This device's writes
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_has_not_answered_is_laid_over_what_the_device_holds() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    let path = temp_store("unanswered");
    {
        let (reactor, durable) = open(&path, &mock.url()).await;
        let mut todos = reactor.subscribe(json!({"todos": {}})).await;
        wait_for_count(&mut todos, "todos", 1).await;
        eventually_titles(&reactor, "the first result", &held(&[("t1", "one")])).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
    }
    mock.stop_listening().await;

    // Offline: a new row and a change of a held one, neither answered.
    let (reactor, durable) = open(&path, &mock.url()).await;
    reactor.enqueue_write(todo("t9", "made offline")).await.expect("held");
    reactor
        .enqueue_write(json!([["add-triple", "t1", attr_id("todos", "title"), "one, changed"]]))
        .await
        .expect("held");
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read");
    assert_eq!(titles(&rows), held(&[("t1", "one, changed"), ("t9", "made offline")]));
    // The changed row keeps what the write did not touch.
    assert_eq!(values(&rows, "todos/status").get("t1").map(String::as_str), Some("open"));
    let one = reactor.device_entities(vec!["t9".to_string()], Vec::new()).await.expect("read by id");
    assert_eq!(titles(&one), held(&[("t9", "made offline")]));
    durable.flush().await.expect("flush");
    reactor.stop().await;

    // And again after a relaunch, still offline: the writes are in the outbox.
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read after a relaunch");
    assert_eq!(titles(&rows), held(&[("t1", "one, changed"), ("t9", "made offline")]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_server_took_is_kept_with_no_query_open() {
    let mock = Mock::start(Opts::default()).await;
    let path = temp_store("taken");
    {
        let (reactor, durable) = open(&path, &mock.url()).await;
        reactor.transact(todo("t5", "written here")).await.expect("the server takes it");
        eventually_titles(&reactor, "the write", &held(&[("t5", "written here")])).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
    }
    mock.stop_listening().await;
    let (reactor, durable) = open(&path, &mock.url()).await;
    let line = durable.run(|tx| tx.load_outbox()).await.expect("read the outbox");
    assert!(
        line.iter().all(|write| write.state == WriteState::Confirmed),
        "the server took the write: none waits that would be laid over the rows"
    );
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read after a relaunch");
    assert_eq!(titles(&rows), held(&[("t5", "written here")]));
    reactor.stop().await;
}

/// A write the server took stays in the client's line until every open query's
/// answer has passed it. After a reconnect that is until the slowest query is
/// answered again, and for one the server keeps failing it is far longer. The
/// write's values are in the device's rows by then, and the server may have
/// said newer ones since: they are what is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_the_server_says_after_it_took_a_write_is_what_is_read() {
    let mock = Mock::start(by_hand::waiting_for_the_test()).await;
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("notes", "n1", json!({"title": "a note"}));
    let path = temp_store("newer");
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    let mut notes = reactor.subscribe(json!({"notes": {}})).await;
    by_hand::answer(&mock, &by_hand::asking(&mock, "todos", 0).await, 1);
    by_hand::answer(&mock, &by_hand::asking(&mock, "notes", 0).await, 1);
    wait_for_count(&mut todos, "todos", 1).await;
    wait_for_count(&mut notes, "notes", 1).await;

    let title = attr_id("todos", "title");
    let ours = reactor.enqueue_write(json!([["add-triple", "t1", title, "ours"]])).await.expect("held");
    by_hand::request(&mock, "transact", 0).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    ours.confirmed().await.expect("the server takes it");
    eventually_titles(&reactor, "this device's own", &held(&[("t1", "ours")])).await;

    // The connection is lost, another device names the row, and the new
    // connection answers the todos before the notes.
    mock.send(Ctl::DropAll);
    mock.put("todos", "t1", json!({"title": "theirs", "status": "open"}));
    by_hand::asking(&mock, "notes", 1).await;
    by_hand::answer(&mock, &by_hand::asking(&mock, "todos", 1).await, 900);
    eventually_titles(&reactor, "the server's newer word", &held(&[("t1", "theirs")])).await;
    assert_eq!(reactor.liveness().await.pending_writes, 1, "the write is still in the line");

    // By its id as well as in a list.
    let one = reactor.device_entities(vec!["t1".to_string()], Vec::new()).await.expect("read by id");
    assert_eq!(titles(&one), held(&[("t1", "theirs")]));

    // A write made now is this device's newest word, and is shown over it.
    reactor.enqueue_write(json!([["add-triple", "t1", title, "ours again"]])).await.expect("held");
    eventually_titles(&reactor, "the unanswered write", &held(&[("t1", "ours again")])).await;
    reactor.stop().await;
}

/// A write may use an attribute that an earlier one makes. The server takes
/// the earlier one, and says nothing of its catalog until some query of this
/// client's changes: what the client knows the attribute by is the write
/// that made it, whether that one stays in the line or leaves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_uses_an_attribute_a_taken_one_made_stays_shown() {
    let mood = "0d0d0d0d-0000-4000-8000-000000000001";
    let of = |id: &str, says: &str| json!([["add-triple", id, attr_id("todos", "id"), id], ["add-triple", id, mood, says]]);
    for a_query_is_open in [true, false] {
        let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
        let path = temp_store(&format!("made-attribute-{a_query_is_open}"));
        let (reactor, durable) = open(&path, &mock.url()).await;
        reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("a session");
        let _todos = match a_query_is_open {
            true => {
                let mut todos = reactor.subscribe(json!({"todos": {}})).await;
                wait_for_count(&mut todos, "todos", 0).await;
                Some(todos)
            }
            false => None,
        };
        let made = json!({"id": mood, "value-type": "blob", "cardinality": "one",
                          "forward-identity": ["f-todos-mood", "todos", "mood"]});
        let mut first = of("t1", "calm");
        first.as_array_mut().unwrap().insert(0, json!(["add-attr", made]));
        let maker = reactor.enqueue_write(first).await.expect("held");
        by_hand::request(&mock, "transact", 0).await;
        reactor.enqueue_write(of("t2", "glad")).await.expect("held");
        let both = held(&[("t1", "calm"), ("t2", "glad")]);
        let moods = async || {
            let rows = reactor.device_read(Scope::of("todos")).await.expect("read the device");
            values(&rows, "todos/mood")
        };
        assert_eq!(moods().await, both, "neither is answered; a query is open: {a_query_is_open}");
        mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
        maker.confirmed().await.expect("the server takes it");
        assert_eq!(moods().await, both, "the maker is taken; a query is open: {a_query_is_open}");
        durable.flush().await.expect("flush");
        reactor.stop().await;
        drop((reactor, durable));

        // The next launch, with no server to ask.
        mock.stop_listening().await;
        let (reactor, _durable) = open(&path, &mock.url()).await;
        let rows = reactor.device_read(Scope::of("todos")).await.expect("read the device");
        assert_eq!(values(&rows, "todos/mood"), both, "the next launch; a query was open: {a_query_is_open}");
        reactor.stop().await;
    }
}

/// An app is updated: its new version declares a field, and the device has
/// not heard from the server since. What it writes of the field is shown at
/// once, with the rest of the write, and at the next launch; it is sent by
/// the server's own id for the field once a session says it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_declared_since_the_last_session_is_shown_before_the_next() {
    let home = line::Home::used("grown").await;
    let declared = || {
        let fields = ["id", "title", "color"].map(|field| {
            json!({"id": format!("todos/{field}"), "value-type": "blob", "cardinality": "one",
                   "forward-identity": [format!("declared-{field}"), "todos", field]})
        });
        serde_json::from_value(json!(fields)).expect("a catalog")
    };
    let painted = json!([
        ["add-triple", "t1", "todos/id", "t1"],
        ["add-triple", "t1", "todos/title", "painted"],
        ["add-triple", "t1", "todos/color", "red"],
    ]);
    let (title, color) = (held(&[("t1", "painted")]), held(&[("t1", "red")]));
    for launch in ["the launch it is made in", "the next"] {
        let (reactor, durable) = home.opened().await;
        reactor.declare_attrs(declared()).await;
        let mut listed = reactor.subscribe(json!({"todos": {}})).await;
        if launch == "the launch it is made in" {
            reactor.enqueue_named_as("w1".into(), painted.clone(), None, None).await.expect("held");
        }
        let rows = reactor.device_read(Scope::of("todos")).await.expect("read");
        assert_eq!((titles(&rows), values(&rows, "todos/color")), (title.clone(), color.clone()), "{launch}");
        let red = Scope::of("todos").with("todos/color", json!("red"));
        assert_eq!(titles(&reactor.device_read(red).await.expect("read by the field")), title, "{launch}");
        wait_for_count(&mut listed, "todos", 1).await;
        assert_eq!(listed.borrow().data().expect("rows")["todos"][0]["color"], json!("red"), "{launch}");
        durable.flush().await.expect("flush");
        reactor.stop().await;
    }

    let of_the_servers = json!({"id": "a-todos-color", "value-type": "blob", "cardinality": "one",
                                "forward-identity": ["f-todos-color", "todos", "color"]});
    let mock = home.serve(Opts { extra_attrs: vec![of_the_servers], ..Opts::default() }).await;
    let (reactor, _durable) = home.opened().await;
    reactor.declare_attrs(declared()).await;
    reactor.start().await.expect("start");
    line::eventually("the write is taken", async || line::waiting(&reactor).await.is_empty()).await;
    let sent = &mock.frames_with_op("transact")[0].1["tx-steps"];
    assert_eq!(sent[2], json!(["add-triple", "t1", "a-todos-color", "red"]));
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read");
    assert_eq!((titles(&rows), values(&rows, "todos/color")), (title, color), "once it is taken");
    reactor.stop().await;
}

/// The user changes while a write waits and no server can be reached: someone
/// signs in over a guest, a token is renewed, someone signs out. What waits is
/// this device's whoever the user is: it stays on every list, with what is
/// written after, and the next session, the new user's, sends all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_waits_stays_shown_when_the_user_changes_with_no_server() {
    let home = line::Home::used("another-user").await;
    let (reactor, _durable) = home.started().await;
    let mut listed = line::todos(&reactor).await;
    let read = async || titles(&reactor.device_read(Scope::of("todos")).await.expect("read the device"));

    let mut all = vec![("t1", "as a guest")];
    line::write(&reactor, "t1", "as a guest").await;
    let someone = json!({"id": "u2", "refresh_token": "theirs"});
    for (user, id, title) in [(Some(someone), "t2", "signed in"), (None, "t3", "signed out")] {
        reactor.set_stored_user(user, true).await.expect("another user");
        assert_eq!(read().await, held(&all), "what waited, once {title}");
        line::write(&reactor, id, title).await;
        all.push((id, title));
        assert_eq!(read().await, held(&all), "with what is written once {title}");
        line::shows(&mut listed, &all).await;
    }

    let mock = home.serve(Opts::default()).await;
    line::eventually("the next session sends all of it", async || line::waiting(&reactor).await.is_empty()).await;
    assert_eq!(mock.frames_with_op("transact").len(), 3);
    assert_eq!(read().await, held(&all), "once the server has them");
    reactor.stop().await;
}

/// A client that writes by the names of fields makes the attribute of one
/// that nobody wrote before. The server has it once it took the write, and
/// so has this client at its next launch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_first_written_here_is_known_at_the_next_launch() {
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let path = temp_store("first-written-here");
    let (reactor, durable) = open(&path, &mock.url()).await;
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("a session");
    let calm = instant_core::value::Value::from_json(&json!({"mood": "calm"}));
    let write = instant_core::instatx::tx("todos", "t1").update(calm);
    let write = reactor.enqueue_chunks(&[write]).await.expect("held");
    by_hand::request(&mock, "transact", 0).await;
    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    write.confirmed().await.expect("the server takes it");
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));

    mock.stop_listening().await;
    let (reactor, _durable) = open(&path, &mock.url()).await;
    assert!(reactor.knows("todos", Some("mood")).await, "the field, with no server to ask");
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read the device");
    assert_eq!(values(&rows, "todos/mood"), held(&[("t1", "calm")]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_device_says_which_entities_changed() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let path = temp_store("changes");
    let (reactor, _durable) = open(&path, &mock.url()).await;
    let mut changed = reactor.device_changes().await;
    let mut todos = reactor.subscribe(json!({"todos": {}})).await;
    wait_for_count(&mut todos, "todos", 1).await;

    let mut named: Vec<String> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !named.iter().any(|id| id == "t1") {
        let wait = tokio::time::timeout_at(deadline, changed.changed()).await;
        assert!(wait.is_ok(), "the device never said t1 changed (it named {named:?})");
        let taken = reactor.take_device_changes().await;
        assert!(!taken.all, "one entity changed: it is named");
        named.extend(taken.ids.iter().filter_map(|id| id.to_text()));
    }

    // A write of this device's names what it touched, before any answer.
    mock.stop_listening().await;
    reactor.enqueue_write(todo("t7", "local")).await.expect("held");
    let taken = reactor.take_device_changes().await;
    assert!(taken.ids.iter().any(|id| id.to_text().as_deref() == Some("t7")), "the write named t7");
    reactor.stop().await;
}
