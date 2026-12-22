//! Writes that name an attribute the server does not have yet.
//!
//! A new version of an app writes a new field from its first launch. The
//! server may not know the field for a while: its schema is changed by
//! someone else, at another time. Until it does:
//!
//! ```text
//!   made ─▶ shown, and kept ─▶ waits ─▶ the server has the field ─▶ sent, at its own place
//!                                │
//!                                └─ the writes after it go on without it
//! ```
//!
//! Nobody is told that such a write was refused: nothing refused it.

mod support;
#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;

use instant_client::{QueryState, Reactor};
use instant_core::attrs::InstantDBAttr;
use line::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use support::*;
use tokio::sync::watch;

/// An attribute of todos as the server says it.
fn of_todos(field: &str, holds: &str) -> Value {
    json!({
        "id": attr_id("todos", field),
        "value-type": "blob",
        "cardinality": holds,
        "forward-identity": [format!("f-todos-{field}"), "todos", field],
        "unique?": false,
        "index?": false,
    })
}

/// The server has every field the app writes from here on, and says so to
/// whoever is connected.
fn the_server_learns(mock: &Mock, fields: &[Value]) {
    let mut attrs = attrs_json();
    attrs.as_array_mut().expect("a list").extend(fields.iter().cloned());
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok", "attrs": attrs, "computations": [], "processed-tx-id": 1,
    })));
}

/// What the app declares as it starts, under names of its own: what the
/// server has, and the color a new version of it writes.
fn declared() -> Vec<InstantDBAttr> {
    let fields = [("id", "one"), ("title", "one"), ("status", "one"), ("tags", "many"), ("color", "one")];
    let named = fields.map(|(field, holds)| {
        let mut attribute = of_todos(field, holds);
        attribute["id"] = json!(format!("todos/{field}"));
        attribute
    });
    serde_json::from_value(json!(named)).expect("attributes")
}

/// Hold a write by the names its host gives the fields.
async fn hold(reactor: &Reactor, write: &str, id: &str, fields: &[(&str, &str)], at: i64) {
    let set = |(field, value): &(&str, &str)| json!(["add-triple", id, format!("todos/{field}"), value]);
    let mut steps = vec![set(&("id", id))];
    steps.extend(fields.iter().map(set));
    reactor.enqueue_named_as(write.into(), json!(steps), None, Some(at)).await.expect("held");
}

/// Each todo shown, as its id, its title and its color.
fn drawn(state: &QueryState) -> Vec<String> {
    let rows = state.data().and_then(|data| data.get("todos")).and_then(Value::as_array);
    let mut rows: Vec<String> = rows
        .into_iter()
        .flatten()
        .map(|row| {
            let text = |field: &str| row[field].as_str().unwrap_or("-");
            format!("{} {} {}", text("id"), text("title"), text("color"))
        })
        .collect();
    rows.sort();
    rows
}

async fn draws(rows: &mut watch::Receiver<QueryState>, expected: &[&str]) {
    if tokio::time::timeout(SOON, rows.wait_for(|state| drawn(state) == expected)).await.is_err() {
        panic!("the screen shows {:?}, not {expected:?}", drawn(&rows.borrow()));
    }
}

/// The steps of the frame that carried `write`.
fn steps_of(mock: &Mock, write: &str) -> Value {
    let frames = mock.frames_with_op("transact");
    let frame = frames.into_iter().find(|(_, frame)| frame["client-event-id"] == write);
    frame.map_or(Value::Null, |(_, frame)| frame["tx-steps"].clone())
}

/// A step that sets a field, as the server reads it.
fn sets(id: &str, field: &str, value: &str) -> Value {
    json!(["add-triple", id, attr_id("todos", field), value])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_of_a_field_the_server_lacks_stays_shown_and_goes_once_it_has_it() {
    let home = Home::used("behind").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, _durable) = home.opened().await;
    reactor.declare_attrs(declared()).await;
    let mut rows = todos(&reactor).await;
    let mut told = reactor.subscribe_mutation_errors().await.expect("a listener");
    // Made before a session, and in one.
    hold(&reactor, "w-red", "t1", &[("title", "one"), ("color", "red")], 10).await;
    draws(&mut rows, &["t1 one red"]).await;
    reactor.start().await.expect("start");
    connected(&reactor).await;
    hold(&reactor, "w-blue", "t2", &[("title", "two"), ("color", "blue")], 20).await;
    hold(&reactor, "w-plain", "t3", &[("title", "three")], 30).await;

    // Whatever is shown from here on, none of it is gone for a moment.
    let every_moment = Arc::new(Mutex::new(Vec::new()));
    let watcher = {
        let (mut rows, every_moment) = (rows.clone(), every_moment.clone());
        draws(&mut rows, &["t1 one red", "t2 two blue", "t3 three -"]).await;
        tokio::spawn(async move {
            while rows.changed().await.is_ok() {
                every_moment.lock().unwrap().push(drawn(&rows.borrow()));
            }
        })
    };

    eventually("the write after them goes", async || sent(&mock) == ["w-plain"]).await;
    eventually("those two wait", async || waiting(&reactor).await == ["w-red", "w-blue"]).await;
    assert_eq!(reactor.refused_counts().await.expect("counts").total, 0);
    assert!(told.try_recv().is_err(), "nobody is told of a refusal");

    the_server_learns(&mock, &[of_todos("color", "one")]);
    eventually("they go", async || sent(&mock) == ["w-plain", "w-red", "w-blue"]).await;
    assert_eq!(
        steps_of(&mock, "w-red"),
        json!([sets("t1", "id", "t1"), sets("t1", "title", "one"), sets("t1", "color", "red")])
    );
    eventually("nothing waits", async || waiting(&reactor).await.is_empty()).await;
    draws(&mut rows, &["t1 one red", "t2 two blue", "t3 three -"]).await;
    watcher.abort();
    for moment in every_moment.lock().unwrap().iter() {
        assert_eq!(moment, &["t1 one red", "t2 two blue", "t3 three -"], "gone from the screen for a moment");
    }
    assert!(told.try_recv().is_err());
    reactor.stop().await;
}

/// The next process holds it as this one did, and the first session that has
/// the field takes it, before what was made after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_waits_through_a_restart_and_keeps_its_place() {
    let home = Home::used("behind-restart").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, durable) = home.started().await;
    reactor.declare_attrs(declared()).await;
    connected(&reactor).await;
    let mut rows = todos(&reactor).await;
    hold(&reactor, "w-red", "t1", &[("title", "one"), ("color", "red")], 10).await;
    hold(&reactor, "w-plain", "t3", &[("title", "three")], 30).await;
    draws(&mut rows, &["t1 one red", "t3 three -"]).await;
    eventually("the write after it goes", async || sent(&mock) == ["w-plain"]).await;
    eventually("it waits", async || waiting(&reactor).await == ["w-red"]).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    mock.stop_listening().await;
    drop((reactor, durable));
    home.closed().await;

    let (reactor, _durable) = home.opened().await;
    reactor.declare_attrs(declared()).await;
    let mut rows = todos(&reactor).await;
    draws(&mut rows, &["t1 one red", "t3 three -"]).await;
    hold(&reactor, "w-green", "t4", &[("color", "green")], 40).await;
    assert_eq!(waiting(&reactor).await, ["w-red", "w-green"]);

    let mock = home.serve(Opts { extra_attrs: vec![of_todos("color", "one")], ..Opts::default() }).await;
    reactor.start().await.expect("start");
    eventually("both go, in order", async || sent(&mock) == ["w-red", "w-green"]).await;
    eventually("nothing waits", async || waiting(&reactor).await.is_empty()).await;
    assert_eq!(reactor.refused_counts().await.expect("counts").total, 0);
    reactor.stop().await;
}

/// Of what it says beside the new field, a later write may have said more by
/// the time it goes: that is not said again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_later_write_said_meanwhile_it_says_no_more() {
    let home = Home::used("behind-older").await;
    let tags = || of_todos("tags", "many");
    let mock = home.serve(Opts { extra_attrs: vec![tags()], ..Opts::default() }).await;
    let (reactor, _durable) = home.started().await;
    reactor.declare_attrs(declared()).await;
    connected(&reactor).await;
    let mut rows = todos(&reactor).await;
    hold(&reactor, "w-old", "t1", &[("title", "old"), ("tags", "x"), ("tags", "y"), ("color", "red")], 10).await;
    hold(&reactor, "w-new", "t1", &[("title", "new")], 20).await;
    let removes = json!([["retract-triple", "t1", "todos/tags", "x"]]);
    reactor.enqueue_named_as("w-untag".into(), removes, None, Some(30)).await.expect("held");
    eventually("the later ones go", async || sent(&mock) == ["w-new", "w-untag"]).await;
    eventually("it waits", async || waiting(&reactor).await == ["w-old"]).await;
    draws(&mut rows, &["t1 new red"]).await;

    the_server_learns(&mock, &[tags(), of_todos("color", "one")]);
    eventually("it goes", async || sent(&mock) == ["w-new", "w-untag", "w-old"]).await;
    assert_eq!(steps_of(&mock, "w-old"), json!([sets("t1", "id", "t1"), sets("t1", "tags", "y"), sets("t1", "color", "red")]));
    eventually("nothing waits", async || waiting(&reactor).await.is_empty()).await;
    draws(&mut rows, &["t1 new red"]).await;
    reactor.stop().await;
}

/// No server can have taken it, so its host may take it back: in the process
/// that made it, and in a later one whose disk says that whatever waited then
/// may have been sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn its_host_may_take_it_back_whenever_it_likes() {
    let home = Home::used("behind-back").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, durable) = home.opened().await;
    reactor.declare_attrs(declared()).await;
    let mut rows = todos(&reactor).await;
    hold(&reactor, "w-red", "t1", &[("color", "red")], 10).await;
    hold(&reactor, "w-blue", "t2", &[("color", "blue")], 20).await;
    hold(&reactor, "w-plain", "t3", &[("title", "three")], 30).await;
    draws(&mut rows, &["t1 - red", "t2 - blue", "t3 three -"]).await;
    reactor.start().await.expect("start");
    eventually("the write after them goes", async || sent(&mock) == ["w-plain"]).await;
    eventually("they wait", async || waiting(&reactor).await == ["w-red", "w-blue"]).await;
    let done = reactor.discard_waiting(&["w-red".to_string()]).await.expect("taken back");
    assert_eq!((done.discarded, done.kept), (vec!["w-red".to_string()], vec![]));
    draws(&mut rows, &["t2 - blue", "t3 three -"]).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    mock.stop_listening().await;
    drop((reactor, durable));
    home.closed().await;

    let (reactor, _durable) = home.opened().await;
    reactor.declare_attrs(declared()).await;
    let mut rows = todos(&reactor).await;
    draws(&mut rows, &["t2 - blue", "t3 three -"]).await;
    let done = reactor.discard_waiting(&["w-blue".to_string()]).await.expect("taken back");
    assert_eq!((done.discarded, done.kept), (vec!["w-blue".to_string()], vec![]));
    draws(&mut rows, &["t3 three -"]).await;
    assert!(waiting(&reactor).await.is_empty());
    reactor.stop().await;
}

/// A field that nobody declared shows nothing, and hides nothing of what its
/// write says beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rest_of_a_write_shows_whatever_one_of_its_names_is() {
    let home = Home::used("behind-odd").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, _durable) = home.started().await;
    connected(&reactor).await;
    let mut rows = todos(&reactor).await;
    hold(&reactor, "w-odd", "t1", &[("title", "one"), ("color", "red")], 10).await;
    draws(&mut rows, &["t1 one -"]).await;
    the_server_learns(&mock, &[of_todos("color", "one")]);
    draws(&mut rows, &["t1 one red"]).await;
    eventually("it goes", async || sent(&mock) == ["w-odd"]).await;
    reactor.stop().await;
}
