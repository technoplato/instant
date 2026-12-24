//! The catalog a device holds is not sent to it again.
//!
//! What an app's data is made of, every attribute with its links, is the
//! longest thing a server says to most clients: hundreds of kilobytes for an
//! app of a thousand attributes, at every connection a phone makes. A server
//! that gives its catalog a name leaves it out for whoever names the one they
//! hold:
//!
//! ```text
//!   init                      ─▶  init-ok  attrs, attrs-hash: a      held, and its name
//!   init  attrs-hash: a       ─▶  init-ok  attrs-hash: a, attrs-unchanged?      the one held is read by
//!   init  attrs-hash: a       ─▶  init-ok  attrs, attrs-hash: b      the server has another now
//! ```
//!
//! A name stands for exactly what the server said. What a device adds to its
//! catalog by itself, or could not read, has none.

mod support;
#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;

use instant_client::Reactor;
use line::*;
use serde_json::{json, Value};
use support::*;

/// The name of the catalog each client that came had, in their order.
fn named(mock: &Mock) -> Vec<Option<String>> {
    let hello = |(_, frame): (usize, Value)| frame.get("attrs-hash").map(|name| name.as_str().expect("a text").to_string());
    mock.frames_with_op("init").into_iter().map(hello).collect()
}

/// The connection breaks, and the client is there again.
async fn comes_again(mock: &Mock, reactor: &Reactor) {
    let before = mock.conn_count();
    mock.send(Ctl::DropAll);
    eventually("the client comes again", async || mock.conn_count() > before).await;
    connected(reactor).await;
}

/// One more attribute of todos, as a server says it.
fn color() -> Value {
    json!({
        "id": attr_id("todos", "color"), "value-type": "blob", "cardinality": "one",
        "forward-identity": ["f-todos-color", "todos", "color"], "unique?": false, "index?": false,
    })
}

fn with_color() -> Value {
    let mut attrs = attrs_json();
    attrs.as_array_mut().expect("a list").push(color());
    attrs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catalog_the_device_holds_is_not_sent_again() {
    let home = Home::new("known-catalog").await;
    let mock = home.serve(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let name = name_of(&attrs_json());

    let (reactor, durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    shows(&mut rows, &[("t1", "one")]).await;
    assert_eq!((named(&mock), mock.catalogs_said()), (vec![None], 1), "nothing was held");

    // Rows are read, and writes named, by the catalog that is held.
    mock.put("todos", "t2", json!({"title": "two"}));
    comes_again(&mock, &reactor).await;
    shows(&mut rows, &[("t1", "one"), ("t2", "two")]).await;
    let made = write(&reactor, "t3", "three").await;
    eventually("a write goes", async || sent(&mock) == [made.clone()]).await;
    assert_eq!(named(&mock), [None, Some(name.clone())]);

    durable.flush().await.expect("flush");
    drop(rows);
    reactor.stop().await;
    drop((reactor, durable));
    home.closed().await;

    // So they are after a launch.
    mock.put("todos", "t3", json!({"title": "three"}));
    let (reactor, _durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    shows(&mut rows, &[("t1", "one"), ("t2", "two"), ("t3", "three")]).await;
    let made_later = write(&reactor, "t4", "four").await;
    eventually("a write goes", async || sent(&mock).last() == Some(&made_later)).await;
    assert_eq!(named(&mock), [None, Some(name.clone()), Some(name)]);
    assert_eq!(mock.catalogs_said(), 1, "it was said once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_has_another_catalog_says_it() {
    let home = Home::used("known-catalog-other").await;
    let mock = home.serve(Opts { extra_attrs: vec![color()], ..Opts::default() }).await;
    let (first, second) = (name_of(&attrs_json()), name_of(&with_color()));

    let (reactor, durable) = home.started().await;
    connected(&reactor).await;
    assert_eq!((named(&mock), mock.catalogs_said()), (vec![Some(first.clone())], 1));
    comes_again(&mock, &reactor).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    home.closed().await;

    let (reactor, _durable) = home.started().await;
    connected(&reactor).await;
    assert_eq!(named(&mock), [Some(first), Some(second.clone()), Some(second)]);
    assert_eq!(mock.catalogs_said(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catalog_that_comes_with_new_rows_brings_its_name() {
    let home = Home::new("known-catalog-refresh").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, durable) = home.started().await;
    let _rows = todos(&reactor).await;
    connected(&reactor).await;
    let says = |attrs: Value, name: Option<&str>| {
        let mut frame = json!({"op": "refresh-ok", "attrs": attrs, "computations": [], "processed-tx-id": 1});
        if let Some(name) = name {
            frame["attrs-hash"] = json!(name);
        }
        mock.send(Ctl::SendRaw(frame));
    };
    let learned = async || reactor.attrs_store().await.is_some_and(|attrs| attrs.get_attr("a-todos-color").is_some());

    says(with_color(), Some("with color"));
    eventually("the color is known", learned).await;
    comes_again(&mock, &reactor).await;
    assert_eq!(named(&mock)[1].as_deref(), Some("with color"));

    // One that comes with no name has none, though it is the same.
    let plain = async || reactor.attrs_store().await.is_some_and(|attrs| attrs.get_attr("a-todos-color").is_none());
    eventually("the hello's catalog is held", plain).await;
    says(with_color(), None);
    eventually("the color is known", learned).await;
    durable.flush().await.expect("flush");
    comes_again(&mock, &reactor).await;
    assert_eq!(named(&mock)[2], None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_device_added_to_its_catalog_has_no_name() {
    let home = Home::used("known-catalog-added").await;
    let mock = home.serve(Opts::default()).await;
    let (reactor, durable) = home.started().await;
    connected(&reactor).await;
    let steps = json!([["add-attr", color()], ["add-triple", "t1", attr_id("todos", "color"), "red"]]);
    let made = reactor.enqueue_write(steps).await.expect("held");
    made.confirmed().await.expect("taken");
    durable.flush().await.expect("flush");
    comes_again(&mock, &reactor).await;
    assert_eq!(named(&mock), [Some(name_of(&attrs_json())), None], "the server says it all");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catalog_that_was_not_all_read_has_no_name() {
    let home = Home::new("known-catalog-unread").await;
    // As a server of a later time might say one.
    let unread = json!({"id": "a-todos-shape", "holds": "a shape"});
    let mock = home.serve(Opts { extra_attrs: vec![unread], ..Opts::default() }).await;
    let (reactor, durable) = home.started().await;
    connected(&reactor).await;
    comes_again(&mock, &reactor).await;
    durable.flush().await.expect("flush");
    reactor.stop().await;
    drop((reactor, durable));
    home.closed().await;
    let (reactor, _durable) = home.started().await;
    connected(&reactor).await;
    assert_eq!((named(&mock), mock.catalogs_said()), (vec![None, None, None], 3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_gives_no_name_says_it_each_time() {
    let home = Home::new("known-catalog-nameless").await;
    let mock = home.serve(Opts { names_no_catalog: true, ..Opts::default() }).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let (reactor, _durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    connected(&reactor).await;
    comes_again(&mock, &reactor).await;
    shows(&mut rows, &[("t1", "one")]).await;
    assert_eq!((named(&mock), mock.catalogs_said()), (vec![None, None], 2));
}
