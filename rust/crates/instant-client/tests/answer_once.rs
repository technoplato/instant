//! A question asked once over a real socket: a list read through a page at a
//! time leaves the store as it was, and a read waits for the next session
//! when the connection is lost.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
mod support;

use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use by_hand::{open, quick, request, waiting_for_the_test};
use instant_client::persist::device::Scope;
use instant_client::{Answered, Reactor};
use serde_json::{json, Value};
use support::*;

/// The `n`th page of three todos, after what the page before it ended with.
fn page(after: Option<Value>) -> Value {
    let mut asks = json!({"first": 3, "order": {"serverCreatedAt": "asc"}});
    if let Some(after) = after {
        asks["after"] = after;
    }
    json!({"todos": {"$": asks}})
}

fn place(n: usize) -> Value {
    json!([format!("t{n:02}"), attr_id("todos", "id"), format!("t{n:02}"), 1_000 + n])
}

/// Todos `from..to` of `all`, as the server states them.
fn answers(mock: &Mock, asked: &Value, from: usize, to: usize, all: usize) {
    let of = |n: usize| {
        let id = format!("t{n:02}");
        [
            json!([id, attr_id("todos", "id"), id, 1_000 + n]),
            json!([id, attr_id("todos", "title"), format!("todo {n}"), 1_000 + n]),
        ]
    };
    let rows: Vec<Value> = (from..to).flat_map(of).collect();
    mock.send(Ctl::SendRaw(json!({
        "op": "add-query-ok",
        "client-event-id": asked["client-event-id"],
        "q": asked["q"],
        "result": [{
            "data": {
                "datalog-result": {"join-rows": [rows]},
                "page-info": {"todos": {
                    "start-cursor": place(from), "end-cursor": place(to - 1),
                    "has-next-page?": to < all, "has-previous-page?": from > 0,
                }},
            },
            "child-nodes": [],
        }],
        "processed-tx-id": 40,
    })));
}

fn ids(answered: &Answered) -> Vec<String> {
    let entities = answered.as_ref().expect("the server answered").entities();
    let mut ids: Vec<String> = entities.iter().filter_map(|(id, _)| id.to_text()).collect();
    ids.sort();
    ids
}

async fn once(reactor: &Arc<Reactor>, question: &Value) -> tokio::task::JoinHandle<Option<Answered>> {
    let (reactor, question) = (reactor.clone(), question.clone());
    tokio::spawn(async move { reactor.answer_once(&question, pending()).await })
}

async fn heard(read: tokio::task::JoinHandle<Option<Answered>>) -> Answered {
    let answered = tokio::time::timeout(Duration::from_secs(20), read).await.expect("told in time");
    answered.expect("the read").expect("nobody gave it up")
}

/// A list of ten, three at a time, each page asked for with the mark the
/// page before it ended with. Every row comes once, and none stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_is_read_through_and_the_store_is_as_it_was() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, durable) = open("answer-once", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    durable.flush().await.expect("the store");
    let before = durable.metrics();

    let (mut all, mut after) = (Vec::new(), None);
    for (n, from) in (0..10).step_by(3).enumerate() {
        let question = page(after.take());
        let read = once(&reactor, &question).await;
        let (_, _, asked) = request(&mock, "add-query", n).await;
        assert_eq!(asked["q"], question);
        answers(&mock, &asked, from, (from + 3).min(10), 10);
        let answered = heard(read).await;
        all.extend(ids(&answered));
        let info = answered.as_ref().unwrap().page_info("todos").expect("where it ends");
        assert_eq!(info.has_next_page, from + 3 < 10, "page {n}");
        after = info.end_cursor.map(|end| serde_json::from_str(&end.to_text()).expect("a mark is JSON"));
        let (_, _, ended) = request(&mock, "remove-query", n).await;
        assert_eq!(ended["q"], question, "the server need not go on with page {n}");
    }
    let every: Vec<String> = (0..10).map(|n| format!("t{n:02}")).collect();
    assert_eq!(all, every);

    durable.flush().await.expect("the store");
    assert_eq!(durable.metrics(), before, "nothing was written");
    let rows = reactor.device_read(Scope::of("todos")).await.expect("read");
    assert!(rows.entities.is_empty(), "no row stays: {rows:?}");
    reactor.stop().await;
}

/// The connection goes while a read waits. The next session is asked, and
/// the read is told what that says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_is_asked_again_over_the_next_session() {
    let mock = Mock::start(waiting_for_the_test()).await;
    let (reactor, _durable) = open("answer-once-again", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    let read = once(&reactor, &page(None)).await;
    let (first, _, _) = request(&mock, "add-query", 0).await;
    mock.send(Ctl::DropAll);
    let (next, _, asked) = request(&mock, "add-query", 1).await;
    assert!(next > first, "over another connection");
    answers(&mock, &asked, 0, 2, 2);
    assert_eq!(ids(&heard(read).await), ["t00", "t01"]);

    // A client that stops answers nobody.
    let read = once(&reactor, &page(None)).await;
    request(&mock, "add-query", 2).await;
    reactor.stop().await;
    let told = tokio::time::timeout(Duration::from_secs(20), read).await.expect("told in time").expect("the read");
    assert!(told.is_none(), "{told:?}");
}
