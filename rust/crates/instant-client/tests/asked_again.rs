//! A question that is asked again over a real socket: when the server gave up
//! on a refresh of it, and over the connection that comes after.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
mod support;

use std::time::Duration;

use by_hand::{answer, asking, heard, open, rows_of, sees, waiting_for_the_test, Rows};
use instant_client::ClientOptions;
use serde_json::{json, Value};
use support::*;

fn todos() -> Value {
    json!({"todos": {}})
}

/// The server gave up on a refresh of what this was asked under, and says so.
fn gives_up(mock: &Mock, (_, asked): &(usize, Value)) {
    mock.send(Ctl::SendRaw(json!({
        "op": "error", "status": 500, "type": "operation-timed-out",
        "message": "Operation timed out: handle-receive", "hint": {"timeout-ms": 5_000}, "trace-id": "a-trace",
        "original-event": {
            "op": "refresh", "tx-id": 7, "processed-tx-id": 7, "session-id": "s", "instaql-queries": [asked["q"]],
        },
    })));
}

async fn holds(rows: &mut Rows, todos: &[&str]) {
    sees(rows, &format!("{todos:?}"), |state| rows_of(state, "todos") == todos).await;
}

/// The server follows a question by its text, and over a new connection it
/// follows none yet. There the question goes by its own text again, and at
/// once, whatever it waited for over the last one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_connection_is_asked_as_if_nothing_had_been() {
    let mock = Mock::start(waiting_for_the_test()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let an_hour = Duration::from_secs(3_600);
    let options = ClientOptions::default()
        .with_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .with_retry(an_hour, an_hour);
    let (reactor, _durable) = open("asked-again", &mock, options).await;
    let mut shown = reactor.subscribe(todos()).await;
    let first = asking(&mock, "todos", 0).await;
    assert_eq!(first.1["q"], todos());
    answer(&mock, &first, 7);
    holds(&mut shown, &["t1"]).await;

    mock.put("todos", "t2", json!({"title": "two"}));
    gives_up(&mock, &first);
    let second = asking(&mock, "todos", 1).await;
    assert_eq!(heard(&mock, "remove-query")[0].2["q"], first.1["q"], "the first is ended by its own text");
    assert_ne!(second.1["q"], first.1["q"], "a text that was ended is not used again");
    answer(&mock, &second, 8);
    holds(&mut shown, &["t1", "t2"]).await;

    // The next one waits. What came after it is on the screen, so it was heard.
    gives_up(&mock, &second);
    let mut notes = reactor.subscribe(json!({"notes": {}})).await;
    answer(&mock, &asking(&mock, "notes", 0).await, 9);
    sees(&mut notes, "no notes", |state| state.query_data().is_some()).await;
    assert_eq!(heard(&mock, "remove-query").len(), 1);

    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::DropAll);
    let third = asking(&mock, "todos", 2).await;
    assert!(third.0 > second.0, "over another connection");
    assert_eq!(third.1["q"], todos());
    answer(&mock, &third, 10);
    holds(&mut shown, &["t1", "t2", "t3"]).await;

    // Nor does what failed over the last one make this one wait.
    gives_up(&mock, &third);
    let fourth = asking(&mock, "todos", 3).await;
    assert_ne!(fourth.1["q"], third.1["q"]);
    reactor.stop().await;
}
