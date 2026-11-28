//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  A STORE PER QUERY                                                          │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Each subscription keeps its own rows.                                      │
//! │                                                                             │
//! │  Probe t05 against the fake server: two queries on                          │
//! │  one client, each answered and refreshed on its own.                        │
//! │                                                                             │
//! │  WHY: the client kept one store for every query and replaced it with each   │
//! │  result, then re-ran every subscription against it. Whichever query         │
//! │  answered last emptied the others (audit M2).                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/query_stores.rs                              │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::StreamExt;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::time::Duration;
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

async fn next_within(s: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<Value> {
    tokio::time::timeout(Duration::from_millis(ms), s.next())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t05_two_subscriptions_keep_their_own_rows() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.put("notes", "n1", json!({"title": "x"}));
    let client = connect(&mock).await;
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let t_first = next_within(&mut todos, 5000).await.expect("todos first");
    let mut notes = client.subscribe(&json!({"notes": {}})).await;
    let n_first = next_within(&mut notes, 5000).await.expect("notes first");
    let t_after_notes = next_within(&mut todos, 1500).await;
    mock.send(Ctl::Refresh { only: vec!["todos".into()] });
    let n_after_todos_refresh = next_within(&mut notes, 1500).await;
    println!(
        "MEASURED t05 todos_first={:?} notes_first={:?} todos_after_notes_arrived={:?} notes_after_a_todos_refresh={:?}",
        row_ids(&t_first, "todos"),
        row_ids(&n_first, "notes"),
        t_after_notes.as_ref().map(|v| row_ids(v, "todos")),
        n_after_todos_refresh.as_ref().map(|v| row_ids(v, "notes"))
    );
    assert_eq!(row_ids(&t_first, "todos"), vec!["t1", "t2"]);
    assert_eq!(row_ids(&n_first, "notes"), vec!["n1"]);
    if let Some(v) = &t_after_notes {
        assert_eq!(row_ids(v, "todos"), vec!["t1", "t2"], "the todos subscriber was told its rows are gone");
    }
    if let Some(v) = &n_after_todos_refresh {
        assert_eq!(row_ids(v, "notes"), vec!["n1"], "the notes subscriber was told its rows are gone");
    }
}

/// After both queries have answered, each still holds its own rows, and a
/// change to one reaches only its own subscriber.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_to_one_query_reaches_only_its_own_subscriber() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("notes", "n1", json!({"title": "x"}));
    let client = connect(&mock).await;
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut todos, 5000).await.expect("todos first");
    let mut notes = client.subscribe(&json!({"notes": {}})).await;
    next_within(&mut notes, 5000).await.expect("notes first");
    // Let anything the second answer stirred up arrive.
    while next_within(&mut todos, 300).await.is_some() {}
    while next_within(&mut notes, 300).await.is_some() {}

    // What each query holds now, read through a second subscriber.
    let mut todos_again = client.subscribe(&json!({"todos": {}})).await;
    let mut notes_again = client.subscribe(&json!({"notes": {}})).await;
    let todos_now = next_within(&mut todos_again, 1000).await.unwrap_or(Value::Null);
    let notes_now = next_within(&mut notes_again, 1000).await.unwrap_or(Value::Null);
    println!(
        "MEASURED held_after_both_answered todos={:?} notes={:?}",
        row_ids(&todos_now, "todos"),
        row_ids(&notes_now, "notes")
    );
    assert_eq!(row_ids(&todos_now, "todos"), vec!["t1"], "todos lost its row");
    assert_eq!(row_ids(&notes_now, "notes"), vec!["n1"], "notes lost its row");

    mock.put("notes", "n2", json!({"title": "y"}));
    mock.send(Ctl::Refresh { only: vec!["notes".into()] });
    let n = next_within(&mut notes, 2000).await.expect("notes hears its own change");
    assert_eq!(row_ids(&n, "notes"), vec!["n1", "n2"]);
    let t = next_within(&mut todos, 500).await;
    println!("MEASURED todos_after_a_notes_change={:?}", t.as_ref().map(|v| row_ids(v, "todos")));
    assert!(t.is_none(), "todos was woken by a change to notes: {t:?}");
}

/// A second subscriber to a query that already has rows gets them at once,
/// and a result restated without a change wakes nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_subscriber_gets_the_rows_at_once_and_a_restated_result_wakes_nobody() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let mut first = client.subscribe(&json!({"todos": {}})).await;
    next_within(&mut first, 5000).await.expect("first subscriber's rows");

    let mut second = client.subscribe(&json!({"todos": {}})).await;
    let got = next_within(&mut second, 1000).await;
    assert_eq!(
        got.as_ref().map(|v| row_ids(v, "todos")),
        Some(vec!["t1".to_string()]),
        "a second subscriber to the same query waited for a change to see its rows"
    );
    assert_eq!(mock.frames_with_op("add-query").len(), 1, "one add-query for one query");

    // The server restates the same result.
    mock.send(Ctl::Refresh { only: vec![] });
    let woke = next_within(&mut first, 500).await;
    assert!(woke.is_none(), "a restated result woke its subscriber: {woke:?}");
    let live = client.liveness().await;
    assert_eq!(live.queries[0].refreshes, 2, "the refresh still counts as heard from the server");
}

/// Audit M9 / t19: a one-shot `query()` of the same shape as a live
/// subscription must not drop the live subscription or send `remove-query`.
/// A one-shot `query()` with no live subscriber still sends `remove-query`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t19_one_shot_query_keeps_the_live_subscription() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("notes", "n1", json!({"title": "x"}));
    let client = connect(&mock).await;

    let q_todos = json!({"todos": {}});
    let mut live = client.subscribe(&q_todos).await;
    let first = next_within(&mut live, 5000).await.expect("initial live result");
    assert_eq!(row_ids(&first, "todos"), vec!["t1"]);

    // One-shot read of the exact same query shape.
    let once = client.query(&q_todos).await.expect("one-shot query");
    assert_eq!(row_ids(&once, "todos"), vec!["t1"]);

    // Give any stray remove-query time to reach the server.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let removes_after_shared = mock.frames_with_op("remove-query").len();

    // A later change must still arrive on the live subscription.
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.send(Ctl::Refresh { only: vec!["todos".into()] });
    let next = next_within(&mut live, 2000).await;

    // A one-shot read on a query with NO live subscriber still unsubscribes.
    let notes_once = client.query(&json!({"notes": {}})).await.expect("notes one-shot");
    assert_eq!(row_ids(&notes_once, "notes"), vec!["n1"]);
    let m2 = mock.clone();
    let removed_notes = wait_until(2000, move || {
        m2.frames_with_op("remove-query")
            .iter()
            .any(|(_, f)| f.get("q") == Some(&json!({"notes": {}})))
    })
    .await;

    println!(
        "MEASURED t19 removes_after_shared={removes_after_shared} live_after_refresh={:?} removed_unshared_notes={:?}",
        next.as_ref().map(|v| row_ids(v, "todos")),
        removed_notes
    );
    assert_eq!(
        removes_after_shared, 0,
        "a one-shot query on a shared shape must not send remove-query"
    );
    assert_eq!(
        next.as_ref().map(|v| row_ids(v, "todos")),
        Some(vec!["t1".to_string(), "t2".to_string()]),
        "the live subscription must keep receiving refreshes after a one-shot query"
    );
    assert!(
        removed_notes.is_some(),
        "an unshared one-shot query must still send remove-query when done"
    );
}
