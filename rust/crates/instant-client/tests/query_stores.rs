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
    tokio::time::timeout(Duration::from_millis(ms), s.next()).await.ok().flatten()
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

/// After both queries have answered, a one-shot read of either still sees its
/// own rows, and a change to one reaches only its own subscriber.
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

    let todos_now = client.query(&json!({"todos": {}})).await.expect("one-shot todos");
    let notes_now = client.query(&json!({"notes": {}})).await.expect("one-shot notes");
    println!(
        "MEASURED one_shot_after_both_answered todos={:?} notes={:?}",
        row_ids(&todos_now, "todos"),
        row_ids(&notes_now, "notes")
    );
    assert_eq!(row_ids(&todos_now, "todos"), vec!["t1"], "a one-shot read of todos lost its row");
    assert_eq!(row_ids(&notes_now, "notes"), vec!["n1"], "a one-shot read of notes lost its row");

    mock.put("notes", "n2", json!({"title": "y"}));
    mock.send(Ctl::Refresh { only: vec!["notes".into()] });
    let n = next_within(&mut notes, 2000).await.expect("notes hears its own change");
    assert_eq!(row_ids(&n, "notes"), vec!["n1", "n2"]);
    let t = next_within(&mut todos, 500).await;
    println!("MEASURED todos_after_a_notes_change={:?}", t.as_ref().map(|v| row_ids(v, "todos")));
    assert!(t.is_none(), "todos was woken by a change to notes: {t:?}");
}
