//! The rows of a query as events, for a host with no entity type
//! ([`crate::rows`]). The server is the test ([`super::by_hand`]).

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use super::by_hand::{answer, board, catalog, number_of, says, Device};
use super::tests::{hello, note, temp_dir};
use crate::reactor::tests::deliver;
use crate::rows::{HeldRow, RowChange, RowNews, RowWatch};

fn every() -> Value {
    json!({"notes": {}})
}

async fn news(watch: &mut RowWatch) -> RowNews {
    tokio::time::timeout(Duration::from_secs(20), watch.next()).await.expect("news in time").expect("the client runs")
}

/// What a note says of it in `text`, and what of its board.
fn shown(row: &HeldRow) -> String {
    let mut text = String::from("-");
    row.rows().for_each_field_of(row.row(), |name, value| {
        if name == "text" {
            text = value.to_value().as_str().map_or_else(|| format!("{:?}", value.to_value()), str::to_owned);
        }
    });
    let under = row.row().children.iter().flat_map(|child| {
        let names = |at: usize| {
            let mut name = String::new();
            child.rows.for_each_field(at, |label, value| {
                if label == "name" {
                    name = value.to_value().as_str().unwrap_or_default().to_owned();
                }
            });
            name
        };
        (0..child.rows.rows.len()).map(names).collect::<Vec<_>>()
    });
    under.fold(format!("{} {text}", number_of(&row.id())), |all, name| format!("{all} on {name}"))
}

fn told(changes: &[RowChange]) -> Vec<String> {
    let text = |change: &RowChange| match change {
        RowChange::Added(row) => format!("added {}", shown(row)),
        RowChange::Changed { before, after } => format!("changed {} -> {}", shown(before), shown(after)),
        RowChange::Deleted(row) => format!("deleted {}", shown(row)),
        RowChange::Invalid { id, problems } => {
            let problems: Vec<String> = problems.iter().map(ToString::to_string).collect();
            format!("invalid {} {}", number_of(id), problems.join("; "))
        }
    };
    changes.iter().map(text).collect()
}

/// Note `n`, which says `text`, in the place `at`.
fn placed(n: u32, at: u32, text: Value) -> Vec<Value> {
    says(&note(n), vec![("notes/owner", json!("me")), ("notes/at", json!(at)), ("notes/text", text)])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_result_tells_what_came_changed_and_went_and_no_row_that_only_moved() {
    let device = Device::new().await;
    let by_place = json!({"notes": {"$": {"order": {"at": "asc"}}}});
    let mut watch = Arc::new(device.reactor.clone()).watch_rows(by_place.clone()).await.expect("one namespace");
    let of = |rows: Vec<(u32, u32, &str)>| {
        answer(rows.into_iter().map(|(n, at, text)| placed(n, at, json!(text))).collect(), None)
    };
    device.answers(&by_place, of(vec![(1, 1, "a"), (2, 2, "b"), (3, 3, "c")]), 5).await;
    let mut first = news(&mut watch).await;
    // The query shows nothing before the server answered it.
    while first.changes.is_empty() {
        first = news(&mut watch).await;
    }
    assert_eq!(told(&first.changes), ["added 1 a", "added 2 b", "added 3 c"]);

    device.goes_on(vec![(&by_place, of(vec![(3, 3, "c!"), (4, 4, "d"), (5, 5, "e")]))], 6).await;
    assert_eq!(
        told(&news(&mut watch).await.changes),
        ["changed 3 c -> 3 c!", "added 4 d", "added 5 e", "deleted 1 a", "deleted 2 b"]
    );
    // Note 5 stands first now: it changed its place, and that field of it.
    device.goes_on(vec![(&by_place, of(vec![(5, 1, "e"), (3, 3, "c!"), (4, 4, "d")]))], 7).await;
    assert_eq!(told(&news(&mut watch).await.changes), ["changed 5 e -> 5 e"]);

    // What is written here is told at once, and taken back.
    let steps = json!([["add-triple", note(4), "notes/text", "mine"], ["delete-entity", note(3), "notes"]]);
    let write = device.writes(steps).await;
    assert_eq!(told(&news(&mut watch).await.changes), ["changed 4 d -> 4 mine", "deleted 3 c!"]);
    device.is_refused(&write).await;
    assert_eq!(told(&news(&mut watch).await.changes), ["added 3 c!", "changed 4 mine -> 4 d"]);
}

/// A row shows what it is linked to: another name there, and another link,
/// are changes of the row, also of one the change itself does not name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_changes_under_a_row_changes_the_row() {
    let device = Device::new().await;
    let with_board = json!({"notes": {"board": {}}});
    let mut watch = Arc::new(device.reactor.clone()).watch_rows(with_board.clone()).await.expect("one namespace");
    let on = |n: u32, of: u32, name: &str| {
        let mut rows = placed(n, n, json!("text"));
        rows.push(json!([note(n), "notes/board", board(of), 1]));
        rows.extend(says(&board(of), vec![("boards/name", json!(name))]));
        rows
    };
    device.answers(&with_board, answer(vec![on(1, 1, "one"), on(2, 2, "two")], None), 5).await;
    let mut first = news(&mut watch).await;
    while first.changes.is_empty() {
        first = news(&mut watch).await;
    }
    assert_eq!(told(&first.changes), ["added 1 text on one", "added 2 text on two"]);
    device.writes(json!([["add-triple", board(1), "boards/name", "uno"]])).await;
    assert_eq!(told(&news(&mut watch).await.changes), ["changed 1 text on one -> 1 text on uno"]);
    device.writes(json!([["add-triple", note(2), "notes/board", board(1)]])).await;
    assert_eq!(told(&news(&mut watch).await.changes), ["changed 2 text on two -> 2 text on uno"]);
}

/// The catalog says that a note's text is one. A row with a number there is
/// named, and the host is not given it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_of_another_type_than_the_catalog_says_is_named_and_kept_back() {
    let device = Device::offline(&temp_dir("rows-invalid").join("store.sqlite")).await;
    let mut all = catalog();
    let text = all.iter_mut().find(|attr| attr["id"] == "notes/text").expect("the attribute");
    text["checked-data-type"] = json!("string");
    deliver(&device.reactor, hello(all)).await;

    let mut watch = Arc::new(device.reactor.clone()).watch_rows(every()).await.expect("one namespace");
    let of = |texts: Vec<Value>| {
        let rows = texts.into_iter().zip(1..).map(|(text, n)| placed(n, n, text));
        answer(rows.collect(), None)
    };
    device.answers(&every(), of(vec![json!("a"), json!(2), Value::Null]), 5).await;
    let mut first = news(&mut watch).await;
    while first.changes.is_empty() {
        first = news(&mut watch).await;
    }
    assert_eq!(told(&first.changes), ["added 1 a", "invalid 2 text: expected string, found number", "added 3 Null"]);

    let mut upto = 5;
    for (texts, expected) in [
        // As it was: said once. The other stops fitting.
        (vec![json!(1), json!(3), json!("c")], vec!["invalid 1 text: expected string, found number", "changed 3 Null -> 3 c"]),
        // The host has the first as it was, and never had the second.
        (vec![json!("b"), json!("two"), json!("c")], vec!["changed 1 a -> 1 b", "added 2 two"]),
        (vec![json!("b"), json!(4), json!(4)], vec![
            "invalid 2 text: expected string, found number",
            "invalid 3 text: expected string, found number",
        ]),
        (vec![json!("b")], vec!["deleted 2 two", "deleted 3 c"]),
    ] {
        upto += 1;
        device.goes_on(vec![(&every(), of(texts))], upto).await;
        assert_eq!(told(&news(&mut watch).await.changes), expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_of_several_namespaces_is_not_watched_row_by_row() {
    let device = Device::new().await;
    let reactor = Arc::new(device.reactor.clone());
    for query in [json!({"notes": {}, "boards": {}}), json!({}), json!([])] {
        assert!(reactor.watch_rows(query).await.is_none());
    }
    assert!(reactor.watch_rows(json!({"notes": {}, "$$ruleParams": {"k": 1}})).await.is_some());
}
