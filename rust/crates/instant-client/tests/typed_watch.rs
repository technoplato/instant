//! Typed row events: `on_add`, `on_change`, `on_delete` for a typed query.
//!
//! Nothing in a caller's code is a string that must match the schema: the
//! collection comes from the entity type, a filter from the entity's typed
//! fields, and each handler receives the entity itself.

mod support;

use instant_client::watch::{RowDiffer, RowEvent};
use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use instant_core::typed::InstantEntity;
use instant_schema::InstantEntity;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

#[derive(InstantEntity, Clone, Debug, PartialEq)]
#[instant(name = "todos")]
struct Todo {
    title: String,
    #[instant(optional)]
    status: Option<String>,
}

fn todo(title: &str, status: Option<&str>) -> Todo {
    Todo {
        title: title.to_string(),
        status: status.map(String::from),
    }
}

/// What a batch of events says, as short text, for comparing.
fn told(events: &[RowEvent<Todo>]) -> Vec<String> {
    events
        .iter()
        .map(|event| match event {
            RowEvent::Added(row) => format!("added {} {:?}", row.id, row.value.title),
            RowEvent::Changed(change) => format!(
                "changed {} {:?} -> {:?}",
                change.after.id, change.before.value.title, change.after.value.title
            ),
            RowEvent::Deleted(row) => format!("deleted {} {:?}", row.id, row.value.title),
            RowEvent::Invalid(row) => format!(
                "invalid {} {}",
                row.id,
                row.problems
                    .iter()
                    .map(|p| format!("{}: expected {}, found {}", p.field, p.expected, p.found))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
        })
        .collect()
}

#[test]
fn the_first_result_adds_every_row_and_each_later_one_says_what_changed() {
    let mut differ = RowDiffer::<Todo>::new();
    let first = differ.diff(&json!({"todos": [
        {"id": "t1", "title": "one", "status": "open"},
        {"id": "t2", "title": "two"}
    ]}));
    assert_eq!(told(&first), ["added t1 \"one\"", "added t2 \"two\""]);

    let second = differ.diff(&json!({"todos": [
        {"id": "t1", "title": "one, edited", "status": "open"},
        {"id": "t3", "title": "three"}
    ]}));
    assert_eq!(
        told(&second),
        ["changed t1 \"one\" -> \"one, edited\"", "added t3 \"three\"", "deleted t2 \"two\""]
    );
    // A handler for a change holds the whole row, before and after.
    let RowEvent::Changed(change) = &second[0] else { panic!() };
    assert_eq!(change.before.value, todo("one", Some("open")));
    assert_eq!(change.after.value, todo("one, edited", Some("open")));

    // The same result again wakes nobody.
    let third = differ.diff(&json!({"todos": [
        {"id": "t1", "title": "one, edited", "status": "open"},
        {"id": "t3", "title": "three"}
    ]}));
    assert!(third.is_empty());
}

#[test]
fn a_row_that_does_not_fit_its_type_is_named_and_never_handed_over_as_if_it_did() {
    let mut differ = RowDiffer::<Todo>::new();
    let events = differ.diff(&json!({"todos": [
        {"id": "wrong-type", "title": 42},
        {"id": "missing", "status": "open"},
        {"id": "fine", "title": "ok", "status": null}
    ]}));
    assert_eq!(
        told(&events),
        [
            "invalid wrong-type title: expected string, found number",
            "invalid missing title: expected string, found nothing",
            "added fine \"ok\"",
        ]
    );

    // Still wrong on the next result: said once, not on every refresh.
    let again = differ.diff(&json!({"todos": [
        {"id": "wrong-type", "title": 42},
        {"id": "missing", "status": "open"},
        {"id": "fine", "title": "ok"}
    ]}));
    assert!(again.is_empty(), "{:?}", told(&again));

    // Fixed on the server: it arrives as a row now. Never seen as a row, an
    // invalid one that leaves is not a deletion.
    let fixed = differ.diff(&json!({"todos": [
        {"id": "wrong-type", "title": "a string now"},
        {"id": "fine", "title": "ok"}
    ]}));
    assert_eq!(told(&fixed), ["added wrong-type \"a string now\""]);
}

#[test]
fn a_row_that_stops_fitting_its_type_is_reported_and_its_last_good_value_kept_for_the_deletion() {
    let mut differ = RowDiffer::<Todo>::new();
    differ.diff(&json!({"todos": [{"id": "t1", "title": "good"}]}));
    let broke = differ.diff(&json!({"todos": [{"id": "t1", "title": false}]}));
    assert_eq!(told(&broke), ["invalid t1 title: expected string, found boolean"]);
    let gone = differ.diff(&json!({"todos": []}));
    assert_eq!(told(&gone), ["deleted t1 \"good\""]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_add_on_change_and_on_delete_fire_for_a_typed_query() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one", "status": "open"}));
    mock.put("todos", "done-1", json!({"title": "not selected", "status": "done"}));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Arc::new(Reactor::with_options(cfg, ClientOptions::default()));
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");

    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let (added, changed, deleted) = (seen.clone(), seen.clone(), seen.clone());
    let handle = reactor
        .watch(Todo::query().filter(Todo::FIELDS.status.eq("open")))
        .await
        .on_add(move |row| added.lock().unwrap().push(format!("add {} {}", row.id, row.value.title)))
        .on_change(move |change| {
            changed.lock().unwrap().push(format!(
                "change {} {} -> {}",
                change.after.id, change.before.value.title, change.after.value.title
            ))
        })
        .on_delete(move |row| deleted.lock().unwrap().push(format!("delete {} {}", row.id, row.value.title)))
        .run();

    let wait_for = |expected: Vec<&'static str>| {
        let seen = seen.clone();
        async move {
            let ok = wait_until(5000, || *seen.lock().unwrap() == expected).await;
            assert!(ok.is_some(), "handlers saw {:?}, not {expected:?}", seen.lock().unwrap());
        }
    };
    wait_for(vec!["add t1 one"]).await;

    // The query the server was asked is the one the typed builder made.
    let asked = mock.frames_with_op("add-query");
    assert_eq!(asked[0].1["q"], json!({"todos": {"$": {"where": {"status": "open"}}}}));

    mock.put("todos", "t1", json!({"title": "one, edited", "status": "open"}));
    mock.put("todos", "t2", json!({"title": "two", "status": "open"}));
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for(vec!["add t1 one", "change t1 one -> one, edited", "add t2 two"]).await;

    mock.delete("todos", "t1");
    mock.send(Ctl::Refresh { only: vec![] });
    wait_for(vec![
        "add t1 one",
        "change t1 one -> one, edited",
        "add t2 two",
        "delete t1 one, edited",
    ])
    .await;

    // Dropping the handle ends the watch and the subscription.
    drop(handle);
    let ended = wait_until(5000, || !mock.frames_with_op("remove-query").is_empty()).await;
    assert!(ended.is_some(), "the query was not removed");
    reactor.stop().await;
}
