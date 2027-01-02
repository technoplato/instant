//! Typed row events: `on_add`, `on_change`, `on_delete` for a typed query.
//!
//! Nothing in a caller's code is a string that must match the schema: the
//! collection comes from the entity type, a filter from the entity's typed
//! fields, and each handler receives the entity itself.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
mod support;

use by_hand::{answer, asking, fail, open, quick, request, todo as titled, waiting_for_the_test};
use instant_client::watch::{RowDiffer, RowEvent, Watch};
use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use instant_core::typed::InstantEntity;
use instant_schema::InstantEntity;
use serde_json::{json, Value};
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

/// A host that keeps a list by these events holds the row all along: it was
/// given it, and nothing took it away. A second addition would be a second
/// row there.
#[test]
fn a_row_that_fits_again_is_a_change_of_the_row_a_handler_holds_and_no_second_addition() {
    let mut differ = RowDiffer::<Todo>::new();
    let shows = |title: Value| json!({"todos": [{"id": "t1", "title": title}]});
    differ.diff(&shows(json!("good")));
    differ.diff(&shows(json!(7)));
    assert_eq!(told(&differ.diff(&shows(json!("better")))), ["changed t1 \"good\" -> \"better\""]);
    differ.diff(&shows(json!(7)));
    assert!(differ.diff(&shows(json!("better"))).is_empty(), "as the handler holds it");
}

// ---------------------------------------------------------------------------
// Against a server
// ---------------------------------------------------------------------------

/// A watch of every todo, and what it was told of the server's failures.
async fn watched(reactor: &Arc<Reactor>) -> (Watch<Todo>, Arc<Mutex<Vec<String>>>) {
    let failures: Arc<Mutex<Vec<String>>> = Arc::default();
    let tell = failures.clone();
    let watch = reactor.watch(Todo::query()).await.on_error(move |why| tell.lock().unwrap().push(why));
    (watch, failures)
}

/// The next events there are, as text. A result that changed no row is none.
async fn next(watch: &mut Watch<Todo>) -> Vec<String> {
    let events = async {
        loop {
            let events = watch.next().await.expect("the client runs");
            if !events.is_empty() {
                return told(&events);
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), events).await.expect("an event in time")
}

/// What a write did at once is undone event by event when the server refuses
/// it: each handler is told the reverse of what it was told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_is_taken_back_by_the_reverse_of_each_event_it_made() {
    let mock = Mock::start(waiting_for_the_test()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let (reactor, _durable) = open("watch-refused", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    let (mut watch, failures) = watched(&reactor).await;
    answer(&mock, &asking(&mock, "todos", 0).await, 1);
    assert_eq!(next(&mut watch).await, ["added t1 \"one\""]);

    let writes = [
        (titled("t1", "mine"), "changed t1 \"one\" -> \"mine\"", "changed t1 \"mine\" -> \"one\""),
        (titled("t2", "mine too"), "added t2 \"mine too\"", "deleted t2 \"mine too\""),
        (json!([["delete-entity", "t1", "todos"]]), "deleted t1 \"one\"", "added t1 \"one\""),
    ];
    for (nth, (write, does, undoes)) in writes.into_iter().enumerate() {
        let write = reactor.enqueue_write(write).await.expect("held");
        assert_eq!(next(&mut watch).await, [does], "before any server");
        let (_, _, sent) = request(&mock, "transact", nth).await;
        fail(&mock, &sent, 400, "permission-denied", "not for you", Value::Null);
        assert!(write.confirmed().await.is_err());
        assert_eq!(next(&mut watch).await, [undoes]);
    }

    // One the server takes is told once: its answer restates it.
    let write = reactor.enqueue_write(titled("t1", "taken")).await.expect("held");
    assert_eq!(next(&mut watch).await, ["changed t1 \"one\" -> \"taken\""]);
    request(&mock, "transact", 3).await;
    mock.send(Ctl::ReplyTransact { idx: 3, ok: true });
    let tx_id = write.confirmed().await.expect("taken").expect("its number");
    mock.put("todos", "t1", json!({"title": "taken"}));
    mock.put("todos", "t3", json!({"title": "three"}));
    mock.send(Ctl::RefreshWithTx { only: vec![], tx_id });
    assert_eq!(next(&mut watch).await, ["added t3 \"three\""]);
    assert!(failures.lock().unwrap().is_empty());
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_connection_adds_no_row_again_and_tells_only_what_changed_meanwhile() {
    let mock = Mock::start(waiting_for_the_test()).await;
    for id in ["t1", "t2", "t3"] {
        mock.put("todos", id, json!({"title": id}));
    }
    let (reactor, _durable) = open("watch-reconnect", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    let (mut watch, failures) = watched(&reactor).await;
    answer(&mock, &asking(&mock, "todos", 0).await, 1);
    assert_eq!(next(&mut watch).await, ["added t1 \"t1\"", "added t2 \"t2\"", "added t3 \"t3\""]);

    // The same rows over a second connection, then others over a third.
    mock.send(Ctl::DropAll);
    answer(&mock, &asking(&mock, "todos", 1).await, 2);
    mock.send(Ctl::DropAll);
    let asked = asking(&mock, "todos", 2).await;
    mock.put("todos", "t1", json!({"title": "edited"}));
    mock.delete("todos", "t2");
    mock.put("todos", "t4", json!({"title": "t4"}));
    answer(&mock, &asked, 3);
    assert_eq!(
        next(&mut watch).await,
        ["changed t1 \"t1\" -> \"edited\"", "added t4 \"t4\"", "deleted t2 \"t2\""]
    );
    assert!(failures.lock().unwrap().is_empty(), "a cut is no failure of the query");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_the_server_fails_deletes_no_row_and_what_is_written_still_shows() {
    let mock = Mock::start(waiting_for_the_test()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let (reactor, _durable) = open("watch-failed", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    let (mut watch, failures) = watched(&reactor).await;
    answer(&mock, &asking(&mock, "todos", 0).await, 1);
    assert_eq!(next(&mut watch).await, ["added t1 \"one\""]);

    mock.send(Ctl::DropAll);
    let (_, asked) = asking(&mock, "todos", 1).await;
    fail(&mock, &asked, 400, "permission-denied", "not for you", Value::Null);
    while failures.lock().unwrap().is_empty() {
        let quiet = tokio::time::timeout(Duration::from_secs(20), watch.next()).await.expect("the failure in time");
        assert_eq!(quiet.as_deref().map(told), Some(vec![]), "no row went for it");
    }
    assert_eq!(failures.lock().unwrap().len(), 1);
    assert!(failures.lock().unwrap()[0].contains("not for you"));

    let _write = reactor.enqueue_write(titled("t2", "mine")).await.expect("held");
    assert_eq!(next(&mut watch).await, ["added t2 \"mine\""]);
    assert_eq!(failures.lock().unwrap().len(), 1, "said once for as long as it lasts");

    mock.send(Ctl::DropAll);
    mock.delete("todos", "t1");
    answer(&mock, &asking(&mock, "todos", 2).await, 2);
    assert_eq!(next(&mut watch).await, ["deleted t1 \"one\""]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_invalid_names_the_row_and_the_handlers_of_good_rows_are_not_told_of_it() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "one"}));
    let (reactor, _durable) = open("watch-invalid", &mock, quick()).await;
    let reactor = Arc::new(reactor);
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let note = |kind: &'static str| {
        let seen = seen.clone();
        move |what: String| seen.lock().unwrap().push(format!("{kind} {what}"))
    };
    let (added, changed, deleted, invalid) = (note("add"), note("change"), note("delete"), note("invalid"));
    let _handle = reactor
        .watch(Todo::query())
        .await
        .on_add(move |row| added(row.id))
        .on_change(move |change| changed(format!("{} {}", change.before.value.title, change.after.value.title)))
        .on_delete(move |row| deleted(row.id))
        .on_invalid(move |row| invalid(format!("{} {} {}", row.id, row.problems[0].field, row.problems[0].found)))
        .run();
    let mut expected = Vec::new();
    for (title, is_told) in [
        (json!("one"), vec!["add t1"]),
        (json!(5), vec!["invalid t1 title number"]),
        (json!("two"), vec!["change one two"]),
    ] {
        mock.put("todos", "t1", json!({"title": title}));
        mock.send(Ctl::Refresh { only: vec![] });
        expected.extend(is_told);
        let as_expected = wait_until(20_000, || *seen.lock().unwrap() == expected).await;
        assert!(as_expected.is_some(), "told {:?}, not {expected:?}", seen.lock().unwrap());
    }
    reactor.stop().await;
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
