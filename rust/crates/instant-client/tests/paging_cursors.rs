//! Pages and cursors through the client, over a socket.
//!
//! The server cuts a page and says where it starts and ends. The client
//! keeps that with the page's rows, shows the page by it, gives it to the
//! caller, stores it, and takes its changes from refresh deltas.
//!
//! What each test holds, by the defect it was written against:
//!
//! - a page after a cursor shows the rows the server sent for it (it showed
//!   none: the server's page info never reached the engine);
//! - a page the server cut with `offset` shows those rows (the client skipped
//!   `offset` rows a second time);
//! - a typed query's `order` has one key, and can ask for a page by cursor
//!   (it sent two keys, which the server refuses);
//! - a refresh delta moves a page's cursors (it dropped them);
//! - the ISN the server sends with results and writes is read (it was not);
//! - a date attribute orders text and numbers by the moment;
//! - `3.5` in an `i64` field is a typed error (it read as `0`);
//! - a catch-up read on the server's clock delivers a row written offline
//!   hours ago and a row whose transaction committed late.
//!
//! The server here is the in-process fake. It does not page by itself: each
//! test sends the frames a real server sends for the query, as recorded in
//! the server's source (`reactive/session.clj`, `db/instaql.clj`).

mod support;

use instant_client::durable::{Durable, DurableOptions};
use instant_client::paging::{
    catch_up, page_rows, CatchUpError, CatchUpState, Cursor, PageInfo, PageRow, SettledFence, DEFAULT_SETTLE_MS,
};
use instant_client::watch::{RowDiffer, RowEvent};
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use instant_core::typed::{InstantEntity, OrderDir, OrderDirection};
use instant_schema::InstantEntity;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;
use tokio::sync::watch;

const ID: &str = "a-todos-id";

/// A server that answers no query by itself: the test sends each answer.
fn silent() -> Opts {
    Opts {
        drop_add_query_ok: true,
        ..Opts::default()
    }
}

async fn start(mock: &Mock) -> Reactor {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_options(cfg, ClientOptions::default());
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    reactor
}

fn cursor(id: &str, created_at: i64) -> Value {
    json!([id, ID, id, created_at])
}

fn page_info(start: Option<(&str, i64)>, end: Option<(&str, i64)>, next: bool, previous: bool) -> Value {
    json!({"todos": {
        "start-cursor": start.map(|(id, at)| cursor(id, at)),
        "end-cursor": end.map(|(id, at)| cursor(id, at)),
        "has-next-page?": next,
        "has-previous-page?": previous,
    }})
}

fn todo_triples(rows: &[(&str, i64)]) -> Vec<Value> {
    rows.iter()
        .flat_map(|(id, at)| {
            [
                json!([id, ID, id, at]),
                json!([id, attr_id("todos", "title"), format!("title of {id}"), at]),
            ]
        })
        .collect()
}

/// The server's whole result for a query: its rows, and beside them the page
/// info, where the server puts it.
fn result(rows: &[(&str, i64)], page_info: Option<Value>) -> Value {
    let mut data = json!({"datalog-result": {"join-rows": [todo_triples(rows)]}});
    if let Some(page_info) = page_info {
        data["page-info"] = page_info;
    }
    json!([{"data": data, "child-nodes": []}])
}

fn add_query_ok(q: &Value, rows: &[(&str, i64)], page_info: Option<Value>) -> Value {
    json!({
        "op": "add-query-ok",
        "q": q,
        "result": result(rows, page_info),
        "processed-tx-id": 40,
        "processed-isn": "0/16/B3740040",
        "version": 1,
    })
}

/// The ids a subscriber holds, in the result's order.
fn ordered_ids(state: &QueryState) -> Vec<String> {
    state
        .data()
        .and_then(|d| d.get("todos"))
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.get("id").and_then(Value::as_str).map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

async fn wait_for_ids(results: &mut watch::Receiver<QueryState>, expected: &[&str]) {
    let timed_out = tokio::time::timeout(
        Duration::from_secs(5),
        results.wait_for(|state| matches!(state, QueryState::Data(_)) && ordered_ids(state) == expected),
    )
    .await
    .is_err();
    if timed_out {
        panic!("the subscriber holds {:?}, not {expected:?}", &*results.borrow());
    }
}

/// Give the client time to take a frame that must change nothing.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(150)).await;
}

// ---------------------------------------------------------------------------
// Pages by cursor
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_after_a_cursor_shows_the_rows_the_server_sent() {
    let mock = Mock::start(silent()).await;
    let reactor = start(&mock).await;

    // The first page: two rows, and the server says there are more.
    let first = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 2}}});
    let mut page_one = reactor.subscribe(first.clone()).await;
    mock.send(Ctl::SendRaw(add_query_ok(
        &first,
        &[("t1", 1001), ("t2", 1002)],
        Some(page_info(Some(("t1", 1001)), Some(("t2", 1002)), true, false)),
    )));
    wait_for_ids(&mut page_one, &["t1", "t2"]).await;

    // What the caller is given beside the rows.
    let (end, processed_isn, processed_tx_id) = {
        let state = page_one.borrow();
        let page = state.page_info("todos").expect("the page info of todos");
        assert!(page.has_next_page && !page.has_previous_page);
        assert_eq!(page.start_cursor, Some(Cursor::of_row(ID, "t1", 1001)));
        (
            page.end_cursor.expect("an end cursor"),
            state.processed_isn().map(String::from),
            state.processed_tx_id(),
        )
    };
    assert_eq!(end.to_json(), cursor("t2", 1002));
    assert_eq!(processed_isn.as_deref(), Some("0/16/B3740040"));
    assert_eq!(processed_tx_id, Some(40));

    // The next page, asked for with the cursor as the server gave it.
    let second = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 2, "after": end.to_json()}}});
    let mut page_two = reactor.subscribe(second.clone()).await;
    // Until the server answers, the client cannot know which rows are in it.
    settle().await;
    assert!(ordered_ids(&page_two.borrow()).is_empty());
    let asked = mock.frames_with_op("add-query");
    assert_eq!(asked.last().expect("the second add-query").1["q"]["todos"]["$"]["after"], cursor("t2", 1002));

    mock.send(Ctl::SendRaw(add_query_ok(
        &second,
        &[("t3", 1003), ("t4", 1004)],
        Some(page_info(Some(("t3", 1003)), Some(("t4", 1004)), false, true)),
    )));
    wait_for_ids(&mut page_two, &["t3", "t4"]).await;
    let page = page_two.borrow().page_info("todos").expect("page info");
    assert!(!page.has_next_page && page.has_previous_page);

    // The first page is its own query with its own rows.
    assert_eq!(ordered_ids(&page_one.borrow()), ["t1", "t2"]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_the_server_cut_with_offset_is_not_cut_again() {
    let mock = Mock::start(silent()).await;
    let reactor = start(&mock).await;

    // The server skipped two rows and sent the next two.
    let q = json!({"todos": {"$": {"offset": 2, "limit": 2}}});
    let mut results = reactor.subscribe(q.clone()).await;
    mock.send(Ctl::SendRaw(add_query_ok(
        &q,
        &[("t3", 1003), ("t4", 1004)],
        Some(page_info(Some(("t3", 1003)), Some(("t4", 1004)), true, true)),
    )));
    wait_for_ids(&mut results, &["t3", "t4"]).await;

    // A page further in: offset 20, limit 10. Ten rows arrive, and ten show.
    let q = json!({"todos": {"$": {"offset": 20, "limit": 10}}});
    let mut results = reactor.subscribe(q.clone()).await;
    let ids: Vec<String> = (21..=30).map(|n| format!("t{n}")).collect();
    let rows: Vec<(&str, i64)> = ids.iter().zip(1021..).map(|(id, at)| (id.as_str(), at)).collect();
    mock.send(Ctl::SendRaw(add_query_ok(
        &q,
        &rows,
        Some(page_info(Some(("t21", 1021)), Some(("t30", 1030)), false, true)),
    )));
    let expected: Vec<&str> = ids.iter().map(String::as_str).collect();
    wait_for_ids(&mut results, &expected).await;
    reactor.stop().await;
}

/// A query from the beginning of its order shows a row this client just
/// wrote, although it sorts past the last row the server sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_write_shows_at_once_in_an_ordered_query() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..silent()
    })
    .await;
    let reactor = Arc::new(start(&mock).await);
    let q = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}}}});
    let mut results = reactor.subscribe(q.clone()).await;
    mock.send(Ctl::SendRaw(add_query_ok(
        &q,
        &[("t1", 1001), ("t2", 1002)],
        Some(page_info(Some(("t1", 1001)), Some(("t2", 1002)), false, false)),
    )));
    wait_for_ids(&mut results, &["t1", "t2"]).await;

    let writer = reactor.clone();
    let write = tokio::spawn(async move {
        writer
            .transact(json!([
                ["add-triple", "mine", ID, "mine"],
                ["add-triple", "mine", attr_id("todos", "title"), "not sent yet"],
            ]))
            .await
    });
    wait_for_ids(&mut results, &["t1", "t2", "mine"]).await;

    // The server accepts it, and says where it landed in its commit order.
    let sent = wait_until(3000, || !mock.frames_with_op("transact").is_empty()).await;
    assert!(sent.is_some(), "the write was sent");
    assert_eq!(reactor.last_transact_isn(), None);
    let id = mock.frames_with_op("transact")[0].1["client-event-id"].clone();
    mock.send(Ctl::SendRaw(
        json!({"op": "transact-ok", "tx-id": 41, "isn": "0/16/B3740041", "client-event-id": id}),
    ));
    assert_eq!(write.await.expect("the write's task").expect("accepted"), Some(41));
    assert_eq!(reactor.last_transact_isn().as_deref(), Some("0/16/B3740041"));
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Refresh deltas move a page's cursors
// ---------------------------------------------------------------------------

fn delta_frame(q: &Value, base: i64, delta: Value) -> Value {
    let mut delta = delta;
    delta["base-version"] = json!(base);
    json!({
        "op": "refresh-ok",
        "processed-tx-id": 41 + base,
        "processed-isn": format!("0/16/B37400{:02}", 41 + base),
        "computations": [{"instaql-query": q, "version": base + 1, "instaql-delta": delta}],
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_shifts_an_ascending_tail_and_its_page_info() {
    let mock = Mock::start(silent()).await;
    let reactor = start(&mock).await;
    let q = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "last": 3}}});
    let mut tail = reactor.subscribe(q.clone()).await;
    mock.send(Ctl::SendRaw(add_query_ok(
        &q,
        &[("t1", 1001), ("t2", 1002), ("t3", 1003)],
        Some(page_info(Some(("t1", 1001)), Some(("t3", 1003)), false, false)),
    )));
    wait_for_ids(&mut tail, &["t1", "t2", "t3"]).await;

    // A new row: the oldest leaves the window, and the page info moves.
    mock.send(Ctl::SendRaw(delta_frame(
        &q,
        1,
        json!({
            "added": todo_triples(&[("t4", 1004)]),
            "removed": [],
            "removed-entities": ["t1"],
            "page-info": page_info(Some(("t2", 1002)), Some(("t4", 1004)), false, true),
        }),
    )));
    wait_for_ids(&mut tail, &["t2", "t3", "t4"]).await;
    {
        let state = tail.borrow();
        let page = state.page_info("todos").expect("page info");
        assert_eq!(page.start_cursor, Some(Cursor::of_row(ID, "t2", 1002)));
        assert_eq!(page.end_cursor, Some(Cursor::of_row(ID, "t4", 1004)));
        assert!(page.has_previous_page);
        assert_eq!(state.processed_isn(), Some("0/16/B3740042"));
    }

    // A delta that says nothing about page info leaves it as it was.
    mock.send(Ctl::SendRaw(delta_frame(
        &q,
        2,
        json!({
            "added": [["t4", attr_id("todos", "title"), "edited", 1004]],
            "removed": [],
            "removed-entities": [],
        }),
    )));
    let edited = tokio::time::timeout(
        Duration::from_secs(5),
        tail.wait_for(|state| state.data().is_some_and(|d| d["todos"][2]["title"] == "edited")),
    )
    .await
    .is_ok();
    assert!(edited, "the delta was applied: {:?}", &*tail.borrow());
    let page = tail.borrow().page_info("todos").expect("page info is kept");
    assert_eq!(page.end_cursor, Some(Cursor::of_row(ID, "t4", 1004)));

    assert_eq!(mock.frames_with_op("add-query").len(), 1, "no delta made the client ask again");
    reactor.stop().await;
}

/// A live read from a cursor: every row after it, as a catch-up read holds
/// once it has caught up. A row the server adds past the end cursor shows
/// when the delta that adds it moves the cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_extends_a_live_read_from_a_cursor() {
    let mock = Mock::start(silent()).await;
    let reactor = start(&mock).await;
    let q = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "after": cursor("t2", 1002)}}});
    let mut tail = reactor.subscribe(q.clone()).await;
    mock.send(Ctl::SendRaw(add_query_ok(
        &q,
        &[("t3", 1003)],
        Some(page_info(Some(("t3", 1003)), Some(("t3", 1003)), false, true)),
    )));
    wait_for_ids(&mut tail, &["t3"]).await;

    mock.send(Ctl::SendRaw(delta_frame(
        &q,
        1,
        json!({
            "added": todo_triples(&[("t4", 1004)]),
            "page-info": page_info(Some(("t3", 1003)), Some(("t4", 1004)), false, true),
        }),
    )));
    wait_for_ids(&mut tail, &["t3", "t4"]).await;
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// The typed builder
// ---------------------------------------------------------------------------

#[derive(InstantEntity, Clone, Debug, PartialEq)]
#[instant(name = "todos")]
struct Todo {
    title: String,
    #[instant(indexed)]
    n: i64,
}

/// The query a typed watch sends has an `order` of exactly one key (the
/// server refuses any other) and can ask for a page by cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typed_query_sends_one_order_key_and_a_cursor() {
    let mock = Mock::start(silent()).await;
    let reactor = Arc::new(start(&mock).await);
    let after = Cursor::of_row(ID, "t2", 1002);

    let _by_field = reactor.watch(Todo::query().order(Todo::FIELDS.n, OrderDir::Desc).limit(5)).await;
    let _by_server = reactor
        .watch(
            Todo::query()
                .order_by_server_created_at(OrderDirection::Asc)
                .first(2)
                .after(&after)
                .after_inclusive(false),
        )
        .await;
    let asked = wait_until(3000, || mock.frames_with_op("add-query").len() == 2).await;
    assert!(asked.is_some(), "both queries were sent");
    let sent: Vec<Value> = mock
        .frames_with_op("add-query")
        .into_iter()
        .map(|(_, frame)| frame["q"]["todos"]["$"].clone())
        .collect();

    let by_field = sent.iter().find(|d| d.get("limit").is_some()).expect("the query ordered by n");
    assert_eq!(by_field["order"], json!({"n": "desc"}), "one key, the field asked for");
    let by_server = sent.iter().find(|d| d.get("first").is_some()).expect("the query ordered by the server");
    assert_eq!(by_server["order"], json!({"serverCreatedAt": "asc"}));
    assert_eq!(by_server["first"], 2);
    assert_eq!(by_server["after"], cursor("t2", 1002));
    assert_eq!(by_server["afterInclusive"], false);
    assert!(by_server.get("limit").is_none() && by_server.get("last").is_none());
    reactor.stop().await;
}

/// A stored `3.5` where the entity reads an `i64` is a typed error that
/// names the field. It is never handed over as a row whose `n` is 0.
#[test]
fn a_fraction_in_an_integer_field_is_a_typed_error() {
    let refused = Todo::from_value(&instant_core::value::Value::from(json!({"title": "t", "n": 3.5})));
    let message = refused.expect_err("3.5 is not an i64");
    assert!(message.contains("n") && message.contains("3.5"), "{message}");

    let mut differ = RowDiffer::<Todo>::new();
    let events = differ.diff(&json!({"todos": [
        {"id": "whole", "title": "a", "n": 3},
        {"id": "fraction", "title": "b", "n": 3.5},
        {"id": "text", "title": "c", "n": "3"},
    ]}));
    let told: Vec<String> = events
        .iter()
        .map(|event| match event {
            RowEvent::Added(row) => format!("added {} n={}", row.id, row.value.n),
            RowEvent::Invalid(row) => format!(
                "invalid {} {}",
                row.id,
                row.problems
                    .iter()
                    .map(|p| format!("{}: expected {}, found {}", p.field, p.expected, p.found))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        told,
        [
            "added whole n=3",
            "invalid fraction n: expected integer, found fraction",
            "invalid text n: expected number, found string",
        ]
    );
}

// ---------------------------------------------------------------------------
// Date order
// ---------------------------------------------------------------------------

/// A date attribute holding ISO text and numbers of milliseconds orders by
/// the moment each names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_date_attribute_orders_iso_text_and_numbers_by_the_moment() {
    let mock = Mock::start(silent()).await;
    let reactor = start(&mock).await;
    let q = json!({"todos": {"$": {"order": {"n": "asc"}}}});
    let mut results = reactor.subscribe(q.clone()).await;

    // The catalog says `n` is a date the server checks and indexes.
    let mut attrs = attrs_json();
    for attr in attrs.as_array_mut().unwrap() {
        if attr["id"] == attr_id("todos", "n") {
            attr["checked-data-type"] = json!("date");
            attr["index?"] = json!(true);
        }
    }
    mock.send(Ctl::SendRaw(json!({"op": "refresh-ok", "computations": [], "attrs": attrs})));

    let n = attr_id("todos", "n");
    // 2024-01-01T00:00:00Z is 1_704_067_200_000.
    let triples = json!([[
        ["late", ID, "late", 1], ["late", n, "2024-01-01T00:00:00.001Z", 1],
        ["middle", ID, "middle", 2], ["middle", n, 1_704_067_200_000_i64, 2],
        ["early", ID, "early", 3], ["early", n, "2023-12-31T23:59:59.000Z", 3],
    ]]);
    mock.send(Ctl::SendRaw(json!({
        "op": "add-query-ok", "q": q, "processed-tx-id": 1,
        "result": [{"data": {"datalog-result": {"join-rows": triples}}, "child-nodes": []}],
    })));
    wait_for_ids(&mut results, &["early", "middle", "late"]).await;
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// On disk
// ---------------------------------------------------------------------------

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-paging-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

/// A page the server cut is shown from disk at the next launch, with no
/// server: its rows and the bounds the server gave it are both kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_and_its_page_info_come_back_from_disk() {
    let path = temp_store("cold");
    let mock = Mock::start(silent()).await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let q = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 2, "after": cursor("t2", 1002)}}});
    {
        let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
        let reactor = Reactor::open(cfg.clone(), ClientOptions::default(), durable.clone())
            .await
            .expect("open the client");
        reactor.start().await.expect("start");
        reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
        let mut results = reactor.subscribe(q.clone()).await;
        mock.send(Ctl::SendRaw(add_query_ok(
            &q,
            &[("t3", 1003), ("t4", 1004)],
            Some(page_info(Some(("t3", 1003)), Some(("t4", 1004)), true, true)),
        )));
        wait_for_ids(&mut results, &["t3", "t4"]).await;
        assert!(results.borrow().query_data().is_some_and(|data| data.from_server()));

        // A delta that moves only the page info writes it, and no entity.
        durable.flush().await.expect("flush");
        let before = durable.metrics();
        mock.send(Ctl::SendRaw(delta_frame(
            &q,
            1,
            json!({"page-info": page_info(Some(("t3", 1003)), Some(("t4", 1004)), false, true)}),
        )));
        let moved = tokio::time::timeout(
            Duration::from_secs(5),
            results.wait_for(|state| state.page_info("todos").is_some_and(|page| !page.has_next_page)),
        )
        .await
        .is_ok();
        assert!(moved, "the delta's page info reached the subscriber");
        durable.flush().await.expect("flush");
        let wrote = durable.metrics().since(&before);
        assert_eq!((wrote.entity_upserts, wrote.entity_deletes), (0, 0), "{wrote:?}");
        reactor.stop().await;
    }
    mock.stop_listening().await;

    // The next launch, with nothing to connect to.
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store again");
    let reactor = Reactor::open(cfg, ClientOptions::default(), durable).await.expect("open the client again");
    // Where it starts and ends is known before the page is asked for.
    let kept = reactor.kept_page_info(&q, "todos").await;
    let another = json!({"todos": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 2}}});
    assert_eq!(reactor.kept_page_info(&another, "todos").await, None, "nobody ever asked for this one");
    let mut results = reactor.subscribe(q).await;
    wait_for_ids(&mut results, &["t3", "t4"]).await;
    let state = results.borrow().clone();
    let page = state.page_info("todos").expect("the stored page info");
    assert_eq!(kept.as_ref(), Some(&page));
    assert_eq!(page.end_cursor, Some(Cursor::of_row(ID, "t4", 1004)));
    assert!(!page.has_next_page && page.has_previous_page, "as the last delta left it");
    assert!(
        state.query_data().is_some_and(|data| !data.from_server()),
        "these rows are the disk's: no server has answered this launch"
    );
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// Catch-up on the server's clock
// ---------------------------------------------------------------------------

/// A table as the server holds it, for the catch-up tests: each row with the
/// time the server stamped it (when its transaction began), the time the
/// writer's own clock said, and when its transaction committed.
#[derive(Clone, Debug)]
struct ServerRow {
    id: &'static str,
    server_created_at: i64,
    client_created_at: i64,
    committed_at: i64,
}

fn server_row(id: &'static str, server_created_at: i64) -> ServerRow {
    ServerRow {
        id,
        server_created_at,
        client_created_at: server_created_at,
        committed_at: server_created_at,
    }
}

/// What the server answers `first: N, after: cursor` with at server time
/// `now`, ordered by `serverCreatedAt`: the rows committed by then.
fn serve(table: &[ServerRow], now: i64, query: &Value) -> (Vec<PageRow>, PageInfo) {
    let dollar = &query["todos"]["$"];
    assert_eq!(dollar["order"], json!({"serverCreatedAt": "asc"}), "a catch-up read has one order");
    assert!(dollar.get("offset").is_none(), "and never an offset");
    let first = dollar["first"].as_u64().expect("a page size") as usize;
    let after = dollar.get("after").and_then(Cursor::from_json);

    let mut visible: Vec<&ServerRow> = table.iter().filter(|row| row.committed_at <= now).collect();
    visible.sort_by_key(|row| (row.server_created_at, row.id));
    let past: Vec<&ServerRow> = visible
        .into_iter()
        .filter(|row| {
            after.as_ref().is_none_or(|after| {
                (row.server_created_at, row.id) > (after.created_at_ms(), after.entity_id())
            })
        })
        .collect();
    let page: Vec<PageRow> = past
        .iter()
        .take(first)
        .map(|row| PageRow {
            id: row.id.to_string(),
            created_at_ms: row.server_created_at,
        })
        .collect();
    let cursor = |row: &PageRow| Cursor::of_row(ID, row.id.clone(), row.created_at_ms);
    let info = PageInfo {
        start_cursor: page.first().map(cursor),
        end_cursor: page.last().map(cursor),
        has_next_page: past.len() > first,
        has_previous_page: after.is_some(),
    };
    (page, info)
}

/// One pass of a catch-up read against the table at server time `now`.
/// Returns the ids delivered, in order.
fn pass(state: &mut CatchUpState, table: &[ServerRow], now: i64) -> Vec<String> {
    state.begin_pass();
    // The probe: the newest row there is, for how far the server's clock is.
    if let Some(newest) = table.iter().filter(|r| r.committed_at <= now).map(|r| r.server_created_at).max() {
        state.note_newest(newest);
    }
    let mut delivered = Vec::new();
    loop {
        let (rows, info) = serve(table, now, &state.next_query());
        delivered.extend(rows.iter().map(|row| row.id.clone()));
        let advance = state.apply_page(&rows, &info, None, None).expect("a page");
        if !advance.more {
            return delivered;
        }
    }
}

const HOUR: i64 = 3_600_000;
const T0: i64 = 1_700_000_000_000;

/// A row written offline an hour ago arrives now. By the writer's clock it
/// is an hour old; the server stamps it with the moment it arrived. A reader
/// that had already caught up is given it.
#[test]
fn a_row_written_offline_hours_ago_is_delivered_by_the_servers_clock() {
    // Eight rows a second apart, then two more a hundred seconds later.
    let ids = ["r0", "r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8", "r9"];
    let mut table: Vec<ServerRow> = ids
        .iter()
        .zip(0..)
        .map(|(id, n)| server_row(id, if n < 8 { T0 + n * 1000 } else { T0 + 100_000 + (n - 8) * 1000 }))
        .collect();
    let mut now = T0 + 120_000;

    let mut reader = CatchUpState::new("todos", 4);
    assert_eq!(pass(&mut reader, &table, now), ids, "the first pass reads every row, in pages of 4");
    // The eight old rows are settled. The two new ones are within the
    // settle time of the newest row seen, so the fence stays behind them.
    let caught_up = reader.fence().clone();
    assert_eq!(caught_up.cursor.as_ref().map(Cursor::entity_id), Some("r7"));
    assert_eq!(caught_up.newest_seen_ms, Some(T0 + 101_000));

    // A device that was offline sends a row it wrote an hour ago.
    now += 60_000;
    table.push(ServerRow {
        id: "offline",
        server_created_at: now,
        client_created_at: now - HOUR,
        committed_at: now,
    });

    // By the writer's clock the row is far behind any reader's mark, with or
    // without a 30 s overlap: a reader on that clock never asks for it.
    let newest_client_time_seen = T0 + 101_000;
    let offline = table.last().unwrap();
    assert!(offline.client_created_at < newest_client_time_seen - DEFAULT_SETTLE_MS);

    // On the server's clock it is after the fence, and the next pass has it:
    // with the two rows that had not settled, read again, and none of the
    // eight that had.
    assert_eq!(pass(&mut reader, &table, now), ["r8", "r9", "offline"]);
    // Now the two are a minute behind the newest row: settled.
    assert_eq!(reader.fence().cursor.as_ref().map(Cursor::entity_id), Some("r9"));
    assert_eq!(pass(&mut reader, &table, now + 1), ["offline"]);
}

/// Two writers. A's transaction begins first and commits last; B's begins
/// later and commits at once. A reader that arrives between sees B and not
/// A. If it kept B's cursor as its mark, A would land behind it for good.
/// The fence stays behind both until they are old enough to be sure of.
#[test]
fn a_transaction_that_commits_late_is_not_stepped_over() {
    let old = server_row("old", T0 - 10 * 60_000);
    let a = ServerRow {
        id: "a",
        server_created_at: T0 + 100,
        client_created_at: T0 + 100,
        committed_at: T0 + 250,
    };
    let b = server_row("b", T0 + 150);
    let table = vec![old, a, b];

    let mut reader = CatchUpState::new("todos", 10);
    // At T0 + 200, A is not committed: the server shows the old row and B.
    assert_eq!(pass(&mut reader, &table, T0 + 200), ["old", "b"]);
    let fence = reader.fence().cursor.clone().expect("the old row is settled");
    assert_eq!(fence.entity_id(), "old", "the fence is not at B, the last row read");

    // The live read that follows starts at the fence, so A is inside it.
    assert_eq!(reader.tail_query()["todos"]["$"]["after"], cursor("old", T0 - 10 * 60_000));

    // The next pass, after A committed, reads from the fence: A and B both.
    assert_eq!(pass(&mut reader, &table, T0 + 300), ["a", "b"]);

    // A minute on, both are older than the settle time: the fence passes them.
    let mut later = table.clone();
    later.push(server_row("c", T0 + 60_000));
    assert_eq!(pass(&mut reader, &later, T0 + 60_000), ["a", "b", "c"]);
    assert_eq!(reader.fence().cursor.as_ref().map(Cursor::entity_id), Some("b"));
    assert_eq!(pass(&mut reader, &later, T0 + 60_001), ["c"]);
}

/// The fence moves only through rows that were settled when their page was
/// read. A later page shows the clock further on, but says nothing about
/// what could still have landed among rows read before it.
#[test]
fn the_fence_stops_at_the_first_row_read_before_it_settled() {
    // Three rows a minute apart, and no probe: each page shows the clock
    // only as far as its own last row.
    let table = vec![server_row("r1", T0), server_row("r2", T0 + 60_000), server_row("r3", T0 + 120_000)];
    let mut reader = CatchUpState::new("todos", 1);
    reader.begin_pass();
    for expected_fence in [None, None, None] {
        let (rows, info) = serve(&table, T0 + 120_000, &reader.next_query());
        reader.apply_page(&rows, &info, None, None).expect("a page");
        assert_eq!(reader.fence().cursor.as_ref().map(Cursor::entity_id), expected_fence);
    }
    // With the clock known up front, the same pages settle as they are read.
    let mut reader = CatchUpState::new("todos", 1);
    assert_eq!(pass(&mut reader, &table, T0 + 120_000), ["r1", "r2", "r3"]);
    assert_eq!(reader.fence().cursor.as_ref().map(Cursor::entity_id), Some("r2"));
    assert_eq!(reader.fence().newest_seen_ms, Some(T0 + 120_000));
}

#[test]
fn a_shorter_settle_time_moves_the_fence_closer() {
    let table = vec![server_row("r1", T0), server_row("r2", T0 + 10_000), server_row("r3", T0 + 20_000)];
    let mut default = CatchUpState::new("todos", 10);
    pass(&mut default, &table, T0 + 20_000);
    assert_eq!(default.fence().cursor, None, "nothing is 30 s behind the newest row");

    let mut short = CatchUpState::new("todos", 10).with_settle_ms(10_000);
    pass(&mut short, &table, T0 + 20_000);
    assert_eq!(short.fence().cursor.as_ref().map(Cursor::entity_id), Some("r2"));
}

#[test]
fn a_page_with_more_rows_and_no_cursor_is_an_error() {
    let mut reader = CatchUpState::new("todos", 2);
    let hidden = PageInfo {
        has_next_page: true,
        ..PageInfo::default()
    };
    assert_eq!(
        reader.apply_page(&[], &hidden, None, None),
        Err(CatchUpError::NextPageWithoutCursor {
            etype: "todos".to_string()
        })
    );
}

// ---------------------------------------------------------------------------
// Catch-up through a client, with the fence saved beside the rows
// ---------------------------------------------------------------------------

/// Answer every `add-query` the fake server receives as a paging server
/// would, from `table`: the newest row for a `desc` probe, a page for an
/// `asc` read.
fn answer_as_a_paging_server(mock: &Mock, table: Arc<Mutex<Vec<ServerRow>>>) -> tokio::task::JoinHandle<()> {
    let mock = mock.clone();
    tokio::spawn(async move {
        let mut answered = 0;
        loop {
            let frames = mock.frames_with_op("add-query");
            for (_, frame) in frames.iter().skip(answered) {
                let q = &frame["q"];
                let dollar = &q["todos"]["$"];
                let rows = table.lock().unwrap().clone();
                let (page, info) = if dollar["order"] == json!({"serverCreatedAt": "desc"}) {
                    let newest: Vec<PageRow> = rows
                        .iter()
                        .max_by_key(|row| (row.server_created_at, row.id))
                        .map(|row| PageRow {
                            id: row.id.to_string(),
                            created_at_ms: row.server_created_at,
                        })
                        .into_iter()
                        .collect();
                    let cursor = newest.first().map(|row| Cursor::of_row(ID, row.id.clone(), row.created_at_ms));
                    let info = PageInfo {
                        start_cursor: cursor.clone(),
                        end_cursor: cursor,
                        has_next_page: rows.len() > 1,
                        has_previous_page: false,
                    };
                    (newest, info)
                } else {
                    serve(&rows, i64::MAX, q)
                };
                let triples: Vec<(&str, i64)> = page.iter().map(|row| (row.id.as_str(), row.created_at_ms)).collect();
                let mut answer = add_query_ok(q, &triples, Some(json!({"todos": {
                    "start-cursor": info.start_cursor.as_ref().map(Cursor::to_json),
                    "end-cursor": info.end_cursor.as_ref().map(Cursor::to_json),
                    "has-next-page?": info.has_next_page,
                    "has-previous-page?": info.has_previous_page,
                }})));
                answer["client-event-id"] = frame["client-event-id"].clone();
                mock.send(Ctl::SendRaw(answer));
            }
            answered = frames.len();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catch_up_read_pages_through_a_client_and_saves_its_fence_with_each_page() {
    let path = temp_store("catch-up");
    let mock = Mock::start(silent()).await;
    let ids = ["r0", "r1", "r2", "r3", "r4", "r5", "r6"];
    // A second apart, the newest a minute after the oldest five.
    let rows: Vec<ServerRow> = ids
        .iter()
        .zip(0..)
        .map(|(id, n)| server_row(id, if n < 5 { T0 + n * 1000 } else { T0 + 60_000 + n * 1000 }))
        .collect();
    let table = Arc::new(Mutex::new(rows));
    let server = answer_as_a_paging_server(&mock, table.clone());

    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::open(cfg, ClientOptions::default(), durable.clone())
        .await
        .expect("open the client");
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");

    // Each page: its rows go where the caller keeps them, and the fence is
    // saved in the same transaction of the client's store.
    let kept: Arc<Mutex<Vec<String>>> = Arc::default();
    let mut state = CatchUpState::new("todos", 3);
    let summary = {
        let (kept, durable) = (kept.clone(), durable.clone());
        catch_up(&reactor, &mut state, Duration::from_secs(5), move |page| {
            let (kept, durable) = (kept.clone(), durable.clone());
            async move {
                assert_eq!(page_rows(&page.data, "todos"), page.rows);
                assert!(page.data.from_server());
                let fence = page.fence.clone();
                durable
                    .run(move |tx| fence.save(tx, "todos"))
                    .await
                    .map_err(|e| e.to_string())?;
                kept.lock().unwrap().extend(page.rows.into_iter().map(|row| row.id));
                Ok(())
            }
        })
        .await
        .expect("the pass")
    };
    assert_eq!((summary.pages, summary.rows), (3, 7));
    assert_eq!(*kept.lock().unwrap(), ids);

    // The fence trails: the five old rows are settled, the two new are not.
    let saved = durable
        .run(|tx| SettledFence::load(tx, "todos"))
        .await
        .expect("read the fence")
        .expect("a saved fence");
    assert_eq!(&saved, state.fence());
    assert_eq!(saved.cursor.as_ref().map(Cursor::entity_id), Some("r4"));
    assert_eq!(saved.newest_seen_ms, Some(T0 + 66_000));
    assert_eq!(saved.processed_tx_id, Some(40));
    assert_eq!(saved.processed_isn.as_deref(), Some("0/16/B3740040"));

    // A row arrives. The next pass, from the saved fence, reads the two
    // unsettled rows again and the new one; never the five settled ones.
    table.lock().unwrap().push(server_row("r7", T0 + 70_000));
    kept.lock().unwrap().clear();
    let mut resumed = CatchUpState::resume("todos", 3, saved);
    let summary = {
        let kept = kept.clone();
        catch_up(&reactor, &mut resumed, Duration::from_secs(5), move |page| {
            let kept = kept.clone();
            async move {
                kept.lock().unwrap().extend(page.rows.into_iter().map(|row| row.id));
                Ok(())
            }
        })
        .await
        .expect("the second pass")
    };
    assert_eq!(summary.rows, 3);
    assert_eq!(*kept.lock().unwrap(), ["r5", "r6", "r7"]);

    // Every page was asked for by the server's clock and a cursor: no offset.
    for (_, frame) in mock.frames_with_op("add-query") {
        let dollar = &frame["q"]["todos"]["$"];
        assert!(dollar["order"].get("serverCreatedAt").is_some(), "{dollar}");
        assert!(dollar.get("offset").is_none(), "{dollar}");
    }
    server.abort();
    reactor.stop().await;
}
