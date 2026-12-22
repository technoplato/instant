//! The whole path, over a real socket: the client against the fake server on
//! 127.0.0.1, through the frame reader, the compact store and the query
//! engine, to a subscriber.
//!
//! What the suites beside this one already hold on that path, and so is not
//! repeated here: a dropped socket and its recovery (`socket_life.rs`), a
//! write and a subscription made while the server is down sent once when it
//! is up (`request_ids.rs`), a refused query and a refused init
//! (`request_ids.rs`, `socket_life.rs`), a result over 16 MiB in one frame
//! (`large_frames.rs`), one store per query (`query_stores.rs`).
//!
//! What is here is what the compact store changed or what no suite reached:
//!
//! - a result the server restates shares every row that did not change with
//!   the result before it, through the real frame path;
//! - a result with broken rows in it shows the good rows;
//! - a storm of refused writes (a thousand rows of two hundred fields each,
//!   as an app's writes refused by permission arrive) ends at the server's
//!   rows, tells every caller, and does not take minutes to do it.

mod support;

use instant_client::{ClientOptions, ConnectionConfig, InstantAsync, QueryData};
use instant_core::instatx::tx;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::*;

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

/// A client whose writes do not wait for the server's answer to the frame
/// before them, for a server that holds every answer and must still be sent
/// every write. (One frame of writes is on the wire at a time, and the next
/// goes when it is answered or has not been for `write_answer_timeout`. An
/// answer that comes after that is still taken.)
async fn connect_sending_past_held_answers(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let options = ClientOptions::default().with_write_answer_timeout(Duration::ZERO);
    InstantAsync::with_options(cfg, options).await.expect("connect to the fake server")
}

/// The next result as shared rows, or `None` if none comes within `ms`.
async fn next_rows(stream: &mut instant_client::async_api::QueryStream, ms: u64) -> Option<QueryData> {
    tokio::time::timeout(Duration::from_millis(ms), stream.next_rows())
        .await
        .ok()
        .flatten()
        .map(|r| r.expect("unexpected query error"))
}

/// Results until one holds `rows` rows, or panic after `ms`.
async fn rows_until(stream: &mut instant_client::async_api::QueryStream, rows: usize, ms: u64) -> QueryData {
    let deadline = Instant::now() + Duration::from_millis(ms);
    let mut seen = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now()).as_millis() as u64;
        match next_rows(stream, left.max(1)).await {
            Some(data) if data.row_count() == rows => return data,
            Some(data) => seen.push(data.row_count()),
            None => panic!(
                "no result of {rows} rows within {ms} ms: {} others came, the last of {:?} rows",
                seen.len(),
                seen.last()
            ),
        }
    }
}

/// How many frames the server has received, without copying them.
fn frames_received(mock: &Mock) -> usize {
    mock.state.lock().unwrap().conns.iter().map(|c| c.frames.len()).sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restated_result_shares_every_unchanged_row_with_the_last() {
    let mock = Mock::start(Opts::default()).await;
    for i in 0..1000 {
        mock.put("todos", &format!("t{i:04}"), json!({"title": format!("title {i}, long enough not to sit inline"), "n": i}));
    }
    let client = connect(&mock).await;
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let first = rows_until(&mut todos, 1000, 10_000).await;

    // One row changes and one row is new; the server restates all 1,001.
    mock.put("todos", "t0007", json!({"title": "changed", "n": 7}));
    mock.put("todos", "t1000", json!({"title": "new", "n": 1000}));
    mock.send(Ctl::Refresh { only: vec![] });
    let second = rows_until(&mut todos, 1001, 10_000).await;

    let (before, after) = (
        first.snapshot().and_then(|s| s.rows("todos")).expect("rows"),
        second.snapshot().and_then(|s| s.rows("todos")).expect("rows"),
    );
    let shared = after
        .rows
        .iter()
        .filter(|row| before.rows.iter().any(|old| Arc::ptr_eq(&old.datoms, &row.datoms)))
        .count();
    assert_eq!(shared, 999, "every row that did not change is the same shared row as before");
    assert_eq!(second.json()["todos"].as_array().map(Vec::len), Some(1001));
    let changed = second.json()["todos"]
        .as_array()
        .and_then(|rows| rows.iter().find(|r| r["id"] == "t0007"))
        .cloned();
    assert_eq!(changed, Some(json!({"id": "t0007", "title": "changed", "n": 7})));

    // Restated with no change: nobody is woken.
    mock.send(Ctl::Refresh { only: vec![] });
    assert!(next_rows(&mut todos, 400).await.is_none(), "a result restated unchanged woke the subscriber");

    let live = client.liveness().await;
    assert_eq!(live.queries.len(), 1);
    assert_eq!(live.queries[0].store_entities, 1001);
    assert_eq!(live.queries[0].refreshes, 3, "the first answer and two refreshes");
    assert!(
        live.queries[0].store_bytes > 1001 * 100 && live.queries[0].store_bytes < 1001 * 600,
        "the store holds {} bytes for 1,001 small rows",
        live.queries[0].store_bytes
    );
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_with_broken_rows_shows_the_good_ones_and_keeps_the_socket() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = connect(&mock).await;
    let query = json!({"todos": {}});
    let mut todos = client.subscribe(&query).await;
    rows_until(&mut todos, 1, 5000).await;

    // A refresh as a server with a fault, or a newer one, might send it: a
    // triple of an attribute the catalog does not know, triples too short
    // and of the wrong kinds, a row that is not a list, a node that is not
    // an object, a field no client reads. And two good rows.
    let ts = 1_700_000_000_001i64;
    mock.send(Ctl::SendRaw(json!({
        "op": "refresh-ok",
        "processed-tx-id": 5,
        "a-field-from-the-future": {"x": [1, 2, 3]},
        "computations": [{
            "instaql-query": query,
            "a-field-from-the-future": true,
            "instaql-result": [
                {"data": {"datalog-result": {"join-rows": [
                    [["t1", attr_id("todos", "id"), "t1", ts], ["t1", attr_id("todos", "title"), "a", ts]],
                    [["t2", attr_id("todos", "id"), "t2", ts], ["t2", attr_id("todos", "title"), "b", ts],
                     ["t2", "an-attribute-nobody-declared", "ignored", ts]],
                    [["t3", attr_id("todos", "id")], ["t3"], [], [7, 8, 9, 10], ["t3", 5, "x", ts]],
                    "not a row",
                    [{"not": "a triple"}, null, 3]
                ]}, "page-info": null},
                 "child-nodes": "not a list"},
                "not a node",
                null
            ]
        }]
    })));
    let after = rows_until(&mut todos, 2, 5000).await;
    assert_eq!(
        after.json(),
        &json!({"todos": [{"id": "t1", "title": "a"}, {"id": "t2", "title": "b"}]})
    );
    let live = client.liveness().await;
    assert_eq!(live.connections, 1, "the socket that took the broken frame is still the socket");
    assert_eq!(live.counters.unparsed_frames, 0);
    assert_eq!(live.counters.unknown_ops, 0);
    client.close().await;
}

/// The shape an app's refused writes take: many rows, each wide, every one
/// refused by the server after the client has shown it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storm_of_refused_writes_ends_at_the_servers_rows_and_tells_every_caller() {
    const WRITES: usize = 1000;
    const KEYS: usize = 200;
    const SERVER_ROWS: usize = 50;

    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    for i in 0..SERVER_ROWS {
        mock.put("todos", &format!("t{i:02}"), json!({"title": format!("server {i}")}));
    }
    let client = Arc::new(connect_sending_past_held_answers(&mock).await);
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    let confirmed = rows_until(&mut todos, SERVER_ROWS, 10_000).await;
    let frames_before = frames_received(&mock);

    // A thousand writes, each one row of two hundred fields. The server
    // holds its answer to every one.
    let started = Instant::now();
    let mut calls = Vec::with_capacity(WRITES);
    for w in 0..WRITES {
        let writer = client.clone();
        calls.push(tokio::spawn(async move {
            let fields: serde_json::Map<String, Value> =
                (0..KEYS).map(|k| (format!("k{k:03}"), json!(format!("write {w} field {k}")))).collect();
            let chunk = tx("todos", format!("storm-{w:04}")).update(instant_core::value::Value::from(Value::Object(fields)));
            writer.transact_chunks(std::slice::from_ref(&chunk)).await
        }));
        if w == 0 {
            // The first write of a new field declares it. Let that one be
            // held before the rest start, as an app's first write of a row
            // is done before its thousandth begins; writes that race to
            // declare the same field are another test's matter.
            let mut held = false;
            for _ in 0..500 {
                held = client.liveness().await.pending_writes == 1;
                if held {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(held, "the first write is held");
        }
    }
    // Every pending row is shown beside the server's.
    let shown = rows_until(&mut todos, SERVER_ROWS + WRITES, 25_000).await;
    let shown_after = started.elapsed();
    assert_eq!(client.liveness().await.pending_writes, WRITES);
    let one = shown
        .json()
        .get("todos")
        .and_then(Value::as_array)
        .and_then(|rows| rows.iter().find(|r| r["id"] == "storm-0500"))
        .cloned()
        .expect("a pending row is in the result");
    assert_eq!(one.as_object().map(|o| o.len()), Some(KEYS + 1), "its two hundred fields and its id");
    assert_eq!(one["k199"], "write 500 field 199");

    // The server has every write in hand, then refuses every one.
    wait_until(25_000, || frames_received(&mock) >= frames_before + WRITES)
        .await
        .expect("every write reaches the server");
    let refusing = Instant::now();
    for idx in 0..WRITES {
        mock.send(Ctl::ReplyTransact { idx, ok: false });
        if idx % 100 == 99 {
            // The fake server's control queue holds 1,024: let it drain.
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let mut refused = 0;
    for call in calls {
        let result = tokio::time::timeout(Duration::from_secs(25), call)
            .await
            .expect("every caller is answered")
            .expect("no caller panicked");
        assert!(result.is_err(), "a refused write came back {result:?}");
        refused += 1;
    }
    assert_eq!(refused, WRITES);

    // The subscriber is back at the server's rows: the very rows it had.
    let settled = rows_until(&mut todos, SERVER_ROWS, 25_000).await;
    let settled_after = refusing.elapsed();
    assert_eq!(settled, confirmed, "what is shown after the storm is what the server sent before it");
    let live = client.liveness().await;
    assert_eq!(live.pending_writes, 0);
    assert_eq!(live.queries[0].store_entities, SERVER_ROWS);
    assert_eq!(live.connections, 1, "one socket, start to end");

    println!(
        "MEASURED storm: {WRITES} writes of {KEYS} fields shown after {:.2?}; all refused and the result back at the server's {SERVER_ROWS} rows after {:.2?}",
        shown_after, settled_after
    );
    // Not a benchmark (this is a debug build on a shared Mac): a ceiling
    // that a client re-applying every pending write on every change, as the
    // client did, cannot meet. A write waits 30 s for its answer before it
    // is given up, so the whole storm must also fit well inside that.
    assert!(
        shown_after < Duration::from_secs(20) && settled_after < Duration::from_secs(20),
        "the storm took {shown_after:?} to show and {settled_after:?} to settle"
    );
    client.close().await;
}

/// The attribute ids a write's steps name for `field` of todos: those it
/// declares (`add-attr`), and those it writes a value of (`add-triple`).
fn attr_ids_for(frame: &Value, field: &str) -> (Vec<String>, Vec<String>) {
    let mut declared = Vec::new();
    let mut declared_ids = Vec::new();
    let steps = frame["tx-steps"].as_array().cloned().unwrap_or_default();
    for step in &steps {
        if step[0] == "add-attr" && step[1]["forward-identity"][1] == "todos" && step[1]["forward-identity"][2] == field {
            declared.push(step[1]["id"].as_str().unwrap_or_default().to_string());
        }
        if step[0] == "add-attr" {
            declared_ids.push(step[1]["id"].as_str().unwrap_or_default().to_string());
        }
    }
    // A value of the field: a triple whose value is the text the test wrote.
    let written = steps
        .iter()
        .filter(|step| step[0] == "add-triple" && step[3].as_str().is_some_and(|v| v.starts_with(&format!("{field}:"))))
        .map(|step| step[2].as_str().unwrap_or_default().to_string())
        .collect();
    (declared, written)
}

/// Two writes race to be the first to set a field no write has set before.
/// The field's attribute is declared once: both writes name the same
/// attribute, only one declares it, and that one reaches the server first.
/// (Each used to read the catalog, build its steps and add what it had
/// declared in three separate holds of the lock, so both could declare the
/// field, under two ids, and the server refused the second.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_first_writes_of_a_new_field_declare_it_once() {
    const ROUNDS: usize = 40;
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    mock.put("todos", "t1", json!({"title": "a"}));
    let client = Arc::new(connect_sending_past_held_answers(&mock).await);
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    rows_until(&mut todos, 1, 5000).await;

    for round in 0..ROUNDS {
        let field = format!("fresh{round:02}");
        let before = mock.frames_with_op("transact").len();
        let start = Arc::new(tokio::sync::Barrier::new(2));
        for writer in 0..2 {
            let (client, start, field) = (client.clone(), start.clone(), field.clone());
            tokio::spawn(async move {
                let chunk = tx("todos", format!("row-{round}-{writer}"))
                    .update(instant_core::value::Value::from(json!({ field.as_str(): format!("{field}:{writer}") })));
                start.wait().await;
                // The server holds its answer; the test reads what was sent.
                let _ = client.transact_chunks(std::slice::from_ref(&chunk)).await;
            });
        }
        wait_until(10_000, || mock.frames_with_op("transact").len() >= before + 2)
            .await
            .expect("both writes reach the server");
        let frames: Vec<Value> = mock.frames_with_op("transact").into_iter().skip(before).map(|(_, f)| f).collect();
        assert_eq!(frames.len(), 2, "round {round}");

        let (first, second) = (attr_ids_for(&frames[0], &field), attr_ids_for(&frames[1], &field));
        let declared: Vec<&String> = first.0.iter().chain(&second.0).collect();
        assert_eq!(declared.len(), 1, "round {round}: the field is declared once, not {declared:?}");
        assert_eq!(first.0.len(), 1, "round {round}: the write that declares the field reaches the server first");
        let attribute = declared[0];
        assert_eq!(first.1, vec![attribute.clone()], "round {round}: the first write names the declared attribute");
        assert_eq!(second.1, vec![attribute.clone()], "round {round}: so does the second, exactly");
    }
    client.close().await;
}
