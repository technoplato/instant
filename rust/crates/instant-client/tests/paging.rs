//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  PAGING THROUGH THE CLIENT: THE INFINITE QUERY                              │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  `InfiniteQueryStream` is one live query whose window grows a page at a     │
//! │  time. Whether there is a next page is the server's word (its page info),   │
//! │  never a guess. Against the fake server only.                               │
//! │                                                                             │
//! │  WHY: `can_load_next_page` always answered true and `load_next_page` only   │
//! │  added one to a counter; the server's page info was not kept. The cursor    │
//! │  half of that gap is covered in `paging_cursors.rs`.                        │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/paging.rs                                    │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::json;
use std::time::Duration;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn there_is_no_next_page_when_every_row_fits_in_the_first() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("notes", "n1", json!({"title": "only"}));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");

    let mut pages = client
        .subscribe_infinite_query(&json!({"notes": {}}), 10)
        .await;
    let first = tokio::time::timeout(Duration::from_secs(5), pages.next_page())
        .await
        .expect("first page in time")
        .expect("stream open")
        .expect("no query error");
    assert_eq!(row_ids(&first, "notes"), vec!["n1"]);

    assert!(
        !pages.can_load_next_page(),
        "one row and a page of ten: there is no next page"
    );
    assert!(!pages.load_next_page().await, "and loading one changes nothing");
    assert_eq!(pages.effective_limit(), 10);
    // The page size went to the server as the query's window.
    let asked = mock.frames_with_op("add-query");
    assert_eq!(asked[0].1["q"], json!({"notes": {"$": {"first": 10}}}));
    client.close().await;
}

/// The server says there are more rows: loading the next page asks for the
/// same query with a window one page larger, and the stream follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loading_the_next_page_grows_the_window_while_the_server_says_there_is_more() {
    let mock = Mock::start(Opts {
        drop_add_query_ok: true,
        ..Opts::default()
    })
    .await;
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await.expect("connect");
    let id = attr_id("notes", "id");
    let answer = |first: i64, ids: &[&str], more: bool| {
        let triples: Vec<serde_json::Value> = ids
            .iter()
            .zip(1..)
            .map(|(note, at)| json!([note, id, note, at]))
            .collect();
        let end = ids.len() as i64;
        json!({
            "op": "add-query-ok",
            "q": {"notes": {"$": {"first": first}}},
            "processed-tx-id": 1,
            "result": [{"data": {
                "datalog-result": {"join-rows": [triples]},
                "page-info": {"notes": {
                    "start-cursor": [ids[0], id, ids[0], 1],
                    "end-cursor": [ids[ids.len() - 1], id, ids[ids.len() - 1], end],
                    "has-next-page?": more,
                    "has-previous-page?": false,
                }},
            }, "child-nodes": []}],
        })
    };

    let mut pages = client.subscribe_infinite_query(&json!({"notes": {}}), 2).await;
    mock.send(Ctl::SendRaw(answer(2, &["n1", "n2"], true)));
    let first = tokio::time::timeout(Duration::from_secs(5), pages.next_page())
        .await
        .expect("first page in time")
        .expect("stream open")
        .expect("no query error");
    assert_eq!(row_ids(&first, "notes"), vec!["n1", "n2"]);
    assert!(pages.can_load_next_page(), "the server said there is a next page");
    assert_eq!(pages.page_info().and_then(|page| page.end_cursor).map(|c| c.entity_id().to_string()).as_deref(), Some("n2"));

    assert!(pages.load_next_page().await);
    assert_eq!(pages.effective_limit(), 4);
    mock.send(Ctl::SendRaw(answer(4, &["n1", "n2", "n3"], false)));
    let second = tokio::time::timeout(Duration::from_secs(5), pages.next_page())
        .await
        .expect("second page in time")
        .expect("stream open")
        .expect("no query error");
    assert_eq!(row_ids(&second, "notes"), vec!["n1", "n2", "n3"]);
    assert!(!pages.can_load_next_page(), "three rows in a window of four: that is all of them");

    // One query at a time: the smaller window was let go.
    let removed = wait_until(2000, || mock.frames_with_op("remove-query").len() == 1).await;
    assert!(removed.is_some());
    assert_eq!(mock.frames_with_op("remove-query")[0].1["q"], json!({"notes": {"$": {"first": 2}}}));
    client.close().await;
}
