//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  PAGING THROUGH THE CLIENT                                                  │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Known gaps in paging, recorded as tests that fail today. Each is ignored   │
//! │  with its reason. Against the fake server only.                             │
//! │                                                                             │
//! │  WHY: `InfiniteQueryStream::load_next_page` adds one to a counter and       │
//! │  `can_load_next_page` always answers true; the server's page info is not    │
//! │  kept. The cursor half of the gap is recorded beside the reactor's own      │
//! │  tests (`a_query_with_an_after_cursor_returns_the_rows_the_server_sent`).   │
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
#[ignore = "known gap: can_load_next_page always answers true, and load_next_page only adds one to a counter"]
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
    client.close().await;
}
