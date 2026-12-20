//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  LIVE END TO END, AGAINST OUR OWN SERVER (ignored)                          │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The client against a real Instant server built from this repository:       │
//! │  refresh deltas into memory and SQLite, pages and cursors, a refused write  │
//! │  and recovery from offline, and file storage.                               │
//! │                                                                             │
//! │  `#[ignore]`d and gated by `support::live`: never runs on plain             │
//! │  `cargo test` and never contacts Instant Cloud.                             │
//! │                                                                             │
//! │    INSTANT_TEST_API_URI=http://127.0.0.1:<port> \                           │
//! │    INSTANT_TEST_OWNER_TOKEN_FILE=/path/to/instant-owner-token.json \        │
//! │      cargo test -p instant-client --test live_fork_e2e -- --ignored \       │
//! │        --nocapture --test-threads 1                                         │
//! │                                                                             │
//! │  With no owner token, or with INSTANT_TEST_EPHEMERAL=1, apps are made with  │
//! │  `POST /dash/apps/ephemeral` (a server that allows it).                     │
//! │  INSTANT_TEST_NO_STORAGE=1 skips the storage test, for a server with no     │
//! │  object store behind it.                                                    │
//! │                                                                             │
//! │  Every test makes its own new app, with its schema and rules sent in the    │
//! │  call that creates it, writes at most 100 rows, and deletes the app when    │
//! │  it ends, also when its checks fail. It deletes that one id and no other.   │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/live_fork_e2e.rs                             │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use instant_admin::AdminClient;
use instant_client::auth::Auth;
use instant_client::durable::{Durable, DurableOptions, PageLimit, RefusalKind};
use instant_client::paging::{catch_up, CatchUpState, Cursor};
use instant_client::storage::{Storage, UploadOpts};
use instant_client::{ClientOptions, ConnectionConfig, QueryState, Reactor};
use instant_core::instaml::{self, TransformCtx};
use instant_core::instatx::tx;
use instant_core::typed::{InstantEntity, OrderDir};
use instant_core::value::Value as CoreValue;
use serde_json::{json, Value};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::live::{self, LiveApp, LiveTarget};
use tokio::sync::watch;

const WAIT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// The app each test makes
// ---------------------------------------------------------------------------

fn attr(value_type: &str, indexed: bool) -> Value {
    json!({"valueType": value_type, "required": true, "config": {"indexed": indexed, "unique": false}})
}

/// Two collections of lines. `sessionId` and `seq` are indexed and typed,
/// so a query may order by `seq`.
fn schema() -> Value {
    let line = json!({"attrs": {
        "sessionId": attr("string", true),
        "seq": attr("number", true),
        "text": attr("string", false),
    }});
    json!({"entities": {"transcriptLines": line, "protectedLines": line}, "links": {}})
}

/// Anyone may read and write `transcriptLines`; nobody may write
/// `protectedLines`; files are open, which storage needs (with no `$files`
/// rule the server refuses every upload).
fn rules() -> Value {
    json!({
        "transcriptLines": {"allow": {"view": "true", "create": "true", "update": "true", "delete": "true"}},
        "protectedLines": {"allow": {"view": "true", "create": "false", "update": "false", "delete": "false"}},
        "$files": {"allow": {"view": "true", "create": "true", "delete": "true"}},
    })
}

/// Make a new app, run `body` against it, and delete the app whatever `body`
/// did. A failure of `body` is reported after the app is gone.
async fn with_app<F, Fut>(name: &str, body: F)
where
    F: FnOnce(LiveTarget, LiveApp) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let target = live::require();
    let app = live::make_app_with(
        &target,
        &format!("rust-instantdb test: {name}"),
        Some(&schema()),
        Some(&rules()),
    )
    .await;
    let outcome = tokio::spawn(body(target.clone(), app.clone())).await;
    let deleted = live::delete_app(&target, &app).await;
    println!("CLEANUP {name} app={} delete_http={deleted:?} ephemeral={}", app.id, app.ephemeral);
    if !app.ephemeral {
        assert_eq!(deleted, Some(200), "the temporary app {} was not deleted", app.id);
    }
    outcome.unwrap_or_else(|e| panic!("{name} failed: {e}"));
}

fn admin(target: &LiveTarget, app: &LiveApp) -> AdminClient {
    AdminClient::with_api_uri(&app.id, &app.admin_token, &target.api_uri)
}

/// A new guest user's token: a session the app's rules apply to.
async fn guest(target: &LiveTarget, app: &LiveApp) -> String {
    Auth::with_api_uri(&app.id, &target.api_uri)
        .sign_in_as_guest()
        .await
        .expect("sign in as a guest")
        .refresh_token
}

fn options() -> ClientOptions {
    ClientOptions::default().with_backoff(Duration::from_millis(50), Duration::from_millis(400))
}

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-live-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

/// A client with a store on disk, signed in as `token`. Started and ready
/// when `online`; opened and left with no socket when not.
async fn open(target: &LiveTarget, app: &LiveApp, token: &str, path: &PathBuf, online: bool) -> (Arc<Reactor>, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let config = ConnectionConfig::user(&app.id, token).with_ws_uri(&target.ws_uri);
    let reactor = Reactor::open(config, options(), durable.clone())
        .await
        .expect("open the client");
    if online {
        reactor.start().await.expect("start");
        reactor.wait_for_attrs(WAIT).await.expect("a session");
    }
    (Arc::new(reactor), durable)
}

/// A client with no store, signed in as `token`.
async fn connect(target: &LiveTarget, app: &LiveApp, token: &str) -> Arc<Reactor> {
    let config = ConnectionConfig::user(&app.id, token).with_ws_uri(&target.ws_uri);
    let reactor = Reactor::with_options(config, options());
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(WAIT).await.expect("a session");
    Arc::new(reactor)
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn line(session: &str, seq: i64, text: &str) -> Value {
    json!({"sessionId": session, "seq": seq, "text": text})
}

/// Write lines `seqs` as the admin, one transaction each, a few milliseconds
/// apart, so each has its own creation time and the server's order is theirs.
async fn seed(admin: &AdminClient, etype: &str, session: &str, seqs: std::ops::RangeInclusive<i64>) -> Vec<String> {
    let mut ids = Vec::new();
    for seq in seqs {
        let id = new_id();
        admin
            .transact(&json!([["update", etype, id, line(session, seq, &format!("line {seq}"))]]))
            .await
            .unwrap_or_else(|e| panic!("seed {etype} {seq}: {e}"));
        ids.push(id);
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    ids
}

fn by_session(etype: &str, session: &str) -> Value {
    json!({etype: {"$": {"where": {"sessionId": session}}}})
}

/// The rows a subscriber holds, as `(seq, text)`, in the result's order.
fn lines_of(state: &QueryState, etype: &str) -> Vec<(i64, String)> {
    state
        .data()
        .and_then(|d| d.get(etype))
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    (
                        row["seq"].as_i64().unwrap_or(-1),
                        row["text"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn seqs_of(state: &QueryState, etype: &str) -> Vec<i64> {
    lines_of(state, etype).into_iter().map(|(seq, _)| seq).collect()
}

/// Wait for a result the server sent that `holds`. A refused query fails at
/// once, with the server's words.
async fn wait_for(
    results: &mut watch::Receiver<QueryState>,
    what: &str,
    mut holds: impl FnMut(&QueryState) -> bool,
) -> QueryState {
    let waited = tokio::time::timeout(
        WAIT,
        results.wait_for(|state| match state {
            QueryState::Error(message) => panic!("{what}: the server refused the query: {message}"),
            QueryState::Data(data) => data.from_server() && holds(state),
            QueryState::Loading => false,
        }),
    )
    .await
    .map(|state| state.map(|state| state.clone()));
    match waited {
        Ok(Ok(state)) => state,
        Ok(Err(_)) => panic!("{what}: the client stopped"),
        Err(_) => panic!("{what}: not within {WAIT:?}; the subscriber holds {:?}", &*results.borrow()),
    }
}

/// The answer to `query`, asked once.
async fn ask(reactor: &Reactor, query: Value, what: &str) -> QueryState {
    let mut results = reactor.subscribe(query.clone()).await;
    let state = wait_for(&mut results, what, |_| true).await;
    reactor.unsubscribe(&query).await;
    state
}

async fn count_on_server(admin: &AdminClient, etype: &str, session: &str) -> usize {
    let answer = admin
        .query(&by_session(etype, session))
        .await
        .unwrap_or_else(|e| panic!("admin query of {etype}: {e}"));
    answer[etype].as_array().map_or(0, Vec::len)
}

// ---------------------------------------------------------------------------
// 1. Refresh deltas, into memory and into SQLite
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_refresh_delta_patches_in_memory_and_sqlite() {
    with_app("refresh delta", |target, app| async move {
        const ROWS: i64 = 40;
        let session = new_id();
        let admin = admin(&target, &app);
        let ids = seed(&admin, "transcriptLines", &session, 1..=ROWS).await;
        let query = by_session("transcriptLines", &session);
        let path = temp_store("delta");

        // The reader: a store on disk, and a session that asked for deltas
        // (the client's default).
        let token = guest(&target, &app).await;
        let (reader, durable) = open(&target, &app, &token, &path, true).await;
        let mut results = reader.subscribe(query.clone()).await;
        let first = wait_for(&mut results, "the first answer", |s| seqs_of(s, "transcriptLines").len() == ROWS as usize).await;
        durable.flush().await.expect("flush");

        // The first answer is numbered: without a version there is no base
        // for a delta to name.
        let held = reader.liveness().await;
        let version = held.queries[0].version;
        assert!(version.is_some(), "add-query-ok carried no version: this server sends no refresh deltas");
        assert_eq!(held.counters.deltas_applied, 0);
        println!(
            "LIVE delta: first answer {ROWS} rows, version {version:?}, processed-tx-id {:?}, processed-isn {:?}",
            first.processed_tx_id(),
            first.processed_isn()
        );
        assert!(first.processed_tx_id().is_some());
        assert!(first.processed_isn().is_some(), "add-query-ok carried no processed-isn");

        // A second client changes one line and adds one.
        let before = durable.metrics();
        let writer = connect(&target, &app, &guest(&target, &app).await).await;
        writer
            .transact_chunks(&[tx("transcriptLines", ids[6].as_str()).update(CoreValue::from(json!({"text": "edited by the writer"})))])
            .await
            .expect("the edit is accepted");
        wait_for(&mut results, "the edited line", |s| {
            lines_of(s, "transcriptLines").contains(&(7, "edited by the writer".to_string()))
        })
        .await;
        writer
            .transact_chunks(&[tx("transcriptLines", new_id().as_str())
                .update(CoreValue::from(line(&session, ROWS + 1, "added by the writer")))])
            .await
            .expect("the new line is accepted");
        let after = wait_for(&mut results, "the added line", |s| seqs_of(s, "transcriptLines").len() == ROWS as usize + 1).await;

        // Both arrived as deltas and were applied: nothing was asked again.
        let held = reader.liveness().await;
        assert!(held.counters.deltas_applied >= 2, "deltas applied: {}", held.counters.deltas_applied);
        assert_eq!(held.counters.computations_without_result, 0, "a delta was refused and the query asked again");
        assert!(held.queries[0].version > version, "the version moved: {:?} then {:?}", version, held.queries[0].version);
        assert!(lines_of(&after, "transcriptLines").contains(&(7, "edited by the writer".to_string())));

        // And the disk was written where the result changed: the two lines,
        // not the forty.
        durable.flush().await.expect("flush");
        let wrote = durable.metrics().since(&before);
        println!(
            "LIVE delta: {} deltas applied; SQLite wrote {} entities in {} commits ({} bytes) for 2 changed lines of {}",
            held.counters.deltas_applied,
            wrote.entity_upserts,
            wrote.commits,
            wrote.blob_bytes_written,
            ROWS + 1
        );
        assert!(
            (1..=4).contains(&wrote.entity_upserts),
            "two lines changed and {} entities were written",
            wrote.entity_upserts
        );
        assert_eq!(wrote.entity_deletes, 0);

        writer.stop().await;
        reader.stop().await;
        drop((reader, durable));

        // The next launch, with no socket: the rows the deltas left on disk.
        let (offline, _durable) = open(&target, &app, &token, &path, false).await;
        let mut stored = offline.subscribe(query).await;
        let from_disk = tokio::time::timeout(WAIT, stored.wait_for(|s| matches!(s, QueryState::Data(_))))
            .await
            .expect("rows from disk in time")
            .expect("the client is open")
            .clone();
        assert!(from_disk.query_data().is_some_and(|data| !data.from_server()));
        let lines = lines_of(&from_disk, "transcriptLines");
        assert_eq!(lines.len(), ROWS as usize + 1);
        assert!(lines.contains(&(7, "edited by the writer".to_string())));
        assert!(lines.contains(&(ROWS + 1, "added by the writer".to_string())));
        offline.stop().await;
    })
    .await;
}

// ---------------------------------------------------------------------------
// 2. Pages, cursors, offset, a typed order
// ---------------------------------------------------------------------------

mod schema_types {
    #![allow(non_snake_case)]
    use instant_schema::InstantEntity;

    /// A line, with its fields spelled as they are stored.
    #[derive(InstantEntity, Clone, Debug, PartialEq)]
    #[instant(name = "transcriptLines")]
    pub struct Line {
        #[instant(indexed)]
        pub sessionId: String,
        #[instant(indexed)]
        pub seq: i64,
        pub text: String,
    }
}
use schema_types::Line;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_paging_cursors_and_offset() {
    with_app("paging", |target, app| async move {
        let session = new_id();
        let admin = admin(&target, &app);
        let ids = seed(&admin, "transcriptLines", &session, 1..=6).await;
        let reactor = connect(&target, &app, &guest(&target, &app).await).await;
        let paged = |dollar: Value| {
            let mut dollar = dollar;
            dollar["where"] = json!({"sessionId": session});
            json!({"transcriptLines": {"$": dollar}})
        };

        // The first page, by the server's clock.
        let first = ask(&reactor, paged(json!({"order": {"serverCreatedAt": "asc"}, "first": 2})), "the first page").await;
        assert_eq!(seqs_of(&first, "transcriptLines"), [1, 2]);
        let page = first.page_info("transcriptLines").expect("the first page's page info");
        assert!(page.has_next_page && !page.has_previous_page, "{page:?}");
        let end = page.end_cursor.expect("an end cursor");
        assert_eq!(end.entity_id(), ids[1], "the end cursor is the second row's");

        // The next page, from the cursor as the server gave it.
        let second = ask(
            &reactor,
            paged(json!({"order": {"serverCreatedAt": "asc"}, "first": 2, "after": end.to_json()})),
            "the second page",
        )
        .await;
        assert_eq!(seqs_of(&second, "transcriptLines"), [3, 4]);
        let page = second.page_info("transcriptLines").expect("the second page's page info");
        assert!(page.has_next_page && page.has_previous_page, "{page:?}");

        // A cursor built from a row the client holds is the same cursor, and
        // the server takes it.
        let rows = second.query_data().and_then(|data| data.snapshot()).and_then(|s| s.rows("transcriptLines")).expect("rows");
        let built = Cursor::of_row(end.attr_id(), rows.id(1).expect("an id"), rows.created_at(1).expect("a creation time"));
        assert_eq!(Some(&built), page.end_cursor.as_ref());
        let third = ask(
            &reactor,
            paged(json!({"order": {"serverCreatedAt": "asc"}, "first": 2, "after": built.to_json()})),
            "the third page",
        )
        .await;
        assert_eq!(seqs_of(&third, "transcriptLines"), [5, 6]);
        assert!(!third.page_info("transcriptLines").expect("page info").has_next_page);

        // The same rows by offset: the server skips two, the client none.
        let by_offset = ask(
            &reactor,
            paged(json!({"order": {"serverCreatedAt": "asc"}, "offset": 2, "limit": 2})),
            "a page by offset",
        )
        .await;
        assert_eq!(seqs_of(&by_offset, "transcriptLines"), [3, 4]);

        // The tail, and a page before a cursor.
        let tail = ask(&reactor, paged(json!({"order": {"serverCreatedAt": "asc"}, "last": 2})), "the tail").await;
        assert_eq!(seqs_of(&tail, "transcriptLines"), [5, 6]);
        let start = tail.page_info("transcriptLines").and_then(|p| p.start_cursor).expect("a start cursor");
        let before = ask(
            &reactor,
            paged(json!({"order": {"serverCreatedAt": "asc"}, "last": 2, "before": start.to_json()})),
            "the page before the tail",
        )
        .await;
        assert_eq!(seqs_of(&before, "transcriptLines"), [3, 4]);

        // A typed query: one order key, which the server accepts, by an
        // indexed field, with a page size.
        let typed = Line::query()
            .filter(Line::FIELDS.sessionId.eq(session.as_str()))
            .order(Line::FIELDS.seq, OrderDir::Desc)
            .first(3)
            .build();
        let typed = ask(&reactor, Value::from(typed), "a typed query ordered by seq").await;
        assert_eq!(seqs_of(&typed, "transcriptLines"), [6, 5, 4]);

        // A catch-up read: every row in pages of four, by the server's clock.
        let delivered: Arc<Mutex<Vec<String>>> = Arc::default();
        let collect = |delivered: &Arc<Mutex<Vec<String>>>| {
            let delivered = delivered.clone();
            move |page: instant_client::paging::Page| {
                let delivered = delivered.clone();
                async move {
                    delivered.lock().unwrap().extend(page.rows.into_iter().map(|row| row.id));
                    Ok::<(), String>(())
                }
            }
        };
        let filter = json!({"sessionId": session});
        // With the default settle time nothing is 30 s old yet: every row is
        // delivered and the fence stays behind all of them.
        let mut cautious = CatchUpState::new("transcriptLines", 4).with_where(filter.clone());
        let summary = catch_up(&reactor, &mut cautious, WAIT, collect(&delivered)).await.expect("a pass");
        assert_eq!((summary.pages, summary.rows), (2, 6));
        assert_eq!(*delivered.lock().unwrap(), ids);
        assert_eq!(cautious.fence().cursor, None, "no row is settled yet");
        assert!(cautious.fence().newest_seen_ms.is_some() && cautious.fence().processed_tx_id.is_some());

        // With no settle time the fence follows to the last row, as a cursor
        // the client built; the next pass starts there and finds nothing,
        // then a new row and only that row.
        let mut eager = CatchUpState::new("transcriptLines", 4).with_where(filter).with_settle_ms(0);
        delivered.lock().unwrap().clear();
        catch_up(&reactor, &mut eager, WAIT, collect(&delivered)).await.expect("a pass");
        assert_eq!(eager.fence().cursor.as_ref().map(Cursor::entity_id), Some(ids[5].as_str()));
        delivered.lock().unwrap().clear();
        let nothing = catch_up(&reactor, &mut eager, WAIT, collect(&delivered)).await.expect("a pass from the fence");
        assert_eq!(nothing.rows, 0, "the server took the cursor and has nothing after it");
        let seventh = seed(&admin, "transcriptLines", &session, 7..=7).await;
        let more = catch_up(&reactor, &mut eager, WAIT, collect(&delivered)).await.expect("a pass after a write");
        assert_eq!(more.rows, 1);
        assert_eq!(*delivered.lock().unwrap(), seventh);
        println!(
            "LIVE paging: first/after, offset, last/before, a typed order and a catch-up read all agree; fence {:?}",
            eager.fence().cursor.as_ref().map(Cursor::to_text)
        );
        reactor.stop().await;
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3. A refused write, and recovery from offline
// ---------------------------------------------------------------------------

/// How many writes the store's outbox holds that the server has not answered.
async fn unanswered(durable: &Durable) -> usize {
    durable
        .run(|tx| Ok(tx.load_outbox()?.iter().filter(|row| row.confirmed_at_ms.is_none()).count()))
        .await
        .expect("read the outbox")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_permission_refusal_and_offline_recovery() {
    with_app("refusal and recovery", |target, app| async move {
        let session = new_id();
        let admin = admin(&target, &app);
        let token = guest(&target, &app).await;
        let path = temp_store("refusal");

        // Online: a write the rules refuse, and one they allow.
        {
            let (reactor, durable) = open(&target, &app, &token, &path, true).await;
            let refused = reactor
                .transact_chunks(&[tx("protectedLines", new_id().as_str())
                    .update(CoreValue::from(line(&session, 1, "not allowed")))])
                .await;
            let why = refused.expect_err("the rules refuse a write to protectedLines");
            println!("LIVE refusal: the server said: {why}");

            let counts = reactor.refused_counts().await.expect("refused counts");
            assert_eq!(counts.total, 1, "the refusal is kept");
            let page = reactor.refused_page(None, PageLimit::new(10).unwrap()).await.expect("a page of refusals");
            assert_eq!(page.len(), 1);
            assert_eq!(page[0].kind, RefusalKind::PermissionDenied, "{:?}", page[0]);

            let accepted = reactor
                .transact_chunks(&[tx("transcriptLines", new_id().as_str())
                    .update(CoreValue::from(line(&session, 1, "written online")))])
                .await
                .expect("the rules allow a write to transcriptLines");
            assert!(accepted.is_some(), "the server named the transaction");
            assert!(reactor.last_transact_isn().is_some(), "transact-ok carried no isn");
            durable.flush().await.expect("flush");
            reactor.stop().await;
        }
        assert_eq!(count_on_server(&admin, "protectedLines", &session).await, 0);
        assert_eq!(count_on_server(&admin, "transcriptLines", &session).await, 1);

        // The next launch, with no socket. The refusal is still there, out of
        // the line: nothing waits to be sent again.
        {
            let (reactor, durable) = open(&target, &app, &token, &path, false).await;
            assert_eq!(reactor.refused_counts().await.expect("refused counts").total, 1);
            assert_eq!(unanswered(&durable).await, 0, "the refused write is not in the outbox");

            // A write made offline, from the catalog the store kept.
            let attrs = reactor.attrs_store().await.expect("the catalog, from disk");
            let context = TransformCtx {
                attrs_store: &attrs,
                schema: None,
                stores: None,
            };
            let chunk = tx("transcriptLines", new_id().as_str()).update(CoreValue::from(line(&session, 2, "written offline")));
            let steps = serde_json::to_value(instaml::transform(&context, &[chunk])).expect("steps as JSON");
            let _held = reactor.enqueue_write(steps).await.expect("the write is on disk");
            durable.flush().await.expect("flush");
            assert_eq!(unanswered(&durable).await, 1);
            reactor.stop().await;
        }
        assert_eq!(count_on_server(&admin, "transcriptLines", &session).await, 1, "nothing was sent while offline");

        // The launch after that, online: the offline write is sent, once, and
        // the refused one is not.
        {
            let (reactor, durable) = open(&target, &app, &token, &path, true).await;
            let deadline = tokio::time::Instant::now() + WAIT;
            while unanswered(&durable).await > 0 {
                assert!(tokio::time::Instant::now() < deadline, "the offline write was not answered within {WAIT:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(reactor.refused_counts().await.expect("refused counts").total, 1, "still one refusal, and no new one");
            reactor.stop().await;
        }
        assert_eq!(count_on_server(&admin, "transcriptLines", &session).await, 2, "both allowed writes arrived, once each");
        assert_eq!(count_on_server(&admin, "protectedLines", &session).await, 0, "the refused write never arrived");
        println!("LIVE refusal: 1 refusal kept across 3 launches and never sent again; the offline write arrived once");
    })
    .await;
}

// ---------------------------------------------------------------------------
// 4. Storage
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_storage_upload_download_delete() {
    if std::env::var("INSTANT_TEST_NO_STORAGE").ok().as_deref() == Some("1") {
        // Named before any connection: this test makes no app when skipped.
        let _ = live::require();
        println!("LIVE storage: skipped (INSTANT_TEST_NO_STORAGE=1: this server has no object store behind it)");
        return;
    }
    with_app("storage", |target, app| async move {
        let token = guest(&target, &app).await;
        let config = ConnectionConfig::user(&app.id, &token).with_ws_uri(&target.ws_uri);
        let storage = Storage::for_connection(&config);

        // Bytes that are not text, so nothing along the way may re-encode them.
        let bytes: Vec<u8> = (0..4096u32).map(|n| (n.wrapping_mul(31) % 251) as u8).collect();
        let path = format!("live-e2e/{}.bin", new_id());
        let uploaded = storage
            .upload_file(
                &path,
                bytes.clone(),
                Some(UploadOpts {
                    content_type: Some("application/octet-stream".to_string()),
                    content_disposition: None,
                }),
            )
            .await
            .expect("PUT /storage/upload");
        assert!(!uploaded.id.is_empty());

        let url = storage.download_url(&path).await.expect("a signed download link");
        let dest = temp_store("storage").with_file_name("downloaded.bin");
        let written = storage.download_to_file(&url, &dest).await.expect("the download");
        assert_eq!(written, bytes.len() as u64);
        assert_eq!(std::fs::read(&dest).expect("the downloaded file"), bytes, "the bytes came back as they went");

        let deleted = storage.delete(&path).await.expect("DELETE /storage/files");
        assert_eq!(deleted.as_deref(), Some(uploaded.id.as_str()), "the file that was deleted is the one uploaded");
        assert_eq!(storage.delete(&path).await.expect("a second delete"), None, "and it is gone");
        println!("LIVE storage: {} bytes up, down by a signed link and equal, then deleted (file {})", bytes.len(), uploaded.id);
    })
    .await;
}
