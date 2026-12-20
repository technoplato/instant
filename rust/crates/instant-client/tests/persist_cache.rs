//! What the client keeps so it can show data and resume with no network:
//! the attribute catalog, each query's last result, the device's local ids,
//! the signed-in user and the write streams still being sent.
//!
//! A query's result is kept one row per entity, and a change of it is
//! written as the entities that changed. The tests of that here go through
//! the same path the client does: a compact store's diff, the codec, SQLite,
//! and back into a compact store.

use instant_client::persist::{
    EncodedDiff, Error, OpenOptions, PersistMetrics, QueryMeta, Store, StreamWriter,
};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{CompactDiff, CompactStore};
use instant_core::delta::TriplesDelta;
use instant_core::value::Value;
use serde_json::json;
use std::collections::HashMap;

fn meta(query: &str, version: Option<i64>) -> QueryMeta {
    QueryMeta {
        query: query.to_string(),
        version,
        processed_tx_id: Some(7),
        page_info: None,
        aggregate: None,
    }
}

fn catalog() -> AttrsStore {
    let defs = json!([
        {"id": "a-title",  "value-type": "blob", "cardinality": "one",  "forward-identity": ["f1", "todos", "title"]},
        {"id": "a-status", "value-type": "blob", "cardinality": "one",  "forward-identity": ["f2", "todos", "status"]},
        {"id": "a-tags",   "value-type": "blob", "cardinality": "many", "forward-identity": ["f3", "todos", "tags"]},
        {"id": "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", "value-type": "blob", "cardinality": "one",
                                                                        "forward-identity": ["f4", "todos", "words"]}
    ]);
    let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).unwrap();
    AttrsStore::new(
        attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(),
        None,
    )
}

fn triples(json: serde_json::Value) -> Vec<Vec<Value>> {
    json.as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_array().unwrap().iter().map(Value::from_json).collect())
        .collect()
}

fn sorted(mut triples: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    triples.sort();
    triples
}

/// A query's confirmed base holding `result`.
fn base(result: serde_json::Value) -> CompactStore {
    CompactStore::from_triples(&catalog(), &triples(result), None, None)
}

/// Store `base` whole as the result of `hash`. Returns whether it was new.
fn save_whole(store: &mut Store, hash: &str, meta: &QueryMeta, base: &CompactStore) -> bool {
    let rows = EncodedDiff::of(&base.whole());
    store
        .write(|tx| tx.save_query(hash, meta, rows.upserted()))
        .unwrap()
}

/// Write one change of a base to disk as the entities it touched.
fn patch(store: &mut Store, hash: &str, version: Option<i64>, diff: &CompactDiff) {
    let rows = EncodedDiff::of(diff);
    store
        .write(|tx| tx.patch_query(hash, version, Some(7), rows.removed(), rows.upserted()))
        .unwrap()
}

/// The triples the disk holds for `hash`, sorted.
fn stored(store: &mut Store, hash: &str) -> (QueryMeta, Vec<Vec<Value>>) {
    let (meta, rows) = store.read(|tx| tx.load_query(hash)).unwrap().expect("a stored result");
    (meta, sorted(rows.triples().expect("rows the codec wrote")))
}

/// A result of `n` todos, each with a title, a status and two tags.
fn todos(n: usize) -> serde_json::Value {
    let mut out = Vec::new();
    for i in 0..n {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        let at = 1_700_000_000_000_i64 + i as i64;
        out.push(json!([id, "a-title", format!("todo {i}"), at]));
        out.push(json!([id, "a-status", "open", at]));
        out.push(json!([id, "a-tags", "red", at]));
        out.push(json!([id, "a-tags", "blue", at]));
    }
    serde_json::Value::Array(out)
}

#[test]
fn the_attribute_catalog_round_trips_and_a_save_replaces_it() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .write(|tx| tx.save_attrs(&[("a1", r#"{"id":"a1"}"#), ("a2", r#"{"id":"a2"}"#)]))
        .unwrap();
    store
        .write(|tx| tx.save_attrs(&[("a2", r#"{"id":"a2","x":1}"#), ("a3", r#"{"id":"a3"}"#)]))
        .unwrap();
    let mut attrs = store.read(|tx| tx.load_attrs()).unwrap();
    attrs.sort();
    assert_eq!(attrs, vec![r#"{"id":"a2","x":1}"#, r#"{"id":"a3"}"#]);
}

#[test]
fn a_query_result_round_trips_with_its_version() {
    let mut store = Store::open_in_memory().unwrap();
    let result = json!([
        ["e1", "a-title", "one", 10],
        ["e2", "a-title", "two", 11],
        ["e2", "a-tags", "red", 11],
        ["e2", "0f8c6f34-3b12-4c12-bd50-b43e13350ffd", [{"w": "hello", "s": 0, "e": 120}], 12]
    ]);
    let new = save_whole(&mut store, "h1", &meta(r#"{"todos":{}}"#, Some(4)), &base(result.clone()));
    assert!(new, "nothing was held for this query");

    let (loaded_meta, loaded_rows) = stored(&mut store, "h1");
    assert_eq!(loaded_meta, meta(r#"{"todos":{}}"#, Some(4)));
    assert_eq!(loaded_rows, sorted(triples(result)));
    assert!(store.read(|tx| tx.load_query("other")).unwrap().is_none());
}

#[test]
fn saving_a_result_again_replaces_the_rows_it_held() {
    let mut store = Store::open_in_memory().unwrap();
    save_whole(&mut store, "h1", &meta("{}", Some(1)), &base(json!([["gone", "a-title", "x", 1]])));
    let kept = json!([["kept", "a-title", "y", 2]]);
    let new = save_whole(&mut store, "h1", &meta("{}", Some(2)), &base(kept.clone()));
    assert!(!new, "a result was already held for this query");
    let (loaded_meta, loaded) = stored(&mut store, "h1");
    assert_eq!(loaded_meta.version, Some(2));
    assert_eq!(loaded, triples(kept));
}

#[test]
fn a_change_written_to_disk_leaves_what_saving_the_whole_result_would() {
    let before = json!([
        ["e1", "a-title", "one", 10],
        ["e1", "a-status", "open", 10],
        ["e2", "a-title", "two", 11],
        ["e3", "a-title", "three", 12],
        ["e3", "a-tags", "red", 12],
        ["e3", "a-tags", "blue", 12]
    ]);
    // e2 leaves the result, e1's status changes, e3 loses one tag, e4 arrives.
    let after = json!([
        ["e1", "a-title", "one", 10],
        ["e1", "a-status", "done", 20],
        ["e3", "a-title", "three", 12],
        ["e3", "a-tags", "red", 12],
        ["e4", "a-title", "four", 21]
    ]);
    let mut whole = Store::open_in_memory().unwrap();
    save_whole(&mut whole, "h1", &meta("{}", Some(2)), &base(after.clone()));
    let expected = stored(&mut whole, "h1");

    // The server sends the change as a delta. It names no old value for a
    // single-valued attribute: the entity is written with the new one.
    let mut by_delta = Store::open_in_memory().unwrap();
    let mut held = base(before.clone());
    save_whole(&mut by_delta, "h1", &meta("{}", Some(1)), &held);
    let delta = TriplesDelta::from_json(&json!({
        "base-version": 1,
        "removed-entities": ["e2"],
        "removed": [["e3", "a-tags", "blue", 12]],
        "added": [["e1", "a-status", "done", 20], ["e4", "a-title", "four", 21]]
    }))
    .unwrap();
    let (_, diff) = held.apply_delta_with_diff(&catalog(), &delta);
    patch(&mut by_delta, "h1", Some(2), &diff);
    assert_eq!(stored(&mut by_delta, "h1"), expected);

    // The server restates the whole result. The same entities are written.
    let mut by_result = Store::open_in_memory().unwrap();
    let mut held = base(before);
    save_whole(&mut by_result, "h1", &meta("{}", Some(1)), &held);
    let (_, diff) = held.apply_result_with_diff(&catalog(), &triples(after));
    assert_eq!((diff.removed.len(), diff.upserted.len()), (1, 3));
    patch(&mut by_result, "h1", Some(2), &diff);
    assert_eq!(stored(&mut by_result, "h1"), expected);
}

#[test]
fn a_change_for_a_result_the_store_does_not_hold_is_refused() {
    let mut store = Store::open_in_memory().unwrap();
    let rows = EncodedDiff::of(&base(json!([["e1", "a-title", "x", 1]])).whole());
    let result = store.write(|tx| tx.patch_query("never-saved", Some(2), Some(7), rows.removed(), rows.upserted()));
    assert!(
        matches!(result, Err(Error::Invariant(_))),
        "a change with no base would store part of a result"
    );
    assert!(store.read(|tx| tx.load_query("never-saved")).unwrap().is_none());
    assert_eq!(store.metrics(), PersistMetrics::default(), "and nothing was written");
}

#[test]
fn a_change_writes_the_entities_it_names_and_no_others() {
    let mut store = Store::open_in_memory().unwrap();
    let mut held = base(todos(3_000));
    save_whole(&mut store, "h1", &meta("{}", Some(1)), &held);
    let after_first = store.metrics();
    assert_eq!(after_first.entity_upserts, 3_000);
    assert_eq!(after_first.commits, 1);

    // The server restates all 3,000 todos with one title changed.
    let mut restated = todos(3_000);
    restated[1_234 * 4][2] = json!("said again");
    let (_, diff) = held.apply_result_with_diff(&catalog(), &triples(restated.clone()));
    patch(&mut store, "h1", Some(2), &diff);

    let cost = store.metrics().since(&after_first);
    assert_eq!(cost.entity_upserts, 1, "one todo changed: one row is written, not 3,000");
    assert_eq!(cost.entity_deletes, 0);
    assert_eq!(cost.commits, 1);
    assert!(
        cost.blob_bytes_written < 200,
        "one todo is about a hundred bytes, not {}",
        cost.blob_bytes_written
    );
    assert_eq!(stored(&mut store, "h1").1, sorted(triples(restated.clone())));

    // Restated again with nothing changed: no entity is written at all.
    let before_restating = store.metrics();
    let (_, diff) = held.apply_result_with_diff(&catalog(), &triples(restated));
    assert!(diff.is_empty());
    patch(&mut store, "h1", Some(3), &diff);
    let cost = store.metrics().since(&before_restating);
    assert_eq!((cost.entity_upserts, cost.entity_deletes, cost.blob_bytes_written), (0, 0, 0));
    assert_eq!(stored(&mut store, "h1").0.version, Some(3), "the version it is at now is kept");
}

#[test]
fn rows_read_back_are_the_base_and_the_servers_answer_then_writes_only_what_differs() {
    let dir = std::env::temp_dir().join(format!("instant-client-persist-cold-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.sqlite");
    let result = todos(500);
    {
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        save_whole(&mut store, "h1", &meta("{}", Some(9)), &base(result.clone()));
    }

    // The next launch: the rows become the query's base, straight from bytes.
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let (_, rows) = store.read(|tx| tx.load_query("h1")).unwrap().unwrap();
    assert_eq!(rows.len(), 500);
    let mut held = CompactStore::new();
    let loaded = rows.load_into(&mut held, &catalog());
    assert_eq!((loaded.entities, loaded.left_out), (500, 0));
    assert!(loaded.whole());
    assert_eq!(sorted(held.all_triples()), sorted(triples(result.clone())));

    // The server answers with the same 500 todos, one of them changed while
    // the client was away. Nothing the disk holds is built or written again.
    let mut answer = result;
    answer[17 * 4][2] = json!("changed while away");
    let (stats, diff) = held.apply_result_with_diff(&catalog(), &triples(answer.clone()));
    assert_eq!((stats.entities_unchanged, stats.entities_changed), (499, 1));
    patch(&mut store, "h1", Some(10), &diff);
    let cost = store.metrics();
    assert_eq!((cost.entity_upserts, cost.entity_deletes), (1, 0));
    assert_eq!(stored(&mut store, "h1").1, sorted(triples(answer)));
}

#[test]
fn a_row_with_a_triple_the_catalog_lacks_is_read_without_it_and_counted() {
    let mut store = Store::open_in_memory().unwrap();
    save_whole(
        &mut store,
        "h1",
        &meta("{}", None),
        &base(json!([["e1", "a-title", "one", 10], ["e1", "a-status", "open", 10], ["e2", "a-title", "two", 11]])),
    );
    let (_, rows) = store.read(|tx| tx.load_query("h1")).unwrap().unwrap();
    let mut smaller = catalog();
    smaller.delete_attr("a-status");
    let mut held = CompactStore::new();
    let loaded = rows.load_into(&mut held, &smaller);
    assert_eq!((loaded.entities, loaded.left_out), (2, 1));
    assert!(!loaded.whole(), "the base is not what the disk holds: the next result is written whole");
    assert_eq!(
        sorted(held.all_triples()),
        triples(json!([["e1", "a-title", "one", 10], ["e2", "a-title", "two", 11]]))
    );
}

#[test]
fn only_the_most_recently_used_results_are_kept_beyond_the_limit() {
    let now = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(1_000));
    let clock = now.clone();
    let mut store = Store::open_in_memory_with(OpenOptions {
        clock: Some(std::sync::Arc::new(move || {
            clock.load(std::sync::atomic::Ordering::SeqCst)
        })),
        ..OpenOptions::default()
    })
    .unwrap();
    for (n, hash) in ["oldest", "middle", "newest"].iter().enumerate() {
        now.store(1_000 + n as i64, std::sync::atomic::Ordering::SeqCst);
        save_whole(&mut store, hash, &meta("{}", None), &base(json!([["e1", "a-title", "x", 1]])));
    }
    // The oldest is read again, which makes "middle" the least recently used.
    now.store(2_000, std::sync::atomic::Ordering::SeqCst);
    store.write(|tx| tx.touch_query("oldest")).unwrap();

    // Under the limit there is nothing to do.
    assert_eq!(store.write(|tx| tx.evict_queries(3, &[])).unwrap(), 0);

    let evicted = store.write(|tx| tx.evict_queries(2, &[])).unwrap();
    assert_eq!(evicted, 1);
    let mut kept = store.read(|tx| tx.query_hashes()).unwrap();
    kept.sort();
    assert_eq!(kept, ["newest", "oldest"]);
    assert!(store.read(|tx| tx.load_query("middle")).unwrap().is_none());

    // A subscribed query is never evicted, whatever its age.
    let evicted = store.write(|tx| tx.evict_queries(0, &["newest"])).unwrap();
    assert_eq!(evicted, 1);
    assert_eq!(store.read(|tx| tx.query_hashes()).unwrap(), ["newest"]);
}

#[test]
fn the_store_knows_how_many_results_it_holds_across_launches_and_removals() {
    let dir = std::env::temp_dir().join(format!("instant-client-persist-count-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.sqlite");
    // One fixed time for every save: which result is evicted first is then
    // decided by its hash alone ("d", the last), and not by whether a
    // millisecond happened to turn between two of the saves.
    let at_one_time = || OpenOptions {
        clock: Some(std::sync::Arc::new(|| 1_000)),
        ..OpenOptions::default()
    };
    {
        let mut store = Store::open(&path, at_one_time()).unwrap();
        for hash in ["a", "b", "c", "d"] {
            save_whole(&mut store, hash, &meta("{}", None), &base(json!([["e1", "a-title", "x", 1]])));
        }
        // A save that is undone holds nothing more.
        let undone: Result<(), Error> = store.write(|tx| {
            tx.save_query("e", &meta("{}", None), std::iter::empty())?;
            Err(Error::Invariant("the caller gave up".into()))
        });
        assert!(undone.is_err());
    }
    // A new launch counts what the file holds: four, so a limit of four
    // removes nothing and a limit of three removes one.
    let mut store = Store::open(&path, at_one_time()).unwrap();
    assert_eq!(store.write(|tx| tx.evict_queries(4, &[])).unwrap(), 0);
    assert_eq!(store.write(|tx| tx.evict_queries(3, &[])).unwrap(), 1);
    store.write(|tx| tx.remove_query("b")).unwrap();
    assert_eq!(store.read(|tx| tx.query_hashes()).unwrap().len(), 2);
    assert_eq!(store.write(|tx| tx.evict_queries(2, &[])).unwrap(), 0);
    assert_eq!(store.write(|tx| tx.evict_queries(1, &[])).unwrap(), 1);
}

#[test]
fn only_what_a_commit_kept_is_counted() {
    let mut store = Store::open_in_memory().unwrap();
    let rows = EncodedDiff::of(&base(todos(10)).whole());

    // A transaction that fails counts nothing.
    let undone: Result<(), Error> = store.write(|tx| {
        tx.save_query("h1", &meta("{}", None), rows.upserted())?;
        Err(Error::Invariant("the caller gave up".into()))
    });
    assert!(undone.is_err());
    assert_eq!(store.metrics(), PersistMetrics::default());

    // One step of a transaction that fails is not counted; the rest is.
    store
        .write(|tx| {
            tx.nested(|tx| tx.save_query("kept", &meta("{}", None), rows.upserted()))?;
            let failed: Result<bool, Error> = tx.nested(|tx| {
                tx.save_query("dropped", &meta("{}", None), rows.upserted())?;
                Err(Error::Invariant("this step failed".into()))
            });
            assert!(failed.is_err());
            Ok(())
        })
        .unwrap();
    let counted = store.metrics();
    assert_eq!((counted.commits, counted.entity_upserts), (1, 10));
    assert!(counted.blob_bytes_written > 0);
    assert_eq!(store.read(|tx| tx.query_hashes()).unwrap(), ["kept"]);
}

#[test]
fn a_local_id_is_the_same_on_every_launch() {
    let dir = std::env::temp_dir().join(format!("instant-client-persist-local-id-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.sqlite");
    let first = {
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        store.write(|tx| tx.local_id("device", "id-made-first")).unwrap()
    };
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let second = store.write(|tx| tx.local_id("device", "id-made-later")).unwrap();
    assert_eq!(first, "id-made-first");
    assert_eq!(second, "id-made-first", "the id made first is the one kept");
}

#[test]
fn the_signed_in_user_is_kept_and_signing_out_removes_it() {
    let mut store = Store::open_in_memory().unwrap();
    assert_eq!(store.read(|tx| tx.load_user()).unwrap(), None);
    store
        .write(|tx| tx.save_user(Some(r#"{"id":"u1","refresh_token":"t"}"#)))
        .unwrap();
    assert_eq!(
        store.read(|tx| tx.load_user()).unwrap().as_deref(),
        Some(r#"{"id":"u1","refresh_token":"t"}"#)
    );
    store.write(|tx| tx.save_user(None)).unwrap();
    assert_eq!(store.read(|tx| tx.load_user()).unwrap(), None);
}

#[test]
fn a_write_stream_keeps_the_chunks_the_server_has_not_flushed() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .write(|tx| {
            tx.save_stream_writer(&StreamWriter {
                client_id: "stream-a".into(),
                reconnect_token: "token-1".into(),
                stream_id: None,
                done: false,
                abort_reason: None,
            })?;
            tx.append_stream_chunk("stream-a", 0, "hello ")?;
            tx.append_stream_chunk("stream-a", 6, "wide wörld")?;
            tx.append_stream_chunk("stream-a", 17, "!")
        })
        .unwrap();

    // The server says it has everything before byte 6 on disk.
    store.write(|tx| tx.mark_stream_flushed("stream-a", 6)).unwrap();
    let chunks = store.read(|tx| tx.load_stream_chunks("stream-a")).unwrap();
    assert_eq!(
        chunks,
        vec![(6, "wide wörld".to_string()), (17, "!".to_string())]
    );

    // A flush in the middle of a chunk keeps that whole chunk.
    store.write(|tx| tx.mark_stream_flushed("stream-a", 10)).unwrap();
    assert_eq!(store.read(|tx| tx.load_stream_chunks("stream-a")).unwrap().len(), 2);

    let writers = store.read(|tx| tx.load_stream_writers()).unwrap();
    assert_eq!(writers.len(), 1);
    assert_eq!(writers[0].reconnect_token, "token-1");

    store.write(|tx| tx.remove_stream_writer("stream-a")).unwrap();
    assert!(store.read(|tx| tx.load_stream_writers()).unwrap().is_empty());
    assert!(store.read(|tx| tx.load_stream_chunks("stream-a")).unwrap().is_empty());
}
