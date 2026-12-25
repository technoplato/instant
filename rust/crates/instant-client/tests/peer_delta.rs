//! Rows from a trusted peer, kept as the frame they came in: what a read
//! through the frames returns, what is written when one is kept, and what
//! happens to them when the server speaks of the same result.
//!
//! Each test holds the store to a model: a sorted map of the entities the
//! result holds, changed the way each frame says.

use instant_client::persist::{
    OpenOptions, PeerDeltaBuilder, PeerSegment, PeerView, QueryMeta, Store,
};
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const HASH: &str = "lines";

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn temp_store(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-peer-delta-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn key(n: u32) -> Vec<u8> {
    format!("e{n:05}").into_bytes()
}

fn data(n: u32, revision: u32) -> Vec<u8> {
    format!("entity {n} at {revision}").into_bytes()
}

fn meta(version: i64) -> QueryMeta {
    QueryMeta {
        query: r#"{"lines":{}}"#.to_string(),
        version: Some(version),
        processed_tx_id: Some(1),
        whole_tx_id: None,
        page_info: None,
        aggregate: None,
    }
}

/// A store holding one result, entities `0..rows` at revision 0, at
/// `version`; and the model of it.
fn seeded(path: &Path, rows: u32, version: i64) -> (Store, Model) {
    let mut store = Store::open(path, OpenOptions::default()).unwrap();
    let model: Model = (0..rows).map(|n| (key(n), data(n, 0))).collect();
    store
        .write(|tx| {
            tx.save_query(
                HASH,
                &meta(version),
                model.iter().map(|(e, d)| (e.as_slice(), d.as_slice())),
            )
        })
        .unwrap();
    (store, model)
}

/// One change a frame makes to the result.
#[derive(Clone)]
enum Change {
    Put(u32, u32),
    Remove(u32),
}

/// The frame that makes `changes` to a result at `base`, and the model with
/// them made. What is new to the result is read off the model, as a sender
/// that holds the same result reads it off its own.
fn delta(model: &mut Model, base: i64, changes: &[Change]) -> PeerSegment {
    let mut builder = PeerDeltaBuilder::new(base, base + 1);
    for change in changes {
        match change {
            Change::Put(n, revision) => {
                let new = !model.contains_key(&key(*n));
                builder.upsert(&key(*n), &data(*n, *revision), new);
                model.insert(key(*n), data(*n, *revision));
            }
            Change::Remove(n) => {
                builder.remove(&key(*n));
                model.remove(&key(*n));
            }
        }
    }
    PeerSegment::parse(builder.build().unwrap()).unwrap()
}

fn apply(store: &mut Store, view: &mut PeerView, segment: &PeerSegment) {
    store
        .write(|tx| tx.apply_peer_delta(view, segment))
        .unwrap();
}

fn view(store: &mut Store) -> PeerView {
    store.read(|tx| tx.peer_view(HASH)).unwrap().unwrap()
}

/// Every way of reading through `view` gives what the model holds.
fn assert_reads(store: &mut Store, view: &mut PeerView, model: &Model, up_to: u32) {
    let newest_first: Vec<(Vec<u8>, Vec<u8>)> =
        model.iter().rev().map(|(e, d)| (e.clone(), d.clone())).collect();
    store
        .read(|tx| {
            assert_eq!(tx.peer_count(view)?, model.len() as u64, "the count");
            for n in 0..up_to {
                assert_eq!(
                    tx.peer_get(view, &key(n))?,
                    model.get(&key(n)).cloned(),
                    "entity {n}"
                );
            }
            for limit in [0, 1, 2, 7, model.len(), model.len() + 5] {
                let expected: Vec<_> = newest_first.iter().take(limit).cloned().collect();
                assert_eq!(tx.peer_newest(view, limit)?, expected, "the newest {limit}");
            }
            Ok(())
        })
        .unwrap();
}

fn count(path: &Path, sql: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

/// The result's own rows, as a second connection reads the table.
fn table(path: &Path) -> Model {
    let conn = Connection::open(path).unwrap();
    let mut select = conn.prepare("SELECT e, data FROM query_entities").unwrap();
    let rows = select
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Model>>()
        .unwrap();
    rows
}

fn changes() -> Vec<Change> {
    vec![
        Change::Put(205, 1),
        Change::Put(7, 1),
        Change::Remove(9),
        Change::Put(200, 1),
        Change::Put(199, 1),
        Change::Remove(0),
        Change::Put(203, 1),
    ]
}

#[test]
fn a_frame_is_kept_as_one_row_and_read_through() {
    let path = temp_store("one-row");
    let (mut store, mut model) = seeded(&path, 200, 5);
    let before = model.clone();
    let mut view = view(&mut store);
    assert_reads(&mut store, &mut view, &model, 210);

    let segment = delta(&mut model, 5, &changes());
    assert_eq!((segment.len(), segment.added(), segment.removed()), (7, 3, 2));
    let commits = store.metrics().commits;
    apply(&mut store, &mut view, &segment);
    assert_eq!(store.metrics().commits - commits, 1, "one commit");

    assert_eq!(view.version(), Some(6));
    assert_reads(&mut store, &mut view, &model, 210);
    // On disk: the frame as it was sent, in one row. The result's own rows
    // were not touched.
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 1);
    assert_eq!(
        count(&path, "SELECT length(frame) FROM peer_segments"),
        segment.bytes().len() as i64
    );
    assert_eq!(table(&path), before);
    assert_eq!(count(&path, "SELECT version FROM queries"), 6);
    assert_eq!(count(&path, "SELECT entity_count FROM queries"), model.len() as i64);
}

#[test]
fn a_later_frame_lies_over_an_earlier_one() {
    let path = temp_store("stacked");
    let (mut store, mut model) = seeded(&path, 50, 1);
    let mut view = view(&mut store);
    for (base, changes) in [
        (1, vec![Change::Put(60, 1), Change::Put(3, 1), Change::Remove(4), Change::Put(55, 1)]),
        // Brings back what the first removed, removes what it added, and
        // changes what it changed.
        (2, vec![Change::Put(4, 2), Change::Remove(60), Change::Put(3, 2), Change::Put(61, 2)]),
        (3, vec![Change::Remove(61), Change::Remove(49), Change::Put(60, 3)]),
    ] {
        let segment = delta(&mut model, base, &changes);
        apply(&mut store, &mut view, &segment);
        assert_reads(&mut store, &mut view, &model, 65);
    }
    assert_eq!(view.segments().len(), 3);
}

#[test]
fn a_launch_reads_the_frames_the_last_one_kept() {
    let path = temp_store("relaunch");
    let (mut store, mut model) = seeded(&path, 200, 5);
    let mut first = view(&mut store);
    apply(&mut store, &mut first, &delta(&mut model, 5, &changes()));
    apply(&mut store, &mut first, &delta(&mut model, 6, &[Change::Put(9, 2), Change::Remove(205)]));
    drop(store);

    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let mut view = view(&mut store);
    assert_eq!((view.version(), view.segments().len()), (Some(7), 2));
    assert_reads(&mut store, &mut view, &model, 210);
}

#[test]
fn a_frame_made_on_another_version_is_refused_and_nothing_is_written() {
    let path = temp_store("version");
    let (mut store, model) = seeded(&path, 20, 5);
    let mut view = view(&mut store);
    let mut elsewhere = model.clone();
    let stale = delta(&mut elsewhere, 4, &[Change::Put(1, 1)]);
    let refused = store.write(|tx| tx.apply_peer_delta(&mut view, &stale));
    assert!(refused.is_err());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    assert_eq!(count(&path, "SELECT version FROM queries"), 5);
    assert_reads(&mut store, &mut view, &model, 25);

    // A view that is behind the store cannot keep a frame either: the
    // result moved under it.
    let mut ahead = view.clone();
    let mut model = model;
    apply(&mut store, &mut ahead, &delta(&mut model, 5, &[Change::Put(1, 1)]));
    let again = delta(&mut model.clone(), 5, &[Change::Put(2, 1)]);
    assert!(store.write(|tx| tx.apply_peer_delta(&mut view, &again)).is_err());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 1);
}

#[test]
fn folding_writes_the_rows_and_drops_the_frames() {
    let path = temp_store("fold");
    let (mut store, mut model) = seeded(&path, 200, 5);
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &delta(&mut model, 5, &changes()));
    apply(&mut store, &mut held, &delta(&mut model, 6, &[Change::Put(9, 2), Change::Remove(205)]));

    // Before: a result read whole has the frames in it.
    let whole = |store: &mut Store| -> Model {
        let (meta, rows) = store.read(|tx| tx.load_query(HASH)).unwrap().unwrap();
        assert_eq!(meta.version, Some(7));
        rows.iter().map(|(e, d)| (e.to_vec(), d.to_vec())).collect()
    };
    assert_eq!(whole(&mut store), model);

    let changed = store.write(|tx| tx.fold_peer_segments(HASH)).unwrap();
    assert_eq!(changed, 9);
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    assert_eq!(table(&path), model);
    assert_eq!(whole(&mut store), model);
    let mut after = view(&mut store);
    assert!(after.segments().is_empty());
    assert_reads(&mut store, &mut after, &model, 210);
    assert_eq!(store.write(|tx| tx.fold_peer_segments(HASH)).unwrap(), 0);
}

#[test]
fn what_the_server_says_of_the_result_lands_over_the_frames() {
    let path = temp_store("server");
    let (mut store, mut model) = seeded(&path, 200, 5);
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &delta(&mut model, 5, &changes()));

    // A change from the server: it is newer than any frame, so it must win
    // where both name an entity.
    let (seven, nine, new) = (key(7), key(9), key(300));
    store
        .write(|tx| {
            tx.patch_query(
                HASH,
                Some(10),
                Some(2),
                [key(200).as_slice()],
                [
                    (seven.as_slice(), &b"seven, by the server"[..]),
                    (nine.as_slice(), &b"nine, back"[..]),
                    (new.as_slice(), &b"new"[..]),
                ],
            )
        })
        .unwrap();
    model.remove(&key(200));
    model.insert(seven.clone(), b"seven, by the server".to_vec());
    model.insert(nine.clone(), b"nine, back".to_vec());
    model.insert(new.clone(), b"new".to_vec());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    assert_eq!(table(&path), model);
    let mut after = view(&mut store);
    assert_eq!(after.version(), Some(10));
    assert_reads(&mut store, &mut after, &model, 210);

    // A frame over that, and then the whole result again from the server:
    // the frame is gone with the rows it lay over.
    apply(&mut store, &mut after, &delta(&mut model, 10, &[Change::Put(301, 1)]));
    assert_reads(&mut store, &mut after, &model, 210);
    let fresh: Model = (0..3).map(|n| (key(n), data(n, 9))).collect();
    store
        .write(|tx| {
            tx.save_query(
                HASH,
                &meta(20),
                fresh.iter().map(|(e, d)| (e.as_slice(), d.as_slice())),
            )
        })
        .unwrap();
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    let mut last = view(&mut store);
    assert_reads(&mut store, &mut last, &fresh, 10);
}

#[test]
fn frames_made_at_random_read_as_the_model_does() {
    // A small world, so that frames often meet on the same entities.
    let mut seed = 0x2545_F491_4F6C_DD1Du64;
    let mut next = move |below: u32| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % u64::from(below)) as u32
    };
    for round in 0..40 {
        let path = temp_store(&format!("random-{round}"));
        let (mut store, mut model) = seeded(&path, 12 + next(10), 1);
        let mut held = view(&mut store);
        for base in 1..=(1 + next(4)) as i64 {
            let mut named = std::collections::BTreeSet::new();
            let changes: Vec<Change> = (0..next(9))
                .filter_map(|_| {
                    let n = next(30);
                    named.insert(n).then(|| match next(3) {
                        0 => Change::Remove(n),
                        _ => Change::Put(n, base as u32),
                    })
                })
                .collect();
            // A removal of what is not there says nothing of the count: a
            // sender does not send one.
            let changes: Vec<Change> = changes
                .into_iter()
                .filter(|change| match change {
                    Change::Remove(n) => model.contains_key(&key(*n)),
                    Change::Put(..) => true,
                })
                .collect();
            let segment = delta(&mut model, base, &changes);
            apply(&mut store, &mut held, &segment);
            assert_reads(&mut store, &mut held, &model, 30);
        }
        // The count as a view counts it when it was not kept.
        let mut counted = view(&mut store);
        assert_reads(&mut store, &mut counted, &model, 30);
        if round % 2 == 0 {
            store.write(|tx| tx.fold_peer_segments(HASH)).unwrap();
            assert_eq!(table(&path), model);
        }
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}

// ---------------------------------------------------------------------------
// A large frame is kept in a file beside the store
// ---------------------------------------------------------------------------

/// The folder a store at `path` keeps large frames in.
fn frames_dir(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap().to_os_string();
    name.push("-peer");
    path.with_file_name(name)
}

/// The frames kept as files beside the store at `path`, in the order of
/// their names.
fn frame_files(path: &Path) -> Vec<PathBuf> {
    let Ok(found) = std::fs::read_dir(frames_dir(path)) else {
        return Vec::new();
    };
    let mut files: Vec<(u64, PathBuf)> = found
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.extension().is_some_and(|end| end == "ipd"))
        .map(|file| {
            let number = file.file_stem().unwrap().to_str().unwrap().parse().unwrap();
            (number, file)
        })
        .collect();
    files.sort();
    files.into_iter().map(|(_, file)| file).collect()
}

/// A frame too large for the store's own file: entities `first..first +
/// rows`, 400 bytes each, on a result at `base`; and the model with them.
fn large_delta(model: &mut Model, base: i64, first: u32, rows: u32, revision: u32) -> PeerSegment {
    let mut builder = PeerDeltaBuilder::new(base, base + 1);
    for n in first..first + rows {
        let data = vec![b'a' + ((n + revision) % 26) as u8; 400];
        builder.upsert(&key(n), &data, !model.contains_key(&key(n)));
        model.insert(key(n), data);
    }
    PeerSegment::parse(builder.build().unwrap()).unwrap()
}

#[test]
fn a_large_frame_is_kept_in_a_file_beside_the_store() {
    let path = temp_store("file");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let mut held = view(&mut store);
    let log = path.with_extension("sqlite-wal");
    let log_before = std::fs::metadata(&log).map(|m| m.len()).unwrap_or(0);

    let segment = large_delta(&mut model, 100, 300, 500, 1);
    let frame_bytes = segment.bytes().len() as u64;
    assert!(frame_bytes > 200_000);
    let commits = store.metrics().commits;
    apply(&mut store, &mut held, &segment);
    assert_eq!(store.metrics().commits - commits, 1, "one commit");

    // The frame is one file, the bytes it came as, and the store's log took
    // the few pages of a small row: not the frame a second time.
    let files = frame_files(&path);
    assert_eq!(files.len(), 1, "one file for one frame");
    assert_eq!(std::fs::read(&files[0]).unwrap(), segment.bytes());
    let log_grew = std::fs::metadata(&log).unwrap().len() - log_before;
    assert!(
        log_grew * 2 < frame_bytes,
        "the log grew by {log_grew} bytes for a frame of {frame_bytes}"
    );
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 1);
    assert_eq!(count(&path, "SELECT version FROM queries"), 101);
    assert_eq!(count(&path, "SELECT entity_count FROM queries"), model.len() as i64);
    assert_reads(&mut store, &mut held, &model, 810);

    // A launch reads it from the file.
    drop(store);
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let mut again = view(&mut store);
    assert_eq!((again.version(), again.segments().len()), (Some(101), 1));
    assert_reads(&mut store, &mut again, &model, 810);
    let (meta, rows) = store.read(|tx| tx.load_query(HASH)).unwrap().unwrap();
    assert_eq!(meta.version, Some(101));
    let whole: Model = rows.iter().map(|(e, d)| (e.to_vec(), d.to_vec())).collect();
    assert_eq!(whole, model);
}

#[test]
fn a_small_frame_stays_in_the_stores_own_file() {
    let path = temp_store("small");
    let (mut store, mut model) = seeded(&path, 200, 5);
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &delta(&mut model, 5, &changes()));
    assert!(frame_files(&path).is_empty());
    assert!(!frames_dir(&path).exists(), "no folder is made for a frame that needs none");
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 1);
}

/// A file is not written with the store's commit: a power cut can keep the
/// row and lose the bytes. Then the result is what it was before that
/// frame, at the version it had, so whoever sends frames sends from there.
#[test]
fn a_frame_whose_file_is_lost_takes_the_result_back_to_the_version_before_it() {
    for damage in ["gone", "cut short", "one byte changed", "the bytes of another frame"] {
        for lost in [0usize, 1] {
            let path = temp_store(&format!("lost-{lost}-{}", damage.replace(' ', "-")));
            let (mut store, mut model) = seeded(&path, 300, 100);
            let at_100 = model.clone();
            let mut held = view(&mut store);
            apply(&mut store, &mut held, &large_delta(&mut model, 100, 300, 500, 1));
            let at_101 = model.clone();
            // The second changes rows of the result and rows the first brought.
            apply(&mut store, &mut held, &large_delta(&mut model, 101, 200, 400, 2));
            assert_reads(&mut store, &mut held, &model, 810);
            drop(store);

            let files = frame_files(&path);
            assert_eq!(files.len(), 2, "{damage}");
            match damage {
                "gone" => std::fs::remove_file(&files[lost]).unwrap(),
                "cut short" => {
                    let bytes = std::fs::read(&files[lost]).unwrap();
                    std::fs::write(&files[lost], &bytes[..bytes.len() / 2]).unwrap();
                }
                "one byte changed" => {
                    let mut bytes = std::fs::read(&files[lost]).unwrap();
                    let at = bytes.len() / 3;
                    bytes[at] ^= 0x10;
                    std::fs::write(&files[lost], bytes).unwrap();
                }
                _ => {
                    std::fs::copy(&files[1 - lost], &files[lost]).unwrap();
                }
            }

            let (version, expected) = if lost == 0 { (100, at_100.clone()) } else { (101, at_101) };
            let mut store = Store::open(&path, OpenOptions::default()).unwrap();
            let mut held = view(&mut store);
            assert_eq!(held.version(), Some(version), "{damage}, frame {lost}");
            assert_eq!(held.segments().len(), lost, "{damage}, frame {lost}");
            assert_reads(&mut store, &mut held, &expected, 810);
            let (meta, rows) = store.read(|tx| tx.load_query(HASH)).unwrap().unwrap();
            assert_eq!(meta.version, Some(version), "{damage}, frame {lost}: read whole");
            let whole: Model = rows.iter().map(|(e, d)| (e.to_vec(), d.to_vec())).collect();
            assert_eq!(whole, expected, "{damage}, frame {lost}: read whole");

            // A frame made on the version the result went back to is taken,
            // and what was lost is forgotten: its rows and its files.
            let mut model = expected;
            apply(&mut store, &mut held, &large_delta(&mut model, version, 900, 300, 3));
            assert_eq!(held.version(), Some(version + 1));
            assert_reads(&mut store, &mut held, &model, 1210);
            assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), lost as i64 + 1);
            assert_eq!(count(&path, "SELECT version FROM queries"), version + 1);
            assert_eq!(count(&path, "SELECT entity_count FROM queries"), model.len() as i64);
            assert_eq!(frame_files(&path).len(), lost + 1, "{damage}, frame {lost}");

            // And a launch after that reads the same.
            drop(store);
            let mut store = Store::open(&path, OpenOptions::default()).unwrap();
            let mut held = view(&mut store);
            assert_eq!(held.version(), Some(version + 1));
            assert_reads(&mut store, &mut held, &model, 1210);
            drop(store);
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }
}

#[test]
fn folding_a_lost_frame_keeps_what_came_before_it_and_the_version_it_was_made_on() {
    let path = temp_store("fold-lost");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 100, 300, 500, 1));
    let at_101 = model.clone();
    apply(&mut store, &mut held, &large_delta(&mut model, 101, 200, 400, 2));
    drop(store);
    std::fs::remove_file(&frame_files(&path)[1]).unwrap();

    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    store.write(|tx| tx.fold_peer_segments(HASH)).unwrap();
    assert_eq!(table(&path), at_101);
    assert_eq!(count(&path, "SELECT version FROM queries"), 101);
    assert_eq!(count(&path, "SELECT entity_count FROM queries"), at_101.len() as i64);
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    assert!(frame_files(&path).is_empty());
}

#[test]
fn a_frames_file_goes_when_its_frame_does() {
    let path = temp_store("files-go");
    let (mut store, mut model) = seeded(&path, 300, 100);

    // Folded into the rows.
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 100, 300, 500, 1));
    assert_eq!(frame_files(&path).len(), 1);
    store.write(|tx| tx.fold_peer_segments(HASH)).unwrap();
    assert!(frame_files(&path).is_empty(), "after a fold");
    assert_eq!(table(&path), model);

    // Under a change from the server, which folds first.
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 101, 0, 500, 2));
    assert_eq!(frame_files(&path).len(), 1);
    let (one, said) = (key(1), b"one, by the server".to_vec());
    store
        .write(|tx| {
            tx.patch_query(
                HASH,
                Some(200),
                Some(2),
                std::iter::empty(),
                [(one.as_slice(), said.as_slice())],
            )
        })
        .unwrap();
    model.insert(one.clone(), said.clone());
    assert!(frame_files(&path).is_empty(), "after a change from the server");
    assert_eq!(table(&path), model);

    // With a result the server sends whole.
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 200, 0, 500, 3));
    assert_eq!(frame_files(&path).len(), 1);
    store
        .write(|tx| tx.save_query(HASH, &meta(300), [(one.as_slice(), said.as_slice())]))
        .unwrap();
    assert!(frame_files(&path).is_empty(), "after the result was replaced");

    // With a result that is removed.
    let mut model: Model = [(one.clone(), said.clone())].into_iter().collect();
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 300, 0, 500, 4));
    assert_eq!(frame_files(&path).len(), 1);
    store.write(|tx| tx.remove_query(HASH)).unwrap();
    assert!(frame_files(&path).is_empty(), "after the result was removed");
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
}

#[test]
fn a_write_that_is_undone_leaves_no_file() {
    let path = temp_store("undone");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let before = model.clone();
    let mut held = view(&mut store);
    let segment = large_delta(&mut model, 100, 300, 500, 1);
    let undone: Result<(), _> = store.write(|tx| {
        tx.apply_peer_delta(&mut held, &segment)?;
        Err(instant_client::persist::Error::Invariant(
            "the caller changed its mind".to_string(),
        ))
    });
    assert!(undone.is_err());
    assert!(frame_files(&path).is_empty());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    let mut fresh = view(&mut store);
    assert_eq!(fresh.version(), Some(100));
    assert_reads(&mut store, &mut fresh, &before, 810);
}

/// A process stopped between writing a frame's file and its commit leaves
/// the file. No row names it, so nothing reads it; a fold clears it.
#[test]
fn a_file_no_frame_names_is_cleared_by_a_fold_and_nothing_else_is_touched() {
    let path = temp_store("stray");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let mut held = view(&mut store);
    apply(&mut store, &mut held, &large_delta(&mut model, 100, 300, 500, 1));
    let stray = frames_dir(&path).join("999999.ipd");
    std::fs::write(&stray, b"left by a process that stopped before its commit").unwrap();
    let not_ours = frames_dir(&path).join("notes.txt");
    std::fs::write(&not_ours, b"someone else's").unwrap();

    // Another result's fold clears the stray file and leaves this result's
    // frame where it is.
    let (other, said) = (key(1), data(1, 0));
    store
        .write(|tx| tx.save_query("other", &meta(1), [(other.as_slice(), said.as_slice())]))
        .unwrap();
    store.write(|tx| tx.fold_peer_segments("other")).unwrap();
    assert!(!stray.exists(), "the stray file is gone");
    assert!(not_ours.exists(), "a file that is not a frame is left alone");
    assert_eq!(frame_files(&path).len(), 1);
    assert_reads(&mut store, &mut held, &model, 810);
}

#[test]
fn large_frames_made_at_random_read_as_the_model_does() {
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |below: u32| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % u64::from(below)) as u32
    };
    for round in 0..6 {
        let path = temp_store(&format!("random-large-{round}"));
        let (mut store, mut model) = seeded(&path, 300 + next(100), 1);
        let mut held = view(&mut store);
        let frames = 2 + next(3);
        for base in 1..=i64::from(frames) {
            // Some large and some small, so both ways of keeping one are
            // read through together.
            let segment = if next(3) == 0 {
                let changes: Vec<Change> = (0..5).map(|i| Change::Put(next(500) + i * 500, base as u32)).collect();
                delta(&mut model, base, &changes)
            } else {
                large_delta(&mut model, base, next(400), 200 + next(300), base as u32)
            };
            apply(&mut store, &mut held, &segment);
            assert_reads(&mut store, &mut held, &model, 60);
        }
        drop(store);
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        let mut again = view(&mut store);
        assert_eq!(again.segments().len(), frames as usize);
        assert_reads(&mut store, &mut again, &model, 1200);
        if round % 2 == 0 {
            store.write(|tx| tx.fold_peer_segments(HASH)).unwrap();
            assert_eq!(table(&path), model);
            assert!(frame_files(&path).is_empty());
        }
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}

// ---------------------------------------------------------------------------
// Read first, kept after
// ---------------------------------------------------------------------------

#[test]
fn a_frame_laid_over_a_result_is_read_at_once_and_kept_later() {
    let path = temp_store("laid");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let before = model.clone();
    let mut held = view(&mut store);
    let first = large_delta(&mut model, 100, 300, 500, 1);
    let second = delta(
        &mut model,
        101,
        &[Change::Put(5, 7), Change::Remove(6), Change::Put(900, 7)],
    );
    held.lay_over(&first).unwrap();
    held.lay_over(&second).unwrap();
    assert_eq!((held.version(), held.unkept()), (Some(102), 2));

    // Read through at once, with nothing written anywhere.
    assert_reads(&mut store, &mut held, &model, 910);
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
    assert_eq!(count(&path, "SELECT version FROM queries"), 100);
    assert!(frame_files(&path).is_empty());
    // The store is the result without them, for anyone who asks it.
    let mut other = view(&mut store);
    assert_eq!(other.version(), Some(100));
    assert_reads(&mut store, &mut other, &before, 910);

    // Kept: both in one commit, the large one in its file.
    let commits = store.metrics().commits;
    let kept = store.write(|tx| tx.keep_peer_deltas(&mut held)).unwrap();
    assert_eq!(store.metrics().commits - commits, 1, "one commit");
    assert_eq!(kept.len(), 2);
    assert_eq!(held.unkept(), 0);
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 2);
    assert_eq!(count(&path, "SELECT version FROM queries"), 102);
    assert_eq!(count(&path, "SELECT entity_count FROM queries"), model.len() as i64);
    assert_eq!(frame_files(&path).len(), 1);
    assert_reads(&mut store, &mut held, &model, 910);
    assert!(store.write(|tx| tx.keep_peer_deltas(&mut held)).unwrap().is_empty());

    drop(store);
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let mut again = view(&mut store);
    assert_eq!((again.version(), again.unkept()), (Some(102), 0));
    assert_reads(&mut store, &mut again, &model, 910);
}

#[test]
fn a_frame_laid_and_never_kept_is_not_there_at_the_next_launch() {
    let path = temp_store("laid-lost");
    let (mut store, mut model) = seeded(&path, 300, 100);
    let before = model.clone();
    let mut held = view(&mut store);
    held.lay_over(&large_delta(&mut model, 100, 300, 500, 1)).unwrap();
    assert_reads(&mut store, &mut held, &model, 810);
    drop(store);

    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let mut again = view(&mut store);
    assert_eq!(again.version(), Some(100));
    assert_reads(&mut store, &mut again, &before, 810);
    assert!(frame_files(&path).is_empty());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 0);
}

#[test]
fn a_frame_is_laid_only_over_its_version_and_kept_only_over_the_one_stored() {
    let path = temp_store("laid-version");
    let (mut store, model) = seeded(&path, 20, 5);
    let mut held = view(&mut store);
    let stale = delta(&mut model.clone(), 4, &[Change::Put(1, 1)]);
    assert!(held.lay_over(&stale).is_err());
    assert_eq!((held.version(), held.unkept()), (Some(5), 0));
    assert_reads(&mut store, &mut held, &model, 25);

    // The store moved on under a view that had laid a frame: keeping it is
    // refused, nothing is written, and the frame is still only laid.
    let mut ahead = held.clone();
    apply(&mut store, &mut ahead, &delta(&mut model.clone(), 5, &[Change::Put(1, 1)]));
    held.lay_over(&delta(&mut model.clone(), 5, &[Change::Put(2, 1)])).unwrap();
    assert!(store.write(|tx| tx.keep_peer_deltas(&mut held)).is_err());
    assert_eq!(count(&path, "SELECT COUNT(*) FROM peer_segments"), 1);
    assert_eq!(count(&path, "SELECT version FROM queries"), 6);
    assert_eq!(held.unkept(), 1);
}
