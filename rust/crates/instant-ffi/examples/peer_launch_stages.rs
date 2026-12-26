//! Where a launch that takes a trusted peer's rows spends its time when it
//! goes through the binding, stage by stage, with no host language in the
//! way: the same store, frame and reads as instant-client's
//! `trusted_peer_startup_bench`, which makes them.
//!
//! ```text
//!   cargo run --release -p instant-client --example trusted_peer_startup_bench -- --emit <folder>
//!   cargo run --release -p instant-ffi --example peer_launch_stages -- <folder> [runs]
//! ```
//!
//! Each run starts from its own copy of the store. Two things are timed:
//! the binding's calls, one by one, and the pieces `FfiStore::open` is made
//! of, each made here by hand in the order it makes them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use instant_client::{ClientOptions, ConnectionConfig, Durable, DurableOptions, Reactor};
use instant_ffi::{
    FfiConnectionEvent, FfiDurability, FfiLogLine, FfiMutationState, FfiOpenOptions, FfiSignals,
    FfiStore, FfiTransportMode,
};

struct Quiet;

impl FfiSignals for Quiet {
    fn query_changed(&self, _: u64) {}
    fn connection_changed(&self) {}
    fn connection_event(&self, _: FfiConnectionEvent) {}
    fn outbox_changed(&self, _: u64) {}
    fn mutation_changed(&self, _: String, _: FfiMutationState) {}
    fn host_open(&self, _: u64, _: String, _: u64) {}
    fn host_wake(&self) {}
    fn said(&self, _: FfiLogLine) {}
}

fn hex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).expect("hex"))
        .collect()
}

/// A copy of the seeded store, and its log when it has one, in a folder of
/// its own.
fn copy(seeded: &Path, run: usize) -> PathBuf {
    let work = std::env::temp_dir().join(format!(
        "instant-peer-stages-{}-{run}-{}",
        std::process::id(),
        seeded.file_name().unwrap().to_string_lossy()
    ));
    let _ = std::fs::remove_dir_all(&work);
    std::fs::create_dir_all(&work).expect("a folder for the run");
    std::fs::copy(seeded.join("store.sqlite"), work.join("store.sqlite")).expect("the store");
    if seeded.join("store.sqlite-wal").exists() {
        std::fs::copy(
            seeded.join("store.sqlite-wal"),
            work.join("store.sqlite-wal"),
        )
        .expect("the log");
    }
    work
}

/// Wait until the disk holds everything the run before this one wrote: a
/// launch is not preceded by another launch's close, and its first reads,
/// of a copy the system has never read, would wait behind that.
fn settle() {
    let file = std::env::temp_dir().join(format!("instant-peer-stages-{}", std::process::id()));
    std::fs::write(&file, b"0").expect("a file to flush");
    std::fs::File::open(&file)
        .and_then(|file| file.sync_all())
        .expect("flush");
    let _ = std::fs::remove_file(&file);
}

fn median(values: &mut [u64]) -> f64 {
    values.sort_unstable();
    values[values.len() / 2] as f64 / 1e6
}

fn least(values: &[u64]) -> f64 {
    *values.iter().min().unwrap() as f64 / 1e6
}

fn main() {
    let mut args = std::env::args().skip(1);
    let folder = PathBuf::from(
        args.next()
            .expect("the folder trusted_peer_startup_bench --emit wrote"),
    );
    let runs: usize = args.next().map(|n| n.parse().expect("runs")).unwrap_or(41);
    let expect: serde_json::Value =
        serde_json::from_slice(&std::fs::read(folder.join("expect.json")).expect("expect.json"))
            .expect("expect.json is JSON");
    let text = |key: &str| expect[key].as_str().expect(key).to_owned();
    let (query, app, ws) = (text("query"), text("app"), text("ws"));
    let (held, brought) = (hex(&text("held")), hex(&text("brought")));
    let frame = std::fs::read(folder.join("frame.ipd")).expect("frame.ipd");

    for start in ["log-absent", "log-present"] {
        // The binding's calls.
        const CALLS: [&str; 8] = [
            "open",
            "lay_over",
            "count",
            "get held",
            "get brought",
            "newest 50",
            "keep",
            "close",
        ];
        let mut calls: Vec<Vec<u64>> = vec![Vec::new(); CALLS.len()];
        let mut readable = Vec::new();
        for run in 0..runs {
            settle();
            let work = copy(&folder.join(start), run);
            let options = FfiOpenOptions {
                app_id: app.clone(),
                ws_uri: ws.clone(),
                sqlite_path: work.join("store.sqlite").to_string_lossy().into_owned(),
                durability: FfiDurability::Normal,
                transport: FfiTransportMode::RustSocket,
                refresh_delta: true,
                emit_whole_result: false,
                refresh_token: None,
                runtime_threads: 0,
                reconnect_base_ms: 0,
                reconnect_max_ms: 0,
                connect_timeout_ms: 0,
                socket_compression: true,
                local_answers: false,
                declared_attrs: None,
                retire_superseded_refusals: false,
                sqlite_vfs: None,
            };
            let mut marks = vec![Instant::now()];
            let store = FfiStore::open(options, Arc::new(Quiet)).expect("open");
            marks.push(Instant::now());
            let applied = store.peer_lay_over(query.clone(), &frame).expect("lay");
            marks.push(Instant::now());
            let rows = store.peer_count(query.clone()).expect("count");
            marks.push(Instant::now());
            let one = store.peer_get(query.clone(), &held).expect("get");
            marks.push(Instant::now());
            let two = store.peer_get(query.clone(), &brought).expect("get");
            marks.push(Instant::now());
            let newest = store.peer_newest(query.clone(), 50).expect("newest");
            marks.push(Instant::now());
            let kept = store.peer_keep(query.clone()).expect("keep");
            marks.push(Instant::now());
            store.close();
            marks.push(Instant::now());
            assert_eq!(u64::from(applied.rows), expect["delta"].as_u64().unwrap());
            assert_eq!(rows, expect["rows"].as_u64().unwrap());
            assert!(one.is_some() && two.is_some());
            assert_eq!(newest.len(), 50);
            assert_eq!(kept, 1);
            for (stage, pair) in marks.windows(2).enumerate() {
                calls[stage].push((pair[1] - pair[0]).as_nanos() as u64);
            }
            readable.push((marks[6] - marks[0]).as_nanos() as u64);
            let _ = std::fs::remove_dir_all(&work);
        }
        println!(
            "MEASURED through the binding, {start}, {runs} runs: readable median {:.3} ms, least {:.3}",
            median(&mut readable.clone()),
            least(&readable)
        );
        for (name, times) in CALLS.iter().zip(calls.iter_mut()) {
            println!(
                "  {name:<12} median {:.3} ms, least {:.3}",
                median(times),
                least(times)
            );
        }

        // What `open` is made of.
        const PIECES: [&str; 4] = ["runtime", "store", "client", "first read (count, no frame)"];
        let mut pieces: Vec<Vec<u64>> = vec![Vec::new(); PIECES.len()];
        for run in 0..runs {
            settle();
            let work = copy(&folder.join(start), run);
            let mut marks = vec![Instant::now()];
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("instant-client")
                .enable_all()
                .build()
                .expect("a runtime");
            marks.push(Instant::now());
            let durable =
                Durable::open(work.join("store.sqlite"), DurableOptions::default()).expect("store");
            marks.push(Instant::now());
            let config = ConnectionConfig::anonymous(&app).with_ws_uri(&ws);
            let reactor = runtime
                .block_on(Reactor::open(
                    config,
                    ClientOptions::default(),
                    durable.clone(),
                ))
                .expect("client");
            marks.push(Instant::now());
            let hash = instant_client::query_hash(&serde_json::from_str(&query).unwrap());
            let counted = runtime
                .block_on(durable.read(move |tx| {
                    let mut view = tx.peer_view(&hash)?.expect("the result");
                    tx.peer_count(&mut view)
                }))
                .expect("count");
            marks.push(Instant::now());
            assert_eq!(counted, expect["base"].as_u64().unwrap());
            for (stage, pair) in marks.windows(2).enumerate() {
                pieces[stage].push((pair[1] - pair[0]).as_nanos() as u64);
            }
            drop(reactor);
            drop(durable);
            drop(runtime);
            let _ = std::fs::remove_dir_all(&work);
        }
        println!("  what open is made of, {start}:");
        for (name, times) in PIECES.iter().zip(pieces.iter_mut()) {
            println!(
                "    {name:<30} median {:.3} ms, least {:.3}",
                median(times),
                least(times)
            );
        }
    }
}
