//! How long a launch with no server takes to hold a trusted peer's rows.
//!
//! ```text
//!   a store on disk: one result of 25,000 entities (some megabytes)
//!   a frame from a peer: 5,000 entities, 4,000 new and 1,000 changed
//!
//!   timed, from nothing open:
//!     open the store ─▶ check the frame ─▶ keep it ─▶ read through it
//!                                                     (the count, a row the
//!                                                      result held, a row the
//!                                                      frame brought, the 50
//!                                                      newest rows)
//! ```
//!
//! Three ways of keeping the frame are timed against each other, each from
//! its own fresh copy of the store, opened anew:
//!
//! - `segment`: the frame kept as one value and read where it lies
//!   (`Tx::apply_peer_delta`); `segment, read first`: the same frame read
//!   through the moment it is checked and kept after (`PeerView::lay_over`,
//!   `Tx::keep_peer_deltas`), where `readable` is when the rows had been
//!   read; and `segment, next launch`: the launch after, which reads the
//!   frame back and checks it again;
//! - `rows`: each of its rows written as a row of the result, as a change
//!   from the server is (`Tx::patch_query`), then read from the table;
//! - `rows+load`: the same, and then the whole result read and decoded into
//!   memory, which is what a subscription does at launch today.
//!
//! and four smaller things, to say what the machine and SQLite cost with no
//! rows at all: opening the store, one small commit, checking the frame, and
//! writing the frame's bytes to a plain file.
//!
//! Every number is of this process, between two readings of the system's
//! own counters: wall time, CPU time (user and system), instructions,
//! allocations (every `malloc` in the process, SQLite's too), and the bytes
//! the process asked the disk to write. The first run in the process also
//! pays for code not yet in memory, and is reported by itself.
//!
//! Each run's copy of the store is a file the system has never read (on
//! APFS a copy is a clone, and shares no pages in memory with the file it
//! was made from), so its first read of each page goes to the disk: the
//! state of a launch after the machine started. And each run starts with
//! the disk at rest: the run before it ended with a commit and a close,
//! and whatever of those is still on its way to the disk would be in the
//! way of this run's first reads. `--back-to-back` leaves that wait out,
//! to see what it hides: on a Mac with the system's SQLite, which only
//! starts its last flush, the same launch then took about twice as long.
//!
//! ```sh
//! cargo run --release -p instant-client --example trusted_peer_startup_bench -- \
//!     --base 25000 --delta 5000 --runs 31 --durability normal
//! ```
//!
//! `--json` prints one object, for a report to read.
//!
//! `--emit <folder>` times nothing: it writes the seeded store as an app's
//! store is (bound to `--app` on the server of `--ws`, the result under the
//! name the client gives the query `{"lines":{}}`), once with no log beside
//! it and once with one, the frame, and what a read through the frame must
//! return. A host in another language times the same launch from those.

use instant_client::persist::{
    Durability, OpenOptions, PeerDeltaBuilder, PeerSegment, QueryMeta, Store,
};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::CompactStore;
use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

// ---------------------------------------------------------------------------
// The system's counters
// ---------------------------------------------------------------------------

mod meter {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
    static ALLOCATED: AtomicU64 = AtomicU64::new(0);

    /// One reading. Every field only grows.
    #[derive(Debug, Clone, Copy, Default)]
    pub struct Reading {
        pub cpu_ns: u64,
        pub instructions: u64,
        pub allocations: u64,
        pub allocated_bytes: u64,
        pub written_bytes: u64,
    }

    impl Reading {
        pub fn since(self, earlier: Reading) -> Reading {
            Reading {
                cpu_ns: self.cpu_ns - earlier.cpu_ns,
                instructions: self.instructions - earlier.instructions,
                allocations: self.allocations - earlier.allocations,
                allocated_bytes: self.allocated_bytes - earlier.allocated_bytes,
                written_bytes: self.written_bytes - earlier.written_bytes,
            }
        }
    }

    #[cfg(target_os = "macos")]
    mod system {
        use super::{ALLOCATED, ALLOCATIONS};
        use std::ffi::{c_char, c_void};
        use std::sync::atomic::Ordering::Relaxed;

        type Logger = unsafe extern "C" fn(u32, usize, usize, usize, usize, u32);

        extern "C" {
            fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
            fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut c_void) -> i32;
            fn getpid() -> i32;
            fn mach_timebase_info(info: *mut [u32; 2]) -> i32;
        }

        const ALLOCATE: u32 = 2;
        const DEALLOCATE: u32 = 4;
        const HAS_ZONE: u32 = 8;

        /// Called inside `malloc`, on the thread that allocates: two adds,
        /// nothing that could allocate.
        unsafe extern "C" fn count(kind: u32, a1: usize, a2: usize, a3: usize, _r: usize, _s: u32) {
            if kind & ALLOCATE != 0 {
                // With a zone the first argument is the zone. A plain
                // allocation gives its size next; one that also frees (a
                // `realloc`) gives the old address next and the size after.
                let size = match (kind & HAS_ZONE != 0, kind & DEALLOCATE != 0) {
                    (true, true) => a3,
                    (true, false) | (false, true) => a2,
                    (false, false) => a1,
                };
                ALLOCATIONS.fetch_add(1, Relaxed);
                ALLOCATED.fetch_add(size as u64, Relaxed);
            }
        }

        /// Have the system's allocator tell us of every allocation: its
        /// `malloc_logger` is a place for one function, read on each call.
        pub fn count_allocations() {
            const RTLD_DEFAULT: isize = -2;
            let slot = unsafe {
                dlsym(RTLD_DEFAULT as *mut c_void, c"malloc_logger".as_ptr()) as *mut Option<Logger>
            };
            if !slot.is_null() {
                unsafe { slot.write(Some(count)) };
            }
        }

        /// `rusage_info_v4`: an id of 16 bytes, then 35 numbers of 8.
        #[repr(C)]
        struct Usage {
            uuid: [u8; 16],
            numbers: [u64; 35],
        }

        const USER_TIME: usize = 0;
        const SYSTEM_TIME: usize = 1;
        const LOGICAL_WRITES: usize = 27;
        const INSTRUCTIONS: usize = 29;

        pub fn read() -> (u64, u64, u64) {
            let mut usage = Usage {
                uuid: [0; 16],
                numbers: [0; 35],
            };
            let mut timebase = [1u32, 1u32];
            let read = unsafe {
                mach_timebase_info(&mut timebase);
                proc_pid_rusage(getpid(), 4, (&mut usage as *mut Usage).cast())
            };
            if read != 0 {
                return (0, 0, 0);
            }
            let ticks = usage.numbers[USER_TIME] + usage.numbers[SYSTEM_TIME];
            let cpu_ns = (u128::from(ticks) * u128::from(timebase[0])
                / u128::from(timebase[1].max(1))) as u64;
            (
                cpu_ns,
                usage.numbers[INSTRUCTIONS],
                usage.numbers[LOGICAL_WRITES],
            )
        }
    }

    #[cfg(not(target_os = "macos"))]
    mod system {
        pub fn count_allocations() {}
        pub fn read() -> (u64, u64, u64) {
            (0, 0, 0)
        }
    }

    pub fn start() {
        system::count_allocations();
    }

    /// Whether this system gives the counters at all.
    pub fn works() -> bool {
        read().instructions > 0
    }

    pub fn read() -> Reading {
        let (cpu_ns, instructions, written_bytes) = system::read();
        Reading {
            cpu_ns,
            instructions,
            allocations: ALLOCATIONS.load(Relaxed),
            allocated_bytes: ALLOCATED.load(Relaxed),
            written_bytes,
        }
    }
}

// ---------------------------------------------------------------------------
// The rows
// ---------------------------------------------------------------------------

const HASH: &str = "bench-lines";
const BASE_VERSION: i64 = 100;

/// The four attributes of a row: an id, a line of text, a number, a time.
fn attribute(n: u8) -> [u8; 16] {
    let mut id = [0xA0u8; 16];
    id[15] = n;
    id
}

fn uuid_text(id: &[u8; 16]) -> String {
    let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn catalog() -> AttrsStore {
    let labels = ["id", "text", "n", "at"];
    let attrs: HashMap<String, InstantDBAttr> = (0..4u8)
        .map(|n| {
            let id = uuid_text(&attribute(n));
            let attr: InstantDBAttr = serde_json::from_value(serde_json::json!({
                "id": id,
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": [uuid_text(&attribute(0x10 + n)), "lines", labels[n as usize]],
                "unique?": n == 0,
                "index?": n == 0,
            }))
            .expect("an attribute");
            (id, attr)
        })
        .collect();
    AttrsStore::new(attrs, None)
}

/// Entity `n`'s id as its row's key: ids rise with `n`, as ids made in the
/// order of time do.
fn key(n: u64) -> [u8; 17] {
    let mut key = [0u8; 17];
    key[0] = 0x01;
    key[1..9].copy_from_slice(&0x0190_0000_0000_0000u64.to_be_bytes());
    key[9..17].copy_from_slice(&n.to_be_bytes());
    key
}

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_int(out: &mut Vec<u8>, i: i64) {
    out.push(0x03);
    put_varint(out, ((i << 1) ^ (i >> 63)) as u64);
}

/// Entity `n` at `revision`, as the store's codec writes an entity: four
/// triples, one of them a line of text of some 150 bytes.
fn data(n: u64, revision: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(280);
    let time = 1_700_000_000_000i64 + n as i64;
    let triple = |out: &mut Vec<u8>, attr: u8, value: &dyn Fn(&mut Vec<u8>)| {
        out.push(0x01);
        out.extend_from_slice(&attribute(attr));
        value(out);
        put_int(out, time);
    };
    out.push(0x01);
    put_varint(&mut out, 4);
    triple(&mut out, 0, &|out| out.extend_from_slice(&key(n)));
    triple(&mut out, 1, &|out| {
        let text = format!(
            "line {n:06} rev {revision}: the quick brown fox jumps over the lazy dog, and then says what it saw \
             on the way there, word after word, to whoever is still listening at the end of it"
        );
        out.push(0x02);
        put_varint(out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
    });
    triple(&mut out, 2, &|out| put_int(out, n as i64 * 7 + i64::from(revision)));
    triple(&mut out, 3, &|out| {
        out.push(0x04);
        out.extend_from_slice(&(n as f64 * 0.25).to_bits().to_le_bytes());
    });
    out
}

fn open(path: &Path, durability: Durability) -> Store {
    Store::open(
        path,
        OpenOptions {
            durability,
            ..OpenOptions::default()
        },
    )
    .expect("open the store")
}

/// A store holding one result of `base` entities under `hash`, closed.
fn seed(path: &Path, hash: &str, base: u64, durability: Durability) {
    let mut store = open(path, durability);
    let rows: Vec<([u8; 17], Vec<u8>)> = (0..base).map(|n| (key(n), data(n, 0))).collect();
    store
        .write(|tx| {
            tx.save_query(
                hash,
                &QueryMeta {
                    query: r#"{"lines":{}}"#.to_string(),
                    version: Some(BASE_VERSION),
                    processed_tx_id: Some(1),
                    whole_tx_id: None,
                    page_info: None,
                    aggregate: None,
                },
                rows.iter().map(|(e, data)| (&e[..], &data[..])),
            )
        })
        .expect("seed the result");
    // Closing the only connection moves the log into the file: the copy
    // each run starts from is that one file.
    drop(store);
}

/// Which rows a peer's delta holds: `delta` of them, four in five new (the
/// newest ids) and the rest changes spread over what the result held.
fn delta_rows(base: u64, delta: u64) -> Vec<(u64, bool)> {
    let changed = delta / 5;
    let added = delta - changed;
    let step = (base / changed.max(1)).max(1);
    let mut rows: Vec<(u64, bool)> = (0..changed).map(|i| ((i * step) % base, false)).collect();
    rows.sort_unstable();
    rows.dedup();
    rows.extend((base..base + added).map(|n| (n, true)));
    rows
}

fn frame(base: u64, delta: u64) -> Vec<u8> {
    let mut builder = PeerDeltaBuilder::new(BASE_VERSION, BASE_VERSION + 1);
    for (n, new) in delta_rows(base, delta) {
        builder.upsert(&key(n), &data(n, 1), new);
    }
    builder.build().expect("build the frame")
}

// ---------------------------------------------------------------------------
// What is timed
// ---------------------------------------------------------------------------

/// What a run read back, to check it against what was put in.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    rows: u64,
    held: Option<Vec<u8>>,
    brought: Option<Vec<u8>>,
    newest: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Cost {
    wall_ns: u64,
    use_of: meter::Reading,
    /// Where the wall time went, in the order of the stages.
    stages_ns: [u64; 4],
    /// And the instructions: these do not move with what else the machine
    /// is doing.
    stages_instructions: [u64; 4],
    /// When the rows could first be read, from the start: the whole run for
    /// a way that keeps the frame before it reads.
    readable_ns: u64,
}

const STAGES: [&str; 4] = ["open", "check", "keep", "read"];

struct Clock {
    started: Instant,
    last: Instant,
    reading: meter::Reading,
    last_instructions: u64,
    stages_ns: [u64; 4],
    stages_instructions: [u64; 4],
    readable_ns: Option<u64>,
}

impl Clock {
    fn start() -> Clock {
        let reading = meter::read();
        let now = Instant::now();
        Clock {
            started: now,
            last: now,
            reading,
            last_instructions: reading.instructions,
            stages_ns: [0; 4],
            stages_instructions: [0; 4],
            readable_ns: None,
        }
    }

    fn stage(&mut self, at: usize) {
        let now = Instant::now();
        self.stages_ns[at] += (now - self.last).as_nanos() as u64;
        let instructions = meter::read().instructions;
        self.stages_instructions[at] += instructions.saturating_sub(self.last_instructions);
        self.last_instructions = instructions;
        // Reading the counter is not part of the next stage.
        self.last = Instant::now();
    }

    /// The rows have been read, and something is still to be done.
    fn readable(&mut self) {
        self.readable_ns = Some(self.started.elapsed().as_nanos() as u64);
    }

    fn stop(self) -> Cost {
        let wall_ns = self.started.elapsed().as_nanos() as u64;
        Cost {
            wall_ns,
            readable_ns: self.readable_ns.unwrap_or(wall_ns),
            use_of: meter::read().since(self.reading),
            stages_ns: self.stages_ns,
            stages_instructions: self.stages_instructions,
        }
    }
}

struct Case<'a> {
    path: &'a Path,
    frame: &'a [u8],
    durability: Durability,
    held: &'a [u8],
    brought: &'a [u8],
}

/// The frame kept as one value and read where it lies.
fn segment(case: &Case<'_>) -> (Cost, Seen) {
    // The frame as a peer's bytes arrive: in a buffer of its own, which is
    // handed over and not copied.
    let arrived = case.frame.to_vec();
    let mut clock = Clock::start();
    let mut store = open(case.path, case.durability);
    clock.stage(0);
    let segment = PeerSegment::parse(arrived).expect("a good frame");
    clock.stage(1);
    let mut view = store
        .write(|tx| {
            let mut view = tx.peer_view(HASH)?.expect("the seeded result");
            tx.apply_peer_delta(&mut view, &segment)?;
            Ok(view)
        })
        .expect("keep the frame");
    clock.stage(2);
    let seen = store
        .read(|tx| {
            Ok(Seen {
                rows: tx.peer_count(&mut view)?,
                held: tx.peer_get(&view, case.held)?,
                brought: tx.peer_get(&view, case.brought)?,
                newest: tx
                    .peer_newest(&view, 50)?
                    .into_iter()
                    .map(|(e, _)| e)
                    .collect(),
            })
        })
        .expect("read through the frame");
    clock.stage(3);
    (clock.stop(), seen)
}

/// The frame read through the moment it is checked, and kept after: what a
/// launch does that shows rows before it has paid for a commit. `readable`
/// is where the rows have been read; the run ends when the frame is kept.
fn read_first(case: &Case<'_>) -> (Cost, Seen) {
    let arrived = case.frame.to_vec();
    let mut clock = Clock::start();
    let mut store = open(case.path, case.durability);
    clock.stage(0);
    let segment = PeerSegment::parse(arrived).expect("a good frame");
    clock.stage(1);
    let (mut view, seen) = store
        .read(|tx| {
            let mut view = tx.peer_view(HASH)?.expect("the seeded result");
            view.lay_over(&segment)?;
            let seen = Seen {
                rows: tx.peer_count(&mut view)?,
                held: tx.peer_get(&view, case.held)?,
                brought: tx.peer_get(&view, case.brought)?,
                newest: tx
                    .peer_newest(&view, 50)?
                    .into_iter()
                    .map(|(e, _)| e)
                    .collect(),
            };
            Ok((view, seen))
        })
        .expect("read through the frame");
    clock.stage(3);
    clock.readable();
    store
        .write(|tx| tx.keep_peer_deltas(&mut view))
        .expect("keep the frame");
    clock.stage(2);
    (clock.stop(), seen)
}

/// The launch after the one that took the frame: the store is opened, the
/// frame is read back and checked, and the same rows are read through it.
/// Its stages are `open`, `check` (the frame read back and checked) and
/// `read`.
fn relaunch(case: &Case<'_>) -> (Cost, Seen) {
    {
        let mut store = open(case.path, case.durability);
        let segment = PeerSegment::parse(case.frame).expect("a good frame");
        store
            .write(|tx| {
                let mut view = tx.peer_view(HASH)?.expect("the seeded result");
                tx.apply_peer_delta(&mut view, &segment)
            })
            .expect("keep the frame");
    }
    let mut clock = Clock::start();
    let mut store = open(case.path, case.durability);
    clock.stage(0);
    let mut view = store
        .read(|tx| Ok(tx.peer_view(HASH)?.expect("the seeded result")))
        .expect("read the frame back");
    clock.stage(1);
    let seen = store
        .read(|tx| {
            Ok(Seen {
                rows: tx.peer_count(&mut view)?,
                held: tx.peer_get(&view, case.held)?,
                brought: tx.peer_get(&view, case.brought)?,
                newest: tx
                    .peer_newest(&view, 50)?
                    .into_iter()
                    .map(|(e, _)| e)
                    .collect(),
            })
        })
        .expect("read through the frame");
    clock.stage(3);
    (clock.stop(), seen)
}

/// Each row of the frame written as a row of the result; `load` then reads
/// and decodes the whole result, as a subscription does at launch.
fn rows(case: &Case<'_>, load: bool, attrs: &AttrsStore) -> (Cost, Seen) {
    let arrived = case.frame.to_vec();
    let mut clock = Clock::start();
    let mut store = open(case.path, case.durability);
    clock.stage(0);
    let segment = PeerSegment::parse(arrived).expect("a good frame");
    clock.stage(1);
    store
        .write(|tx| {
            tx.patch_query(
                HASH,
                Some(segment.version()),
                Some(2),
                std::iter::empty(),
                (0..segment.len()).map(|i| (segment.id(i), segment.data(i))),
            )
        })
        .expect("write the rows");
    clock.stage(2);
    let seen = store
        .read(|tx| {
            let mut view = tx.peer_view(HASH)?.expect("the seeded result");
            let seen = Seen {
                rows: tx.peer_count(&mut view)?,
                held: tx.peer_get(&view, case.held)?,
                brought: tx.peer_get(&view, case.brought)?,
                newest: tx
                    .peer_newest(&view, 50)?
                    .into_iter()
                    .map(|(e, _)| e)
                    .collect(),
            };
            if load {
                let (_, held) = tx.load_query(HASH)?.expect("the seeded result");
                let mut memory = CompactStore::new();
                let loaded = held.load_into(&mut memory, attrs);
                assert!(loaded.whole(), "every stored row is one the codec reads");
                assert_eq!(held.len() as u64, seen.rows);
                std::hint::black_box(&memory);
            }
            Ok(seen)
        })
        .expect("read the rows");
    clock.stage(3);
    (clock.stop(), seen)
}

/// Opening the store and nothing else.
fn open_only(case: &Case<'_>) -> Cost {
    let mut clock = Clock::start();
    let store = open(case.path, case.durability);
    clock.stage(0);
    std::hint::black_box(&store);
    clock.stop()
}

/// Opening the store and one commit of one small row.
fn one_commit(case: &Case<'_>) -> Cost {
    let mut clock = Clock::start();
    let mut store = open(case.path, case.durability);
    clock.stage(0);
    store
        .write(|tx| tx.save_fence("bench", "1"))
        .expect("one small commit");
    clock.stage(2);
    clock.stop()
}

/// Checking the frame and nothing else: no store.
fn check_only(case: &Case<'_>) -> Cost {
    let arrived = case.frame.to_vec();
    let mut clock = Clock::start();
    let segment = PeerSegment::parse(arrived).expect("a good frame");
    clock.stage(1);
    std::hint::black_box(&segment);
    clock.stop()
}

/// The frame's bytes written to a plain file beside the store, not synced:
/// what the disk's part of keeping it costs with no SQLite.
fn plain_file(case: &Case<'_>) -> Cost {
    let beside = case.path.with_extension("frame");
    let mut clock = Clock::start();
    let mut file = std::fs::File::create(&beside).expect("a file beside the store");
    file.write_all(case.frame).expect("write the frame");
    drop(file);
    clock.stage(2);
    clock.stop()
}

// ---------------------------------------------------------------------------
// Running and reporting
// ---------------------------------------------------------------------------

struct Options {
    base: u64,
    delta: u64,
    runs: usize,
    durability: Durability,
    dir: PathBuf,
    json: bool,
    /// The store starts with a log beside it that holds a commit: how a
    /// process that was stopped, not closed, leaves it.
    log: bool,
    /// Run this way alone, for a profiler to look at.
    only: Option<String>,
    /// Time nothing: write the store, the frame and what to expect here.
    emit: Option<PathBuf>,
    /// The app and the server an emitted store is bound to.
    app: String,
    ws: String,
    /// Start each run with nothing of the run before it still on its way to
    /// the disk. `--back-to-back` turns it off.
    settle: bool,
}

fn options() -> Options {
    let mut options = Options {
        base: 25_000,
        delta: 5_000,
        runs: 31,
        durability: Durability::Normal,
        dir: std::env::temp_dir().join(format!("trusted-peer-bench-{}", std::process::id())),
        json: false,
        log: false,
        only: None,
        emit: None,
        app: "bench-app".to_string(),
        ws: "ws://127.0.0.1:9/runtime/session".to_string(),
        settle: true,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().unwrap_or_else(|| panic!("{arg} takes a value"));
        match arg.as_str() {
            "--base" => options.base = value().parse().expect("--base takes a number"),
            "--delta" => options.delta = value().parse().expect("--delta takes a number"),
            "--runs" => options.runs = value().parse().expect("--runs takes a number"),
            "--dir" => options.dir = PathBuf::from(value()),
            "--durability" => {
                options.durability = match value().as_str() {
                    "full" => Durability::Full,
                    "normal" => Durability::Normal,
                    other => panic!("--durability is full or normal, not {other}"),
                }
            }
            "--json" => options.json = true,
            "--only" => options.only = Some(value()),
            "--emit" => options.emit = Some(PathBuf::from(value())),
            "--app" => options.app = value(),
            "--ws" => options.ws = value(),
            "--back-to-back" => options.settle = false,
            "--log" => {
                options.log = match value().as_str() {
                    "present" => true,
                    "absent" => false,
                    other => panic!("--log is present or absent, not {other}"),
                }
            }
            other => panic!("unknown argument {other}"),
        }
    }
    assert!(options.runs >= 1 && options.delta >= 5 && options.base >= options.delta);
    options
}

/// Wait until the disk holds everything the run before this one wrote.
///
/// A run ends with a commit and a close, and the next run's first reads are
/// of a copy the system has never read: they go to the disk. Whatever the
/// last run left on its way there is in their way, and a launch is not
/// preceded by another launch's close. (How much depends on the SQLite: one
/// that waits for its last flush leaves nothing behind it, one that only
/// starts the flush does.)
fn settle(dir: &Path) {
    let file = dir.join("settle");
    std::fs::write(&file, b"0").expect("a file to flush");
    // On an Apple platform this waits for the drive itself (F_FULLFSYNC).
    std::fs::File::open(&file)
        .and_then(|file| file.sync_all())
        .expect("flush");
}

/// A fresh copy of the seeded store, its log and all: each run starts from
/// the same bytes and opens them anew.
fn fresh(seeded: &Path, dir: &Path, name: &str, run: usize) -> PathBuf {
    let path = dir.join(format!("{name}-{run}.sqlite"));
    std::fs::copy(seeded, &path).expect("copy the seeded store");
    let log = seeded.with_extension("sqlite-wal");
    if log.exists() {
        std::fs::copy(log, path.with_extension("sqlite-wal")).expect("copy the seeded log");
    }
    path
}

/// The seeded store as a process that was stopped leaves it: one more
/// commit made, and the file and its log copied while the connection that
/// made it is still open, so nothing has moved the log into the file.
fn left_running(seeded: &Path, durability: Durability) -> PathBuf {
    let stopped = seeded.with_file_name("stopped.sqlite");
    for end in ["sqlite", "sqlite-wal", "sqlite-shm"] {
        let _ = std::fs::remove_file(stopped.with_extension(end));
    }
    let mut store = open(seeded, durability);
    store
        .write(|tx| tx.save_fence("bench", "0"))
        .expect("one commit in the log");
    std::fs::copy(seeded, &stopped).expect("copy the store");
    std::fs::copy(
        seeded.with_extension("sqlite-wal"),
        stopped.with_extension("sqlite-wal"),
    )
    .expect("copy its log");
    drop(store);
    stopped
}

fn median(mut values: Vec<u64>) -> u64 {
    values.sort_unstable();
    values[values.len() / 2]
}

struct Summary {
    name: &'static str,
    first: Cost,
    /// Of the runs after the first.
    median: Cost,
    least_wall_ns: u64,
    most_wall_ns: u64,
}

fn summarize(name: &'static str, costs: &[Cost]) -> Summary {
    let first = costs[0];
    let rest = if costs.len() > 1 { &costs[1..] } else { costs };
    let of = |pick: &dyn Fn(&Cost) -> u64| median(rest.iter().map(pick).collect());
    let mut stages_ns = [0u64; 4];
    let mut stages_instructions = [0u64; 4];
    for at in 0..4 {
        stages_ns[at] = of(&|c| c.stages_ns[at]);
        stages_instructions[at] = of(&|c| c.stages_instructions[at]);
    }
    Summary {
        name,
        first,
        median: Cost {
            wall_ns: of(&|c| c.wall_ns),
            use_of: meter::Reading {
                cpu_ns: of(&|c| c.use_of.cpu_ns),
                instructions: of(&|c| c.use_of.instructions),
                allocations: of(&|c| c.use_of.allocations),
                allocated_bytes: of(&|c| c.use_of.allocated_bytes),
                written_bytes: of(&|c| c.use_of.written_bytes),
            },
            stages_ns,
            stages_instructions,
            readable_ns: of(&|c| c.readable_ns),
        },
        least_wall_ns: rest.iter().map(|c| c.wall_ns).min().unwrap(),
        most_wall_ns: rest.iter().map(|c| c.wall_ns).max().unwrap(),
    }
}

fn ms(ns: u64) -> String {
    format!("{:.3}", ns as f64 / 1e6)
}

/// What a read through the frame must return, and the two rows it asks
/// for: one the result held that the frame does not name, and the newest
/// the frame brought.
fn expected(options: &Options) -> (Seen, [u8; 17], [u8; 17]) {
    let changed = delta_rows(options.base, options.delta);
    let untouched = (0..options.base)
        .find(|n| changed.binary_search(&(*n, false)).is_err())
        .expect("a row the frame does not name");
    let newest_row = options.base + (options.delta - options.delta / 5) - 1;
    let added = changed.iter().filter(|(_, new)| *new).count() as u64;
    let seen = Seen {
        rows: options.base + added,
        held: Some(data(untouched, 0)),
        brought: Some(data(newest_row, 1)),
        newest: (0..50).map(|i| key(newest_row - i).to_vec()).collect(),
    };
    (seen, key(untouched), key(newest_row))
}

/// `--emit`: the store, the frame and what to expect, for a host in another
/// language to time the same launch from.
fn emit(dir: &Path, options: &Options) {
    let query = serde_json::json!({"lines": {}});
    let hash = instant_client::query_hash(&query);
    let origin = instant_client::ConnectionConfig::anonymous(&options.app)
        .with_ws_uri(&options.ws)
        .api_uri();
    for log in [false, true] {
        let folder = dir.join(if log { "log-present" } else { "log-absent" });
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).expect("a folder for the store");
        let seeded = folder.join("seeded.sqlite");
        seed(&seeded, &hash, options.base, options.durability);
        open(&seeded, options.durability)
            .bind(&options.app, &origin)
            .expect("bind the store to its app");
        let from = if log {
            left_running(&seeded, options.durability)
        } else {
            seeded.clone()
        };
        std::fs::copy(&from, folder.join("store.sqlite")).expect("copy the store");
        if log {
            std::fs::copy(
                from.with_extension("sqlite-wal"),
                folder.join("store.sqlite-wal"),
            )
            .expect("copy its log");
        }
        for name in ["seeded", "stopped"] {
            for end in ["sqlite", "sqlite-wal", "sqlite-shm"] {
                let _ = std::fs::remove_file(folder.join(name).with_extension(end));
            }
        }
    }
    let frame = frame(options.base, options.delta);
    std::fs::write(dir.join("frame.ipd"), &frame).expect("write the frame");
    let (seen, held, brought) = expected(options);
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let expect = serde_json::json!({
        "query": query.to_string(),
        "app": options.app,
        "ws": options.ws,
        "base": options.base,
        "delta": options.delta,
        "base_version": BASE_VERSION,
        "frame_bytes": frame.len(),
        "rows": seen.rows,
        "held": hex(&held),
        "held_data": hex(seen.held.as_deref().unwrap_or_default()),
        "brought": hex(&brought),
        "brought_data": hex(seen.brought.as_deref().unwrap_or_default()),
        "newest": seen.newest.iter().map(|e| hex(e)).collect::<Vec<_>>(),
    });
    std::fs::write(
        dir.join("expect.json"),
        serde_json::to_string_pretty(&expect).expect("JSON"),
    )
    .expect("write what to expect");
    println!(
        "a store of {} entities with and without a log, a frame of {} ({} bytes) and expect.json, in {}",
        options.base,
        options.delta,
        frame.len(),
        dir.display()
    );
}

fn main() {
    meter::start();
    let options = options();
    if let Some(dir) = &options.emit {
        emit(dir, &options);
        return;
    }
    std::fs::create_dir_all(&options.dir).expect("a folder for the stores");
    let seeded = options.dir.join("seeded.sqlite");
    for old in [&seeded, &seeded.with_extension("sqlite-wal"), &seeded.with_extension("sqlite-shm")] {
        let _ = std::fs::remove_file(old);
    }
    seed(&seeded, HASH, options.base, options.durability);
    let seeded_bytes = std::fs::metadata(&seeded).expect("the seeded store").len();
    let seeded = if options.log {
        left_running(&seeded, options.durability)
    } else {
        seeded
    };
    let frame = frame(options.base, options.delta);
    let attrs = catalog();

    // What every way of keeping the frame must read back.
    let (expected, held, brought) = expected(&options);
    let changed = delta_rows(options.base, options.delta);
    let (changed_row, _) = changed[0];
    let added = changed.iter().filter(|(_, new)| *new).count() as u64;

    let mut summaries: Vec<Summary> = Vec::new();
    type Run<'r> = &'r dyn Fn(&Case<'_>) -> (Cost, Option<Seen>);
    let ways: [(&'static str, Run<'_>); 9] = [
        ("segment", &|case| {
            let (cost, seen) = segment(case);
            (cost, Some(seen))
        }),
        ("segment, read first", &|case| {
            let (cost, seen) = read_first(case);
            (cost, Some(seen))
        }),
        ("segment, next launch", &|case| {
            let (cost, seen) = relaunch(case);
            (cost, Some(seen))
        }),
        ("rows", &|case| {
            let (cost, seen) = rows(case, false, &attrs);
            (cost, Some(seen))
        }),
        ("rows+load", &|case| {
            let (cost, seen) = rows(case, true, &attrs);
            (cost, Some(seen))
        }),
        ("floor: open", &|case| (open_only(case), None)),
        ("floor: open + 1 commit", &|case| (one_commit(case), None)),
        ("floor: check the frame", &|case| (check_only(case), None)),
        ("floor: frame to a file", &|case| (plain_file(case), None)),
    ];
    for (name, way) in ways {
        if options.only.as_deref().is_some_and(|only| only != name) {
            continue;
        }
        let mut costs = Vec::with_capacity(options.runs);
        for run in 0..options.runs {
            let path = fresh(&seeded, &options.dir, "run", run);
            let case = Case {
                path: &path,
                frame: &frame,
                durability: options.durability,
                held: &held,
                brought: &brought,
            };
            let (cost, seen) = way(&case);
            if let Some(seen) = seen {
                assert_eq!(seen.rows, expected.rows, "{name}: the count");
                assert_eq!(seen.held, expected.held, "{name}: a row the result held");
                assert_eq!(seen.brought, expected.brought, "{name}: a row the frame brought");
                assert_eq!(seen.newest, expected.newest, "{name}: the newest rows");
            }
            costs.push(cost);
            for end in ["sqlite", "sqlite-wal", "sqlite-shm", "frame"] {
                let _ = std::fs::remove_file(path.with_extension(end));
            }
            // The folder the store keeps a large frame in.
            let _ = std::fs::remove_dir_all(path.with_extension("sqlite-peer"));
            if options.settle {
                settle(&options.dir);
            }
        }
        summaries.push(summarize(name, &costs));
    }
    // A changed row reads as the frame has it, through the segment.
    {
        let path = fresh(&seeded, &options.dir, "check", 0);
        let mut store = open(&path, options.durability);
        let segment = PeerSegment::parse(&frame[..]).expect("a good frame");
        let seen = store
            .write(|tx| {
                let mut view = tx.peer_view(HASH)?.expect("the seeded result");
                tx.apply_peer_delta(&mut view, &segment)?;
                tx.peer_get(&view, &key(changed_row))
            })
            .expect("keep the frame");
        assert_eq!(seen, Some(data(changed_row, 1)), "a changed row is the frame's");
    }
    let _ = std::fs::remove_dir_all(&options.dir);

    if options.json {
        let rows: Vec<serde_json::Value> = summaries
            .iter()
            .map(|s| {
                let cost = |c: &Cost| {
                    serde_json::json!({
                        "wall_ms": c.wall_ns as f64 / 1e6,
                        "readable_ms": c.readable_ns as f64 / 1e6,
                        "cpu_ms": c.use_of.cpu_ns as f64 / 1e6,
                        "instructions": c.use_of.instructions,
                        "allocations": c.use_of.allocations,
                        "allocated_bytes": c.use_of.allocated_bytes,
                        "written_bytes": c.use_of.written_bytes,
                        "stages_ms": STAGES.iter().zip(c.stages_ns).map(|(name, ns)| (name.to_string(), ns as f64 / 1e6)).collect::<HashMap<_, _>>(),
                        "stages_instructions": STAGES.iter().zip(c.stages_instructions).map(|(name, n)| (name.to_string(), n)).collect::<HashMap<_, _>>(),
                    })
                };
                serde_json::json!({
                    "way": s.name,
                    "first_in_process": cost(&s.first),
                    "median_of_the_rest": cost(&s.median),
                    "least_wall_ms": s.least_wall_ns as f64 / 1e6,
                    "most_wall_ms": s.most_wall_ns as f64 / 1e6,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "base_rows": options.base,
                "delta_rows": options.delta,
                "delta_added": added,
                "runs": options.runs,
                "durability": format!("{:?}", options.durability),
                "log_at_start": if options.log { "present" } else { "absent" },
                "seeded_store_bytes": seeded_bytes,
                "frame_bytes": frame.len(),
                "counters": meter::works(),
                "ways": rows,
            })
        );
        return;
    }

    println!(
        "a result of {} entities ({} bytes of store), a frame of {} ({} new, {} bytes), {} runs each, durability {:?}, log at the start {}",
        options.base,
        seeded_bytes,
        options.delta,
        added,
        frame.len(),
        options.runs,
        options.durability,
        if options.log { "present" } else { "absent" }
    );
    if !meter::works() {
        println!("this system gives no CPU, instruction or write counters: those columns are 0");
    }
    println!(
        "{:<24} {:>9} {:>9} {:>9} {:>9} {:>9} {:>13} {:>8} {:>11} {:>11}   {:<31}   {}",
        "way", "first ms", "median", "least", "readable", "cpu ms", "instructions", "allocs", "alloc B", "written B", "open/check/keep/read ms", "the same, thousand instructions"
    );
    for s in &summaries {
        println!(
            "{:<24} {:>9} {:>9} {:>9} {:>9} {:>9} {:>13} {:>8} {:>11} {:>11}   {:<31}   {}",
            s.name,
            ms(s.first.wall_ns),
            ms(s.median.wall_ns),
            ms(s.least_wall_ns),
            ms(s.median.readable_ns),
            ms(s.median.use_of.cpu_ns),
            s.median.use_of.instructions,
            s.median.use_of.allocations,
            s.median.use_of.allocated_bytes,
            s.median.use_of.written_bytes,
            s.median
                .stages_ns
                .iter()
                .map(|ns| ms(*ns))
                .collect::<Vec<_>>()
                .join(" / "),
            s.median
                .stages_instructions
                .iter()
                .map(|n| (n / 1000).to_string())
                .collect::<Vec<_>>()
                .join(" / "),
        );
    }
}
