//! What one open, idle store holds in memory, and whether closing it gives
//! that back.
//!
//!   cargo run --release -p instant-ffi --example store_footprint -- <empty dir> [stores]
//!
//! Opens `stores` stores (16 unless named), each on a SQLite file of its
//! own in the directory, with the host owning the socket so that none is
//! opened and nothing is sent. Reads the process's footprint before any
//! store, with all of them open and idle, after each is closed, after each
//! is dropped, and once the stores' own threads have ended; then opens and
//! drops them three more times. Prints the figures and what one store
//! accounts for.
//!
//! The footprint is the kernel's (`ri_phys_footprint`, what Activity
//! Monitor calls Memory): pages the process has dirtied, compressed or
//! not. It moves in pages of 16 KiB, and an allocator keeps what it was
//! given, so memory given back at a close shows only in part: read the
//! figures of "open" for what a store costs, and those after it as a
//! floor on what a close returns.

use std::path::PathBuf;
use std::sync::Arc;

use instant_ffi::{FfiDurability, FfiMutationState, FfiOpenOptions, FfiSignals, FfiStore, FfiTransportMode};

struct Quiet;

impl FfiSignals for Quiet {
    fn query_changed(&self, _subscription: u64) {}
    fn connection_changed(&self) {}
    fn outbox_changed(&self, _unanswered: u64) {}
    fn mutation_changed(&self, _mutation_id: String, _state: FfiMutationState) {}
    fn host_open(&self, _connection: u64, _uri: String, _max_message_size: u64) {}
    fn host_wake(&self) {}
}

#[cfg(target_os = "macos")]
mod meter {
    /// `rusage_info_v4`, as `<sys/resource.h>` lays it out.
    #[repr(C)]
    #[derive(Default)]
    struct RusageInfoV4 {
        ri_uuid: [u8; 16],
        ri_user_time: u64,
        ri_system_time: u64,
        ri_pkg_idle_wkups: u64,
        ri_interrupt_wkups: u64,
        ri_pageins: u64,
        ri_wired_size: u64,
        ri_resident_size: u64,
        ri_phys_footprint: u64,
        rest: [u64; 27],
    }

    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut RusageInfoV4) -> i32;
        fn getpid() -> i32;
    }

    /// (footprint, resident), in bytes.
    pub fn memory() -> (u64, u64) {
        let mut info = RusageInfoV4::default();
        if unsafe { proc_pid_rusage(getpid(), 4, &mut info) } == 0 {
            (info.ri_phys_footprint, info.ri_resident_size)
        } else {
            (0, 0)
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod meter {
    pub fn memory() -> (u64, u64) {
        (0, 0)
    }
}

fn threads() -> usize {
    // The threads of this process, as `ps -M` lists them: one line each
    // after the header.
    std::process::Command::new("/bin/ps")
        .args(["-M", "-p", &std::process::id().to_string()])
        .output()
        .ok()
        .map_or(0, |out| String::from_utf8_lossy(&out.stdout).lines().count().saturating_sub(1))
}

fn say(what: &str, base: (u64, u64), stores: usize) -> (u64, u64) {
    let now = meter::memory();
    let over = now.0 as i64 - base.0 as i64;
    println!(
        "{what:<28} footprint {:>7.2} MB ({:+.2} MB, {:+.1} KB a store)  resident {:>7.2} MB  threads {}",
        now.0 as f64 / 1e6,
        over as f64 / 1e6,
        over as f64 / 1e3 / stores.max(1) as f64,
        now.1 as f64 / 1e6,
        threads(),
    );
    now
}

fn main() {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next().map(PathBuf::from) else {
        eprintln!("usage: store_footprint <empty dir> [stores]");
        std::process::exit(64);
    };
    let stores: usize = args.next().and_then(|n| n.parse().ok()).unwrap_or(16);
    std::fs::create_dir_all(&dir).expect("the directory");

    let base = meter::memory();
    let before = threads();
    say("before any store", base, stores);

    // Four times: memory a store let go of is the allocator's to give to
    // the next one, so what a later round adds over the first is what
    // closed and dropped stores never gave back, and a figure that goes on
    // rising round after round is a leak.
    for round in ["", " again", " a third time", " a fourth time"] {
        let mut open: Vec<Arc<FfiStore>> = Vec::with_capacity(stores);
        for n in 0..stores {
            let options = FfiOpenOptions {
                app_id: "footprint".to_owned(),
                ws_uri: "ws://127.0.0.1:9/runtime/session".to_owned(),
                sqlite_path: dir.join(format!("store-{n}.sqlite")).to_string_lossy().into_owned(),
                durability: FfiDurability::Normal,
                // The host owns the socket and never opens one: no connection.
                transport: FfiTransportMode::HostTransport,
                refresh_delta: true,
                emit_whole_result: false,
                refresh_token: None,
                runtime_threads: 0,
                reconnect_base_ms: 0,
                reconnect_max_ms: 0,
                socket_compression: true,
                local_answers: false,
                declared_attrs: None,
                retire_superseded_refusals: false,
            };
            open.push(FfiStore::open(options, Arc::new(Quiet)).expect("open a store"));
            if n == 0 && round.is_empty() {
                say("one store open", base, 1);
            }
        }
        say(&format!("all open{round}, idle"), base, stores);

        for store in &open {
            store.close();
        }
        say(&format!("all closed{round}"), base, stores);

        drop(open);
        say(&format!("all dropped{round}"), base, stores);

        // A store's own thread ends once its last handle is gone, and a drop
        // waits for nothing: look again when the threads are back to what
        // the process began with, or say that they never were.
        let since = std::time::Instant::now();
        while threads() > before && since.elapsed() < std::time::Duration::from_secs(20) {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        println!("threads back to {before} after {} ms: {}", since.elapsed().as_millis(), threads() <= before);
        say(&format!("dropped{round}, settled"), base, stores);
    }
}
