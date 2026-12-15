//! What a run counts beside time: heap allocations made by the client's
//! threads (the fixture player's thread is left out), instructions retired,
//! and the process's memory.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static ENABLED: AtomicBool = AtomicBool::new(false);
static COUNT: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// True on the fixture player's thread: its allocations are not the client's.
    static EXCLUDED: Cell<bool> = const { Cell::new(false) };
}

/// The system allocator, counting calls and bytes while a live-line run is on.
/// Off (one relaxed load per call) for the other suites of this binary.
pub struct CountingAllocator;

#[inline]
fn note(size: usize) {
    if ENABLED.load(Ordering::Relaxed) && !EXCLUDED.try_with(Cell::get).unwrap_or(true) {
        COUNT.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(size as u64, Ordering::Relaxed);
    }
}

// SAFETY: every call is forwarded unchanged to the system allocator; the
// counters are atomics and the thread-local is a `Cell<bool>` with a constant
// initializer, so counting never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        System.realloc(ptr, layout, new_size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

pub fn enable_counting() {
    ENABLED.store(true, Ordering::Relaxed);
}

/// Leaves this thread's allocations out of the count, for good.
pub fn exclude_this_thread() {
    EXCLUDED.with(|flag| flag.set(true));
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Counters {
    pub allocations: u64,
    pub allocated_bytes: u64,
    /// Instructions retired by the whole process, 0 where the platform gives none.
    pub instructions: u64,
}

impl Counters {
    pub fn since(&self, earlier: &Counters) -> Counters {
        Counters {
            allocations: self.allocations.saturating_sub(earlier.allocations),
            allocated_bytes: self.allocated_bytes.saturating_sub(earlier.allocated_bytes),
            instructions: self.instructions.saturating_sub(earlier.instructions),
        }
    }
}

pub fn counters() -> Counters {
    Counters {
        allocations: COUNT.load(Ordering::Relaxed),
        allocated_bytes: BYTES.load(Ordering::Relaxed),
        instructions: process().instructions,
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessStats {
    /// The memory the system charges to this process now (`phys_footprint`).
    pub footprint_bytes: u64,
    /// The largest that figure has been since the process started.
    pub footprint_peak_bytes: u64,
    /// The largest resident set since the process started.
    pub resident_peak_bytes: u64,
    pub instructions: u64,
}

#[cfg(target_os = "macos")]
pub fn process() -> ProcessStats {
    // SAFETY: both calls fill a zeroed, correctly sized struct that this
    // function owns, for this process.
    unsafe {
        let mut info: libc::rusage_info_v4 = std::mem::zeroed();
        let ok = libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            &mut info as *mut libc::rusage_info_v4 as *mut libc::rusage_info_t,
        ) == 0;
        let mut usage: libc::rusage = std::mem::zeroed();
        let resident = if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            usage.ru_maxrss as u64
        } else {
            0
        };
        if !ok {
            return ProcessStats {
                resident_peak_bytes: resident,
                ..ProcessStats::default()
            };
        }
        ProcessStats {
            footprint_bytes: info.ri_phys_footprint,
            footprint_peak_bytes: info.ri_lifetime_max_phys_footprint,
            resident_peak_bytes: resident,
            instructions: info.ri_instructions,
        }
    }
}

#[cfg(not(target_os = "macos"))]
pub fn process() -> ProcessStats {
    ProcessStats::default()
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Machine {
    pub model: String,
    pub cores: u64,
    pub os: String,
    #[serde(rename = "load1m")]
    pub load_1m: f64,
}

pub fn machine() -> Machine {
    let sysctl = |name: &str| {
        std::process::Command::new("sysctl")
            .args(["-n", name])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    };
    let mut load = [0f64; 1];
    // SAFETY: `load` has room for the one sample asked for.
    let got = unsafe { libc::getloadavg(load.as_mut_ptr(), 1) };
    Machine {
        model: sysctl("hw.model"),
        cores: sysctl("hw.ncpu").parse().unwrap_or(0),
        os: sysctl("kern.osproductversion"),
        load_1m: if got == 1 { (load[0] * 100.0).round() / 100.0 } else { 0.0 },
    }
}
