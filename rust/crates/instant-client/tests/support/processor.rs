//! How much of the processors a process had: the time its threads ran, and the
//! time they were ready to run and none was free.
//!
//! ```text
//!   a thread   waits for something ─▶ ready ─▶ runs ─▶ waits for something
//!                                     │        │
//!                                     ready    worked
//! ```
//!
//! A wait measured on a machine others are using is made of both, and only
//! the first is the code's. Both are added up over the process's threads, so
//! either can be longer than the wait itself.
//!
//! Counted by the kernel on Apple's systems (`proc_pid_rusage`); zero
//! elsewhere.

use std::time::Duration;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Processor {
    /// Its threads ran, in the process or in the kernel for it.
    pub(crate) worked: Duration,
    /// Its threads were ready to run and waited for a processor.
    pub(crate) ready: Duration,
}

impl Processor {
    pub(crate) fn since(&self, earlier: &Processor) -> Processor {
        Processor {
            worked: self.worked.saturating_sub(earlier.worked),
            ready: self.ready.saturating_sub(earlier.ready),
        }
    }
}

#[cfg(not(target_vendor = "apple"))]
pub(crate) fn so_far() -> Processor {
    Processor::default()
}

#[cfg(target_vendor = "apple")]
pub(crate) fn so_far() -> Processor {
    /// `struct rusage_info_v4`: sixteen bytes of an id, then these counts.
    const COUNTS: usize = 35;
    const USER: usize = 0;
    const SYSTEM: usize = 1;
    const RUNNABLE: usize = 34;
    const RUSAGE_INFO_V4: i32 = 4;
    #[repr(C)]
    struct Usage {
        id: [u8; 16],
        counts: [u64; COUNTS],
    }
    #[repr(C)]
    #[derive(Default)]
    struct Timebase {
        numer: u32,
        denom: u32,
    }
    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut Usage) -> i32;
        fn mach_timebase_info(info: *mut Timebase) -> i32;
    }
    let mut usage = Usage {
        id: [0; 16],
        counts: [0; COUNTS],
    };
    let mut base = Timebase::default();
    // SAFETY: both fill a buffer of the size and layout their headers give
    // (`sys/resource.h`, `mach/mach_time.h`), and keep no pointer to it.
    let filled = unsafe {
        proc_pid_rusage(std::process::id() as i32, RUSAGE_INFO_V4, &mut usage) == 0
            && mach_timebase_info(&mut base) == 0
    };
    if !filled || base.denom == 0 {
        return Processor::default();
    }
    // Counted in the machine's own ticks.
    let time = |ticks: u64| {
        Duration::from_nanos((u128::from(ticks) * u128::from(base.numer) / u128::from(base.denom)) as u64)
    };
    Processor {
        worked: time(usage.counts[USER] + usage.counts[SYSTEM]),
        ready: time(usage.counts[RUNNABLE]),
    }
}
