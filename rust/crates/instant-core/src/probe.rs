//! Counters that tests read to check that the cost of a step follows what
//! changed, not the size of what is held.
//!
//! A cost test that reads wall time passes on a fast machine and fails on a
//! slow or busy one. These count the work itself (how many times a row was
//! compared against the rows already kept), so the same test gives the
//! same number everywhere.
//!
//! The counters exist only in test builds of this crate and in builds with
//! the `test-counters` feature (which other crates' tests turn on). In any
//! other build the `count_*` functions are empty and compile away. Each
//! counter is per thread, so tests running side by side do not disturb each
//! other.

#[cfg(any(test, feature = "test-counters"))]
mod counters {
    use std::cell::Cell;

    thread_local! {
        pub(super) static DEDUP_PROBES: Cell<u64> = const { Cell::new(0) };
    }
}

/// One row was checked against the rows a query already kept.
#[inline(always)]
pub(crate) fn count_dedup_probe() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::DEDUP_PROBES.with(|c| c.set(c.get() + 1));
}

/// How many duplicate checks this thread has made since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn dedup_probes() -> u64 {
    counters::DEDUP_PROBES.with(|c| c.get())
}

/// Set this thread's counters back to zero.
#[cfg(any(test, feature = "test-counters"))]
pub fn reset() {
    counters::DEDUP_PROBES.with(|c| c.set(0));
}
