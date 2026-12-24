//! Counters that tests read to check that the cost of a step follows what
//! changed, not the size of what is held.
//!
//! A cost test that reads wall time passes on a fast machine and fails on a
//! slow or busy one. These count the work itself (how many times a row was
//! compared against the rows already kept, how many times a store or the
//! attribute catalog was copied whole, how many times a query was run, how many
//! times a link of a changed row was compared with another triple, how many
//! times an entity's triples were replaced), so the same test gives the same
//! number everywhere.
//!
//! The counters exist only in test builds of this crate and in builds with
//! the `test-counters` feature (which other crates' tests turn on). In any
//! other build the `count_*` functions are empty and compile away. Each
//! counter is per thread, so tests running side by side do not disturb each
//! other.

#[cfg(any(test, feature = "test-counters"))]
mod counters {
    use std::cell::{Cell, RefCell};

    thread_local! {
        pub(super) static DEDUP_PROBES: Cell<u64> = const { Cell::new(0) };
        pub(super) static STORE_COPIES: Cell<u64> = const { Cell::new(0) };
        pub(super) static CATALOG_COPIES: Cell<u64> = const { Cell::new(0) };
        pub(super) static QUERY_RUNS: Cell<u64> = const { Cell::new(0) };
        pub(super) static LINK_COMPARES: Cell<u64> = const { Cell::new(0) };
        pub(super) static ROW_SETS: Cell<u64> = const { Cell::new(0) };
        pub(super) static QUERY_RUN_HOOK: RefCell<Option<Box<dyn Fn()>>> =
            const { RefCell::new(None) };
    }
}

/// One row was checked against the rows a query already kept.
#[inline(always)]
pub(crate) fn count_dedup_probe() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::DEDUP_PROBES.with(|c| c.set(c.get() + 1));
}

/// One whole copy of a store's indexes was made.
#[inline(always)]
pub(crate) fn count_store_copy() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::STORE_COPIES.with(|c| c.set(c.get() + 1));
}

/// One whole copy of the attribute catalog was made.
#[inline(always)]
pub(crate) fn count_catalog_copy() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::CATALOG_COPIES.with(|c| c.set(c.get() + 1));
}

/// One query was run against a store. Calls the thread's hook, if a test
/// set one ([`set_query_run_hook`]).
#[inline(always)]
pub(crate) fn count_query_run() {
    #[cfg(any(test, feature = "test-counters"))]
    {
        counters::QUERY_RUNS.with(|c| c.set(c.get() + 1));
        counters::QUERY_RUN_HOOK.with(|h| {
            if let Some(hook) = h.borrow().as_ref() {
                hook();
            }
        });
    }
}

/// One link of a changed entity was compared with another triple, to find
/// whether the link went or came (the index of who points at whom).
#[inline(always)]
pub(crate) fn count_link_compare() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::LINK_COMPARES.with(|c| c.set(c.get() + 1));
}

/// One entity's triples were replaced in a store: each write step that
/// changes an entity does it once, and so does loading the entity.
#[inline(always)]
pub(crate) fn count_row_set() {
    #[cfg(any(test, feature = "test-counters"))]
    counters::ROW_SETS.with(|c| c.set(c.get() + 1));
}

/// How many duplicate checks this thread has made since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn dedup_probes() -> u64 {
    counters::DEDUP_PROBES.with(|c| c.get())
}

/// How many whole store copies this thread has made since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn store_copies() -> u64 {
    counters::STORE_COPIES.with(|c| c.get())
}

/// How many whole copies of the attribute catalog this thread has made since
/// [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn catalog_copies() -> u64 {
    counters::CATALOG_COPIES.with(|c| c.get())
}

/// How many queries this thread has run against a store since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn query_runs() -> u64 {
    counters::QUERY_RUNS.with(|c| c.get())
}

/// How many times this thread has compared a link of a changed entity with
/// another triple since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn link_compares() -> u64 {
    counters::LINK_COMPARES.with(|c| c.get())
}

/// How many times this thread has replaced an entity's triples in a store
/// since [`reset`].
#[cfg(any(test, feature = "test-counters"))]
pub fn row_sets() -> u64 {
    counters::ROW_SETS.with(|c| c.get())
}

/// Call `hook` on this thread each time a query starts to run, so a test can
/// look at the state of the world at that moment. `None` removes it.
#[cfg(any(test, feature = "test-counters"))]
pub fn set_query_run_hook(hook: Option<Box<dyn Fn()>>) {
    counters::QUERY_RUN_HOOK.with(|h| *h.borrow_mut() = hook);
}

/// Set this thread's counters back to zero.
#[cfg(any(test, feature = "test-counters"))]
pub fn reset() {
    counters::DEDUP_PROBES.with(|c| c.set(0));
    counters::STORE_COPIES.with(|c| c.set(0));
    counters::CATALOG_COPIES.with(|c| c.set(0));
    counters::QUERY_RUNS.with(|c| c.set(0));
    counters::LINK_COMPARES.with(|c| c.set(0));
    counters::ROW_SETS.with(|c| c.set(0));
}
