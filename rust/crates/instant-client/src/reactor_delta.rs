//! Refresh deltas in the reactor: one query's server result patched in place.
//!
//! This file is a child of the reactor's module so that it can reach a
//! query's store; everything about deltas the reactor does is here, and the
//! reactor calls [`apply`] from one place in its `refresh-ok` handling. That
//! one place serves both forms a `refresh-ok` arrives in: a parsed message,
//! and a frame whose rows stay in its text (`frames.rs` keeps a
//! computation's `instaql-delta` and its `version` as they arrived).
//!
//! The delta is read once into [`TriplesDelta`], the one such type in the
//! workspace, and handed to the query's compact store as it is.
//!
//! A delta may carry the result's new `page-info` and `aggregate`. The query
//! takes them, and keeps what it had when the delta carries none
//! (`reactor_paging.rs`): an ascending `last: N` tail whose newest row a
//! delta added has its end cursor moved by that same delta.
//!
//! The two layers stay apart. A delta changes the server's result for the
//! query (the confirmed base) and nothing else. The writes the server has not
//! passed yet are applied over that result afterwards, by the same recompute
//! that follows a whole result, so a local write is never folded into the
//! base and never lost to a patch.

use super::ReactorState;
use instant_core::delta::TriplesDelta;
use serde_json::Value;

/// Apply a computation's `instaql-delta` to the query it is for, and note
/// the `version` the computation says the result is at now. Returns `true`
/// when the query's store holds that version.
///
/// Returns `false`, changing nothing, when the computation carries no delta,
/// names no subscribed query, or its `base-version` is not the version this
/// query holds (a first result that carried none, a delta that arrived out of
/// order, a result from before a reconnect). Applying such a delta would mix
/// two results, so the caller asks for the query again instead.
pub(super) fn apply(
    state: &mut ReactorState,
    hash: Option<&str>,
    delta: Option<&Value>,
    version: Option<i64>,
    processed_tx_id: Option<i64>,
) -> bool {
    let Some(delta) = delta.and_then(TriplesDelta::from_json) else {
        return false;
    };
    let keeps_results = state.writes.keeps_results();
    let (Some(hash), Some(attrs)) = (hash, state.catalogs.server()) else {
        return false;
    };
    let Some(sub) = state.queries.get_mut(hash) else {
        return false;
    };
    if sub.version != Some(delta.base_version) {
        return false;
    }
    let Some(store) = sub.server_store.as_mut() else {
        return false;
    };
    // The delta is the server's: it patches the confirmed base. The writes
    // the server has not passed come off first, and the recompute that
    // follows puts them back over the patched rows.
    store.drop_pending();
    // A client that keeps its rows on disk asks which entities the delta
    // touched; any other gathers nothing.
    let diff = if keeps_results && sub.on_disk.wants_changes() {
        Some(store.apply_delta_with_diff(attrs, &delta).1)
    } else {
        store.apply_delta(attrs, &delta);
        None
    };

    // Where the patched result's pages start and end, when the delta says.
    sub.take_delta_beside(delta.page_info, delta.aggregate);

    // The version this result is at now. A delta that names none leaves the
    // query without one, so the next delta is refused and a whole result is
    // asked for: a base the client cannot name is not one to patch.
    sub.version = version;
    sub.mark_refreshed(processed_tx_id);
    sub.resubscribe_in_flight = false;
    sub.resubscribe_attempts = 0;
    sub.last_resubscribe_at = None;

    // The same entities on disk, when the client has a store.
    super::writes::base_changed(state, hash, diff, false);
    true
}
