//! A query's result as versioned patches: the one seam every binding reads.
//!
//! A subscriber that keeps its own copy of a result (a list model in GPUI, a
//! mirror of value types in Swift, Kotlin or C++) does not want every row
//! restated when one changed. This module numbers each result a query shows
//! and says how to get from one number to the next:
//!
//! - [`PatchLog`] holds a query's newest result and its version. A consumer
//!   asks for what changed since the version it holds ([`PatchLog::pull`]).
//! - [`QueryPatch`] is the answer: every row (`base_version == 0`), or, for
//!   each top-level key, which rows went, which came and which changed
//!   ([`RowsChange::Delta`]).
//! - [`RowsChange::splice`] applies one to a list a consumer holds.
//!
//! A patch names rows by position and carries no row. The rows are read
//! from the result the patch points at ([`QueryPatch::result`]), which
//! shares the store's memory, so a binding encodes only the rows a patch
//! names and nothing is copied before that.
//!
//! Order is part of a patch. A row that moved is one removal and one
//! insertion; the rows that stay keep their order.
//!
//! What a version means: versions of one log count up by one for each new
//! result, starting at 1. A log has an epoch, and two logs never share one,
//! so a version from another subscription is never mistaken for this one's.
//! A consumer that names a version the log cannot patch from gets every row
//! ([`PatchLog::whole_fallbacks`] counts those).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use instant_core::compact::{Eid, Rows, Snapshot};
use instant_core::value::Value;

use crate::query_data::QueryData;

/// How one top-level key's rows changed from the base version to the new.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowsChange {
    /// The rows read as they did at the base version.
    Unchanged,
    /// Every row is to be read again: there is no base, or the keys of the
    /// two results differ.
    Whole,
    /// Some rows went, came or changed. Each list is ascending.
    Delta {
        /// Positions, in the base version's rows, of rows that are gone.
        removed: Vec<u32>,
        /// Positions, in the new version's rows, of rows that are new.
        inserted: Vec<u32>,
        /// Positions, in the new version's rows, of rows that stayed and
        /// read differently now.
        updated: Vec<u32>,
    },
}

impl RowsChange {
    /// How many rows a consumer must read from the new result to apply
    /// this change to rows of `len`.
    pub fn rows_to_read(&self, len: usize) -> usize {
        match self {
            RowsChange::Unchanged => 0,
            RowsChange::Whole => len,
            RowsChange::Delta {
                inserted, updated, ..
            } => inserted.len() + updated.len(),
        }
    }

    /// Bring `held`, one item for each row at the base version, in step
    /// with the new version's `len` rows. `make(position)` builds the item
    /// for the new version's row at `position`; it is called only for the
    /// rows this change names.
    ///
    /// Returns `false` when `held` cannot be the base version's rows (its
    /// length does not fit the change). The list is then rebuilt from every
    /// row, so it is right either way.
    pub fn splice<T>(
        &self,
        held: &mut Vec<T>,
        len: usize,
        mut make: impl FnMut(usize) -> T,
    ) -> bool {
        let (removed, inserted, updated) = match self {
            RowsChange::Unchanged => return held.len() == len || rebuild(held, len, &mut make),
            RowsChange::Whole => {
                rebuild(held, len, &mut make);
                return true;
            }
            RowsChange::Delta {
                removed,
                inserted,
                updated,
            } => (removed, inserted, updated),
        };
        let fits = removed.len() <= held.len()
            && held.len() - removed.len() + inserted.len() == len
            && removed
                .last()
                .map_or(true, |&last| (last as usize) < held.len())
            && inserted.last().map_or(true, |&last| (last as usize) < len)
            && updated.last().map_or(true, |&last| (last as usize) < len);
        if !fits {
            return rebuild(held, len, &mut make);
        }
        let appended = removed.is_empty()
            && inserted
                .first()
                .map_or(true, |&first| first as usize >= held.len());
        if appended {
            // Rows added at the end: the list grows where it stands.
            held.reserve(inserted.len());
            for &position in inserted {
                held.push(make(position as usize));
            }
        } else {
            let old = std::mem::take(held);
            held.reserve(len);
            let mut gone = removed.iter().copied().peekable();
            let mut kept = old.into_iter().enumerate().filter_map(|(at, item)| {
                if gone.peek() == Some(&(at as u32)) {
                    gone.next();
                    None
                } else {
                    Some(item)
                }
            });
            let mut fresh = inserted.iter().copied().peekable();
            for position in 0..len {
                if fresh.peek() == Some(&(position as u32)) {
                    fresh.next();
                    held.push(make(position));
                } else if let Some(item) = kept.next() {
                    held.push(item);
                }
            }
        }
        for &position in updated {
            held[position as usize] = make(position as usize);
        }
        true
    }
}

/// Build `held` again from every row. Always `false`: the caller's answer
/// to "did the change fit".
fn rebuild<T>(held: &mut Vec<T>, len: usize, make: &mut impl FnMut(usize) -> T) -> bool {
    held.clear();
    held.reserve(len);
    for position in 0..len {
        held.push(make(position));
    }
    false
}

/// What changed between two lists of rows of one top-level key.
///
/// A row is the same row when its id is; it is unchanged when it shows the
/// same fields and nested rows, which two rows sharing the store's triples
/// do without a field being read. Rows at the same position from the start
/// and from the end are compared first (one result after an append or an
/// edit differs nowhere else), and only what is left between them is
/// matched by id, keeping the longest run of rows that kept their order.
pub fn diff_rows(base: &Rows, new: &Rows) -> RowsChange {
    let (base_len, new_len) = (base.rows.len(), new.rows.len());
    if base_len > u32::MAX as usize || new_len > u32::MAX as usize {
        return RowsChange::Whole;
    }
    let same_fields = base.names_same_fields(new);
    let shared = base_len.min(new_len);
    let mut removed: Vec<u32> = Vec::new();
    let mut inserted: Vec<u32> = Vec::new();
    let mut updated: Vec<u32> = Vec::new();

    // Two answers of one kept query share every piece of rows no change
    // touched. The rows of the pieces these two share from the start and
    // from the end are the same rows: no row of them is read, so a change
    // to one row of a long list costs the piece it is in, not the list.
    let (same_start, same_end) = if same_fields {
        let start = base.rows.shared_prefix(&new.rows);
        (start, base.rows.shared_suffix(&new.rows).min(shared - start))
    } else {
        (0, 0)
    };

    let mut prefix = same_start;
    while prefix < shared - same_end && base.rows[prefix].id == new.rows[prefix].id {
        if !new.row_shows_same(prefix, base, prefix, same_fields) {
            updated.push(prefix as u32);
        }
        prefix += 1;
    }
    let mut suffix = same_end;
    while suffix < shared - prefix
        && base.rows[base_len - 1 - suffix].id == new.rows[new_len - 1 - suffix].id
    {
        suffix += 1;
    }
    let (base_end, new_end) = (base_len - suffix, new_len - suffix);

    if prefix == base_end || prefix == new_end {
        // One side has nothing in between: rows only came, or only went.
        removed.extend((prefix..base_end).map(|at| at as u32));
        inserted.extend((prefix..new_end).map(|at| at as u32));
    } else {
        let mut at_base: HashMap<&Eid, usize> = HashMap::with_capacity(base_end - prefix);
        for at in prefix..base_end {
            at_base.insert(&base.rows[at].id, at);
        }
        // (new position, base position) of every row both sides hold.
        let matched: Vec<(usize, usize)> = (prefix..new_end)
            .filter_map(|at| at_base.get(&new.rows[at].id).map(|&was| (at, was)))
            .collect();
        // The longest run of them whose base positions rise: those rows
        // kept their order and stay; every other row is moved or new.
        let mut tails: Vec<usize> = Vec::new();
        let mut before: Vec<usize> = vec![usize::MAX; matched.len()];
        for (k, &(_, was)) in matched.iter().enumerate() {
            let run = tails.partition_point(|&tail| matched[tail].1 < was);
            if run > 0 {
                before[k] = tails[run - 1];
            }
            if run == tails.len() {
                tails.push(k);
            } else {
                tails[run] = k;
            }
        }
        let mut stays_new = vec![false; new_end - prefix];
        let mut stays_base = vec![false; base_end - prefix];
        let mut k = tails.last().copied().unwrap_or(usize::MAX);
        while k != usize::MAX {
            let (at, was) = matched[k];
            stays_new[at - prefix] = true;
            stays_base[was - prefix] = true;
            if !new.row_shows_same(at, base, was, same_fields) {
                updated.push(at as u32);
            }
            k = before[k];
        }
        // The walk above went from the last kept row to the first.
        let from = updated
            .iter()
            .position(|&at| at as usize >= prefix)
            .unwrap_or(updated.len());
        updated[from..].reverse();
        removed.extend(
            (prefix..base_end)
                .filter(|at| !stays_base[at - prefix])
                .map(|at| at as u32),
        );
        inserted.extend(
            (prefix..new_end)
                .filter(|at| !stays_new[at - prefix])
                .map(|at| at as u32),
        );
    }

    // The rows of the suffix that are not in a shared piece.
    for k in 0..suffix - same_end {
        if !new.row_shows_same(new_end + k, base, base_end + k, same_fields) {
            updated.push((new_end + k) as u32);
        }
    }

    if removed.is_empty() && inserted.is_empty() && updated.is_empty() {
        RowsChange::Unchanged
    } else {
        RowsChange::Delta {
            removed,
            inserted,
            updated,
        }
    }
}

/// One top-level key of a query and how its rows changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionChange {
    /// The key as the query names it (`"todos"`).
    pub key: String,
    pub change: RowsChange,
    /// The server says otherwise than at the base version where these rows
    /// start and end ([`QueryData::page_info`]), or every row is restated.
    pub page_moved: bool,
}

/// How to get from one version of a query's result to a newer one.
#[derive(Debug, Clone)]
pub struct QueryPatch {
    /// Which log the versions belong to.
    pub epoch: u64,
    /// The version this patch starts from. 0: none, every row is restated.
    pub base_version: u64,
    /// The version a consumer holds once it has applied this patch.
    pub version: u64,
    /// The result at `version`. The rows a change names are read from it.
    pub result: QueryData,
    /// One entry for each top-level key of the result, in its order.
    pub collections: Vec<CollectionChange>,
}

impl QueryPatch {
    /// The patch from `base` (a version and the result at it) to `result`.
    /// With no base, or with a result of other keys, every row is restated.
    pub fn between(
        epoch: u64,
        base: Option<(u64, &QueryData)>,
        version: u64,
        result: QueryData,
    ) -> QueryPatch {
        let whole = |result: QueryData| QueryPatch {
            epoch,
            base_version: 0,
            version,
            collections: keys(&result)
                .map(|key| CollectionChange {
                    key: key.to_owned(),
                    change: RowsChange::Whole,
                    page_moved: true,
                })
                .collect(),
            result,
        };
        let Some((base_version, base)) = base else {
            return whole(result);
        };
        let (Some(old), Some(new)) = (base.snapshot(), result.snapshot()) else {
            return whole(result);
        };
        if old.data.len() != new.data.len()
            || old.data.iter().zip(&new.data).any(|(a, b)| a.0 != b.0)
        {
            return whole(result);
        }
        let collections = old
            .data
            .iter()
            .zip(&new.data)
            .map(|((key, was), (_, now))| CollectionChange {
                key: key.clone(),
                change: diff_rows(was, now),
                page_moved: page(old, key) != page(new, key),
            })
            .collect();
        QueryPatch {
            epoch,
            base_version,
            version,
            result,
            collections,
        }
    }

    /// Whether this patch restates every row.
    pub fn is_whole(&self) -> bool {
        self.base_version == 0
    }

    /// The rows of the top-level key at `index`, at this patch's version.
    pub fn rows(&self, index: usize) -> Option<&Rows> {
        self.result
            .snapshot()?
            .data
            .get(index)
            .map(|(_, rows)| rows)
    }

    /// How many rows a consumer reads to apply this patch.
    pub fn rows_to_read(&self) -> usize {
        self.collections
            .iter()
            .enumerate()
            .map(|(index, c)| c.change.rows_to_read(self.rows(index).map_or(0, Rows::len)))
            .sum()
    }
}

/// What the server says of where the rows of `key` start and end.
fn page<'a>(of: &'a Snapshot, key: &str) -> Option<&'a Value> {
    of.page_info.as_ref()?.get(key)
}

fn keys(result: &QueryData) -> impl Iterator<Item = &str> {
    result
        .snapshot()
        .into_iter()
        .flat_map(|snapshot| snapshot.data.iter().map(|(key, _)| key.as_str()))
}

static NEXT_EPOCH: AtomicU64 = AtomicU64::new(1);

/// A query's newest result, numbered, for one consumer that keeps a copy.
///
/// Give it every result the query shows ([`PatchLog::advance`]); the
/// consumer pulls what changed since the version it holds
/// ([`PatchLog::pull`]). The log keeps two results at the most: the newest,
/// and the one the consumer last pulled, so that the next pull is a delta.
/// Both share the store's rows.
#[derive(Debug)]
pub struct PatchLog {
    epoch: u64,
    version: u64,
    current: Option<QueryData>,
    /// The version the consumer holds once it applied its last pull, and
    /// the result at it.
    pulled: Option<(u64, QueryData)>,
    whole_only: bool,
    whole_fallbacks: u64,
}

impl Default for PatchLog {
    fn default() -> Self {
        PatchLog::new()
    }
}

impl PatchLog {
    /// A log with an epoch no other log of this process has.
    pub fn new() -> PatchLog {
        PatchLog {
            epoch: NEXT_EPOCH.fetch_add(1, Ordering::Relaxed),
            version: 0,
            current: None,
            pulled: None,
            whole_only: false,
            whole_fallbacks: 0,
        }
    }

    /// A log whose every pull restates every row. It is what a binding
    /// without patches would do, kept to measure patches against.
    pub fn whole_only() -> PatchLog {
        PatchLog {
            whole_only: true,
            ..PatchLog::new()
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The newest result's version. 0 before the first result.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The newest result.
    pub fn current(&self) -> Option<&QueryData> {
        self.current.as_ref()
    }

    /// How many pulls restated every row though the consumer held rows: it
    /// named a version this log could not patch from.
    pub fn whole_fallbacks(&self) -> u64 {
        self.whole_fallbacks
    }

    /// Take a result the query shows. Returns `true` when it is a new one,
    /// and so a new version; the very result the log already holds is not.
    pub fn advance(&mut self, result: QueryData) -> bool {
        if self
            .current
            .as_ref()
            .is_some_and(|held| held.is_same_result(&result))
        {
            return false;
        }
        self.version += 1;
        self.current = Some(result);
        true
    }

    /// What changed since the consumer's `(since_epoch, since_version)`.
    /// `None` when it holds the newest version, or there is no result yet.
    ///
    /// A delta when `since` is the version its last pull brought it to;
    /// every row otherwise. The consumer is taken to hold the returned
    /// version from here on, so a consumer that could not apply a patch
    /// names the version it really holds and gets every row.
    pub fn pull(&mut self, since_epoch: u64, since_version: u64) -> Option<QueryPatch> {
        let current = self.current.clone()?;
        if since_epoch == self.epoch && since_version == self.version {
            return None;
        }
        let base = match &self.pulled {
            Some((version, result))
                if !self.whole_only && since_epoch == self.epoch && *version == since_version =>
            {
                Some((*version, result))
            }
            _ => None,
        };
        if base.is_none() && !self.whole_only && since_epoch == self.epoch && since_version != 0 {
            self.whole_fallbacks += 1;
        }
        let patch = QueryPatch::between(self.epoch, base, self.version, current.clone());
        self.pulled = Some((self.version, current));
        Some(patch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failing::{Failure, QueryFailure};
    use crate::query_data::ResultInfo;
    use instant_core::attrs::{AttrsStore, InstantDBAttr};
    use instant_core::compact::{self, CompactStore};
    use instant_core::value::Value;
    use serde_json::json;
    use std::collections::HashMap as Map;
    use std::sync::Arc;

    /// A store of `lines`, and the query that lists them oldest first.
    struct World {
        attrs: AttrsStore,
        store: CompactStore,
    }

    impl World {
        fn new() -> World {
            let defs = json!([
                {"id": "a-id", "value-type": "blob", "cardinality": "one", "forward-identity": ["f0", "lines", "id"]},
                {"id": "a-text", "value-type": "blob", "cardinality": "one", "forward-identity": ["f1", "lines", "text"]},
                {"id": "a-seq", "value-type": "blob", "cardinality": "one", "forward-identity": ["f2", "lines", "seq"]}
            ]);
            let attrs: Vec<InstantDBAttr> = serde_json::from_value(defs).unwrap();
            World {
                attrs: AttrsStore::new(
                    attrs
                        .into_iter()
                        .map(|a| (a.id.clone(), a))
                        .collect::<Map<_, _>>(),
                    None,
                ),
                store: CompactStore::new(),
            }
        }

        fn id(n: u32) -> String {
            format!("9b9f87d9-71cf-4756-9f48-5b86{n:08x}")
        }

        /// The server restates the result as `lines`: (row number, text),
        /// in the order they are to be listed.
        fn show(&mut self, lines: &[(u32, &str)]) -> QueryData {
            let mut triples: Vec<Vec<Value>> = Vec::new();
            for (at, (n, text)) in lines.iter().enumerate() {
                let (id, time) = (World::id(*n), Value::Int(1_700_000_000_000 + at as i64));
                triples.push(vec![
                    Value::from(id.clone()),
                    Value::from("a-id"),
                    Value::from(id.clone()),
                    time.clone(),
                ]);
                triples.push(vec![
                    Value::from(id.clone()),
                    Value::from("a-text"),
                    Value::from(*text),
                    time.clone(),
                ]);
                triples.push(vec![
                    Value::from(id),
                    Value::from("a-seq"),
                    Value::Int(i64::from(*n)),
                    time,
                ]);
            }
            self.store.apply_result(&self.attrs, &triples);
            let query = Value::from_json(&json!({"lines": {}}));
            QueryData::from_snapshot(compact::query(
                &self.store,
                &mut self.attrs.clone(),
                None,
                &query,
            ))
        }
    }

    /// What a consumer holds: each row's id and text, read from a result.
    fn read(result: &QueryData, position: usize) -> (String, String) {
        let rows = &result.snapshot().unwrap().data[0].1;
        let text = rows
            .field(position, "text")
            .and_then(|v| v.with_str(str::to_owned))
            .unwrap_or_default();
        (rows.id(position).unwrap(), text)
    }

    fn read_all(result: &QueryData) -> Vec<(String, String)> {
        (0..result.row_count())
            .map(|position| read(result, position))
            .collect()
    }

    fn change(patch: &QueryPatch) -> &RowsChange {
        &patch.collections[0].change
    }

    #[test]
    fn the_first_pull_restates_every_row_and_the_next_names_only_the_new_one() {
        let mut world = World::new();
        let mut log = PatchLog::new();
        assert!(log.pull(0, 0).is_none(), "there is no result yet");

        assert!(log.advance(world.show(&[(1, "one"), (2, "two")])));
        let first = log.pull(0, 0).unwrap();
        assert_eq!((first.base_version, first.version), (0, 1));
        assert!(first.is_whole());
        assert_eq!(change(&first), &RowsChange::Whole);
        assert_eq!(first.rows_to_read(), 2);

        assert!(log.advance(world.show(&[(1, "one"), (2, "two"), (3, "three")])));
        let second = log.pull(log.epoch(), 1).unwrap();
        assert_eq!((second.base_version, second.version), (1, 2));
        assert_eq!(
            change(&second),
            &RowsChange::Delta {
                removed: vec![],
                inserted: vec![2],
                updated: vec![]
            }
        );
        assert_eq!(
            second.rows_to_read(),
            1,
            "an append reads one row, not three"
        );
        assert_eq!(log.whole_fallbacks(), 0);
        assert!(
            log.pull(log.epoch(), 2).is_none(),
            "the consumer holds the newest version"
        );
    }

    #[test]
    fn an_edited_row_is_named_as_updated_and_its_neighbours_are_not_read() {
        let mut world = World::new();
        let mut log = PatchLog::new();
        log.advance(world.show(&[(1, "one"), (2, "two"), (3, "three")]));
        log.pull(0, 0);
        log.advance(world.show(&[(1, "one"), (2, "TWO"), (3, "three")]));
        let patch = log.pull(log.epoch(), 1).unwrap();
        assert_eq!(
            change(&patch),
            &RowsChange::Delta {
                removed: vec![],
                inserted: vec![],
                updated: vec![1]
            }
        );
    }

    #[test]
    fn a_result_restated_with_nothing_changed_is_a_new_version_that_reads_no_row() {
        let mut world = World::new();
        let mut log = PatchLog::new();
        let first = world.show(&[(1, "one")]);
        assert!(log.advance(first.clone()));
        assert!(
            !log.advance(first),
            "the very same result is not a new version"
        );
        log.pull(0, 0);
        assert!(log.advance(world.show(&[(1, "one")])));
        let patch = log.pull(log.epoch(), 1).unwrap();
        assert_eq!(patch.version, 2);
        assert_eq!(change(&patch), &RowsChange::Unchanged);
        assert_eq!(patch.rows_to_read(), 0);
    }

    #[test]
    fn a_consumer_that_names_a_version_the_log_cannot_patch_from_gets_every_row() {
        let mut world = World::new();
        let mut log = PatchLog::new();
        log.advance(world.show(&[(1, "one")]));
        log.pull(0, 0);
        log.advance(world.show(&[(1, "one"), (2, "two")]));
        log.pull(log.epoch(), 1);
        log.advance(world.show(&[(1, "one"), (2, "two"), (3, "three")]));
        // It says it still holds version 1: the patch it pulled never landed.
        let patch = log.pull(log.epoch(), 1).unwrap();
        assert!(patch.is_whole());
        assert_eq!(patch.version, 3);
        assert_eq!(log.whole_fallbacks(), 1);
        // Another log's version is never this log's.
        log.advance(world.show(&[(1, "one")]));
        assert!(log.pull(log.epoch() + 1000, 3).unwrap().is_whole());
        assert_eq!(
            log.whole_fallbacks(),
            1,
            "a consumer new to this log is not a fallback"
        );
    }

    #[test]
    fn a_failure_is_a_version_of_its_own_and_changes_no_row() {
        let why = Arc::new(QueryFailure {
            means: Failure::Transient,
            message: "the database is restarting".into(),
        });
        let mut world = World::new();
        let mut log = PatchLog::new();
        // Failed before there was anything to show.
        log.advance(QueryData::failed(why.clone()));
        let patch = log.pull(0, 0).unwrap();
        assert_eq!((patch.version, patch.collections.len()), (1, 0));
        assert_eq!(patch.result.failure(), Some(&why));

        let rows = world.show(&[(1, "one")]);
        log.advance(rows.clone());
        let patch = log.pull(log.epoch(), 1).unwrap();
        assert!(patch.is_whole());
        assert_eq!((patch.version, patch.rows_to_read()), (2, 1));
        assert_eq!(patch.result.failure(), None);

        // Failed over rows: they stand, and none is read again.
        log.advance(rows.with_info(ResultInfo {
            failure: Some(why.clone()),
            ..ResultInfo::default()
        }));
        let patch = log.pull(log.epoch(), 2).unwrap();
        assert_eq!((patch.base_version, patch.version), (2, 3));
        assert_eq!(change(&patch), &RowsChange::Unchanged);
        assert_eq!(patch.result.failure(), Some(&why));

        // And told again when the server answers with the same rows.
        log.advance(rows);
        let patch = log.pull(log.epoch(), 3).unwrap();
        assert_eq!((change(&patch), patch.result.failure()), (&RowsChange::Unchanged, None));
        assert_eq!(log.whole_fallbacks(), 0);
    }

    #[test]
    fn a_whole_only_log_never_sends_a_delta() {
        let mut world = World::new();
        let mut log = PatchLog::whole_only();
        log.advance(world.show(&[(1, "one")]));
        log.pull(0, 0);
        log.advance(world.show(&[(1, "one"), (2, "two")]));
        let patch = log.pull(log.epoch(), 1).unwrap();
        assert!(patch.is_whole());
        assert_eq!(patch.rows_to_read(), 2);
        assert_eq!(
            log.whole_fallbacks(),
            0,
            "it was asked to restate, it did not fall back"
        );
    }

    #[test]
    fn a_row_moved_to_the_front_is_one_removal_and_one_insertion() {
        let mut world = World::new();
        let before = world.show(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]);
        let after = world.show(&[(4, "d"), (1, "a"), (2, "b"), (3, "c")]);
        let patch = QueryPatch::between(7, Some((1, &before)), 2, after);
        let RowsChange::Delta {
            removed, inserted, ..
        } = change(&patch)
        else {
            panic!("expected a delta, got {:?}", change(&patch));
        };
        assert_eq!(
            (removed.as_slice(), inserted.as_slice()),
            (&[3u32][..], &[0u32][..])
        );
    }

    #[test]
    fn two_logs_never_share_an_epoch() {
        assert_ne!(PatchLog::new().epoch(), PatchLog::new().epoch());
    }

    /// A small generator with a fixed seed: the same lists on every run.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % below
        }
    }

    #[test]
    fn a_consumer_that_applies_every_patch_holds_what_the_query_shows() {
        let mut dice = Dice(0x5eed);
        for _world in 0..40 {
            let mut world = World::new();
            let mut log = PatchLog::new();
            let mut lines: Vec<(u32, String)> = Vec::new();
            let mut held: Vec<(String, String)> = Vec::new();
            let (mut epoch, mut version) = (0, 0);
            let mut next_row = 1;
            for step in 0..60 {
                for _edit in 0..=dice.roll(3) {
                    match dice.roll(6) {
                        0 | 1 => {
                            lines.push((next_row, format!("row {next_row}")));
                            next_row += 1;
                        }
                        2 if !lines.is_empty() => {
                            let at = dice.roll(lines.len() as u64) as usize;
                            lines.remove(at);
                        }
                        3 if !lines.is_empty() => {
                            let at = dice.roll(lines.len() as u64) as usize;
                            lines[at].1 = format!("edit {step}");
                        }
                        4 if lines.len() > 1 => {
                            let from = dice.roll(lines.len() as u64) as usize;
                            let line = lines.remove(from);
                            let to = dice.roll(lines.len() as u64 + 1) as usize;
                            lines.insert(to, line);
                        }
                        _ => {
                            let at = dice.roll(lines.len() as u64 + 1) as usize;
                            lines.insert(at, (next_row, format!("row {next_row}")));
                            next_row += 1;
                        }
                    }
                }
                let shown: Vec<(u32, &str)> =
                    lines.iter().map(|(n, text)| (*n, text.as_str())).collect();
                log.advance(world.show(&shown));
                // Now and then the consumer misses a result and catches up.
                if dice.roll(4) == 0 {
                    continue;
                }
                let Some(patch) = log.pull(epoch, version) else {
                    continue;
                };
                let rows = patch.rows(0).unwrap().len();
                let fits = change(&patch)
                    .splice(&mut held, rows, |position| read(&patch.result, position));
                assert!(
                    fits,
                    "the patch from {version} to {} did not fit what was held",
                    patch.version
                );
                assert_eq!(
                    held,
                    read_all(&patch.result),
                    "after the patch to version {}",
                    patch.version
                );
                assert!(patch.version > version, "versions only rise");
                (epoch, version) = (patch.epoch, patch.version);
            }
            assert_eq!(
                log.whole_fallbacks(),
                0,
                "a consumer that applies every pull never falls back"
            );
        }
    }
}
