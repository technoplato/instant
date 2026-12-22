//! The reactor's side of the device's one copy of every entity
//! ([`crate::persist::device`]): what it gathers, under its own lock, for
//! the store's thread to write, and what a host reads back.
//!
//! ```text
//!   a query's base changed ─▶ gather (names, coverage, who else holds) ─▶ job
//!   the server took writes ─▶ their steps and the catalog ─────────────▶ job
//!   a host reads ───────────▶ the unanswered writes and the catalog ───▶ read
//!                                                                         │
//!   the host ◀── which entities changed ◀─────────────────────────────────┘
//! ```
//!
//! Every job and every read is sent to the store's thread while the state
//! lock is held, so the order they run in is the order the reactor saw
//! things happen: a read never sees a write as unanswered and taken at once
//! out of order.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use instant_core::attrs::AttrsStore;
use instant_core::compact::{CompactDiff, Eid};
use instant_core::value::Value as CoreValue;
use tokio::sync::watch;

use super::{writes, PendingMutation, Reactor, ReactorState};
use crate::error::{ClientError, Result};
use crate::persist::device::{Brought, Coverage, Kept, Over, Rows, Scope};
use crate::persist::Tx;

/// How many changed entities are named. Past it, the answer is that any may
/// have changed: a host that reads them all again does less than one that
/// is handed a list as long as what it holds.
const NAMED: usize = 4096;

/// The entities of the device's copy that changed since a host last asked.
#[derive(Clone, Debug, Default)]
pub struct DeviceChanged {
    pub ids: Vec<Eid>,
    /// More changed than are named: any entity may have.
    pub all: bool,
}

/// What changed, gathered from the reactor and from the store's thread, and
/// a count that moves each time something is added.
pub(super) struct Changes {
    held: Mutex<DeviceChanged>,
    turn: watch::Sender<u64>,
}

impl Default for Changes {
    fn default() -> Self {
        Changes {
            held: Mutex::new(DeviceChanged::default()),
            turn: watch::channel(0).0,
        }
    }
}

impl Changes {
    pub(super) fn note(&self, ids: Vec<Eid>) {
        if ids.is_empty() {
            return;
        }
        {
            let mut held = self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !held.all {
                held.ids.extend(ids);
                if held.ids.len() > NAMED {
                    held.all = true;
                    held.ids = Vec::new();
                }
            }
        }
        self.turn.send_modify(|turn| *turn += 1);
    }

    /// More changed than is worth naming.
    fn note_any(&self) {
        {
            let mut held = self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            held.all = true;
            held.ids = Vec::new();
        }
        self.turn.send_modify(|turn| *turn += 1);
    }

    fn take(&self) -> DeviceChanged {
        std::mem::take(&mut *self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
    }
}

/// What the reactor keeps for the device's copy between changes.
#[derive(Default)]
pub(super) struct DeviceState {
    changes: Arc<Changes>,
    /// Held by whoever is bringing an older store's file records: a second
    /// bringer waits, then finds none left.
    older_files: Arc<tokio::sync::Mutex<()>>,
    /// The same for its rows. Apart from the records': a host waits for
    /// those alone, and the rows take far longer.
    older_rows: Arc<tokio::sync::Mutex<()>>,
    /// Each attribute's name and kind by its id, under the catalog at
    /// `catalog`.
    kept: HashMap<Arc<str>, Option<Kept>>,
    /// What each query covers, by its hash, under the same catalog.
    coverage: HashMap<String, Arc<Coverage>>,
    /// Which catalog `kept` and `coverage` were read by: the address of its
    /// map, which a changed catalog does not share.
    catalog: usize,
    /// The attributes a page's read has had an index made of: a later read
    /// by them sends the store nothing to make.
    indexed: Arc<std::sync::Mutex<HashSet<String>>>,
}

/// What one change of a query's base needs beside the change, gathered
/// under the state lock for the store's thread.
pub(super) struct Gathered {
    kept: Vec<Option<Kept>>,
    coverage: Arc<Coverage>,
    removable: Vec<Eid>,
    changes: Arc<Changes>,
}

impl Gathered {
    /// Write the change into the device's copy, and say what changed.
    pub(super) fn take(&self, tx: &mut Tx<'_>, diff: &CompactDiff) -> crate::persist::Result<()> {
        let changed = tx.device_merge(&Brought {
            diff,
            kept: &self.kept,
            coverage: &self.coverage,
            removable: &self.removable,
        })?;
        self.changes.note(changed);
        Ok(())
    }
}

fn name_of(attr: &instant_core::attrs::InstantDBAttr) -> Arc<str> {
    Arc::from(format!("{}/{}", attr.fwd_etype(), attr.fwd_label()))
}

/// The entity a step names, when it names one by its id.
fn entity_of(step: &[CoreValue]) -> Option<&str> {
    step.get(1).and_then(CoreValue::as_str)
}

/// Gather what the device's copy needs to take a change of `hash`'s base,
/// since whose last copy on disk `removed` left the result. One that came
/// back is not removed.
pub(super) fn gather(s: &mut ReactorState, hash: &str, removed: &[Eid]) -> Option<Gathered> {
    let ReactorState {
        attrs_store,
        declared_attrs,
        queries,
        pending_mutations,
        device,
        ..
    } = s;
    let attrs = attrs_store.as_ref().or(declared_attrs.as_ref())?;
    let catalog = Arc::as_ptr(&attrs.attrs) as usize;
    if device.catalog != catalog || device.coverage.len() > 512 {
        device.catalog = catalog;
        device.kept.clear();
        device.coverage.clear();
    }
    let sub = queries.get(hash)?;
    let store = sub.server_store.as_ref()?;
    let kept: Vec<Option<Kept>> = (0..store.attr_count())
        .map(|sym| {
            let id = store.attr_id(sym as u32);
            if let Some(kept) = device.kept.get(id) {
                return kept.clone();
            }
            let kept = attrs.get_attr(id).map(|attr| Kept {
                name: name_of(attr),
                link: attr.is_ref(),
                many: !attr.has_ea(),
            });
            device.kept.insert(id.clone(), kept.clone());
            kept
        })
        .collect();
    let coverage = match device.coverage.get(hash) {
        Some(coverage) => coverage.clone(),
        None => {
            let coverage = Arc::new(Coverage::of(&sub.query, attrs));
            device.coverage.insert(hash.to_string(), coverage.clone());
            coverage
        }
    };
    let removable = if removed.is_empty() {
        Vec::new()
    } else {
        let written: HashSet<&str> = pending_mutations
            .iter()
            .flat_map(|m| m.tx_steps.iter())
            .filter_map(|step| entity_of(step))
            .collect();
        removed
            .iter()
            .filter(|id| {
                let held_elsewhere = queries.iter().any(|(other, sub)| {
                    other != hash && sub.server_store.as_ref().is_some_and(|store| store.has_entity(id))
                });
                let being_written = id.with_str(|text| written.contains(text)).unwrap_or(false);
                !held_elsewhere && !being_written && !store.has_entity(id)
            })
            .cloned()
            .collect()
    };
    Some(Gathered {
        kept,
        coverage,
        removable,
        changes: device.changes.clone(),
    })
}

/// The catalog the unanswered writes are read by, and the steps of each
/// that `which` picks, oldest first: read as a query's answer reads them
/// ([`Reactor::recompute_queries`]).
fn pending_steps(
    s: &ReactorState,
    mut which: impl FnMut(&PendingMutation) -> bool,
) -> Option<(AttrsStore, Vec<Vec<Vec<CoreValue>>>)> {
    let declared = s.attrs_store.is_none();
    let attrs = s.attrs_store.as_ref().or(s.declared_attrs.as_ref())?.clone();
    let mut steps = Vec::new();
    for mutation in s.pending_mutations.iter().filter(|m| which(m)) {
        if !declared {
            steps.push(mutation.tx_steps.clone());
            continue;
        }
        match crate::named_attrs::resolve(&mutation.tx_steps_json, &attrs) {
            Ok(Some(named)) => steps.push(writes::core_steps(&named)),
            Ok(None) => steps.push(mutation.tx_steps.clone()),
            Err(_) => {}
        }
    }
    Some((attrs, steps))
}

/// The server took the writes `members` names: they go into the device's
/// copy. Called while they are still in the line.
pub(super) fn took(s: &mut ReactorState, members: &[String]) {
    let Some(durable) = s.writes.durable.clone() else { return };
    let Some((mut attrs, steps)) = pending_steps(s, |m| members.contains(&m.client_event_id)) else {
        return;
    };
    if steps.is_empty() {
        return;
    }
    let changes = s.device.changes.clone();
    durable.submit("keep what the server took", move |tx| {
        let changed = tx.device_apply(&mut attrs, &steps)?;
        changes.note(changed);
        Ok(())
    });
}

/// A write entered the line or left it unanswered: the entities it names
/// read differently now.
pub(super) fn wrote(s: &ReactorState, steps: &[Vec<CoreValue>]) {
    let mut ids: Vec<Eid> = Vec::new();
    for step in steps {
        if let Some(id) = entity_of(step) {
            let id = Eid::of(id);
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    s.device.changes.note(ids);
}

/// A write left the line with no answer the device's rows took (refused,
/// discarded): the entities it names read as they did before it. A delete
/// reached entities it did not name, the holders of links to what it deleted
/// and what it took with it, and those read differently too: the host is
/// told that any entity may have changed.
pub(super) fn unwrote(s: &ReactorState, steps: &[Vec<CoreValue>]) {
    if steps.iter().any(|step| step.first().and_then(CoreValue::as_str) == Some("delete-entity")) {
        s.device.changes.note_any();
    } else {
        wrote(s, steps);
    }
}

impl Reactor {
    /// The entities of `scope`, and those its links lead to, as this device
    /// holds them: what any query brought and what the server took of this
    /// device's writes, with the writes it has not answered laid on top.
    /// Nothing is asked of the server.
    pub async fn device_read(&self, scope: Scope) -> Result<Rows> {
        self.read_device(None, Some(scope)).await
    }

    /// The entities `ids` name, as this device holds them
    /// ([`Reactor::device_read`]); `gone` names those it holds nothing of.
    pub async fn device_entities(&self, ids: Vec<String>) -> Result<Rows> {
        self.read_device(Some(ids), None).await
    }

    async fn read_device(&self, ids: Option<Vec<String>>, scope: Option<Scope>) -> Result<Rows> {
        let wait = {
            let s = self.state.read().await;
            let durable = s
                .writes
                .durable
                .as_ref()
                .ok_or_else(|| ClientError::Persistence("this client keeps no store to read".to_string()))?;
            // A read by ids is laid over by the writes that name one of
            // them, a delete (which may take what links to it) and a write
            // that finds its entity by a value; a read of a scope by all.
            let wanted: Option<HashSet<&str>> = ids.as_ref().map(|ids| ids.iter().map(String::as_str).collect());
            let pending = pending_steps(&s, |m| match &wanted {
                None => true,
                Some(wanted) => m.tx_steps.iter().any(|step| match step.get(1) {
                    Some(CoreValue::String(id)) => {
                        wanted.contains(id.as_str())
                            || step.first().and_then(CoreValue::as_str) == Some("delete-entity")
                    }
                    Some(_) => true,
                    None => false,
                }),
            });
            let ids: Option<Vec<Eid>> = ids.as_ref().map(|ids| ids.iter().map(|id| Eid::of(id)).collect());
            // A page is read by an index, made the first time one is read by
            // it: the making is sent here, before the read, so the read
            // finds it.
            let wanted = scope.as_ref().map(Scope::indexes).unwrap_or_default();
            if !wanted.is_empty() {
                let known = s.device.indexed.clone();
                let missing: Vec<String> = {
                    let mut known = known.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    wanted.into_iter().filter(|attr| known.insert(attr.clone())).collect()
                };
                if !missing.is_empty() {
                    let unmade = missing.clone();
                    durable.submit_or(
                        "index what a page is read by",
                        move |tx| tx.device_index(&missing).map(|_| ()),
                        move || {
                            let mut known = known.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                            for attr in &unmade {
                                known.remove(attr);
                            }
                        },
                    );
                }
            }
            durable.begin_read(move |tx| {
                let also: &[Eid] = ids.as_deref().unwrap_or(&[]);
                let over = match pending {
                    Some((mut attrs, steps)) if !steps.is_empty() => tx.lay_over(&mut attrs, &steps, also)?,
                    _ => Over::nothing(),
                };
                match (&ids, &scope) {
                    (Some(ids), _) => tx.device_entities(ids, &over),
                    (None, Some(scope)) => tx.device_read(scope, &over),
                    (None, None) => Ok(Rows::default()),
                }
            })
        };
        wait.await
    }

    /// A count that moves each time an entity of the device's copy changes:
    /// wait on it, then ask which ([`Reactor::take_device_changes`]).
    pub async fn device_changes(&self) -> watch::Receiver<u64> {
        self.state.read().await.device.changes.turn.subscribe()
    }

    /// The entities that changed since this was last asked.
    pub async fn take_device_changes(&self) -> DeviceChanged {
        self.state.read().await.device.changes.take()
    }

    /// Bring entities an older store held into the device's copy: each is
    /// written only if the device holds nothing of it. Returns how many
    /// were written.
    pub async fn device_import(&self, entities: Vec<(Eid, Vec<crate::persist::device::Fact>)>) -> Result<u64> {
        let (durable, changes) = {
            let s = self.state.read().await;
            let durable = s
                .writes
                .durable
                .clone()
                .ok_or_else(|| ClientError::Persistence("this client keeps no store to write".to_string()))?;
            (durable, s.device.changes.clone())
        };
        let ids: Vec<Eid> = entities.iter().map(|(id, _)| id.clone()).collect();
        let written = durable.run(move |tx| tx.device_import(entities)).await?;
        if written > 0 {
            changes.note(ids);
        }
        Ok(written)
    }

    /// Whether rows an older store held are still to be brought
    /// ([`crate::persist::bring_older_rows`]).
    pub async fn older_rows_waiting(&self) -> Result<bool> {
        let durable = self.durable_of_device().await?.0;
        durable
            .read(|tx| Ok(tx.older_rows_place()?.is_some() || tx.older_files_place()?.is_some()))
            .await
    }

    /// Bring every row an older store held that still waits, about `facts`
    /// facts a turn. Returns how many entities were written.
    ///
    /// It is meant to run behind the client: the older file is read off the
    /// store's thread, each turn's rows are one job among the store's
    /// others, and a job sent meanwhile runs before the next turn's. A host
    /// is told the device's rows changed about once a second, and when the
    /// last turn is in. Stopped part-way, the next call goes on from the
    /// last turn that was written.
    pub async fn bring_older_rows(&self, facts: usize) -> Result<u64> {
        let brought = self.bring_older_rows_once(facts, crate::persist::older_rows::GATHERED).await;
        if let Err(why) = &brought {
            tracing::warn!("instant-client: an older store's rows were not all brought: {why}");
        }
        brought
    }

    /// Bring every record of stored files an older store held that still
    /// waits, and return when all are in. With none waiting it reads one
    /// note of the store.
    ///
    /// A launch brings 2,000 of them and the rest come behind it. A host
    /// that lists its files right after the launch calls this first: a list
    /// that is short for a moment reads as copies that are gone.
    pub async fn older_files_brought(&self) -> Result<()> {
        self.bring_older_files().await
    }

    /// The records of stored files an older store held, before its rows: a
    /// host lists and clears a device's copies by them.
    async fn bring_older_files(&self) -> Result<()> {
        use crate::persist::older_rows::Source;

        /// Records a turn: a few milliseconds of the store's time.
        const A_TURN: usize = 2_000;

        let durable = self.durable_of_device().await?.0;
        // One bringer at a time. The last turn forgets which records the
        // device removed meanwhile, so a second bringer's older turn written
        // after it would bring a removed record back.
        let turn = self.state.read().await.device.older_files.clone();
        let _mine = turn.lock().await;
        let Some(place) = durable.read(|tx| tx.older_files_place()).await? else { return Ok(()) };
        let path = place.source.clone();
        let source = tokio::task::spawn_blocking(move || Source::open(&path))
            .await
            .map_err(|e| ClientError::Persistence(format!("the older store could not be opened: {e}")))?
            .map_err(|e| ClientError::Persistence(e.to_string()))?;
        let source = Arc::new(Mutex::new(source));
        let mut after = place.after;
        loop {
            let (reader, from) = (source.clone(), after.clone());
            let turn = tokio::task::spawn_blocking(move || {
                let source = reader.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                source.by_ref().files_turn(from.as_ref(), A_TURN)
            })
            .await
            .map_err(|e| ClientError::Persistence(format!("the older store could not be read: {e}")))?
            .map_err(|e| ClientError::Persistence(e.to_string()))?;
            after = turn.last.clone().or(after);
            if !durable.run(move |tx| tx.older_files_take(turn)).await?.waiting {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }

    /// [`Reactor::bring_older_rows`], what finds the entities written each
    /// time `most` rows of it are gathered.
    async fn bring_older_rows_once(&self, facts: usize, mut most: u64) -> Result<u64> {
        let mine = self.state.read().await.device.older_rows.clone();
        let _mine = mine.lock().await;
        self.bring_older_files().await?;
        let (durable, changes) = self.durable_of_device().await?;
        if durable.read(|tx| tx.older_rows_place()).await?.is_none() {
            return Ok(0);
        }
        let mut brought = 0;
        // What is gathered is in this client's memory, and goes when another
        // client of the file changes it. The copy then goes on from the last
        // entity it said was in and gathers half as much, until that fits
        // between two of the other's changes.
        while most > 0 && !self.bring_gathering(facts, most, &mut brought).await? {
            most /= 2;
        }
        // The other never stops: each turn is one change, and none is lost.
        let mut waiting = most == 0;
        while waiting {
            let turn = durable.bring_a_turn(facts, self.catalog().await).await?;
            brought += turn.entities;
            waiting = turn.waiting;
            changes.note_any();
            tokio::task::yield_now().await;
        }
        durable.let_go_of_the_run().await?;
        Ok(brought)
    }

    /// What the server's attributes are, as far as this client knows them.
    async fn catalog(&self) -> Option<AttrsStore> {
        let s = self.state.read().await;
        s.attrs_store.as_ref().or(s.declared_attrs.as_ref()).cloned()
    }

    /// Bring what is still behind, from where the store says the copy is, and
    /// write what finds the entities each time `most` rows of it are
    /// gathered. Counts in `brought` the entities it wrote.
    ///
    /// Returns whether the last is in. It is not when another client of the
    /// file changed it while rows were gathered.
    async fn bring_gathering(&self, facts: usize, most: u64, brought: &mut u64) -> Result<bool> {
        use crate::persist::older_rows::{Source, Turn, Walk};

        /// Rows of the run put into their tables by one job: a few pages.
        const SETTLED_A_JOB: usize = 4_096;

        let (durable, changes) = self.durable_of_device().await?;
        let waiting = durable
            .read(|tx| match tx.older_rows_place()? {
                Some(place) => Ok(Some((place, tx.swift_names()?, tx.unanswered_touched()?))),
                None => Ok(None),
            })
            .await?;
        let Some((place, names, touched)) = waiting else { return Ok(true) };
        let mut after = place.after.clone();
        let older = tokio::task::spawn_blocking(move || {
            let source = Source::open(&place.source)?;
            let walk = Walk::begin(&source.by_ref(), names, place.after, touched)?;
            crate::persist::Result::Ok((source, walk))
        })
        .await
        .map_err(|e| ClientError::Persistence(format!("the older store could not be opened: {e}")))?
        .map_err(|e| ClientError::Persistence(e.to_string()))?;
        let older = Arc::new(Mutex::new(older));
        // The state of the file when the first of what is gathered now was.
        let mut since: Option<i64> = None;
        let mut told = std::time::Instant::now();
        loop {
            let reader = older.clone();
            let Turn { entities, last, done } = tokio::task::spawn_blocking(move || {
                let mut held = reader.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                let (source, walk) = &mut *held;
                walk.turn(&source.by_ref(), facts)
            })
            .await
            .map_err(|e| ClientError::Persistence(format!("the older store could not be read: {e}")))?
            .map_err(|e| ClientError::Persistence(e.to_string()))?;
            // What comes first is in with this turn.
            let shown = after.is_none() && last.is_some();
            after = last.or(after);
            let taken = durable.run(move |tx| {
                let since = since.unwrap_or(tx.version());
                if !tx.alone_since(since) || tx.older_rows_place()?.is_none() {
                    return Ok(None);
                }
                tx.older_rows_take(entities).map(|(written, gathered)| Some((since, written, gathered)))
            });
            let Some((state, written, gathered)) = taken.await? else { return Ok(false) };
            since = Some(state);
            *brought += written;
            if done || gathered >= most {
                // A few pages a job: what a host sends meanwhile runs
                // between two of them.
                loop {
                    let settled = durable.run(move |tx| match tx.alone_since(state) {
                        true => tx.settle_run(SETTLED_A_JOB).map(Some),
                        false => Ok(None),
                    });
                    match settled.await? {
                        Some(true) => tokio::task::yield_now().await,
                        Some(false) => break,
                        None => return Ok(false),
                    }
                }
                let last = after.clone();
                let attrs = if done { self.catalog().await } else { None };
                let said = durable.run(move |tx| {
                    if !tx.alone_since(state) {
                        return Ok(false);
                    }
                    tx.older_rows_reached(last.as_deref(), done)?;
                    if let Some(mut attrs) = attrs {
                        tx.delete_again(&mut attrs)?;
                    }
                    Ok(true)
                });
                if !said.await? {
                    return Ok(false);
                }
                since = None;
            }
            if done || shown || told.elapsed() >= std::time::Duration::from_secs(1) {
                changes.note_any();
                told = std::time::Instant::now();
            }
            if done {
                return Ok(true);
            }
            tokio::task::yield_now().await;
        }
    }

    async fn durable_of_device(&self) -> Result<(crate::durable::Durable, Arc<Changes>)> {
        let s = self.state.read().await;
        let durable = s
            .writes
            .durable
            .clone()
            .ok_or_else(|| ClientError::Persistence("this client keeps no store".to_string()))?;
        Ok((durable, s.device.changes.clone()))
    }
}

#[cfg(test)]
#[path = "reactor_device_tests.rs"]
mod tests;
