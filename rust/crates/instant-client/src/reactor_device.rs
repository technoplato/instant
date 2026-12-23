//! The reactor's side of the device's one copy of every entity
//! ([`crate::persist::device`]): what it gathers, under its own lock, for
//! the store's thread to write, and what a host reads back.
//!
//! ```text
//!   a query's base changed ─▶ gather (names, coverage, who else holds) ─▶ job
//!   the server took writes ─▶ their steps and the catalog ─────────────▶ job
//!   a write came or went ───▶ what it changes and does not name ───────▶ read
//!   the attributes changed ─▶ what the waiting writes now change ──────▶ read
//!   a host reads ───────────▶ the unanswered writes and the catalog ───▶ read
//!   the server goes on ─────▶ the answers that stand, as of when ──────▶ read
//!                                                                         │
//!   the host ◀── which entities changed ◀─────────────────────────────────┘
//! ```
//!
//! Every job and every read is sent to the store's thread while the state
//! lock is held, so the order they run in is the order the reactor saw
//! things happen: a read never sees a write as unanswered and taken at once
//! out of order.
//!
//! A read may be for a question, and is then held to the server's last answer
//! to it ([`crate::persist::answered`]). The store knows the answer; how far
//! the server has gone on since without changing it is known here, and goes
//! along with each read by its value.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use instant_core::attrs::AttrsStore;
use instant_core::compact::{CompactDiff, Eid};
use instant_core::store::step_changes_attrs;
use instant_core::value::Value as CoreValue;
use tokio::sync::watch;

use super::writes::AsOf;
use super::{Attributes, PendingMutation, Reactor, ReactorState, Steps};
use crate::error::{ClientError, Result};
use crate::persist::answered::{Answered, Asking, Spoken, Told};
use crate::persist::device::{Brought, Coverage, Follow, Kept, Rows, Scope};
use crate::persist::laid::{Wait, Waiting};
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

    fn tell(&self, told: Told) {
        match told {
            Told::These(ids) => self.note(ids),
            Told::Any => self.note_any(),
        }
    }

    fn take(&self) -> DeviceChanged {
        std::mem::take(&mut *self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
    }
}

/// What the reactor keeps for the device's copy between changes.
#[derive(Default)]
pub(super) struct DeviceState {
    changes: Arc<Changes>,
    /// Held once more by each job that is still to note a change a host was
    /// shown already.
    to_note: Arc<()>,
    /// Held by whoever is bringing an older store's file records: a second
    /// bringer waits, then finds none left.
    older_files: Arc<tokio::sync::Mutex<()>>,
    /// The same for its rows. Apart from the records': a host waits for
    /// those alone, and the rows take far longer.
    older_rows: Arc<tokio::sync::Mutex<()>>,
    /// Each attribute's name and kind by its id, as `read_by` has it.
    kept: HashMap<Arc<str>, Option<Kept>>,
    /// What each query covers, by its hash, as `read_by` has it.
    coverage: HashMap<String, Arc<Coverage>>,
    /// The server's attributes `kept` and `coverage` were read by.
    read_by: Option<Attributes>,
    /// The attributes a page's read has had an index made of: a later read
    /// by them sends the store nothing to make.
    indexed: Arc<std::sync::Mutex<HashSet<String>>>,
    /// What [`waiting`] last worked out, and what it was worked out from.
    waiting: Mutex<Option<Worked>>,
    not_kept: Arc<Mutex<NotKept>>,
    asked: Asked,
}

/// The questions reads were for, as far as the reactor has to know of them.
#[derive(Default)]
struct Asked {
    /// What each is kept under. The next answer to one of them is looked at
    /// for what a host has to let go of.
    keys: Mutex<HashSet<String>>,
    /// Held once more by each read for a question, and by each answer to
    /// one, that the store's thread is still to run.
    on_their_way: Arc<()>,
    /// Of each question something was shown beside the answer to: the lowest
    /// number at which that may have to go. The store's thread leaves it
    /// here after each read and each answer.
    due: Arc<Mutex<HashMap<String, i64>>>,
}

impl Asked {
    /// For what the store's thread is to do for the question `key`, when any
    /// read was for it.
    fn about(&self, key: &str) -> Option<Judging> {
        lock(&self.keys).contains(key).then(|| self.judging())
    }

    fn judging(&self) -> Judging {
        Judging { due: self.due.clone(), _on_its_way: self.on_their_way.clone() }
    }
}

/// Goes along with what the store's thread does for a question.
struct Judging {
    due: Arc<Mutex<HashMap<String, i64>>>,
    _on_its_way: Arc<()>,
}

impl Judging {
    fn over(&self, tx: &Tx<'_>) {
        *lock(&self.due) = tx.beside.due();
    }
}

/// The writes the server took and the store could not keep, by their event
/// ids: their values are nowhere but in the line.
#[derive(Default)]
struct NotKept {
    writes: HashSet<String>,
    /// Another number each time one is added.
    turn: u64,
}

struct Worked {
    line: u64,
    not_kept: u64,
    waiting: Arc<Waiting>,
}

fn lock<T>(held: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What one change of a query's base needs beside the change, gathered
/// under the state lock for the store's thread.
pub(super) struct Gathered {
    kept: Vec<Option<Kept>>,
    coverage: Arc<Coverage>,
    removable: Vec<Eid>,
    /// What a write names is not removed, whoever lets go of it.
    waiting: Arc<Waiting>,
    /// The base holds every transaction of the server's up to this one.
    upto: i64,
    /// When a host read the device's rows for this query.
    asked: Option<Judging>,
    changes: Arc<Changes>,
    _to_note: Arc<()>,
}

impl Gathered {
    /// Write what the answer says into the device's copy, `diff`, and say
    /// what changed, and what else a host that read for the query has to read
    /// again. `change` is what the answer says otherwise than it last did,
    /// when that is known. Called once the store's copy of the answer, which
    /// is kept under `key`, is as `answered` says.
    pub(super) fn take(
        &self,
        tx: &mut Tx<'_>,
        key: &str,
        diff: &CompactDiff,
        change: Option<&CompactDiff>,
        answered: &Answered<'_>,
    ) -> crate::persist::Result<()> {
        let removable = match self.removable.as_slice() {
            [] => Vec::new(),
            some => tx.unwritten(some, &self.waiting)?,
        };
        let mut changed = tx.device_merge(&Brought {
            diff,
            change,
            kept: &self.kept,
            coverage: &self.coverage,
            removable: &removable,
            upto: self.upto,
        })?;
        if let Some(asked) = &self.asked {
            let told = tx.answered(key, answered, &self.waiting)?;
            asked.over(tx);
            match told {
                Told::Any => return Ok(self.changes.note_any()),
                Told::These(mut told) => {
                    let named: HashSet<&Eid> = changed.iter().collect();
                    told.retain(|id| !named.contains(id));
                    changed.extend(told);
                }
            }
        }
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
    let asked = s.device.asked.about(hash);
    let waiting = if removed.is_empty() && asked.is_none() { Waiting::none() } else { waiting(s) };
    let ReactorState {
        catalogs,
        queries,
        device,
        ..
    } = s;
    let attrs = catalogs.server()?;
    let is_read_by = |held: &Attributes| Arc::ptr_eq(held, &attrs.attrs);
    if !device.read_by.as_ref().is_some_and(is_read_by) || device.coverage.len() > 512 {
        device.read_by = Some(attrs.attrs.clone());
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
    let removable = removed
        .iter()
        .filter(|id| {
            let held_elsewhere = queries.iter().any(|(other, sub)| {
                other != hash && sub.server_store.as_ref().is_some_and(|store| store.has_entity(id))
            });
            !held_elsewhere && !store.has_entity(id)
        })
        .cloned()
        .collect();
    Some(Gathered {
        kept,
        coverage,
        removable,
        waiting,
        upto: sub.processed_tx_id.unwrap_or(0),
        asked,
        changes: device.changes.clone(),
        _to_note: device.to_note.clone(),
    })
}

/// The writes a read lays over the device's rows, oldest first, and the
/// catalog they are read by.
///
/// They are the ones the server has not answered. What it took is in the
/// rows ([`took`]), where a newer word of the server's may be over it since:
/// laid once more, the older one would hide it. So of a write the server
/// took, only the attributes it made are read here, for as long as the
/// catalog may lack them; and all of it when the store could not keep it.
fn waiting(s: &ReactorState) -> Arc<Waiting> {
    let attrs = s.catalogs.all();
    let not_kept = lock(&s.device.not_kept);
    let mut held = lock(&s.device.waiting);
    let line = s.pending_mutations.turn();
    if let Some(worked) = &*held {
        if (worked.line, worked.not_kept) == (line, not_kept.turn) && Arc::ptr_eq(&worked.waiting.attrs.attrs, &attrs.attrs)
        {
            return worked.waiting.clone();
        }
    }
    let writes = s
        .pending_mutations
        .iter()
        .filter_map(|m| {
            let steps = if m.tx_id.is_some() && !not_kept.writes.contains(&m.client_event_id) {
                m.changes_attrs().then(|| m.catalog_steps())?
            } else {
                m.steps_by(attrs)
            };
            Some(Wait { steps, made_at_ms: m.created_at_ms, changes_catalog: m.changes_attrs() })
        })
        .collect();
    let waiting = Arc::new(Waiting { attrs: attrs.clone(), writes });
    *held = Some(Worked { line, not_kept: not_kept.turn, waiting: waiting.clone() });
    waiting
}

/// The server took the writes `members` names, as its transaction `tx_id`:
/// they go into the device's copy. Called while they are still in the line,
/// unanswered.
pub(super) fn took(s: &mut ReactorState, members: &[String], tx_id: Option<i64>) {
    let Some(durable) = s.writes.durable.clone() else { return };
    // The server always says which it was. Should it not, it is one that no
    // answer so far holds.
    let answered = || s.queries.values().filter_map(|sub| sub.processed_tx_id).max().unwrap_or(0);
    let upto = tx_id.unwrap_or_else(|| answered() + 1);
    let attrs = s.catalogs.all().clone();
    let members: HashSet<&str> = members.iter().map(String::as_str).collect();
    let mut taken = Vec::new();
    let mut names = Vec::new();
    for m in s.pending_mutations.iter() {
        let steps = if members.contains(m.client_event_id.as_str()) {
            names.push(m.client_event_id.clone());
            Some(m.steps_by(&attrs))
        } else {
            // One taken before may have made the attributes these set.
            (m.tx_id.is_some() && m.changes_attrs()).then(|| m.catalog_steps())
        };
        taken.extend(steps.map(|steps| Wait {
            steps,
            made_at_ms: m.created_at_ms,
            changes_catalog: m.changes_attrs(),
        }));
    }
    if names.is_empty() {
        return;
    }
    let named = named_by(taken.iter().flat_map(|write| write.steps.iter()));
    let taken = Arc::new(Waiting { attrs, writes: taken });
    let (changes, lost_changes) = (s.device.changes.clone(), s.device.changes.clone());
    let not_kept = s.device.not_kept.clone();
    durable.submit_or(
        "keep what the server took",
        move |tx| {
            changes.note(tx.device_apply(&taken, upto)?);
            Ok(())
        },
        move || {
            {
                let mut not_kept = lock(&not_kept);
                not_kept.writes.extend(names);
                not_kept.turn += 1;
            }
            lost_changes.note(named);
        },
    );
}

/// The entities `steps` name.
fn named_by<'s>(steps: impl Iterator<Item = &'s Vec<CoreValue>>) -> Vec<Eid> {
    let mut seen: HashSet<&str> = HashSet::new();
    steps.filter_map(|step| entity_of(step)).filter(|id| seen.insert(id)).map(Eid::of).collect()
}

/// A write entered the line, or left it with no answer that the device's
/// rows took (refused, taken back). Called once the line is as it is now.
///
/// What it names reads differently from here on, and the host is told at
/// once. A delete changes more than it names: the holders of links to what
/// it deletes, and what goes with it. So does a step that finds its entity
/// by a value, and one that changes the catalog the other writes are read
/// by.
pub(super) fn wrote(s: &ReactorState, write: &PendingMutation) {
    let steps = write.steps_by(s.catalogs.all());
    s.device.changes.note(named_by(steps.iter()));
    let reaches = |step: &Vec<CoreValue>| {
        step.first().and_then(CoreValue::as_str) == Some("delete-entity")
            || step.get(1).is_some_and(CoreValue::is_array)
            || step_changes_attrs(step)
    };
    if steps.iter().any(reaches) {
        tell_what_is_reached(s);
    }
}

/// The attributes known are others now, and a write that waits may do
/// another thing by them. The host is told of each row that reads
/// differently.
pub(super) fn catalog_changed(s: &ReactorState) {
    let attrs = s.catalogs.all();
    fn rows(steps: &Steps) -> Vec<Option<&str>> {
        steps.iter().map(|step| entity_of(step)).collect()
    }
    // A write that calls its attributes by name may name another row than it
    // did: a link may be held at its other end now. Or one of its steps does
    // something only since now, or no more. One that nobody read has nothing
    // to differ from.
    let mut named: Vec<Steps> = Vec::new();
    for write in s.pending_mutations.iter() {
        let Some(before) = write.facts.steps.last() else { continue };
        let now = write.steps_by(attrs);
        if rows(&before) != rows(&now) {
            named.extend([before, now]);
        }
    }
    s.device.changes.note(named_by(named.iter().flat_map(|steps| steps.iter())));
    let was_read = lock(&s.device.waiting).is_some();
    if was_read && !s.pending_mutations.is_empty() {
        tell_what_is_reached(s);
    }
}

/// Tell the host what the waiting writes change beside what they name. The
/// store works it out, and nobody waits for it.
fn tell_what_is_reached(s: &ReactorState) {
    let Some(durable) = &s.writes.durable else { return };
    let waiting = waiting(s);
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    // Sent here.
    drop(durable.begin_read(move |tx| {
        changes.note(tx.reached(&waiting)?);
        drop(to_note);
        Ok(())
    }));
}

/// The server has gone on to transaction `upto`, and says of every query it
/// serves, but for the `named`, that its answer stands. What a host was shown
/// beside such an answer, as newer than it, may be older than it now.
///
/// A frame that leaves nothing to look at, the usual one, sends the store
/// nothing.
pub(super) fn went_on(s: &ReactorState, named: &[String], upto: i64) {
    let Some(durable) = &s.writes.durable else { return };
    let asked = &s.device.asked;
    // A read that is still to run may show more than is known here.
    let on_their_way = Arc::strong_count(&asked.on_their_way) > 1;
    let moved: Vec<(String, AsOf)> = {
        let due = lock(&asked.due);
        if due.is_empty() && !on_their_way {
            return;
        }
        let keys = lock(&asked.keys);
        let is_due = |key: &String| match on_their_way {
            true => keys.contains(key),
            false => due.get(key).is_some_and(|least| *least <= upto),
        };
        let served = s.queries.iter().filter(|(key, sub)| sub.served && is_due(key) && !named.contains(key));
        served.map(|(key, sub)| (key.clone(), sub.on_disk.as_of(sub.processed_tx_id))).collect()
    };
    if moved.is_empty() {
        return;
    }
    let (waiting, judging) = (waiting(s), asked.judging());
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    // Sent here.
    drop(durable.begin_read(move |tx| {
        let moved: Vec<(String, i64)> =
            moved.into_iter().filter_map(|(key, as_of)| Some((key, as_of.now()?))).collect();
        let told = tx.went_on(&moved, &waiting);
        judging.over(tx);
        changes.tell(told?);
        drop(to_note);
        Ok(())
    }));
}

/// The namespaces a scope reaches, each with whether the answer to its
/// question speaks of the rows there. `None` when a link leads to a
/// namespace nobody here knows.
fn spaces_of(scope: &Scope, attrs: &AttrsStore) -> Option<HashMap<Arc<str>, Spoken>> {
    fn reach(
        follows: &[Follow],
        spoken: Spoken,
        attrs: &AttrsStore,
        spaces: &mut HashMap<Arc<str>, Spoken>,
    ) -> Option<()> {
        for follow in follows {
            let (space, label) = follow.attr.split_once('/')?;
            let there = if follow.reverse { space } else { attrs.fwd_ident(space, label)?.rev_etype()? };
            let spoken = if follow.for_filter { Spoken::Not } else { spoken };
            spaces.entry(Arc::from(there)).and_modify(|held| *held = held.and(spoken)).or_insert(spoken);
            reach(&follow.follow, spoken, attrs, spaces)?;
        }
        Some(())
    }
    let mut spaces = HashMap::from([(Arc::from(scope.ns.as_str()), Spoken::Of)]);
    reach(&scope.follow, Spoken::Of, attrs, &mut spaces)?;
    Some(spaces)
}

/// What a host reads of the device's copy.
enum Read {
    Scope(Scope),
    /// Entities by their ids, for the questions kept under `asked`.
    Entities { ids: Vec<Eid>, asked: Vec<String> },
}

impl Read {
    /// What the questions it is for are kept under.
    fn asked(&self) -> Vec<String> {
        match self {
            Read::Scope(scope) => scope.asked.iter().map(|asked| asked.key.clone()).collect(),
            Read::Entities { asked, .. } => asked.clone(),
        }
    }
}

impl Reactor {
    /// The entities of `scope`, and those its links lead to, as this device
    /// holds them: what any query brought and what the server took of this
    /// device's writes, with the writes it has not answered laid on top.
    /// Nothing is asked of the server.
    ///
    /// A scope that says which question it is for ([`Scope::for_question`])
    /// leaves out what only looks like one of the question's rows, and is in
    /// the scope by facts the server's last answer has no word of.
    pub async fn device_read(&self, scope: Scope) -> Result<Rows> {
        self.read_device(Read::Scope(scope)).await
    }

    /// The entities `ids` name, as this device holds them
    /// ([`Reactor::device_read`]); `gone` names those it holds nothing of.
    ///
    /// `asked` names the questions a host reads them for, each once and by
    /// what it is kept under ([`crate::query_hash`]). Every entity is handed
    /// over, and `left_out` says for each question which of them it does not
    /// show, though by their facts they may look like its rows.
    pub async fn device_entities(&self, ids: Vec<String>, asked: Vec<String>) -> Result<Rows> {
        let ids = ids.iter().map(|id| Eid::of(id)).collect();
        self.read_device(Read::Entities { ids, asked }).await
    }

    async fn read_device(&self, read: Read) -> Result<Rows> {
        let wait = {
            let s = self.state.read().await;
            let durable = s
                .writes
                .durable
                .as_ref()
                .ok_or_else(|| ClientError::Persistence("this client keeps no store to read".to_string()))?;
            let waiting = waiting(&s);
            let changes = s.device.changes.clone();
            // A page is read by an index, made the first time one is read by
            // it: the making is sent here, before the read, so the read
            // finds it.
            let wanted = match &read {
                Read::Scope(scope) => scope.indexes(),
                Read::Entities { .. } => Default::default(),
            };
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
            // How far the server had got with each question as this is sent.
            let as_of = |key: &String| s.queries.get(key).map(|sub| sub.on_disk.as_of(sub.processed_tx_id));
            let asked: Vec<(String, Option<AsOf>)> =
                read.asked().into_iter().map(|key| (key.clone(), as_of(&key))).collect();
            let judging = (!asked.is_empty()).then(|| s.device.asked.judging());
            let spaces = match &read {
                Read::Scope(scope) if scope.asked.is_some() => {
                    lock(&s.device.asked.keys).extend(asked.iter().map(|(key, _)| key.clone()));
                    spaces_of(scope, s.catalogs.all())
                }
                _ => None,
            };
            durable.begin_read(move |tx| {
                let asked: Vec<(String, Option<i64>)> =
                    asked.into_iter().map(|(key, as_of)| (key, as_of.and_then(|as_of| as_of.now()))).collect();
                let rows = match &read {
                    Read::Entities { ids, .. } => tx.device_entities_for(ids, &asked, &waiting),
                    Read::Scope(scope) => {
                        let upto = asked.first().and_then(|(_, upto)| *upto);
                        tx.device_read_for(scope, &Asking { upto, spaces }, &waiting)
                    }
                };
                if let Some(judging) = &judging {
                    judging.over(tx);
                }
                let rows = rows?;
                // Rows that came since the write did may be ones it changes.
                changes.note(tx.laid.reached());
                Ok(rows)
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

    /// [`Reactor::take_device_changes`], with what the client has shown and
    /// the store is still to write: a host that was shown a query's rows and
    /// reads the device next finds them there.
    pub async fn settled_device_changes(&self) -> Result<DeviceChanged> {
        let (noted, changes) = {
            let s = self.state.read().await;
            // A read comes behind every job sent so far. Nobody waits for one
            // when no job holds this.
            let on_its_way = Arc::strong_count(&s.device.to_note) > 1;
            let durable = s.writes.durable.as_ref().filter(|_| on_its_way);
            (durable.map(|durable| durable.begin_read(|_| Ok(()))), s.device.changes.clone())
        };
        if let Some(noted) = noted {
            noted.await?;
        }
        Ok(changes.take())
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

    /// The attributes the rows are read by, once any are known.
    async fn catalog(&self) -> Option<AttrsStore> {
        let s = self.state.read().await;
        s.catalogs.stated().map(|_| s.catalogs.all().clone())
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
                    if let Some(attrs) = attrs {
                        tx.delete_again(&attrs)?;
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
#[path = "reactor_answered_tests.rs"]
mod answered_tests;

#[cfg(test)]
#[path = "reactor_by_hand.rs"]
mod by_hand;

#[cfg(test)]
#[path = "reactor_newest_tests.rs"]
mod newest_tests;

#[cfg(test)]
#[path = "reactor_said_tests.rs"]
mod said_tests;

#[cfg(test)]
#[path = "reactor_device_tests.rs"]
mod tests;
