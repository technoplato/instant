//! The reactor's side of the device's one copy of every entity
//! ([`crate::persist::device`]): what it gathers, under its own lock, for
//! the store's thread to write, and what a host reads back.
//!
//! ```text
//!   a query's base changed ─▶ gather (names, coverage, who else holds) ─▶ job
//!   the server took writes ─▶ their steps and the catalog ─────────────▶ job
//!   one speaks over another ▶ restate (what the open answers say) ─────▶ job
//!   a write came or went ───▶ what it changes and does not name ───────▶ read
//!   the attributes changed ─▶ what the waiting writes now change ──────▶ read
//!   a host reads ───────────▶ the unanswered writes and the catalog ───▶ read
//!   the server goes on ─────▶ the answers that stand, as of when ──────▶ read
//!   it says more of one ────▶ what the open answers say of the others ─▶ read
//!                                                                         │
//!   the host ◀── which entities changed ◀─────────────────────────────────┘
//! ```
//!
//! Every job and every read is sent to the store's thread while the state
//! lock is held, so the order they run in is the order the reactor saw
//! things happen: a read never sees a write as unanswered and taken at once
//! out of order.
//!
//! # What a row says
//!
//! Several answers may speak of one entity, and so may this device's own
//! writes. They arrive in any order, and the device has one row for them
//! all. The server's transactions are the clock: an answer holds all of them
//! up to one, or each of its rows up to one of its own ([`ByRows`]), and a
//! write was taken as one. Of each field the row says what the newest of them
//! does:
//!
//! ```text
//!   an answer up to 7:   text "a"  ─────────────╮
//!   this device's write, taken as 8:   text "b" ┼─▶  "b", in whichever order they came
//!   an answer up to 9:   text "a"  ─────────────╯    and then "a": someone put it back
//! ```
//!
//! Most of that is settled as each is written: the answer goes over the row,
//! and over it go the writes taken as later transactions than it holds
//! ([`taken_since`]). What cannot be seen from there is put down as a doubt
//! ([`Doubts`]): a row that an answer newer than what was just written also
//! speaks of. The server is silent about an answer that is what it was, and
//! that silence is news too, when a write or another answer said otherwise
//! meanwhile. At the end of each step the open answers say the rows in doubt
//! once more, the oldest first ([`restate`]).
//!
//! # What a host is told
//!
//! It reads by their ids the entities it is told of, so whatever it would
//! find now by reading everything again has to be named: a row that says
//! something else, a row that a question shows from now on or no longer, and
//! what a row links to from now on, which may lie here as it always did
//! ([`Leads`]).
//!
//! A read may be for a question, and is then held to the server's last answer
//! to it ([`crate::persist::answered`]). The store knows the answer; how far
//! the server has gone on since without changing it is known here, and goes
//! along with each read by its value. So does which questions are open: one
//! can tell of a row that another one's answer lacks.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use instant_core::attrs::AttrsStore;
use instant_core::compact::{CompactDiff, CompactStore, Datom, Eid};
use instant_core::store::step_changes_attrs;
use instant_core::utils::object::immutable_deep_merge;
use instant_core::value::Value as CoreValue;
use tokio::sync::watch;

use super::writes::AsOf;
use super::{beneath, Attributes, Followed, Heard, PendingMutation, QuerySub, Reactor, ReactorState, Steps};
use crate::error::{ClientError, Result};
use crate::persist::answered::{Answered, Asking, Contested, Due, KeptList, Link, Open};
use crate::persist::answered::{Report, Spoken, Stands, Told, Word};
use crate::persist::device::{name_of, Brought, Coverage, Follow, Kept, Leads, Removed, Rows, Scope};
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
    /// The server's attributes `kept` was read by.
    read_by: Option<Attributes>,
    /// The attributes a page's read has had an index made of: a later read
    /// by them sends the store nothing to make.
    indexed: Arc<std::sync::Mutex<HashSet<String>>>,
    /// What [`waiting`] last worked out, and what it was worked out from.
    waiting: Mutex<Option<Worked>>,
    not_kept: Arc<Mutex<NotKept>>,
    asked: Asked,
    doubts: Doubts,
    /// Of the scopes read so far.
    leads: Mutex<Arc<Leads>>,
}

/// The rows that may say something older than an open answer does.
#[derive(Default)]
struct Doubts {
    /// Each with a transaction: the answers that have come to it say the row
    /// again.
    rows: Arc<Mutex<HashMap<Eid, i64>>>,
    /// Up to this transaction, each open answer that holds what a write of
    /// this device's changed says of it what the write does, or the row is
    /// in doubt.
    held_to: i64,
}

impl Doubts {
    fn note(&self, id: &Eid, from: i64) {
        note_in(&mut lock(&self.rows), id, from);
    }
}

fn note_in(rows: &mut HashMap<Eid, i64>, id: &Eid, from: i64) {
    match rows.get_mut(id) {
        Some(held) => *held = from.min(*held),
        None => {
            rows.insert(id.clone(), from);
        }
    }
}

impl DeviceState {
    /// Names are read by these attributes from here on.
    fn reads_by(&mut self, attrs: &AttrsStore) {
        let is_read_by = |held: &Attributes| Arc::ptr_eq(held, &attrs.attrs);
        if !self.read_by.as_ref().is_some_and(is_read_by) {
            self.read_by = Some(attrs.attrs.clone());
            self.kept.clear();
        }
    }

    fn name(&mut self, attrs: &AttrsStore, id: &Arc<str>) -> Option<Kept> {
        if let Some(kept) = self.kept.get(id) {
            return kept.clone();
        }
        let kept = attrs.get_attr(id).map(Kept::of);
        self.kept.insert(id.clone(), kept.clone());
        kept
    }

    fn leads(&self) -> Arc<Leads> {
        lock(&self.leads).clone()
    }

    /// A host reads across these links.
    fn is_led_by(&self, follows: &[Follow]) {
        for follow in follows {
            if !follow.reverse {
                let mut leads = lock(&self.leads);
                if !leads.contains(&*follow.attr) {
                    Arc::make_mut(&mut leads).insert(Arc::from(&*follow.attr));
                }
            }
            self.is_led_by(&follow.follow);
        }
    }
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
    /// The same, by those that may leave out a row and tell no host of it.
    leave_out: Arc<()>,
    known: Arc<Mutex<Known>>,
}

/// What the store's thread knows of them. It leaves it here after each read
/// and each answer.
#[derive(Default)]
struct Known {
    /// Of each question something was shown beside the answer to: when that
    /// may have to go.
    due: HashMap<String, Due>,
    /// The attributes, by name, that a question looks at in other rows than
    /// its own.
    looked_at: Arc<HashSet<Arc<str>>>,
    /// The questions that leave out a row another one can tell of.
    contested: Contested,
}

impl Asked {
    /// For what the store's thread is to do for the question `key`, when any
    /// read was for it.
    fn about(&self, key: &str) -> Option<Judging> {
        lock(&self.keys).contains(key).then(|| self.judging())
    }

    fn judging(&self) -> Judging {
        Judging { known: self.known.clone(), _on_its_way: self.on_their_way.clone(), _leaves_out: None }
    }

    /// For what may leave out a row and tell no host of it.
    fn leaving_out(&self) -> Judging {
        Judging { _leaves_out: Some(self.leave_out.clone()), ..self.judging() }
    }

    /// Whether what a step says may bring another row to a question than the
    /// one it names.
    fn looks_at(&self, step: &[CoreValue], attrs: &AttrsStore) -> bool {
        let looked_at = &lock(&self.known).looked_at;
        let attr = || step.get(2).and_then(CoreValue::as_str).and_then(|id| attrs.get_attr(id));
        !looked_at.is_empty() && attr().is_some_and(|attr| looked_at.contains(name_of(attr).as_str()))
    }
}

/// Goes along with what the store's thread does for a question.
struct Judging {
    known: Arc<Mutex<Known>>,
    _on_its_way: Arc<()>,
    _leaves_out: Option<Arc<()>>,
}

impl Judging {
    fn over(&self, tx: &Tx<'_>) {
        let beside = &tx.beside;
        let known = Known { due: beside.due(), looked_at: beside.looked_at(), contested: beside.contested() };
        *lock(&self.known) = known;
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

/// What an answer is to the device's rows, beside what it says.
struct Speaker {
    /// Each attribute it ever stated, by the number its triples carry.
    kept: Vec<Option<Kept>>,
    coverage: Arc<Coverage>,
    /// It holds every transaction of the server's up to this one.
    upto: i64,
    /// This device's writes that the server took as later ones.
    since: Arc<Waiting>,
    leads: Arc<Leads>,
}

impl Speaker {
    /// Write what it says into the device's rows ([`Brought`]), and return
    /// what a host has to read again.
    fn says(
        &self,
        tx: &mut Tx<'_>,
        diff: &CompactDiff,
        change: Option<&CompactDiff>,
        removable: &[Removed],
    ) -> crate::persist::Result<Vec<Eid>> {
        let Speaker { kept, coverage, upto, since, leads } = self;
        tx.device_merge(&Brought { diff, change, kept, coverage, removable, upto: *upto, since, leads })
    }
}

/// What one change of a query's base needs beside the change, gathered
/// under the state lock for the store's thread.
pub(super) struct Gathered {
    speaker: Speaker,
    word: Word,
    stands: Stands,
    removable: Vec<Removed>,
    /// What a write names is not removed, whoever lets go of it.
    waiting: Arc<Waiting>,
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
        let mut changed = self.speaker.says(tx, diff, change, &removable)?;
        if let Some(asked) = &self.asked {
            let told = tx.answered(key, answered, self.word, self.stands, &self.waiting)?;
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

/// The entity a step names, when it names one by its id.
fn entity_of(step: &[CoreValue]) -> Option<&str> {
    step.get(1).and_then(CoreValue::as_str)
}

/// Gather what the device's copy needs to take what `hash`'s base `says`
/// anew, since whose last copy on disk `removed` left the result. One that
/// came back is not removed.
///
/// `upto` is the server's transaction as of which that is said, by this
/// `word`.
///
/// Called once the base is as the server says, with no write on it.
pub(super) fn gather(
    s: &mut ReactorState,
    hash: &str,
    says: &CompactDiff,
    removed: &[Removed],
    upto: i64,
    word: Word,
) -> Option<Gathered> {
    let asked = s.device.asked.about(hash);
    let waiting = if removed.is_empty() && asked.is_none() { Waiting::none() } else { waiting(s) };
    let since = taken_since(s, upto);
    let ReactorState {
        catalogs,
        queries,
        followed,
        device,
        beneath,
        ..
    } = s;
    let left = removed.iter().map(|removed| &removed.id);
    beneath::changed(beneath, queries, says.upserted.iter().map(|(id, _)| id).chain(left), |_| 0);
    let attrs = catalogs.server()?;
    device.reads_by(attrs);
    let sub = queries.get(hash)?;
    let stands = stands(followed, hash, sub);
    let store = sub.server_store.as_ref()?;
    let kept = (0..store.attr_count() as u32)
        .map(|sym| store.attr_is_stated(sym).then(|| device.name(attrs, store.attr_id(sym))).flatten())
        .collect();
    let coverage = sub.coverage(attrs);
    let others = || answers(queries).filter(|(other, ..)| *other != hash);
    let every: Vec<&CompactStore> = others().map(|(.., store, _)| store).collect();
    // Who has a row from later than this is newer about it, though this came
    // later.
    let newer: Vec<(&QuerySub, &CompactStore)> =
        others().filter(|(_, sub, ..)| sub.furthest() > upto).map(|(_, sub, store, _)| (sub, store)).collect();
    let is_newer = |(sub, store): &(&QuerySub, &CompactStore), id: &Eid| {
        sub.said_of(id).upto > upto && store.confirmed(id).is_some()
    };
    for (id, _) in says.upserted.iter().filter(|(id, _)| newer.iter().any(|other| is_newer(other, id))) {
        device.doubts.note(id, upto + 1);
    }
    // Once each, by the last word about it: what the disk refused before
    // comes behind.
    let mut removable: HashMap<&Eid, &Removed> = HashMap::new();
    for left in removed.iter().filter(|left| !store.has_entity(&left.id)) {
        if every.iter().any(|store| store.confirmed(&left.id).is_some()) {
            // What this one said of it goes with it.
            device.doubts.note(&left.id, upto);
        } else {
            removable.entry(&left.id).or_insert(left);
        }
    }
    let removable = removable.into_values().cloned().collect();
    device.doubts.held_to = device.doubts.held_to.min(upto);
    Some(Gathered {
        speaker: Speaker { kept, coverage, upto, since, leads: device.leads() },
        word,
        stands,
        removable,
        waiting,
        asked,
        changes: device.changes.clone(),
        _to_note: device.to_note.clone(),
    })
}

/// The open questions' answers, each with the transaction it has come to.
fn answers(queries: &HashMap<String, QuerySub>) -> impl Iterator<Item = (&String, &QuerySub, &CompactStore, i64)> {
    queries.iter().filter_map(|(hash, sub)| Some((hash, sub, sub.server_store.as_ref()?, sub.processed_tx_id?)))
}

/// The writes of the line that `picked` picks, as they are laid over rows.
/// Of the others the server took, only the steps that make attributes go
/// along: the picked may name those. With none picked there is none.
fn apart(s: &ReactorState, picked: impl Fn(&PendingMutation) -> bool) -> Arc<Waiting> {
    if !s.pending_mutations.iter().any(&picked) {
        return Waiting::none();
    }
    let attrs = s.catalogs.all().clone();
    let laid = |m: &PendingMutation| {
        let steps = match picked(m) {
            true => m.steps_by(&attrs),
            false => (m.tx_id.is_some() && m.changes_attrs()).then(|| m.catalog_steps())?,
        };
        Some(Wait { steps, made_at_ms: m.created_at_ms, changes_catalog: m.changes_attrs() })
    };
    let writes = s.pending_mutations.iter().filter_map(laid).collect();
    Arc::new(Waiting { attrs, writes })
}

/// What the server took of this device's writes as later transactions than
/// `upto`: an answer that has come to that one does not hold them.
fn taken_since(s: &ReactorState, upto: i64) -> Arc<Waiting> {
    apart(s, |m| m.taken_as.is_some_and(|taken| taken > upto))
}

// ---------------------------------------------------------------------------
// How old a word about a row is
// ---------------------------------------------------------------------------

/// When something was said of a row: as of which transaction of the server's,
/// and when it came here. The later of two such words is the newer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SaidAt {
    pub(super) upto: i64,
    came: Option<Instant>,
}

/// How old each row is in a result that the server does not tell of: it is
/// asked for it no more, for the query is a list that its host keeps
/// ([`super::followed`]), or it was not asked yet, and the result is the
/// disk's.
///
/// The number of such a list goes on with the answers to its host's small
/// questions. A row that changed and kept its stamp is told to none of them,
/// and the list goes on without a word of it. So what it has of a row is as
/// old as the answer that the row came with, and no newer with any frame.
///
/// The disk does not say which rows joined a list since it was answered
/// whole. At a launch they count as old as the others.
pub(super) struct ByRows {
    /// Those that were joined to it since.
    joined: HashMap<Eid, SaidAt>,
    others: SaidAt,
    /// No row is as of later than this.
    furthest: i64,
}

impl QuerySub {
    /// The server tells nothing of its rows from here on, until it answers
    /// it whole. They are as of `upto`, unless they went by rows before.
    pub(super) fn goes_by_rows(&mut self, upto: Option<i64>) {
        let others = SaidAt { upto: upto.unwrap_or(0), came: self.last_refresh_at };
        self.by_rows.get_or_insert_with(|| ByRows { joined: HashMap::new(), others, furthest: others.upto });
    }

    /// These rows were joined to it as another answer had them as of `upto`,
    /// and those of `left` are in it no more.
    pub(super) fn has_joined(&mut self, rows: &[Eid], left: &[Removed], upto: i64) {
        let Some(by_rows) = &mut self.by_rows else { return };
        let said = SaidAt { upto, came: Some(Instant::now()) };
        by_rows.joined.extend(rows.iter().map(|id| (id.clone(), said)));
        by_rows.furthest = by_rows.furthest.max(upto);
        for Removed { id, .. } in left {
            by_rows.joined.remove(id);
        }
    }

    /// When the server said what this result has of a row.
    pub(super) fn said_of(&self, id: &Eid) -> SaidAt {
        match &self.by_rows {
            Some(by_rows) => by_rows.joined.get(id).copied().unwrap_or(by_rows.others),
            None => SaidAt { upto: self.processed_tx_id.unwrap_or(0), came: self.last_refresh_at },
        }
    }

    /// It has no row from later than this.
    fn furthest(&self) -> i64 {
        self.by_rows.as_ref().map_or(self.processed_tx_id.unwrap_or(0), |by_rows| by_rows.furthest)
    }

    /// The server tells of each change in it, and says with every frame that
    /// the rest of it stands.
    pub(super) fn is_told_on(&self) -> bool {
        self.served && self.by_rows.is_none()
    }
}

// ---------------------------------------------------------------------------
// Rows in doubt
// ---------------------------------------------------------------------------

/// Hold the writes that were taken as transactions after `from` and up to
/// `to` against the answers that have come to them. An answer that says
/// otherwise has it from somebody who wrote later: the row is in doubt.
///
/// A step that finds its entity by a value is not looked at.
fn hold(s: &mut ReactorState, from: i64, to: i64) {
    let ReactorState {
        catalogs,
        queries,
        device,
        pending_mutations,
        ..
    } = s;
    let Some(server) = catalogs.server() else { return };
    let Some(furthest) = answers(queries).map(|(_, sub, ..)| sub.furthest()).max() else { return };
    let attrs = catalogs.all();
    let is_meant = |taken: &i64| from < *taken && *taken <= to.min(furthest);
    let meant: Vec<(i64, Steps)> = pending_mutations
        .iter()
        .filter_map(|m| Some((m.taken_as.filter(is_meant)?, m.steps_by(attrs))))
        .collect();
    // What they say last of each entity.
    let mut last: HashMap<Eid, Vec<(i64, &[CoreValue])>> = HashMap::new();
    for (taken, steps) in meant.iter().rev() {
        for step in steps.iter().rev() {
            let Some(id) = entity_of(step).map(Eid::of) else { continue };
            let later = last.entry(id).or_default();
            if !later.iter().any(|(_, later)| speaks_over(later, step, attrs)) {
                later.push((*taken, step.as_slice()));
            }
        }
    }
    if last.is_empty() {
        return;
    }
    for (_, sub, store, _) in answers(queries) {
        let coverage = sub.coverage(server);
        for (id, steps) in &last {
            let Some((base, said)) = store.confirmed(id) else { continue };
            let upto = sub.said_of(id).upto;
            let is_undone = |(taken, step): &&(i64, &[CoreValue])| {
                *taken <= upto && says_otherwise(base, said, &coverage, step, attrs)
            };
            if let Some(from) = steps.iter().filter(is_undone).map(|(taken, _)| *taken).min() {
                device.doubts.note(id, from);
            }
        }
    }
}

pub(super) fn kind_of(step: &[CoreValue]) -> &str {
    step.first().and_then(CoreValue::as_str).unwrap_or_default()
}

/// Whether nothing is left of what `step` did once a later one of the same
/// entity's was done. What a delete took stays away though the entity is
/// made again.
fn speaks_over(later: &[CoreValue], step: &[CoreValue], attrs: &AttrsStore) -> bool {
    const DELETE: &str = "delete-entity";
    if kind_of(later) == DELETE || kind_of(step) == DELETE {
        return kind_of(later) == DELETE;
    }
    let (Some(attr), Some(of)) = (later.get(2), step.get(2)) else { return false };
    let holds_one = || attr.as_str().and_then(|id| attrs.get_attr(id)).is_some_and(|attr| attr.has_ea());
    attr == of
        && match kind_of(later) {
            "deep-merge-triple" => false,
            "add-triple" if holds_one() => true,
            _ => later.get(3) == step.get(3),
        }
}

/// Whether an answer says otherwise of an entity it holds, `said`, than a
/// step did that the server took before.
fn says_otherwise(
    base: &CompactStore,
    said: &[Datom],
    coverage: &Coverage,
    step: &[CoreValue],
    attrs: &AttrsStore,
) -> bool {
    if kind_of(step) == "delete-entity" {
        return true;
    }
    let (Some(id), Some(value)) = (step.get(2).and_then(CoreValue::as_str), step.get(3)) else { return false };
    let Some(attr) = attrs.get_attr(id) else { return false };
    let said = base.attr_sym(id).map_or(&[][..], |sym| CompactStore::values_of(said, sym));
    let is_said = said.iter().any(|held| held.v.eq_value(value));
    match kind_of(step) {
        // It says another value, or all there are.
        "add-triple" => !is_said && (attr.has_ea() && !said.is_empty() || coverage.says_all_of(&name_of(attr))),
        "retract-triple" => is_said,
        "deep-merge-triple" => said.iter().any(|held| {
            let held = held.v.to_value();
            immutable_deep_merge(&held, value) != held
        }),
        _ => false,
    }
}

/// Let the open answers say the rows in doubt once more, the oldest word
/// first. Called at the end of each step that may have left one.
///
/// Of two as of the same transaction, the one that came last is the newer:
/// what it says otherwise is from a later one, which it holds already.
///
/// A row stays in doubt for as long as an answer that goes on with every
/// frame holds it and has not come as far: what that one says of it now may
/// be older than what the row says.
pub(super) fn restate(s: &mut ReactorState) {
    let doubts = std::mem::take(&mut *lock(&s.device.doubts.rows));
    if doubts.is_empty() {
        return;
    }
    let Some(durable) = s.writes.durable.clone() else { return };
    let mut due: Vec<(SaidAt, String, Vec<&Eid>)> = Vec::new();
    for (hash, sub, store, _) in answers(&s.queries) {
        let mut by_age: BTreeMap<SaidAt, Vec<&Eid>> = BTreeMap::new();
        for (id, from) in doubts.iter().filter(|(id, _)| store.confirmed(id).is_some()) {
            let said = sub.said_of(id);
            if *from <= said.upto {
                by_age.entry(said).or_default().push(id);
            } else if sub.is_told_on() {
                s.device.doubts.note(id, *from);
            }
        }
        due.extend(by_age.into_iter().map(|(said, ids)| (said, hash.clone(), ids)));
    }
    due.sort_by(|(said, hash, _), (other, of, _)| (said, hash).cmp(&(other, of)));
    let mut again: Vec<(Speaker, CompactDiff)> = Vec::new();
    for (SaidAt { upto, .. }, hash, ids) in due {
        let since = taken_since(s, upto);
        let ReactorState {
            catalogs,
            queries,
            device,
            ..
        } = &mut *s;
        let Some(attrs) = catalogs.server() else { continue };
        let Some(sub) = queries.get(&hash) else { continue };
        let Some(store) = &sub.server_store else { continue };
        let diff = store.restated(ids);
        device.reads_by(attrs);
        let kept = diff.attr_ids().iter().map(|id| device.name(attrs, id)).collect();
        let coverage = sub.coverage(attrs);
        again.push((Speaker { kept, coverage, upto, since, leads: device.leads() }, diff));
    }
    if again.is_empty() {
        return;
    }
    beneath::changed(&mut s.beneath, &s.queries, doubts.keys(), |_| 0);
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    let rows = s.device.doubts.rows.clone();
    durable.submit_or(
        "say rows again",
        move |tx| {
            for (speaker, diff) in &again {
                changes.note(speaker.says(tx, diff, None, &[])?);
            }
            drop(to_note);
            Ok(())
        },
        move || {
            let mut rows = lock(&rows);
            doubts.iter().for_each(|(id, from)| note_in(&mut rows, id, *from));
        },
    );
}

/// Nobody here asks the query `hash` any more. What it said last of a row
/// may be newer than what the other open answers say. Once the server has
/// gone on as far with those and says that they stand, they are the newer.
/// It says so of none that goes by rows.
pub(super) fn closes(s: &ReactorState, hash: &str) {
    let Some((_, sub, closing, _)) = answers(&s.queries).find(|(asked, ..)| *asked == hash) else { return };
    for (.., store, number) in answers(&s.queries).filter(|(other, sub, ..)| *other != hash && sub.is_told_on()) {
        let closing_is_less = closing.entity_count() < store.entity_count();
        let (less, more) = if closing_is_less { (closing, store) } else { (store, closing) };
        for (id, _) in less.entities().filter(|(id, _)| more.has_entity(id)) {
            s.device.doubts.note(id, sub.said_of(id).upto.max(number + 1));
        }
    }
}

/// These writes left the line, and some before every open answer had come to
/// them. No answer can be held against those any more: what they wrote is in
/// doubt.
pub(super) fn left_early(s: &ReactorState, gone: &[PendingMutation]) {
    let Some(least) = answers(&s.queries).map(|(.., number)| number).min() else { return };
    for write in gone {
        let Some(taken) = write.taken_as.filter(|taken| *taken > least) else { continue };
        for id in named_by(write.tx_steps.iter()) {
            s.device.doubts.note(&id, taken);
        }
    }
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
    let members: HashSet<&str> = members.iter().map(String::as_str).collect();
    let is_member = |m: &PendingMutation| members.contains(m.client_event_id.as_str());
    let taken = apart(s, is_member);
    if taken.writes.is_empty() {
        return;
    }
    let its_name = |m: &PendingMutation| is_member(m).then(|| m.client_event_id.clone());
    let names: Vec<String> = s.pending_mutations.iter().filter_map(its_name).collect();
    let named = named_by(taken.writes.iter().flat_map(|write| write.steps.iter()));
    let mut own: HashMap<Eid, usize> = HashMap::new();
    for id in taken.writes.iter().flat_map(|write| named_by(write.steps.iter())) {
        *own.entry(id).or_default() += 1;
    }
    let own_on = |id: &Eid| own.get(id).copied().unwrap_or(0);
    if taken.writes.iter().flat_map(|write| write.steps.iter()).any(|step| reaches_further(step)) {
        beneath::any_changed(&mut s.beneath, &s.queries, own_on);
    } else {
        beneath::changed(&mut s.beneath, &s.queries, own.keys(), own_on);
    }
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
    for write in s.pending_mutations.iter_mut().filter(|m| is_member(m)) {
        write.taken_as = Some(upto);
    }
    // An answer that holds it may have come first.
    hold(s, upto - 1, upto);
    restate(s);
}

/// Where a job that changes the device's rows says which.
pub(super) struct Noting(Arc<Changes>);

impl Noting {
    pub(super) fn changed(&self, ids: Vec<Eid>) {
        self.0.note(ids);
    }
}

pub(super) fn noting(s: &ReactorState) -> Noting {
    Noting(s.device.changes.clone())
}

/// What a push note says, as of transaction `upto`, went into the device's
/// copy and is in the line: an answer that holds it may have come first.
pub(super) fn pushed(s: &mut ReactorState, upto: i64) {
    hold(s, upto - 1, upto);
    restate(s);
}

/// The entities `steps` name.
fn named_by<'s>(steps: impl Iterator<Item = &'s Vec<CoreValue>>) -> Vec<Eid> {
    let mut seen: HashSet<&str> = HashSet::new();
    steps.filter_map(|step| entity_of(step)).filter(|id| seen.insert(id)).map(Eid::of).collect()
}

/// What the links in `steps` lead to, of those a host reads across.
fn linked_by<'s>(s: &ReactorState, steps: impl Iterator<Item = &'s Vec<CoreValue>>) -> Vec<Eid> {
    let leads = s.device.leads();
    if leads.is_empty() {
        return Vec::new();
    }
    let attrs = s.catalogs.all();
    let is_led = |step: &&Vec<CoreValue>| {
        let attr = step.get(2).and_then(CoreValue::as_str).and_then(|id| attrs.get_attr(id));
        attr.is_some_and(|attr| attr.is_ref() && leads.contains(name_of(attr).as_str()))
    };
    steps.filter(is_led).filter_map(|step| step.get(3).and_then(CoreValue::as_str)).map(Eid::of).collect()
}

/// Whether a step changes more than what it names: the holders of links to
/// what it deletes and what goes with that, an entity it finds by a value, or
/// the catalog the other writes are read by.
fn reaches_further(step: &[CoreValue]) -> bool {
    kind_of(step) == "delete-entity" || step.get(1).is_some_and(CoreValue::is_array) || step_changes_attrs(step)
}

/// A write entered the line. Called once the line is as it is now.
///
/// What it names reads differently from here on, and the host is told at
/// once. What it changes beside, and what a question asks for because of it,
/// is worked out by the store.
pub(super) fn wrote(s: &ReactorState, write: &PendingMutation) {
    let attrs = s.catalogs.all();
    let steps = write.steps_by(attrs);
    s.device.changes.note(named_by(steps.iter()));
    s.device.changes.note(linked_by(s, steps.iter()));
    if steps.iter().any(|step| reaches_further(step) || s.device.asked.looks_at(step, attrs)) {
        tell_what_is_reached(s);
    }
}

/// A write left the line with no answer that the device's rows took: it was
/// refused, or taken back. Called once the line is as it is now.
///
/// The host is told as when it came ([`wrote`]), and of what the write hid
/// beside: what a deleted entity links to, or a link that another had taken
/// the place of. Only the rows know that.
pub(super) fn unwrote(s: &ReactorState, write: &PendingMutation) {
    wrote(s, write);
    let leads = s.device.leads();
    let Some(durable) = s.writes.durable.as_ref().filter(|_| !leads.is_empty()) else { return };
    let steps = write.steps_by(s.catalogs.all());
    let hid_a_link = |step: &&Vec<CoreValue>| match kind_of(step) {
        "delete-entity" => true,
        "add-triple" => {
            let attr = step.get(2).and_then(CoreValue::as_str).and_then(|id| s.catalogs.all().get_attr(id));
            attr.is_some_and(|attr| attr.is_ref() && attr.has_ea() && leads.contains(name_of(attr).as_str()))
        }
        _ => false,
    };
    let holders = named_by(steps.iter().filter(hid_a_link));
    if holders.is_empty() {
        return;
    }
    let waiting = waiting(s);
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    // Sent here.
    drop(durable.begin_read(move |tx| {
        changes.note(tx.device_led_to(&holders, &leads, &waiting)?);
        drop(to_note);
        Ok(())
    }));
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
    let steps = || named.iter().flat_map(|steps| steps.iter());
    s.device.changes.note(named_by(steps()));
    s.device.changes.note(linked_by(s, steps()));
    let was_read = lock(&s.device.waiting).is_some();
    if was_read && !s.pending_mutations.is_empty() {
        tell_what_is_reached(s);
    }
}

/// Tell the host what else it has to read again for the waiting writes than
/// what they name. The store works it out, and nobody waits for it.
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

/// The server has gone on to transaction `upto`, and says of the queries that
/// `is_moved` picks, of those it serves, that their answers stand. What a host
/// was shown beside such an answer, as newer than it, may be older than it
/// now. So may what this device wrote.
///
/// One that comes from before `from`, which the other answers have been held
/// to by now, is held to all since then.
///
/// A frame that leaves nothing to look at, the usual one, sends the store
/// nothing.
pub(super) fn went_on(s: &mut ReactorState, from: i64, upto: i64, is_moved: impl Fn(&str) -> bool) {
    let held_to = s.device.doubts.held_to;
    let from = from.min(held_to);
    if from < upto {
        hold(s, from, upto);
        s.device.doubts.held_to = held_to.max(upto);
    }
    restate(s);
    stand(s, is_moved);
}

/// The answers to the queries that `is_moved` picks, of those the server
/// serves, stand until later than they did, or their host has counted them.
/// Look again at what a host was shown beside them.
pub(super) fn stand(s: &ReactorState, is_moved: impl Fn(&str) -> bool) {
    let Some(durable) = &s.writes.durable else { return };
    let asked = &s.device.asked;
    // A read that is still to run may show more than is known here.
    let on_their_way = Arc::strong_count(&asked.on_their_way) > 1;
    let moved: Vec<(String, AsOf)> = {
        let due = &lock(&asked.known).due;
        if due.is_empty() && !on_their_way {
            return;
        }
        let keys = lock(&asked.keys);
        let is_due = |key: &String, stands: Stands| match on_their_way {
            true => keys.contains(key),
            false => due.get(key).is_some_and(|due| due.has_come(stands)),
        };
        let served = s.queries.iter().filter(|(key, sub)| sub.served && is_moved(key));
        let looked_at = served.filter_map(|(key, sub)| {
            let stands = stands(&s.followed, key, sub);
            is_due(key, stands).then(|| (key.clone(), sub.on_disk.as_of(stands)))
        });
        looked_at.collect()
    };
    if moved.is_empty() {
        return;
    }
    let (waiting, judging) = (waiting(s), asked.judging());
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    // Sent here.
    drop(durable.begin_read(move |tx| {
        let moved: Vec<(String, Stands)> = moved.into_iter().map(|(key, as_of)| (key, as_of.now())).collect();
        let told = tx.went_on(&moved, &waiting);
        judging.over(tx);
        changes.tell(told?);
        drop(to_note);
        Ok(())
    }));
}

/// There is a `report` of the answers to the queries `keys`. A question may
/// show a row by that which its own answer lacks
/// ([`crate::persist::answered`]). Called once the answers themselves were
/// sent to the store.
///
/// Nothing is sent for an answer that has nothing to tell the others.
pub(super) fn spoke(s: &ReactorState, keys: &[String], report: Report) {
    let asked = &s.device.asked;
    let is_read = !keys.is_empty() && !lock(&asked.keys).is_empty();
    let Some(durable) = s.writes.durable.as_ref().filter(|_| is_read) else { return };
    // A read that is still to run may leave out more than is known here.
    let is_heard = !matches!(report, Report::OfAll) || Arc::strong_count(&asked.leave_out) > 1 || {
        let contested = &lock(&asked.known).contested;
        let coverage = |key: &String| Some(s.queries.get(key)?.coverage(s.catalogs.server()?));
        keys.iter().filter_map(coverage).any(|says| contested.hears(&says))
    };
    if !is_heard {
        return;
    }
    let (keys, open) = (keys.to_vec(), open_now(s));
    let (waiting, judging) = (waiting(s), asked.leaving_out());
    let (changes, to_note) = (s.device.changes.clone(), s.device.to_note.clone());
    // Sent here.
    drop(durable.begin_read(move |tx| {
        let told = tx.others_spoke(&keys, &report, &as_they_stand(open), &waiting);
        judging.over(tx);
        changes.tell(told?);
        drop(to_note);
        Ok(())
    }));
}

/// The queries that are open, for a read sent now. Whether one was answered
/// the store knows, also when it was an older client that asked it.
fn open_now(s: &ReactorState) -> Vec<(Open, AsOf)> {
    let Some(attrs) = s.catalogs.stated() else { return Vec::new() };
    let open = |(key, sub): (&String, &QuerySub)| {
        let stands = stands(&s.followed, key, sub);
        let (says, is_told_on) = (sub.coverage(attrs), sub.is_told_on());
        let open = Open { key: Arc::from(key.as_str()), says, stands, is_told_on };
        (open, sub.on_disk.as_of(stands))
    };
    s.queries.iter().map(open).collect()
}

/// The same, asked on the store's thread.
fn as_they_stand(open: Vec<(Open, AsOf)>) -> Arc<Vec<Open>> {
    Arc::new(open.into_iter().map(|(open, as_of)| Open { stands: as_of.now(), ..open }).collect())
}

/// How far the server has got with the answer to a query.
fn stands(followed: &Followed, hash: &str, sub: &QuerySub) -> Stands {
    let Heard { whole, said, stands } = sub.heard;
    let kept = followed.stands_by(hash).then_some(KeptList { counted: said, whole });
    Stands { upto: stands, kept }
}

/// The namespaces a scope reaches, each with whether the answer to its
/// question speaks of the rows there, and the links to those it speaks of.
/// `None` when a link leads to a namespace nobody here knows.
fn reach_of(scope: &Scope, attrs: &AttrsStore) -> Option<(HashMap<Arc<str>, Spoken>, Vec<Link>)> {
    struct Reach<'a> {
        attrs: &'a AttrsStore,
        spaces: HashMap<Arc<str>, Spoken>,
        links: Vec<Link>,
    }
    impl Reach<'_> {
        fn across(&mut self, follows: &[Follow], spoken: Spoken) -> Option<()> {
            for follow in follows {
                let (space, label) = follow.attr.split_once('/')?;
                let there = if follow.reverse { space } else { self.attrs.fwd_ident(space, label)?.rev_etype()? };
                let there: Arc<str> = Arc::from(there);
                let spoken = if follow.for_filter { Spoken::Not } else { spoken };
                self.spaces.entry(there.clone()).and_modify(|held| *held = held.and(spoken)).or_insert(spoken);
                let link = Link { name: Arc::from(follow.attr.as_str()), reverse: follow.reverse, to: there };
                if spoken != Spoken::Not && !self.links.contains(&link) {
                    self.links.push(link);
                }
                self.across(&follow.follow, spoken)?;
            }
            Some(())
        }
    }
    let spaces = HashMap::from([(Arc::from(scope.ns.as_str()), Spoken::Of)]);
    let mut reach = Reach { attrs, spaces, links: Vec::new() };
    reach.across(&scope.follow, Spoken::Of)?;
    Some((reach.spaces, reach.links))
}

/// What a host reads of the device's copy.
enum Read {
    Scope(Scope),
    /// Entities by their ids, each with these `fields` of it or all, for the
    /// questions kept under `asked`.
    Entities { ids: Vec<Eid>, fields: Option<Vec<String>>, asked: Vec<String> },
}

impl Read {
    /// What the questions it is for are kept under.
    fn asked(&self) -> Vec<String> {
        match self {
            Read::Scope(scope) => scope.asked.iter().map(|asked| asked.key.clone()).collect(),
            Read::Entities { asked, .. } => asked.clone(),
        }
    }

    /// Nobody follows what it hands over.
    fn is_made_once(&self) -> bool {
        matches!(self, Read::Scope(scope) if scope.asked.as_ref().is_some_and(|asked| asked.once))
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
        self.device_entities_projected(ids, asked, None).await
    }

    /// [`Reactor::device_entities`], of each entity only the facts its host
    /// uses: those of `fields`, each `namespace/label`. `None`: all of them.
    pub async fn device_entities_projected(
        &self,
        ids: Vec<String>,
        asked: Vec<String>,
        fields: Option<Vec<String>>,
    ) -> Result<Rows> {
        let ids = ids.iter().map(|id| Eid::of(id)).collect();
        self.read_device(Read::Entities { ids, fields, asked }).await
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
            let is_followed = !read.is_made_once();
            if let (Read::Scope(scope), true) = (&read, is_followed) {
                s.device.is_led_by(&scope.follow);
            }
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
            let as_of = |key: &String| s.queries.get(key).map(|sub| sub.on_disk.as_of(stands(&s.followed, key, sub)));
            let asked: Vec<(String, Option<AsOf>)> =
                read.asked().into_iter().map(|key| (key.clone(), as_of(&key))).collect();
            let open = if asked.is_empty() { Vec::new() } else { open_now(&s) };
            let judging = (!asked.is_empty() && is_followed).then(|| s.device.asked.leaving_out());
            let reach = match &read {
                Read::Scope(scope) if scope.asked.is_some() => {
                    if is_followed {
                        lock(&s.device.asked.keys).extend(asked.iter().map(|(key, _)| key.clone()));
                    }
                    reach_of(scope, s.catalogs.all())
                }
                _ => None,
            };
            let (spaces, links) = reach.map_or((None, Vec::new()), |(spaces, links)| (Some(spaces), links));
            durable.begin_read(move |tx| {
                let now = |as_of: Option<AsOf>| as_of.map(|as_of| as_of.now()).unwrap_or_default();
                let asked: Vec<(String, Stands)> =
                    asked.into_iter().map(|(key, as_of)| (key, now(as_of))).collect();
                let open = as_they_stand(open);
                let rows = match &read {
                    Read::Entities { ids, fields, .. } => {
                        tx.device_entities_for(ids, fields.as_deref(), &asked, &open, &waiting)
                    }
                    Read::Scope(scope) => {
                        let stands = asked.first().map(|(_, stands)| *stands).unwrap_or_default();
                        tx.device_read_for(scope, &Asking { stands, spaces, links, open }, &waiting)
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

    /// Take rows that the host has from the server by a way of its own, out
    /// of a file the server's rows were kept in, say. Each entity the device
    /// holds nothing of is one of its rows from here on: found by its id and
    /// in every list the server was not asked for, and there for a write to
    /// change. What is held of another is at least as new, and stays. Returns
    /// the ones that were taken.
    pub async fn take_rows(&self, rows: Vec<(Eid, Vec<crate::persist::device::Fact>)>) -> Result<Vec<Eid>> {
        let durable = self.durable_of_device().await?.0;
        let taken = durable.run(move |tx| tx.device_take(rows)).await?;
        if !taken.is_empty() {
            let s = &mut *self.state.write().await;
            beneath::changed(&mut s.beneath, &s.queries, &taken, |_| 0);
            beneath::look(s);
            s.device.changes.note(taken.clone());
        }
        Ok(taken)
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
                Some(place) => Ok(Some((place, tx.swift_names()?, tx.unanswered_touched()?, tx.taken_touched()?))),
                None => Ok(None),
            })
            .await?;
        let Some((place, names, touched, taken)) = waiting else { return Ok(true) };
        let mut after = place.after.clone();
        let older = tokio::task::spawn_blocking(move || {
            let source = Source::open(&place.source)?;
            let walk = Walk::begin(&source.by_ref(), names, place.after, touched, taken)?;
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
#[path = "reactor_askings_tests.rs"]
mod askings_tests;

#[cfg(test)]
#[path = "reactor_beneath_tests.rs"]
mod beneath_tests;

#[cfg(test)]
#[path = "reactor_brought_tests.rs"]
mod brought_tests;

#[cfg(test)]
#[path = "reactor_by_hand.rs"]
mod by_hand;

#[cfg(test)]
#[path = "reactor_followed_tests.rs"]
mod followed_tests;

#[cfg(test)]
#[path = "reactor_full_list_tests.rs"]
mod full_list_tests;

#[cfg(test)]
#[path = "reactor_newest_tests.rs"]
mod newest_tests;

#[cfg(test)]
#[path = "reactor_once_tests.rs"]
mod once_tests;

#[cfg(test)]
#[path = "reactor_push_tests.rs"]
mod push_tests;

#[cfg(test)]
#[path = "reactor_rows_tests.rs"]
mod rows_tests;

#[cfg(test)]
#[path = "reactor_said_tests.rs"]
mod said_tests;

#[cfg(test)]
#[path = "reactor_told_tests.rs"]
mod told_tests;

#[cfg(test)]
#[path = "reactor_unsaid_tests.rs"]
mod unsaid_tests;

#[cfg(test)]
#[path = "reactor_witness_tests.rs"]
mod witness_tests;

#[cfg(test)]
#[path = "reactor_device_tests.rs"]
mod tests;
