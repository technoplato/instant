//! The write path: a write from the moment it is made to the moment the
//! server has passed it, or refused it, with the disk under each step.
//!
//! ```text
//!   made ────▶ on disk ─▶ shown at once ─▶ sent ─▶ transact-ok ─▶ held until every
//!                │        (over each          │                    query passed it
//!                │         query's rows)      │
//!                │                            ├─ refused ─▶ a refusal: out of the
//!                │                            │             line, kept to look at,
//!                │                            │             send again or discard
//!                │                            └─ failing ─▶ sent again, for as
//!                │                                          long as it takes
//!                └─ read back by the next process, sent under the same id
//! ```
//!
//! Sent means one frame at a time, with as many of the waiting writes in it
//! as may share one: see "Sending" below. In which order, and when a write
//! takes the place of one before it: see "The order of the line". One that
//! names an attribute the server does not have yet is passed over until it
//! has: see "Writes that name their attributes".
//!
//! This file is a child of the reactor's module, so it reaches the reactor's
//! state. It holds everything about writes and about the client's store: the
//! reactor calls into it from a handful of one-line seams.
//!
//! Two layers, kept apart. What the server has confirmed for a query is that
//! query's store. The writes the server has not passed are a list, applied
//! over each query's store whenever either changes. Nothing here folds a
//! local write into a server result, so a refresh, a delta or a row read back
//! from disk is never mistaken for one.

use super::{
    beneath, canonical_json, json_to_core_value, new_event_id, MutationError, Outgoing, PendingMutation,
    PendingTx, Reactor, ReactorState, SessionCtx,
};
use crate::connection::{ClientOptions, ConnectionConfig};
use crate::named_attrs::{self, Unread};
use crate::durable::{Durable, PageLimit, RefusedCounts, RefusedSummary};
use crate::error::{ClientError, Result};
use crate::failing::{self, Failure, ServerError};
use crate::listener::Listener;
use crate::protocol::ClientMessage;
use crate::reactor::{Clock, ConnectionStatus, Later};
use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{CompactDiff, CompactStore, Eid};
use crate::persist::answered::{Answered, Report, Stands, Word};
use crate::persist::device::Removed;
use crate::persist::{now_ms, EncodedDiff, EntityRows, Made, NewWrite, QueryMeta, Refusal, Slot, WriteState};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch, RwLock};

#[path = "reactor_twice.rs"]
pub(super) mod twice;

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

/// What the reactor keeps about its writes beside the list of them.
#[derive(Default)]
pub(super) struct Writes {
    /// The store on disk, when the client has one.
    pub(super) durable: Option<Durable>,
    /// The event ids the disk holds as outbox rows.
    held: HashSet<String>,
    /// The server's attributes last written (or read back at launch), and
    /// its name for them: a session that says the same ones writes nothing.
    saved_attrs: Option<(super::Attributes, Option<String>)>,
    /// What is on the wire, and what the server's answers have taught about
    /// the writes still waiting ("Sending", below).
    line: Line,
    /// The signed-in user last written (or read back at launch), by the same
    /// rule as the catalog's. `None` until either.
    saved_user: Option<Option<String>>,
    /// The order writes enter the line.
    turns: Arc<Turns>,
    /// The latest time a write says it was made ([`Writes::made_at`]).
    last_made: i64,
    /// How many held writes the server has not answered, for whoever waits
    /// on that number ([`Reactor::subscribe_unanswered_writes`]).
    unanswered: Unanswered,
    /// Who hears what came of the writes an earlier process made
    /// ([`Reactor::earlier_answers`]).
    earlier: Option<mpsc::UnboundedSender<Answer>>,
    /// What push notes brought (`reactor_push.rs`).
    pub(super) notes: super::push_rt::Notes,
    /// The attributes a write waited for that the log has named already.
    said_lacking: HashSet<Arc<str>>,
}

/// Whether a server was ever given a write, which decides whether its host
/// may still take it back ("Taking a write back", below).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Given {
    /// None was, and the disk does not say that one may have been: that is
    /// written down before the write is sent.
    #[default]
    No,
    /// None was yet, and nothing is left to write down before one is.
    Soon,
    /// A frame that carried it was sent, or an earlier process may have sent
    /// one.
    Yes,
}

/// The count of unanswered writes, published each time it changes.
struct Unanswered(tokio::sync::watch::Sender<usize>);

impl Default for Unanswered {
    fn default() -> Self {
        Unanswered(tokio::sync::watch::channel(0).0)
    }
}

/// Publish how many held writes the server has not answered, when the
/// number has changed. Called wherever a write enters the line, is answered
/// or leaves it unanswered.
fn count_unanswered(s: &ReactorState) {
    let now = s.pending_mutations.iter().filter(|m| m.confirmed_at.is_none()).count();
    s.writes.unanswered.0.send_if_modified(|held| {
        let changed = *held != now;
        *held = now;
        changed
    });
}

// ---------------------------------------------------------------------------
// The order of the line
// ---------------------------------------------------------------------------
//
// Oldest first, by when each write was made: what is shown over the server's
// rows, and what is sent. A write is made now, after every one before it
// whatever the clock says, unless its host says when. (A host that kept some
// lines for itself and writes them later says when each was spoken.) Such a
// write goes in front of the ones made after it, as long as no server was
// given them:
//
//     given   given   10:01   10:04            and one made at 10:02
//     given   given   10:01   10:02   10:04
//
// Of two made at one moment the one that came into the line last is the
// later: their ids, which a host makes by chance, say nothing of it.
//
// Never in front of one a server may have been given, which is there before
// it whatever we say here, nor of one that declares an attribute, which it
// may name.
//
// A write that sets every field the last one in the line sets, of the same
// row, takes that one's place when no server was given it: nothing of the
// first would be left on the server, whoever answers it. So a field typed in
// a hundred times with no connection is one write to send, not a hundred.
//
//     10:01 t1 {id, title "a", done}      and   10:02 t1 {id, title "b", done}
//     10:02 t1 {id, title "b", done}      whoever waits for the first is
//                                         told what comes of the second

/// Where a write made at `at`, the last to come, goes in the line.
fn place_in(line: &[PendingMutation], at: i64) -> usize {
    line.iter()
        .rposition(|m| {
            m.given == Given::Yes || m.confirmed_at.is_some() || m.changes_attrs() || m.created_at_ms <= at
        })
        .map_or(0, |before| before + 1)
}

/// The row a write sets field by field, and the fields: each step is a plain
/// insert of one value of the same entity, no field twice, its own id among
/// them. `None` for any other write: one that links, merges, removes, sets
/// one of many values, or asks anything of the entity.
fn row_set<'a>(steps: &'a Value, attrs: &'a AttrsStore) -> Option<(&'a str, &'a str, BTreeSet<&'a str>)> {
    let mut row: Option<(&str, &str)> = None;
    let mut fields = BTreeSet::new();
    let mut says_its_id = false;
    for step in steps.as_array()? {
        let [kind, entity, written, value] = step.as_array()?.as_slice() else { return None };
        if kind.as_str() != Some("add-triple") {
            return None;
        }
        let (entity, attr) = (entity.as_str()?, named_attrs::attribute_of(written.as_str()?, attrs)?);
        if attr.is_ref() || !attr.has_ea() || *row.get_or_insert((attr.fwd_etype(), entity)) != (attr.fwd_etype(), entity)
        {
            return None;
        }
        if attr.fwd_label() == "id" {
            says_its_id = value.as_str() == Some(entity);
        }
        if !fields.insert(attr.fwd_label()) {
            return None;
        }
    }
    let (namespace, entity) = row?;
    says_its_id.then_some((namespace, entity, fields))
}

/// The write whose place one made now takes, by its event id and its own.
/// Asked before the new write takes its turn.
fn takes_place_of(s: &ReactorState, steps: &Value, at: i64) -> Option<(u64, String)> {
    let last = s.pending_mutations.last()?;
    let waits_unsent = last.given != Given::Yes && last.tx_id.is_none() && last.confirmed_at.is_none();
    let in_order = last.created_at_ms <= at;
    // One on its way into the line would come between the two.
    if !waits_unsent || !in_order || !s.writes.turns.none_is_out() {
        return None;
    }
    let attrs = s.catalogs.all();
    let set = row_set(steps, attrs)?;
    (row_set(&last.tx_steps_json, attrs)? == set).then(|| (last.event_id, last.client_event_id.clone()))
}

impl Writes {
    /// When a write is made: as its host says, or now, and then after every
    /// other write.
    fn made_at(&mut self, said: Option<i64>) -> i64 {
        let at = said.unwrap_or_else(|| crate::persist::now_ms().max(self.last_made + 1));
        self.last_made = self.last_made.max(at);
        at
    }
}

/// Writes enter the line in the order they were made, whatever order their
/// tasks come back from the disk in.
///
/// The first write of a new field declares the field's attribute; a write
/// built after it names that attribute and declares nothing. If the second
/// reached the server first, the server would refuse it for naming an
/// attribute it has not heard of. So each write takes a turn while its steps
/// are built (under the state lock, which fixes the order), and enters the
/// line when every turn before its own has entered or given up.
///
/// Waiting for the disk is not done in turn: every write's row is sent to
/// the store at once and they share its commits.
pub(super) struct Turns {
    order: std::sync::Mutex<TurnOrder>,
    /// The turn whose write may enter the line now.
    serving: tokio::sync::watch::Sender<u64>,
}

#[derive(Default)]
struct TurnOrder {
    next: u64,
    serving: u64,
    /// Turns that ended before their time came.
    ended_early: BTreeSet<u64>,
    /// The write in the line whose place the write of this turn takes, by
    /// its event id. It is not sent until that is done, or was given up.
    yielding: Option<(u64, u64)>,
}

impl Default for Turns {
    fn default() -> Self {
        Turns {
            order: std::sync::Mutex::new(TurnOrder::default()),
            serving: tokio::sync::watch::channel(0).0,
        }
    }
}

impl Turns {
    /// Take the next turn, for a write that takes the place of `over`.
    fn take(self: &Arc<Self>, over: Option<u64>, line: &Line) -> Turn {
        let mut order = self.order();
        let number = order.next;
        order.next += 1;
        if let Some(over) = over {
            order.yielding = Some((number, over));
        }
        Turn {
            turns: self.clone(),
            number,
            wakes: over.and(line.outgoing.clone()),
        }
    }

    /// Whether every write that took a turn is in the line, or gave up.
    fn none_is_out(&self) -> bool {
        let order = self.order();
        order.serving == order.next
    }

    /// The write that is not to be sent now: another is taking its place.
    fn yielding(&self) -> Option<u64> {
        self.order().yielding.map(|(_, event_id)| event_id)
    }

    fn order(&self) -> std::sync::MutexGuard<'_, TurnOrder> {
        self.order.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// One write's place in the order. Dropping it, at any point, lets the
/// writes behind it go, and the one it was to take the place of: a write
/// whose caller gave up holds nobody back.
pub(super) struct Turn {
    turns: Arc<Turns>,
    number: u64,
    /// Woken when the turn ends, if a write in the line waited on it.
    wakes: Option<mpsc::UnboundedSender<Outgoing>>,
}

/// How long a write waits for the writes built before it. One of those
/// whose caller has stopped driving it (a future kept and never polled
/// again) is given up on after this long, once, by the first write behind
/// it: no write waits on it again.
const TURN_WAIT: Duration = Duration::from_secs(5);

impl Turn {
    /// Wait until every turn taken before this one has ended.
    async fn arrive(&self) {
        let mut serving = self.turns.serving.subscribe();
        let in_turn = tokio::time::timeout(TURN_WAIT, serving.wait_for(|now| *now >= self.number)).await;
        if in_turn.is_err() {
            let mut order = self.turns.order();
            if order.serving < self.number {
                order.serving = self.number;
                order.ended_early = order.ended_early.split_off(&self.number);
                order.yielding = order.yielding.filter(|(turn, _)| *turn >= self.number);
                self.turns.serving.send_replace(order.serving);
            }
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut order = self.turns.order();
        let order = &mut *order;
        // A turn that was given up on has been passed already.
        if self.number >= order.serving {
            order.ended_early.insert(self.number);
        }
        while order.ended_early.remove(&order.serving) {
            order.serving += 1;
        }
        order.yielding = order.yielding.filter(|(turn, _)| *turn != self.number);
        self.turns.serving.send_replace(order.serving);
        if let Some(outgoing) = &self.wakes {
            wake(outgoing);
        }
    }
}

/// A write the client holds: shown, on disk when there is a disk, and sent
/// as soon as there is a connection.
pub struct QueuedWrite {
    client_event_id: String,
    pub(super) event_id: u64,
    result: oneshot::Receiver<Result<Option<i64>>>,
}

impl QueuedWrite {
    /// The id this write carries on every send, in this process and the next.
    pub fn event_id(&self) -> &str {
        &self.client_event_id
    }

    /// Wait for the server's answer: the transaction id, or why it will not
    /// take the write. There is no time limit here; the write is sent again
    /// on every connection until it is answered.
    pub async fn confirmed(self) -> Result<Option<i64>> {
        self.result.await.map_err(|_| ClientError::ConnectionClosed)?
    }
}

/// A write on its way into the line.
struct Entering {
    /// Its number is given as it enters.
    write: PendingMutation,
    on_disk: bool,
    /// The write whose place it takes, by its event id.
    over: Option<u64>,
    /// What the device holds of the rows it may bring into an open query.
    found: Option<beneath::Found>,
}

/// A write that waits for the server's answer ([`Reactor::waiting`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Waiting {
    pub event_id: String,
    /// When it was made, in milliseconds since 1970.
    pub created_at_ms: i64,
    /// A server may have been given it, so its host cannot take it back.
    pub offered: bool,
}

/// What came of a write an earlier process made
/// ([`Reactor::earlier_answers`]).
#[derive(Debug)]
pub struct Answer {
    /// The id it was made under.
    pub event_id: String,
    /// The server's transaction, or why the write is done with without one.
    pub outcome: Result<Option<i64>>,
}

/// Tell whoever waits for a write that left the line what came of it: its
/// own caller, and those of the writes whose place it took.
///
/// Said last, once the write is counted no more ([`count_unanswered`]):
/// whoever is told may ask at once how many wait.
fn tell(
    waiters: &mut HashMap<u64, PendingTx>,
    writes: &Writes,
    write: &PendingMutation,
    outcome: impl Fn() -> Result<Option<i64>>,
) {
    for event_id in write.replaced.iter().chain([&write.event_id]) {
        if let Some(waiter) = waiters.remove(event_id) {
            let _ = waiter.result_sender.send(outcome());
        }
    }
    if let (true, Some(earlier)) = (write.earlier, &writes.earlier) {
        let _ = earlier.send(Answer {
            event_id: write.client_event_id.clone(),
            outcome: outcome(),
        });
    }
}

/// Whether a string anywhere in `value` is one of `names`.
fn names_any(value: &Value, names: &HashSet<&str>) -> bool {
    match value {
        Value::String(text) => names.contains(text.as_str()),
        Value::Array(list) => list.iter().any(|value| names_any(value, names)),
        Value::Object(fields) => fields.values().any(|value| names_any(value, names)),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// What a write sets
// ---------------------------------------------------------------------------

fn entity_key(value: &Value) -> String {
    match value.as_str() {
        Some(id) => id.to_string(),
        // A lookup, `[attribute, value]`: its text names it.
        None => canonical_json(value),
    }
}

/// The slots a write sets, for telling later whether an accepted write
/// covers a refused one. A single-valued attribute is one slot per entity;
/// each value of a many-valued attribute is its own.
///
/// A slot names its attribute by what it is called, `namespace/label`, the
/// forward name, however the step names it:
///
/// ```text
///   ["add-triple", "t1", "8f0c…", "x"]        this client, by the server's id ─┐
///   ["add-triple", "t1", "todos/title", "x"]  an older store's rows, by name  ─┴▶ (t1, todos/title)
/// ```
///
/// A refusal an older store's rows brought across names the attribute as
/// that store kept it, by name. By id, no later write of this client set its
/// slot, and such a refusal was never superseded. The name is also what
/// stays the same when the server's ids are not known yet (a write made
/// before any session) and once they are.
fn slots_of(steps: &Value, attrs: &AttrsStore) -> Vec<Slot> {
    slots_by_step(steps, attrs).into_iter().map(|(_, slot)| slot).collect()
}

#[cfg(test)]
thread_local! {
    /// How many writes' steps were read for what they set, on this thread.
    static WRITES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// [`slots_of`], each slot with the place of the step that sets it.
///
/// A slot also carries what the step said, when the step is a plain insert
/// on an entity named by its id: the value, which the server's own rows can
/// then be held against ([`note_shown`]).
fn slots_by_step(steps: &Value, attrs: &AttrsStore) -> Vec<(usize, Slot)> {
    #[cfg(test)]
    WRITES_READ.with(|read| read.set(read.get() + 1));
    let steps = steps.as_array().map(Vec::as_slice).unwrap_or_default();
    // An attribute the write itself declares is not in the catalog yet: what
    // it is called is in the step that declares it.
    let declared: HashMap<&str, String> = steps
        .iter()
        .filter_map(|step| {
            let parts = step.as_array()?;
            if parts.first()?.as_str()? != "add-attr" {
                return None;
            }
            let attr = parts.get(1)?;
            let name = attr.get("forward-identity")?.as_array()?;
            Some((
                attr.get("id")?.as_str()?,
                format!("{}/{}", name.get(1)?.as_str()?, name.get(2)?.as_str()?),
            ))
        })
        .collect();
    let mut slots = Vec::new();
    for (place, step) in steps.iter().enumerate() {
        let Some(parts) = step.as_array() else { continue };
        match parts.first().and_then(Value::as_str) {
            Some(action @ ("add-triple" | "deep-merge-triple" | "retract-triple")) if parts.len() >= 3 => {
                let Some(written) = parts[2].as_str() else { continue };
                let known = attrs.get_attr(written);
                let many = known.is_some_and(|attr| !attr.has_ea());
                let attribute = match known {
                    Some(attr) => format!("{}/{}", attr.fwd_etype(), attr.fwd_label()),
                    None => declared.get(written).cloned().unwrap_or_else(|| written.to_string()),
                };
                let facet = match (many, parts.get(3)) {
                    (true, Some(value)) => format!("{attribute}\u{1f}{}", canonical_json(value)),
                    _ => attribute,
                };
                let said = match parts.get(3) {
                    Some(value) if action == "add-triple" && parts[1].is_string() => Some(canonical_json(value)),
                    _ => None,
                };
                slots.push((place, Slot::new(entity_key(&parts[1]), facet).saying(said)));
            }
            Some("delete-entity") if parts.len() >= 2 => {
                slots.push((place, Slot::whole_entity(entity_key(&parts[1]))));
            }
            _ => {}
        }
    }
    slots
}

pub(crate) fn core_steps(steps: &Value) -> Vec<Vec<instant_core::value::Value>> {
    steps
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|step| {
                    step.as_array()
                        .map(|s| s.iter().map(|v| json_to_core_value(v.clone())).collect())
                })
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Making a write
// ---------------------------------------------------------------------------

impl Reactor {
    /// A reactor that keeps its writes, its query results, the attribute
    /// catalog, its local ids and the signed-in user in `durable`.
    ///
    /// What the store holds is read back before this returns: the writes the
    /// last process did not see answered are in the line again, to be sent
    /// under the ids they were made with, and the catalog is there for
    /// queries and typed writes before any server answers.
    ///
    /// Fails when the store was made for another app or another server: its
    /// writes must not be sent to this one.
    pub async fn open(
        config: ConnectionConfig,
        options: ClientOptions,
        durable: Durable,
    ) -> Result<Reactor> {
        Self::open_with_clock(config, options, Clock::system(), durable).await
    }

    /// [`Reactor::open`] with a test's clock.
    pub async fn open_with_clock(
        mut config: ConnectionConfig,
        options: ClientOptions,
        clock: Clock,
        durable: Durable,
    ) -> Result<Reactor> {
        let (app_id, origin) = (config.app_id.clone(), config.api_uri());
        // A store that is already this app's is opened by reading it: no
        // write lock, nothing appended to the log, no commit. Only a new
        // file is written to, once, to say whose it is.
        let held = {
            let (app_id, origin) = (app_id.clone(), origin.clone());
            durable
                .read(move |tx| {
                    if !tx.is_bound_to(&app_id, &origin)? {
                        return Ok(None);
                    }
                    let told = (tx.pushed_writes()?, tx.open_marks()?);
                    Ok(Some((tx.load_outbox()?, (tx.load_attrs()?, tx.attrs_name()?), tx.load_user()?, told)))
                })
                .await?
        };
        let (mut outbox, (attrs, name), user, (pushed, open_marks)) = match held {
            Some(held) => held,
            None => {
                durable
                    .run(move |tx| {
                        tx.bind(&app_id, &origin)?;
                        let told = (tx.pushed_writes()?, tx.open_marks()?);
                        Ok((tx.load_outbox()?, (tx.load_attrs()?, tx.attrs_name()?), tx.load_user()?, told))
                    })
                    .await?
            }
        };

        // A client given no token signs in as the user it last was.
        if config.refresh_token.is_none() && config.admin_token.is_none() {
            config.refresh_token = user
                .as_deref()
                .and_then(|json| serde_json::from_str::<Value>(json).ok())
                .and_then(|user| user.get("refresh_token")?.as_str().map(String::from));
        }

        let reactor = Reactor::with_clock(config, options, clock);
        {
            let mut s = reactor.state.write().await;
            let s = &mut *s;
            let catalog: HashMap<String, InstantDBAttr> = attrs
                .iter()
                .filter_map(|json| serde_json::from_str::<InstantDBAttr>(json).ok())
                .map(|attr| (attr.id.clone(), attr))
                .collect();
            // What the store holds is what was last written to it: a
            // session that finds the same catalog and the same user writes
            // neither again.
            let whole = catalog.len() == attrs.len();
            if !catalog.is_empty() {
                let catalog = AttrsStore::new(catalog, None);
                let name = name.filter(|_| whole);
                if whole {
                    s.writes.saved_attrs = Some((catalog.attrs.clone(), name.clone()));
                }
                s.catalogs.server_says(catalog, name);
            }
            s.writes.saved_user = Some(user.clone());
            s.writes.last_made = outbox.iter().map(|row| row.created_at_ms).max().unwrap_or(0);
            // By when each was made, as they come; but what a server may
            // have been given it has before the rest ("The order of the
            // line").
            outbox.sort_by_key(|row| !(row.offered || row.state == WriteState::Confirmed));
            for row in outbox {
                let Some(steps) = crate::persist::read_steps(&row.steps) else {
                    tracing::warn!(
                        event_id = %row.event_id,
                        "instant-client: a stored write's steps are not JSON; it is left on disk and not sent"
                    );
                    continue;
                };
                let event_id = s.next_event_id;
                s.next_event_id += 1;
                let confirmed = row.state == WriteState::Confirmed;
                s.writes.held.insert(row.event_id.clone());
                s.pending_mutations.push(PendingMutation {
                    event_id,
                    client_event_id: row.event_id,
                    tx_steps: core_steps(&steps).into(),
                    tx_steps_json: steps,
                    tx_id: if confirmed { row.tx_id } else { None },
                    // It was marked behind the rows it went into.
                    taken_as: if confirmed { row.tx_id } else { None },
                    confirmed_at: confirmed.then(|| s.clock.now()),
                    created_at_ms: row.created_at_ms,
                    given: if row.offered { Given::Yes } else { Given::No },
                    earlier: true,
                    ..Default::default()
                });
            }
            // A write accepted with no transaction id has nothing left to
            // wait for.
            s.pending_mutations
                .retain(|m| m.confirmed_at.is_none() || m.tx_id.is_some());
            super::push_rt::enter(s, pushed);
            s.writes.notes.opens_with(open_marks);
            s.writes.durable = Some(durable);
            reconcile(s);
            count_unanswered(s);
        }
        Ok(reactor)
    }

    /// Hold a write and return at once: it is on disk (when the client has a
    /// store), shown over every query's rows, and sent now or when a
    /// connection opens. It is sent again on every connection until the
    /// server answers it, in this process or the next.
    pub async fn enqueue_write(&self, tx_steps: Value) -> Result<QueuedWrite> {
        self.make(new_event_id(), None, None, |_| Ok(tx_steps)).await
    }

    /// [`Reactor::enqueue_write`] for a write given as chunks (`update`,
    /// `create`, `delete`, `link`, `unlink`): the steps are built from the
    /// catalog, any attribute they declare is added to it, and the write's
    /// place in the store and in the line is fixed, all in one hold of the
    /// state lock.
    ///
    /// Two first writes of a new field cannot both declare it: the second is
    /// built from the catalog the first has just added the field to, names
    /// the same attribute, and enters the line behind the first.
    ///
    /// Fails with [`ClientError::AttrsNotReady`] when the client holds no
    /// catalog yet.
    pub async fn enqueue_chunks(
        &self,
        chunks: &[instant_core::instatx::TransactionChunk],
    ) -> Result<QueuedWrite> {
        self.enqueue_chunks_as(new_event_id(), chunks).await
    }

    /// [`Reactor::enqueue_chunks`] under an id the caller made: the write
    /// carries `event_id` on every send and in the store, so a caller that
    /// already names its writes (a binding whose host made the id) finds
    /// this one by that name in the outbox and among the refusals, in this
    /// process and the next. The id must be new: a second write under the id
    /// of one still in the line is refused here, before anything is kept,
    /// and one under the id of a refused write is refused by the store.
    pub async fn enqueue_chunks_as(
        &self,
        event_id: String,
        chunks: &[instant_core::instatx::TransactionChunk],
    ) -> Result<QueuedWrite> {
        self.make(event_id, None, None, |s| {
            let attrs = s.catalogs.server().ok_or(ClientError::AttrsNotReady)?;
            let steps = instant_core::instaml::transform(
                &instant_core::instaml::TransformCtx {
                    attrs_store: attrs,
                    schema: None,
                    stores: None,
                },
                chunks,
            );
            // Auto-schema mints an attribute for a field's first write. It
            // is in the catalog before the lock is let go, so the next
            // write is built from it and mints no second one.
            s.catalogs.learn(&steps);
            Ok(Value::Array(
                steps
                    .into_iter()
                    .map(|step| Value::Array(step.iter().map(super::core_value_to_json).collect()))
                    .collect(),
            ))
        })
        .await
    }

    /// [`Reactor::enqueue_write`] for a write whose steps may name an
    /// attribute by what it is called (`todos/title`), as the Swift client's
    /// do ([`crate::persist::swift_operations_steps`]), under an id the
    /// caller made. `host_body`, when given, is kept with the write until it
    /// is done with: the text its host made it from
    /// ([`Reactor::held_write`]). `made_at_ms` is when its host says it was
    /// made, in milliseconds since 1970, and decides its place among the
    /// writes no server was given; without it, it is made now.
    ///
    /// It needs no catalog. With one, each name it has becomes the server's id
    /// here, in the same hold of the state lock that fixes the write's place
    /// in the line. The others stay as written, and are given their ids once
    /// the server says them ([`name_writes`]). Until then the write waits,
    /// shown, and is never sent in part.
    pub async fn enqueue_named_as(
        &self,
        event_id: String,
        steps: Value,
        host_body: Option<String>,
        made_at_ms: Option<i64>,
    ) -> Result<QueuedWrite> {
        self.make(event_id, host_body, made_at_ms, |s| {
            Ok(match s.catalogs.server() {
                Some(attrs) if named_attrs::may_be_named(&steps) => {
                    named_attrs::resolve(&steps, attrs).steps.unwrap_or(steps)
                }
                _ => steps,
            })
        })
        .await
    }

    /// Make a write under the id `client_event_id`: on disk first, for one
    /// that is shown or sent before it is kept could be lost by a crash after
    /// its caller was told it was taken; then in the line.
    ///
    /// Its steps are built, when it was made is fixed, its row is sent to the
    /// store and its turn is taken in one hold of the state lock, so that
    /// the order is the same in all of them. The row's commit is waited for
    /// with the lock let go.
    async fn make(
        &self,
        client_event_id: String,
        host_body: Option<String>,
        made_at_ms: Option<i64>,
        steps: impl FnOnce(&mut ReactorState) -> Result<Value>,
    ) -> Result<QueuedWrite> {
        let given = self.given_to_be();
        let (write, over, turn, on_disk) = {
            let mut s = self.state.write().await;
            let s = &mut *s;
            // The store takes a second insert under one id as the first
            // again. The line would not: it would show and send the write
            // twice. A held write is found in a set; without a store the
            // line is short enough to read.
            let in_line = match s.writes.durable {
                Some(_) => s.writes.held.contains(&client_event_id),
                None => s.pending_mutations.iter().any(|m| m.client_event_id == client_event_id),
            };
            if in_line {
                return Err(ClientError::Persistence(format!(
                    "write {client_event_id} is already in the line; a second write needs an id of its own"
                )));
            }
            let tx_steps = steps(s)?;
            let created_at_ms = s.writes.made_at(made_at_ms);
            let over = takes_place_of(s, &tx_steps, created_at_ms);
            let turn = s.writes.turns.take(over.as_ref().map(|(event_id, _)| *event_id), &s.writes.line);
            let write = PendingMutation {
                client_event_id,
                tx_steps: core_steps(&tx_steps).into(),
                tx_steps_json: tx_steps,
                created_at_ms,
                given,
                ..Default::default()
            };
            let look = beneath::look_with(s, &write);
            let on_disk = s.writes.durable.as_ref().map(|durable| {
                let slots = slots_of(&write.tx_steps_json, s.catalogs.all());
                let (id, steps) = (write.client_event_id.clone(), write.tx_steps_json.to_string());
                let over = over.as_ref().map(|(_, id)| id.clone());
                durable.begin(move |tx| {
                    let write = NewWrite {
                        event_id: &id,
                        steps: &steps,
                        slots: &slots,
                    };
                    let made = Made {
                        host_body: host_body.as_deref(),
                        at_ms: Some(created_at_ms),
                        offered: given != Given::No,
                    };
                    match &over {
                        Some(over) => tx.enqueue_over(over, &write, made)?,
                        None => tx.enqueue_made(&write, made)?,
                    };
                    Ok(look.map(|look| look.read(tx)))
                })
            });
            (write, over.map(|(event_id, _)| event_id), turn, on_disk)
        };
        let (on_disk, found) = match on_disk {
            Some(on_disk) => (true, on_disk.await?),
            None => (false, None),
        };
        turn.arrive().await;
        let queued = self.hold(Entering { write, on_disk, over, found }).await;
        drop(turn);
        Ok(queued)
    }

    /// A write the store holds, read back: its steps with each attribute the
    /// catalog has named by what it is called, the text its host made it from
    /// when the store has one, and what the server answered to it. `None` for
    /// a write the store does not hold: one that is done with, or never was.
    pub async fn held_write(&self, event_id: &str) -> Result<Option<crate::persist::HeldWrite>> {
        Ok(self.held_writes(&[event_id.to_owned()]).await?.pop().flatten())
    }

    /// [`Reactor::held_write`] of each of these, in the order asked for, in
    /// one trip to the store: what a page of writes was made from is read
    /// with the page, not write by write.
    pub async fn held_writes(&self, event_ids: &[String]) -> Result<Vec<Option<crate::persist::HeldWrite>>> {
        let attrs = self.attrs_store().await;
        let event_ids = event_ids.to_vec();
        let mut held = self
            .store()
            .await?
            .read(move |tx| event_ids.iter().map(|id| tx.held_write(id)).collect::<crate::persist::Result<Vec<_>>>())
            .await?;
        if let Some(attrs) = &attrs {
            for held in held.iter_mut().flatten() {
                if let Some(steps) = crate::persist::read_steps(&held.steps) {
                    held.steps = named_attrs::name_steps(&steps, attrs).to_string();
                }
            }
        }
        Ok(held)
    }

    /// The writes waiting in the line, in its order. With entities in
    /// `naming`, only those a step of which names one of them, as what it
    /// writes to or as a value.
    pub async fn waiting(&self, naming: &[String]) -> Vec<Waiting> {
        let named: HashSet<&str> = naming.iter().map(String::as_str).collect();
        let s = self.state.read().await;
        s.pending_mutations
            .iter()
            .filter(|m| m.tx_id.is_none() && m.confirmed_at.is_none())
            .filter(|m| named.is_empty() || names_any(&m.tx_steps_json, &named))
            .map(|m| Waiting {
                event_id: m.client_event_id.clone(),
                created_at_ms: m.created_at_ms,
                offered: was_offered(m, s.catalogs.server()),
            })
            .collect()
    }

    /// What comes of the writes an earlier process made: each as the server
    /// answers it. Nobody in this one waits for them, so they are told here
    /// and nowhere else. One listener: a second call ends the first's.
    pub async fn earlier_answers(&self) -> mpsc::UnboundedReceiver<Answer> {
        let (tell, hear) = mpsc::unbounded_channel();
        self.state.write().await.writes.earlier = Some(tell);
        hear
    }

    /// The user the store keeps: the one the last session opened as, or the
    /// one [`Reactor::set_stored_user`] was given since. JSON text.
    pub async fn stored_user(&self) -> Result<Option<String>> {
        self.store().await?.read(|tx| tx.load_user()).await
    }

    /// Every id this device gave a name, by name.
    pub async fn local_ids(&self) -> Result<Vec<(String, String)>> {
        self.store().await?.read(|tx| tx.local_ids()).await
    }

    /// What the host keeps in the store under `name`, for itself.
    pub async fn host_note(&self, name: &str) -> Result<Option<String>> {
        let name = name.to_string();
        self.store().await?.read(move |tx| tx.host_note(&name)).await
    }

    /// What the host keeps in the store under each name that begins with
    /// `prefix`.
    pub async fn host_notes(&self, prefix: &str) -> Result<HashMap<String, String>> {
        let prefix = prefix.to_string();
        self.store().await?.read(move |tx| tx.host_notes(&prefix)).await
    }

    /// Keep `text` in the store for the host under `name`, or nothing with
    /// `None`: on disk before this returns.
    pub async fn keep_host_note(&self, name: &str, text: Option<String>) -> Result<()> {
        let name = name.to_string();
        self.store().await?.run(move |tx| tx.keep_host_note(&name, text.as_deref())).await
    }

    /// Become `user` (JSON text with the user's `refresh_token`), or nobody
    /// with `None`: kept in the store before this returns, so that the next
    /// process is that user with no connection at all.
    ///
    /// With `reopen`, the session is then opened again as them
    /// ([`Reactor::change_current_user`]). Without, for a client that has
    /// not been started, the first session it opens is theirs and no second
    /// one is asked for.
    pub async fn set_stored_user(&self, user: Option<Value>, reopen: bool) -> Result<()> {
        let text = user.as_ref().map(Value::to_string);
        let store = self.store().await?;
        let kept = text.clone();
        store.run(move |tx| tx.save_user(kept.as_deref())).await?;
        let token = user
            .as_ref()
            .and_then(|user| user.get("refresh_token")?.as_str().map(String::from));
        {
            let mut s = self.state.write().await;
            s.writes.saved_user = Some(text);
            if !reopen {
                s.config.refresh_token = token.clone();
                if s.config.refresh_token.is_some() {
                    s.config.admin_token = None;
                }
                s.user = None;
            }
        }
        if reopen {
            self.change_current_user(token).await;
        }
        Ok(())
    }

    /// What the disk is to say of a write made now: with a session open it
    /// goes out as soon as it is held.
    fn given_to_be(&self) -> Given {
        match self.connection_status() {
            ConnectionStatus::Authenticated => Given::Soon,
            _ => Given::No,
        }
    }

    /// Put a write in the line, show it and send it.
    async fn hold(&self, entering: Entering) -> QueuedWrite {
        let (result_tx, result) = oneshot::channel();
        let mut s = self.state.write().await;
        let s = &mut *s;
        let Entering { mut write, on_disk, over, found } = entering;
        let event_id = s.next_event_id;
        s.next_event_id += 1;
        write.event_id = event_id;
        let client_event_id = write.client_event_id.clone();
        if on_disk {
            s.writes.held.insert(client_event_id.clone());
        }
        // The one whose place it takes, unless its host took it back.
        let over = over.and_then(|over| s.pending_mutations.iter().rposition(|m| m.event_id == over));
        if let Some(over) = over {
            let gone = s.pending_mutations.remove(over);
            s.writes.held.remove(&gone.client_event_id);
            write.replaced = gone.replaced;
            write.replaced.push(gone.event_id);
        }
        let touched = write.touches(s.catalogs.all());
        let place = place_in(&s.pending_mutations, write.created_at_ms);
        s.pending_mutations.insert(place, write);
        super::device_rt::wrote(s, &s.pending_mutations[place]);
        s.pending_txs.insert(
            event_id,
            PendingTx {
                result_sender: result_tx,
            },
        );
        count_unanswered(s);
        let anew = found.map_or_else(Vec::new, |found| beneath::came(s, found));
        // Shown by the queries that read what it writes, and no others (#3468).
        Self::recompute_queries_touched(s, &touched, &anew);
        // The order on the wire is the order of the line. The write takes a
        // place in the queue of messages to send (under the state lock, so
        // in the order writes are made): with nothing on the wire it goes
        // when that place is reached, after whatever was queued before it;
        // with no connection it waits where it is.
        s.writes.line.wake();
        QueuedWrite {
            client_event_id,
            event_id,
            result,
        }
    }

    /// How many held writes the server has not answered yet: made in this
    /// process or read back from the store, sent or waiting for a
    /// connection. The receiver is woken each time the number changes, so a
    /// caller waits for an empty outbox without asking again and again. A
    /// write the server took and a query has not shown yet is not counted.
    pub async fn subscribe_unanswered_writes(&self) -> tokio::sync::watch::Receiver<usize> {
        self.state.read().await.writes.unanswered.0.subscribe()
    }

    /// How many refused writes the store holds, and how many of them a later
    /// accepted write has made moot. Two stored numbers.
    pub async fn refused_counts(&self) -> Result<RefusedCounts> {
        self.store()
            .await?
            .read(|tx| tx.refused_counts())
            .await
    }

    /// One page of refused writes, newest first, without their bodies.
    /// `before` is the id of the last row of the page before it.
    pub async fn refused_page(
        &self,
        before: Option<i64>,
        limit: PageLimit,
    ) -> Result<Vec<RefusedSummary>> {
        self.store()
            .await?
            .read(move |tx| tx.refused_page(before, limit))
            .await
    }

    /// One page of refused writes, oldest first, without their bodies.
    /// `after` is the id of the last row of the page before it.
    pub async fn refused_page_oldest(
        &self,
        after: Option<i64>,
        limit: PageLimit,
    ) -> Result<Vec<RefusedSummary>> {
        self.store()
            .await?
            .read(move |tx| tx.refused_page_oldest(after, limit))
            .await
    }

    /// The refusal kept for the write made under `event_id`, by the id
    /// [`Reactor::send_again`] and [`Reactor::discard_refused`] take.
    /// `None` when the store holds no refusal of that write.
    pub async fn refused_id(&self, event_id: &str) -> Result<Option<i64>> {
        let event_id = event_id.to_owned();
        self.store()
            .await?
            .read(move |tx| tx.refused_id(&event_id))
            .await
    }

    /// The refusal kept for the write made under `event_id`, as a page of
    /// them gives it: without its body.
    pub async fn refused_write(&self, event_id: &str) -> Result<Option<RefusedSummary>> {
        let event_id = event_id.to_owned();
        self.store().await?.read(move |tx| tx.refusal(&event_id)).await
    }

    /// One refused write's steps, as the JSON text that was sent.
    pub async fn refused_body(&self, id: i64) -> Result<Option<String>> {
        self.store().await?.read(move |tx| tx.refused_body(id)).await
    }

    /// Remove a refused write for good. `false` when there was none.
    pub async fn discard_refused(&self, id: i64) -> Result<bool> {
        self.store()
            .await?
            .run(move |tx| tx.discard_refused(id))
            .await
    }

    /// Put a refused write back in the line, as it was, to be sent again.
    /// `None` when there is no such refusal.
    ///
    /// A refusal brought across from a store the Swift client wrote names
    /// its attributes by what they are called. It is given the server's ids
    /// for them as any other write that does ([`name_writes`]).
    pub async fn send_again(&self, id: i64) -> Result<Option<QueuedWrite>> {
        let store = self.store().await?;
        let (created_at_ms, turn, resent) = {
            let mut s = self.state.write().await;
            let s = &mut *s;
            let created_at_ms = s.writes.made_at(None);
            let turn = s.writes.turns.take(None, &s.writes.line);
            let resent = store.begin(move |tx| {
                let Some(body) = tx.refused_body(id)? else {
                    return Ok(None);
                };
                let steps = crate::persist::read_steps(&body).ok_or_else(|| {
                    crate::persist::Error::Invariant(format!(
                        "refusal {id}'s steps are not JSON; it is left refused"
                    ))
                })?;
                let resent = tx.send_again_at(id, Some(created_at_ms))?;
                Ok(resent.map(|resent| (resent.event_id, steps)))
            });
            (created_at_ms, turn, resent)
        };
        let Some((client_event_id, tx_steps)) = resent.await? else {
            return Ok(None);
        };
        turn.arrive().await;
        let queued = self
            .hold(Entering {
                write: PendingMutation {
                    client_event_id,
                    tx_steps: core_steps(&tx_steps).into(),
                    tx_steps_json: tx_steps,
                    created_at_ms,
                    // The server was given it, and refused it.
                    given: Given::Yes,
                    ..Default::default()
                },
                on_disk: true,
                over: None,
                // Read as it is shown.
                found: None,
            })
            .await;
        drop(turn);
        Ok(Some(queued))
    }

    pub(super) async fn store(&self) -> Result<Durable> {
        self.state.read().await.writes.durable.clone().ok_or_else(|| {
            ClientError::Persistence(
                "this client was made without a store; open it with Reactor::open".into(),
            )
        })
    }
}

/// The body of [`Reactor::transact`]: hold the write, then wait for the
/// server's answer for as long as the options allow.
pub(super) async fn transact(reactor: &Reactor, tx_steps: Value) -> Result<Option<i64>> {
    wait_for_answer(reactor, reactor.enqueue_write(tx_steps).await?).await
}

/// The body of [`Reactor::transact_chunks`]: the same, for a write given as
/// chunks.
pub(super) async fn transact_chunks(
    reactor: &Reactor,
    chunks: &[instant_core::instatx::TransactionChunk],
) -> Result<Option<i64>> {
    wait_for_answer(reactor, reactor.enqueue_chunks(chunks).await?).await
}

/// Wait for the server's answer to a held write for as long as the options
/// allow.
async fn wait_for_answer(reactor: &Reactor, queued: QueuedWrite) -> Result<Option<i64>> {
    /// A caller that stops waiting (its future is dropped) takes back a
    /// write the server has not answered.
    struct Withdraw {
        withdrawn: Withdrawn,
        handle: Option<tokio::runtime::Handle>,
        active: bool,
    }

    impl Drop for Withdraw {
        fn drop(&mut self) {
            if !self.active {
                return;
            }
            if let Ok(mut s) = self.withdrawn.state.try_write() {
                self.withdrawn.take_back(&mut s);
            } else if let Some(handle) = self
                .handle
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok())
            {
                let withdrawn = self.withdrawn.clone();
                handle.spawn(async move { withdrawn.take_back(&mut *withdrawn.state.write().await) });
            }
        }
    }

    let withdrawn = Withdrawn {
        state: reactor.state.clone(),
        errors: reactor.mutation_error_tx.clone(),
        write: queued.client_event_id,
        waiter: queued.event_id,
    };
    let mut guard = Withdraw {
        withdrawn: withdrawn.clone(),
        handle: tokio::runtime::Handle::try_current().ok(),
        active: true,
    };
    let limit = reactor.options.transact_timeout;
    match tokio::time::timeout(limit, queued.result).await {
        Ok(Ok(result)) => {
            guard.active = false;
            result
        }
        Ok(Err(_)) => {
            guard.active = false;
            withdrawn.take_back(&mut *reactor.state.write().await);
            Err(ClientError::ConnectionClosed)
        }
        Err(_) => {
            guard.active = false;
            if reactor.connection_status() == ConnectionStatus::Authenticated {
                // Connected, and the server never answered. As the
                // TypeScript client does, the write is dropped: its caller is
                // told it timed out, so no later connection may send it.
                withdrawn.take_back(&mut *reactor.state.write().await);
                Err(ClientError::Timeout(format!(
                    "transaction timed out after {limit:?}"
                )))
            } else {
                // No connection: nothing has refused the write. It stays in
                // the line and is sent when a connection opens.
                Err(ClientError::Timeout(format!(
                    "no connection for {limit:?}; the write is held and will be sent when one opens"
                )))
            }
        }
    }
}

/// A write its maker no longer waits for, to be taken back when the server
/// has not answered it: out of the line, off the screen, off the disk.
///
/// One whose place another write has taken is not in the line: that one is
/// another caller's, and stays.
#[derive(Clone)]
struct Withdrawn {
    state: Arc<RwLock<ReactorState>>,
    errors: Listener<MutationError>,
    /// The id the write carries. Its number changes when a later write says
    /// part of it, and this does not.
    write: String,
    /// The number its maker waits under: the one it was made with.
    waiter: u64,
}

impl Withdrawn {
    fn take_back(&self, s: &mut ReactorState) {
        s.pending_txs.remove(&self.waiter);
        let waits = |m: &PendingMutation| m.client_event_id == self.write && m.tx_id.is_none();
        let Some(index) = s.pending_mutations.iter().position(waits) else {
            return;
        };
        let gone = s.pending_mutations.remove(index);
        count_unanswered(s);
        super::device_rt::unwrote(s, &gone);
        s.writes.line.forget(&gone.client_event_id, &s.pending_mutations);
        let touched = gone.touches(s.catalogs.all());
        Reactor::recompute_queries_touched(s, &touched, &[]);
        reconcile(s);
        tell(&mut s.pending_txs, &s.writes, &gone, || Err(ClientError::TakenBack));
        twice::a_later_write_ended(&self.state, &self.errors, s);
    }
}

// ---------------------------------------------------------------------------
// Taking a write back
// ---------------------------------------------------------------------------
//
// A host may take back a write it made by mistake for as long as no server
// was given it. One that was may be the server's already, answered or not,
// in this process or an earlier one: it stays in the line.
//
//   made with no session          No ───▶ the disk is told ───▶ Soon ───▶ sent ───▶ Yes
//   made with a session open      its row says so as it is made ─▶ Soon ───▶ sent ───▶ Yes
//   read back at launch           No, or Yes when the disk was told
//
// The disk is told before a frame goes out, so a process that ends with the
// frame on the wire leaves the next one knowing. It is told in one number, of
// all that wait: also of a write the frame passes over, for an attribute the
// server does not have. No server was given that one, whatever the disk says.

/// Whether a server may have been given this write, in this process or an
/// earlier one.
fn was_offered(write: &PendingMutation, server: Option<&AttrsStore>) -> bool {
    write.given == Given::Yes && write.lacks(server).is_none()
}

/// What [`Reactor::discard_waiting`] did with the writes it was named.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TakenBack {
    /// Gone from the line, the disk and the screen, oldest first.
    pub discarded: Vec<String>,
    /// Still in the line, oldest first: a server was given each, and may
    /// hold it.
    pub kept: Vec<String>,
}

impl Reactor {
    /// Take back those of these writes that wait and that no server was ever
    /// given: off the screen, where the writes after them show over what is
    /// left, and off the disk before this returns. Whoever waits for one is
    /// told [`ClientError::TakenBack`].
    ///
    /// A write named that is not in the line (answered, refused, or never
    /// made) is in neither list.
    pub async fn discard_waiting(&self, event_ids: &[String]) -> Result<TakenBack> {
        let named: HashSet<&str> = event_ids.iter().map(String::as_str).collect();
        let mut done = TakenBack::default();
        let on_disk = {
            let mut s = self.state.write().await;
            let s = &mut *s;
            let mut gone = Vec::new();
            for write in std::mem::take(&mut *s.pending_mutations) {
                let waits = write.tx_id.is_none() && write.confirmed_at.is_none();
                if !waits || !named.contains(write.client_event_id.as_str()) {
                    s.pending_mutations.push(write);
                } else if was_offered(&write, s.catalogs.server()) {
                    done.kept.push(write.client_event_id.clone());
                    s.pending_mutations.push(write);
                } else {
                    gone.push(write);
                }
            }
            if gone.is_empty() {
                return Ok(done);
            }
            count_unanswered(s);
            let mut touched = super::touch::Touched::default();
            for write in &gone {
                super::device_rt::unwrote(s, write);
                touched.extend(&write.touches(s.catalogs.all()));
                s.writes.held.remove(&write.client_event_id);
                s.writes.line.suspect.retain(|id| id != &write.client_event_id);
            }
            Self::recompute_queries_touched(s, &touched, &[]);
            for write in gone {
                tell(&mut s.pending_txs, &s.writes, &write, || Err(ClientError::TakenBack));
                done.discarded.push(write.client_event_id);
            }
            twice::a_later_write_ended(&self.state, &self.mutation_error_tx, s);
            let ids = done.discarded.clone();
            s.writes.durable.as_ref().map(|durable| {
                durable.begin(move |tx| {
                    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                    tx.remove_writes(&ids)
                })
            })
        };
        if let Some(on_disk) = on_disk {
            on_disk.await?;
        }
        Ok(done)
    }
}

// ---------------------------------------------------------------------------
// Sending
// ---------------------------------------------------------------------------
//
// The server runs one session's writes one after another, so two frames on
// the wire at once are no faster than one. What is faster is more writes in
// a frame: a frame is one transaction there, so one round trip and one
// commit carry all of them.
//
//   the line: unconfirmed writes, oldest first
//     w1 w2 w3 w4 w5 w6 w7 ...
//     └─────┬─────┘
//       one frame ──▶ transact-ok   every write in it is accepted
//                 └─▶ error         none of it was applied
//
// One frame is on the wire at a time. A write made while none is goes at
// once, alone, under its own id. Writes made while one is out wait, and go
// together in the next: up to `max_batch_writes` of them and
// `max_batch_steps` steps.
//
// Only writes that give the server the same rows together as one by one
// share a frame (`Packing`). The rest go alone, as they always did.
//
// A frame is all or nothing, so a refused frame of several writes says only
// that at least one of them is refused as written. No write becomes a
// refusal on that. The frame's writes are suspects, and the next frame is
// the first half of them:
//
//   [w1 .. w8] refused          suspects: w1..w8
//   [w1 .. w4] accepted         suspects: w5..w8, so one of these it is
//   [w5 w6]    refused          suspects: w5 w6
//   [w5]       accepted         suspects: w6
//   [w6]       refused, alone   a refusal, with the server's words for it
//   [w7 w8 ..] the line goes on, in full frames again
//
// A write is refused only by an answer to a frame that held it alone.
//
// When most writes are refused (a rule that turns away a whole session's
// work), halving sends every half before it reaches a write. So after two
// refusals in a row with nothing accepted between them, writes go one at a
// time until one is accepted. A thousand refused writes cost a thousand
// frames and two, not two thousand.

/// A frame the server has not answered.
struct Flight {
    /// The frame's `client-event-id`: its write's own id when it holds one
    /// write, so that a write sent alone carries the same id on every send,
    /// in this process and the next.
    id: String,
    /// The writes in it, by their ids, oldest first.
    members: Vec<String>,
    /// Which send this is, so that a timer set for one frame leaves the next
    /// alone.
    turn: u64,
    /// What happens when no answer comes ([`next_frame`]).
    _unanswered: Later,
}

/// What is on the wire, and what the server's answers have taught about the
/// writes still waiting.
#[derive(Default)]
struct Line {
    /// The connection's queue of messages to send. A place in it is how the
    /// connection is told there may be a frame of writes to send
    /// ([`Line::wake`]). `None` in a state no connection will ever serve.
    outgoing: Option<mpsc::UnboundedSender<Outgoing>>,
    /// How the connection is told to make way for a new one.
    reconnect: Option<mpsc::UnboundedSender<()>>,
    /// The frame that holds the line: nothing else is sent until the server
    /// answers it, or has not for `write_answer_timeout`.
    in_flight: Option<Flight>,
    /// Frames the server did not answer in time. They hold nothing up any
    /// more, and their writes are not sent again on this connection (the
    /// server may yet apply them); an answer that still comes is taken.
    late: Vec<Flight>,
    /// Refusals of writes the server may have taken before ([`twice`]).
    doubts: Vec<twice::Doubt>,
    /// Writes of which at least one is refused as written: the last frame of
    /// several the server refused, less what it has answered since.
    suspect: Vec<String>,
    /// Refusals in a row, with no frame accepted between them.
    refused_in_a_row: u32,
    /// How many frames in a row the server could not take for now. After one
    /// it is sent one write at a time until it takes one: a frame too large
    /// for it then gets through, and a write it cannot do holds up only the
    /// ones behind it.
    failures: u32,
    /// The wait before the next frame after such a failure, by its turn.
    waiting: Option<u64>,
    /// When the server said to try again, as Unix milliseconds, until it
    /// takes a write: nothing is sent before, over whatever connection.
    not_before: Option<i64>,
    /// The disk is being told that a server may be given the writes waiting:
    /// the next frame goes when it has been ([`say_given`]).
    saying: bool,
    turn: u64,
}

/// [`Line::wake`], for whoever holds the queue and not the line.
fn wake(outgoing: &mpsc::UnboundedSender<Outgoing>) {
    let _ = outgoing.send(Outgoing {
        id: String::new(),
        msg: ClientMessage::Transact { tx_steps: Value::Null },
    });
}

impl Line {
    /// Take a place in the connection's queue of messages to send. When the
    /// connection reaches it, it sends the next frame of writes, if there is
    /// one to send then ([`next_frame`]).
    ///
    /// The place is a `transact` with nothing in it, which is never sent as
    /// it is. It keeps writes in turn with everything else the client sends:
    /// a write made after a presence was set goes out after it.
    fn wake(&self) {
        if let Some(outgoing) = &self.outgoing {
            wake(outgoing);
        }
    }

    fn one_at_a_time(&self) -> bool {
        self.failures > 0 || self.refused_in_a_row >= 2
    }

    /// Whether this write waits to be sent, to a server that has these
    /// attributes.
    fn is_to_go(&self, write: &PendingMutation, server: Option<&AttrsStore>) -> bool {
        write.tx_id.is_none() && write.lacks(server).is_none() && !self.is_out(&write.client_event_id)
    }

    /// Whether this write is not to be sent now: a frame the server has not
    /// answered holds it, or its answer is not understood yet.
    fn is_out(&self, id: &str) -> bool {
        self.in_flight
            .iter()
            .chain(&self.late)
            .any(|flight| flight.members.iter().any(|member| member == id))
            || self.doubts.iter().any(|doubt| doubt.write == id)
    }

    /// The writes of the frame sent with this id, which the server has now
    /// answered.
    fn take(&mut self, frame: &str) -> Option<Vec<String>> {
        if self.in_flight.as_ref().is_some_and(|flight| flight.id == frame) {
            return self.in_flight.take().map(|flight| flight.members);
        }
        let late = self.late.iter().position(|flight| flight.id == frame)?;
        Some(self.late.remove(late).members)
    }

    /// A write left the line without an answer (its caller took it back).
    /// A frame that holds no write any more holds nothing up.
    fn forget(&mut self, id: &str, still_held: &[PendingMutation]) {
        self.suspect.retain(|suspect| suspect != id);
        self.doubts.retain(|doubt| doubt.write != id);
        let empty = self.in_flight.as_ref().is_some_and(|flight| {
            !flight
                .members
                .iter()
                .any(|member| still_held.iter().any(|m| &m.client_event_id == member))
        });
        if empty {
            self.stop_waiting_for_the_frame();
        }
    }

    /// The frame on the wire stops holding the line. It stays known, so an
    /// answer that comes late still reaches its writes.
    fn stop_waiting_for_the_frame(&mut self) {
        if let Some(flight) = self.in_flight.take() {
            self.late.push(flight);
            self.wake();
        }
    }
}

impl Writes {
    /// Give the write path the connection's queue of messages to send, in
    /// which it takes a place whenever there may be a frame to send, and the
    /// way to ask for another connection.
    pub(super) fn connect(&mut self, outgoing: mpsc::UnboundedSender<Outgoing>, reconnect: mpsc::UnboundedSender<()>) {
        self.line.outgoing = Some(outgoing);
        self.line.reconnect = Some(reconnect);
    }
}

/// A connection is authenticated. Nothing sent on an earlier one will be
/// answered, so every unconfirmed write is in the line again, and the first
/// frame goes now, or when the server said it may. What the answers taught
/// about the writes still holds.
///
/// A write that was sent over an earlier one may be the server's already
/// ([`twice`]).
pub(super) fn connection_ready(s: &mut ReactorState) {
    for write in s.pending_mutations.iter_mut().filter(|write| write.tx_id.is_none()) {
        write.again |= was_offered(write, s.catalogs.server());
    }
    twice::said_again_before(s);
    let line = &mut s.writes.line;
    line.in_flight = None;
    line.late.clear();
    line.doubts.clear();
    if line.not_before.is_none_or(|at| at <= now_ms()) {
        line.waiting = None;
    }
    line.wake();
}

/// How a step may be used on an entity, as the write says.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// `mode: create`: the entity must not exist yet.
    Create,
    /// `mode: update`: the entity must exist already.
    Update,
    /// Neither: the entity is made if it is not there.
    Either,
}

/// What one write's steps are, for deciding whether it may share a frame.
struct Shape<'a> {
    steps: usize,
    /// Every step sets or merges a value of an entity named by its id.
    plain: bool,
    /// Each step's kind, its entity and its mode.
    parts: Vec<(&'a str, &'a str, Mode)>,
}

fn shape_of<'a>(steps: &'a Value, attrs: &AttrsStore) -> Shape<'a> {
    let list = steps.as_array().map(Vec::as_slice).unwrap_or_default();
    let mut shape = Shape {
        steps: list.len(),
        plain: steps.is_array(),
        parts: Vec::with_capacity(list.len()),
    };
    for step in list {
        let step = step.as_array().map(Vec::as_slice).unwrap_or_default();
        let named = (
            step.first().and_then(Value::as_str),
            step.get(1).and_then(Value::as_str),
            step.get(2).and_then(Value::as_str),
        );
        let (Some(kind @ ("add-triple" | "deep-merge-triple")), Some(entity), Some(attribute)) =
            named
        else {
            // Anything else (a delete, an unlink, a change to the catalog, an
            // entity named by a lookup) is read by the server against the
            // rows as they are before the frame: beside other writes it
            // would not see what they did.
            shape.plain = false;
            continue;
        };
        // A list as a value can name another entity by a lookup, which the
        // server also resolves before the frame's own rows exist. Only a
        // value of an attribute known not to be a link is surely data.
        let value_is_data = !step.get(3).is_some_and(Value::is_array)
            || attrs.get_attr(attribute).is_some_and(|attr| !attr.is_ref());
        let mode = match step.get(4) {
            None => Some(Mode::Either),
            Some(Value::Object(opts)) => match opts.get("mode").and_then(Value::as_str) {
                None if !opts.contains_key("mode") => Some(Mode::Either),
                Some("create") => Some(Mode::Create),
                Some("update") => Some(Mode::Update),
                _ => None,
            },
            Some(_) => None,
        };
        match (mode, value_is_data, step.len()) {
            (Some(mode), true, 4 | 5) => shape.parts.push((kind, entity, mode)),
            _ => shape.plain = false,
        }
    }
    shape
}

/// A frame being filled, and what a write must not do to join it.
///
/// The frame is one transaction on the server, and the server does three
/// things to a transaction that it does not do to writes sent one by one:
///
/// - It runs the steps kind by kind, each kind in the place it first
///   appeared, not step by step. So a write joins only when its steps come
///   no earlier in that order than the frame's last: then the order run is
///   the order written.
/// - It checks `mode: create` and `mode: update` against the rows as they
///   are before the frame. So a write that creates an entity the frame has
///   touched waits for the next frame (alone it would be refused, and here
///   it would pass), and so does one that updates an entity the frame may
///   be the one to make (alone it would pass, and here it would be refused).
/// - It reads deletes, unlinks, lookups and catalog changes against those
///   same rows. A write with any of them goes alone.
///
/// What is left shares a frame: values set on entities named by id. For
/// those, one transaction leaves the rows the writes leave one by one: the
/// last value of a single-valued attribute wins, and every value of a
/// many-valued one is kept.
struct Packing<'a> {
    max_writes: usize,
    max_steps: usize,
    writes: Vec<&'a PendingMutation>,
    steps: usize,
    /// Whether the first write may have company.
    shareable: bool,
    /// The kinds of step in the frame, in the order each first appeared.
    kinds: Vec<&'a str>,
    /// The furthest place in `kinds` any step has reached.
    reached: usize,
    /// Every entity a step in the frame names.
    touched: HashSet<&'a str>,
    /// Entities the frame may be the one to make: named by a step that does
    /// not say `mode: update`.
    may_make: HashSet<&'a str>,
}

impl<'a> Packing<'a> {
    fn new(max_writes: usize, max_steps: usize) -> Self {
        Packing {
            max_writes: max_writes.max(1),
            max_steps: max_steps.max(1),
            writes: Vec::new(),
            steps: 0,
            shareable: false,
            kinds: Vec::new(),
            reached: 0,
            touched: HashSet::new(),
            may_make: HashSet::new(),
        }
    }

    /// Put `write` in the frame if it may go there. The first always may:
    /// a write is never cut, however many steps it has.
    fn admit(&mut self, write: &'a PendingMutation, attrs: &AttrsStore) -> bool {
        let shape = shape_of(&write.tx_steps_json, attrs);
        let first = self.writes.is_empty();
        if first {
            self.shareable = shape.plain;
        } else {
            if !self.shareable
                || !shape.plain
                || self.writes.len() >= self.max_writes
                || self.steps + shape.steps > self.max_steps
            {
                return false;
            }
            let mut kinds = self.kinds.clone();
            let mut reached = self.reached;
            for &(kind, entity, mode) in &shape.parts {
                let place = place_of(&mut kinds, kind);
                let refused_alone = mode == Mode::Create && self.touched.contains(entity);
                let refused_here = mode == Mode::Update && self.may_make.contains(entity);
                if place < reached || refused_alone || refused_here {
                    return false;
                }
                reached = place;
            }
        }
        if shape.plain {
            for &(kind, entity, mode) in &shape.parts {
                self.reached = self.reached.max(place_of(&mut self.kinds, kind));
                self.touched.insert(entity);
                if mode != Mode::Update {
                    self.may_make.insert(entity);
                }
            }
        }
        self.steps += shape.steps;
        self.writes.push(write);
        true
    }
}

/// Where `kind` stands in the order the server will run the kinds, adding it
/// at the end when it is new.
fn place_of<'a>(kinds: &mut Vec<&'a str>, kind: &'a str) -> usize {
    match kinds.iter().position(|known| *known == kind) {
        Some(place) => place,
        None => {
            kinds.push(kind);
            kinds.len() - 1
        }
    }
}

/// An id for a frame of several writes, made from their ids: the same writes
/// sent together again carry the same id. In the form of a UUID (version 8,
/// the one for ids made by a rule of one's own), as every other id is.
fn frame_id(members: &[String]) -> String {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let (mut high, mut low) = (0xcbf2_9ce4_8422_2325_u64, 0x8422_2325_cbf2_9ce4_u64);
    for byte in members
        .iter()
        .flat_map(|id| id.bytes().chain(std::iter::once(0x1f)))
    {
        high = (high ^ u64::from(byte)).wrapping_mul(PRIME);
        low = (low.rotate_left(7) ^ u64::from(byte)).wrapping_mul(PRIME);
    }
    let high = (high & 0xffff_ffff_ffff_0fff) | 0x8000;
    let low = (low & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0xffff,
        low >> 48,
        low & 0xffff_ffff_ffff
    )
}

/// The next frame of writes to send, if there is one to send now: nothing
/// is on the wire, no wait is running, and a write is waiting.
///
/// Called by the connection when it reaches a place the write path took in
/// its queue ([`Line::wake`]). The frame it returns holds the line from here
/// until the server answers it.
pub(super) fn next_frame(cx: &SessionCtx<'_>, s: &mut ReactorState) -> Option<Outgoing> {
    if cx.is_over(s) {
        return None;
    }
    name_writes(cx, s);
    if !say_given(cx, s) {
        return None;
    }
    let ReactorState {
        pending_mutations,
        catalogs,
        writes,
        ..
    } = s;
    let on_disk = writes.durable.is_some();
    // Another write is taking this one's place: the line is woken when it
    // has, or gave up.
    let yielding = writes.turns.yielding();
    let line = &mut writes.line;
    if line.in_flight.is_some() || line.waiting.is_some() {
        return None;
    }

    let mut waiting = pending_mutations.iter().filter(|m| line.is_to_go(m, catalogs.server())).peekable();
    let head = waiting.peek().filter(|m| yielding != Some(m.event_id))?;
    // A frame is all suspects or none, so that an answer to it says
    // something about the suspects and nothing else.
    let of_suspects = line.suspect.contains(&head.client_event_id);
    let most = if line.one_at_a_time() {
        1
    } else if of_suspects {
        // Half of the suspects still waiting, so that the answer halves
        // where the refused write can be.
        let left = line.suspect.iter().filter(|id| !line.is_out(id)).count();
        (left / 2).max(1)
    } else {
        cx.options.max_batch_writes
    };
    let mut packing = Packing::new(most, cx.options.max_batch_steps);
    for write in waiting {
        if line.suspect.contains(&write.client_event_id) != of_suspects
            || yielding == Some(write.event_id)
            || (on_disk && write.given == Given::No)
            || !packing.admit(write, catalogs.all())
        {
            break;
        }
    }

    let members: Vec<String> = packing
        .writes
        .iter()
        .map(|m| m.client_event_id.clone())
        .collect();
    let (id, tx_steps) = match packing.writes.as_slice() {
        [one] => (one.client_event_id.clone(), one.tx_steps_json.clone()),
        several => (
            frame_id(&members),
            Value::Array(
                several
                    .iter()
                    .flat_map(|m| m.tx_steps_json.as_array().into_iter().flatten().cloned())
                    .collect(),
            ),
        ),
    };

    // Whatever comes of the frame, its writes may be the server's from here.
    for write in pending_mutations.iter_mut() {
        if members.contains(&write.client_event_id) {
            write.given = Given::Yes;
        }
    }

    line.turn += 1;
    let turn = line.turn;
    line.in_flight = Some(Flight {
        id: id.clone(),
        members,
        turn,
        _unanswered: Later(tokio::spawn(unanswered(
            Arc::downgrade(cx.state),
            cx.status_tx.subscribe(),
            turn,
            cx.options.write_answer_timeout,
            cx.options.write_answer_limit,
        ))),
    });
    Some(Outgoing {
        id,
        msg: ClientMessage::Transact { tx_steps },
    })
}

/// What a frame of writes with no answer comes to, from when it is sent.
///
/// It must not hold every later write for ever: after `wait` it stops holding
/// the line. And a connection that is open and never answers it leaves its
/// writes neither taken nor refused: after `limit` it makes way for another,
/// over which they are offered again.
///
/// An answer ends this. It keeps no client that is gone, nor its store, open.
async fn unanswered(
    state: std::sync::Weak<RwLock<ReactorState>>,
    status: watch::Receiver<ConnectionStatus>,
    turn: u64,
    wait: Duration,
    limit: Duration,
) {
    let sent = tokio::time::Instant::now();
    tokio::time::sleep_until(sent + wait).await;
    {
        let Some(state) = state.upgrade() else { return };
        let mut s = state.write().await;
        let line = &mut s.writes.line;
        if line.in_flight.as_ref().is_some_and(|flight| flight.turn == turn) {
            tracing::warn!(
                "instant-client: the server has not answered a frame of writes for {wait:?}; the writes behind it are sent"
            );
            line.stop_waiting_for_the_frame();
        }
    }
    tokio::time::sleep_until(sent + limit).await;
    let Some(state) = state.upgrade() else { return };
    let s = state.read().await;
    let line = &s.writes.line;
    let Some(flight) = line.late.iter().find(|flight| flight.turn == turn) else { return };
    let waits = |write: &PendingMutation| write.tx_id.is_none() && flight.members.contains(&write.client_event_id);
    let expired: Vec<&str> =
        s.pending_mutations.iter().filter(|write| waits(write)).map(|write| write.client_event_id.as_str()).collect();
    let is_open = *status.borrow() == ConnectionStatus::Authenticated;
    if let (Some(reconnect), true, false) = (&line.reconnect, is_open, expired.is_empty()) {
        tracing::warn!(
            name: "outbox.mutation.ack-timeout-batch",
            expired_count = expired.len(),
            expired_mutation_ids = %crate::persist::a_dozen(expired.iter().copied()),
            "instant-client: the server has not answered a frame of writes for {limit:?}; they are offered again over a new connection"
        );
        let _ = reconnect.send(());
    }
}

/// Whether the next frame may go as far as the disk is concerned: it says
/// that a server may be given the oldest write waiting. When it does not
/// yet, it is told so of every write in the line, and the line is woken when
/// it has been.
///
/// Only writes made with no session open wait for this, once, at the next
/// one: one small row, however many they are.
fn say_given(cx: &SessionCtx<'_>, s: &mut ReactorState) -> bool {
    let line = &s.writes.line;
    if line.saying {
        return false;
    }
    let Some(durable) = &s.writes.durable else { return true };
    let next = s.pending_mutations.iter().find(|m| line.is_to_go(m, s.catalogs.server()));
    if next.is_none_or(|m| m.given != Given::No) {
        return true;
    }
    let told: HashSet<String> = s
        .pending_mutations
        .iter()
        .filter(|m| m.given == Given::No)
        .map(|m| m.client_event_id.clone())
        .collect();
    let on_disk = durable.begin(|tx| tx.offered_up_to_now());
    s.writes.line.saying = true;
    let state = cx.state.clone();
    tokio::spawn(async move {
        if let Err(error) = on_disk.await {
            // A disk that takes nothing holds no write back.
            tracing::warn!("instant-client: could not note that waiting writes are being sent: {error}");
        }
        let mut s = state.write().await;
        for write in s.pending_mutations.iter_mut() {
            if write.given == Given::No && told.contains(&write.client_event_id) {
                write.given = Given::Soon;
            }
        }
        s.writes.line.saying = false;
        s.writes.line.wake();
    });
    false
}

/// Send nothing for `delay`, then the next frame.
fn wait_before_sending(cx: &SessionCtx<'_>, s: &mut ReactorState, delay: Duration) {
    let line = &mut s.writes.line;
    line.turn += 1;
    let turn = line.turn;
    line.waiting = Some(turn);
    let state = Arc::downgrade(cx.state);
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let Some(state) = state.upgrade() else { return };
        let mut s = state.write().await;
        let line = &mut s.writes.line;
        if line.waiting == Some(turn) {
            line.waiting = None;
            line.wake();
        }
    });
}

// ---------------------------------------------------------------------------
// The server's answers
// ---------------------------------------------------------------------------

/// The writes an answer is for: those of the frame sent with the id it
/// carries. An id that is no frame of this connection's may still be a
/// write's own (a write is sent alone under it), and then it is that write.
fn answered(s: &mut ReactorState, frame: &str) -> Option<Vec<String>> {
    if let Some(members) = s.writes.line.take(frame) {
        return Some(members);
    }
    s.pending_mutations
        .iter()
        .any(|m| m.client_event_id == frame)
        .then(|| vec![frame.to_string()])
}

/// `transact-ok`: the server accepted every write of the frame sent with
/// this id, as one transaction.
///
/// All of them are marked accepted on disk in one commit, each caller that
/// waits is told, and the queries are brought up to date once for the frame,
/// not once a write.
pub(super) fn transact_ok(
    cx: &SessionCtx<'_>,
    s: &mut ReactorState,
    frame: Option<&str>,
    tx_id: Option<i64>,
) {
    // A frame without an id (not what the server sends) is taken as the
    // answer to the frame on the wire, or else to the oldest unconfirmed
    // write, never the newest.
    let members = match frame {
        Some(id) => answered(s, id),
        None => match s.writes.line.in_flight.as_ref().map(|flight| flight.id.clone()) {
            Some(on_the_wire) => answered(s, &on_the_wire),
            None => s
                .pending_mutations
                .iter()
                .find(|m| m.tx_id.is_none())
                .map(|m| vec![m.client_event_id.clone()]),
        },
    };

    let Some(mut members) = members else {
        // A second answer to a write already answered, or to one that timed
        // out. It belongs to nobody.
        Reactor::unrouted(
            cx.link,
            &format!("transact-ok (tx-id {tx_id:?}) for client-event-id {frame:?}, which is not a pending write"),
        );
        return;
    };
    // The server takes writes: whatever was suspected of the ones it just
    // took is cleared, and frames are full again.
    let line = &mut s.writes.line;
    line.suspect.retain(|id| !members.contains(id));
    line.refused_in_a_row = 0;
    line.failures = 0;
    line.not_before = None;
    line.wake();

    // One its caller took back while the frame was out is not in the line any
    // more, and one a later write has said again since was taken with that.
    members.retain(|id| s.pending_mutations.iter().any(|m| &m.client_event_id == id && m.tx_id.is_none()));
    let members = twice::said_again(s, members);
    super::followed::saved(s, &members, tx_id);
    // What the server took goes into the device's one copy of every entity,
    // read from the line while the writes are still in it.
    super::device_rt::took(s, &members, tx_id);
    accept(s, &members, tx_id);
    twice::a_later_write_ended(cx.state, cx.mutation_error_tx, s);
}

/// The attributes these writes made are in the server's catalog, now that it
/// took them: they join the one held here, as in the TypeScript client. The
/// server says them itself with a query's next answer, which may never come,
/// and a write that waits may use them.
///
/// They are kept with the rest of the server's from here on. A client that
/// writes by field names knew them since it made the write, for itself alone.
fn learn_attributes(s: &mut ReactorState, members: &[String]) {
    let makes = |m: &PendingMutation| m.changes_attrs() && members.contains(&m.client_event_id);
    if !s.pending_mutations.iter().any(makes) {
        return;
    }
    let mut learned = false;
    for maker in s.pending_mutations.iter().filter(|m| makes(m)) {
        learned |= s.catalogs.learn(&maker.tx_steps);
    }
    save_attrs(s);
    if learned {
        super::device_rt::catalog_changed(s);
    }
}

/// The server has these writes, all there is to them as of transaction
/// `tx_id`: they are marked accepted on disk in one commit, each caller that
/// waits is told, and the queries are brought up to date once for all of them.
fn accept(s: &mut ReactorState, members: &[String], tx_id: Option<i64>) {
    learn_attributes(s, members);
    let line = &mut s.writes.line;
    line.suspect.retain(|id| !members.contains(id));
    line.doubts.retain(|doubt| !members.contains(&doubt.write));
    let mut removed_directly = super::touch::Touched::default();
    // Those of them that stay in the line, by their places in it, and those
    // that leave it now.
    let mut taken: Vec<usize> = Vec::new();
    let mut gone: Vec<PendingMutation> = Vec::new();
    let now = s.clock.now();
    let mut on_disk: Vec<String> = Vec::new();
    for id in members {
        let Some(i) = s
            .pending_mutations
            .iter()
            .position(|m| &m.client_event_id == id && m.tx_id.is_none())
        else {
            continue;
        };
        if s.writes.held.contains(id) {
            on_disk.push(id.clone());
        }
        match tx_id {
            Some(tx) => {
                s.pending_mutations[i].tx_id = Some(tx);
                s.pending_mutations[i].confirmed_at = Some(now);
                taken.push(i);
            }
            None => {
                // Confirmed without a tx-id: nothing to wait for.
                let write = s.pending_mutations.remove(i);
                removed_directly.extend(&write.touches(s.catalogs.all()));
                gone.push(write);
            }
        }
    }
    count_unanswered(s);
    // Each caller that still waits is told.
    for write in taken.into_iter().map(|i| &s.pending_mutations[i]).chain(&gone) {
        tell(&mut s.pending_txs, &s.writes, write, || Ok(tx_id));
    }
    if let (Some(durable), false) = (&s.writes.durable, on_disk.is_empty()) {
        durable.submit("mark writes accepted", move |tx| {
            let ids: Vec<&str> = on_disk.iter().map(String::as_str).collect();
            tx.mark_confirmed_batch(&ids, tx_id).map(|_| ())
        });
    }
    // Recompute queries already at or past `tx` (an out-of-order
    // `RefreshOk(102)` before `TransactOk(101)`) even if a lagging sibling
    // keeps the writes in the line.
    let affected_hashes: Vec<String> = tx_id.map_or_else(Vec::new, |tx| {
        let passed = |sub: &super::QuerySub| sub.processed_tx_id.is_some_and(|p| p >= tx);
        s.queries.iter().filter(|(_, sub)| passed(sub)).map(|(hash, _)| hash.clone()).collect()
    });

    // Clean up mutations that have been processed by all queries.
    let cleaned = Reactor::cleanup_confirmed_mutations(s);
    if !gone.is_empty() {
        reconcile(s);
    }
    // The writes that left wake the queries that read what they wrote
    // (#3468), with those already past this transaction.
    match (gone.is_empty(), cleaned) {
        (true, None) => {
            if !affected_hashes.is_empty() {
                Reactor::recompute_queries(s, &affected_hashes);
            }
        }
        (_, cleaned) => {
            if let Some(cleaned) = cleaned {
                removed_directly.extend(&cleaned);
            }
            Reactor::recompute_queries_touched(s, &removed_directly, &affected_hashes);
        }
    }
}

/// The server answered the frame sent with this id with an error. Returns
/// `false`, having done nothing, when the id is no write's.
///
/// What the error means depends on what the frame held:
///
/// - **One write, a final answer.** The write is a refusal: it leaves the
///   line (the writes behind it are not held up, and no reconnect sends it
///   again), it is kept for its owner to look at, send again or discard, and
///   whoever waits for it is told. Unless it was offered before, and the
///   server may have taken it then ([`twice`]).
/// - **Several writes, a final answer.** Nothing was applied, and at least
///   one of them is refused as written. None becomes a refusal on that: they
///   are suspects, and are sent again in halves until the refused one is
///   alone ("Sending", above).
/// - **A passing failure.** Its writes are sent again after a wait
///   ([`failing::pause`]), one at a time until the server takes one, for as
///   long as it takes. A server in trouble refuses nothing: no write is given
///   up for it, and none leaves the screen.
pub(super) fn failed(cx: &SessionCtx<'_>, s: &mut ReactorState, frame: &str, error: &ServerError) -> bool {
    let Some(members) = answered(s, frame) else {
        return false;
    };
    // Whether the answer is about one write: only then does it say anything
    // of that write. (A frame of several, all but one since taken back by
    // their callers, was still judged by the server as several.)
    let alone = members.len() == 1;
    // A write its caller took back while the frame was out is gone, and one
    // a later write has said again since was taken with that.
    let live: Vec<String> = members
        .into_iter()
        .filter(|id| s.pending_mutations.iter().any(|m| &m.client_event_id == id && m.tx_id.is_none()))
        .collect();
    let failure = error.of_a_write();
    let message = &error.message;

    match (failure, alone, live.as_slice()) {
        (_, _, []) => {}
        (Failure::Transient, _, several) => {
            // It may have failed after it had them in. A limit is said
            // before they are looked at.
            for write in s.pending_mutations.iter_mut().filter(|write| several.contains(&write.client_event_id)) {
                write.again |= !error.is_rate_limit();
            }
            let line = &mut s.writes.line;
            line.failures = line.failures.saturating_add(1);
            line.not_before = line.not_before.max(error.retry_at_ms);
            let pause = failing::pause(cx.options, line.failures, line.not_before, now_ms());
            tracing::warn!(
                writes = several.len(),
                failures = line.failures,
                "instant-client: the server could not take a frame of writes ({message}); sending them again, one at a time, in {pause:?}"
            );
            wait_before_sending(cx, s, pause);
        }
        (_, true, [id]) => {
            let line = &mut s.writes.line;
            line.refused_in_a_row += 1;
            // The refused write of the suspects is found: what the frame's
            // refusal said about the others is used up.
            if line.suspect.contains(id) {
                line.suspect.clear();
            }
            twice::refused(cx, s, id, error);
        }
        (_, _, several) => {
            tracing::debug!(
                writes = several.len(),
                "instant-client: the server refused a frame of writes ({message}); sending them again in halves to find which"
            );
            let line = &mut s.writes.line;
            line.refused_in_a_row += 1;
            line.suspect = several.to_vec();
        }
    }
    // The line moves on (unless a wait was just set, which sends when it ends).
    s.writes.line.wake();
    true
}

/// Make the write with this id a refusal: out of the line, kept on disk with
/// the server's answer, and its caller told.
fn refuse(
    errors: &Listener<MutationError>,
    s: &mut ReactorState,
    id: &str,
    error: &ServerError,
) {
    let waits = |m: &PendingMutation| m.client_event_id == id && m.tx_id.is_none();
    let Some(index) = s.pending_mutations.iter().position(waits) else { return };
    let removed = s.pending_mutations.remove(index);
    super::device_rt::unwrote(s, &removed);
    count_unanswered(s);
    s.writes.line.suspect.retain(|suspect| suspect != id);
    if let (Some(durable), true) = (&s.writes.durable, s.writes.held.remove(id)) {
        let (event, why) = (id.to_string(), error.clone());
        // What the server itself stated of this write while it waited.
        let shown: Vec<Slot> = if removed.shown.is_empty() {
            Vec::new()
        } else {
            slots_by_step(&removed.tx_steps_json, s.catalogs.all())
                .into_iter()
                .filter(|(place, slot)| slot.said.is_some() && removed.shown.contains(place))
                .map(|(_, slot)| slot)
                .collect()
        };
        durable.submit("keep a refused write", move |tx| {
            tx.refuse_shown(&event, &Refusal::from(&why), &shown).map(|_| ())
        });
    }
    let refusal = MutationError {
        event_id: removed.event_id,
        client_event_id: id.to_string(),
        failure: error.of_a_write(),
        status: error.status,
        server_type: error.kind.clone(),
        message: error.message.clone(),
        hint: error.hint.clone(),
        trace_id: error.trace_id.clone(),
        offered_before: removed.again,
    };
    errors.tell(refusal.clone());
    // Every query that showed the refused write, without it (#3468).
    let touched = removed.touches(s.catalogs.all());
    Reactor::recompute_queries_touched(s, &touched, &[]);
    tell(&mut s.pending_txs, &s.writes, &removed, || {
        Err(ClientError::Refused(Box::new(refusal.clone())))
    });
}

/// Bring the disk's outbox in line with the reactor's: a write that has left
/// the line (accepted and passed by every query, or withdrawn) leaves the
/// disk. Called wherever the line shrinks.
pub(super) fn reconcile(s: &mut ReactorState) {
    let Some(durable) = &s.writes.durable else { return };
    let told = s.writes.notes.left(s.pending_mutations.iter());
    if !told.is_empty() {
        durable.submit("remove what push notes told", move |tx| tx.remove_pushed(&told));
    }
    let own = || s.pending_mutations.iter().filter(|m| !m.pushed);
    if s.writes.held.len() == own().count()
        && own()
            .all(|m| s.writes.held.contains(&m.client_event_id))
    {
        return;
    }
    let live: HashSet<&str> = s
        .pending_mutations
        .iter()
        .map(|m| m.client_event_id.as_str())
        .collect();
    let gone: Vec<String> = s
        .writes
        .held
        .iter()
        .filter(|id| !live.contains(id.as_str()))
        .cloned()
        .collect();
    if gone.is_empty() {
        return;
    }
    for id in &gone {
        s.writes.held.remove(id);
    }
    durable.submit("remove writes that are done", move |tx| {
        let ids: Vec<&str> = gone.iter().map(String::as_str).collect();
        tx.remove_writes(&ids).map(|_| ())
    });
}

// ---------------------------------------------------------------------------
// Writes that name their attributes
// ---------------------------------------------------------------------------
//
// A host may call an attribute by its name (`todos/color`) and leave its id to
// this client: see `named_attrs.rs`. The server may have no attribute of that
// name yet. A new version of an app writes a new field from its first launch,
// and the server's schema is changed by someone else, at another time.
//
//   the line:  w1   w2   w3 {color}   w4
//              └──┬──┘                └┬┘
//                 sent                 sent: w3 holds nothing up
//
//   the server says it has todos/color ─▶ w3 is sent, before what was made
//                                         after it and has not gone
//
// Until then w3 waits as any other write does: shown, kept, counted, and its
// host may take it back. Nobody is told that it was refused. Nothing refused
// it.

/// Give every waiting write that names an attribute by what it is called (one
/// of a host that keeps names, or brought across from its store) the server's
/// ids, as far as it has them, in the line and on disk. Done as a session
/// opens, and before each frame of writes for those made since; and once by
/// each catalog.
pub(super) fn name_writes(cx: &SessionCtx<'_>, s: &mut ReactorState) {
    let Some(server) = s.catalogs.server() else { return };
    let is_unnamed = |m: &PendingMutation| {
        let is_named = |by: &super::Attributes| Arc::ptr_eq(by, &server.attrs);
        m.tx_id.is_none() && m.holds_names() && !m.named_by.as_ref().is_some_and(is_named)
    };
    if !s.pending_mutations.iter().any(is_unnamed) {
        return;
    }
    let mut lacking: BTreeMap<Arc<str>, usize> = BTreeMap::new();
    let mut malformed: Vec<(String, String)> = Vec::new();
    for write in s.pending_mutations.iter_mut().filter(|m| is_unnamed(m)) {
        let store = s
            .writes
            .durable
            .as_ref()
            .filter(|_| s.writes.held.contains(&write.client_event_id));
        if let Some(link) = name_write(write, server, store) {
            malformed.push((write.client_event_id.clone(), link));
        } else if let Some(name) = write.lacks(Some(server)) {
            *lacking.entry(name).or_default() += 1;
        }
    }
    for (name, writes) in lacking {
        if s.writes.said_lacking.insert(name.clone()) {
            tracing::warn!(
                writes,
                attribute = %name,
                "instant-client: the server has no such attribute yet; the writes that name it wait for it"
            );
        }
    }
    // The Swift client's words for it.
    for (id, link) in malformed {
        let why = format!("Reverse relation '{link}' does not point to an entity id or lookup ref.");
        tracing::warn!(event_id = %id, "instant-client: a write cannot be sent ({why}); it is kept as a refusal");
        let error = ServerError::new(None, Some("validation-failed".into()), Some(why), None, now_ms());
        refuse(cx.mutation_error_tx, s, &id, &error);
    }
}

/// Give one write the server's ids for the attributes it names, in memory
/// and in `store`, when that holds it. Returns the name of a link that points
/// at no entity: a write with one is not changed, and can never be sent.
fn name_write(write: &mut PendingMutation, server: &AttrsStore, store: Option<&Durable>) -> Option<String> {
    let named = named_attrs::resolve(&write.tx_steps_json, server);
    let malformed = named.unread.iter().find_map(|(_, why)| match why {
        Unread::NoEntity(link) => Some(link.clone()),
        Unread::NoAttribute(_) => None,
    });
    if malformed.is_some() {
        return malformed;
    }
    let lacks: Option<Arc<str>> = named.lacks().map(Arc::from);
    if let Some(steps) = named.steps {
        if let Some(store) = store {
            let slots = slots_of(&steps, server);
            let (id, text) = (write.client_event_id.clone(), steps.to_string());
            store.submit("name a write's attributes by the server's ids", move |tx| {
                tx.replace_steps(&id, &text, &slots).map(|_| ())
            });
        }
        write.tx_steps = core_steps(&steps).into();
        write.tx_steps_json = steps;
        write.shown.clear();
        write.facts = Default::default();
    }
    write.named_by = Some(server.attrs.clone());
    write.facts.lacks.get(server, || lacks);
    None
}

// ---------------------------------------------------------------------------
// The catalog, the user, local ids
// ---------------------------------------------------------------------------

/// A session opened: keep the catalog the server sent and the user it named.
pub(super) fn session_opened(s: &mut ReactorState) {
    save_attrs(s);
    let Some(durable) = &s.writes.durable else { return };
    // An admin session has no user of its own to come back as.
    if s.config.admin_token.is_none() {
        // #3445: the server's hello names the user by its own fields and
        // never by the refresh token, and the stored user is the only place
        // the token lives. The user kept is the server's fields with the
        // token this session opened with, or the next launch opens as nobody.
        //
        // A hello that names nobody erases nothing, whatever token the
        // session opened with: forgetting the user made the next launch a new
        // guest and left every write the device held without its owner (Build
        // 524). Only a sign-out ([`Reactor::set_stored_user`]) forgets it.
        let Some(named) = s.user.clone().filter(|u| !u.is_null()) else {
            return;
        };
        let token = s.config.refresh_token.as_deref();
        let user = Some(kept_user(s.writes.saved_user.as_ref(), named, token).to_string());
        // The user the store already holds is not written again.
        if s.writes.saved_user.as_ref() == Some(&user) {
            return;
        }
        s.writes.saved_user = Some(user.clone());
        durable.submit("keep the signed-in user", move |tx| tx.save_user(user.as_deref()));
    }
}

/// The user a session's hello leaves in the store (#3445): what the store
/// held of the same user (a host's own fields, such as when it was saved),
/// the server's fields over it, and the refresh token the session opened
/// with when the server did not state one.
fn kept_user(stored: Option<&Option<String>>, named: Value, token: Option<&str>) -> Value {
    let Value::Object(server) = named else {
        return named;
    };
    let mut user = stored
        .and_then(|kept| kept.as_deref())
        .and_then(|json| serde_json::from_str::<Value>(json).ok())
        .and_then(|kept| match kept {
            Value::Object(kept) if kept.get("id") == server.get("id") => Some(kept),
            _ => None,
        })
        .unwrap_or_default();
    // A token the store held for another session is not this one's.
    if token.is_some() {
        user.remove("refresh_token");
    }
    user.extend(server);
    if let Some(token) = token {
        user.entry("refresh_token")
            .or_insert_with(|| Value::String(token.to_owned()));
    }
    Value::Object(user)
}

/// The catalog as the store keeps it, each attribute `(id, json)` in the
/// order of the ids.
fn catalog_rows(attrs: &AttrsStore) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = attrs
        .attrs
        .values()
        .filter_map(|attr| Some((attr.id.clone(), serde_json::to_string(attr).ok()?)))
        .collect();
    rows.sort();
    rows
}

/// The server said its attributes in an open session: they are kept, and if
/// they are `others` than before, a write that waited for one of them can go.
pub(super) fn attributes_came(s: &mut ReactorState, others: bool) {
    save_attrs(s);
    if others {
        s.writes.line.wake();
    }
}

/// Keep the server's attributes and its name for them, unless they are the
/// ones already kept.
fn save_attrs(s: &mut ReactorState) {
    let (Some(durable), Some(server)) = (&s.writes.durable, s.catalogs.server()) else {
        return;
    };
    let now = (server.attrs.clone(), s.catalogs.name().map(str::to_string));
    let kept = s.writes.saved_attrs.as_ref();
    let has_rows = kept.is_some_and(|(attrs, _)| Arc::ptr_eq(attrs, &now.0));
    if has_rows && kept.is_some_and(|(_, name)| *name == now.1) {
        return;
    }
    let rows = (!has_rows).then(|| catalog_rows(server));
    let name = now.1.clone();
    s.writes.saved_attrs = Some(now);
    // One commit has both: a name beside other attributes would keep a device
    // from ever hearing of the ones it lacks.
    durable.submit("keep the attribute catalog", move |tx| {
        if let Some(rows) = &rows {
            let pairs: Vec<(&str, &str)> = rows.iter().map(|(id, json)| (id.as_str(), json.as_str())).collect();
            tx.save_attrs(&pairs)?;
        }
        tx.name_attrs(name.as_deref())
    });
}

/// The device's id for `name`, from the store when there is one: the same on
/// every launch.
pub(super) async fn local_id(state: &Arc<RwLock<ReactorState>>, name: &str) -> String {
    let durable = {
        let s = state.read().await;
        if let Some(id) = s.local_ids.get(name) {
            return id.clone();
        }
        s.writes.durable.clone()
    };
    let fresh = instant_core::utils::id::uuid_v4();
    let id = match durable {
        Some(durable) => {
            let (key, candidate) = (name.to_string(), fresh.clone());
            durable
                .run(move |tx| tx.local_id(&key, &candidate))
                .await
                .unwrap_or(fresh)
        }
        None => fresh,
    };
    state
        .write()
        .await
        .local_ids
        .entry(name.to_string())
        .or_insert(id)
        .clone()
}

/// Wait until everything sent to the store so far is on disk.
pub(super) async fn flush(state: &Arc<RwLock<ReactorState>>) {
    let durable = state.read().await.writes.durable.clone();
    if let Some(durable) = durable {
        let _ = durable.flush().await;
    }
}

// ---------------------------------------------------------------------------
// Query results on disk
// ---------------------------------------------------------------------------
//
// The disk holds a copy of each query's confirmed base, one row per entity.
// It is kept equal to the base the way the base itself is kept: by the
// entities a change touched. A result of 3,000 entities in which one changed
// writes one row, whether the server sent a delta or restated the whole
// result; a result restated unchanged writes no entity at all.
//
//   the server speaks ─▶ base changes ─▶ CompactDiff ─▶ job ─▶ rows written
//                                        (shared slices)      (encoded on the
//                                                              store's thread)

/// How the rows on disk stand to a query's confirmed base.
#[derive(Default)]
enum Standing {
    /// None were read or written: the next result is written whole.
    #[default]
    Unknown,
    /// They are the base: the next change is written as the entities it
    /// touched.
    InStep,
    /// They are an earlier base, for a change could not be written (the
    /// store's thread says so). The next one is written whole, and with it
    /// that these left the result since.
    Behind(Vec<Removed>),
    /// They are the names of what an older client's answer held, and no more
    /// ([`crate::persist`]'s `older_answers`). The next result is written
    /// whole, and those of them it does not hold have left.
    ByName(HashSet<Eid>),
}

/// What the store on disk holds of one query's result, as the reactor knows.
#[derive(Default)]
pub(super) struct OnDisk {
    standing: Arc<Mutex<Standing>>,
    /// The numbers last sent to the disk, so that a result restated with
    /// nothing new sends nothing.
    sent: Option<Numbers>,
}

/// As of when a result is what it is ([`QueryMeta`]).
#[derive(Clone, Copy, PartialEq)]
struct Numbers {
    version: Option<i64>,
    processed_tx_id: Option<i64>,
    whole_tx_id: Option<i64>,
}

impl OnDisk {
    /// Whether the disk holds rows of the query, so that a change of the
    /// base is worth gathering: as the entities it touched, or, when the
    /// rows are of an earlier base, for what left it.
    pub(super) fn wants_changes(&self) -> bool {
        matches!(*of(&self.standing), Standing::InStep | Standing::Behind(_))
    }

    /// For a read sent now: how far the server has said that its answer
    /// `stands`.
    pub(super) fn as_of(&self, stands: Stands) -> AsOf {
        AsOf { standing: self.standing.clone(), stands }
    }
}

/// How far the server had got with a query when a read was sent.
pub(super) struct AsOf {
    standing: Arc<Mutex<Standing>>,
    stands: Stands,
}

impl AsOf {
    /// Asked on the store's thread, behind every job sent before the read.
    /// When one of those could not be written, the rows on disk are an earlier
    /// answer's, and so is the number beside them.
    pub(super) fn now(&self) -> Stands {
        match *of(&self.standing) {
            Standing::InStep => self.stands,
            _ => self.stands.of_an_earlier_answer(),
        }
    }
}

fn of(standing: &Mutex<Standing>) -> MutexGuard<'_, Standing> {
    standing.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Writes {
    /// Whether this client keeps query results on disk, and so wants each
    /// change of a base as the entities it touched.
    pub(super) fn keeps_results(&self) -> bool {
        self.durable.is_some()
    }
}

/// Note which waiting writes' inserts the server itself now states.
///
/// `hash`'s base just changed by the server's word and holds no write of this
/// client's yet. A write that still waits for its answer, and one of whose
/// plain inserts set the very value the server states, lost nothing there
/// should the server refuse it: the server holds what was written.
///
/// ```text
///   write (waiting)   ["add-triple", "t1", title, "one"]
///   the server's row  t1 title = "one"        ──▶ step 0 is shown
///   refused later     slot (t1, todos/title)  ──▶ covered_by = '$server'
/// ```
///
/// With no write waiting, the usual state, this reads nothing. With a diff,
/// only the entities the change touched are looked at. `about` picks the
/// writes it is asked of.
fn note_shown(
    s: &mut ReactorState,
    hash: &str,
    diff: Option<&CompactDiff>,
    about: impl Fn(&PendingMutation) -> bool,
) {
    if s.pending_mutations.is_empty() {
        return;
    }
    let ReactorState {
        queries,
        pending_mutations,
        ..
    } = s;
    let Some(sub) = queries.get(hash) else { return };
    if sub.local_only {
        return;
    }
    let Some(store) = sub.server_store.as_ref() else { return };
    let touched: Option<HashSet<&instant_core::compact::Eid>> =
        diff.map(|diff| diff.upserted.iter().map(|(id, _)| id).collect());
    if touched.as_ref().is_some_and(HashSet::is_empty) {
        return;
    }
    let mut found: Vec<(usize, usize)> = Vec::new();
    for (at, write) in pending_mutations.iter().enumerate().filter(|(_, write)| about(write)) {
        for (place, step) in write.tx_steps.iter().enumerate() {
            if step.len() < 4 || step[0].as_str() != Some("add-triple") || step[1].as_str().is_none() {
                continue;
            }
            if write.shown.contains(&place) {
                continue;
            }
            if let Some(touched) = &touched {
                if !touched.contains(&instant_core::compact::Eid::from_value(&step[1])) {
                    continue;
                }
            }
            if store.has_triple(&step[1], &step[2], &step[3]) {
                found.push((at, place));
            }
        }
    }
    for (at, place) in found {
        pending_mutations[at].shown.push(place);
    }
}

/// A query's confirmed base just changed (a whole result, or a delta): bring
/// the disk in step.
///
/// `diff` is what the change did to the base, when the caller gathered it
/// ([`OnDisk::wants_changes`]). It is written as it is when the disk is known
/// to hold the base it applies to. Otherwise the whole base is written, once,
/// and later changes are written as diffs again.
///
/// The device's rows are told what changed too, and all there is when the
/// server was `asked`: of an answer that is what it was when the query was
/// last open nothing is news, and a row may say otherwise since.
///
/// Called before the writes the server has not passed are put back on the
/// store: what goes to disk is the server's result and never a local write.
pub(super) fn base_changed(s: &mut ReactorState, hash: &str, diff: Option<CompactDiff>, asked: bool) {
    base_says(s, hash, diff, asked, None);
}

/// What rows of another answer bring to a query's base beside themselves.
#[derive(Default)]
pub(super) struct Join {
    /// They hold everything up to this transaction. The query itself has come
    /// no further than it had.
    pub(super) upto: i64,
    /// They themselves, also those that the base held so already. The device
    /// may have been told something else of one since.
    pub(super) rows: Vec<Eid>,
    /// Every row that the base holds no more for it, and those that it never
    /// held: this device can have made one that no answer ever had.
    pub(super) left: Vec<Removed>,
    /// What the host keeps, by name, in the same transaction as the rows.
    pub(super) notes: Vec<(String, String)>,
}

impl Join {
    fn keep_notes(&self, tx: &mut crate::persist::Tx<'_>) -> crate::persist::Result<()> {
        self.notes.iter().try_for_each(|(name, text)| tx.keep_host_note(name, Some(text)))
    }
}

/// Rows of another answer were joined to the base of a list that its host
/// keeps, and others left it by the host's word about each.
pub(super) fn base_joined(s: &mut ReactorState, hash: &str, diff: CompactDiff, join: Join) {
    base_says(s, hash, Some(diff), false, Some(join));
}

fn base_says(s: &mut ReactorState, hash: &str, diff: Option<CompactDiff>, asked: bool, mut join: Option<Join>) {
    if s.writes.durable.is_none() {
        return;
    }
    beneath::let_go(s, hash, diff.as_ref());
    note_shown(s, hash, diff.as_ref(), |_| true);
    let Some(sub) = s.queries.get(hash) else { return };
    let standing = sub.on_disk.standing.clone();
    // What it says it says as of its own number, also when frames about
    // other queries were ahead of that.
    let come_to = sub.heard.said.unwrap_or(0);
    // Nothing is known to be newer than an answer without a number.
    let lacks_as_of = sub.heard.said.unwrap_or(i64::MAX);
    let is_lacking = |id: &Eid| Removed { id: id.clone(), upto: lacks_as_of, is_gone: false };
    let mut left = match (&mut join, &diff) {
        (Some(join), _) => std::mem::take(&mut join.left),
        (None, Some(diff)) => diff.removed.iter().map(is_lacking).collect(),
        (None, None) => Vec::new(),
    };
    let in_step = match &*of(&standing) {
        Standing::InStep => true,
        Standing::Unknown => false,
        Standing::Behind(before) => {
            left.extend(before.iter().cloned());
            false
        }
        Standing::ByName(held) => {
            left.extend(held.iter().map(is_lacking));
            false
        }
    };
    if let Some(diff) = &diff {
        super::followed::left_behind(s, diff, &left);
    }
    // Written as it is, or gone along with all there is.
    let (patch, change) = if in_step { (diff, None) } else { (None, diff) };
    let base = s.queries.get(hash).and_then(|sub| sub.server_store.as_ref());
    let is_whole = asked || patch.is_none();
    // What was said again beside what changed.
    let said = base.and_then(|base| match &join {
        _ if is_whole => Some(base.whole()),
        Some(join) => Some(base.restated(&join.rows)),
        None => None,
    });
    // The device's one copy of every entity takes the same change, in the
    // same transaction as the query's own rows.
    let Some(says) = said.as_ref().or(patch.as_ref()) else { return };
    let word = match &join {
        Some(_) => Word::OfSome,
        None if asked => Word::First,
        None => Word::Next,
    };
    let upto = join.as_ref().filter(|_| !is_whole).map_or(come_to, |join| join.upto);
    super::push_rt::named(s, hash, says, upto, join.is_none());
    let join = join.unwrap_or_default();
    let device = super::device_rt::gather(s, hash, says, &left, upto, word);
    let Some(durable) = &s.writes.durable else { return };
    let Some(sub) = s.queries.get_mut(hash) else { return };
    let (version, processed_tx_id) = (sub.version, sub.heard.said);
    let whole_tx_id = sub.heard.whole.filter(|_| sub.heard.whole != processed_tx_id);
    let now = Numbers { version, processed_tx_id, whole_tx_id };
    let names_none = join.rows.is_empty() && left.is_empty();
    let lost = {
        let standing = standing.clone();
        move || {
            let mut standing = of(&standing);
            match &mut *standing {
                Standing::Behind(before) => before.extend(left),
                other => *other = Standing::Behind(left),
            }
        }
    };
    let key = hash.to_string();

    if let Some(diff) = patch {
        let is_kept = diff.is_empty() && sub.on_disk.sent == Some(now) && !sub.beside_is_unsaved();
        if is_kept && !asked && names_none {
            return;
        }
        let before = sub.on_disk.sent.replace(now);
        // The page info and aggregate, when they changed with the rows.
        let beside = sub.beside_to_save();
        durable.submit_or(
            "keep a query's changed rows",
            move |tx| {
                if !is_kept {
                    let rows = EncodedDiff::of(&diff);
                    tx.patch_query(&key, version, processed_tx_id, rows.removed(), rows.upserted())?;
                }
                if before.is_none_or(|before| before.whole_tx_id != whole_tx_id) {
                    tx.set_query_whole(&key, whole_tx_id)?;
                }
                if let Some((page_info, aggregate)) = &beside {
                    tx.set_query_beside(&key, page_info.as_deref(), aggregate.as_deref())?;
                }
                // Behind all the answer says: what a host is shown is held
                // to it.
                if let Some(device) = &device {
                    let says = said.as_ref().unwrap_or(&diff);
                    device.take(tx, &key, says, Some(&diff), &Answered::Changed(&diff))?;
                }
                join.keep_notes(tx)
            },
            lost,
        );
        return;
    }

    // The disk does not hold this base: write all of it.
    let Some(whole) = said else { return };
    let (page_info, aggregate) = sub.beside_text();
    sub.beside_saved();
    let meta = QueryMeta {
        query: sub.query.to_string(),
        version,
        processed_tx_id,
        whole_tx_id,
        page_info,
        aggregate,
    };
    sub.on_disk.sent = Some(now);
    *of(&standing) = Standing::InStep;
    let subscribed: Vec<String> = s.queries.keys().cloned().collect();
    let keep = durable.results_kept();
    durable.submit_or(
        "keep a query's result",
        move |tx| {
            let rows = EncodedDiff::of(&whole);
            // Asked before the whole takes their place.
            let held_by_name = tx.names_held(&key)?;
            let first = tx.save_query(&key, &meta, rows.upserted())?;
            if first {
                // Only a query stored for the first time can push the number
                // of stored results over the limit.
                let subscribed: Vec<&str> = subscribed.iter().map(String::as_str).collect();
                tx.evict_queries(&keep, &subscribed)?;
            }
            if let Some(device) = &device {
                let answered = match &held_by_name {
                    Some(held) => Answered::Over(held, &whole),
                    None if first => Answered::First(&whole),
                    None => Answered::Anew,
                };
                device.take(tx, &key, &whole, change.as_ref(), &answered)?;
            }
            join.keep_notes(tx)
        },
        lost,
    );
}

/// What the store holds for one query.
pub(super) enum Stored {
    /// What the server said about its result, and the result's entities as
    /// stored.
    Whole(QueryMeta, EntityRows),
    /// The entities that an older client's answer held.
    ByName(HashSet<Eid>),
}

/// The result the store holds for a query, if it holds one.
///
/// Read before the query is registered and the server asked for it, so that
/// the server's answer finds the rows the disk holds already in the query's
/// base. That answer is then compared with them as any result is with the
/// base, and what the disk already holds is not written again.
pub(super) async fn read_stored(state: &Arc<RwLock<ReactorState>>, hash: &str) -> Option<Stored> {
    let durable = state.read().await.writes.durable.clone()?;
    let key = hash.to_string();
    // Read, and nothing else: showing what the disk holds writes nothing.
    let (stored, was_used_today) = durable
        .read(move |tx| {
            let stored = match tx.load_query(&key)? {
                Some((meta, rows)) => Some(Stored::Whole(meta, rows)),
                None => tx.names_held(&key)?.map(Stored::ByName),
            };
            Ok((stored, tx.was_used_today(&key)?))
        })
        .await
        .ok()?;
    // When a result was last used decides which goes first when there are too
    // many. The day is close enough for that, so a query that is opened again
    // and again is written down once a day.
    if stored.is_some() && !was_used_today {
        let key = hash.to_string();
        durable.submit("note that a stored result was used", move |tx| tx.touch_query(&key));
    }
    stored
}

/// Make what the store held for a query that query's confirmed base, and
/// show it, until the server's own result arrives.
///
/// The entities carry no version, so no delta is applied to them. Of an
/// answer that is held by name there is nothing to show: what it held is
/// remembered, for the server's result to be held against.
pub(super) fn show_stored(s: &mut ReactorState, hash: &str, stored: Stored) {
    let Some(sub) = s.queries.get_mut(hash) else { return };
    // A store out being computed (#3468) is a base already.
    if sub.server_store.is_some() || sub.lent.is_some() {
        return;
    }
    let (meta, rows) = match stored {
        Stored::Whole(meta, rows) => (meta, rows),
        Stored::ByName(held) => {
            *of(&sub.on_disk.standing) = Standing::ByName(held);
            return;
        }
    };
    let Some(attrs) = s.catalogs.server() else { return };
    // Straight from the stored bytes into the store's own values.
    let mut store = CompactStore::new();
    let loaded = rows.load_into(&mut store, attrs);
    sub.server_store = Some(store);
    // And where the stored page starts and ends, as the server said then.
    sub.restore_beside(meta.page_info.as_deref(), meta.aggregate.as_deref());
    // Rows read from disk are not a result the server just sent: no version,
    // no refresh counted. They do say how far the server had got.
    if let Some(ptx) = meta.processed_tx_id {
        sub.heard.said = sub.heard.said.or(Some(ptx));
        sub.heard.whole = sub.heard.whole.or(meta.whole_tx_id).or(Some(ptx));
        if sub.processed_tx_id.is_none_or(|current| ptx > current) {
            sub.processed_tx_id = Some(ptx);
        }
    }
    sub.goes_by_rows(sub.heard.whole);
    // The base is the disk's rows, unless some could not be taken as they
    // are: then the next result is written whole.
    *of(&sub.on_disk.standing) = if loaded.whole() { Standing::InStep } else { Standing::Behind(Vec::new()) };
    // And the disk holds the version and the transaction it was last told:
    // a first answer that restates the rows at the same two writes nothing.
    if loaded.whole() {
        let QueryMeta { version, processed_tx_id, whole_tx_id, .. } = meta;
        sub.on_disk.sent = Some(Numbers { version, processed_tx_id, whole_tx_id });
    }
    let opened = [hash.to_string()];
    super::device_rt::spoke(s, &opened, Report::Opened);
    Reactor::recompute_queries(s, &opened);
}
