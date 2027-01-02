//! A write the server was offered and has not answered: what is left of it to
//! say, and what a refusal of it means.
//!
//! A connection can end between the server's taking a write and its answer,
//! and the write is offered again. The server does not know a write it has
//! seen before, so two things could go wrong:
//!
//! ```text
//!   offered ─ taken, the answer lost ─ offered again ─▶ refused: the row is there already
//!   offered ─ no answer ─ a later write taken ─ offered again ─▶ the older value over the newer
//! ```
//!
//! So what a later write says when the server takes it, an earlier one that
//! still waits says no more ([`said_again`]). A write with nothing left to say
//! is taken with it, and one with something left is offered without the rest.
//!
//! And a refusal of a write that was offered before is held against what the
//! server is known to have ([`refused`]). Of each thing the write says:
//!
//! ```text
//!   a row the server sent since says it              the write is taken
//!   a later write that waits says it, or more        nobody is told, until that one is answered
//!   a query that could show it is not answered yet   nobody is told, until it is, or for half a
//!   over this connection                             minute
//!   none of these                                    the write is refused
//! ```
//!
//! While nobody is told, the write waits as it did: it shows, and it counts.

use super::*;
use crate::reactor::{followed, Later};
use std::hash::{Hash, Hasher};

/// How long a refusal waits for the rows that may show there is nothing to
/// refuse. The server answers a query within seconds, or fails it.
const ROWS_COME_WITHIN: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// What writes say
// ---------------------------------------------------------------------------

/// What some writes say, in the words a [`Slot`] uses.
#[derive(Default)]
struct Said {
    /// Where a value was set: an attribute of an entity, or one value of an
    /// attribute that holds many.
    set: HashSet<(String, String)>,
    /// Every step but a removal of an entity: its kind, its slot and its value.
    steps: HashSet<(String, String, String, String)>,
    /// The entities removed, each with the namespace it was removed from.
    removed: HashSet<(String, Option<String>)>,
    /// What all of it is about, as [`subjects`] numbers it: an attribute of
    /// an entity, or the whole of one that was removed.
    about: HashSet<u64>,
}

/// What a step may be about: an attribute of an entity, or one value of an
/// attribute that holds many; or, with no facet, the entity.
fn subject(entity: &str, facet: Option<&str>) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    (entity, facet).hash(&mut hasher);
    hasher.finish()
}

/// All that `steps` are about, and the entities it is of. Later steps that
/// are about none of it leave them as they are, and that is quicker to see
/// than to read what both say.
fn subjects(steps: &Value, attrs: &AttrsStore) -> Arc<[u64]> {
    let slots = slots_by_step(steps, attrs);
    let of = |(_, slot): &(usize, Slot)| [subject(&slot.entity, None), subject(&slot.entity, Some(&slot.facet))];
    let all: BTreeSet<u64> = slots.iter().flat_map(of).collect();
    all.into_iter().collect()
}

impl Said {
    fn add(&mut self, steps: &Value, attrs: &AttrsStore) {
        for (place, slot) in slots_by_step(steps, attrs) {
            let step = &steps[place];
            // An entity named by a lookup may be another one by now.
            let (Some(kind), true) = (step[0].as_str(), step[1].is_string()) else { continue };
            let facet = (kind != "delete-entity").then_some(slot.facet.as_str());
            self.about.insert(subject(&slot.entity, facet));
            if kind == "delete-entity" {
                self.removed.insert((slot.entity, step[2].as_str().map(String::from)));
                continue;
            }
            // How many values an attribute holds is in the catalog. Without
            // that, a value says something of itself alone.
            let known = step[2].as_str().is_some_and(|written| named_attrs::attribute_of(written, attrs).is_some());
            if slot.said.is_some() && known {
                self.set.insert((slot.entity.clone(), slot.facet.clone()));
            }
            self.steps.insert((kind.to_string(), slot.entity, slot.facet, canonical_json(&step[3])));
        }
    }

    /// Whether any of this is about one of these [`subjects`].
    fn is_about(&self, subjects: &[u64]) -> bool {
        subjects.iter().any(|subject| self.about.contains(subject))
    }

    /// Whether what is said here, after `step`, leaves nothing of it: the
    /// value is another one now, or the same, or the entity is gone.
    fn undoes(&self, step: &Value, slot: &Slot) -> bool {
        let (Some(kind), true) = (step[0].as_str(), step[1].is_string()) else { return false };
        let entity = || slot.entity.clone();
        if kind == "delete-entity" {
            return self.removed.contains(&(entity(), step[2].as_str().map(String::from)));
        }
        let namespace = slot.facet.split('/').next().map(String::from);
        let said = |kind: &str| {
            let value = canonical_json(&step[3]);
            self.steps.contains(&(kind.to_string(), entity(), slot.facet.clone(), value))
        };
        self.removed.contains(&(entity(), None))
            || self.removed.contains(&(entity(), namespace))
            || self.set.contains(&(entity(), slot.facet.clone()))
            || said(kind)
            || (kind == "add-triple" && said("retract-triple"))
    }

    /// The places of the steps that still say something after what is said
    /// here. `None` when all do.
    fn leaves(&self, steps: &Value, attrs: &AttrsStore) -> Option<Vec<usize>> {
        let slots = slots_by_step(steps, attrs);
        let undone: HashSet<usize> = slots
            .iter()
            .filter(|(place, slot)| self.undoes(&steps[*place], slot))
            .map(|(place, _)| *place)
            .collect();
        if undone.is_empty() {
            return None;
        }
        let places = 0..steps.as_array().map_or(0, Vec::len);
        let still_said: HashSet<&str> = places
            .clone()
            .filter(|place| !undone.contains(place) && says_something(&steps[*place]))
            .map(|place| steps[place][1].as_str().unwrap_or_default())
            .collect();
        if still_said.is_empty() {
            return Some(Vec::new());
        }
        // An entity's own id goes with whatever else is still said of it: a
        // row without one is a row no query can name.
        let its_own_id = |place: usize| {
            let step = &steps[place];
            step[0] == "add-triple" && step[1] == step[3] && step[1].as_str().is_some_and(|id| still_said.contains(id))
        };
        let left: Vec<usize> = places.clone().filter(|place| !undone.contains(place) || its_own_id(*place)).collect();
        (left.len() < places.len()).then_some(left)
    }
}

/// Whether a step writes anything. What a rule is told beside a write does not.
fn says_something(step: &Value) -> bool {
    step[0] != "rule-params"
}

// ---------------------------------------------------------------------------
// A later write is taken
// ---------------------------------------------------------------------------

/// The server is taking the writes `taken`. What they say, a write before them
/// in the line that still waits says no more. Returns `taken`, and those that
/// are left with nothing to say: the server has all there was to them.
///
/// The disk is told before it is told that `taken` were accepted: a process
/// that ends between the two leaves the later write to be sent again, and
/// never the earlier one alone.
pub(super) fn said_again(s: &mut ReactorState, mut taken: Vec<String>) -> Vec<String> {
    let is_one = |write: &PendingMutation| taken.contains(&write.client_event_id);
    let Some(last) = s.pending_mutations.iter().rposition(is_one) else { return taken };
    let waits = |write: &PendingMutation| write.tx_id.is_none() && !is_one(write);
    // The usual case: what is taken was the head of the line.
    if !s.pending_mutations[..last].iter().any(waits) {
        return taken;
    }
    let given = taken.len();
    let attrs = s.catalogs.all();
    let mut said = Said::default();
    let mut left: Vec<(usize, Vec<usize>)> = Vec::new();
    for (place, write) in s.pending_mutations[..=last].iter().enumerate().rev() {
        if is_one(write) {
            said.add(&write.tx_steps_json, attrs);
        } else if waits(write) {
            let about = write.facts.subjects.get(attrs, || subjects(&write.tx_steps_json, attrs));
            if said.is_about(&about) {
                left.extend(said.leaves(&write.tx_steps_json, attrs).map(|steps| (place, steps)));
            }
        }
    }
    for (place, steps) in left {
        if steps.is_empty() {
            taken.push(s.pending_mutations[place].client_event_id.clone());
        } else {
            keep_only(s, place, &steps);
        }
    }
    let with_them = &taken[given..];
    if !with_them.is_empty() {
        tracing::info!(
            name: "outbox.mutation.superseded",
            notice = true,
            count = with_them.len(),
            mutation_ids = %crate::persist::a_dozen(with_them.iter().map(String::as_str)),
            "instant-client: later writes that the server accepted say all that these do; they are taken with them"
        );
    }
    taken
}

/// The writes an earlier process saw taken, or another client of the same
/// store did, and that still wait in the line for their rows: what they say, a
/// write before them says no more. Asked once a session, before any write is
/// offered over it.
pub(super) fn said_again_before(s: &mut ReactorState) {
    let taken: Vec<String> = s
        .pending_mutations
        .iter()
        // What a push note told is another's: this device's own is said all
        // the same.
        .filter(|write| write.tx_id.is_some() && !write.pushed)
        .map(|write| write.client_event_id.clone())
        .collect();
    let newest = s.pending_mutations.iter().filter(|write| !write.pushed).filter_map(|write| write.tx_id).max();
    let known = taken.len();
    let done = said_again(s, taken).split_off(known);
    if !done.is_empty() {
        followed::saved(s, &done, newest);
        accept(s, &done, newest);
    }
}

/// The write at `place` says these of its steps and no others.
///
/// To every query that has it over its rows it is another write from now on,
/// under a number of its own: the one it was comes off, and it goes on.
fn keep_only(s: &mut ReactorState, place: usize, steps: &[usize]) {
    let number = s.next_event_id;
    s.next_event_id += 1;
    let attrs = s.catalogs.all();
    let write = &mut s.pending_mutations[place];
    write.tx_steps = Arc::new(steps.iter().map(|step| write.tx_steps[*step].clone()).collect());
    write.tx_steps_json = steps.iter().map(|step| write.tx_steps_json[*step].clone()).collect();
    write.shown = still_at(&write.shown, steps);
    write.facts = Default::default();
    write.replaced.push(std::mem::replace(&mut write.event_id, number));
    if let (Some(durable), true) = (&s.writes.durable, s.writes.held.contains(&write.client_event_id)) {
        let slots = slots_of(&write.tx_steps_json, attrs);
        let (id, text) = (write.client_event_id.clone(), write.tx_steps_json.to_string());
        durable.submit("keep what a write still says", move |tx| {
            tx.replace_steps(&id, &text, &slots).map(|_| ())
        });
    }
}

/// Where the steps `places` names stand once only those of `kept` are left.
pub(in crate::reactor) fn still_at(places: &[usize], kept: &[usize]) -> Vec<usize> {
    let now = kept.iter().enumerate();
    now.filter(|(_, was)| places.contains(was)).map(|(now, _)| now).collect()
}

// ---------------------------------------------------------------------------
// A write is refused
// ---------------------------------------------------------------------------

/// A refusal nobody is told of yet: there may be nothing to refuse.
pub(super) struct Doubt {
    pub(super) write: String,
    error: ServerError,
    /// When it came.
    since: tokio::time::Instant,
    until: Until,
}

/// What settles a doubt.
enum Until {
    /// A write after it is answered, or taken back.
    ALaterWrite,
    /// The rows come, or do not within [`ROWS_COME_WITHIN`].
    TheRows(#[allow(dead_code)] Later),
}

impl Until {
    /// Say that a refused write waits for this.
    fn say(&self, id: &str, error: &ServerError) {
        let (error_message, server_trace_id) = (error.message.as_str(), error.trace_id.as_deref());
        match self {
            Until::ALaterWrite => tracing::info!(
                name: "outbox.mutation.refusal-parked",
                mutation_id = id,
                error_message,
                server_trace_id,
                "instant-client: the server refused a write it may have taken before; a later one, not answered yet, says it too"
            ),
            Until::TheRows(_) => tracing::info!(
                name: "outbox.mutation.refusal-awaiting-server-result",
                mutation_id = id,
                error_message,
                server_trace_id,
                "instant-client: the server refused a write it may have taken before; the rows that would show it are to come"
            ),
        }
    }
}

/// What a refusal of a write comes to.
enum Verdict {
    /// The server has what the write says.
    Taken,
    /// A write after it says it too, and waits.
    ALaterWriteWaits,
    /// A query that could show it is still to be answered.
    TheRowsMayShowIt,
    Refused,
}

fn judge(s: &ReactorState, place: usize) -> Verdict {
    let write = &s.pending_mutations[place];
    if !write.again {
        return Verdict::Refused;
    }
    let steps = &write.tx_steps_json;
    let unshown: Vec<usize> = (0..steps.as_array().map_or(0, Vec::len))
        .filter(|place| says_something(&steps[*place]) && !write.shown.contains(place))
        .collect();
    if unshown.is_empty() {
        return Verdict::Taken;
    }
    let attrs = s.catalogs.all();
    let slots: HashMap<usize, Slot> = slots_by_step(steps, attrs).into_iter().collect();

    // Only a write that names one of the same entities can say it too.
    let entities: HashSet<&str> = unshown.iter().filter_map(|place| steps[*place][1].as_str()).collect();
    let mut said = Said::default();
    for later in s.pending_mutations[place + 1..].iter().filter(|later| later.tx_id.is_none()) {
        let names_one = |step: &Value| step[1].as_str().is_some_and(|entity| entities.contains(entity));
        if later.tx_steps_json.as_array().is_some_and(|steps| steps.iter().any(names_one)) {
            said.add(&later.tx_steps_json, attrs);
        }
    }
    let undone = |place: &usize| slots.get(place).is_some_and(|slot| said.undoes(&steps[*place], slot));
    if unshown.iter().all(undone) {
        return Verdict::ALaterWriteWaits;
    }

    // Rows can show a value that was set, and nothing else a step does.
    let sets_a_value = |place: &usize| slots.get(place).is_some_and(|slot| slot.said.is_some());
    let touched = write.touches(attrs);
    let is_to_come = || s.queries.values().any(|sub| sub.is_unanswered() && touched.may_change(&sub.shape(attrs).reads));
    if unshown.iter().all(sets_a_value) && is_to_come() {
        return Verdict::TheRowsMayShowIt;
    }
    Verdict::Refused
}

/// The server refused this write, which it was offered alone.
pub(super) fn refused(cx: &SessionCtx<'_>, s: &mut ReactorState, id: &str, error: &ServerError) {
    settle(cx.state, cx.mutation_error_tx, s, id, error, tokio::time::Instant::now(), None);
    a_later_write_ended(cx.state, cx.mutation_error_tx, s);
}

/// Give the write what its refusal, which came at `since`, comes to as far as
/// is known now. `waited` for something already, when it was looked at before.
fn settle(
    state: &Arc<RwLock<ReactorState>>,
    errors: &Listener<MutationError>,
    s: &mut ReactorState,
    id: &str,
    error: &ServerError,
    since: tokio::time::Instant,
    waited: Option<&Until>,
) {
    let waits = |write: &PendingMutation| write.client_event_id == id && write.tx_id.is_none();
    let Some(place) = s.pending_mutations.iter().position(waits) else { return };
    let until = match judge(s, place) {
        Verdict::Refused => return refuse(errors, s, id, error),
        Verdict::Taken => {
            tracing::info!(
                name: "outbox.mutation.refusal-superseded",
                notice = true,
                mutation_id = id,
                error_message = error.message.as_str(),
                server_trace_id = error.trace_id.as_deref(),
                "instant-client: the server refused a write it was offered before, and holds what the write says: it is taken"
            );
            // As far as any of its rows have come.
            let newest = s.queries.values().filter_map(|sub| sub.processed_tx_id).max();
            let taken = said_again(s, vec![id.to_string()]);
            followed::saved(s, &taken, newest);
            return accept(s, &taken, newest);
        }
        Verdict::ALaterWriteWaits => Until::ALaterWrite,
        Verdict::TheRowsMayShowIt => {
            let (state, errors, id, error) = (Arc::downgrade(state), errors.clone(), id.to_string(), error.clone());
            Until::TheRows(Later(tokio::spawn(async move {
                tokio::time::sleep_until(since + ROWS_COME_WITHIN).await;
                let Some(state) = state.upgrade() else { return };
                let mut s = state.write().await;
                let doubts = &mut s.writes.line.doubts;
                if let Some(doubt) = doubts.iter().position(|doubt| doubt.write == id) {
                    doubts.remove(doubt);
                    refuse(&errors, &mut s, &id, &error);
                    a_later_write_ended(&state, &errors, &mut s);
                }
            })))
        }
    };
    // Said once, however often what comes leaves it waiting for the same.
    let waits_for = std::mem::discriminant(&until);
    if waited.is_none_or(|waited| std::mem::discriminant(waited) != waits_for) {
        until.say(id, error);
    }
    let doubt = Doubt { write: id.to_string(), error: error.clone(), since, until };
    s.writes.line.doubts.push(doubt);
}

/// Settle the doubts `about` picks, the latest write's first: what becomes of
/// it says something of the ones before it.
fn settle_again(
    state: &Arc<RwLock<ReactorState>>,
    errors: &Listener<MutationError>,
    s: &mut ReactorState,
    about: impl Fn(&Doubt) -> bool,
) {
    let doubts = &mut s.writes.line.doubts;
    if !doubts.iter().any(&about) {
        return;
    }
    let (mut now, later): (Vec<Doubt>, Vec<Doubt>) = std::mem::take(doubts).into_iter().partition(about);
    *doubts = later;
    let place = |doubt: &Doubt| s.pending_mutations.iter().position(|write| write.client_event_id == doubt.write);
    now.sort_by_key(|doubt| std::cmp::Reverse(place(doubt)));
    for doubt in now {
        settle(state, errors, s, &doubt.write, &doubt.error, doubt.since, Some(&doubt.until));
    }
}

/// A write was answered, or left the line: those before it that waited to know
/// what became of it are settled, or wait for something else.
pub(super) fn a_later_write_ended(
    state: &Arc<RwLock<ReactorState>>,
    errors: &Listener<MutationError>,
    s: &mut ReactorState,
) {
    settle_again(state, errors, s, |doubt| matches!(doubt.until, Until::ALaterWrite));
}

/// The server sent rows, or refused a query: what waited for them is settled,
/// or waits for another query's.
pub(in crate::reactor) fn the_rows_came(cx: &SessionCtx<'_>, s: &mut ReactorState) {
    settle_again(cx.state, cx.mutation_error_tx, s, |doubt| matches!(doubt.until, Until::TheRows(_)));
    a_later_write_ended(cx.state, cx.mutation_error_tx, s);
}

/// The server answered a query it was asked over this connection. Rows it has
/// sent before in the same words count too: the whole answer is held against
/// the writes that are offered again, not only what changed in it.
pub(in crate::reactor) fn query_answered(cx: &SessionCtx<'_>, s: &mut ReactorState, hash: &str) {
    if s.pending_mutations.iter().any(|write| write.again) {
        note_shown(s, hash, None, |write| write.again);
    }
    the_rows_came(cx, s);
}

#[cfg(test)]
#[path = "reactor_twice_tests.rs"]
mod tests;
