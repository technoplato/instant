//! A silent push note, taken in ([`crate::push`]).
//!
//! What a note says is so at the server: it is a write the server has that
//! no answer here holds yet. That is what a write of this device's own is
//! between its `transact-ok` and the next answer, so it goes the same way:
//!
//! ```text
//!   note ─▶ known? older than what is here? ─▶ nothing
//!             │ no
//!             ▼ one transaction on disk
//!           the device's rows · what it wrote · that it was taken in
//!             │
//!             ▼ in the line, behind what the server took, before what it was not given
//!           shown by the open queries that read what it changes
//!             │
//!             ▼ an answer as of its transaction, or a later one, to every open query
//!           out of the line, and off the disk
//! ```
//!
//! It is never sent, nobody waits for an answer to it, and it is not counted
//! among the writes that wait. What this device wrote and the server was not
//! given yet stays on top of it: that will be the later of the two there.
//!
//! # As of which transaction
//!
//! The one the note names. One that names none is as of the next that no
//! answer here holds: the answer after that is newer than the note.
//!
//! # Marks
//!
//! Of each row a note names, the device keeps as of when it was, so that an
//! older note about it is known as such, and whether an answer named the row
//! since ([`PushMark`]). [`named`] closes them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::compact::{CompactDiff, Eid};
use instant_core::value::Value as CoreValue;
use tokio::sync::{Mutex, RwLock};

use super::{beneath, core_value_to_json, device_rt, touch, writes, PendingMutation, Reactor, ReactorState};
use crate::error::{ClientError, Result};
use crate::persist::push::{taken_off, Pushed, Taken, Taking};
use crate::push::{PushDelta, PushMark, PushOp, PushOutcome, HARD_LIMIT_BYTES};

/// What the reactor keeps of notes.
#[derive(Default)]
pub(super) struct Notes {
    /// One note at a time: each is held against what the one before left.
    gate: Arc<Mutex<()>>,
    /// The rows whose marks wait for an answer, each with the transaction
    /// the answer has to have come to.
    open: HashMap<String, i64>,
    /// What is in the line from notes, by the names it has there.
    in_line: HashSet<String>,
}

impl Reactor {
    /// Take in a push note as it was delivered: the payload's JSON, whole.
    /// `received_at_ms` is when it was, in milliseconds since 1970; the
    /// store's clock says so otherwise.
    ///
    /// It needs a store and the server's attributes, as an earlier session
    /// left them: no connection. When this returns, what the note says is on
    /// disk and shown, or nothing is changed.
    pub async fn apply_push_delta(&self, payload: &[u8], received_at_ms: Option<i64>) -> PushOutcome {
        match PushDelta::from_payload(payload) {
            Ok(Some(delta)) => self.apply_push(delta, received_at_ms).await,
            Ok(None) => PushOutcome::NoData,
            Err(why) => PushOutcome::Failed { reason: why.to_string() },
        }
    }

    /// [`Reactor::apply_push_delta`], of a note that was read already.
    pub async fn apply_push(&self, delta: PushDelta, received_at_ms: Option<i64>) -> PushOutcome {
        if let Err(why) = delta.to_payload(HARD_LIMIT_BYTES) {
            return PushOutcome::Failed { reason: why.to_string() };
        }
        let state = self.state.clone();
        // To the end, also when whoever asked stops waiting: what the disk
        // took in has to be shown.
        let taken = tokio::spawn(async move { take_in(&state, delta, received_at_ms).await });
        match taken.await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(why)) => PushOutcome::Failed { reason: why.to_string() },
            Err(why) => PushOutcome::Failed { reason: why.to_string() },
        }
    }

    /// What the device keeps of each row a note named, by entity and id.
    pub async fn push_marks(&self) -> Result<Vec<PushMark>> {
        self.store().await?.read(|tx| tx.push_marks()).await
    }
}

async fn take_in(state: &RwLock<ReactorState>, delta: PushDelta, received_at_ms: Option<i64>) -> Result<PushOutcome> {
    let gate = state.read().await.writes.notes.gate.clone();
    let _one_at_a_time = gate.lock().await;
    let taken = {
        let mut s = state.write().await;
        let s = &mut *s;
        let Some(durable) = s.writes.durable.clone() else {
            return Err(ClientError::Persistence("a push delta is taken in by a client with a store".into()));
        };
        let attrs = s.catalogs.server().ok_or(ClientError::AttrsNotReady)?.clone();
        let taking = Taking {
            upto: upto(s, &delta),
            waiting: waiting_on(s, &delta),
            shown: shown_in(s, &taken_off(&delta, &attrs)),
            received_at_ms,
            attrs,
            delta,
        };
        // Read behind the change, for a query whose answer has no word of
        // the row.
        let ids: HashSet<Eid> = taking.delta.ops.iter().map(|op| Eid::of(op.id())).collect();
        if taking.delta.ops.iter().any(|op| matches!(op, PushOp::Delete { .. })) {
            // What links to it changes too, and what goes with it.
            beneath::any_changed(&mut s.beneath, &s.queries, |_| 0);
        } else {
            beneath::changed(&mut s.beneath, &s.queries, &ids, |_| 0);
        }
        let look = beneath::look_at(s, ids);
        // Under the lock, so that it takes its place among the answers.
        let note = device_rt::noting(s);
        durable.begin(move |tx| {
            let mut taken = tx.take_push(taking)?;
            if let Taken::New { changed, .. } = &mut taken {
                note.changed(std::mem::take(changed));
            }
            Ok((taken, look.read(tx)))
        })
    };
    let (taken, found) = taken.await?;
    let mut s = state.write().await;
    let s = &mut *s;
    let (pushed, outcome) = match taken {
        Taken::Duplicate => (Vec::new(), PushOutcome::Duplicate),
        Taken::Stale => (Vec::new(), PushOutcome::StaleWatermark),
        Taken::Unknown(entity) => {
            let reason = format!("the server has said of no entity {entity:?}");
            (Vec::new(), PushOutcome::Failed { reason })
        }
        Taken::New { entities, pushed, open, .. } => {
            s.writes.notes.open = open;
            (pushed, PushOutcome::NewData { entity_count: entities })
        }
    };
    show(s, pushed, found);
    Ok(outcome)
}

/// The transaction a note is as of.
fn upto(s: &ReactorState, delta: &PushDelta) -> i64 {
    let named = delta.ops.iter().filter_map(|op| op.tx_id()).chain(delta.tx_id.as_deref());
    let named = named.filter_map(|tx_id| tx_id.parse::<i64>().ok()).filter(|tx_id| *tx_id > 0).max();
    named.unwrap_or_else(|| {
        let answered = s.queries.values().filter_map(|sub| sub.processed_tx_id).max().unwrap_or(0);
        let taken = s.pending_mutations.iter().filter_map(|write| write.tx_id).max().unwrap_or(0);
        taken.max(answered + 1)
    })
}

/// Of each row the note names that a write still waits about: as of when the
/// newest of those is, by when it was made or by what it says of that.
fn waiting_on(s: &ReactorState, delta: &PushDelta) -> HashMap<String, i64> {
    let attrs = s.catalogs.all();
    let named: HashSet<&str> = delta.ops.iter().map(|op| op.id()).collect();
    let mut waiting: HashMap<String, i64> = HashMap::new();
    for write in s.pending_mutations.iter().filter(|write| write.tx_id.is_none() && write.confirmed_at.is_none()) {
        let steps = write.steps_by(attrs);
        let ids: HashSet<&str> = steps.iter().filter_map(|step| step.get(1)?.as_str()).filter(|id| named.contains(id)).collect();
        if ids.is_empty() {
            continue;
        }
        let said = steps.iter().filter_map(|step| {
            let attr = attrs.get_attr(step.get(2)?.as_str()?)?;
            match step.get(3).filter(|_| attr.fwd_label() == "updatedAtMs")? {
                CoreValue::Int(at) => Some(*at),
                CoreValue::Float(at) if at.0.is_finite() => Some(at.0.round() as i64),
                _ => None,
            }
        });
        let at = said.fold(write.created_at_ms, i64::max);
        for id in ids {
            let held = waiting.entry(id.to_owned()).or_insert(at);
            *held = at.max(*held);
        }
    }
    waiting
}

/// What the open queries' answers hold in these fields of these rows.
fn shown_in(s: &ReactorState, fields: &[(String, String)]) -> Vec<(String, String, serde_json::Value)> {
    let mut shown = Vec::new();
    for (id, attr) in fields {
        for store in s.queries.values().filter_map(|sub| sub.server_store.as_ref()) {
            let Some((base, datoms)) = store.confirmed(&Eid::of(id)) else { continue };
            for datom in datoms.iter().filter(|datom| **base.attr_id(datom.a) == **attr) {
                shown.push((id.clone(), attr.clone(), core_value_to_json(&datom.v.to_value())));
            }
        }
    }
    shown
}

/// Where what is as of this transaction goes in the line: behind what the
/// server took before it, and before what it was not given.
fn place_in(line: &[PendingMutation], upto: i64) -> usize {
    line.iter().position(|write| write.tx_id.is_none_or(|tx_id| tx_id > upto)).unwrap_or(line.len())
}

/// Put what notes wrote in the line.
pub(super) fn enter(s: &mut ReactorState, pushed: Vec<Pushed>) -> Vec<u64> {
    let mut entered = Vec::new();
    for Pushed { event_id: name, upto, made_at_ms, json, steps } in pushed {
        let event_id = s.next_event_id;
        s.next_event_id += 1;
        s.writes.notes.in_line.insert(name.clone());
        let place = place_in(&s.pending_mutations, upto);
        let write = PendingMutation {
            event_id,
            client_event_id: name,
            tx_steps: steps,
            tx_steps_json: json,
            tx_id: Some(upto),
            taken_as: Some(upto),
            confirmed_at: Some(s.clock.now()),
            created_at_ms: made_at_ms,
            given: writes::Given::Yes,
            pushed: true,
            ..Default::default()
        };
        s.pending_mutations.insert(place, write);
        entered.push(event_id);
    }
    entered
}

/// The store has it: put it in the line, and show it. So is what was found
/// of the rows, also when the note said nothing new.
fn show(s: &mut ReactorState, pushed: Vec<Pushed>, found: beneath::Found) {
    let entered = enter(s, pushed);
    let mut touched = touch::Touched::default();
    let mut taken: Vec<i64> = Vec::new();
    for write in s.pending_mutations.iter().filter(|write| entered.contains(&write.event_id)) {
        touched.extend(&write.touches(s.catalogs.all()));
        device_rt::wrote(s, write);
        taken.extend(write.tx_id);
    }
    if let Some(upto) = taken.pop() {
        device_rt::pushed(s, upto);
    }
    let anew = beneath::came(s, found);
    // An answer that holds it may have come first.
    if let Some(gone) = Reactor::cleanup_confirmed_mutations(s) {
        touched.extend(&gone);
    }
    Reactor::recompute_queries_touched(s, &touched, &anew);
}

/// The server answered the query kept under `hash`, up to `upto`: the marks of
/// the rows it has come to are closed. Those it names, `says`, and, with
/// `all_of_it`, those the query's answer holds as it did before.
pub(super) fn named(s: &mut ReactorState, hash: &str, says: &CompactDiff, upto: i64, all_of_it: bool) {
    if s.writes.notes.open.is_empty() {
        return;
    }
    let base = s.queries.get(hash).and_then(|sub| sub.server_store.as_ref()).filter(|_| all_of_it);
    let said: HashSet<&Eid> = says.upserted.iter().map(|(id, _)| id).collect();
    let mut closed: Vec<String> = Vec::new();
    s.writes.notes.open.retain(|id, at| {
        let eid = Eid::of(id);
        let holds = || said.contains(&eid) || base.is_some_and(|base| base.confirmed(&eid).is_some());
        let is_closed = *at <= upto && holds();
        if is_closed {
            closed.push(id.clone());
        }
        !is_closed
    });
    if let (Some(durable), false) = (&s.writes.durable, closed.is_empty()) {
        durable.submit("close push marks", move |tx| tx.close_marks(&closed));
    }
}

impl Notes {
    /// What the store holds of them, at the open.
    pub(super) fn opens_with(&mut self, open: HashMap<String, i64>) {
        self.open = open;
    }

    /// Of these, what left the line.
    pub(super) fn left<'a>(&mut self, line: impl Iterator<Item = &'a PendingMutation>) -> Vec<String> {
        let here: HashSet<&str> = line.filter(|write| write.pushed).map(|write| write.client_event_id.as_str()).collect();
        if here.len() == self.in_line.len() {
            return Vec::new();
        }
        let gone: Vec<String> = self.in_line.iter().filter(|name| !here.contains(name.as_str())).cloned().collect();
        self.in_line.retain(|name| here.contains(name.as_str()));
        gone
    }
}
