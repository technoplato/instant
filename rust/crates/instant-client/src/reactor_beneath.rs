//! What the device holds, beneath a write about a row that a question's
//! answer has no word of.
//!
//! An open question is shown from a store of its own: the server's answer to
//! it, with this client's waiting writes on top
//! ([`Reactor::recompute_queries`]). A write says what it changes and no
//! more. Of a row the answer does not hold, that is too little to show the
//! row by, and too little to judge it by:
//!
//! ```text
//!   the question                   my notes
//!   the server's answer            1        3
//!   a write that waits                 2.owner = me
//!   the device's rows              1   2    3      2: somebody's, "two"
//!
//!   the write alone                1        3      nothing but the owner is known of 2
//!   over what the device holds     1   2    3      as the server's next answer will be
//! ```
//!
//! So what the device holds of such a row is laid beneath the write
//! ([`CompactStore::lay_beneath`]), in this question's store and for as long
//! as the write is on it. The question's own engine then filters, sorts and
//! cuts as it does with every row.
//!
//! # Of which rows
//!
//! Of those a waiting write says something about that the question looks at
//! ([`Plain`]). The server left every other row out though it knew all the
//! write is silent about: a note that is not mine is not shown for its new
//! title.
//!
//! # As of when
//!
//! The device's rows are on disk, and a question is worked out under the
//! state lock, where nobody waits for a disk. So what is known of a row is
//! kept here ([`Beneath`]), and read
//!
//! ```text
//!   with the write, by the job that puts it on disk     the list shows the row at once
//!   by a look, when it is not known, or was changed     a list opened while the write waits,
//!                                                       a launch, news of another device's
//! ```
//!
//! Until a look comes back the row is shown as it was last known, and
//! nothing waits for it.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use instant_core::attrs::AttrsStore;
use instant_core::compact::{CompactDiff, CompactStore, Eid};
use instant_core::value::Value as CoreValue;
use serde_json::Value;
use tokio::sync::RwLock;

use super::{Pending, PendingMutation, QuerySub, Reactor, ReactorState};
use crate::persist::deciding::{is_cut_by, CUTS};
use crate::persist::device::{name_of, Fact, Facts};
use crate::persist::Tx;

/// How many rows a look reads by one job of the store's: what a host sends
/// meanwhile runs between two of them.
const A_JOB: usize = 256;

// ---------------------------------------------------------------------------
// Which rows a write may bring in
// ---------------------------------------------------------------------------

/// A question about the rows of one namespace that asks each only for what
/// it says itself, one value a field. It follows no link, to show or to
/// filter by: what is known of a row is all it takes to judge the row.
pub(super) struct Plain {
    ns: String,
    /// The attributes that decide whether a row is in the answer.
    looks_at: Vec<String>,
    /// The ids the question names: a row has to be in each of these.
    only: Vec<HashSet<Eid>>,
}

impl Plain {
    /// `None` for every other question, and by attributes that do not have
    /// all it looks at.
    pub(super) fn of(query: &Value, attrs: &AttrsStore) -> Option<Plain> {
        let mut forms = query.as_object()?.iter().filter(|(ns, _)| *ns != "$$ruleParams");
        let (Some((ns, form)), None) = (forms.next(), forms.next()) else { return None };
        let form = form.as_object()?;
        let mut plain = Plain { ns: ns.clone(), looks_at: Vec::new(), only: Vec::new() };
        // Who says it of a row makes the row, if there was none.
        plain.look_at("id", attrs)?;
        let Some(all) = form.get("$") else { return form.is_empty().then_some(plain) };
        let options = all.as_object()?;
        let is_understood = |option: &str| matches!(option, "where" | "order" | "fields") || CUTS.contains(&option);
        if form.len() > 1 || !options.keys().all(|option| is_understood(option)) {
            return None;
        }
        if let Some(clauses) = options.get("where") {
            plain.clauses(clauses, true, attrs)?;
        }
        if is_cut_by(all) {
            let order = options.get("order").and_then(Value::as_object);
            // When a row was made is said with its id.
            for label in order.into_iter().flat_map(|order| order.keys()).filter(|label| *label != "serverCreatedAt") {
                plain.look_at(label, attrs)?;
            }
        }
        Some(plain)
    }

    fn look_at(&mut self, label: &str, attrs: &AttrsStore) -> Option<()> {
        let attr = attrs.fwd_ident(&self.ns, label).filter(|attr| attr.has_ea())?;
        if !self.looks_at.contains(&attr.id) {
            self.looks_at.push(attr.id.clone());
        }
        Some(())
    }

    /// `every` row of the answer passes these: not so of one side of an `or`.
    fn clauses(&mut self, clauses: &Value, every: bool, attrs: &AttrsStore) -> Option<()> {
        for (label, clause) in clauses.as_object()? {
            if let "and" | "or" = label.as_str() {
                for side in clause.as_array()? {
                    self.clauses(side, every && label == "and", attrs)?;
                }
                continue;
            }
            self.look_at(label, attrs)?;
            if every && label == "id" {
                self.only.extend(ids_named(clause));
            }
        }
        Some(())
    }

    /// The row that `step` may bring into the answer or keep out of it: one
    /// of which it says something the question looks at, or that it deletes.
    fn row_of(&self, step: &[CoreValue]) -> Option<Eid> {
        let is_looked_at = match step.first()?.as_str()? {
            "add-triple" | "deep-merge-triple" | "retract-triple" => {
                let attr = step.get(2)?.as_str()?;
                self.looks_at.iter().any(|looked_at| looked_at == attr)
            }
            _ => self.is_deleted_by(step),
        };
        let id = Eid::of(step.get(1).filter(|_| is_looked_at)?.as_str()?);
        self.only.iter().all(|ids| ids.contains(&id)).then_some(id)
    }

    fn is_deleted_by(&self, step: &[CoreValue]) -> bool {
        step.first().and_then(CoreValue::as_str) == Some("delete-entity")
            && step.get(2).and_then(CoreValue::as_str).is_none_or(|ns| ns == self.ns)
    }

    /// The rows that `writes` may bring into the answer, or keep out of it,
    /// and that `store` has nothing of: not from the server, and not laid
    /// there before.
    fn brought_in(&self, store: &CompactStore, writes: &[&PendingMutation], attrs: &AttrsStore) -> HashSet<Eid> {
        let mut comes = HashSet::new();
        for write in writes {
            for id in write.steps_by(attrs).iter().filter_map(|step| self.row_of(step)) {
                if !comes.contains(&id) && !store.is_laid_beneath(&id) && store.confirmed(&id).is_none() {
                    comes.insert(id);
                }
            }
        }
        comes
    }
}

/// The ids that a filter by the id lets through, when it says which.
fn ids_named(clause: &Value) -> Option<HashSet<Eid>> {
    if let Some(id) = clause.as_str() {
        return Some(HashSet::from([Eid::of(id)]));
    }
    let ids = clause.get("$in").or_else(|| clause.get("in"))?.as_array()?;
    ids.iter().map(|id| id.as_str().map(Eid::of)).collect()
}

fn named_by(step: &[CoreValue]) -> Option<&str> {
    step.get(1).and_then(CoreValue::as_str)
}

// ---------------------------------------------------------------------------
// What is known of them
// ---------------------------------------------------------------------------

/// What the device holds of the rows that waiting writes may bring into a
/// question, one copy for them all.
#[derive(Default)]
pub(super) struct Beneath {
    rows: HashMap<Eid, Row>,
    /// To be looked for.
    wanted: HashSet<Eid>,
    /// One look at a time: the next takes along what is wanted meanwhile.
    is_looking: bool,
    /// Moves with each look, and with each job that may change a row.
    turn: u64,
    /// How many rows the last sweep left.
    left: usize,
    /// Where a look brings what it found.
    state: Weak<RwLock<ReactorState>>,
}

#[derive(Default)]
struct Row {
    /// Its fields of one value. None at all when the device holds nothing of
    /// it, and `None` until that is known.
    facts: Option<Facts>,
    /// The turn it was read at.
    read: u64,
    /// The turn of the last job that may have changed it.
    changed: u64,
}

impl Row {
    fn is_known(&self) -> bool {
        self.facts.is_some() && self.read > self.changed
    }
}

/// Rows to be read from the device's copy.
pub(super) struct Look {
    ids: Vec<Eid>,
    attrs: AttrsStore,
    turn: u64,
}

/// What a look found.
pub(super) struct Found {
    rows: Vec<(Eid, Facts)>,
    turn: u64,
}

impl Look {
    /// Read the rows with the write that needs them. A row that cannot be
    /// read is looked for again, and the write is made all the same.
    pub(super) fn read(self, tx: &mut Tx<'_>) -> Found {
        Found { rows: read(tx, &self.ids, &self.attrs).unwrap_or_default(), turn: self.turn }
    }
}

/// What the device holds of each of `ids`, in fields of one value: a plain
/// question asks for no others.
fn read(tx: &mut Tx<'_>, ids: &[Eid], attrs: &AttrsStore) -> crate::persist::Result<Vec<(Eid, Facts)>> {
    let holds_one = |name: &str| {
        let named = name.split_once('/').and_then(|(ns, label)| attrs.fwd_ident(ns, label));
        named.is_none_or(|attr| attr.has_ea())
    };
    let mut rows = Vec::with_capacity(ids.len());
    for id in ids {
        let mut facts = tx.device_entity(id)?.map_or_else(Vec::new, |entity| entity.facts);
        // Sorted by attribute: a row with thousands of links asks once.
        let mut last: Option<(Arc<str>, bool)> = None;
        facts.retain(|fact| match &last {
            Some((name, is_kept)) if *name == fact.attr => *is_kept,
            _ => last.insert((fact.attr.clone(), holds_one(&fact.attr))).1,
        });
        rows.push((id.clone(), Arc::new(facts)));
    }
    Ok(rows)
}

impl Beneath {
    pub(super) fn brings_to(&mut self, state: Weak<RwLock<ReactorState>>) {
        self.state = state;
    }

    /// Put the writes of `pending` that `store` lacks on it, the oldest
    /// first. It holds the ones before them, in their order.
    ///
    /// `asked` is the question the store is of, when what the device holds is
    /// to go beneath its writes. `last_word` is of rows that the server's new
    /// answer lets go of ([`let_go`]).
    pub(super) fn put_on(
        &mut self,
        store: &mut CompactStore,
        pending: &[&PendingMutation],
        attrs: &mut AttrsStore,
        asked: Option<&Plain>,
        last_word: &HashMap<Eid, Facts>,
    ) {
        let mut on = store.pending_writes().count();
        let brought_in = |store: &CompactStore, on: usize, attrs: &AttrsStore| {
            asked.map(|plain| plain.brought_in(store, &pending[on..], attrs)).unwrap_or_default()
        };
        let mut comes = brought_in(store, on, attrs);
        // One of them has a write on it already, which lies over nothing.
        if comes.iter().any(|id| store.pending_on(id) > 0) {
            store.drop_pending();
            on = 0;
            comes = brought_in(store, on, attrs);
        }
        for write in &pending[on..] {
            store.begin_write(write.event_id);
            let steps = write.steps_by(attrs);
            if let Some(plain) = asked.filter(|_| !comes.is_empty()) {
                self.lay(store, &steps, attrs, plain, last_word, &mut comes);
            }
            store.transact_in_place(attrs, &steps);
        }
    }

    /// Lay what is known of the rows in `comes` beneath the write just begun
    /// on `store`, of each one that it is the first to name. Nothing is laid
    /// of one it deletes: that is what a later write finds.
    fn lay(
        &mut self,
        store: &mut CompactStore,
        steps: &[Vec<CoreValue>],
        attrs: &AttrsStore,
        plain: &Plain,
        last_word: &HashMap<Eid, Facts>,
        comes: &mut HashSet<Eid>,
    ) {
        let mut last = None;
        for step in steps {
            let named = named_by(step);
            if named.is_none() || named == last {
                continue;
            }
            last = named;
            let Some(id) = named.map(Eid::of).filter(|id| comes.remove(id)) else { continue };
            let facts = if plain.is_deleted_by(step) { None } else { self.last_known(&id, last_word) };
            let says = facts.iter().flat_map(|facts| facts.iter()).filter_map(|fact| {
                let label = fact.attr.strip_prefix(plain.ns.as_str())?.strip_prefix('/')?;
                Some((attrs.fwd_ident(&plain.ns, label)?, fact.value.clone(), fact.time))
            });
            store.lay_beneath(&id, says);
        }
    }

    /// What is known of a row, as it is now or as it was. In that case it is
    /// looked for.
    fn last_known(&mut self, id: &Eid, last_word: &HashMap<Eid, Facts>) -> Option<Facts> {
        let row = self.rows.entry(id.clone()).or_default();
        if !row.is_known() {
            self.wanted.insert(id.clone());
            if let Some(facts) = last_word.get(id) {
                return Some(facts.clone());
            }
        }
        row.facts.clone()
    }

    fn look_for(&mut self, ids: impl IntoIterator<Item = Eid>, attrs: &AttrsStore) -> Look {
        self.turn += 1;
        let ids: Vec<Eid> = ids.into_iter().collect();
        for id in &ids {
            // What changes it from here on is noted.
            self.rows.entry(id.clone()).or_default();
        }
        Look { ids, attrs: attrs.clone(), turn: self.turn }
    }

    /// Let go of the rows that no write in the line names any more. Costs
    /// what the line does, so it is done when their number has doubled.
    fn sweep(&mut self, line: &Pending) {
        if self.rows.len() < 2 * self.left + 64 {
            return;
        }
        let mut last = None;
        let mut named: HashSet<Eid> = HashSet::new();
        for id in line.iter().flat_map(|write| write.tx_steps.iter()).filter_map(|step| named_by(step)) {
            if last.replace(id) != Some(id) {
                named.insert(Eid::of(id));
            }
        }
        self.rows.retain(|id, _| named.contains(id));
        self.left = self.rows.len();
    }
}

impl QuerySub {
    /// Whether what the device holds of `id` may have to go beneath a write
    /// that is still to come: the server's answer has no word of the row,
    /// and no write brought it here before. A store that is out cannot say.
    fn may_lack(&self, id: &Eid) -> bool {
        let lacks = |store: &CompactStore| !store.is_laid_beneath(id) && store.confirmed(id).is_none();
        self.lent.is_some() || self.server_store.as_ref().is_some_and(lacks)
    }

    /// Whether what the device holds of `id` lies beneath more than `own`
    /// writes here.
    fn lies_beneath(&self, id: &Eid, own: usize) -> bool {
        let lies = |store: &CompactStore| store.is_laid_beneath(id) && store.pending_on(id) > own;
        self.server_store.as_ref().is_some_and(lies)
    }
}

// ---------------------------------------------------------------------------
// Looking
// ---------------------------------------------------------------------------

/// What to read with a write that is being made: the rows it may bring into
/// an open question that lacks them, unless they are known.
pub(super) fn look_with(s: &mut ReactorState, write: &PendingMutation) -> Option<Look> {
    s.writes.durable.as_ref()?;
    let attrs = s.catalogs.all();
    let (steps, touched) = (write.steps_by(attrs), write.touches(attrs));
    let mut ids: HashSet<Eid> = HashSet::new();
    for sub in s.queries.values() {
        let shape = sub.shape(attrs);
        let Some(plain) = shape.plain.as_ref().filter(|_| touched.may_change(&shape.reads)) else { continue };
        for step in steps.iter().filter(|step| !plain.is_deleted_by(step)) {
            let Some(id) = plain.row_of(step).filter(|id| !ids.contains(id)) else { continue };
            let is_known = s.beneath.rows.get(&id).is_some_and(Row::is_known);
            if !is_known && sub.may_lack(&id) {
                ids.insert(id);
            }
        }
    }
    if ids.is_empty() {
        return None;
    }
    s.beneath.sweep(&s.pending_mutations);
    Some(s.beneath.look_for(ids, attrs))
}

/// What the device holds of these rows, to be read behind a job that changes
/// them.
pub(super) fn look_at(s: &mut ReactorState, ids: HashSet<Eid>) -> Look {
    s.beneath.sweep(&s.pending_mutations);
    s.beneath.look_for(ids, s.catalogs.all())
}

/// Look for what is wanted, if anything is, and show it where it lies
/// beneath a write. Called once every job was sent that it is to be read
/// after.
pub(super) fn look(s: &mut ReactorState) {
    if s.beneath.wanted.is_empty() || s.beneath.is_looking || s.beneath.state.strong_count() == 0 {
        return;
    }
    let Some(durable) = s.writes.durable.clone() else { return };
    // A write that its maker lets go of may come off outside any runtime.
    let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
    let wanted = std::mem::take(&mut s.beneath.wanted);
    let Look { ids, attrs, turn } = s.beneath.look_for(wanted, s.catalogs.all());
    s.beneath.is_looking = true;
    let state = s.beneath.state.clone();
    runtime.spawn(async move {
        let mut rows = Vec::with_capacity(ids.len());
        for some in ids.chunks(A_JOB) {
            let (some, attrs) = (some.to_vec(), attrs.clone());
            match durable.read(move |tx| read(tx, &some, &attrs)).await {
                Ok(read) => rows.extend(read),
                Err(why) => {
                    tracing::warn!("instant-client: rows beneath a waiting write could not be read: {why}");
                    break;
                }
            }
        }
        let Some(state) = state.upgrade() else { return };
        let mut s = state.write().await;
        s.beneath.is_looking = false;
        let hashes = came(&mut s, Found { rows, turn });
        Reactor::recompute_queries(&mut s, &hashes);
    });
}

/// Take what was found. Returns the questions that showed something else
/// instead: they are to be worked out again.
pub(super) fn came(s: &mut ReactorState, found: Found) -> Vec<String> {
    let ReactorState { beneath, queries, .. } = s;
    let now = beneath.turn;
    let mut news: HashSet<Eid> = HashSet::new();
    let mut read: HashSet<Eid> = HashSet::new();
    for (id, facts) in found.rows {
        // One that was let go of meanwhile may have changed unnoticed.
        let row = beneath.rows.entry(id.clone()).or_insert_with(|| Row { changed: now, ..Row::default() });
        if row.read > found.turn {
            continue;
        }
        row.read = found.turn;
        let nothing_new = row.facts.as_ref().map_or(facts.is_empty(), |held| *held == facts);
        row.facts = Some(facts);
        if !nothing_new {
            news.insert(id.clone());
        }
        read.insert(id);
    }
    let mut again = Vec::new();
    for (hash, sub) in queries.iter_mut() {
        let words = sub.last_word.len();
        sub.last_word.retain(|id, _| !read.contains(id));
        // One that is out is not asked: it is worked out when it is back.
        let lies_there = |id: &Eid| sub.lent.is_some() || sub.lies_beneath(id, 0);
        if words != sub.last_word.len() || news.iter().any(lies_there) {
            sub.laid_by = None;
            again.push(hash.clone());
        }
    }
    again
}

// ---------------------------------------------------------------------------
// What changes meanwhile
// ---------------------------------------------------------------------------

/// A job was made that may change `ids` of the device's rows. One that lies
/// beneath a waiting write is wanted anew ([`look`], once the job was sent).
///
/// `own` says how many of the writes on it the job itself takes in: over
/// what these say of the row it changes nothing.
pub(super) fn changed<'a>(
    beneath: &mut Beneath,
    queries: &HashMap<String, QuerySub>,
    ids: impl IntoIterator<Item = &'a Eid>,
    own: impl Fn(&Eid) -> usize,
) {
    if beneath.rows.is_empty() {
        return;
    }
    beneath.turn += 1;
    for id in ids {
        let Some(row) = beneath.rows.get_mut(id) else { continue };
        row.changed = beneath.turn;
        if queries.values().any(|sub| sub.lent.is_some() || sub.lies_beneath(id, own(id))) {
            beneath.wanted.insert(id.clone());
        }
    }
}

/// [`changed`], of any row there is.
pub(super) fn any_changed(
    beneath: &mut Beneath,
    queries: &HashMap<String, QuerySub>,
    own: impl Fn(&Eid) -> usize,
) {
    let ids: Vec<Eid> = beneath.rows.keys().cloned().collect();
    changed(beneath, queries, &ids, own);
}

/// The server has a new answer to `hash`, and `diff` is what it changed.
///
/// Of the rows it lets go of, those a waiting write brings back at once are
/// shown as it last said they are, until a look finds what they are now:
/// they would be gone from the list for that moment.
pub(super) fn let_go(s: &mut ReactorState, hash: &str, diff: Option<&CompactDiff>) {
    let ReactorState { queries, catalogs, pending_mutations, .. } = s;
    let Some(sub) = queries.get_mut(hash) else { return };
    sub.last_word.clear();
    let Some(diff) = diff.filter(|diff| !diff.removed.is_empty() && !pending_mutations.is_empty()) else { return };
    let attrs = catalogs.all();
    let shape = sub.shape(attrs);
    let Some(plain) = &shape.plain else { return };
    let left: HashSet<&Eid> = diff.removed.iter().collect();
    let steps: Vec<_> = pending_mutations.iter().map(|write| write.steps_by(attrs)).collect();
    let rows = steps.iter().flat_map(|steps| steps.iter()).filter_map(|step| plain.row_of(step));
    let comes: HashSet<Eid> = rows.filter(|id| left.contains(id)).collect();
    for (id, datoms) in diff.left().filter(|(id, _)| comes.contains(*id)) {
        let facts = datoms.iter().filter_map(|datom| {
            let attr = attrs.get_attr(diff.attr_id(datom))?;
            Some(Fact { attr: name_of(attr).into(), value: datom.v.clone(), time: datom.time().unwrap_or(0) })
        });
        sub.last_word.insert(id.clone(), Arc::new(facts.collect()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::attrs::InstantDBAttr;
    use serde_json::json;

    fn catalog() -> AttrsStore {
        let attr = |space: &str, label: &str, value_type: &str, cardinality: &str| {
            json!({
                "id": format!("{space}/{label}"), "value-type": value_type, "cardinality": cardinality,
                "forward-identity": [format!("f-{space}-{label}"), space, label],
            })
        };
        let mut board = attr("notes", "board", "ref", "one");
        board["reverse-identity"] = json!(["r-notes-board", "boards", "notes"]);
        let mut attrs = vec![board, attr("notes", "tags", "blob", "many"), attr("boards", "id", "blob", "one")];
        attrs.extend(["id", "owner", "at", "text"].map(|label| attr("notes", label, "blob", "one")));
        let attrs: Vec<InstantDBAttr> = serde_json::from_value(json!(attrs)).expect("attributes");
        AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None)
    }

    fn plain(question: Value) -> Option<Plain> {
        Plain::of(&question, &catalog())
    }

    #[test]
    fn a_question_looks_at_its_filter_and_at_its_order_when_it_is_cut() {
        let looks_at = |options: Value| {
            let mut looks_at = plain(json!({"notes": {"$": options}})).expect("a plain question").looks_at;
            looks_at.sort();
            looks_at
        };
        assert_eq!(plain(json!({"notes": {}, "$$ruleParams": {"as": "me"}})).expect("a plain question").looks_at, ["notes/id"]);
        assert_eq!(looks_at(json!({"fields": ["text"], "order": {"at": "desc"}})), ["notes/id"]);
        assert_eq!(looks_at(json!({"order": {"at": "desc"}, "limit": 2})), ["notes/at", "notes/id"]);
        assert_eq!(looks_at(json!({"order": {"serverCreatedAt": "desc"}, "limit": 2, "offset": null})), ["notes/id"]);
        assert_eq!(looks_at(json!({"where": {"owner": "me", "board": "b"}})), ["notes/board", "notes/id", "notes/owner"]);
        let either = json!({"where": {"and": [{"owner": "me"}, {"or": [{"at": {"$gt": 1}}, {"text": {"$isNull": true}}]}]}});
        assert_eq!(looks_at(either), ["notes/at", "notes/id", "notes/owner", "notes/text"]);
    }

    /// What is known of the row alone would not tell whether it is one of
    /// the answer's, or would show it without what goes with it.
    #[test]
    fn a_question_that_asks_for_more_than_the_row_itself_is_not_plain() {
        for question in [
            json!({"notes": {"board": {}}}),
            json!({"notes": {"$": {}, "board": {}}}),
            json!({"notes": {}, "boards": {}}),
            json!({"notes": {"$": {"where": {"board.id": "b"}}}}),
            json!({"notes": {"$": {"where": {"or": [{"owner": "me"}, {"board.id": "b"}]}}}}),
            json!({"boards": {"$": {"where": {"notes": "n"}}}}),
            json!({"notes": {"$": {"where": {"tags": "red"}}}}),
            json!({"notes": {"$": {"where": {"unheard of": 1}}}}),
            json!({"notes": {"$": {"aggregate": "count"}}}),
            json!({"unheard of": {}}),
            json!("nothing at all"),
        ] {
            assert!(plain(question.clone()).is_none(), "{question}");
        }
    }

    #[test]
    fn a_step_is_about_a_row_that_the_question_can_have() {
        const ONE: &str = "one";
        const TWO: &str = "two";
        let row = |options: Value, step: Value| {
            let step: Vec<CoreValue> = step.as_array().expect("a step").iter().map(CoreValue::from_json).collect();
            plain(json!({"notes": {"$": options}})).expect("a plain question").row_of(&step)
        };
        let (one, mine) = (Some(Eid::of(ONE)), json!({"where": {"owner": "me"}}));
        assert_eq!(row(mine.clone(), json!(["add-triple", ONE, "notes/owner", "you"])), one);
        assert_eq!(row(mine.clone(), json!(["retract-triple", ONE, "notes/owner", "me"])), one);
        assert_eq!(row(mine.clone(), json!(["add-triple", ONE, "notes/text", "a"])), None, "not looked at");
        assert_eq!(row(mine.clone(), json!(["add-triple", ["notes/text", "a"], "notes/owner", "me"])), None, "a lookup");
        assert_eq!(row(mine.clone(), json!(["delete-entity", ONE])), one);
        assert_eq!(row(mine.clone(), json!(["delete-entity", ONE, "notes"])), one);
        assert_eq!(row(mine, json!(["delete-entity", ONE, "boards"])), None, "another namespace's");

        let states = |id: &str| json!(["add-triple", id, "notes/id", id]);
        for named in [json!(ONE), json!({"$in": [ONE]}), json!({"in": [ONE]})] {
            let only = json!({"where": {"and": [{"id": named}, {"owner": "me"}]}});
            assert_eq!(row(only.clone(), states(ONE)), one, "{only}");
            assert_eq!(row(only.clone(), states(TWO)), None, "{only}");
        }
        for open in [json!({"or": [{"id": ONE}, {"owner": "me"}]}), json!({"id": {"$not": ONE}})] {
            assert_eq!(row(json!({"where": open.clone()}), states(TWO)), Some(Eid::of(TWO)), "{open}");
        }
    }
}
