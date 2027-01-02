//! What the store keeps of push notes ([`crate::push`]).
//!
//! ```text
//!   push_deltas    the names of the last 512 notes taken in
//!   push_origins   of each sender, the highest number of its notes
//!   push_marks     of each row a note named: as of when, and whether an
//!                  answer of the server has named it since
//!   push_notes     what the notes wrote, until every open query's answer
//!                  has come as far
//! ```
//!
//! A note is taken in by one transaction: what it changes of the device's
//! rows ([`super::device`]), and that it was. So one that is delivered twice
//! is known, also by a process that was ended between the two.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::Eid;
use rusqlite::params;
use serde_json::{json, Value};

use super::laid::{Wait, Waiting};
use super::{Result, Tx};
use crate::push::{PushDelta, PushMark, PushOp};

/// How many names of notes are kept: the oldest goes first.
const NAMES: i64 = 512;
/// How many rows' marks are kept.
const MARKS: i64 = 2_048;
/// The longest a note can be on its way: 30 days. A mark that an answer
/// closed is of no use after that.
const ON_ITS_WAY_MS: i64 = 30 * 86_400_000;

/// A note to take in, and what the client knows that bears on it.
pub(crate) struct Taking {
    pub delta: PushDelta,
    /// When it was delivered. The store's clock says so otherwise.
    pub received_at_ms: Option<i64>,
    /// The attributes, as the server names them.
    pub attrs: AttrsStore,
    /// The transaction it is taken in as.
    pub upto: i64,
    /// Of each entity an unanswered write of this device names: as of when
    /// the newest of them is.
    pub waiting: HashMap<String, i64>,
    /// What open queries hold in fields the note takes off a row: each can
    /// be older than what the device's rows hold.
    pub shown: Vec<(String, String, Value)>,
}

/// What a note wrote, as of one moment: a write that the server has.
pub(crate) struct Pushed {
    pub event_id: String,
    pub upto: i64,
    pub made_at_ms: i64,
    pub json: Value,
    pub steps: Arc<Vec<Vec<instant_core::value::Value>>>,
}

impl Pushed {
    fn of(event_id: String, upto: i64, made_at_ms: i64, json: Value) -> Pushed {
        let steps = Arc::new(crate::reactor::core_steps(&json));
        Pushed { event_id, upto, made_at_ms, json, steps }
    }
}

/// What came of taking a note in.
pub(crate) enum Taken {
    Duplicate,
    Stale,
    /// The server has said of no such entity.
    Unknown(String),
    New {
        entities: usize,
        pushed: Vec<Pushed>,
        /// Rows of the device's that changed.
        changed: Vec<Eid>,
        /// Every row whose mark waits for an answer.
        open: HashMap<String, i64>,
    },
}

/// The transaction a mark is of, for one that an answer has to have come to.
/// Any answer will do for one that says none.
fn closes_at(tx_id: Option<&str>) -> i64 {
    tx_id.and_then(|tx_id| tx_id.parse().ok()).unwrap_or(i64::MIN)
}

/// A whole number of a field that holds a time.
fn time_in(value: &instant_core::value::Value) -> Option<i64> {
    use instant_core::value::Value::{Float, Int};
    match value {
        Int(at) => Some(*at),
        Float(at) if at.0.is_finite() => Some(at.0.round() as i64),
        _ => None,
    }
}

/// When a fact was made, in milliseconds. This device's own facts are
/// numbered ten times as high ([`Wait`]).
fn made_at(time: i64) -> i64 {
    const YEAR_2286_MS: i64 = 10_000_000_000_000;
    if time > YEAR_2286_MS { time / 10 } else { time }
}

/// A number as the format writes it: `5.0` is `5`.
fn as_written(value: &Value) -> Value {
    match value.as_f64() {
        Some(n) if value.is_f64() && n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_992.0 => json!(n as i64),
        _ => value.clone(),
    }
}

/// What a row is given in a field, and which fields are taken off it.
fn fields<'a>(op: &'a PushOp, attrs: &'a AttrsStore) -> Vec<(&'a InstantDBAttr, Option<&'a Value>)> {
    let (given, unset) = match op {
        PushOp::Upsert { attrs, .. } => (attrs, &[][..]),
        PushOp::Patch { attrs, unset, .. } => (attrs, unset.as_slice()),
        PushOp::Delete { .. } | PushOp::Invalidate { .. } => return Vec::new(),
    };
    let known = |field: &str| (field != "id").then(|| attrs.fwd_ident(op.entity(), field)).flatten();
    // What is given is not taken off.
    let unset = unset.iter().filter(|field| !given.contains_key(*field));
    let off = unset.filter_map(|field| Some((known(field)?, None)));
    let on = given.iter().filter_map(|(field, value)| Some((known(field)?, Some(value).filter(|value| !value.is_null()))));
    // A link leads to an id.
    off.chain(on).filter(|(attr, value)| !attr.is_ref() || value.is_none_or(Value::is_string)).collect()
}

/// The fields a note takes off rows: each by the row and the attribute's id.
pub(crate) fn taken_off(delta: &PushDelta, attrs: &AttrsStore) -> Vec<(String, String)> {
    let of = |op: &PushOp| -> Vec<(String, String)> {
        let off = fields(op, attrs).into_iter().filter(|(_, value)| value.is_none());
        off.map(|(attr, _)| (op.id().to_owned(), attr.id.clone())).collect()
    };
    delta.ops.iter().flat_map(of).collect()
}

impl Tx<'_> {
    /// Take a note in, unless it was before or the device knows better.
    pub(crate) fn take_push(&mut self, taking: Taking) -> Result<Taken> {
        let Taking { delta, received_at_ms, attrs, upto, waiting, mut shown } = taking;
        let name = delta.name();
        let origin = delta.origin_device_id.as_str();
        let is_known: bool =
            self.row("SELECT 1 FROM push_deltas WHERE name = ?1", [&name], |_| Ok(()))?.is_some();
        let highest: Option<i64> = self.row("SELECT seq FROM push_origins WHERE origin = ?1", [origin], |r| r.get(0))?;
        match highest {
            _ if is_known => return Ok(Taken::Duplicate),
            Some(highest) if delta.seq == highest => return Ok(Taken::Duplicate),
            Some(highest) if delta.seq < highest => return Ok(Taken::Stale),
            _ => {}
        }

        let now = received_at_ms.unwrap_or(self.now);
        let mut unknown = None;
        let mut named: Vec<&str> = Vec::new();
        // What it writes, by when: a fact is as old as its change.
        let mut writes: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
        for op in &delta.ops {
            let (entity, id, at) = (op.entity(), op.id(), op.updated_at_ms());
            let Some(own_id) = attrs.fwd_ident(entity, "id") else {
                unknown = Some(entity.to_owned());
                continue;
            };
            let tx_id = op.tx_id().or(delta.tx_id.as_deref());
            let held = self.push_mark(entity, id)?;
            if held.as_ref().is_some_and(|mark| mark.is_newer_than(at, tx_id))
                || waiting.get(id).is_some_and(|waits| at <= *waits)
                || self.changed_at(entity, id, held.as_ref())?.is_some_and(|changed| at < changed)
            {
                continue;
            }
            if !named.contains(&id) {
                named.push(id);
            }
            let steps = writes.entry(at.min(now)).or_default();
            match op {
                PushOp::Upsert { .. } | PushOp::Patch { .. } => {
                    steps.push(json!(["add-triple", id, own_id.id, id]));
                    for (attr, value) in fields(op, &attrs) {
                        if let Some(value) = value {
                            let value = as_written(value);
                            steps.push(json!(["add-triple", id, attr.id, value]));
                            // A later op may take it off again.
                            shown.push((id.to_owned(), attr.id.clone(), value));
                            continue;
                        }
                        let mut gone = self.values_of(id, entity, attr)?;
                        gone.extend(shown.iter().filter(|(of, field, _)| of == id && *field == attr.id).map(|(.., v)| v.clone()));
                        for (at, value) in gone.iter().enumerate() {
                            if !gone[..at].contains(value) {
                                steps.push(json!(["retract-triple", id, attr.id, value]));
                            }
                        }
                    }
                }
                PushOp::Delete { .. } => steps.push(json!(["delete-entity", id, entity])),
                PushOp::Invalidate { .. } => {}
            }
            self.mark_pushed(op, tx_id, held, now)?;
        }
        if named.is_empty() {
            return Ok(unknown.map_or(Taken::Stale, Taken::Unknown));
        }

        writes.retain(|_, steps| !steps.is_empty());
        let pushed: Vec<Pushed> = writes
            .into_iter()
            .map(|(at, steps)| Pushed::of(instant_core::utils::id::uuid_v4(), upto, at, Value::Array(steps)))
            .collect();
        for write in &pushed {
            self.exec(
                "INSERT INTO push_notes (event_id, tx_id, made_at_ms, steps) VALUES (?1, ?2, ?3, ?4)",
                params![write.event_id, write.upto, write.made_at_ms, write.json.to_string()],
            )?;
        }
        let changed = if pushed.is_empty() {
            Vec::new()
        } else {
            let laid = |write: &Pushed| Wait { steps: write.steps.clone(), made_at_ms: write.made_at_ms, changes_catalog: false };
            let writes = pushed.iter().map(laid).collect();
            self.device_apply(&Arc::new(Waiting { attrs, writes }), upto)?
        };
        self.remember_push(&name, origin, delta.seq, now)?;
        Ok(Taken::New { entities: named.len(), pushed, changed, open: self.open_marks()? })
    }

    /// What the device holds of a row in one field.
    fn values_of(&mut self, id: &str, entity: &str, attr: &InstantDBAttr) -> Result<Vec<Value>> {
        let field = format!("{entity}/{}", attr.fwd_label());
        let held = self.device_entity(&Eid::of(id))?.map_or_else(Vec::new, |held| held.facts);
        let of_field = held.iter().filter(|fact| *fact.attr == *field);
        Ok(of_field.map(|fact| crate::reactor::core_value_to_json(&fact.value.to_value())).collect())
    }

    /// When a row changed last, as far as the device knows: by a field of
    /// its own, else by its newest fact. A row that an answer named after an
    /// earlier note and that is not here now was left out by an answer since.
    fn changed_at(&mut self, entity: &str, id: &str, mark: Option<&PushMark>) -> Result<Option<i64>> {
        let held = self.device_entity(&Eid::of(id))?.map_or_else(Vec::new, |held| held.facts);
        if held.is_empty() {
            return match mark {
                Some(mark) if mark.is_closed() => Ok(self
                    .row("SELECT MAX(updated_at_ms) FROM queries WHERE processed_tx_id >= 0", (), |r| r.get(0))?
                    .flatten()),
                _ => Ok(None),
            };
        }
        let own = format!("{entity}/updatedAtMs");
        let said = held.iter().filter(|fact| *fact.attr == *own).filter_map(|fact| time_in(&fact.value.to_value())).max();
        Ok(said.or_else(|| held.iter().map(|fact| made_at(fact.time)).max()))
    }

    /// Say of a row what this op does.
    fn mark_pushed(&mut self, op: &PushOp, tx_id: Option<&str>, held: Option<PushMark>, now: i64) -> Result<()> {
        let needed_more = held.as_ref().is_some_and(|mark| mark.needs_full_hydration);
        let was_pushed = held.as_ref().is_some_and(|mark| mark.is_push_hydrated);
        let mut at = op.updated_at_ms();
        let mut tx_id = tx_id.map(str::to_owned);
        let (hydrated, needs_more, deleted) = match op {
            PushOp::Upsert { .. } | PushOp::Patch { .. } => (true, needed_more, false),
            PushOp::Delete { .. } => (false, false, true),
            PushOp::Invalidate { .. } => {
                at = at.max(held.as_ref().map_or(0, |mark| mark.updated_at_ms));
                tx_id = tx_id.or_else(|| held.and_then(|mark| mark.tx_id));
                (was_pushed, true, false)
            }
        };
        self.exec(
            "INSERT OR REPLACE INTO push_marks
               (id, entity, updated_at_ms, tx_id, hydrated, needs_full, deleted, applied_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![op.id(), op.entity(), at, tx_id, hydrated, needs_more, deleted, now],
        )?;
        Ok(())
    }

    /// The note was taken in. What is kept of earlier ones stays within its
    /// limits: a mark that still waits for an answer goes last.
    fn remember_push(&mut self, name: &str, origin: &str, seq: i64, now: i64) -> Result<()> {
        self.exec("INSERT INTO push_deltas (name) VALUES (?1)", [name])?;
        self.exec("DELETE FROM push_deltas WHERE n <= (SELECT MAX(n) FROM push_deltas) - ?1", [NAMES])?;
        self.exec("INSERT OR REPLACE INTO push_origins (origin, seq) VALUES (?1, ?2)", params![origin, seq])?;
        self.exec(
            "DELETE FROM push_marks WHERE NOT hydrated AND NOT needs_full AND ?1 - applied_at_ms >= ?2",
            [now, ON_ITS_WAY_MS],
        )?;
        let marks: i64 = self.row("SELECT COUNT(*) FROM push_marks", (), |r| r.get(0))?.unwrap_or(0);
        if marks > MARKS {
            self.exec(
                "DELETE FROM push_marks WHERE (id, entity) IN
                   (SELECT id, entity FROM push_marks
                     ORDER BY hydrated OR needs_full, applied_at_ms, entity || ':' || id LIMIT ?1)",
                [marks - MARKS],
            )?;
        }
        Ok(())
    }

    fn push_mark(&self, entity: &str, id: &str) -> Result<Option<PushMark>> {
        self.row(
            "SELECT entity, id, updated_at_ms, tx_id, hydrated, needs_full, deleted, applied_at_ms
               FROM push_marks WHERE id = ?1 AND entity = ?2",
            [id, entity],
            mark_of,
        )
    }

    /// Every row's mark, by entity and id.
    pub(crate) fn push_marks(&self) -> Result<Vec<PushMark>> {
        let mut marks = self.tx.prepare_cached(
            "SELECT entity, id, updated_at_ms, tx_id, hydrated, needs_full, deleted, applied_at_ms
               FROM push_marks ORDER BY entity, id",
        )?;
        let marks = marks.query_map((), mark_of)?.collect::<rusqlite::Result<_>>()?;
        Ok(marks)
    }

    /// The rows whose marks wait for an answer, each with the transaction
    /// the answer has to have come to.
    pub(crate) fn open_marks(&self) -> Result<HashMap<String, i64>> {
        let mut marks =
            self.tx.prepare_cached("SELECT id, tx_id FROM push_marks WHERE hydrated OR needs_full OR deleted")?;
        let mut rows = marks.query(())?;
        let mut open: HashMap<String, i64> = HashMap::new();
        while let Some(row) = rows.next()? {
            let at = closes_at(row.get::<_, Option<String>>(1)?.as_deref());
            let held = open.entry(row.get(0)?).or_insert(at);
            *held = at.max(*held);
        }
        Ok(open)
    }

    /// An answer of the server named these rows. What a note said of when
    /// each was changed stands.
    pub(crate) fn close_marks(&mut self, ids: &[String]) -> Result<()> {
        for id in ids {
            self.exec(
                "UPDATE push_marks SET hydrated = 0, needs_full = 0, deleted = 0
                  WHERE id = ?1 AND (hydrated OR needs_full OR deleted)",
                [id],
            )?;
        }
        Ok(())
    }

    /// What notes wrote that an open query's answer may not hold yet, in the
    /// order they came.
    pub(crate) fn pushed_writes(&self) -> Result<Vec<Pushed>> {
        let mut notes =
            self.tx.prepare_cached("SELECT event_id, tx_id, made_at_ms, steps FROM push_notes ORDER BY n")?;
        let mut rows = notes.query(())?;
        let mut pushed = Vec::new();
        while let Some(row) = rows.next()? {
            // The rows have what it says: one that does not read is only not
            // shown over a query's older answer.
            let Ok(steps) = serde_json::from_str(&row.get::<_, String>(3)?) else { continue };
            pushed.push(Pushed::of(row.get(0)?, row.get(1)?, row.get(2)?, steps));
        }
        Ok(pushed)
    }

    /// Every query's answer holds what these wrote.
    pub(crate) fn remove_pushed(&mut self, event_ids: &[String]) -> Result<()> {
        for event_id in event_ids {
            self.exec("DELETE FROM push_notes WHERE event_id = ?1", [event_id])?;
        }
        Ok(())
    }
}

fn mark_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<PushMark> {
    Ok(PushMark {
        entity: row.get(0)?,
        id: row.get(1)?,
        updated_at_ms: row.get(2)?,
        tx_id: row.get(3)?,
        is_push_hydrated: row.get(4)?,
        needs_full_hydration: row.get(5)?,
        is_deleted: row.get(6)?,
        applied_at_ms: row.get(7)?,
    })
}
