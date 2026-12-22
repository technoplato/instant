//! The outbox and the refused writes.
//!
//! ```text
//!   enqueue ──▶ outbox (pending) ──transact-ok──▶ outbox (confirmed) ──▶ removed
//!                    │                                  │
//!                    │ refused by the server            │ marks the refused slots
//!                    ▼                                  ▼ it covers
//!               refused (summary) ◀──────────── refused_slots.covered_by
//!               refused_bodies (read by id only)
//! ```

use super::{Error, Result, Retention, Tx, WhenFull};
use rusqlite::params;

/// One thing a write sets: an entity and a facet of it.
///
/// The facet is whatever makes two writes "the same slot" for the caller:
/// what a single-valued attribute is called (`todos/title`, the same for a
/// write of this client and for one an older store's rows brought across),
/// the attribute and the value for one value of a many-valued attribute, or
/// [`Slot::WHOLE_ENTITY`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Slot {
    pub entity: String,
    pub facet: String,
    /// The value the write set on this slot, as JSON text, when it set it by
    /// a plain insert on an entity named by its id. `None` for any other
    /// step: a retraction, a merge, a lookup or a removal says nothing the
    /// server's own rows can be held against.
    pub said: Option<String>,
}

impl Slot {
    /// The facet of a write that removes the entity. Accepted later, it
    /// covers every slot of that entity.
    pub const WHOLE_ENTITY: &'static str = "*";

    /// What covers a refused slot the server itself stated the value of,
    /// where a later accepted write's id stands otherwise.
    pub const BY_THE_SERVER: &'static str = "$server";

    pub fn new(entity: impl Into<String>, facet: impl Into<String>) -> Self {
        Slot {
            entity: entity.into(),
            facet: facet.into(),
            said: None,
        }
    }

    /// The same slot, with the value the write set on it.
    pub fn saying(mut self, said: Option<String>) -> Self {
        self.said = said;
        self
    }

    pub fn whole_entity(entity: impl Into<String>) -> Self {
        Slot::new(entity, Self::WHOLE_ENTITY)
    }
}

/// One slot of a write in the line. A write's last step on a slot is the one
/// that says what the slot holds: an insert followed by a retraction of the
/// same slot says nothing.
pub(super) const SLOT_OF_A_WRITE: &str =
    "INSERT INTO outbox_slots (seq, entity, facet, said) VALUES (?1, ?2, ?3, ?4)
     ON CONFLICT (seq, entity, facet) DO UPDATE SET said = excluded.said";

/// A write to hold until the server has passed it.
#[derive(Debug, Clone, Copy)]
pub struct NewWrite<'a> {
    /// The `client-event-id` the write carries on every send.
    pub event_id: &'a str,
    /// The write's steps, as the text sent to the server.
    pub steps: &'a str,
    pub slots: &'a [Slot],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteState {
    /// Not answered by the server yet: sent again on every connection.
    Pending,
    /// Accepted. Held until every query's result has passed it.
    Confirmed,
}

/// A row of the outbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxRow {
    pub seq: i64,
    pub event_id: String,
    pub steps: String,
    pub state: WriteState,
    pub tx_id: Option<i64>,
    pub created_at_ms: i64,
    pub confirmed_at_ms: Option<i64>,
    pub attempts: u32,
    pub last_error: Option<String>,
    /// A server may have been given it, in this process or an earlier one.
    pub offered: bool,
}

/// A write waiting in the line, without its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    /// Its place in the line: a later write has a higher one, and none is
    /// used twice.
    pub place: i64,
    pub event_id: String,
    pub created_at_ms: i64,
    /// A server may have been given it, in this process or an earlier one.
    pub offered: bool,
}

/// What marking a write accepted did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirmed {
    pub seq: i64,
    /// Refusals this write finished covering.
    pub newly_superseded: Vec<i64>,
}

/// A refused write put back in the outbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resent {
    /// Its new place in the line.
    pub seq: i64,
    pub event_id: String,
    pub steps: String,
}

/// A write the store holds, waiting or refused, read back whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldWrite {
    /// Its steps, as the text sent to the server.
    pub steps: String,
    /// The text its host made it from: the host's own when it gave one
    /// ([`Tx::keep_host_body`]), else the body a Swift client's store held
    /// for it when the write was brought across from one.
    pub host_body: Option<String>,
    pub created_at_ms: i64,
    /// The server refused it; else it waits in the line.
    pub refused: bool,
}

/// Why the server will not take a write as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalKind {
    /// A permission rule said no.
    PermissionDenied,
    /// The write itself is not valid: an unknown attribute, a value of the
    /// wrong type, a row that breaks a uniqueness rule.
    Invalid,
    /// Refused for another reason that trying again will not change.
    Refused,
}

impl RefusalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RefusalKind::PermissionDenied => "permission-denied",
            RefusalKind::Invalid => "invalid",
            RefusalKind::Refused => "refused",
        }
    }

    fn from_stored(text: &str) -> RefusalKind {
        match text {
            "permission-denied" => RefusalKind::PermissionDenied,
            "invalid" => RefusalKind::Invalid,
            _ => RefusalKind::Refused,
        }
    }
}

/// The server's answer to a write it refused.
#[derive(Debug, Clone, Copy)]
pub struct Refusal<'a> {
    pub kind: RefusalKind,
    pub status: Option<u16>,
    pub server_type: Option<&'a str>,
    pub message: &'a str,
}

/// A refused write, without its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedSummary {
    pub id: i64,
    pub event_id: String,
    pub kind: RefusalKind,
    pub status: Option<u16>,
    pub server_type: Option<String>,
    pub message: String,
    pub created_at_ms: i64,
    pub refused_at_ms: i64,
    /// The size of the write's steps, in bytes.
    pub byte_count: u64,
    pub slot_count: u32,
    /// Slots no later accepted write covers.
    pub open_slots: u32,
    /// Every slot it set has been set since by a write the server took.
    pub superseded: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedCounts {
    pub total: u64,
    pub superseded: u64,
}

/// How many rows one read may return: 1 to [`PageLimit::MAX`]. There is no
/// way to ask for every refusal at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageLimit(u16);

impl PageLimit {
    pub const MAX: u16 = 500;

    pub fn new(rows: u16) -> Option<PageLimit> {
        (1..=Self::MAX).contains(&rows).then_some(PageLimit(rows))
    }

    pub fn get(self) -> u16 {
        self.0
    }
}

/// What makes a refusal superseded, as SQL. A macro so that each statement
/// using it is one fixed text, prepared once.
macro_rules! superseded {
    () => {
        "slot_count > 0 AND open_slots = 0"
    };
}

impl Tx<'_> {
    // ----- the outbox ------------------------------------------------------

    /// Hold a write. Returns its place in the line. Called again with an
    /// event id already held, it changes nothing and returns that write's
    /// place: a caller that cannot tell whether its first call landed may
    /// call again.
    ///
    /// The common call is one insert: the write is put in the line, and only
    /// when its id is already there is anything read. While no refusal is
    /// held, none is looked for.
    pub fn enqueue(&mut self, write: &NewWrite<'_>) -> Result<i64> {
        self.enqueue_offered(write, false)
    }

    /// [`Tx::enqueue`], saying whether a server is given the write as soon as
    /// it is held: a session is open, and nothing will ask again before it is
    /// sent ([`Tx::offered_up_to_now`]).
    pub(crate) fn enqueue_offered(&mut self, write: &NewWrite<'_>, offered: bool) -> Result<i64> {
        if self.known.refusals > 0 {
            let refused: Option<i64> = self.row(
                "SELECT id FROM refused WHERE event_id = ?1",
                [write.event_id],
                |r| r.get(0),
            )?;
            if refused.is_some() {
                return Err(Error::Invariant(format!(
                    "write {} was refused by the server; send it again by its refusal, not as a new write",
                    write.event_id
                )));
            }
        }
        match self.insert_pending(write.event_id, write.steps, write.slots.iter(), offered)? {
            Some(seq) => Ok(seq),
            None => Ok(self
                .tx
                .prepare_cached("SELECT seq FROM outbox WHERE event_id = ?1")?
                .query_row([write.event_id], |r| r.get(0))?),
        }
    }

    /// Put a write at the end of the line. `None`, changing nothing, when
    /// the line already holds a write with this id.
    fn insert_pending<'s>(
        &mut self,
        event_id: &str,
        steps: &str,
        slots: impl Iterator<Item = &'s Slot>,
        offered: bool,
    ) -> Result<Option<i64>> {
        let seq: Option<i64> = self.row(
            "INSERT INTO outbox (event_id, steps, state, created_at_ms, offered)
             VALUES (?1, ?2, 'pending', ?3, ?4)
             ON CONFLICT (event_id) DO NOTHING
             RETURNING seq",
            params![event_id, steps, self.now, offered],
            |r| r.get(0),
        )?;
        let Some(seq) = seq else { return Ok(None) };
        let mut insert = self.tx.prepare_cached(
            SLOT_OF_A_WRITE,
        )?;
        for slot in slots {
            insert.execute(params![seq, slot.entity, slot.facet, slot.said])?;
        }
        self.counts.outbox_enqueues += 1;
        Ok(Some(seq))
    }

    /// Give a write that is still waiting other steps, and the slots they
    /// set: for a write whose steps named attributes by what they are called
    /// and now name them by the server's ids. Its id, its place in the line
    /// and when it was made stay. `false`, changing nothing, when the store
    /// does not hold the write as pending.
    pub fn replace_steps(&mut self, event_id: &str, steps: &str, slots: &[Slot]) -> Result<bool> {
        let seq: Option<i64> = self.row(
            "UPDATE outbox SET steps = ?2 WHERE event_id = ?1 AND state = 'pending' RETURNING seq",
            params![event_id, steps],
            |r| r.get(0),
        )?;
        let Some(seq) = seq else { return Ok(false) };
        self.exec("DELETE FROM outbox_slots WHERE seq = ?1", [seq])?;
        let mut insert = self.tx.prepare_cached(
            SLOT_OF_A_WRITE,
        )?;
        for slot in slots {
            insert.execute(params![seq, slot.entity, slot.facet, slot.said])?;
        }
        Ok(true)
    }

    /// Every write held, in the order it was made.
    pub fn load_outbox(&self) -> Result<Vec<OutboxRow>> {
        let mut select = self.tx.prepare_cached(
            "SELECT seq, event_id, steps, state, tx_id, created_at_ms, confirmed_at_ms, attempts, last_error,
                    offered OR seq <= (SELECT value FROM counters WHERE name = 'offered')
               FROM outbox ORDER BY seq",
        )?;
        let rows = select
            .query_map([], |r| {
                let state: String = r.get(3)?;
                Ok(OutboxRow {
                    seq: r.get(0)?,
                    event_id: r.get(1)?,
                    steps: r.get(2)?,
                    state: if state == "confirmed" {
                        WriteState::Confirmed
                    } else {
                        WriteState::Pending
                    },
                    tx_id: r.get(4)?,
                    created_at_ms: r.get(5)?,
                    confirmed_at_ms: r.get(6)?,
                    attempts: r.get(7)?,
                    last_error: r.get(8)?,
                    offered: r.get(9)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// The server accepted this write. Every refused slot that a write made
    /// before it left open, and that this write sets, is marked covered now.
    /// `None` when the store does not hold the write.
    ///
    /// While no refusal is open (the usual state, and a number the store
    /// keeps in memory) there is nothing to cover, and this is one statement:
    /// the write's slots are not read and no refusal is probed.
    pub fn mark_confirmed(
        &mut self,
        event_id: &str,
        tx_id: Option<i64>,
    ) -> Result<Option<Confirmed>> {
        let seq: Option<i64> = self.row(
            "UPDATE outbox
                SET state = 'confirmed', tx_id = ?2, confirmed_at_ms = COALESCE(confirmed_at_ms, ?3)
              WHERE event_id = ?1
              RETURNING seq",
            params![event_id, tx_id, self.now],
            |r| r.get(0),
        )?;
        let Some(seq) = seq else { return Ok(None) };
        self.counts.outbox_confirms += 1;
        if self.known.open_refusals == 0 {
            return Ok(Some(Confirmed {
                seq,
                newly_superseded: Vec::new(),
            }));
        }

        let slots: Vec<(String, String)> = {
            let mut select = self
                .tx
                .prepare_cached("SELECT entity, facet FROM outbox_slots WHERE seq = ?1")?;
            let rows = select
                .query_map([seq], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        };

        // One index probe per slot of this write. `seq < ?` is "the refused
        // write was made first": only then was this one meant to replace it.
        let mut touched: Vec<i64> = Vec::new();
        for (entity, facet) in &slots {
            let sql = if facet == Slot::WHOLE_ENTITY {
                "UPDATE refused_slots SET covered_by = ?1
                  WHERE entity = ?2 AND covered_by IS NULL AND seq < ?4
                  RETURNING id"
            } else {
                "UPDATE refused_slots SET covered_by = ?1
                  WHERE entity = ?2 AND facet = ?3 AND covered_by IS NULL AND seq < ?4
                  RETURNING id"
            };
            let mut update = self.tx.prepare_cached(sql)?;
            let ids = update
                .query_map(params![event_id, entity, facet, seq], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            touched.extend(ids);
        }
        touched.sort_unstable();
        touched.dedup();

        let mut newly_superseded = Vec::new();
        {
            let mut check = self.tx.prepare_cached(concat!(
                "SELECT 1 FROM refused WHERE id = ?1 AND ",
                superseded!()
            ))?;
            for id in touched {
                if check.exists([id])? {
                    newly_superseded.push(id);
                }
            }
        }
        if !newly_superseded.is_empty() {
            self.enforce_retention()?;
            self.refusals_changed()?;
        }
        Ok(Some(Confirmed {
            seq,
            newly_superseded,
        }))
    }

    /// The server accepted these writes together: they went in one frame, so
    /// they are one transaction there and carry one id. Each is marked as
    /// [`Tx::mark_confirmed`] marks one, all in this transaction: a frame of
    /// 64 writes is one commit, not 64. A write the store does not hold is
    /// passed over.
    ///
    /// While no refusal is open this is one statement a write, each prepared
    /// once and kept; no slot is read and no refusal probed.
    pub fn mark_confirmed_batch(
        &mut self,
        event_ids: &[&str],
        tx_id: Option<i64>,
    ) -> Result<Vec<Confirmed>> {
        let mut confirmed = Vec::with_capacity(event_ids.len());
        for event_id in event_ids {
            if let Some(one) = self.mark_confirmed(event_id, tx_id)? {
                confirmed.push(one);
            }
        }
        Ok(confirmed)
    }

    /// Count a failed attempt to deliver a write. Returns how many it has had.
    pub fn record_attempt(&mut self, event_id: &str, error: &str) -> Result<Option<u32>> {
        self.row(
            "UPDATE outbox SET attempts = attempts + 1, last_error = ?2
              WHERE event_id = ?1 RETURNING attempts",
            params![event_id, error],
            |r| r.get(0),
        )
    }

    /// Remove writes from the outbox: accepted ones every query has passed,
    /// or one its caller withdrew. Returns how many were there.
    pub fn remove_writes(&mut self, event_ids: &[&str]) -> Result<usize> {
        let mut delete = self
            .tx
            .prepare_cached("DELETE FROM outbox WHERE event_id = ?1")?;
        let mut removed = 0;
        for event_id in event_ids {
            removed += delete.execute([event_id])?;
        }
        self.counts.outbox_removals += removed as u64;
        Ok(removed)
    }

    // ----- a write as its host made it ------------------------------------

    /// Keep, beside the write made under `event_id`, the text its host made
    /// it from. It is removed with the write: when it is neither in the line
    /// nor among the refusals.
    pub fn keep_host_body(&mut self, event_id: &str, body: &str) -> Result<()> {
        self.exec(
            "INSERT OR REPLACE INTO host_bodies (event_id, body) VALUES (?1, ?2)",
            params![event_id, body],
        )?;
        Ok(())
    }

    /// The write made under `event_id`, when it waits in the line or is kept
    /// as a refusal. `None` for any other: one the server took, one that was
    /// discarded, one the store never held.
    pub fn held_write(&self, event_id: &str) -> Result<Option<HeldWrite>> {
        let waiting: Option<(String, i64)> = self.row(
            "SELECT steps, created_at_ms FROM outbox WHERE event_id = ?1 AND state = 'pending'",
            [event_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let (steps, created_at_ms, refused) = match waiting {
            Some((steps, created_at_ms)) => (steps, created_at_ms, false),
            None => {
                let kept: Option<(String, i64)> = self.row(
                    "SELECT b.steps, r.created_at_ms FROM refused r JOIN refused_bodies b ON b.id = r.id
                      WHERE r.event_id = ?1",
                    [event_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                match kept {
                    Some((steps, created_at_ms)) => (steps, created_at_ms, true),
                    None => return Ok(None),
                }
            }
        };
        let mut host_body: Option<String> = self.row(
            "SELECT body FROM host_bodies WHERE event_id = ?1",
            [event_id],
            |r| r.get(0),
        )?;
        if host_body.is_none() {
            // One brought across from a Swift client's store: the body that
            // store held, read as it was archived. One this build cannot
            // read is left out, and the steps still stand.
            host_body = self
                .row(
                    "SELECT body FROM migrated_writes
                      WHERE event_id = ?1 AND body IS NOT NULL ORDER BY id DESC LIMIT 1",
                    [event_id],
                    |r| Ok(super::swift_body::body_text(r.get_ref(0)?).ok()),
                )?
                .flatten();
        }
        Ok(Some(HeldWrite {
            steps,
            host_body,
            created_at_ms,
            refused,
        }))
    }

    /// The writes waiting in the line, oldest first: at most `limit` of
    /// them, past the place `after`; with entities in `naming`, only those
    /// whose steps name one of them.
    pub fn waiting_page(&self, after: Option<i64>, limit: PageLimit, naming: &[String]) -> Result<Vec<Waiting>> {
        let mut select = self.tx.prepare_cached(
            "SELECT seq, event_id, created_at_ms,
                    offered OR seq <= (SELECT value FROM counters WHERE name = 'offered')
               FROM outbox o
              WHERE state = 'pending' AND seq > ?1
                AND (?2 IS NULL OR EXISTS (
                      SELECT 1 FROM json_each(?2) n
                        JOIN outbox_slots s ON s.seq = o.seq AND s.entity = n.value))
              ORDER BY seq LIMIT ?3",
        )?;
        let named = (!naming.is_empty()).then(|| serde_json::json!(naming).to_string());
        let rows = select
            .query_map(params![after.unwrap_or(0), named, limit.get() as i64], |r| {
                Ok(Waiting {
                    place: r.get(0)?,
                    event_id: r.get(1)?,
                    created_at_ms: r.get(2)?,
                    offered: r.get(3)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Say that every write now in the line may have been given to a server.
    pub(crate) fn offered_up_to_now(&mut self) -> Result<()> {
        self.exec(
            "UPDATE counters SET value = (SELECT MAX(seq) FROM outbox)
              WHERE name = 'offered' AND value < (SELECT MAX(seq) FROM outbox)",
            (),
        )?;
        Ok(())
    }

    // ----- refused writes --------------------------------------------------

    /// The server refused this write for good. It leaves the outbox and is
    /// kept as a refusal, in this one transaction. Returns the refusal's id,
    /// or `None` when the store does not hold the write as pending.
    pub fn refuse(&mut self, event_id: &str, refusal: &Refusal<'_>) -> Result<Option<i64>> {
        self.refuse_shown(event_id, refusal, &[])
    }

    /// [`Tx::refuse`], for a write of which the server itself stated `shown`
    /// while the write still waited for its answer: each slot with the value
    /// the server stated. A slot the write left saying that value is covered
    /// from the start.
    pub fn refuse_shown(
        &mut self,
        event_id: &str,
        refusal: &Refusal<'_>,
        shown: &[Slot],
    ) -> Result<Option<i64>> {
        let held: Option<(i64, String, i64)> = self.row(
            "SELECT seq, steps, created_at_ms FROM outbox WHERE event_id = ?1 AND state = 'pending'",
            [event_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let Some((seq, steps, created_at_ms)) = held else {
            return Ok(None);
        };
        let slots: Vec<(String, String, Option<String>)> = {
            let mut select = self
                .tx
                .prepare_cached("SELECT entity, facet, said FROM outbox_slots WHERE seq = ?1")?;
            let rows = select
                .query_map([seq], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        };
        self.exec(
            "INSERT INTO refused
               (seq, event_id, kind, status, server_type, message, created_at_ms, refused_at_ms,
                byte_count, slot_count, open_slots)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)",
            params![
                seq,
                event_id,
                refusal.kind.as_str(),
                refusal.status,
                refusal.server_type,
                refusal.message,
                created_at_ms,
                self.now,
                steps.len() as i64,
                slots.len() as i64,
            ],
        )?;
        let id = self.tx.last_insert_rowid();
        self.exec(
            "INSERT INTO refused_bodies (id, steps) VALUES (?1, ?2)",
            params![id, steps],
        )?;
        {
            let mut insert = self.tx.prepare_cached(
                "INSERT INTO refused_slots (entity, facet, id, seq, said) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for (entity, facet, said) in &slots {
                insert.execute(params![entity, facet, id, seq, said])?;
            }
        }
        self.exec("DELETE FROM outbox WHERE seq = ?1", [seq])?;
        for slot in shown {
            self.exec(
                "UPDATE refused_slots SET covered_by = ?4
                  WHERE entity = ?1 AND facet = ?2 AND id = ?3 AND covered_by IS NULL AND said = ?5",
                params![slot.entity, slot.facet, id, Slot::BY_THE_SERVER, slot.said],
            )?;
        }

        // Answers can arrive out of order: a write made after this one may
        // already be accepted and still held. It covers what it sets.
        self.exec(
            "UPDATE refused_slots
                SET covered_by = (
                  SELECT w.event_id FROM outbox w JOIN outbox_slots o ON o.seq = w.seq
                   WHERE w.state = 'confirmed' AND w.seq > refused_slots.seq
                     AND o.entity = refused_slots.entity
                     AND (o.facet = refused_slots.facet OR o.facet = '*')
                   ORDER BY w.seq LIMIT 1)
              WHERE id = ?1 AND covered_by IS NULL
                AND EXISTS (
                  SELECT 1 FROM outbox w JOIN outbox_slots o ON o.seq = w.seq
                   WHERE w.state = 'confirmed' AND w.seq > refused_slots.seq
                     AND o.entity = refused_slots.entity
                     AND (o.facet = refused_slots.facet OR o.facet = '*'))",
            [id],
        )?;
        self.enforce_retention()?;
        self.refusals_changed()?;
        Ok(Some(id))
    }

    /// The server stated these facts of an entity just now, after every
    /// refusal the store holds was made. Each open slot of that entity whose
    /// write said one of them is covered: the server holds what was written,
    /// and the refusal lost nothing. Returns whether any slot was covered;
    /// the caller then calls [`Tx::covered_by_the_server`] once.
    ///
    /// ```text
    ///   refused_slots (t1, todos/title, said "one")  +  the server: t1 todos/title "one"
    ///                                                ▶  covered_by = '$server'
    /// ```
    ///
    /// Not asked while no refusal is open, the usual state.
    pub(crate) fn cover_what_the_server_states(
        &mut self,
        entity: &instant_core::compact::Eid,
        facts: &[super::device::Fact],
    ) -> Result<bool> {
        if self.known.open_refusals == 0 {
            return Ok(false);
        }
        let Some(text) = entity.to_text() else { return Ok(false) };
        // A host may have written a UUID in capitals; the server never does.
        let mut keys = vec![text];
        if matches!(entity, instant_core::compact::Eid::Uuid(_)) {
            keys.push(keys[0].to_ascii_uppercase());
            keys.dedup();
        }
        let mut any = false;
        for key in keys {
            let open: Vec<(String, i64, String)> = {
                let mut select = self.tx.prepare_cached(
                    "SELECT facet, id, said FROM refused_slots
                      WHERE entity = ?1 AND covered_by IS NULL AND said IS NOT NULL",
                )?;
                let rows = select
                    .query_map([&key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            for (facet, id, said) in open {
                let name = facet.split('\u{1f}').next().unwrap_or(&facet);
                let Ok(said) = serde_json::from_str::<serde_json::Value>(&said) else { continue };
                let said = instant_core::value::Value::from(said);
                if !facts.iter().any(|fact| &*fact.attr == name && fact.value.eq_value(&said)) {
                    continue;
                }
                self.exec(
                    "UPDATE refused_slots SET covered_by = ?4 WHERE entity = ?1 AND facet = ?2 AND id = ?3",
                    params![key, facet, id, Slot::BY_THE_SERVER],
                )?;
                any = true;
            }
        }
        Ok(any)
    }

    /// After [`Tx::cover_what_the_server_states`] covered a slot: a refusal
    /// with none left open is superseded, and counted and kept as one.
    pub(crate) fn covered_by_the_server(&mut self) -> Result<()> {
        self.enforce_retention()?;
        self.refusals_changed()
    }

    /// Bring the numbers the store keeps in memory about refusals in step
    /// with the rows. Called by every step that adds, covers or removes one.
    fn refusals_changed(&mut self) -> Result<()> {
        let mut known = self.known;
        self.read_refusal_counts(&mut known)?;
        self.known = known;
        Ok(())
    }

    /// How many refusals are held, and how many of them are superseded. Two
    /// stored numbers: the cost does not grow with the refusals.
    pub fn refused_counts(&self) -> Result<RefusedCounts> {
        let counter = |name: &str| -> Result<u64> {
            let value: i64 = self
                .tx
                .prepare_cached("SELECT value FROM counters WHERE name = ?1")?
                .query_row([name], |r| r.get(0))?;
            Ok(value as u64)
        };
        Ok(RefusedCounts {
            total: counter("refused")?,
            superseded: counter("refused_superseded")?,
        })
    }

    /// The same counts worked out from the rows, checking each refusal's
    /// open slots against its slot rows on the way. For tests and for a
    /// diagnostic that wants proof; it reads every refusal.
    pub fn audit_refused_counts(&self) -> Result<RefusedCounts> {
        let wrong: i64 = self.tx.query_row(
            "SELECT COUNT(*) FROM refused r
              WHERE r.open_slots != (SELECT COUNT(*) FROM refused_slots s
                                      WHERE s.id = r.id AND s.covered_by IS NULL)
                 OR r.slot_count != (SELECT COUNT(*) FROM refused_slots s WHERE s.id = r.id)",
            (),
            |r| r.get(0),
        )?;
        if wrong != 0 {
            return Err(Error::Invariant(format!(
                "{wrong} refusals count their slots differently from their slot rows"
            )));
        }
        let (total, superseded): (i64, i64) = self.tx.query_row(
            concat!(
                "SELECT COUNT(*), COALESCE(SUM(CASE WHEN ",
                superseded!(),
                " THEN 1 ELSE 0 END), 0) FROM refused"
            ),
            (),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(RefusedCounts {
            total: total as u64,
            superseded: superseded as u64,
        })
    }

    /// One page of refusals, newest first. `before` is the id of the last row
    /// of the page before it.
    pub fn refused_page(
        &self,
        before: Option<i64>,
        limit: PageLimit,
    ) -> Result<Vec<RefusedSummary>> {
        self.refused_rows(
            "SELECT id, event_id, kind, status, server_type, message, created_at_ms, refused_at_ms,
                    byte_count, slot_count, open_slots
               FROM refused
              WHERE id < ?1
              ORDER BY id DESC
              LIMIT ?2",
            before.unwrap_or(i64::MAX),
            limit,
        )
    }

    /// One page of refusals, oldest first: the order they were refused in.
    /// `after` is the id of the last row of the page before it.
    pub fn refused_page_oldest(
        &self,
        after: Option<i64>,
        limit: PageLimit,
    ) -> Result<Vec<RefusedSummary>> {
        self.refused_rows(
            "SELECT id, event_id, kind, status, server_type, message, created_at_ms, refused_at_ms,
                    byte_count, slot_count, open_slots
               FROM refused
              WHERE id > ?1
              ORDER BY id ASC
              LIMIT ?2",
            after.unwrap_or(i64::MIN),
            limit,
        )
    }

    /// The refusals `select` finds from `from` on, at most `limit` of them.
    fn refused_rows(
        &self,
        select: &'static str,
        from: i64,
        limit: PageLimit,
    ) -> Result<Vec<RefusedSummary>> {
        let mut select = self.tx.prepare_cached(select)?;
        let rows = select
            .query_map(params![from, limit.get()], |r| {
                let kind: String = r.get(2)?;
                let slot_count: u32 = r.get(9)?;
                let open_slots: u32 = r.get(10)?;
                Ok(RefusedSummary {
                    id: r.get(0)?,
                    event_id: r.get(1)?,
                    kind: RefusalKind::from_stored(&kind),
                    status: r.get(3)?,
                    server_type: r.get(4)?,
                    message: r.get(5)?,
                    created_at_ms: r.get(6)?,
                    refused_at_ms: r.get(7)?,
                    byte_count: r.get::<_, i64>(8)? as u64,
                    slot_count,
                    open_slots,
                    superseded: slot_count > 0 && open_slots == 0,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// One refused write's steps, to export it or to look at it.
    /// The id of the refusal kept for the write made under `event_id`.
    pub fn refused_id(&self, event_id: &str) -> Result<Option<i64>> {
        self.row("SELECT id FROM refused WHERE event_id = ?1", [event_id], |r| r.get(0))
    }

    pub fn refused_body(&self, id: i64) -> Result<Option<String>> {
        self.row("SELECT steps FROM refused_bodies WHERE id = ?1", [id], |r| r.get(0))
    }

    /// Put a refused write back in the outbox, at the end of the line, to be
    /// sent again as it was. Returns the write and its new place, or `None`
    /// when there is no such refusal.
    pub fn send_again(&mut self, id: i64) -> Result<Option<Resent>> {
        let held: Option<(String, String)> = self.row(
            "SELECT r.event_id, b.steps FROM refused r JOIN refused_bodies b ON b.id = r.id
              WHERE r.id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let Some((event_id, steps)) = held else {
            return Ok(None);
        };
        let slots: Vec<Slot> = {
            let mut select = self
                .tx
                .prepare_cached("SELECT entity, facet, said FROM refused_slots WHERE id = ?1")?;
            let rows = select
                .query_map([id], |r| {
                    Ok(Slot {
                        entity: r.get(0)?,
                        facet: r.get(1)?,
                        said: r.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        };
        // The refusal's row goes before the line's comes, and what the host
        // made the write from goes with a write that is in neither: it is
        // read first and put back.
        let host_body: Option<String> = self.row(
            "SELECT body FROM host_bodies WHERE event_id = ?1",
            [&event_id],
            |r| r.get(0),
        )?;
        self.exec("DELETE FROM refused WHERE id = ?1", [id])?;
        self.refusals_changed()?;
        let seq = self
            // The server was given it, and refused it.
            .insert_pending(&event_id, &steps, slots.iter(), true)?
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "write {event_id} is both refused and in the line; it is left refused"
                ))
            })?;
        if let Some(body) = host_body {
            self.keep_host_body(&event_id, &body)?;
        }
        Ok(Some(Resent {
            seq,
            event_id,
            steps,
        }))
    }

    /// Remove one refusal, with its body and slots. `false` when it was not
    /// there.
    pub fn discard_refused(&mut self, id: i64) -> Result<bool> {
        let gone = self.exec("DELETE FROM refused WHERE id = ?1", [id])? > 0;
        if gone {
            self.refusals_changed()?;
        }
        Ok(gone)
    }

    /// Remove up to a page of superseded refusals, oldest first. Each holds
    /// nothing the server lacks. Returns how many went.
    pub fn discard_superseded(&mut self, limit: PageLimit) -> Result<usize> {
        let gone = self.retire_superseded(limit.get() as i64)?;
        if gone > 0 {
            self.refusals_changed()?;
        }
        Ok(gone)
    }

    fn retire_superseded(&mut self, at_most: i64) -> Result<usize> {
        self.exec(
            concat!(
                "DELETE FROM refused WHERE id IN (SELECT id FROM refused WHERE ",
                superseded!(),
                " ORDER BY id LIMIT ?1)"
            ),
            [at_most],
        )
    }

    /// Apply the store's size rule to the refusals it holds now. Adding and
    /// covering a refusal apply it by themselves; this is for a store that
    /// has just been opened under a rule.
    pub(crate) fn apply_retention(&mut self) -> Result<()> {
        self.enforce_retention()?;
        self.refusals_changed()
    }

    /// Apply the store's size rule for refusals ([`Retention`]).
    fn enforce_retention(&mut self) -> Result<()> {
        let Retention::KeepNewest { rows, when_full } = self.refused else {
            return Ok(());
        };
        let over = self.refused_counts()?.total as i64 - rows as i64;
        if over <= 0 {
            return Ok(());
        }
        let retired = self.retire_superseded(over)? as i64;
        if when_full == WhenFull::RetireOldest && retired < over {
            self.exec(
                "DELETE FROM refused WHERE id IN (SELECT id FROM refused ORDER BY id LIMIT ?1)",
                [over - retired],
            )?;
        }
        Ok(())
    }
}
