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
//!
//! A waiting write is one row: what it is sent as, what it sets and what its
//! host made it from are one value of it ([`super::body`]). What finds a row
//! by its write's id is in the client's memory, worked out from the rows at
//! the open, and again when another client of the file changed them. So a
//! write made is one page of the file, a write accepted is that page again,
//! and one done with is that page a third time, with others that are done:
//!
//! ```text
//!   place 1  w7 pending                temp.write_at      w7 ▶ 1, w9 ▶ 3
//!   place 2  (nobody's: state is NULL) temp.free_places   2, the next write's
//!   place 3  w9 confirmed              temp.accepted      w9's number ▶ 3
//! ```
//!
//! The first [`PLACES`] places stay when their writes are done with, each for
//! the next write to be put in: a row taken out gives its page back and the
//! next takes it again, four pages changed where one is. The places a long
//! line took after those go with their writes, and so does a body too long
//! for a page.

use super::body::{pack, Body};
use super::{Error, Result, Retention, Tx, WhenFull};
use crate::failing::{Failure, ServerError};
use rusqlite::params;

/// How many places are kept for writes to come: a line of this many is a
/// long one while there is a connection, and with none it grows past them.
const PLACES: i64 = 16;

/// What finds a waiting write, in memory (`temp_store`), and nothing in it
/// yet. SQLite's own tables, so what a transaction changed here is undone
/// when it is.
const IN_MEMORY: &str = r#"
CREATE TEMP TABLE IF NOT EXISTS write_at (event_id TEXT PRIMARY KEY NOT NULL, place INTEGER NOT NULL) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS free_places (place INTEGER PRIMARY KEY);
CREATE TEMP TABLE IF NOT EXISTS accepted (seq INTEGER PRIMARY KEY, place INTEGER NOT NULL);
DELETE FROM temp.write_at;
DELETE FROM temp.free_places;
DELETE FROM temp.accepted;
"#;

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

/// A write to hold until the server has passed it.
#[derive(Debug, Clone, Copy)]
pub struct NewWrite<'a> {
    /// The `client-event-id` the write carries on every send.
    pub event_id: &'a str,
    /// The write's steps, as the text sent to the server.
    pub steps: &'a str,
    pub slots: &'a [Slot],
}

/// What else is known of a write when it is made.
#[derive(Debug, Clone, Copy, Default)]
pub struct Made<'a> {
    /// The text its host made it from, to be read back with it.
    pub host_body: Option<&'a str>,
    /// When its host says it was made, in milliseconds since 1970. Without
    /// one it is made now, after every other write.
    pub at_ms: Option<i64>,
    /// A server is given it as soon as it is held: a session is open, and
    /// nothing will ask again before it is sent ([`Tx::offered_up_to_now`]).
    pub offered: bool,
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
    /// Its new number.
    pub seq: i64,
    pub event_id: String,
    pub steps: String,
}

/// What the server answered to a write that the store still holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteAnswer {
    /// It took the write, as the transaction of this number when it said
    /// one. The write is held until every query's result has passed it.
    Accepted { tx_id: Option<i64> },
    /// It refused the write. What it said is with the refusal
    /// ([`Tx::refusal`]).
    Refused,
}

/// A write the store holds, read back whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldWrite {
    /// Its steps, as the text sent to the server.
    pub steps: String,
    /// The text its host made it from: the host's own when it gave one, else
    /// the body a Swift client's store held for it when the write was brought
    /// across from one.
    pub host_body: Option<String>,
    pub created_at_ms: i64,
    /// `None` while the write waits for its answer.
    pub answer: Option<WriteAnswer>,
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

impl<'a> From<&'a ServerError> for Refusal<'a> {
    fn from(error: &'a ServerError) -> Refusal<'a> {
        Refusal {
            kind: match error.of_a_write() {
                Failure::PermissionDenied => RefusalKind::PermissionDenied,
                Failure::Invalid => RefusalKind::Invalid,
                Failure::Refused | Failure::Transient => RefusalKind::Refused,
            },
            status: error.status.and_then(|status| u16::try_from(status).ok()),
            server_type: error.kind.as_deref(),
            message: &error.message,
        }
    }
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
    pub const ONE: PageLimit = PageLimit(1);

    pub fn new(rows: u16) -> Option<PageLimit> {
        (1..=Self::MAX).contains(&rows).then_some(PageLimit(rows))
    }

    pub fn get(self) -> u16 {
        self.0
    }
}

/// A refusal that was let go of.
pub(crate) struct Retired {
    id: i64,
    event_id: String,
    slots: i64,
}

/// Say which refusals went, once the disk is without them: this line is all
/// that is left of them.
pub(super) fn say_retired(gone: &[Retired]) {
    if gone.is_empty() {
        return;
    }
    tracing::info!(
        name: "outbox.mutation.retired",
        notice = true,
        count = gone.len(),
        slots = gone.iter().map(|refusal| refusal.slots).sum::<i64>(),
        mutation_ids = %super::a_dozen(gone.iter().map(|refusal| refusal.event_id.as_str())),
        "instant-client: refused writes were let go of; each held nothing that the server lacks"
    );
}

/// What makes a refusal superseded, as SQL. A macro so that each statement
/// using it is one fixed text, prepared once.
macro_rules! superseded {
    () => {
        "slot_count > 0 AND open_slots = 0"
    };
}

fn unreadable(place: i64, why: String) -> Error {
    Error::Invariant(format!("the body of the write at place {place} does not read: {why}"))
}

impl Tx<'_> {
    // ----- the outbox ------------------------------------------------------

    /// Work out from the rows what finds each. Returns the highest number a
    /// waiting write has, and the latest time one says it was made; 0 for
    /// none.
    pub(super) fn find_writes(&self) -> Result<(i64, i64)> {
        self.tx.execute_batch(IN_MEMORY)?;
        let prepare = |sql| self.tx.prepare_cached(sql);
        let mut write_at = prepare("INSERT OR IGNORE INTO temp.write_at (event_id, place) VALUES (?1, ?2)")?;
        let mut free = prepare("INSERT INTO temp.free_places (place) VALUES (?1)")?;
        let mut accepted = prepare("INSERT OR IGNORE INTO temp.accepted (seq, place) VALUES (?1, ?2)")?;
        let mut select = prepare("SELECT place, state, seq, created_at_ms, event_id FROM main.outbox")?;
        let mut rows = select.query(())?;
        let (mut newest, mut latest) = (0, 0);
        while let Some(row) = rows.next()? {
            let place: i64 = row.get(0)?;
            let state: Option<String> = row.get(1)?;
            let Some(state) = state else {
                free.execute([place])?;
                continue;
            };
            let seq: i64 = row.get(2)?;
            newest = newest.max(seq);
            latest = latest.max(row.get(3)?);
            write_at.execute(params![row.get::<_, String>(4)?, place])?;
            if state == "confirmed" {
                accepted.execute([seq, place])?;
            }
        }
        Ok((newest, latest))
    }

    /// Hold a write. Returns its number: a later one's is higher. Called
    /// again with an event id already held, it changes nothing and returns
    /// that write's number: a caller that cannot tell whether its first call
    /// landed may call again.
    ///
    /// The common call changes one row. While no refusal is held, none is
    /// looked for.
    pub fn enqueue(&mut self, write: &NewWrite<'_>) -> Result<i64> {
        self.enqueue_made(write, Made::default())
    }

    /// [`Tx::enqueue`], saying what else is known of the write.
    pub fn enqueue_made(&mut self, write: &NewWrite<'_>, made: Made<'_>) -> Result<i64> {
        self.is_not_refused(write.event_id)?;
        let body = pack(write.steps, write.slots, made.host_body);
        match self.put_in_line(write.event_id, &body, made.at_ms, made.offered)? {
            Some(seq) => Ok(seq),
            None => self
                .row(
                    "SELECT seq FROM main.outbox WHERE place = (SELECT place FROM temp.write_at WHERE event_id = ?1)",
                    [write.event_id],
                    |r| r.get(0),
                )?
                .ok_or_else(|| Error::Invariant(format!("write {} is held nowhere", write.event_id))),
        }
    }

    /// Hold a write in the place of `replaced`, one that says nothing this
    /// one does not say again and that no server was given: the line then
    /// holds one write for the two. When `replaced` does not wait any more,
    /// this is [`Tx::enqueue_made`].
    pub fn enqueue_over(&mut self, replaced: &str, write: &NewWrite<'_>, made: Made<'_>) -> Result<i64> {
        let place = self.place_of(replaced)?;
        let (Some(place), None) = (place, self.place_of(write.event_id)?) else {
            return self.enqueue_made(write, made);
        };
        self.is_not_refused(write.event_id)?;
        let seq = self.known.next_seq;
        let at = self.made_at(made.at_ms);
        let put = self.exec(
            "UPDATE main.outbox
                SET seq = ?2, event_id = ?3, created_at_ms = ?4, offered = ?5, body = ?6
              WHERE place = ?1 AND state = 'pending'",
            params![place, seq, write.event_id, at, made.offered, pack(write.steps, write.slots, made.host_body)],
        )?;
        if put == 0 {
            return self.enqueue_made(write, made);
        }
        self.exec("DELETE FROM temp.write_at WHERE event_id = ?1", [replaced])?;
        self.exec("INSERT INTO temp.write_at (event_id, place) VALUES (?1, ?2)", params![write.event_id, place])?;
        self.known.next_seq = seq + 1;
        self.counts.outbox_enqueues += 1;
        Ok(seq)
    }

    /// A write the server refused is sent again by its refusal: under its id
    /// there is no new one.
    fn is_not_refused(&self, event_id: &str) -> Result<()> {
        if self.known.refusals > 0 && self.refused_id(event_id)?.is_some() {
            return Err(Error::Invariant(format!(
                "write {event_id} was refused by the server; send it again by its refusal, not as a new write"
            )));
        }
        Ok(())
    }

    /// The place of the write held under this id.
    fn place_of(&self, event_id: &str) -> Result<Option<i64>> {
        self.row("SELECT place FROM temp.write_at WHERE event_id = ?1", [event_id], |r| r.get(0))
    }

    /// When a write was made: as its host says, or now, and then after every
    /// other write, whatever the clock says.
    fn made_at(&mut self, said: Option<i64>) -> i64 {
        let at = said.unwrap_or_else(|| self.now.max(self.known.last_made + 1));
        self.known.last_made = self.known.last_made.max(at);
        at
    }

    /// Put a write in the line. `None`, changing nothing, when the line
    /// already holds one with this id.
    pub(super) fn put_in_line(
        &mut self,
        event_id: &str,
        body: &[u8],
        made_at: Option<i64>,
        offered: bool,
    ) -> Result<Option<i64>> {
        if self.place_of(event_id)?.is_some() {
            return Ok(None);
        }
        let seq = self.known.next_seq;
        let at = self.made_at(made_at);
        let free: Option<i64> =
            self.row("SELECT MIN(place) FROM temp.free_places", (), |r| r.get(0))?.flatten();
        let place = match free {
            Some(place) => {
                self.exec("DELETE FROM temp.free_places WHERE place = ?1", [place])?;
                self.exec(
                    "UPDATE main.outbox
                        SET seq = ?2, event_id = ?3, state = 'pending', tx_id = NULL, created_at_ms = ?4,
                            confirmed_at_ms = NULL, offered = ?5, body = ?6
                      WHERE place = ?1",
                    params![place, seq, event_id, at, offered, body],
                )?;
                place
            }
            None => {
                self.exec(
                    "INSERT INTO main.outbox (seq, event_id, state, created_at_ms, offered, body)
                     VALUES (?1, ?2, 'pending', ?3, ?4, ?5)",
                    params![seq, event_id, at, offered, body],
                )?;
                self.tx.last_insert_rowid()
            }
        };
        self.exec("INSERT INTO temp.write_at (event_id, place) VALUES (?1, ?2)", params![event_id, place])?;
        self.known.next_seq = seq + 1;
        self.counts.outbox_enqueues += 1;
        Ok(Some(seq))
    }

    /// The write held under this id is done with. `false` when none was.
    fn leave_line(&mut self, event_id: &str) -> Result<bool> {
        let Some(place) = self.place_of(event_id)? else { return Ok(false) };
        let seq: Option<i64> = if place <= PLACES {
            self.exec("INSERT INTO temp.free_places (place) VALUES (?1)", [place])?;
            self.row(
                "UPDATE main.outbox
                    SET state = NULL, body = CASE WHEN length(body) > 4000 THEN NULL ELSE body END
                  WHERE place = ?1 RETURNING seq",
                [place],
                |r| r.get(0),
            )?
        } else {
            self.row("DELETE FROM main.outbox WHERE place = ?1 RETURNING seq", [place], |r| r.get(0))?
        };
        self.exec("DELETE FROM temp.write_at WHERE event_id = ?1", [event_id])?;
        self.exec("DELETE FROM temp.accepted WHERE seq = ?1", [seq])?;
        Ok(true)
    }

    /// What the write at `place` holds.
    fn body_at(&self, place: i64) -> Result<Body> {
        let read = self
            .row("SELECT body FROM main.outbox WHERE place = ?1", [place], |r| {
                Ok(Body::read(r.get_ref(0)?.as_blob().unwrap_or_default()))
            })?
            .unwrap_or_else(|| Err("nothing is there".to_string()));
        read.map_err(|why| unreadable(place, why))
    }

    /// The slots the write at `place` sets.
    fn slots_at(&self, place: i64) -> Result<Vec<Slot>> {
        self.body_at(place)?.slots().map_err(|why| unreadable(place, why))
    }

    /// What the writes that the server took name, each with the transaction
    /// it took the write as. One whose body does not read names nothing.
    pub(crate) fn taken_touched(&self) -> Result<Vec<(String, i64)>> {
        let taken = self
            .tx
            .prepare_cached("SELECT place, tx_id FROM main.outbox WHERE state = 'confirmed' AND tx_id IS NOT NULL")?
            .query_map((), |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(i64, i64)>>>()?;
        let mut touched = Vec::new();
        for (place, upto) in taken {
            match self.slots_at(place) {
                Ok(slots) => touched.extend(slots.into_iter().map(|slot| (slot.entity, upto))),
                Err(Error::Invariant(_)) => {}
                Err(why) => return Err(why),
            }
        }
        Ok(touched)
    }

    /// Give a write that is still waiting other steps, and the slots they
    /// set: for a write whose steps named attributes by what they are called
    /// and now name them by the server's ids. Its id, its place in the line,
    /// when it was made and what its host made it from stay. `false`,
    /// changing nothing, when the store does not hold the write as pending.
    pub fn replace_steps(&mut self, event_id: &str, steps: &str, slots: &[Slot]) -> Result<bool> {
        let Some(place) = self.place_of(event_id)? else { return Ok(false) };
        let body = {
            let held = self.body_at(place)?;
            pack(steps, slots, held.host())
        };
        let changed = self.exec(
            "UPDATE main.outbox SET body = ?2 WHERE place = ?1 AND state = 'pending'",
            params![place, body],
        )?;
        Ok(changed > 0)
    }

    /// Every write held, in the order of the line: by when each says it was
    /// made, and those made in one millisecond as they came. A write whose
    /// body does not read has no steps here.
    pub fn load_outbox(&self) -> Result<Vec<OutboxRow>> {
        let mut select = self.tx.prepare_cached(
            "SELECT seq, event_id, body, state, tx_id, created_at_ms, confirmed_at_ms,
                    offered OR seq <= (SELECT value FROM counters WHERE name = 'offered')
               FROM main.outbox WHERE state IS NOT NULL",
        )?;
        let mut rows = select
            .query_map([], |r| {
                let state: String = r.get(3)?;
                let body = Body::read(r.get_ref(2)?.as_blob().unwrap_or_default());
                Ok(OutboxRow {
                    seq: r.get(0)?,
                    event_id: r.get(1)?,
                    steps: body.map(|body| body.steps().to_owned()).unwrap_or_default(),
                    state: if state == "confirmed" {
                        WriteState::Confirmed
                    } else {
                        WriteState::Pending
                    },
                    tx_id: r.get(4)?,
                    created_at_ms: r.get(5)?,
                    confirmed_at_ms: r.get(6)?,
                    offered: r.get(7)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.sort_by_key(|row| (row.created_at_ms, row.seq));
        Ok(rows)
    }

    /// The server accepted this write. Every refused slot that a write made
    /// before it left open, and that this write sets, is marked covered now.
    /// `None` when the store does not hold the write.
    ///
    /// While no refusal is open (the usual state, and a number the store
    /// keeps in memory) there is nothing to cover, and this changes one row:
    /// the write's slots are not read and no refusal is probed.
    pub fn mark_confirmed(
        &mut self,
        event_id: &str,
        tx_id: Option<i64>,
    ) -> Result<Option<Confirmed>> {
        let Some(place) = self.place_of(event_id)? else { return Ok(None) };
        let seq: Option<i64> = self.row(
            "UPDATE main.outbox
                SET state = 'confirmed', tx_id = ?2, confirmed_at_ms = COALESCE(confirmed_at_ms, ?3)
              WHERE place = ?1
              RETURNING seq",
            params![place, tx_id, self.now],
            |r| r.get(0),
        )?;
        let Some(seq) = seq else { return Ok(None) };
        self.exec("INSERT OR IGNORE INTO temp.accepted (seq, place) VALUES (?1, ?2)", [seq, place])?;
        self.counts.outbox_confirms += 1;
        if self.known.open_refusals == 0 {
            return Ok(Some(Confirmed {
                seq,
                newly_superseded: Vec::new(),
            }));
        }

        // One index probe per slot of this write. `seq < ?` is "the refused
        // write was made first": only then was this one meant to replace it.
        let mut touched: Vec<i64> = Vec::new();
        for slot in self.slots_at(place)? {
            let sql = if slot.facet == Slot::WHOLE_ENTITY {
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
                .query_map(params![event_id, slot.entity, slot.facet, seq], |r| r.get::<_, i64>(0))?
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

    /// Remove writes from the outbox: accepted ones every query has passed,
    /// or one its caller withdrew. Returns how many were there.
    pub fn remove_writes(&mut self, event_ids: &[&str]) -> Result<usize> {
        let mut removed = 0;
        for event_id in event_ids {
            removed += usize::from(self.leave_line(event_id)?);
        }
        self.counts.outbox_removals += removed as u64;
        Ok(removed)
    }

    // ----- a write as its host made it ------------------------------------

    /// The write made under `event_id`, while it is in the line or is kept as
    /// a refusal. `None` for any other: one the server took and every query's
    /// result has passed, one that was discarded, one the store never held.
    pub fn held_write(&self, event_id: &str) -> Result<Option<HeldWrite>> {
        let in_line: Option<(i64, i64, Option<WriteAnswer>)> = match self.place_of(event_id)? {
            Some(place) => self.row(
                "SELECT created_at_ms, state = 'confirmed', tx_id FROM main.outbox WHERE place = ?1",
                [place],
                |r| {
                    let accepted = WriteAnswer::Accepted { tx_id: r.get(2)? };
                    Ok((place, r.get(0)?, r.get::<_, bool>(1)?.then_some(accepted)))
                },
            )?,
            None => None,
        };
        let (steps, mut host_body, created_at_ms, answer) = match in_line {
            Some((place, created_at_ms, answer)) => {
                let body = self.body_at(place)?;
                (body.steps().to_owned(), body.host().map(str::to_owned), created_at_ms, answer)
            }
            None => {
                let kept: Option<(String, i64)> = self.row(
                    "SELECT b.steps, r.created_at_ms FROM refused r JOIN refused_bodies b ON b.id = r.id
                      WHERE r.event_id = ?1",
                    [event_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let Some((steps, created_at_ms)) = kept else { return Ok(None) };
                (steps, self.host_body_of_refused(event_id)?, created_at_ms, Some(WriteAnswer::Refused))
            }
        };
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
            answer,
        }))
    }

    /// The number of the write at `place` and when it was made, while it
    /// waits for its answer.
    fn pending_at(&self, place: i64) -> Result<Option<(i64, i64)>> {
        self.row(
            "SELECT seq, created_at_ms FROM main.outbox WHERE place = ?1 AND state = 'pending'",
            [place],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    }

    /// The text a refused write's host made it from. That of one in the line
    /// is in its row.
    fn host_body_of_refused(&self, event_id: &str) -> Result<Option<String>> {
        self.row("SELECT body FROM host_bodies WHERE event_id = ?1", [event_id], |r| r.get(0))
    }

    /// Say that every write now in the line may have been given to a server.
    pub fn offered_up_to_now(&mut self) -> Result<()> {
        self.exec(
            "UPDATE counters SET value = ?1 WHERE name = 'offered' AND value < ?1",
            [self.known.next_seq - 1],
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
        let Some(place) = self.place_of(event_id)? else { return Ok(None) };
        let Some((seq, created_at_ms)) = self.pending_at(place)? else { return Ok(None) };
        let body = self.body_at(place)?;
        let slots = body.slots().map_err(|why| unreadable(place, why))?;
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
                body.steps().len() as i64,
                slots.len() as i64,
            ],
        )?;
        let id = self.tx.last_insert_rowid();
        self.exec(
            "INSERT INTO refused_bodies (id, steps) VALUES (?1, ?2)",
            params![id, body.steps()],
        )?;
        if let Some(host_body) = body.host() {
            self.exec(
                "INSERT OR REPLACE INTO host_bodies (event_id, body) VALUES (?1, ?2)",
                params![event_id, host_body],
            )?;
        }
        {
            let mut insert = self.tx.prepare_cached(
                "INSERT INTO refused_slots (entity, facet, id, seq, said) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for slot in &slots {
                insert.execute(params![slot.entity, slot.facet, id, seq, slot.said])?;
            }
        }
        self.leave_line(event_id)?;
        for slot in shown {
            self.exec(
                "UPDATE refused_slots SET covered_by = ?4
                  WHERE entity = ?1 AND facet = ?2 AND id = ?3 AND covered_by IS NULL AND said = ?5",
                params![slot.entity, slot.facet, id, Slot::BY_THE_SERVER, slot.said],
            )?;
        }

        // Answers can arrive out of order: a write made after this one may
        // already be accepted and still held. It covers what it sets, the
        // first of several that do.
        let later: Vec<i64> = {
            let mut select = self
                .tx
                .prepare_cached("SELECT place FROM temp.accepted WHERE seq > ?1 ORDER BY seq")?;
            let places = select.query_map([seq], |r| r.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            places
        };
        for place in later {
            for slot in self.slots_at(place)? {
                let sql = if slot.facet == Slot::WHOLE_ENTITY {
                    "UPDATE refused_slots SET covered_by = (SELECT event_id FROM main.outbox WHERE place = ?4)
                      WHERE entity = ?1 AND id = ?3 AND covered_by IS NULL AND ?2 IS NOT NULL"
                } else {
                    "UPDATE refused_slots SET covered_by = (SELECT event_id FROM main.outbox WHERE place = ?4)
                      WHERE entity = ?1 AND facet = ?2 AND id = ?3 AND covered_by IS NULL"
                };
                self.exec(sql, params![slot.entity, slot.facet, id, place])?;
            }
        }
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

    /// The refusal kept for the write made under `event_id`.
    pub fn refusal(&self, event_id: &str) -> Result<Option<RefusedSummary>> {
        let Some(id) = self.refused_id(event_id)? else { return Ok(None) };
        Ok(self.refused_page(id.checked_add(1), PageLimit::ONE)?.pop())
    }

    /// The id of the refusal kept for the write made under `event_id`.
    pub fn refused_id(&self, event_id: &str) -> Result<Option<i64>> {
        self.row("SELECT id FROM refused WHERE event_id = ?1", [event_id], |r| r.get(0))
    }

    /// One refused write's steps, to export it or to look at it.
    pub fn refused_body(&self, id: i64) -> Result<Option<String>> {
        self.row("SELECT steps FROM refused_bodies WHERE id = ?1", [id], |r| r.get(0))
    }

    /// Put a refused write back in the outbox, at the end of the line, to be
    /// sent again as it was. Returns the write and its new number, or `None`
    /// when there is no such refusal.
    pub fn send_again(&mut self, id: i64) -> Result<Option<Resent>> {
        self.send_again_at(id, None)
    }

    /// [`Tx::send_again`], as made at `at_ms` (without one, now).
    pub(crate) fn send_again_at(&mut self, id: i64, at_ms: Option<i64>) -> Result<Option<Resent>> {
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
        let body = pack(&steps, &slots, self.host_body_of_refused(&event_id)?.as_deref());
        self.exec("DELETE FROM refused WHERE id = ?1", [id])?;
        self.refusals_changed()?;
        let seq = self
            // The server was given it, and refused it.
            .put_in_line(&event_id, &body, at_ms, true)?
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "write {event_id} is both refused and in the line; it is left refused"
                ))
            })?;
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
        let mut delete = self.tx.prepare_cached(concat!(
            "DELETE FROM refused WHERE id IN (SELECT id FROM refused WHERE ",
            superseded!(),
            " ORDER BY id LIMIT ?1) RETURNING id, event_id, slot_count"
        ))?;
        let mut gone = delete
            .query_map([at_most], |r| Ok(Retired { id: r.get(0)?, event_id: r.get(1)?, slots: r.get(2)? }))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        gone.sort_unstable_by_key(|refusal| refusal.id);
        let count = gone.len();
        self.retired.append(&mut gone);
        Ok(count)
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
