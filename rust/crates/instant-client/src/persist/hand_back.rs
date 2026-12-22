//! The way back: what a store made from a Swift file holds beyond it.
//!
//! ```text
//!   the Swift file ─── copy ───▶ this store ─── used ───▶ writes, rows, a sign-in of its own
//!         ▲                                                          │
//!         └──────── taken back by the Swift client ◀─────────────────┘  read here
//! ```
//!
//! The copy leaves the Swift file as it was ([`super::migrate_swift`]), so a
//! host goes back to the Swift client by opening it again. What this device
//! did since is only here: a write nobody has answered, a row the server
//! sent, a sign-out. [`HandBack`] reads that and nothing else, and the Swift
//! client puts it into its own file by its own rules: only it knows how one
//! of its writes is laid over its rows.
//!
//! It costs a store that is never handed back next to nothing. A row carries
//! a mark once it is not as the Swift file held it, in the write that changes
//! it. A write is told from the copy's own record of every write it read. The
//! records of stored files are compared with the Swift file's, key by key.
//!
//! What came of a write the server answered is in the rows, and so is what a
//! deleted entity left behind: a host that puts every row in, and lets go of
//! every write that is settled, holds what this store holds.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use instant_core::compact::Eid;
use rusqlite::params;

use super::device::Rows;
use super::files::{FileKey, FileRecord};
use super::migrate_swift::{Copy, Since};
use super::older_rows::Source;
use super::{HeldWrite, OpenOptions, RefusedSummary, Result, Store, SwiftMigration, Tx};

/// A store made from a Swift file, open for what it holds beyond that file.
pub struct HandBack {
    store: Store,
    swift: Source,
    /// The receipt of the copy that made the store.
    pub copy: SwiftMigration,
    /// The Swift client began to take this back before, and did not finish.
    pub begun: bool,
}

/// Where a write stands that is not as the Swift file holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stands {
    /// In the line, to be sent or answered.
    Waiting,
    /// The server refused it.
    Refused,
    /// The server took it, or the device let go of it. The rows say which.
    Settled,
}

/// A write that is not as the Swift file holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandedWrite {
    pub event_id: String,
    /// How that file holds it: `pending`, `failed` or `quarantined`. `None`
    /// for one made since.
    pub held_as: Option<String>,
    pub stands: Stands,
    pub created_at_ms: i64,
    /// A server may have been given it.
    pub offered: bool,
}

/// The records of stored files that are not as the Swift file holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandedFiles {
    pub changed: Vec<FileRecord>,
    /// Ids of files that file has a record of and the device let go of.
    pub gone: Vec<String>,
    /// The last id read; `None` when nothing is left after it.
    pub after: Option<String>,
}

impl HandBack {
    /// Open the store at `rust_db` for what it holds beyond `swift_db`.
    ///
    /// `None` when there is nothing to take back: no store is there, it was
    /// not made from a Swift file, or the Swift client used that file on its
    /// own since. What a store holds is then older than the file, and stays
    /// where it is.
    pub fn open(
        swift_db: impl AsRef<Path>,
        rust_db: impl AsRef<Path>,
        app_id: &str,
        origin: &str,
    ) -> Result<Option<HandBack>> {
        let (swift_db, rust_db) = (swift_db.as_ref(), rust_db.as_ref());
        let Some(copy) = Copy::of(rust_db)? else { return Ok(None) };
        super::bound_to(&copy.store, app_id, origin)?;
        let since = copy.since(swift_db)?;
        if since == Since::MovedOn || !swift_db.exists() {
            return Ok(None);
        }
        let Copy { store, receipt } = copy;
        store.close().map_err(|(_, why)| why)?;
        Ok(Some(HandBack {
            store: Store::open(rust_db, OpenOptions::default())?,
            swift: Source::open(swift_db)?,
            copy: receipt,
            begun: since == Since::TakingBack,
        }))
    }

    /// The user the store keeps, as JSON text. With none here and one in the
    /// copy ([`SwiftMigration::signed_in`]), they signed out since.
    pub fn user(&mut self) -> Result<Option<String>> {
        self.store.read(|tx| tx.load_user())
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&mut self) -> Result<Vec<(String, String)>> {
        self.store.read(|tx| tx.pairs("SELECT name, id FROM local_ids ORDER BY name"))
    }

    /// The writes that are not as the Swift file holds them: those that wait,
    /// in the order of the line, then the refused ones in the order they were
    /// refused, then those that are settled.
    pub fn writes(&mut self) -> Result<Vec<HandedWrite>> {
        self.store.read(|tx| {
            let mut held: HashMap<String, String> = tx
                .pairs(
                    "SELECT event_id, CASE landed WHEN 'quarantined' THEN landed ELSE status END
                       FROM migrated_writes WHERE landed IN ('outbox', 'refused', 'quarantined')",
                )?
                .into_iter()
                .collect();
            let mut writes = tx.waiting_heads()?;
            writes.extend(tx.refused_heads()?);
            writes.retain_mut(|write| {
                write.held_as = held.remove(&write.event_id);
                match write.stands {
                    Stands::Refused => write.held_as.as_deref() != Some("failed"),
                    _ => write.held_as.as_deref() != Some("pending"),
                }
            });
            // One held aside is settled only when that was written down.
            for (event_id, _) in tx.pairs("SELECT event_id, reason FROM quarantined WHERE resolution IS NULL")? {
                held.remove(&event_id);
            }
            let settled = held.into_iter().map(|(event_id, held_as)| HandedWrite {
                event_id,
                held_as: Some(held_as),
                stands: Stands::Settled,
                created_at_ms: 0,
                offered: true,
            });
            let mut settled: Vec<HandedWrite> = settled.collect();
            settled.sort_by(|a, b| a.event_id.cmp(&b.event_id));
            writes.extend(settled);
            Ok(writes)
        })
    }

    /// A write that waits or was refused, as its host made it.
    pub fn write(&mut self, event_id: &str) -> Result<Option<HeldWrite>> {
        self.store.read(|tx| tx.held_write(event_id))
    }

    /// What the server said to a write it refused.
    pub fn refusal(&mut self, event_id: &str) -> Result<Option<RefusedSummary>> {
        self.store.read(|tx| tx.refusal(event_id))
    }

    /// The entities that came or changed since the copy, the newest first:
    /// from after what `before` names, about `facts` facts of them. With
    /// them, what the next call is to be given, when any may be left.
    ///
    /// The first call goes over every row the store has once, reading: a
    /// host does it behind its first screen.
    pub fn rows(&mut self, before: Option<i64>, facts: usize) -> Result<(Rows, Option<i64>)> {
        self.store.read(|tx| tx.device_since_the_copy(before, facts))
    }

    /// Of `ids`, the entities that came or changed since the copy, and those
    /// that went. One that is as the Swift file holds it is in neither.
    pub fn named(&mut self, ids: &[Eid]) -> Result<Rows> {
        self.store.read(|tx| tx.device_named_since_the_copy(ids))
    }

    /// The entities the Swift file holds that went since.
    pub fn gone(&mut self) -> Result<Vec<Eid>> {
        self.store.read(|tx| tx.device_gone_since_the_copy())
    }

    /// The records of an app's stored files that are not as the Swift file
    /// holds them, from after the file `after` on: at most `records` records
    /// of that file are read.
    pub fn files(&mut self, app_id: &str, after: Option<&str>, records: usize) -> Result<HandedFiles> {
        let from: FileKey = (app_id.to_string(), after.unwrap_or_default().to_string());
        let turn = self.swift.by_ref().files_turn(Some(&from), records)?;
        let theirs: HashMap<String, FileRecord> = turn
            .records
            .into_iter()
            .filter(|file| file.app_id == app_id)
            .map(|file| (file.id.clone(), file))
            .collect();
        // Past this app's last record there is nothing of its to compare.
        let to = turn.last.filter(|(app, _)| !turn.done && app == app_id).map(|(_, id)| id);
        self.store.read(|tx| {
            let mut handed = HandedFiles { after: to.clone(), ..HandedFiles::default() };
            let mut ours: HashSet<String> = HashSet::new();
            for file in tx.files_between(app_id, &from.1, to.as_deref())? {
                ours.insert(file.id.clone());
                if theirs.get(&file.id) != Some(&file) {
                    handed.changed.push(file);
                }
            }
            // While the copy's records were still coming, one not here may
            // never have come.
            let copied_to = tx.older_files_place()?.map(|place| place.after.unwrap_or_default());
            for id in theirs.into_keys().filter(|id| !ours.contains(id)) {
                let came = copied_to.as_ref().is_none_or(|(app, last)| (app_id, &*id) <= (&**app, &**last));
                if came || tx.file_is_gone(app_id, &id)? {
                    handed.gone.push(id);
                }
            }
            handed.gone.sort_unstable();
            Ok(handed)
        })
    }
}

impl Tx<'_> {
    fn pairs(&self, sql: &str) -> Result<Vec<(String, String)>> {
        let mut read = self.tx.prepare(sql)?;
        let pairs = read.query_map((), |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        Ok(pairs)
    }

    fn refused_heads(&self) -> Result<Vec<HandedWrite>> {
        let mut read = self.tx.prepare("SELECT event_id, created_at_ms FROM refused ORDER BY id")?;
        let heads = read
            .query_map((), |r| {
                Ok(HandedWrite {
                    event_id: r.get(0)?,
                    held_as: None,
                    stands: Stands::Refused,
                    created_at_ms: r.get(1)?,
                    offered: true,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(heads)
    }

    fn waiting_heads(&self) -> Result<Vec<HandedWrite>> {
        let mut read = self.tx.prepare(
            "SELECT event_id, created_at_ms, offered OR seq <= (SELECT value FROM counters WHERE name = 'offered')
               FROM main.outbox WHERE state = 'pending' ORDER BY created_at_ms, event_id",
        )?;
        let heads = read
            .query_map((), |r| {
                Ok(HandedWrite {
                    event_id: r.get(0)?,
                    held_as: None,
                    stands: Stands::Waiting,
                    created_at_ms: r.get(1)?,
                    offered: r.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(heads)
    }

    fn file_is_gone(&self, app_id: &str, id: &str) -> Result<bool> {
        let gone = self.row(
            "SELECT 1 FROM files_gone WHERE app_id = ?1 AND file_id = ?2",
            params![app_id, id],
            |_| Ok(()),
        )?;
        Ok(gone.is_some())
    }
}
