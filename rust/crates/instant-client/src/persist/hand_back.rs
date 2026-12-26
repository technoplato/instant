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
//! It costs a store that is never handed back next to nothing: a row, and the
//! record of a stored file, carries a mark once it is not as the Swift file
//! held it, in the write that changes it. A write is told from the copy's own
//! record of every write it read.
//!
//! What came of a write the server answered is in the rows, and so is what a
//! deleted entity left behind: a host that puts every row in, and lets go of
//! every write that is settled, holds what this store holds.
//!
//! What the Swift client shows at a launch is the last answer to each of the
//! queries it was asked last, so the last answers that came since are handed
//! over too. Those the copy brought are here by the names of what they held
//! ([`super::older_answers`]), and the Swift file has them whole.
//!
//! A device that never had a Swift file, or has it no more, or has one the
//! Swift client was ended right after making, hands back all its store holds.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{Eid, SVal};

use super::codec::{decode_eid, read_datoms, AttrId};
use super::device::{sort, Fact, Rows};
use super::files::FileRecord;
use super::laid::{Laid, Wait, Waiting};
use super::migrate_swift::{taken, Copy, Since, ALL_OF_IT};
use super::older_answers::IS_WHOLE;
use super::{
    read_steps, HeldWrite, OpenOptions, RefusedSummary, Result, Store, SwiftMigration, Tx, WriteAnswer, WriteState,
};
use crate::reactor::core_steps;

/// A store, open for what it holds beyond the Swift file it was made from.
pub struct HandBack {
    store: Store,
    /// The receipt of the copy that made the store. `None` when no Swift
    /// file is there, or this store was not made from one: all it holds is
    /// handed back.
    pub copy: Option<SwiftMigration>,
    /// What the Swift client writes into its own file, under
    /// [`super::TAKING_BACK`], before it changes anything there.
    pub mark: String,
    /// The Swift client began to take this back before, and did not finish.
    pub begun: bool,
    /// What each attribute is called, by the server's id of it.
    names: Option<Arc<HashMap<String, Arc<str>>>>,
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
    /// What was done with one the Swift client had set aside: `sent-again`,
    /// `completed` or `discarded`.
    pub resolution: Option<String>,
}

/// A query the store keeps the last answer to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandedAnswer {
    /// What [`HandBack::answer`] is asked with.
    pub key: String,
    /// The query, as JSON text.
    pub query: String,
    /// When the answer came, or was last asked for.
    pub used_at_ms: i64,
    /// What the server said of its pages, as JSON text.
    pub page_info: Option<String>,
}

/// The records of stored files that are not as the Swift file holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandedFiles {
    pub changed: Vec<FileRecord>,
    /// Ids of files the device let go of.
    pub gone: Vec<String>,
    /// What the next call is to be given; `None` when nothing is left.
    pub after: Option<String>,
}

impl HandBack {
    /// Open the store at `rust_db` for what it holds beyond `swift_db`.
    ///
    /// `None` when there is nothing to take back: no store is there, or the
    /// Swift client used its file on its own since the store was made, or
    /// has a file the store was not made from. What a store holds then stays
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
        let all = match since {
            Since::TakenBack | Since::MovedOn => return Ok(None),
            Since::TakingBack { all } => all,
            Since::Nothing => true,
            Since::NeverRead => return Ok(None),
            Since::AsCopied => false,
        };
        if all && !copy.holds_anything()? {
            return Ok(None);
        }
        let Copy { store, receipt } = copy;
        store.close().map_err(|(_, why)| why)?;
        let copy = receipt.filter(|_| !all);
        Ok(Some(HandBack {
            store: Store::open(rust_db, OpenOptions::default())?,
            mark: copy.as_ref().map_or_else(|| ALL_OF_IT.to_string(), |copy| copy.migrated_at_ms.to_string()),
            copy,
            begun: matches!(since, Since::TakingBack { .. }),
            names: None,
        }))
    }

    /// What the Swift client puts in the place of [`HandBack::mark`], in the
    /// transaction that puts the rest in: the file is the newer of the two.
    pub fn taken(&self) -> String {
        taken(&self.mark)
    }

    /// Whether all the store holds is handed back: there is no Swift file.
    pub fn all(&self) -> bool {
        self.copy.is_none()
    }

    /// The user the store keeps, as JSON text. With none here and one in the
    /// Swift file ([`SwiftMigration::signed_in`]), they signed out since.
    pub fn user(&mut self) -> Result<Option<String>> {
        self.store.read(|tx| tx.load_user())
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&mut self) -> Result<Vec<(String, String)>> {
        self.store.read(|tx| tx.local_ids())
    }

    /// The server's attributes, each as it states one, as JSON text.
    pub fn attributes(&mut self) -> Result<Vec<String>> {
        self.store.read(|tx| tx.load_attrs())
    }

    /// The writes that are not as the Swift file holds them: those that wait,
    /// in the order of the line, then the refused ones in the order they were
    /// refused, then those that are settled. One that waits here as it does
    /// there is told when a server may have been given it.
    pub fn writes(&mut self) -> Result<Vec<HandedWrite>> {
        let all = self.all();
        self.store.read(|tx| {
            let held = "SELECT event_id, CASE landed WHEN 'quarantined' THEN landed ELSE status END
                          FROM migrated_writes WHERE landed IN ('outbox', 'refused', 'quarantined')";
            let held = if all { Vec::new() } else { tx.pairs(held)? };
            let mut held: HashMap<String, String> = held.into_iter().collect();
            let mut resolved: HashMap<String, String> = tx
                .pairs("SELECT event_id, resolution FROM quarantined WHERE resolution IS NOT NULL")?
                .into_iter()
                .collect();
            let mut writes = tx.waiting_heads()?;
            writes.extend(tx.refused_heads()?);
            writes.retain_mut(|write| {
                write.held_as = held.remove(&write.event_id);
                write.resolution = resolved.remove(&write.event_id);
                match write.stands {
                    Stands::Refused => write.held_as.as_deref() != Some("failed"),
                    _ => write.held_as.as_deref() != Some("pending") || write.offered,
                }
            });
            // One held aside is settled only when that was written down.
            held.retain(|event_id, held_as| held_as != "quarantined" || resolved.contains_key(event_id));
            let settled = held.into_iter().map(|(event_id, held_as)| HandedWrite {
                resolution: resolved.remove(&event_id),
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

    /// A write that waits or was refused, as its host made it. Not one the
    /// server took, though the store may still hold it: what came of it is in
    /// the rows, and nobody is to lay it over them again.
    pub fn write(&mut self, event_id: &str) -> Result<Option<HeldWrite>> {
        let held = self.store.read(|tx| tx.held_write(event_id))?;
        Ok(held.filter(|write| !matches!(write.answer, Some(WriteAnswer::Accepted { .. }))))
    }

    /// What the server said to a write it refused.
    pub fn refusal(&mut self, event_id: &str) -> Result<Option<RefusedSummary>> {
        self.store.read(|tx| tx.refusal(event_id))
    }

    /// The entities that came or changed since the copy, the newest first:
    /// from after what `before` names, about `facts` facts of them. With
    /// them, what the next call is to be given, when any may be left.
    pub fn rows(&mut self, before: Option<i64>, facts: usize) -> Result<(Rows, Option<i64>)> {
        let all = self.all();
        self.store.read(|tx| tx.device_since_the_copy(all, before, facts))
    }

    /// Every entity a waiting write touches, made since the copy or before:
    /// what a delete takes with it is found by the server's links, or while
    /// the store knows none, by those of `declared`, the host's own.
    ///
    /// The Swift client lays the whole line over these, as
    /// [`HandBack::entities`] gives them.
    pub fn touched(&mut self, declared: Vec<InstantDBAttr>) -> Result<Vec<Eid>> {
        self.store.read(|tx| {
            let stated = tx.load_attrs()?;
            let mut attrs: Vec<InstantDBAttr> =
                stated.iter().filter_map(|json| serde_json::from_str(json).ok()).collect();
            if attrs.is_empty() {
                attrs = declared;
            }
            let attrs = AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None);
            let line = tx.load_outbox()?;
            let writes: Vec<Wait> = line
                .iter()
                .filter(|write| write.state == WriteState::Pending)
                .filter_map(|write| Some(Wait::of(core_steps(&read_steps(&write.steps)?), write.created_at_ms)))
                .collect();
            // Whatever they name, though the catalog may not know as what.
            let named = writes.iter().flat_map(|write| write.steps.iter()).filter_map(|step| step.get(1)?.as_str());
            let named: Vec<Eid> = named.map(Eid::of).collect();
            let mut laid = Laid::default();
            laid.follow(tx, &Arc::new(Waiting { attrs, writes }))?;
            let mut seen: HashSet<Eid> = HashSet::new();
            Ok(named.into_iter().chain(laid.touched()).filter(|id| seen.insert(id.clone())).collect())
        })
    }

    /// The entities `ids` name, changed or not, each as the server left it:
    /// no waiting write is laid over it, not one the Swift file has in its
    /// rows either. Those there is nothing of are the ones that went.
    pub fn entities(&mut self, ids: &[Eid]) -> Result<Rows> {
        self.store.read(|tx| tx.device_bare(ids))
    }

    /// The entities the Swift file holds that went since.
    pub fn gone(&mut self) -> Result<Vec<Eid>> {
        if self.all() {
            return Ok(Vec::new());
        }
        self.store.read(|tx| tx.device_gone_since_the_copy())
    }

    /// Every query the store keeps an answer to that came since the copy, the
    /// one used last first. One that was answered with a number (a count) is
    /// not among them: the Swift client keeps none.
    pub fn answers(&mut self) -> Result<Vec<HandedAnswer>> {
        self.store.read(|tx| {
            let mut read = tx.tx.prepare(&format!(
                "SELECT hash, query, used_at_ms, page_info FROM queries
                  WHERE aggregate IS NULL AND {IS_WHOLE} ORDER BY used_at_ms DESC, q_id DESC",
            ))?;
            let answers = read
                .query_map((), |r| {
                    Ok(HandedAnswer { key: r.get(0)?, query: r.get(1)?, used_at_ms: r.get(2)?, page_info: r.get(3)? })
                })?
                .collect::<rusqlite::Result<_>>()?;
            Ok(answers)
        })
    }

    /// What the last answer kept under `key` states of each entity in it: no
    /// waiting write is laid over it. A fact of an attribute the server has
    /// no more is left out, as a client that shows the answer leaves it out.
    /// `None` when none is kept, or it does not read.
    pub fn answer(&mut self, key: &str) -> Result<Option<Rows>> {
        let names = self.names()?;
        self.store.read(|tx| {
            let Some((_, held)) = tx.load_query(key)? else { return Ok(None) };
            let mut rows = Rows::default();
            for (e, data) in held.iter() {
                let mut facts = Vec::new();
                let read = read_datoms(data, |attr, value, time| {
                    let name = match attr {
                        AttrId::Uuid(id) => names.get(&id.to_string()),
                        AttrId::Text(id) => names.get(id),
                    };
                    let time = if let SVal::Int(at) = time { at } else { 0 };
                    facts.extend(name.map(|attr| Fact { attr: attr.clone(), value, time }));
                });
                let Some((id, ())) = decode_eid(e).zip(read) else { return Ok(None) };
                sort(&mut facts);
                rows.entities.push((id, Arc::new(facts)));
            }
            Ok(Some(rows))
        })
    }

    fn names(&mut self) -> Result<Arc<HashMap<String, Arc<str>>>> {
        if let Some(names) = &self.names {
            return Ok(names.clone());
        }
        let named = self.attributes()?.into_iter().filter_map(|json| {
            let attr: serde_json::Value = serde_json::from_str(&json).ok()?;
            let part = |at: usize| attr["forward-identity"][at].as_str();
            Some((attr["id"].as_str()?.to_string(), Arc::from(format!("{}/{}", part(1)?, part(2)?))))
        });
        let names: Arc<HashMap<String, Arc<str>>> = Arc::new(named.collect());
        Ok(self.names.insert(names).clone())
    }

    /// The records of an app's stored files that are not as the Swift file
    /// holds them: `records` of them, from after the file `after` on. The
    /// first call names those the device let go of too.
    pub fn files(&mut self, app_id: &str, after: Option<&str>, records: usize) -> Result<HandedFiles> {
        let all = self.all();
        self.store.read(|tx| {
            let changed = tx.files_since_the_copy(app_id, all, after.unwrap_or_default(), records)?;
            let first = after.is_none() && !all;
            Ok(HandedFiles {
                gone: if first { tx.files_gone_since_the_copy(app_id)? } else { Vec::new() },
                after: changed.last().filter(|_| changed.len() == records).map(|file| file.id.clone()),
                changed,
            })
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
                    resolution: None,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(heads)
    }

    fn waiting_heads(&self) -> Result<Vec<HandedWrite>> {
        let mut read = self.tx.prepare(
            "SELECT event_id, created_at_ms, offered OR seq <= (SELECT value FROM counters WHERE name = 'offered')
               FROM main.outbox WHERE state = 'pending' ORDER BY created_at_ms, seq",
        )?;
        let heads = read
            .query_map((), |r| {
                Ok(HandedWrite {
                    event_id: r.get(0)?,
                    held_as: None,
                    stands: Stands::Waiting,
                    created_at_ms: r.get(1)?,
                    offered: r.get(2)?,
                    resolution: None,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(heads)
    }
}
