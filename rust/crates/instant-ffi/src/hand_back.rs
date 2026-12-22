//! The way back to a Swift client's store: what the store made from it holds
//! beyond it ([`instant_client::persist::HandBack`]), for the Swift client
//! to put into its own file.
//!
//! ```text
//!   hand_back(swift, rust) ─▶ None      nothing to take back
//!                          ─▶ FfiHandBack
//!        about, local_ids, attributes, writes ─▶ what is not a row
//!        touched, entities(ids)               ─▶ the rows its writes stand on
//!        rows, gone, files                    ─▶ the rest, a part at a time
//!        answers, answer_rows(key)            ─▶ what it shows at a launch
//! ```

use std::sync::{Arc, Mutex, MutexGuard};

use instant_client::persist::{HandBack, HandedAnswer, HandedWrite, Stands};
use instant_client::ConnectionConfig;
use instant_core::compact::Eid;

use crate::{declared_catalog, store_error, wire, FfiError, FfiFile, FfiRefusedWrite, FfiWriteBody};

/// Which copy a store is, and who is signed in there.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedBack {
    /// What the Swift client writes into its own file, under
    /// [`taking_back_key`], before it changes anything there.
    pub mark: String,
    /// What it puts in the place of that, in the transaction that puts the
    /// rest in.
    pub taken: String,
    /// The Swift client wrote the mark before, and did not finish.
    pub begun: bool,
    /// There is no Swift file: all the store holds is handed back.
    pub all: bool,
    /// The user the store keeps, as [`crate::FfiStore::stored_user`] gives it.
    pub user_json: Option<String>,
    /// The Swift file's sign-in came with the copy. With no user now, they
    /// signed out since.
    pub signed_in_at_copy: bool,
}

/// A query the store keeps the last answer to.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedAnswer {
    /// What [`FfiHandBack::answer_rows`] is asked with.
    pub key: String,
    /// The query, as JSON text.
    pub query: String,
    /// When the answer came, or was last asked for.
    pub used_at_ms: i64,
    /// What the server said of its pages, as JSON text.
    pub page_info: Option<String>,
}

/// Where a write stands that is not as the Swift file holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiStands {
    /// In the line, to be sent or answered.
    Waiting,
    /// The server refused it ([`FfiHandBack::refusal`]).
    Refused,
    /// The server took it, or the device let go of it. The rows say which.
    Settled,
}

/// A write that is not as the Swift file holds it.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedWrite {
    pub mutation_id: String,
    /// How that file holds it: `pending`, `failed` or `quarantined`. `None`
    /// for one made since.
    pub held_as: Option<String>,
    pub stands: FfiStands,
    /// When it was made; 0 for a settled one.
    pub created_at_ms: i64,
    /// A server may have been given it.
    pub offered: bool,
    /// What was done with one the Swift client had set aside: `sent-again`,
    /// `completed` or `discarded`.
    pub resolution: Option<String>,
}

/// A part of the entities that came or changed since the copy.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedRows {
    /// The entities, whole, as `IDR1`.
    pub rows: Vec<u8>,
    /// What the next call is to be given; `None` when nothing is left.
    pub before: Option<i64>,
}

/// A part of the records of stored files that are not as the Swift file
/// holds them.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedFiles {
    pub changed: Vec<FfiFile>,
    /// Ids of files that file has a record of and the device let go of.
    pub gone: Vec<String>,
    /// What the next call is to be given; `None` when nothing is left.
    pub after: Option<String>,
}

/// A store made from a Swift file, open for what it holds beyond that file.
/// It has no client on it and is not written.
#[derive(uniffi::Object)]
pub struct FfiHandBack {
    app_id: String,
    inner: Mutex<HandBack>,
}

/// The key of the Swift file's `instant_sync_metadata` under which the Swift
/// client says that it is taking a store back ([`FfiHandedBack::mark`]).
#[uniffi::export]
pub fn taking_back_key() -> String {
    instant_client::persist::TAKING_BACK.to_owned()
}

/// Open the store at `rust_path` for what it holds beyond the Swift file at
/// `swift_path`, or for all it holds when that file is not there. `None` when
/// there is nothing to take back: no store is there, or the Swift client used
/// its file on its own since the store was made from it, or has one the store
/// was not made from.
///
/// Call it before the Swift client opens its file: opening may change what
/// says that the file is as it was copied.
#[uniffi::export]
pub fn hand_back(
    swift_path: String,
    rust_path: String,
    app_id: String,
    ws_uri: String,
) -> Result<Option<Arc<FfiHandBack>>, FfiError> {
    let origin = ConnectionConfig::anonymous(&app_id).with_ws_uri(&ws_uri).api_uri();
    let found = HandBack::open(&swift_path, &rust_path, &app_id, &origin).map_err(store_error)?;
    Ok(found.map(|inner| Arc::new(FfiHandBack { app_id, inner: Mutex::new(inner) })))
}

impl FfiHandBack {
    fn store(&self) -> MutexGuard<'_, HandBack> {
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[uniffi::export]
impl FfiHandBack {
    pub fn about(&self) -> Result<FfiHandedBack, FfiError> {
        let mut store = self.store();
        Ok(FfiHandedBack {
            mark: store.mark.clone(),
            taken: store.taken(),
            begun: store.begun,
            all: store.all(),
            user_json: store.user().map_err(store_error)?,
            signed_in_at_copy: store.copy.as_ref().is_some_and(|copy| copy.signed_in),
        })
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&self) -> Result<std::collections::HashMap<String, String>, FfiError> {
        Ok(self.store().local_ids().map_err(store_error)?.into_iter().collect())
    }

    /// The server's attributes, each as it states one, as JSON text.
    pub fn attributes(&self) -> Result<Vec<String>, FfiError> {
        self.store().attributes().map_err(store_error)
    }

    /// The writes that are not as the Swift file holds them: those that
    /// wait, in the order they are to be sent in, then the refused ones,
    /// then those that are settled. One that waits here as it does there is
    /// told when a server may have been given it.
    pub fn writes(&self) -> Result<Vec<FfiHandedWrite>, FfiError> {
        let writes = self.store().writes().map_err(store_error)?;
        Ok(writes.into_iter().map(FfiHandedWrite::from).collect())
    }

    /// A write that waits or was refused, as its host made it. `None` for
    /// any other.
    pub fn write_body(&self, mutation_id: String) -> Result<Option<FfiWriteBody>, FfiError> {
        let held = self.store().write(&mutation_id).map_err(store_error)?;
        Ok(held.map(FfiWriteBody::from))
    }

    /// What the server said to a write it refused.
    pub fn refusal(&self, mutation_id: String) -> Result<Option<FfiRefusedWrite>, FfiError> {
        Ok(self.store().refusal(&mutation_id).map_err(store_error)?.map(FfiRefusedWrite::from))
    }

    /// The entities that came or changed since the copy, the newest first:
    /// about `facts` facts of them, from where the call that gave `before`
    /// stopped.
    pub fn rows(&self, before: Option<i64>, facts: u32) -> Result<FfiHandedRows, FfiError> {
        let (rows, before) = self.store().rows(before, facts as usize).map_err(store_error)?;
        let mut out = Vec::new();
        wire::encode_device_rows(&rows, &mut out);
        Ok(FfiHandedRows { rows: out, before })
    }

    /// Every entity a waiting write touches, made since the copy or before.
    /// What a delete takes with it is found by the links the server states,
    /// or while the store knows none, by those of `declared_attributes`
    /// ([`crate::FfiOpenOptions::declared_attrs`]).
    pub fn touched(&self, declared_attrs: Option<String>) -> Result<Vec<String>, FfiError> {
        let declared = declared_catalog(declared_attrs.as_deref())?.unwrap_or_default();
        Ok(self.store().touched(declared).map_err(store_error)?.iter().filter_map(Eid::to_text).collect())
    }

    /// The entities `ids` name, changed or not, as `IDR1`, each as the server
    /// left it: no waiting write is laid over it, not one the Swift file has
    /// in its rows either. Those there is nothing of are listed after them.
    pub fn entities(&self, ids: Vec<String>) -> Result<Vec<u8>, FfiError> {
        let ids: Vec<Eid> = ids.iter().map(|id| Eid::of(id)).collect();
        let rows = self.store().entities(&ids).map_err(store_error)?;
        let mut out = Vec::new();
        wire::encode_device_rows(&rows, &mut out);
        Ok(out)
    }

    /// Every query the store keeps the last answer to, the one used last
    /// first. Each came since the copy, which brings none.
    pub fn answers(&self) -> Result<Vec<FfiHandedAnswer>, FfiError> {
        let answers = self.store().answers().map_err(store_error)?;
        Ok(answers.into_iter().map(FfiHandedAnswer::from).collect())
    }

    /// What the last answer kept under `key` states of each entity in it, as
    /// `IDR1`: no waiting write is laid over it. `None` when none is kept, or
    /// it does not read.
    pub fn answer_rows(&self, key: String) -> Result<Option<Vec<u8>>, FfiError> {
        let rows = self.store().answer(&key).map_err(store_error)?;
        Ok(rows.map(|rows| {
            let mut out = Vec::new();
            wire::encode_device_rows(&rows, &mut out);
            out
        }))
    }

    /// The entities the Swift file holds that went since.
    pub fn gone(&self) -> Result<Vec<String>, FfiError> {
        Ok(self.store().gone().map_err(store_error)?.iter().filter_map(Eid::to_text).collect())
    }

    /// The records of stored files that are not as the Swift file holds
    /// them: `records` of them, from where the call that gave `after`
    /// stopped. The first call names those the device let go of too.
    pub fn files(&self, after: Option<String>, records: u32) -> Result<FfiHandedFiles, FfiError> {
        let handed =
            self.store().files(&self.app_id, after.as_deref(), records as usize).map_err(store_error)?;
        Ok(FfiHandedFiles {
            changed: handed.changed.into_iter().map(FfiFile::from).collect(),
            gone: handed.gone,
            after: handed.after,
        })
    }
}

impl From<HandedAnswer> for FfiHandedAnswer {
    fn from(answer: HandedAnswer) -> FfiHandedAnswer {
        FfiHandedAnswer {
            key: answer.key,
            query: answer.query,
            used_at_ms: answer.used_at_ms,
            page_info: answer.page_info,
        }
    }
}

impl From<HandedWrite> for FfiHandedWrite {
    fn from(write: HandedWrite) -> FfiHandedWrite {
        FfiHandedWrite {
            mutation_id: write.event_id,
            held_as: write.held_as,
            stands: match write.stands {
                Stands::Waiting => FfiStands::Waiting,
                Stands::Refused => FfiStands::Refused,
                Stands::Settled => FfiStands::Settled,
            },
            created_at_ms: write.created_at_ms,
            offered: write.offered,
            resolution: write.resolution,
        }
    }
}
