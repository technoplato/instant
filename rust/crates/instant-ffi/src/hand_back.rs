//! The way back to a Swift client's store: what the store made from it holds
//! beyond it ([`instant_client::persist::HandBack`]), for the Swift client
//! to put into its own file.
//!
//! ```text
//!   hand_back(swift, rust) ─▶ None      nothing to take back
//!                          ─▶ FfiHandBack
//!        about, local_ids, writes ─▶ first, before the host's first screen
//!        named(ids)               ─▶ the rows its writes need, as they are made
//!        rows, gone, files        ─▶ the rest behind it, a part at a time
//! ```

use std::sync::{Arc, Mutex, MutexGuard};

use instant_client::persist::{HandBack, HandedWrite, Stands};
use instant_client::ConnectionConfig;
use instant_core::compact::Eid;

use crate::{store_error, wire, FfiError, FfiFile, FfiRefusedWrite, FfiWriteBody};

/// Which copy a store is, and who is signed in there.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiHandedBack {
    /// When the copy was made: the name of it. The Swift client writes it
    /// into its own file, under [`taking_back_key`], before it changes
    /// anything there, and removes it once all is in.
    pub migrated_at_ms: i64,
    /// The Swift client wrote that before, and did not finish.
    pub begun: bool,
    /// The user the store keeps, as [`crate::FfiStore::stored_user`] gives it.
    pub user_json: Option<String>,
    /// The Swift file's sign-in came with the copy. With no user now, they
    /// signed out since.
    pub signed_in_at_copy: bool,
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
/// client says that it is taking a store back ([`FfiHandedBack::migrated_at_ms`]).
#[uniffi::export]
pub fn taking_back_key() -> String {
    instant_client::persist::TAKING_BACK.to_owned()
}

/// Open the store at `rust_path` for what it holds beyond the Swift file at
/// `swift_path`. `None` when there is nothing to take back: no store is
/// there, it was not made from a Swift file, or the Swift client used that
/// file on its own since.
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
            migrated_at_ms: store.copy.migrated_at_ms,
            begun: store.begun,
            user_json: store.user().map_err(store_error)?,
            signed_in_at_copy: store.copy.signed_in,
        })
    }

    /// Every id this device gave a name, by name.
    pub fn local_ids(&self) -> Result<std::collections::HashMap<String, String>, FfiError> {
        Ok(self.store().local_ids().map_err(store_error)?.into_iter().collect())
    }

    /// The writes that are not as the Swift file holds them: those that
    /// wait, in the order they are to be sent in, then the refused ones,
    /// then those that are settled.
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

    /// Of `ids`, the entities that came or changed since the copy, as
    /// `IDR1`; those that went are listed after them. One that is as the
    /// Swift file holds it is in neither.
    pub fn named(&self, ids: Vec<String>) -> Result<Vec<u8>, FfiError> {
        let ids: Vec<Eid> = ids.iter().map(|id| Eid::of(id)).collect();
        let rows = self.store().named(&ids).map_err(store_error)?;
        let mut out = Vec::new();
        wire::encode_device_rows(&rows, &mut out);
        Ok(out)
    }

    /// The entities the Swift file holds that went since.
    pub fn gone(&self) -> Result<Vec<String>, FfiError> {
        Ok(self.store().gone().map_err(store_error)?.iter().filter_map(Eid::to_text).collect())
    }

    /// The records of stored files that are not as the Swift file holds
    /// them: `records` of its records are read, from where the call that
    /// gave `after` stopped.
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
        }
    }
}
