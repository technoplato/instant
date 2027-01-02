//! A silent push note, handed to the client as the host was given it.
//!
//! ```text
//!   the host's push handler                        this crate
//!   ───────────────────────                        ────────────────────────
//!   apply_push_delta(payload) ──────────────────▶  on disk, in one transaction
//!     NewData · NoData · Failed    ◀─────────────  and in the open queries
//!     Duplicate · StaleWatermark
//!   signals.query_changed(7)       ◀─────────────  a query it changed rows of
//! ```
//!
//! What a note looks like, and what is taken in of it, is said in
//! [`instant_client::push`].

use instant_client::{PushMark, PushOutcome};

use crate::{store_error, FfiError, FfiStore};

/// What came of a push note. A system that asks how its background time was
/// spent is told *new data* for `NewData`, *failed* for `Failed`, and *no
/// data* for the rest.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum FfiPushOutcome {
    /// It changed this many rows, on disk and wherever they are shown.
    NewData { entity_count: u64 },
    /// It carries no change: another kind of note.
    NoData,
    /// It was taken in before, by its name or its sender's number.
    Duplicate,
    /// What is here of every row it names is newer.
    StaleWatermark,
    /// It does not read, or the store did not take it. Nothing is changed.
    Failed { reason: String },
}

impl From<PushOutcome> for FfiPushOutcome {
    fn from(outcome: PushOutcome) -> FfiPushOutcome {
        match outcome {
            PushOutcome::NewData { entity_count } => FfiPushOutcome::NewData { entity_count: entity_count as u64 },
            PushOutcome::NoData => FfiPushOutcome::NoData,
            PushOutcome::Duplicate => FfiPushOutcome::Duplicate,
            PushOutcome::StaleWatermark => FfiPushOutcome::StaleWatermark,
            PushOutcome::Failed { reason } => FfiPushOutcome::Failed { reason },
        }
    }
}

/// What is kept of a row that a note named.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiPushMark {
    pub entity: String,
    pub id: String,
    /// As of when the newest note about it was, in milliseconds since 1970.
    pub updated_at_ms: i64,
    pub tx_id: Option<String>,
    /// A note filled fields of it, and no answer has named it since.
    pub is_push_hydrated: bool,
    /// A note said that it changed without saying how: ask the server for it.
    pub needs_full_hydration: bool,
    /// A note said that it is gone, and no answer has named it since.
    pub is_deleted: bool,
    pub applied_at_ms: i64,
}

impl From<PushMark> for FfiPushMark {
    fn from(mark: PushMark) -> FfiPushMark {
        FfiPushMark {
            entity: mark.entity,
            id: mark.id,
            updated_at_ms: mark.updated_at_ms,
            tx_id: mark.tx_id,
            is_push_hydrated: mark.is_push_hydrated,
            needs_full_hydration: mark.needs_full_hydration,
            is_deleted: mark.is_deleted,
            applied_at_ms: mark.applied_at_ms,
        }
    }
}

#[uniffi::export]
impl FfiStore {
    /// Take in a push note: `payload` is its JSON, whole, as it was
    /// delivered. `received_at_ms` is when it was, in milliseconds since
    /// 1970; the store's clock says so otherwise.
    ///
    /// It needs the attributes an earlier session left in the store, and no
    /// connection. When this returns the change is on disk, and every query
    /// that shows it is ready to be pulled, or nothing is changed. The host
    /// hears of each such query with `query_changed`.
    ///
    /// It fails only where every call does: on a closed store, and inside a
    /// signal. What is wrong with a note is its outcome.
    #[uniffi::method(default(received_at_ms = None))]
    pub fn apply_push_delta(&self, payload: &[u8], received_at_ms: Option<i64>) -> Result<FfiPushOutcome, FfiError> {
        self.called();
        self.counters.bytes_in.fetch_add(payload.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let before = self.versions();
        let outcome = self.block(self.reactor.apply_push_delta(payload, received_at_ms))?;
        // Looked at here, so that a pull finds it; the subscription's own task
        // then has nothing to tell.
        let changed = self.shown_since(&before);
        let signals = self.signals.clone();
        self.spawn(async move { changed.into_iter().for_each(|number| signals.out().query_changed(number)) });
        Ok(outcome.into())
    }

    /// What is kept of each row that a note named: which were filled by a
    /// part only, and which are to be asked for.
    pub fn push_marks(&self) -> Result<Vec<FfiPushMark>, FfiError> {
        self.called();
        let marks = self.block(self.reactor.push_marks())?.map_err(store_error)?;
        Ok(marks.into_iter().map(Into::into).collect())
    }
}
