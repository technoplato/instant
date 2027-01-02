//! The rows of a query as events: what came, what changed, what went.
//!
//! A host that keeps a list pulls patches ([`FfiStore::pull_patch`]): they
//! name rows by their place. A host that does something for each row that
//! comes or goes (an index, a notification, a cache) is told of the rows:
//!
//! ```text
//!   watch_rows(query, listener) ───────▶  number 9
//!   rows_changed(9, changes)    ◀───────  Added(row) · Changed(before, after)
//!                                         Deleted(before) · Invalid(id, reason)
//!   query_failed(9, failure)    ◀───────  the server failed it: every row stands
//!   unwatch_rows(9)             ───────▶
//! ```
//!
//! The rules are those of [`instant_client::rows`]. A write that the server
//! refuses is taken back by the reverse of each event it made; a new
//! connection adds no row again.

use std::sync::Arc;

use instant_client::{HeldRow, RowChange};
use tokio::sync::oneshot;

use crate::{lock, read_query, wire, FfiError, FfiQueryFailure, FfiStore};

/// One row of a watched query.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiRow {
    pub id: String,
    /// The row with its fields and what is nested under it, as `IRW1`
    /// ([`wire`]).
    pub bytes: Vec<u8>,
}

impl From<HeldRow> for FfiRow {
    fn from(row: HeldRow) -> FfiRow {
        FfiRow { id: row.id(), bytes: wire::encode_row(row.rows(), row.row()) }
    }
}

/// What happened to a row between two results of a watched query.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum FfiRowChange {
    /// The query shows a row that it did not. The first result adds every
    /// row it holds.
    Added { row: FfiRow },
    /// The row, or what is nested under it, reads differently.
    Changed { before: FfiRow, after: FfiRow },
    /// The query shows it no more: it was deleted, or meets the conditions
    /// no longer. It is as it was last handed over.
    Deleted { before: FfiRow },
    /// A field is not of the type that the server's catalog checks it by. The
    /// row is not handed over; one that was before is the host's still, until
    /// it is changed or deleted.
    Invalid { row_id: String, reason: String },
}

impl From<RowChange> for FfiRowChange {
    fn from(change: RowChange) -> FfiRowChange {
        match change {
            RowChange::Added(row) => FfiRowChange::Added { row: row.into() },
            RowChange::Changed { before, after } => {
                FfiRowChange::Changed { before: before.into(), after: after.into() }
            }
            RowChange::Deleted(row) => FfiRowChange::Deleted { before: row.into() },
            RowChange::Invalid { id, problems } => {
                let reasons: Vec<String> = problems.iter().map(ToString::to_string).collect();
                FfiRowChange::Invalid { row_id: id, reason: reasons.join("; ") }
            }
        }
    }
}

/// Who hears of a query's rows ([`FfiStore::watch_rows`]). Each call comes
/// from one of the client's threads, one at a time for a watch and in order,
/// and must return at once.
#[uniffi::export(foreign)]
pub trait FfiRowChangeListener: Send + Sync {
    /// What one result of the query did to its rows, all of it: additions and
    /// changes in the result's order, then deletions.
    fn rows_changed(&self, watch: u64, changes: Vec<FfiRowChange>);
    /// The server failed the query, and says why. Every row stands, and what
    /// this device writes still changes them. Told once for each failure.
    fn query_failed(&self, watch: u64, failure: FfiQueryFailure);
}

#[uniffi::export]
impl FfiStore {
    /// Tell `listener` of each row that comes into the result of a query,
    /// changes in it or leaves it. The query is InstaQL as JSON text, and asks
    /// for one namespace. Returns the watch's number at once.
    ///
    /// Results that come while the listener is at another are told as one:
    /// from the rows it was told of to those there are now.
    pub fn watch_rows(&self, query_json: String, listener: Arc<dyn FfiRowChangeListener>) -> Result<u64, FfiError> {
        self.called();
        self.alive()?;
        let (query, _) = read_query(&query_json)?;
        if instant_client::rows::only_name(&query).is_none() {
            return Err(FfiError::BadInput {
                message: "a query whose rows are watched asks for one namespace".to_owned(),
            });
        }
        let (stop, mut stopped) = oneshot::channel();
        let number = {
            let mut shared = lock(&self.shared);
            shared.next_subscription += 1;
            let number = shared.next_subscription;
            shared.row_watches.insert(number, stop);
            number
        };
        let (reactor, signals) = (self.reactor.clone(), self.signals.clone());
        self.spawn(async move {
            let Some(mut watch) = reactor.watch_rows(query).await else { return };
            loop {
                let news = tokio::select! {
                    biased;
                    _ = &mut stopped => return,
                    news = watch.next() => news,
                };
                let Some(news) = news else { return };
                if !news.changes.is_empty() {
                    signals.count_out();
                    listener.rows_changed(number, news.changes.into_iter().map(Into::into).collect());
                }
                if let Some(why) = news.failure {
                    signals.count_out();
                    listener.query_failed(number, (&*why).into());
                }
            }
        });
        Ok(number)
    }

    /// End a watch of rows. A call that is under way when this is called is
    /// the last. The number is not used again.
    pub fn unwatch_rows(&self, watch: u64) {
        self.called();
        // Its sender goes, and the watch with it.
        lock(&self.shared).row_watches.remove(&watch);
    }
}
