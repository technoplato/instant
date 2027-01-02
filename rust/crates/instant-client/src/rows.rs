//! Row events for a host that has no entity type: what came into a query's
//! result, what changed in it and what left it.
//!
//! [`crate::watch`] tells the same of a typed query. Here a row is what the
//! store holds of it ([`HeldRow`]), and a field is held against the type
//! that the server's catalog checks it by.
//!
//! ```text
//!   each result ─▶ diff_rows ─▶ Added(row) │ Changed{before, after} │ Deleted(before)
//!   (no row that two results     Invalid{id, problems}
//!    share is read)
//! ```
//!
//! The same rules hold for both:
//!
//! - The first result adds every row it holds.
//! - A row is added once until it is deleted. One whose fields stop fitting
//!   and fit again meanwhile was the host's all along: that is a change, if
//!   it is one.
//! - A row that does not fit is named, once for as long as it stays that
//!   way, and never handed over.
//! - A failed query and a cut connection say nothing of any row.
//!
//! A row that only moved in the result's order is no event. What a nested
//! query shows under a row is the row's: a change there changes it.

use std::sync::Arc;

use instant_core::compact::query::Row;
use instant_core::compact::{Eid, Rows};
use instant_core::typed_rows::FieldProblem;
use serde_json::Value;
use tokio::sync::watch;

use crate::failing::QueryFailure;
use crate::reactor::{QueryState, Reactor};
use crate::watch::Subscription;

/// One row of a result, sharing what the store holds of it.
#[derive(Debug, Clone, PartialEq)]
pub struct HeldRow(Rows);

impl HeldRow {
    pub fn id(&self) -> String {
        text_of(&self.row().id)
    }

    pub fn row(&self) -> &Row {
        &self.0.rows[0]
    }

    /// The row as a result of one: what names its fields.
    pub fn rows(&self) -> &Rows {
        &self.0
    }
}

/// An entity's id. One that is not a text is told by its JSON.
fn text_of(id: &Eid) -> String {
    id.to_text().unwrap_or_else(|| instant_core::compact::val::value_to_json(&id.to_value()).to_string())
}

/// What happened to a row between two results of a query.
#[derive(Debug, Clone, PartialEq)]
pub enum RowChange {
    /// The result holds a row that it did not.
    Added(HeldRow),
    Changed { before: HeldRow, after: HeldRow },
    /// A row left the result: it was deleted, or meets the query's
    /// conditions no more. It is as it last was handed over.
    Deleted(HeldRow),
    /// A field of the row is not of the type the server's catalog checks it
    /// by. A host that was given the row before holds it until it is deleted.
    Invalid { id: String, problems: Vec<FieldProblem> },
}

/// Turns each result of a query into what it did to the rows. It does no
/// I/O.
#[derive(Default)]
struct RowChanges;

impl RowChanges {
    /// Nothing yet.
    fn advance(&mut self, _rows: &Rows) -> Vec<RowChange> {
        Vec::new()
    }
}

/// What one result of a watched query tells.
#[derive(Debug, Clone, PartialEq)]
pub struct RowNews {
    /// Empty for a result that changed no row.
    pub changes: Vec<RowChange>,
    /// Why the server has not answered the query since it gave these rows:
    /// with the first result that says so, and again for another reason.
    pub failure: Option<Arc<QueryFailure>>,
}

/// A query whose rows are watched ([`Reactor::watch_rows`]).
pub struct RowWatch {
    results: watch::Receiver<QueryState>,
    rows: RowChanges,
    told: Option<Arc<QueryFailure>>,
    started: bool,
    _subscription: Subscription,
}

/// The one name a query asks for. `None` for a query of several, or of none.
pub fn only_name(query: &Value) -> Option<&str> {
    let mut names = query.as_object()?.keys().filter(|name| !name.starts_with("$$"));
    names.next().filter(|_| names.next().is_none()).map(String::as_str)
}

impl Reactor {
    /// Watch the rows of a query that asks for one namespace. It is
    /// subscribed like any other, and shared with others of the same query.
    /// `None` for a query of several namespaces: each is watched by itself.
    pub async fn watch_rows(self: &Arc<Self>, query: Value) -> Option<RowWatch> {
        only_name(&query)?;
        let results = self.subscribe(query.clone()).await;
        Some(RowWatch {
            results,
            rows: RowChanges::default(),
            told: None,
            started: false,
            _subscription: Subscription::of(self, query),
        })
    }
}

impl RowWatch {
    /// Wait for the next result, and say what it did to the rows. `None`
    /// when the client has stopped. Results that come while nobody waits are
    /// one: what a row went through between them is not told.
    pub async fn next(&mut self) -> Option<RowNews> {
        loop {
            if self.started {
                self.results.changed().await.ok()?;
            }
            self.started = true;
            let state = self.results.borrow_and_update().clone();
            let failure = state.failure().cloned();
            let is_told = failure == self.told;
            self.told.clone_from(&failure);
            let news = failure.filter(|_| !is_told);
            let rows = match &state {
                QueryState::Data(data) => data.snapshot().map(|held| held.data.first().map(|(_, rows)| rows.clone())),
                // It says nothing of any row.
                _ => None,
            };
            let Some(rows) = rows else {
                if news.is_some() {
                    return Some(RowNews { changes: Vec::new(), failure: news });
                }
                continue;
            };
            return Some(RowNews { changes: self.rows.advance(&rows.unwrap_or_default()), failure: news });
        }
    }
}
