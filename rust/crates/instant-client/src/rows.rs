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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::InstantDBAttr;
use instant_core::compact::query::Row;
use instant_core::compact::{Eid, Rows};
use instant_core::typed_rows::{check_value, FieldProblem};
use serde_json::Value;
use tokio::sync::watch;

use crate::failing::QueryFailure;
use crate::patch::{diff_rows, RowsChange};
use crate::reactor::{QueryState, Reactor};
use crate::watch::Subscription;

/// One row of a result, sharing what the store holds of it.
#[derive(Debug, Clone, PartialEq)]
pub struct HeldRow(Rows);

impl HeldRow {
    fn of(rows: &Rows, at: usize) -> HeldRow {
        // By itself, so that the rest of the result is not kept for it.
        HeldRow(Rows { shape: rows.shape.clone(), rows: vec![rows.rows[at].clone()].into() })
    }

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

/// A row that is in the result and does not fit.
struct Withheld {
    problems: Vec<FieldProblem>,
    /// As it was last handed over, if it ever was.
    given: Option<HeldRow>,
}

/// The types a query's fields are checked by, and the catalog they are from.
#[derive(Default)]
struct Types {
    catalog: Option<Arc<HashMap<String, InstantDBAttr>>>,
    checked: HashMap<String, String>,
}

impl Types {
    fn of(catalog: Arc<HashMap<String, InstantDBAttr>>, namespace: &str) -> Types {
        let checked = catalog.values().filter(|attr| attr.forward_identity.1 == namespace && attr.cardinality != "many");
        let checked = checked.filter_map(|attr| Some((attr.forward_identity.2.clone(), attr.checked_data_type.clone()?)));
        Types { checked: checked.collect(), catalog: Some(catalog) }
    }

    /// What does not fit, by the fields' names. A field that is not there is
    /// left to the host: a rule of the server's may hide it.
    fn problems(&self, rows: &Rows, row: &Row) -> Vec<FieldProblem> {
        let mut problems = Vec::new();
        if self.checked.is_empty() {
            return problems;
        }
        rows.for_each_field_of(row, |name, value| {
            let Some(checked) = self.checked.get(name) else { return };
            problems.extend(check_value(name, &value.to_value(), checked));
        });
        problems.sort_by(|a, b| a.field.cmp(&b.field));
        problems
    }
}

/// Turns each result of a query into what it did to the rows. It does no
/// I/O.
#[derive(Default)]
struct RowChanges {
    shown: Rows,
    withheld: HashMap<Eid, Withheld>,
    types: Types,
}

impl RowChanges {
    /// What takes the rows held to `rows`: additions and changes in their
    /// order, then deletions in the order the rows stood in.
    fn advance(&mut self, rows: &Rows) -> Vec<RowChange> {
        let whole = || ((0..self.shown.rows.len()).collect(), (0..rows.rows.len()).collect(), Vec::new());
        let places = |places: Vec<u32>| places.into_iter().map(|at| at as usize).collect::<Vec<_>>();
        let (removed, inserted, updated): (Vec<usize>, Vec<usize>, Vec<usize>) = match diff_rows(&self.shown, rows) {
            RowsChange::Unchanged => return Vec::new(),
            RowsChange::Whole => whole(),
            RowsChange::Delta { removed, inserted, updated } => (places(removed), places(inserted), places(updated)),
        };
        let was = std::mem::replace(&mut self.shown, rows.clone());

        let here: HashSet<&Eid> = inserted.iter().map(|at| &rows.rows[*at].id).collect();
        // Where each row that changed or moved was.
        let mut before: HashMap<&Eid, usize> = removed.iter().map(|at| (&was.rows[*at].id, *at)).collect();
        if !updated.is_empty() {
            let changed: HashSet<&Eid> = updated.iter().map(|at| &rows.rows[*at].id).collect();
            let held = was.rows.iter().enumerate().filter(|(_, row)| changed.contains(&row.id));
            before.extend(held.map(|(at, row)| (&row.id, at)));
        }

        let mut news: Vec<usize> = inserted.iter().chain(&updated).copied().collect();
        news.sort_unstable();
        let mut changes = Vec::new();
        for at in news {
            let row = &rows.rows[at];
            let withheld = self.withheld.remove(&row.id);
            let was_told = withheld.as_ref().map(|held| held.problems.clone());
            let given = match withheld {
                Some(held) => held.given,
                None => before.get(&row.id).map(|at| HeldRow::of(&was, *at)),
            };
            let problems = self.types.problems(rows, row);
            if !problems.is_empty() {
                if was_told.as_ref() != Some(&problems) {
                    changes.push(RowChange::Invalid { id: text_of(&row.id), problems: problems.clone() });
                }
                self.withheld.insert(row.id.clone(), Withheld { problems, given });
                continue;
            }
            let after = HeldRow::of(rows, at);
            match given {
                None => changes.push(RowChange::Added(after)),
                Some(before) if before != after => changes.push(RowChange::Changed { before, after }),
                Some(_) => {}
            }
        }
        for at in removed {
            let id = &was.rows[at].id;
            if here.contains(id) {
                continue;
            }
            let given = match self.withheld.remove(id) {
                Some(held) => held.given,
                None => Some(HeldRow::of(&was, at)),
            };
            changes.extend(given.map(RowChange::Deleted));
        }
        changes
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
    reactor: Arc<Reactor>,
    results: watch::Receiver<QueryState>,
    namespace: String,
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
        let namespace = only_name(&query)?.to_owned();
        let results = self.subscribe(query.clone()).await;
        Some(RowWatch {
            reactor: self.clone(),
            results,
            namespace,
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
            let catalog = self.reactor.known_attrs().await;
            if !self.rows.types.catalog.as_ref().is_some_and(|held| Arc::ptr_eq(held, &catalog)) {
                self.rows.types = Types::of(catalog, &self.namespace);
            }
            return Some(RowNews { changes: self.rows.advance(&rows.unwrap_or_default()), failure: news });
        }
    }
}
