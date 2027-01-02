//! Typed row events: `on_add`, `on_change`, `on_delete`.
//!
//! ```text
//!   Todo::query().filter(Todo::FIELDS.done.eq(false))      a typed query
//!        │ reactor.watch(..)
//!        ▼
//!   each result ──▶ RowDiffer ──▶ Added(row) │ Changed{before, after} │ Deleted(row)
//!                                 Invalid(row and what does not fit)
//!        ▼
//!   .on_add(|row| ..) .on_change(|change| ..) .on_delete(|row| ..) .run()
//! ```
//!
//! No string in a caller's code has to match the schema. The collection is
//! the entity type's, a filter is built from the entity's typed fields (so a
//! field of another entity, or a value of the wrong type, does not compile),
//! and each handler receives the entity.
//!
//! The events are the difference between one result of the query and the
//! next, by row id. The first result adds every row it holds. A row that
//! leaves the result (deleted, or no longer matching the filter) is a
//! deletion, and its handler is given the row as it last was.
//!
//! A stored row that does not fit the entity type is never handed to
//! `on_add` or `on_change` with defaults where its fields should be. It is an
//! [`InvalidRow`] that names each field, what was expected and what was
//! found, said once for as long as it stays that way.

use crate::failing::QueryFailure;
use crate::reactor::{QueryState, Reactor};
use instant_core::typed::{EntityQueryBuilder, InstantEntity};
use instant_core::typed_rows::{check_row, FieldProblem};
use instant_core::value::Value as CoreValue;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

/// A row of a typed query: its id and the entity.
#[derive(Debug, Clone, PartialEq)]
pub struct Row<E> {
    pub id: String,
    pub value: E,
}

/// A row before and after a change.
#[derive(Debug, Clone, PartialEq)]
pub struct Change<E> {
    pub before: Row<E>,
    pub after: Row<E>,
}

/// A stored row that does not fit the entity type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidRow {
    pub id: String,
    pub problems: Vec<FieldProblem>,
}

/// What changed between two results of a typed query.
#[derive(Debug, Clone, PartialEq)]
pub enum RowEvent<E> {
    /// The result holds a row that no handler was given yet: it is new, or
    /// fits its type for the first time. A row is added once until it is
    /// deleted.
    Added(Row<E>),
    /// The row reads differently now. `before` is as it was last handed
    /// over, also when it did not fit its type in between.
    Changed(Change<E>),
    /// A row left the result. It holds the row as it last was.
    Deleted(Row<E>),
    Invalid(InvalidRow),
}

/// What the differ remembers of a row.
enum Held<E> {
    Valid(E),
    /// Not fitting its type now. `last_valid` is the row as it last fitted,
    /// if it ever did, for the deletion that may follow.
    Invalid {
        problems: Vec<FieldProblem>,
        last_valid: Option<E>,
    },
}

/// Turns each result of a typed query into the events that lead to it from
/// the result before. It does no I/O: a result goes in, events come out.
pub struct RowDiffer<E> {
    rows: HashMap<String, Held<E>>,
}

impl<E: InstantEntity + Clone + PartialEq> Default for RowDiffer<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E: InstantEntity + Clone + PartialEq> RowDiffer<E> {
    pub fn new() -> Self {
        RowDiffer {
            rows: HashMap::new(),
        }
    }

    /// The events that take the rows held to `result`, a query's result in
    /// the shape subscribers get: `{"<collection>": [{"id": .., ..}, ..]}`.
    ///
    /// Additions and changes come first, in the result's order; deletions
    /// after them, by id.
    pub fn diff(&mut self, result: &Value) -> Vec<RowEvent<E>> {
        let rows = result
            .get(E::COLLECTION_NAME)
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();

        let mut events = Vec::new();
        let mut seen: HashMap<&str, ()> = HashMap::with_capacity(rows.len());
        for row in rows {
            let Some(id) = row.get("id").and_then(Value::as_str) else {
                continue;
            };
            seen.insert(id, ());
            let stored = CoreValue::from_json(row);
            let problems = check_row::<E>(&stored);
            let decoded = if problems.is_empty() {
                E::from_value(&stored).map_err(|message| {
                    vec![FieldProblem {
                        field: String::new(),
                        expected: message,
                        found: "object",
                    }]
                })
            } else {
                Err(problems)
            };
            match (decoded, self.rows.remove(id)) {
                (Ok(value), None | Some(Held::Invalid { last_valid: None, .. })) => {
                    events.push(RowEvent::Added(Row {
                        id: id.to_string(),
                        value: value.clone(),
                    }));
                    self.rows.insert(id.to_string(), Held::Valid(value));
                }
                (Ok(value), Some(Held::Valid(before) | Held::Invalid { last_valid: Some(before), .. })) => {
                    if before != value {
                        events.push(RowEvent::Changed(Change {
                            before: Row {
                                id: id.to_string(),
                                value: before,
                            },
                            after: Row {
                                id: id.to_string(),
                                value: value.clone(),
                            },
                        }));
                    }
                    self.rows.insert(id.to_string(), Held::Valid(value));
                }
                (Err(problems), held) => {
                    let (was, last_valid) = match held {
                        Some(Held::Valid(value)) => (None, Some(value)),
                        Some(Held::Invalid {
                            problems,
                            last_valid,
                        }) => (Some(problems), last_valid),
                        None => (None, None),
                    };
                    // Said when it becomes invalid or changes how; not again
                    // on every result that restates it.
                    if was.as_ref() != Some(&problems) {
                        events.push(RowEvent::Invalid(InvalidRow {
                            id: id.to_string(),
                            problems: problems.clone(),
                        }));
                    }
                    self.rows.insert(
                        id.to_string(),
                        Held::Invalid {
                            problems,
                            last_valid,
                        },
                    );
                }
            }
        }

        let mut gone: Vec<String> = self
            .rows
            .keys()
            .filter(|id| !seen.contains_key(id.as_str()))
            .cloned()
            .collect();
        gone.sort();
        for id in gone {
            let last = match self.rows.remove(&id) {
                Some(Held::Valid(value)) => Some(value),
                Some(Held::Invalid { last_valid, .. }) => last_valid,
                None => None,
            };
            // A row never seen as valid was never handed over: its leaving
            // is not a deletion of anything a handler holds.
            if let Some(value) = last {
                events.push(RowEvent::Deleted(Row { id, value }));
            }
        }
        events
    }
}

/// Ends the subscription when the watch is dropped.
pub(crate) struct Subscription {
    reactor: Arc<Reactor>,
    query: Value,
}

impl Subscription {
    pub(crate) fn of(reactor: &Arc<Reactor>, query: Value) -> Subscription {
        Subscription { reactor: reactor.clone(), query }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let (reactor, query) = (self.reactor.clone(), self.query.clone());
            handle.spawn(async move { reactor.unsubscribe(&query).await });
        }
    }
}

type Handler<T> = Box<dyn FnMut(T) + Send>;

/// A typed query being watched. Add handlers, then [`Watch::run`]; or pull
/// batches of events with [`Watch::next`].
pub struct Watch<E: InstantEntity> {
    results: tokio::sync::watch::Receiver<QueryState>,
    differ: RowDiffer<E>,
    on_add: Vec<Handler<Row<E>>>,
    on_change: Vec<Handler<Change<E>>>,
    on_delete: Vec<Handler<Row<E>>>,
    on_invalid: Vec<Handler<InvalidRow>>,
    on_error: Vec<Handler<String>>,
    /// The failure `on_error` was last told, while it lasts.
    told: Option<Arc<QueryFailure>>,
    started: bool,
    _subscription: Subscription,
}

/// A running watch. Dropping it stops the handlers and ends the
/// subscription.
pub struct WatchHandle {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Reactor {
    /// Watch a typed query. The query is subscribed like any other (and
    /// shared with other subscribers of the same query); its results are
    /// turned into row events.
    pub async fn watch<E>(self: &Arc<Self>, query: EntityQueryBuilder<E>) -> Watch<E>
    where
        E: InstantEntity + Clone + PartialEq + Send + 'static,
    {
        let query = Value::from(query.build());
        let results = self.subscribe(query.clone()).await;
        Watch {
            results,
            differ: RowDiffer::new(),
            on_add: Vec::new(),
            on_change: Vec::new(),
            on_delete: Vec::new(),
            on_invalid: Vec::new(),
            on_error: Vec::new(),
            told: None,
            started: false,
            _subscription: Subscription::of(self, query),
        }
    }
}

impl<E> Watch<E>
where
    E: InstantEntity + Clone + PartialEq + Send + 'static,
{
    /// Call `handler` with each row that enters the result. The first result
    /// adds every row it holds.
    pub fn on_add(mut self, handler: impl FnMut(Row<E>) + Send + 'static) -> Self {
        self.on_add.push(Box::new(handler));
        self
    }

    /// Call `handler` with each row whose fields changed, before and after.
    pub fn on_change(mut self, handler: impl FnMut(Change<E>) + Send + 'static) -> Self {
        self.on_change.push(Box::new(handler));
        self
    }

    /// Call `handler` with each row that leaves the result, as it last was.
    pub fn on_delete(mut self, handler: impl FnMut(Row<E>) + Send + 'static) -> Self {
        self.on_delete.push(Box::new(handler));
        self
    }

    /// Call `handler` with each stored row that does not fit `E`.
    pub fn on_invalid(mut self, handler: impl FnMut(InvalidRow) + Send + 'static) -> Self {
        self.on_invalid.push(Box::new(handler));
        self
    }

    /// Call `handler` with the server's words when it refuses or fails the
    /// query. The rows stand meanwhile, and what this client writes still
    /// changes them.
    pub fn on_error(mut self, handler: impl FnMut(String) + Send + 'static) -> Self {
        self.on_error.push(Box::new(handler));
        self
    }

    /// Wait for the next result and return what changed in it. An empty list
    /// is a result that changed no row. `None` when the client has stopped.
    /// A query the server fails is told to `on_error`, once for each time.
    pub async fn next(&mut self) -> Option<Vec<RowEvent<E>>> {
        loop {
            // The result already held when the watch began counts as the
            // first; after that, wait for a new one.
            if self.started {
                self.results.changed().await.ok()?;
            }
            self.started = true;
            let state = self.results.borrow_and_update().clone();
            let failure = state.failure().cloned();
            if let Some(why) = failure.as_ref().filter(|_| failure != self.told) {
                for handler in &mut self.on_error {
                    handler(why.to_string());
                }
            }
            self.told = failure;
            if let QueryState::Data(result) = state {
                return Some(self.differ.diff(result.json()));
            }
        }
    }

    /// Run the handlers on every result until the returned handle is dropped
    /// or the client stops.
    pub fn run(mut self) -> WatchHandle {
        let task = tokio::spawn(async move {
            while let Some(events) = self.next().await {
                for event in events {
                    match event {
                        RowEvent::Added(row) => {
                            for handler in &mut self.on_add {
                                handler(row.clone());
                            }
                        }
                        RowEvent::Changed(change) => {
                            for handler in &mut self.on_change {
                                handler(change.clone());
                            }
                        }
                        RowEvent::Deleted(row) => {
                            for handler in &mut self.on_delete {
                                handler(row.clone());
                            }
                        }
                        RowEvent::Invalid(row) => {
                            for handler in &mut self.on_invalid {
                                handler(row.clone());
                            }
                        }
                    }
                }
            }
        });
        WatchHandle { task }
    }
}
