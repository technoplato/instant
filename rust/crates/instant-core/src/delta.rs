//! Refresh deltas: what a query's result gained and lost since the version
//! the client holds, applied to the store it has.
//!
//! ```text
//!   server                                 client
//!   result v1 ───── add-query-ok ────────▶ store(v1)
//!   result v2 ── delta{base: 1} ─────────▶ store(v1) ── apply ──▶ store(v2)
//!                 removed-entities            1. drop every triple of each
//!                 removed                     2. drop each triple
//!                 added                       3. put each triple
//! ```
//!
//! The contract is the server's (`triples-delta` in
//! `server/src/instant/reactive/session.clj`), and the TypeScript client's
//! `applyTriplesDelta` follows the same three steps in the same order:
//!
//! 1. An entity in `removed-entities` has nothing left in the result. All its
//!    triples go.
//! 2. Each triple in `removed` goes.
//! 3. Each triple in `added` is put. For a single-valued attribute it
//!    replaces the entity's old value, which the server therefore did not
//!    send in `removed`.
//!
//! These are the server's triples, not a local write's steps: an entity is an
//! id, never a lookup; a value that is a list is a value; nothing cascades;
//! and a triple carries the time the server gave it.
//!
//! Beside the triples a delta may carry the result's new `page-info` and
//! `aggregate`. They are not part of a store: whoever holds the query takes
//! them, keeping what it had when the delta carries none.
//!
//! [`TriplesDelta`] is the only type of its kind in the workspace. Both
//! stores take it:
//!
//! - the reference store (`crate::store`) through [`apply_triples_delta`],
//!   written against the three methods of [`ServerTriples`] and nothing else
//!   of a store;
//! - the compact store through `CompactStore::apply_delta`, which gathers an
//!   entity's changes and replaces the entity once (`crate::compact`
//!   re-exports the type as `compact::TriplesDelta`).
//!
//! `tests/compact_store_parity.rs` gives one delta to both and holds what
//! they then hold equal.

use crate::attrs::AttrsStore;
use crate::store::{Index3, Store};
use crate::value::Value;

/// A refresh delta for one query.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TriplesDelta {
    /// The version of the result this delta changes. A client holding any
    /// other version must not apply it.
    pub base_version: i64,
    /// Triples the result gained, each `[entity, attribute, value, time]`.
    pub added: Vec<Vec<Value>>,
    /// Triples the result lost.
    pub removed: Vec<Vec<Value>>,
    /// Entities with nothing left in the result.
    pub removed_entities: Vec<Value>,
    /// The result's page info after this delta, when the delta carries one:
    /// `{"<etype>": {"start-cursor": .., "end-cursor": .., ..}}`. `None` when
    /// the delta says nothing about it, and the page info the client holds
    /// stands. A delta that carries a JSON `null` is `Some(Value::Null)`: the
    /// result has no page info now. (TypeScript: `delta['page-info'] !==
    /// undefined ? delta['page-info'] : base.pageInfo`.)
    pub page_info: Option<Value>,
    /// The result's aggregate after this delta, by the same rule.
    pub aggregate: Option<Value>,
}

impl TriplesDelta {
    /// Read the `instaql-delta` of a `refresh-ok` computation. `None` when it
    /// has no `base-version`: without one there is nothing to check the
    /// client's version against, so it cannot be applied.
    pub fn from_json(json: &serde_json::Value) -> Option<TriplesDelta> {
        let base_version = json.get("base-version")?.as_i64()?;
        let triples = |key: &str| -> Vec<Vec<Value>> {
            json.get(key)
                .and_then(|v| v.as_array())
                .map(|rows| {
                    rows.iter()
                        .filter_map(|row| row.as_array())
                        .map(|row| row.iter().map(Value::from_json).collect())
                        .collect()
                })
                .unwrap_or_default()
        };
        Some(TriplesDelta {
            base_version,
            added: triples("added"),
            removed: triples("removed"),
            removed_entities: json
                .get("removed-entities")
                .and_then(|v| v.as_array())
                .map(|ids| ids.iter().map(Value::from_json).collect())
                .unwrap_or_default(),
            page_info: json.get("page-info").map(Value::from_json),
            aggregate: json.get("aggregate").map(Value::from_json),
        })
    }

    /// How many triples and entities it names.
    pub fn len(&self) -> usize {
        self.added.len() + self.removed.len() + self.removed_entities.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What a store of one query's result must do to take a delta.
pub trait ServerTriples {
    /// Drop every triple whose entity is `entity`, and the reverse links
    /// those triples made.
    fn drop_entity(&mut self, attrs: &AttrsStore, entity: &Value);

    /// Drop the triple `(entity, attribute, value)`, if it is held.
    fn drop_triple(&mut self, attrs: &AttrsStore, entity: &Value, attribute: &Value, value: &Value);

    /// Put `[entity, attribute, value, time]` as the server sent it. For a
    /// single-valued attribute it replaces whatever value the entity had.
    fn put_triple(&mut self, attrs: &AttrsStore, triple: &[Value]);
}

/// Apply `delta` to `store`, which must hold the result at
/// `delta.base_version`. The caller checks the version: this function cannot.
pub fn apply_triples_delta<S: ServerTriples + ?Sized>(
    store: &mut S,
    attrs: &AttrsStore,
    delta: &TriplesDelta,
) {
    for entity in &delta.removed_entities {
        store.drop_entity(attrs, entity);
    }
    for triple in &delta.removed {
        if let [entity, attribute, value, ..] = triple.as_slice() {
            store.drop_triple(attrs, entity, attribute, value);
        }
    }
    for triple in &delta.added {
        store.put_triple(attrs, triple);
    }
}

// ---------------------------------------------------------------------------
// The nested-map store
// ---------------------------------------------------------------------------

/// Remove `k1 -> k2 -> k3`, and each map that leaves empty.
fn remove_3(index: &mut Index3, k1: &Value, k2: &Value, k3: &Value) {
    let Some(level2) = index.get_mut(k1) else { return };
    if let Some(level3) = level2.get_mut(k2) {
        level3.remove(k3);
        if level3.is_empty() {
            level2.remove(k2);
        }
    }
    if level2.is_empty() {
        index.remove(k1);
    }
}

/// Remove `k1 -> k2` whole, and `k1` if that leaves it empty.
fn remove_2(index: &mut Index3, k1: &Value, k2: &Value) {
    let Some(level2) = index.get_mut(k1) else { return };
    level2.remove(k2);
    if level2.is_empty() {
        index.remove(k1);
    }
}

fn is_ref(attrs: &AttrsStore, attribute: &Value) -> bool {
    attribute
        .as_str()
        .and_then(|id| attrs.get_attr(id))
        .is_some_and(|attr| attr.is_ref())
}

impl ServerTriples for Store {
    fn drop_entity(&mut self, attrs: &AttrsStore, entity: &Value) {
        let Some(by_attribute) = self.eav.remove(entity) else {
            return;
        };
        for (attribute, values) in by_attribute {
            if is_ref(attrs, &attribute) {
                for value in values.keys() {
                    remove_3(&mut self.vae, value, &attribute, entity);
                }
            }
            remove_2(&mut self.aev, &attribute, entity);
        }
    }

    fn drop_triple(&mut self, attrs: &AttrsStore, entity: &Value, attribute: &Value, value: &Value) {
        remove_3(&mut self.eav, entity, attribute, value);
        remove_3(&mut self.aev, attribute, entity, value);
        if is_ref(attrs, attribute) {
            remove_3(&mut self.vae, value, attribute, entity);
        }
    }

    fn put_triple(&mut self, attrs: &AttrsStore, triple: &[Value]) {
        let [entity, attribute, value, rest @ ..] = triple else {
            return;
        };
        // A triple of an attribute the catalog lacks cannot be indexed or
        // queried: it is left out, as it is when a whole result is loaded.
        let Some(attr) = attribute.as_str().and_then(|id| attrs.get_attr(id)) else {
            return;
        };
        let stored = vec![
            entity.clone(),
            attribute.clone(),
            value.clone(),
            rest.first().cloned().unwrap_or(Value::Null),
        ];
        if attr.has_ea() {
            // Single-valued: the old value goes, and its reverse link with it.
            if attr.is_ref() {
                let old: Vec<Value> = self
                    .eav
                    .get(entity)
                    .and_then(|by_attribute| by_attribute.get(attribute))
                    .map(|values| values.keys().filter(|v| *v != value).cloned().collect())
                    .unwrap_or_default();
                for old_value in old {
                    remove_3(&mut self.vae, &old_value, attribute, entity);
                }
            }
            let only = || std::iter::once((value.clone(), stored.clone())).collect();
            self.eav
                .entry(entity.clone())
                .or_default()
                .insert(attribute.clone(), only());
            self.aev
                .entry(attribute.clone())
                .or_default()
                .insert(entity.clone(), only());
        } else {
            self.eav
                .entry(entity.clone())
                .or_default()
                .entry(attribute.clone())
                .or_default()
                .insert(value.clone(), stored.clone());
            self.aev
                .entry(attribute.clone())
                .or_default()
                .entry(entity.clone())
                .or_default()
                .insert(value.clone(), stored.clone());
        }
        if attr.is_ref() {
            self.vae
                .entry(value.clone())
                .or_default()
                .entry(attribute.clone())
                .or_default()
                .insert(entity.clone(), stored);
        }
    }
}
