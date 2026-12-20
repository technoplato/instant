//! ┌─────────────────────────────────────────────────────┐
//! │  STORE                                              │
//! │  In-memory triple store with EAV/AEV/VAE indexes    │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  Triple: [entity_id, attr_id, value, created_at]    │
//! │                                                     │
//! │  Store                                              │
//! │  ├── EAV: entity → attr  → value → triple           │
//! │  ├── AEV: attr   → entity → value → triple          │
//! │  └── VAE: value  → attr  → entity → triple (refs)   │
//! │                                                     │
//! │  get_triples(store, [e?, a?, v?])                   │
//! │    picks the best index based on which slots        │
//! │    are bound vs wildcard, then scans/filters.       │
//! │                                                     │
//! │  add_triple / retract_triple / transact             │
//! │    mutate all three indexes in lockstep.            │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: The three redundant indexes let any query     │
//! │  pattern (by entity, by attr, or by value) resolve  │
//! │  in O(1) HashMap lookups instead of full scans.     │
//! │  This is the same design as Datomic / the JS SDK.   │
//! │                                                     │
//! │  ALTERNATIVES: SQLite FTS (too heavy for in-memory  │
//! │  client cache); single HashMap with composite keys  │
//! │  (loses per-axis scan ability).                     │
//! │                                                     │
//! │  TESTED BY: store::tests (inline),                  │
//! │  tests/store_test.rs (integration)                  │
//! │  EDGE CASES: cardinality-one replacement, retract   │
//! │  of non-existent triple, $in/$not/$comparator       │
//! │  filter args in get_triples, empty store queries    │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/store.rs                              │
//! └─────────────────────────────────────────────────────┘
//!
//! In-memory triple store with EAV, AEV, and VAE indexes.
//!
//! This is the Rust port of `store.ts` from the InstantDB JS client SDK.
//! All entity data is stored as `(entity, attribute, value)` triples.
//! Three redundant indexes allow efficient lookup by any key ordering.
//!
//! Key functions: [`create_store`], [`add_triple`], [`get_triples`].

use std::collections::HashMap;

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::utils::object::immutable_deep_merge;
use crate::value::Value;

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// A triple: [entity_id, attr_id, value, created_at].
/// Stored as a Vec<Value> for flexibility (the JS version uses arrays).
pub type Triple = Vec<Value>;

/// Three-level nested HashMap used for EAV/AEV/VAE indexes.
/// Level 1 key -> Level 2 key -> Level 3 key -> Triple
pub type Index3 = HashMap<Value, HashMap<Value, HashMap<Value, Triple>>>;

/// The triple store: holds three indexes over the same set of triples.
pub struct Store {
    /// entity -> attr -> value -> triple
    pub eav: Index3,
    /// attr -> entity -> value -> triple
    pub aev: Index3,
    /// value -> attr -> entity -> triple (ref attrs only)
    pub vae: Index3,
    pub cardinality_inference: Option<bool>,
    pub use_date_objects: Option<bool>,
}

impl Store {
    /// A whole copy of this store, to change without touching the original.
    ///
    /// It copies every triple in all three indexes, so its cost grows with
    /// the store. Callers that only read should borrow the store instead.
    pub fn working_copy(&self) -> Store {
        crate::probe::count_store_copy();
        Store {
            eav: self.eav.clone(),
            aev: self.aev.clone(),
            vae: self.vae.clone(),
            cardinality_inference: self.cardinality_inference,
            use_date_objects: self.use_date_objects,
        }
    }
}

/// Result of a transact operation.
pub struct TransactResult {
    pub store: Store,
    pub attrs_store: AttrsStore,
}

// ---------------------------------------------------------------------------
// created_at for triples the server has not timestamped (mirrors JS `_seed`)
// ---------------------------------------------------------------------------

use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
use std::time::{SystemTime, UNIX_EPOCH};
static SEED: AtomicI64 = AtomicI64::new(0);

/// The creation time given to a triple that has none yet: one written
/// locally, before the server has answered.
///
/// As in the TypeScript client (`getCreatedAt` in
/// `client/packages/core/src/store.ts`): `Date.now() * 10 + _seed++`.
///
/// 1. The clock, in milliseconds, times ten is greater than any time the
///    server sends (it sends milliseconds), so a row written locally sorts
///    after every row the server has sent until the server's own result
///    replaces it.
/// 2. The seed keeps two triples made in the same millisecond apart and in
///    the order they were made.
///
/// Because of the factor of ten this is an ordering key, not a real time.
pub(crate) fn next_created_at() -> i64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    now_ms * 10 + SEED.fetch_add(1, AtomicOrdering::SeqCst)
}

/// Reset the seed (useful for tests).
pub fn reset_seed() {
    SEED.store(0, AtomicOrdering::SeqCst);
}

// ---------------------------------------------------------------------------
// Nested map helpers
// ---------------------------------------------------------------------------

/// Set a value at path [k1][k2][k3] in a 3-level nested HashMap.
fn set_in_3(map: &mut Index3, k1: Value, k2: Value, k3: Value, val: Triple) {
    map.entry(k1)
        .or_default()
        .entry(k2)
        .or_default()
        .insert(k3, val);
}

/// Overwrite the entire level-3 map at [k1][k2] with a new single-entry map.
/// Used for cardinality-one replacement.
fn set_in_2_replace(map: &mut Index3, k1: Value, k2: Value, k3: Value, val: Triple) {
    let mut inner = HashMap::new();
    inner.insert(k3, val);
    map.entry(k1).or_default().insert(k2, inner);
}

/// Delete a value at a path in the nested map.
/// `path` can be 1, 2, or 3 elements long.
fn delete_in_map(map: &mut Index3, path: &[Value]) {
    match path.len() {
        0 => {}
        1 => {
            map.remove(&path[0]);
        }
        2 => {
            if let Some(level2) = map.get_mut(&path[0]) {
                level2.remove(&path[1]);
            }
        }
        3 => {
            if let Some(level2) = map.get_mut(&path[0]) {
                if let Some(level3) = level2.get_mut(&path[1]) {
                    level3.remove(&path[2]);
                }
            }
        }
        _ => {}
    }
}

/// Get a reference to the triple at [k1][k2][k3].
fn get_in_3<'a>(map: &'a Index3, k1: &Value, k2: &Value, k3: &Value) -> Option<&'a Triple> {
    map.get(k1)?.get(k2)?.get(k3)
}

/// Get a reference to the level-2 map at [k1].
fn get_in_1<'a>(map: &'a Index3, k1: &Value) -> Option<&'a HashMap<Value, HashMap<Value, Triple>>> {
    map.get(k1)
}

/// Get a reference to the level-3 map at [k1][k2].
fn get_in_2<'a>(map: &'a Index3, k1: &Value, k2: &Value) -> Option<&'a HashMap<Value, Triple>> {
    map.get(k1)?.get(k2)
}

// ---------------------------------------------------------------------------
// allMapValues -- collect all triples from nested maps
// ---------------------------------------------------------------------------

/// Collect all triples from a 3-level nested map.
/// `level` indicates depth: 3 = full Index3, 2 = level-2 map, 1 = level-3 map.
pub fn all_map_values(map: &Index3, level: usize) -> Vec<Triple> {
    let mut res = Vec::new();
    if level == 0 {
        return res;
    }
    for inner2 in map.values() {
        if level == 1 {
            // Shouldn't happen for Index3, but handle for completeness
            continue;
        }
        all_map_values_2(inner2, level - 1, &mut res);
    }
    res
}

fn all_map_values_2(
    map: &HashMap<Value, HashMap<Value, Triple>>,
    level: usize,
    res: &mut Vec<Triple>,
) {
    if level == 0 {
        return;
    }
    for inner in map.values() {
        if level == 1 {
            for triple in inner.values() {
                res.push(triple.clone());
            }
        } else {
            // level > 1 shouldn't happen for our structure
            for triple in inner.values() {
                res.push(triple.clone());
            }
        }
    }
}

/// Collect all triples from a level-2 map (attr->value->triple or entity->value->triple).
pub fn all_map_values_level2(map: &HashMap<Value, HashMap<Value, Triple>>) -> Vec<Triple> {
    let mut res = Vec::new();
    for inner in map.values() {
        for triple in inner.values() {
            res.push(triple.clone());
        }
    }
    res
}

/// Collect all triples from a level-3 map (value->triple).
pub fn all_map_values_level1(map: &HashMap<Value, Triple>) -> Vec<Triple> {
    map.values().cloned().collect()
}

// ---------------------------------------------------------------------------
// createStore
// ---------------------------------------------------------------------------

/// Create a new store from a set of triples. Each triple is [eid, aid, value]
/// or [eid, aid, value, created_at].
pub fn create_store(
    attrs_store: &AttrsStore,
    triples: &[Vec<Value>],
    cardinality_inference: Option<bool>,
    use_date_objects: Option<bool>,
) -> Store {
    let mut eav: Index3 = HashMap::new();
    let mut aev: Index3 = HashMap::new();
    let mut vae: Index3 = HashMap::new();

    for triple in triples {
        if triple.len() < 3 {
            continue;
        }
        let eid = &triple[0];
        let aid = &triple[1];
        let v = &triple[2];
        let t = if triple.len() > 3 {
            triple[3].clone()
        } else {
            Value::Int(next_created_at())
        };

        // Look up the attr
        let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
            Some(a) => a,
            None => continue, // skip triples with unknown attrs
        };

        let enhanced = vec![eid.clone(), aid.clone(), v.clone(), t];

        if attr.is_ref() {
            set_in_3(&mut vae, v.clone(), aid.clone(), eid.clone(), enhanced.clone());
        }

        set_in_3(&mut eav, eid.clone(), aid.clone(), v.clone(), enhanced.clone());
        set_in_3(&mut aev, aid.clone(), eid.clone(), v.clone(), enhanced);
    }

    Store {
        eav,
        aev,
        vae,
        cardinality_inference,
        use_date_objects,
    }
}

// ---------------------------------------------------------------------------
// hasTriple / hasEntity
// ---------------------------------------------------------------------------

pub fn has_triple(store: &Store, e: &Value, a: &Value, v: &Value) -> bool {
    get_in_3(&store.eav, e, a, v).is_some()
}

pub fn has_entity(store: &Store, e: &Value) -> bool {
    get_in_1(&store.eav, e).is_some()
}

// ---------------------------------------------------------------------------
// resolveLookupRefs
// ---------------------------------------------------------------------------

/// Resolve lookup refs in a triple.
/// If entity_id is an array [attr_id, value], find the real entity_id by scanning
/// the aev index for a triple with that attr and value.
fn resolve_lookup_refs(store: &Store, triple: &[Value]) -> Option<Triple> {
    if triple.is_empty() {
        return None;
    }

    // Resolve entity lookup ref
    let eid = if let Some(arr) = triple[0].as_array() {
        if arr.len() >= 2 {
            let lookup_a = &arr[0];
            let lookup_v = &arr[1];
            // Scan aev for a matching triple
            let e_maps = store.aev.get(lookup_a)?;
            let all_triples = all_map_values_level2(e_maps);
            let found = all_triples.iter().find(|t| t.len() > 2 && t[2] == *lookup_v)?;
            found[0].clone()
        } else {
            return None;
        }
    } else {
        triple[0].clone()
    };

    if eid.is_null() {
        return None;
    }

    // Resolve value lookup ref (for ref triples)
    if triple.len() >= 3 {
        if let Some(lookup_arr) = triple[2].as_array() {
            if lookup_arr.len() == 2 && store.aev.contains_key(&lookup_arr[0]) {
                let lookup_a = &lookup_arr[0];
                let lookup_v = &lookup_arr[1];
                let e_maps = store.aev.get(lookup_a)?;
                let all_triples = all_map_values_level2(e_maps);
                let found = all_triples
                    .iter()
                    .find(|t| t.len() > 2 && t[2] == *lookup_v)?;
                let resolved_v = found[0].clone();
                let mut result = vec![eid, triple[1].clone(), resolved_v];
                // Carry over remaining elements (created_at, etc.)
                for item in triple.iter().skip(3) {
                    result.push(item.clone());
                }
                return Some(result);
            }
        }
    }

    // No value lookup ref -- just replace eid
    let mut result = vec![eid];
    for item in triple.iter().skip(1) {
        result.push(item.clone());
    }
    Some(result)
}

// ---------------------------------------------------------------------------
// getCreatedAt
// ---------------------------------------------------------------------------

/// Get or generate a created_at timestamp for a triple.
fn get_created_at(store: &Store, triple: &[Value]) -> Value {
    if triple.len() >= 3 {
        // Check if this triple already exists
        if let Some(existing) = get_in_3(&store.eav, &triple[0], &triple[1], &triple[2]) {
            if existing.len() > 3 {
                return existing[3].clone();
            }
        }
    }
    Value::Int(next_created_at())
}

// ---------------------------------------------------------------------------
// addTriple
// ---------------------------------------------------------------------------

/// Add a triple to the store. Handles cardinality-one replacement.
pub fn add_triple(store: &mut Store, attrs_store: &AttrsStore, raw_triple: &[Value]) {
    let triple = match resolve_lookup_refs(store, raw_triple) {
        Some(t) => t,
        None => return,
    };

    if triple.len() < 3 {
        return;
    }

    let eid = &triple[0];
    let aid = &triple[1];
    let v = &triple[2];

    let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
        Some(a) => a,
        None => return,
    };

    // Check for existing triple to reuse created_at
    let existing_t = get_in_3(&store.eav, eid, aid, v)
        .and_then(|t| t.get(3).cloned());

    let t = existing_t.unwrap_or_else(|| get_created_at(store, &triple));

    let enhanced = vec![eid.clone(), aid.clone(), v.clone(), t];

    if attr.has_ea() {
        // Cardinality one: replace the entire value map
        set_in_2_replace(
            &mut store.eav,
            eid.clone(),
            aid.clone(),
            v.clone(),
            enhanced.clone(),
        );
        set_in_2_replace(
            &mut store.aev,
            aid.clone(),
            eid.clone(),
            v.clone(),
            enhanced.clone(),
        );
    } else {
        set_in_3(
            &mut store.eav,
            eid.clone(),
            aid.clone(),
            v.clone(),
            enhanced.clone(),
        );
        set_in_3(
            &mut store.aev,
            aid.clone(),
            eid.clone(),
            v.clone(),
            enhanced.clone(),
        );
    }

    if attr.is_ref() {
        set_in_3(
            &mut store.vae,
            v.clone(),
            aid.clone(),
            eid.clone(),
            enhanced,
        );
    }
}

// ---------------------------------------------------------------------------
// retractTriple
// ---------------------------------------------------------------------------

/// Retract (remove) a triple from the store.
pub fn retract_triple(store: &mut Store, attrs_store: &AttrsStore, raw_triple: &[Value]) {
    let triple = match resolve_lookup_refs(store, raw_triple) {
        Some(t) => t,
        None => return,
    };

    if triple.len() < 3 {
        return;
    }

    let eid = &triple[0];
    let aid = &triple[1];
    let v = &triple[2];

    let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
        Some(a) => a,
        None => return,
    };

    delete_in_map(&mut store.eav, &[eid.clone(), aid.clone(), v.clone()]);
    delete_in_map(&mut store.aev, &[aid.clone(), eid.clone(), v.clone()]);
    if attr.is_ref() {
        delete_in_map(&mut store.vae, &[v.clone(), aid.clone(), eid.clone()]);
    }
}

// ---------------------------------------------------------------------------
// mergeTriple
// ---------------------------------------------------------------------------

/// Deep-merge a value into an existing blob triple.
pub fn merge_triple(store: &mut Store, attrs_store: &AttrsStore, raw_triple: &[Value]) {
    let triple = match resolve_lookup_refs(store, raw_triple) {
        Some(t) => t,
        None => return,
    };

    if triple.len() < 3 {
        return;
    }

    let eid = &triple[0];
    let aid = &triple[1];
    let update = &triple[2];

    let attr = match aid.as_str().and_then(|id| attrs_store.get_attr(id)) {
        Some(a) => a,
        None => return,
    };

    if !attr.is_blob() {
        // merge is only supported for blob attrs
        return;
    }

    // Get current value
    let current_triple = match get_in_2(&store.eav, eid, aid) {
        Some(val_map) => {
            match val_map.values().next() {
                Some(t) => t.clone(),
                None => return,
            }
        }
        None => return,
    };

    let current_value = &current_triple[2];
    let updated_value = immutable_deep_merge(current_value, update);

    let t = if current_triple.len() > 3 {
        current_triple[3].clone()
    } else {
        get_created_at(store, &current_triple)
    };

    let enhanced = vec![eid.clone(), aid.clone(), updated_value.clone(), t];

    // Replace with new value (cardinality one for blobs)
    set_in_2_replace(
        &mut store.eav,
        eid.clone(),
        aid.clone(),
        updated_value.clone(),
        enhanced.clone(),
    );
    set_in_2_replace(
        &mut store.aev,
        aid.clone(),
        eid.clone(),
        updated_value,
        enhanced,
    );
}

// ---------------------------------------------------------------------------
// deleteEntity
// ---------------------------------------------------------------------------

/// Delete an entity and all its triples, with cascade support.
pub fn delete_entity(store: &mut Store, attrs_store: &AttrsStore, args: &[Value]) {
    if args.is_empty() {
        return;
    }

    let lookup = &args[0];
    let etype = args.get(1).and_then(|v| v.as_str());

    // Resolve lookup ref for the entity ID
    let resolved = match resolve_lookup_refs(store, &[lookup.clone()]) {
        Some(t) => t,
        None => return,
    };
    let id = &resolved[0];

    // Collect forward triples to process cascade before modifying
    let cascade_targets: Vec<(Value, String)> = {
        let mut targets = Vec::new();
        if let Some(e_map) = store.eav.get(id) {
            for (a_val, v_map) in e_map.iter() {
                if let Some(aid_str) = a_val.as_str() {
                    if let Some(attr) = attrs_store.get_attr(aid_str) {
                        if attr.on_delete_reverse.as_deref() == Some("cascade") {
                            let triples = all_map_values_level1(v_map);
                            for t in &triples {
                                if t.len() > 2 {
                                    if let Some(rev_etype) = attr.rev_etype() {
                                        targets.push((t[2].clone(), rev_etype.to_string()));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        targets
    };

    // Process on-delete-reverse cascades
    for (target_id, target_etype) in cascade_targets {
        delete_entity(
            store,
            attrs_store,
            &[target_id, Value::String(target_etype)],
        );
    }

    // Delete forward links and attributes
    let attrs_to_delete: Vec<Value> = store
        .eav
        .get(id)
        .map(|e_map| e_map.keys().cloned().collect())
        .unwrap_or_default();

    for a_val in &attrs_to_delete {
        let attr = a_val
            .as_str()
            .and_then(|aid| attrs_store.get_attr(aid));

        let should_delete = match (etype, attr) {
            (None, _) => true,
            (_, None) => true,
            (Some(et), Some(a)) => a.fwd_etype() == et,
        };

        if should_delete {
            delete_in_map(&mut store.aev, &[a_val.clone(), id.clone()]);
            delete_in_map(&mut store.eav, &[id.clone(), a_val.clone()]);
        }
    }

    // Clean up empty eav entry
    if let Some(e_map) = store.eav.get(id) {
        if e_map.is_empty() {
            store.eav.remove(id);
        }
    }

    // Delete reverse links
    let vae_triples: Vec<Triple> = store
        .vae
        .get(id)
        .map(|a_map| all_map_values_level2(a_map))
        .unwrap_or_default();

    // Collect cascade targets from reverse links
    let reverse_cascade_targets: Vec<(Value, String)> = vae_triples
        .iter()
        .filter_map(|triple| {
            if triple.len() < 3 {
                return None;
            }
            let (e, a, _v) = (&triple[0], &triple[1], &triple[2]);
            let attr = a.as_str().and_then(|aid| attrs_store.get_attr(aid))?;
            if attr.on_delete.as_deref() == Some("cascade")
                && attr.rev_etype().map_or(false, |re| Some(re) == etype)
            {
                Some((e.clone(), attr.fwd_etype().to_string()))
            } else {
                None
            }
        })
        .collect();

    for triple in &vae_triples {
        if triple.len() < 3 {
            continue;
        }
        let (e, a, v) = (&triple[0], &triple[1], &triple[2]);
        let attr = a.as_str().and_then(|aid| attrs_store.get_attr(aid));

        let should_delete = match (etype, attr) {
            (None, _) => true,
            (_, None) => true,
            (Some(et), Some(a)) => a.rev_etype().map_or(true, |re| re == et),
        };

        if should_delete {
            delete_in_map(&mut store.eav, &[e.clone(), a.clone(), v.clone()]);
            delete_in_map(&mut store.aev, &[a.clone(), e.clone(), v.clone()]);
            delete_in_map(&mut store.vae, &[v.clone(), a.clone(), e.clone()]);
        }
    }

    // Clean up empty vae entry
    if let Some(v_map) = store.vae.get(id) {
        if v_map.is_empty() {
            store.vae.remove(id);
        }
    }

    // Process on-delete cascades from reverse links
    for (target_id, target_etype) in reverse_cascade_targets {
        delete_entity(
            store,
            attrs_store,
            &[target_id, Value::String(target_etype)],
        );
    }
}

// ---------------------------------------------------------------------------
// getAllTriples
// ---------------------------------------------------------------------------

/// Get all triples from the store.
pub fn get_all_triples(store: &Store) -> Vec<Triple> {
    all_map_values(&store.eav, 3)
}

// ---------------------------------------------------------------------------
// resetIndexMap
// ---------------------------------------------------------------------------

/// Rebuild the triple indexes from scratch. Used after attr changes.
fn reset_index_map(store: &mut Store, attrs_store: &AttrsStore, triples: &[Vec<Value>]) {
    let new_store = create_store(
        attrs_store,
        triples,
        store.cardinality_inference,
        store.use_date_objects,
    );
    store.eav = new_store.eav;
    store.aev = new_store.aev;
    store.vae = new_store.vae;
}

// ---------------------------------------------------------------------------
// applyTxStep
// ---------------------------------------------------------------------------

/// Apply a single transaction step to the store.
/// A tx step is a Vec<Value> where the first element is the action string.
pub fn apply_tx_step(store: &mut Store, attrs_store: &mut AttrsStore, tx_step: &[Value]) {
    if tx_step.is_empty() {
        return;
    }

    let action = match tx_step[0].as_str() {
        Some(a) => a,
        None => return,
    };

    let args = &tx_step[1..];

    match action {
        "add-triple" => {
            add_triple(store, attrs_store, args);
        }
        "deep-merge-triple" => {
            merge_triple(store, attrs_store, args);
        }
        "retract-triple" => {
            retract_triple(store, attrs_store, args);
        }
        "delete-entity" => {
            delete_entity(store, attrs_store, args);
        }
        "add-attr" => {
            if !args.is_empty() {
                // The arg is a JSON representation of an InstantDBAttr
                if let Ok(attr) = serde_json::from_value::<InstantDBAttr>(
                    serde_json::Value::from(args[0].clone()),
                ) {
                    attrs_store.add_attr(attr);
                }
            }
        }
        "delete-attr" => {
            if !args.is_empty() {
                if let Some(attr_id) = args[0].as_str() {
                    if attrs_store.get_attr(attr_id).is_none() {
                        return;
                    }
                    let new_triples: Vec<Vec<Value>> = get_all_triples(store)
                        .into_iter()
                        .filter(|t| t.len() >= 2 && t[1].as_str() != Some(attr_id))
                        .collect();
                    attrs_store.delete_attr(attr_id);
                    reset_index_map(store, attrs_store, &new_triples);
                }
            }
        }
        "update-attr" => {
            if !args.is_empty() {
                if let Ok(partial) = serde_json::from_value::<InstantDBAttr>(
                    serde_json::Value::from(args[0].clone()),
                ) {
                    if attrs_store.get_attr(&partial.id).is_none() {
                        return;
                    }
                    attrs_store.update_attr(partial);
                    let all_triples = get_all_triples(store);
                    reset_index_map(store, attrs_store, &all_triples);
                }
            }
        }
        "restore-attr" | "rule-params" => {
            // no-op
        }
        _ => {
            // Unknown action -- ignore
        }
    }
}

// ---------------------------------------------------------------------------
// transact
// ---------------------------------------------------------------------------

/// Execute a list of transaction steps, returning a new store + attrs_store.
/// This copies the store and attrs_store, then applies the steps in order
/// ([`transact_in_place`]). To apply several lists of steps on top of one
/// another, make one [`Store::working_copy`] and call `transact_in_place`
/// for each list: that costs one copy, not one per list.
pub fn transact(
    store: &Store,
    attrs_store: &AttrsStore,
    tx_steps: &[Vec<Value>],
) -> TransactResult {
    let mut new_store = store.working_copy();
    let mut new_attrs = attrs_store.clone();
    transact_in_place(&mut new_store, &mut new_attrs, tx_steps);
    TransactResult {
        store: new_store,
        attrs_store: new_attrs,
    }
}

/// Execute a list of transaction steps on `store` and `attrs_store`
/// themselves, with no copy.
///
/// As in [`transact`], steps in `create` or `update` mode are kept or
/// dropped by whether their entity exists before any step of this list is
/// applied.
pub fn transact_in_place(store: &mut Store, attrs_store: &mut AttrsStore, tx_steps: &[Vec<Value>]) {
    // Filter tx steps for create/update mode
    let filtered: Vec<&Vec<Value>> = tx_steps
        .iter()
        .filter(|step| {
            if step.len() < 5 {
                return true;
            }
            let action = match step[0].as_str() {
                Some(a) => a,
                None => return true,
            };
            if action != "add-triple" && action != "deep-merge-triple" {
                return true;
            }
            let opts = &step[4];
            let mode = opts.get("mode").and_then(|v| v.as_str());
            match mode {
                Some("create") | Some("update") => {
                    let eid = &step[1];
                    let attr_id = &step[2];

                    // Break up the borrow chain to avoid simultaneous
                    // immutable + mutable borrows on attrs_store.
                    let fwd_etype = attr_id
                        .as_str()
                        .and_then(|aid| attrs_store.get_attr(aid))
                        .map(|attr| attr.fwd_etype().to_string());

                    let pk_id = fwd_etype.and_then(|et| {
                        attrs_store
                            .get_primary_key_attr(&et)
                            .map(|pk| pk.id.clone())
                    });

                    let exists = pk_id
                        .map(|pk_id| {
                            get_in_2(&store.eav, eid, &Value::String(pk_id))
                                .and_then(|v_map| v_map.get(eid))
                                .is_some()
                        })
                        .unwrap_or(false);

                    match mode {
                        Some("create") if exists => false,
                        Some("update") if !exists => false,
                        _ => true,
                    }
                }
                _ => true,
            }
        })
        .collect();

    for step in filtered {
        apply_tx_step(store, attrs_store, step);
    }
}

/// Whether a transaction step changes the attribute catalog (and so must
/// not be applied to a catalog that others share).
pub fn step_changes_attrs(tx_step: &[Value]) -> bool {
    matches!(
        tx_step.first().and_then(|v| v.as_str()),
        Some("add-attr" | "delete-attr" | "update-attr")
    )
}

// ---------------------------------------------------------------------------
// getTriples -- pattern matching query
// ---------------------------------------------------------------------------

/// Determine which index strategy to use based on which pattern parts are present.
/// Returns a string tag like "eav", "ea", "e", "a", "av", "v", or "".
fn which_idx(e: &Value, a: &Value, v: &Value) -> &'static str {
    let has_e = !is_variable(e) && !e.is_null();
    let has_a = !is_variable(a) && !a.is_null();
    let has_v = !is_variable(v) && !v.is_null();

    match (has_e, has_a, has_v) {
        (true, true, true) => "eav",
        (true, true, false) => "ea",
        (true, false, true) => "ev",
        (true, false, false) => "e",
        (false, true, true) => "av",
        (false, true, false) => "a",
        (false, false, true) => "v",
        (false, false, false) => "",
    }
}

/// Check if a value is a datalog variable (string starting with "?").
fn is_variable(v: &Value) -> bool {
    v.as_str().map_or(false, |s| s.starts_with('?'))
}

/// SQL-style LIKE pattern matching.
/// `%` matches any sequence of characters, `_` matches exactly one character,
/// all other characters are literal.
pub(crate) fn sql_like_match(text: &str, pattern: &str, case_sensitive: bool) -> bool {
    let text: Vec<char> = if case_sensitive {
        text.chars().collect()
    } else {
        text.to_lowercase().chars().collect()
    };
    let pattern: Vec<char> = if case_sensitive {
        pattern.chars().collect()
    } else {
        pattern.to_lowercase().chars().collect()
    };

    let n = text.len();
    let m = pattern.len();

    // dp[i][j] = true if text[0..i] matches pattern[0..j]
    let mut dp = vec![vec![false; m + 1]; n + 1];
    dp[0][0] = true;

    // Leading '%' can match empty string
    for j in 1..=m {
        if pattern[j - 1] == '%' {
            dp[0][j] = dp[0][j - 1];
        } else {
            break;
        }
    }

    for i in 1..=n {
        for j in 1..=m {
            let pc = pattern[j - 1];
            if pc == '%' {
                // '%' matches zero or more characters
                dp[i][j] = dp[i][j - 1] || dp[i - 1][j];
            } else if pc == '_' || pc == text[i - 1] {
                // '_' matches any single char, or exact char match
                dp[i][j] = dp[i - 1][j - 1];
            }
        }
    }

    dp[n][m]
}

/// Filter triples from a value-map by a value pattern.
/// Handles $in, $not, $isNull, $comparator, and plain value matching.
fn triples_by_value(
    store: &Store,
    value_map: &HashMap<Value, Triple>,
    v: &Value,
) -> Vec<Triple> {
    let mut res = Vec::new();

    // Check for $not
    if let Some(not_val) = v.get("$not") {
        for (candidate, triple) in value_map {
            if *candidate != *not_val {
                res.push(triple.clone());
            }
        }
        return res;
    }

    // Check for $isNull
    if let Some(is_null_obj) = v.get("$isNull") {
        let attr_id = is_null_obj.get("attrId").and_then(|v| v.as_str());
        let is_null = is_null_obj
            .get("isNull")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let reverse = is_null_obj
            .get("reverse")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        if let Some(attr_id) = attr_id {
            let attr_id_val = Value::String(attr_id.to_string());

            if reverse {
                for (candidate, triple) in value_map {
                    let v_map = store.vae.get(candidate);
                    let is_val_null = v_map
                        .and_then(|m| m.get(&attr_id_val))
                        .is_none();
                    if is_null == is_val_null {
                        res.push(triple.clone());
                    }
                }
            } else {
                let a_map = store.aev.get(&attr_id_val);
                for (candidate, triple) in value_map {
                    let is_val_null = match a_map {
                        None => true,
                        Some(m) => match m.get(candidate) {
                            None => true,
                            Some(inner) => inner.contains_key(&Value::Null),
                        },
                    };
                    if is_null == is_val_null {
                        res.push(triple.clone());
                    }
                }
            }
        }
        return res;
    }

    // Check for $comparator
    if v.get("$comparator").is_some() {
        let op_type = v.get("$op_type").and_then(|v| v.as_str()).unwrap_or("");
        let cmp_val = v.get("$val");

        match op_type {
            "like" | "ilike" => {
                let case_sensitive = v
                    .get("$case_sensitive")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let pattern_str = cmp_val.and_then(|v| v.as_str()).unwrap_or("");
                for (candidate, triple) in value_map {
                    if let Some(s) = candidate.as_str() {
                        if sql_like_match(s, pattern_str, case_sensitive) {
                            res.push(triple.clone());
                        }
                    }
                }
                return res;
            }
            "gt" | "gte" | "lt" | "lte" => {
                if let Some(cmp_val) = cmp_val {
                    for (candidate, triple) in value_map {
                        let ord = candidate.partial_cmp(cmp_val);
                        let pass = match (op_type, ord) {
                            ("gt", Some(std::cmp::Ordering::Greater)) => true,
                            ("gte", Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)) => true,
                            ("lt", Some(std::cmp::Ordering::Less)) => true,
                            ("lte", Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)) => true,
                            _ => false,
                        };
                        if pass {
                            res.push(triple.clone());
                        }
                    }
                }
                return res;
            }
            _ => {
                // Unknown comparator type, return all and let caller handle
                return all_map_values_level1(value_map);
            }
        }
    }

    // Check for $in or in
    let values = v
        .get("$in")
        .or_else(|| v.get("in"))
        .and_then(|v| v.as_array());

    if let Some(vals) = values {
        for val in vals {
            if let Some(triple) = value_map.get(val) {
                res.push(triple.clone());
            }
        }
        return res;
    }

    // Check if v is an args map (has special keys) -- skip matching
    if v.is_object() {
        let obj = v.as_object().unwrap();
        let special_keys = ["in", "$in", "$not", "$isNull", "$comparator"];
        if special_keys.iter().any(|k| obj.contains_key(*k)) {
            return all_map_values_level1(value_map);
        }
    }

    // Plain value match
    if let Some(triple) = value_map.get(v) {
        res.push(triple.clone());
    }

    res
}

/// Get triples matching a pattern [e, a, v].
/// Each element can be a concrete value or a variable (string starting with "?").
/// Variables act as wildcards.
pub fn get_triples(store: &Store, pattern: &[Value]) -> Vec<Triple> {
    let e = pattern.get(0).cloned().unwrap_or(Value::Null);
    let a = pattern.get(1).cloned().unwrap_or(Value::Null);
    let v = pattern.get(2).cloned().unwrap_or(Value::Null);

    let idx = which_idx(&e, &a, &v);

    match idx {
        "e" => {
            // entity only -> all triples for this entity
            match store.eav.get(&e) {
                Some(e_map) => all_map_values_level2(e_map),
                None => Vec::new(),
            }
        }
        "ea" => {
            // entity + attr -> all values for this entity-attr pair
            match get_in_2(&store.eav, &e, &a) {
                Some(v_map) => all_map_values_level1(v_map),
                None => Vec::new(),
            }
        }
        "eav" => {
            // All three specified -> direct lookup with value filtering
            match get_in_2(&store.eav, &e, &a) {
                Some(v_map) => triples_by_value(store, v_map, &v),
                None => Vec::new(),
            }
        }
        "ev" => {
            // entity + value -> scan all attrs for this entity
            match store.eav.get(&e) {
                Some(e_map) => {
                    let mut res = Vec::new();
                    for a_map in e_map.values() {
                        res.extend(triples_by_value(store, a_map, &v));
                    }
                    res
                }
                None => Vec::new(),
            }
        }
        "a" => {
            // attr only -> use aev index
            match store.aev.get(&a) {
                Some(a_map) => all_map_values_level2(a_map),
                None => Vec::new(),
            }
        }
        "av" => {
            // attr + value -> scan aev index
            match store.aev.get(&a) {
                Some(a_map) => {
                    let mut res = Vec::new();
                    for e_map in a_map.values() {
                        res.extend(triples_by_value(store, e_map, &v));
                    }
                    res
                }
                None => Vec::new(),
            }
        }
        "v" => {
            // value only -> full scan
            let mut res = Vec::new();
            for e_map in store.eav.values() {
                for a_map in e_map.values() {
                    res.extend(triples_by_value(store, a_map, &v));
                }
            }
            res
        }
        _ => {
            // No constraints -> all triples
            all_map_values(&store.eav, 3)
        }
    }
}

// ---------------------------------------------------------------------------
// getAsObject
// ---------------------------------------------------------------------------

/// Get an entity as an object using its blob attrs.
/// `blob_attrs` is a map of label -> InstantDBAttr for the entity's type.
pub fn get_as_object(
    store: &Store,
    blob_attrs: Option<&HashMap<String, InstantDBAttr>>,
    e: &Value,
) -> Value {
    let mut map = std::collections::BTreeMap::new();

    let attrs = match blob_attrs {
        Some(a) => a,
        None => return Value::Object(map),
    };

    for (label, attr) in attrs {
        let attr_id = Value::String(attr.id.clone());
        if let Some(v_map) = get_in_2(&store.eav, e, &attr_id) {
            let triples = all_map_values_level1(v_map);
            for triple in &triples {
                if triple.len() > 2 {
                    map.insert(label.clone(), triple[2].clone());
                }
            }
        }
    }

    Value::Object(map)
}

// ---------------------------------------------------------------------------
// toJSON / fromJSON
// ---------------------------------------------------------------------------

/// Serialize the store to a Value for persistence.
pub fn store_to_json(store: &Store) -> Value {
    let triples = get_all_triples(store);
    let triples_val: Vec<Value> = triples
        .into_iter()
        .map(|t| Value::Array(t))
        .collect();

    let mut map = std::collections::BTreeMap::new();
    map.insert("triples".to_string(), Value::Array(triples_val));
    map.insert(
        "cardinalityInference".to_string(),
        match store.cardinality_inference {
            Some(b) => Value::Bool(b),
            None => Value::Null,
        },
    );
    map.insert(
        "useDateObjects".to_string(),
        match store.use_date_objects {
            Some(b) => Value::Bool(b),
            None => Value::Null,
        },
    );
    map.insert("version".to_string(), Value::Int(1));
    Value::Object(map)
}

/// Deserialize a store from a JSON Value.
pub fn store_from_json(attrs_store: &AttrsStore, json: &Value) -> Store {
    let triples: Vec<Vec<Value>> = json
        .get("triples")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_array().cloned())
                .collect()
        })
        .unwrap_or_default();

    let cardinality_inference = json
        .get("cardinalityInference")
        .and_then(|v| v.as_bool());

    let use_date_objects = json
        .get("useDateObjects")
        .and_then(|v| v.as_bool());

    create_store(attrs_store, &triples, cardinality_inference, use_date_objects)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::val;
    use std::collections::HashMap;

    /// Build a minimal blob attr for testing.
    fn blob_attr(id: &str, etype: &str, label: &str, cardinality: &str) -> InstantDBAttr {
        InstantDBAttr {
            id: id.into(),
            value_type: "blob".into(),
            cardinality: cardinality.into(),
            forward_identity: ("fwd".into(), etype.into(), label.into()),
            reverse_identity: None,
            unique: false,
            index: false,
            required: false,
            primary: false,
            inferred_types: None,
            catalog: None,
            on_delete: None,
            on_delete_reverse: None,
            checked_data_type: None,
            indexing: None,
            setting_unique: None,
            is_unsynced: None,
        }
    }

    fn ref_attr(
        id: &str,
        fwd_etype: &str,
        fwd_label: &str,
        rev_etype: &str,
        rev_label: &str,
    ) -> InstantDBAttr {
        InstantDBAttr {
            id: id.into(),
            value_type: "ref".into(),
            cardinality: "many".into(),
            forward_identity: ("fwd".into(), fwd_etype.into(), fwd_label.into()),
            reverse_identity: Some(("rev".into(), rev_etype.into(), rev_label.into())),
            unique: false,
            index: false,
            required: false,
            primary: false,
            inferred_types: None,
            catalog: None,
            on_delete: None,
            on_delete_reverse: None,
            checked_data_type: None,
            indexing: None,
            setting_unique: None,
            is_unsynced: None,
        }
    }

    fn setup_simple() -> (Store, AttrsStore) {
        reset_seed();
        let mut attrs = HashMap::new();
        attrs.insert("a-handle".into(), blob_attr("a-handle", "users", "handle", "one"));
        attrs.insert("a-name".into(), blob_attr("a-name", "users", "name", "one"));
        attrs.insert("a-id".into(), blob_attr("a-id", "users", "id", "one"));

        let attrs_store = AttrsStore::new(attrs, None);

        let triples = vec![
            vec![
                val!("user-1"),
                val!("a-handle"),
                val!("alice"),
            ],
            vec![
                val!("user-1"),
                val!("a-name"),
                val!("Alice Smith"),
            ],
            vec![
                val!("user-1"),
                val!("a-id"),
                val!("user-1"),
            ],
            vec![
                val!("user-2"),
                val!("a-handle"),
                val!("bob"),
            ],
            vec![
                val!("user-2"),
                val!("a-name"),
                val!("Bob Jones"),
            ],
            vec![
                val!("user-2"),
                val!("a-id"),
                val!("user-2"),
            ],
        ];

        let store = create_store(&attrs_store, &triples, None, None);
        (store, attrs_store)
    }

    fn setup_with_refs() -> (Store, AttrsStore) {
        reset_seed();
        let mut attrs = HashMap::new();
        attrs.insert("a-handle".into(), blob_attr("a-handle", "users", "handle", "one"));
        attrs.insert("a-title".into(), blob_attr("a-title", "posts", "title", "one"));
        attrs.insert(
            "a-author".into(),
            ref_attr("a-author", "posts", "author", "users", "posts"),
        );

        let attrs_store = AttrsStore::new(attrs, None);

        let triples = vec![
            vec![val!("user-1"), val!("a-handle"), val!("alice")],
            vec![val!("post-1"), val!("a-title"), val!("Hello World")],
            vec![val!("post-1"), val!("a-author"), val!("user-1")],
        ];

        let store = create_store(&attrs_store, &triples, None, None);
        (store, attrs_store)
    }

    #[test]
    fn create_store_indexes_triples() {
        let (store, _) = setup_simple();

        // eav: entity -> attr -> value -> triple
        assert!(store.eav.contains_key(&val!("user-1")));
        assert!(store.eav.contains_key(&val!("user-2")));

        // aev: attr -> entity -> value -> triple
        assert!(store.aev.contains_key(&val!("a-handle")));
        assert!(store.aev.contains_key(&val!("a-name")));

        // All triples should be 6 (3 per user)
        let all = get_all_triples(&store);
        assert_eq!(all.len(), 6);
    }

    #[test]
    fn create_store_with_refs_populates_vae() {
        let (store, _) = setup_with_refs();

        // VAE should have an entry for user-1 (the ref value)
        assert!(store.vae.contains_key(&val!("user-1")));
        let a_map = store.vae.get(&val!("user-1")).unwrap();
        assert!(a_map.contains_key(&val!("a-author")));
    }

    #[test]
    fn get_triples_all() {
        let (store, _) = setup_simple();
        let result = get_triples(&store, &[]);
        assert_eq!(result.len(), 6);
    }

    #[test]
    fn get_triples_by_entity() {
        let (store, _) = setup_simple();
        let result = get_triples(&store, &[val!("user-1"), val!("?a"), val!("?v")]);
        assert_eq!(result.len(), 3); // handle, name, id
    }

    #[test]
    fn get_triples_by_attr() {
        let (store, _) = setup_simple();
        let result = get_triples(&store, &[val!("?e"), val!("a-handle"), val!("?v")]);
        assert_eq!(result.len(), 2); // alice and bob
    }

    #[test]
    fn get_triples_exact() {
        let (store, _) = setup_simple();
        let result = get_triples(
            &store,
            &[val!("user-1"), val!("a-handle"), val!("alice")],
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0][0], val!("user-1"));
        assert_eq!(result[0][2], val!("alice"));
    }

    #[test]
    fn add_triple_basic() {
        let (mut store, attrs_store) = setup_simple();
        add_triple(
            &mut store,
            &attrs_store,
            &[val!("user-3"), val!("a-handle"), val!("charlie")],
        );

        let result = get_triples(&store, &[val!("user-3"), val!("?a"), val!("?v")]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0][2], val!("charlie"));
    }

    #[test]
    fn add_triple_cardinality_one_replaces() {
        let (mut store, attrs_store) = setup_simple();

        // Alice currently has handle "alice"
        let before = get_triples(
            &store,
            &[val!("user-1"), val!("a-handle"), val!("?v")],
        );
        assert_eq!(before.len(), 1);
        assert_eq!(before[0][2], val!("alice"));

        // Update to "alice2"
        add_triple(
            &mut store,
            &attrs_store,
            &[val!("user-1"), val!("a-handle"), val!("alice2")],
        );

        let after = get_triples(
            &store,
            &[val!("user-1"), val!("a-handle"), val!("?v")],
        );
        assert_eq!(after.len(), 1);
        assert_eq!(after[0][2], val!("alice2"));
    }

    #[test]
    fn retract_triple_basic() {
        let (mut store, attrs_store) = setup_simple();

        retract_triple(
            &mut store,
            &attrs_store,
            &[val!("user-1"), val!("a-handle"), val!("alice")],
        );

        let result = get_triples(
            &store,
            &[val!("user-1"), val!("a-handle"), val!("?v")],
        );
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn retract_ref_triple_cleans_vae() {
        let (mut store, attrs_store) = setup_with_refs();

        // Before: vae has user-1 -> a-author -> post-1
        assert!(store.vae.contains_key(&val!("user-1")));

        retract_triple(
            &mut store,
            &attrs_store,
            &[val!("post-1"), val!("a-author"), val!("user-1")],
        );

        // After: vae should no longer have the entry
        let still_has = store
            .vae
            .get(&val!("user-1"))
            .and_then(|m| m.get(&val!("a-author")))
            .and_then(|m| m.get(&val!("post-1")));
        assert!(still_has.is_none());
    }

    #[test]
    fn merge_triple_deep_merges() {
        reset_seed();
        let mut attrs = HashMap::new();
        attrs.insert(
            "a-state".into(),
            blob_attr("a-state", "games", "state", "one"),
        );
        let attrs_store = AttrsStore::new(attrs, None);

        let initial = val!({"score": 100_i64, "level": 2_i64});
        let triples = vec![
            vec![val!("game-1"), val!("a-state"), initial],
        ];
        let mut store = create_store(&attrs_store, &triples, None, None);

        let update = val!({"score": null, "lives": 3_i64});
        merge_triple(
            &mut store,
            &attrs_store,
            &[val!("game-1"), val!("a-state"), update],
        );

        let result = get_triples(
            &store,
            &[val!("game-1"), val!("a-state"), val!("?v")],
        );
        assert_eq!(result.len(), 1);
        let state = &result[0][2];
        // score should be removed (null), level kept, lives added
        assert!(state.get("score").is_none());
        assert_eq!(state.get("level").and_then(|v| v.as_i64()), Some(2));
        assert_eq!(state.get("lives").and_then(|v| v.as_i64()), Some(3));
    }

    #[test]
    fn delete_entity_basic() {
        let (mut store, attrs_store) = setup_simple();

        // user-1 has 3 triples
        let before = get_triples(&store, &[val!("user-1"), val!("?a"), val!("?v")]);
        assert_eq!(before.len(), 3);

        delete_entity(&mut store, &attrs_store, &[val!("user-1")]);

        let after = get_triples(&store, &[val!("user-1"), val!("?a"), val!("?v")]);
        assert_eq!(after.len(), 0);
    }

    #[test]
    fn delete_entity_cleans_reverse_refs() {
        let (mut store, attrs_store) = setup_with_refs();

        // Before: post-1 -> a-author -> user-1 exists in vae
        let before_vae = store.vae.get(&val!("user-1"));
        assert!(before_vae.is_some());

        delete_entity(
            &mut store,
            &attrs_store,
            &[val!("post-1"), val!("posts")],
        );

        // After: post-1's triples should be gone
        let after = get_triples(&store, &[val!("post-1"), val!("?a"), val!("?v")]);
        assert_eq!(after.len(), 0);
    }

    #[test]
    fn has_triple_and_entity() {
        let (store, _) = setup_simple();
        assert!(has_triple(
            &store,
            &val!("user-1"),
            &val!("a-handle"),
            &val!("alice"),
        ));
        assert!(!has_triple(
            &store,
            &val!("user-1"),
            &val!("a-handle"),
            &val!("nobody"),
        ));
        assert!(has_entity(&store, &val!("user-1")));
        assert!(!has_entity(&store, &val!("user-99")));
    }

    #[test]
    fn store_json_roundtrip() {
        let (store, attrs_store) = setup_simple();
        let json = store_to_json(&store);
        let restored = store_from_json(&attrs_store, &json);

        let original_triples = get_all_triples(&store);
        let restored_triples = get_all_triples(&restored);
        assert_eq!(original_triples.len(), restored_triples.len());
    }

    #[test]
    fn get_triples_with_not() {
        let (store, _) = setup_simple();
        // Get all handles that are NOT "alice"
        let not_val = val!({"$not": "alice"});
        let result = get_triples(
            &store,
            &[val!("?e"), val!("a-handle"), not_val],
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0][2], val!("bob"));
    }

    #[test]
    fn get_triples_with_in() {
        let (store, _) = setup_simple();
        // Get handles matching "alice" or "bob"
        let in_val = val!({"$in": ["alice", "bob"]});
        let result = get_triples(
            &store,
            &[val!("?e"), val!("a-handle"), in_val],
        );
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn get_as_object_basic() {
        let (store, _) = setup_simple();
        let mut blob_map = HashMap::new();
        blob_map.insert(
            "handle".to_string(),
            blob_attr("a-handle", "users", "handle", "one"),
        );
        blob_map.insert(
            "name".to_string(),
            blob_attr("a-name", "users", "name", "one"),
        );

        let obj = get_as_object(&store, Some(&blob_map), &val!("user-1"));
        assert_eq!(obj.get("handle").and_then(|v| v.as_str()), Some("alice"));
        assert_eq!(
            obj.get("name").and_then(|v| v.as_str()),
            Some("Alice Smith")
        );
    }

    #[test]
    fn transact_add_triple() {
        let (store, attrs_store) = setup_simple();
        let steps = vec![vec![
            val!("add-triple"),
            val!("user-3"),
            val!("a-handle"),
            val!("charlie"),
        ]];

        let result = transact(&store, &attrs_store, &steps);
        let triples = get_triples(
            &result.store,
            &[val!("user-3"), val!("?a"), val!("?v")],
        );
        assert_eq!(triples.len(), 1);
        assert_eq!(triples[0][2], val!("charlie"));

        // Original store unchanged
        let original = get_triples(&store, &[val!("user-3"), val!("?a"), val!("?v")]);
        assert_eq!(original.len(), 0);
    }

    #[test]
    fn transact_retract() {
        let (store, attrs_store) = setup_simple();
        let steps = vec![vec![
            val!("retract-triple"),
            val!("user-1"),
            val!("a-handle"),
            val!("alice"),
        ]];

        let result = transact(&store, &attrs_store, &steps);
        let triples = get_triples(
            &result.store,
            &[val!("user-1"), val!("a-handle"), val!("?v")],
        );
        assert_eq!(triples.len(), 0);
    }
}
