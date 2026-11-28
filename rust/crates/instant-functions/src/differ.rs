//! ┌─────────────────────────────────────────────────────────┐
//! │  DIFFER                                                 │
//! │  Snapshot-to-CRUD event diffing engine                  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  QueryStream yields full snapshots. The differ compares │
//! │  consecutive snapshots to emit typed CRUD events:       │
//! │                                                         │
//! │  prev: {a: Todo, b: Todo}                               │
//! │  curr: {      b: Todo', c: Todo}                        │
//! │                                                         │
//! │  diff → [Deleted(a), Updated(b→b'), Created(c)]         │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: InstantDB subscriptions push query snapshots.     │
//! │  Diffing detects creates (entered), updates, and        │
//! │  deletes (left) in deterministic row-id order, and      │
//! │  supports committing a row only after its handler       │
//! │  succeeds (`diff_against_overlay` + `commit`).          │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)] below and               │
//! │             tests/runtime_reliability.rs                │
//! │  EDGE CASES: Empty→populated, populated→empty,          │
//! │              no changes, mixed create+update+delete,    │
//! │              identical snapshots (0 events),            │
//! │              deterministic BTreeMap ordering            │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial implementation                      │
//! │  • v0.2.0 — BTreeMap deterministic ordering and         │
//! │             non-mutating overlay diff + commit          │
//! └─────────────────────────────────────────────────────────┘

use std::collections::{BTreeMap, BTreeSet, HashMap};

/// A CRUD event detected by the snapshot differ.
#[derive(Debug, Clone)]
pub enum TriggerEvent<V: Clone> {
    /// A row appeared that wasn't in the previous snapshot (entered the query window).
    Created { id: String, data: V },
    /// A row exists in both snapshots but its value changed.
    Updated { id: String, data: V, previous: V },
    /// A row disappeared from the current snapshot (left the query window).
    Deleted { id: String, data: V },
}

/// Compares consecutive query snapshots to emit CRUD events in deterministic
/// row-id order.
///
/// Generic over any value type that supports `Clone + PartialEq`.
/// Used with `instant_core::value::Value` in the runtime,
/// or with typed `InstantEntity` structs in user code.
pub struct SnapshotDiffer<V: Clone + PartialEq> {
    previous: BTreeMap<String, V>,
}

impl<V: Clone + PartialEq> SnapshotDiffer<V> {
    /// Create a new differ with an empty previous snapshot.
    pub fn new() -> Self {
        Self {
            previous: BTreeMap::new(),
        }
    }

    /// Compare the current rows against the previous snapshot.
    ///
    /// Returns a list of CRUD events in deterministic row-id order and updates
    /// the internal state so the next call diffs against this snapshot.
    ///
    /// `current_rows` is a list of `(id, entity)` pairs extracted
    /// from the subscription's query result.
    pub fn diff(&mut self, current_rows: Vec<(String, V)>) -> Vec<TriggerEvent<V>> {
        let current: BTreeMap<String, V> = current_rows.into_iter().collect();
        let events = Self::compute_diff(&self.previous, &current, None);
        self.previous = current;
        events
    }

    /// Compare `current_rows` against the committed snapshot overlaid with any
    /// in-flight transitions, **without** mutating the committed snapshot.
    ///
    /// For any row id present in `overlay`, its baseline is `overlay[id]`
    /// (`Some(v)` if an in-flight create/update targets `v`, or `None` if an
    /// in-flight delete is pending); otherwise its baseline is `self.previous.get(id)`.
    ///
    /// Call [`commit`](Self::commit) once a row's handlers actually succeed so
    /// failed or undecodable rows are never silently marked seen.
    pub fn diff_against_overlay(
        &self,
        current_rows: Vec<(String, V)>,
        overlay: &HashMap<String, Option<V>>,
    ) -> Vec<TriggerEvent<V>> {
        let current: BTreeMap<String, V> = current_rows.into_iter().collect();
        Self::compute_diff(&self.previous, &current, Some(overlay))
    }

    /// Commit a single row's settled state into the snapshot (`Some(v)` for a
    /// created or updated row, `None` for a deleted row).
    pub fn commit(&mut self, id: String, value: Option<V>) {
        match value {
            Some(v) => {
                self.previous.insert(id, v);
            }
            None => {
                self.previous.remove(&id);
            }
        }
    }

    /// Look up the last committed value for a row id.
    pub fn get(&self, id: &str) -> Option<&V> {
        self.previous.get(id)
    }

    /// Compare a single row's latest snapshot value against its committed
    /// value without mutating committed state.
    pub fn diff_row(&self, id: &str, latest: Option<&V>) -> Option<TriggerEvent<V>> {
        match (self.previous.get(id), latest) {
            (None, Some(new_val)) => Some(TriggerEvent::Created {
                id: id.to_string(),
                data: new_val.clone(),
            }),
            (Some(old_val), Some(new_val)) if old_val != new_val => Some(TriggerEvent::Updated {
                id: id.to_string(),
                data: new_val.clone(),
                previous: old_val.clone(),
            }),
            (Some(old_val), None) => Some(TriggerEvent::Deleted {
                id: id.to_string(),
                data: old_val.clone(),
            }),
            _ => None,
        }
    }

    /// Iterate over all currently committed row ids in sorted order.
    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.previous.keys()
    }

    /// How many rows are in the committed snapshot.
    pub fn len(&self) -> usize {
        self.previous.len()
    }

    /// Whether the differ has an empty snapshot.
    pub fn is_empty(&self) -> bool {
        self.previous.is_empty()
    }

    fn compute_diff(
        previous: &BTreeMap<String, V>,
        current: &BTreeMap<String, V>,
        overlay: Option<&HashMap<String, Option<V>>>,
    ) -> Vec<TriggerEvent<V>> {
        let baseline_of = |id: &str| -> Option<&V> {
            if let Some(ov) = overlay {
                if let Some(entry) = ov.get(id) {
                    return entry.as_ref();
                }
            }
            previous.get(id)
        };

        let mut events = Vec::new();

        // Created: in current, absent from baseline (sorted by id via BTreeMap).
        for (id, entity) in current {
            if baseline_of(id).is_none() {
                events.push(TriggerEvent::Created {
                    id: id.clone(),
                    data: entity.clone(),
                });
            }
        }

        // Deleted: present in baseline, absent from current (sorted by id via BTreeSet).
        let mut candidate_deleted: BTreeSet<&str> =
            previous.keys().map(String::as_str).collect();
        if let Some(ov) = overlay {
            for k in ov.keys() {
                candidate_deleted.insert(k.as_str());
            }
        }
        for id in candidate_deleted {
            if !current.contains_key(id) {
                if let Some(old_val) = baseline_of(id) {
                    events.push(TriggerEvent::Deleted {
                        id: id.to_string(),
                        data: old_val.clone(),
                    });
                }
            }
        }

        // Updated: in both baseline and current, with a changed value (sorted by id).
        for (id, new_val) in current {
            if let Some(old_val) = baseline_of(id) {
                if old_val != new_val {
                    events.push(TriggerEvent::Updated {
                        id: id.clone(),
                        data: new_val.clone(),
                        previous: old_val.clone(),
                    });
                }
            }
        }

        events
    }
}

impl<V: Clone + PartialEq> Default for SnapshotDiffer<V> {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::schema::{attr_boolean, attr_string, EntityDef};
    use instant_core::typed::InstantEntity;
    use instant_core::value::Value;
    use std::collections::{BTreeMap, HashMap};

    #[derive(Debug, Clone, PartialEq)]
    struct Todo {
        title: String,
        done: bool,
    }

    impl InstantEntity for Todo {
        const COLLECTION_NAME: &'static str = "todos";

        fn entity_def() -> EntityDef {
            let mut attrs = HashMap::new();
            attrs.insert("title".into(), attr_string());
            attrs.insert("done".into(), attr_boolean());
            EntityDef { attrs }
        }

        fn to_value(&self) -> Value {
            let mut map = BTreeMap::new();
            map.insert("title".to_string(), Value::from(self.title.as_str()));
            map.insert("done".to_string(), Value::Bool(self.done));
            Value::Object(map)
        }

        fn from_value(v: &Value) -> Result<Self, String> {
            let obj = v.as_object().ok_or("expected object")?;
            Ok(Todo {
                title: obj
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                done: obj.get("done").and_then(|v| v.as_bool()).unwrap_or(false),
            })
        }
    }

    fn todo(title: &str, done: bool) -> Todo {
        Todo {
            title: title.to_string(),
            done,
        }
    }

    #[test]
    fn empty_to_three_rows_emits_three_created_in_sorted_order() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        let events = differ.diff(vec![
            ("c".into(), todo("Read book", true)),
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
        ]);

        let ids: Vec<&str> = events
            .iter()
            .filter_map(|e| match e {
                TriggerEvent::Created { id, .. } => Some(id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(ids, vec!["a", "b", "c"]);
        assert_eq!(differ.len(), 3);
    }

    #[test]
    fn same_snapshot_emits_zero_events() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        let rows = vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
            ("c".into(), todo("Read book", true)),
        ];
        differ.diff(rows.clone());
        let events = differ.diff(rows);
        assert!(events.is_empty());
    }

    #[test]
    fn removed_row_emits_deleted_with_last_known_data() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
            ("c".into(), todo("Read book", true)),
        ]);

        let events = differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("c".into(), todo("Read book", true)),
        ]);

        let deleted: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                TriggerEvent::Deleted { id, data } => Some((id.as_str(), data)),
                _ => None,
            })
            .collect();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].0, "b");
        assert_eq!(deleted[0].1.title, "Walk dog");
    }

    #[test]
    fn field_change_emits_updated_with_previous_and_new() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        differ.diff(vec![("a".into(), todo("Buy milk", false))]);

        let events = differ.diff(vec![("a".into(), todo("Buy milk", true))]);

        let updated: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                TriggerEvent::Updated { id, data, previous } => Some((id.as_str(), data, previous)),
                _ => None,
            })
            .collect();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].0, "a");
        assert!(updated[0].1.done);
        assert!(!updated[0].2.done);
    }

    #[test]
    fn mixed_create_update_delete_in_same_snapshot() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
        ]);

        let events = differ.diff(vec![
            ("b".into(), todo("Walk dog", true)),
            ("c".into(), todo("New task", false)),
        ]);

        let mut created = 0;
        let mut updated = 0;
        let mut deleted = 0;
        for e in &events {
            match e {
                TriggerEvent::Created { .. } => created += 1,
                TriggerEvent::Updated { .. } => updated += 1,
                TriggerEvent::Deleted { .. } => deleted += 1,
            }
        }
        assert_eq!(created, 1);
        assert_eq!(updated, 1);
        assert_eq!(deleted, 1);
    }

    #[test]
    fn populated_to_empty_emits_all_deleted() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
        ]);

        let events = differ.diff(vec![]);
        let deleted: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, TriggerEvent::Deleted { .. }))
            .collect();
        assert_eq!(deleted.len(), 2);
        assert!(differ.is_empty());
    }

    #[test]
    fn empty_to_empty_emits_nothing() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        let events = differ.diff(vec![]);
        assert!(events.is_empty());
        assert!(differ.is_empty());
    }

    #[test]
    fn diff_against_overlay_does_not_mutate_until_commit() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        let empty_overlay = HashMap::new();
        let evs = differ.diff_against_overlay(
            vec![("a".into(), todo("v1", false))],
            &empty_overlay,
        );
        assert_eq!(evs.len(), 1);
        assert!(matches!(&evs[0], TriggerEvent::Created { id, .. } if id == "a"));
        assert_eq!(differ.len(), 0, "uncommitted row must not enter snapshot");

        // While v1 is in flight, the same snapshot emits nothing; v2 emits Updated(v1 -> v2).
        let mut overlay = HashMap::new();
        overlay.insert("a".to_string(), Some(todo("v1", false)));
        assert!(differ
            .diff_against_overlay(vec![("a".into(), todo("v1", false))], &overlay)
            .is_empty());
        let evs2 = differ.diff_against_overlay(vec![("a".into(), todo("v2", true))], &overlay);
        assert_eq!(evs2.len(), 1);
        assert!(matches!(
            &evs2[0],
            TriggerEvent::Updated { id, data, previous }
                if id == "a" && data.title == "v2" && previous.title == "v1"
        ));

        // Commit v2 and verify snapshot holds it.
        differ.commit("a".into(), Some(todo("v2", true)));
        assert_eq!(differ.len(), 1);
        assert_eq!(differ.get("a").unwrap().title, "v2");
    }
}
