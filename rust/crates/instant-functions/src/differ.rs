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
//! │  WHY: InstantDB subscriptions push full query results,  │
//! │  not row-level change events. Diffing is needed to      │
//! │  detect creates, updates, and deletes.                  │
//! │                                                         │
//! │  ALTERNATIVES: Server-side change feeds (not available  │
//! │  in InstantDB). Triple-level diffing (too low-level     │
//! │  for user-facing triggers).                             │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)] below                   │
//! │  EDGE CASES: Empty→populated, populated→empty,          │
//! │              no changes, mixed create+update+delete,     │
//! │              identical snapshots (0 events)              │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial implementation                      │
//! └─────────────────────────────────────────────────────────┘

use instant_core::typed::InstantEntity;
use std::collections::HashMap;

/// A CRUD event detected by the snapshot differ.
#[derive(Debug, Clone)]
pub enum TriggerEvent<E: InstantEntity> {
    /// A row appeared that wasn't in the previous snapshot.
    Created { id: String, data: E },
    /// A row exists in both snapshots but its value changed.
    Updated {
        id: String,
        data: E,
        previous: E,
    },
    /// A row disappeared from the current snapshot.
    Deleted { id: String, data: E },
}

/// Compares consecutive query snapshots to emit typed CRUD events.
///
/// Holds the previous snapshot in memory (keyed by row id).
/// Each call to `diff()` updates the internal state and returns
/// the events detected between the old and new snapshots.
pub struct SnapshotDiffer<E: InstantEntity + Clone> {
    previous: HashMap<String, E>,
}

impl<E: InstantEntity + Clone> SnapshotDiffer<E> {
    /// Create a new differ with an empty previous snapshot.
    pub fn new() -> Self {
        Self {
            previous: HashMap::new(),
        }
    }

    /// Compare the current rows against the previous snapshot.
    ///
    /// Returns a list of CRUD events and updates the internal state
    /// so the next call diffs against this snapshot.
    ///
    /// `current_rows` is a list of `(id, entity)` pairs extracted
    /// from the subscription's query result.
    pub fn diff(&mut self, current_rows: Vec<(String, E)>) -> Vec<TriggerEvent<E>> {
        let mut events = Vec::new();
        let current: HashMap<String, E> = current_rows.into_iter().collect();

        // Created: in current but not in previous
        for (id, entity) in &current {
            if !self.previous.contains_key(id) {
                events.push(TriggerEvent::Created {
                    id: id.clone(),
                    data: entity.clone(),
                });
            }
        }

        // Deleted: in previous but not in current
        for (id, entity) in &self.previous {
            if !current.contains_key(id) {
                events.push(TriggerEvent::Deleted {
                    id: id.clone(),
                    data: entity.clone(),
                });
            }
        }

        // Updated: in both, but values differ
        for (id, new_entity) in &current {
            if let Some(old_entity) = self.previous.get(id) {
                if old_entity.to_value() != new_entity.to_value() {
                    events.push(TriggerEvent::Updated {
                        id: id.clone(),
                        data: new_entity.clone(),
                        previous: old_entity.clone(),
                    });
                }
            }
        }

        self.previous = current;
        events
    }

    /// How many rows are in the current snapshot.
    pub fn len(&self) -> usize {
        self.previous.len()
    }

    /// Whether the differ has an empty snapshot.
    pub fn is_empty(&self) -> bool {
        self.previous.is_empty()
    }
}

impl<E: InstantEntity + Clone> Default for SnapshotDiffer<E> {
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

    // ── Phase 1 tests ───────────────────────────────────────

    #[test]
    fn empty_to_three_rows_emits_three_created() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        let events = differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
            ("c".into(), todo("Read book", true)),
        ]);

        let created: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, TriggerEvent::Created { .. }))
            .collect();
        assert_eq!(created.len(), 3);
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
        differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
        ]);

        let events = differ.diff(vec![
            ("a".into(), todo("Buy milk", true)), // done flipped
        ]);

        let updated: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                TriggerEvent::Updated {
                    id,
                    data,
                    previous,
                } => Some((id.as_str(), data, previous)),
                _ => None,
            })
            .collect();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].0, "a");
        assert!(updated[0].1.done); // new value
        assert!(!updated[0].2.done); // previous value
    }

    #[test]
    fn mixed_create_update_delete_in_same_snapshot() {
        let mut differ = SnapshotDiffer::<Todo>::new();
        differ.diff(vec![
            ("a".into(), todo("Buy milk", false)),
            ("b".into(), todo("Walk dog", false)),
        ]);

        let events = differ.diff(vec![
            ("b".into(), todo("Walk dog", true)),  // updated (done flipped)
            ("c".into(), todo("New task", false)),  // created
            // "a" missing → deleted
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
}
