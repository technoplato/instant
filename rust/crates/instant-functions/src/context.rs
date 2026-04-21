//! ┌─────────────────────────────────────────────────────────┐
//! │  CONTEXT                                                │
//! │  Type-safe trigger contexts — one per event kind        │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  CreateContext<E>  — .data only (no .previous)          │
//! │  UpdateContext<E>  — .data AND .previous                │
//! │  DeleteContext<E>  — .data only (last known value)      │
//! │                                                         │
//! │  Each wraps EntityRow<E> which holds the typed entity   │
//! │  plus its InstantDB row id.                             │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Distinct types per event kind so .previous is a   │
//! │  compile error on create/delete, not a runtime None.    │
//! │                                                         │
//! │  TESTED BY: tests/context_test.rs                       │
//! │  EDGE CASES: None — these are pure data carriers.       │
//! └─────────────────────────────────────────────────────────┘

use instant_core::typed::InstantEntity;

/// A row with its InstantDB id and typed entity.
#[derive(Debug, Clone)]
pub struct EntityRow<E: InstantEntity> {
    pub id: String,
    pub entity: E,
}

/// Context passed to `#[on_create]` handlers.
///
/// Has `.data` (the new row) but NO `.previous` — that field
/// does not exist on this type, so `ctx.previous` is a compile error.
pub struct CreateContext<E: InstantEntity> {
    pub data: EntityRow<E>,
    // Intentionally no `previous` field.
}

/// Context passed to `#[on_update]` handlers.
///
/// Has both `.data` (new value) and `.previous` (old value).
pub struct UpdateContext<E: InstantEntity> {
    pub data: EntityRow<E>,
    pub previous: EntityRow<E>,
}

/// Context passed to `#[on_delete]` handlers.
///
/// Has `.data` (last known value before deletion) but NO `.previous`.
pub struct DeleteContext<E: InstantEntity> {
    pub data: EntityRow<E>,
    // Intentionally no `previous` field.
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::schema::{attr_string, EntityDef};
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
            attrs.insert(
                "done".into(),
                instant_core::schema::attr_boolean(),
            );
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

    #[test]
    fn create_context_has_data_field() {
        let ctx = CreateContext {
            data: EntityRow {
                id: "abc".into(),
                entity: Todo {
                    title: "Buy milk".into(),
                    done: false,
                },
            },
        };
        assert_eq!(ctx.data.entity.title, "Buy milk");
        assert_eq!(ctx.data.id, "abc");
    }

    #[test]
    fn update_context_has_data_and_previous() {
        let ctx = UpdateContext {
            data: EntityRow {
                id: "abc".into(),
                entity: Todo {
                    title: "Buy milk".into(),
                    done: true,
                },
            },
            previous: EntityRow {
                id: "abc".into(),
                entity: Todo {
                    title: "Buy milk".into(),
                    done: false,
                },
            },
        };
        assert!(ctx.data.entity.done);
        assert!(!ctx.previous.entity.done);
        assert_eq!(ctx.data.id, ctx.previous.id);
    }

    #[test]
    fn delete_context_has_data_field() {
        let ctx = DeleteContext {
            data: EntityRow {
                id: "abc".into(),
                entity: Todo {
                    title: "Buy milk".into(),
                    done: false,
                },
            },
        };
        assert_eq!(ctx.data.entity.title, "Buy milk");
    }
}
