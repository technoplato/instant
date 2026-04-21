//! ┌─────────────────────────────────────────────────────────┐
//! │  REGISTRY                                               │
//! │  Maps (entity, event kind) → handler functions          │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  runtime.on_create::<Action>(handle_new_action);        │
//! │  runtime.on_update::<UnlockState>(handle_unlock_change);│
//! │  runtime.on_delete::<Action>(handle_action_deleted);    │
//! │                                                         │
//! │  Each registration:                                     │
//! │  1. Records the entity's COLLECTION_NAME                │
//! │  2. Records the event kind (Create/Update/Delete)       │
//! │  3. Records a type-erased handler fn                    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Decouples handler definition from subscription    │
//! │  management. The runtime reads the registry to know     │
//! │  which entities to subscribe to and which handlers      │
//! │  to dispatch to.                                        │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)] below                   │
//! │  EDGE CASES: Multiple handlers for same entity,         │
//! │              no handlers registered, duplicate kinds     │
//! └─────────────────────────────────────────────────────────┘

use crate::context::{CreateContext, DeleteContext, EntityRow, UpdateContext};
use crate::differ::TriggerEvent;
use instant_core::typed::InstantEntity;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Which CRUD event kind a handler responds to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    Create,
    Update,
    Delete,
}

/// A type-erased async handler function.
///
/// Takes raw trigger event data (id, new core value, optional previous core value)
/// and a shared db handle. The registry wraps typed handlers into this
/// signature so the runtime doesn't need to know about concrete entity types.
pub type ErasedHandler = Arc<
    dyn Fn(String, instant_core::value::Value, Option<instant_core::value::Value>, Arc<dyn std::any::Any + Send + Sync>)
        -> Pin<Box<dyn Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

/// Registration entry for one handler.
pub(crate) struct HandlerEntry {
    pub collection: &'static str,
    pub kind: EventKind,
    pub handler: ErasedHandler,
    /// The InstaQL query to subscribe to for this entity.
    pub query: serde_json::Value,
}

/// Collects handler registrations before the runtime starts.
pub struct HandlerRegistry {
    pub(crate) entries: Vec<HandlerEntry>,
}

impl HandlerRegistry {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Register an `on_create` handler for entity `E`.
    ///
    /// The handler receives a `CreateContext<E>` with the new row.
    pub fn on_create<E, F, Fut>(&mut self, query: serde_json::Value, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(CreateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, _prev, _db| {
            let handler = handler.clone();
            Box::pin(async move {
                if let Ok(entity) = E::from_value(&data) {
                    let ctx = CreateContext {
                        data: EntityRow { id, entity },
                    };
                    handler(ctx).await;
                }
            })
        });
        self.entries.push(HandlerEntry {
            collection: E::COLLECTION_NAME,
            kind: EventKind::Create,
            handler: erased,
            query,
        });
    }

    /// Register an `on_update` handler for entity `E`.
    pub fn on_update<E, F, Fut>(&mut self, query: serde_json::Value, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(UpdateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, prev, _db| {
            let handler = handler.clone();
            Box::pin(async move {
                let new_entity = E::from_value(&data);
                let old_entity = prev.and_then(|p| E::from_value(&p).ok());
                if let (Ok(new_e), Some(old_e)) = (new_entity, old_entity) {
                    let ctx = UpdateContext {
                        data: EntityRow {
                            id: id.clone(),
                            entity: new_e,
                        },
                        previous: EntityRow {
                            id,
                            entity: old_e,
                        },
                    };
                    handler(ctx).await;
                }
            })
        });
        self.entries.push(HandlerEntry {
            collection: E::COLLECTION_NAME,
            kind: EventKind::Update,
            handler: erased,
            query,
        });
    }

    /// Register an `on_delete` handler for entity `E`.
    pub fn on_delete<E, F, Fut>(&mut self, query: serde_json::Value, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(DeleteContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, _prev, _db| {
            let handler = handler.clone();
            Box::pin(async move {
                if let Ok(entity) = E::from_value(&data) {
                    let ctx = DeleteContext {
                        data: EntityRow { id, entity },
                    };
                    handler(ctx).await;
                }
            })
        });
        self.entries.push(HandlerEntry {
            collection: E::COLLECTION_NAME,
            kind: EventKind::Delete,
            handler: erased,
            query,
        });
    }

    /// How many handlers are registered.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Which unique collections need subscriptions.
    pub fn collections(&self) -> Vec<&'static str> {
        let mut seen = std::collections::HashSet::new();
        self.entries
            .iter()
            .filter_map(|e| {
                if seen.insert(e.collection) {
                    Some(e.collection)
                } else {
                    None
                }
            })
            .collect()
    }
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::schema::{attr_boolean, attr_string, EntityDef};
    use instant_core::typed::InstantEntity;
    use instant_core::value::Value as CoreValue;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Clone)]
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
        fn to_value(&self) -> CoreValue {
            let mut map = BTreeMap::new();
            map.insert("title".to_string(), CoreValue::from(self.title.as_str()));
            map.insert("done".to_string(), CoreValue::Bool(self.done));
            CoreValue::Object(map)
        }
        fn from_value(v: &CoreValue) -> Result<Self, String> {
            let obj = v.as_object().ok_or("expected object")?;
            Ok(Todo {
                title: obj.get("title").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                done: obj.get("done").and_then(|v| v.as_bool()).unwrap_or(false),
            })
        }
    }

    #[test]
    fn registry_starts_empty() {
        let r = HandlerRegistry::new();
        assert!(r.is_empty());
        assert_eq!(r.len(), 0);
    }

    #[test]
    fn register_on_create() {
        let mut r = HandlerRegistry::new();
        r.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |_ctx| async {});
        assert_eq!(r.len(), 1);
        assert_eq!(r.entries[0].collection, "todos");
        assert_eq!(r.entries[0].kind, EventKind::Create);
    }

    #[test]
    fn register_multiple_kinds() {
        let mut r = HandlerRegistry::new();
        let q = serde_json::json!({"todos": {}});
        r.on_create::<Todo, _, _>(q.clone(), |_ctx| async {});
        r.on_update::<Todo, _, _>(q.clone(), |_ctx| async {});
        r.on_delete::<Todo, _, _>(q, |_ctx| async {});
        assert_eq!(r.len(), 3);
        assert_eq!(r.collections(), vec!["todos"]);
    }

    #[tokio::test]
    async fn erased_handler_fires_with_typed_context() {
        static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut r = HandlerRegistry::new();
        r.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |ctx| async move {
            assert_eq!(ctx.data.entity.title, "Buy milk");
            assert!(!ctx.data.entity.done);
            CALL_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let handler = &r.entries[0].handler;
        let mut map = BTreeMap::new();
        map.insert("title".to_string(), CoreValue::from("Buy milk"));
        map.insert("done".to_string(), CoreValue::Bool(false));
        let data = CoreValue::Object(map);
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());
        (handler)("id-1".into(), data, None, db).await;

        assert_eq!(CALL_COUNT.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn update_handler_receives_previous() {
        static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut r = HandlerRegistry::new();
        r.on_update::<Todo, _, _>(serde_json::json!({"todos": {}}), |ctx| async move {
            assert!(!ctx.previous.entity.done);
            assert!(ctx.data.entity.done);
            CALL_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let handler = &r.entries[0].handler;
        let mut old_map = BTreeMap::new();
        old_map.insert("title".to_string(), CoreValue::from("Buy milk"));
        old_map.insert("done".to_string(), CoreValue::Bool(false));
        let mut new_map = BTreeMap::new();
        new_map.insert("title".to_string(), CoreValue::from("Buy milk"));
        new_map.insert("done".to_string(), CoreValue::Bool(true));
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());
        (handler)("id-1".into(), CoreValue::Object(new_map), Some(CoreValue::Object(old_map)), db).await;

        assert_eq!(CALL_COUNT.load(Ordering::SeqCst), 1);
    }
}
