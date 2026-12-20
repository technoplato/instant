//! ┌─────────────────────────────────────────────────────────┐
//! │  REGISTRY                                               │
//! │  Maps (entity, query, event kind) → fallible handlers   │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  registry.on_create::<Action>(q, handle_new_action);    │
//! │  registry.on_update::<UnlockState>(q, handle_change);   │
//! │  registry.on_delete::<Action>(q, handle_deleted);       │
//! │                                                         │
//! │  Each registration:                                     │
//! │  1. Records the entity's COLLECTION_NAME and query      │
//! │  2. Records the event kind (Create/Update/Delete)       │
//! │  3. Wraps the typed fallible handler into an            │
//! │     `ErasedHandler` that reports decode errors and      │
//! │     handler `Err`s instead of dropping them silently    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Decouples handler definition from subscription    │
//! │  management while surfacing every decode or handler     │
//! │  failure to the runtime so nothing vanishes silently.   │
//! │                                                         │
//! │  TESTED BY: inline #[cfg(test)] below and               │
//! │             tests/runtime_reliability.rs                │
//! │  EDGE CASES: Multiple handlers for same entity with     │
//! │              different queries, decode failures,        │
//! │              handler errors                             │
//! └─────────────────────────────────────────────────────────┘

use crate::context::{CreateContext, DeleteContext, EntityRow, UpdateContext};
use instant_client::InstantAsync;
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

/// Boxed error returned by a trigger handler.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

/// Result returned by every trigger handler (`Ok(())` marks the row seen;
/// `Err(..)` is reported and retried with backoff).
pub type HandlerResult = std::result::Result<(), HandlerError>;

/// Result of running one type-erased handler invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandlerOutcome {
    /// Row decoded cleanly and handler returned `Ok(())`.
    Ok,
    /// `E::from_value` failed — the handler itself was never invoked and the
    /// row is not marked seen.
    DecodeFailed(String),
    /// The handler ran and returned `Err(e)`.
    Failed(String),
}

/// A type-erased async handler function.
///
/// Takes raw trigger event data (id, new core value, optional previous core
/// value) and an optional typed `InstantAsync` handle. Returns
/// [`HandlerOutcome`] so decode failures and handler errors are always visible
/// to the runtime.
pub type ErasedHandler = Arc<
    dyn Fn(
            String,
            instant_core::value::Value,
            Option<instant_core::value::Value>,
            Option<Arc<InstantAsync>>,
        ) -> Pin<Box<dyn Future<Output = HandlerOutcome> + Send>>
        + Send
        + Sync,
>;

/// Registration entry for one handler.
#[derive(Clone)]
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
    /// The handler receives a `CreateContext<E>` (carrying the decoded row and
    /// the live `InstantAsync` client) and returns [`HandlerResult`].
    pub fn on_create<E, F, Fut>(&mut self, query: serde_json::Value, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(CreateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, _prev, db| {
            let handler = handler.clone();
            Box::pin(async move {
                let entity = match E::from_value(&data) {
                    Ok(e) => e,
                    Err(msg) => return HandlerOutcome::DecodeFailed(msg),
                };
                let ctx = CreateContext {
                    data: EntityRow { id, entity },
                    db,
                };
                match handler(ctx).await {
                    Ok(()) => HandlerOutcome::Ok,
                    Err(e) => HandlerOutcome::Failed(e.to_string()),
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
    ///
    /// Both `data` and `previous` must decode as `E`; otherwise
    /// [`HandlerOutcome::DecodeFailed`] is reported.
    pub fn on_update<E, F, Fut>(&mut self, query: serde_json::Value, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(UpdateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, prev, db| {
            let handler = handler.clone();
            Box::pin(async move {
                let new_e = match E::from_value(&data) {
                    Ok(e) => e,
                    Err(msg) => return HandlerOutcome::DecodeFailed(format!("new row: {msg}")),
                };
                let old_e = match prev {
                    Some(p) => match E::from_value(&p) {
                        Ok(e) => e,
                        Err(msg) => {
                            return HandlerOutcome::DecodeFailed(format!("previous row: {msg}"))
                        }
                    },
                    None => {
                        return HandlerOutcome::DecodeFailed(
                            "missing previous row for update".to_string(),
                        )
                    }
                };
                let ctx = UpdateContext {
                    data: EntityRow {
                        id: id.clone(),
                        entity: new_e,
                    },
                    previous: EntityRow { id, entity: old_e },
                    db,
                };
                match handler(ctx).await {
                    Ok(()) => HandlerOutcome::Ok,
                    Err(e) => HandlerOutcome::Failed(e.to_string()),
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
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |id, data, _prev, db| {
            let handler = handler.clone();
            Box::pin(async move {
                let entity = match E::from_value(&data) {
                    Ok(e) => e,
                    Err(msg) => return HandlerOutcome::DecodeFailed(msg),
                };
                let ctx = DeleteContext {
                    data: EntityRow { id, entity },
                    db,
                };
                match handler(ctx).await {
                    Ok(()) => HandlerOutcome::Ok,
                    Err(e) => HandlerOutcome::Failed(e.to_string()),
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
    /// [`HandlerRegistry::on_create`] for a typed query: the collection and
    /// the filter come from the entity type and its typed fields, so nothing
    /// here is a string that must match the schema.
    pub fn on_add<E, F, Fut>(&mut self, query: instant_core::typed::EntityQueryBuilder<E>, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(CreateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.on_create(serde_json::Value::from(query.build()), handler)
    }

    /// [`HandlerRegistry::on_update`] for a typed query.
    pub fn on_change<E, F, Fut>(&mut self, query: instant_core::typed::EntityQueryBuilder<E>, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(UpdateContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.on_update(serde_json::Value::from(query.build()), handler)
    }

    /// [`HandlerRegistry::on_delete`] for a typed query.
    pub fn on_remove<E, F, Fut>(&mut self, query: instant_core::typed::EntityQueryBuilder<E>, handler: F)
    where
        E: InstantEntity + Send + Sync + 'static,
        F: Fn(DeleteContext<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.on_delete(serde_json::Value::from(query.build()), handler)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Which unique collections have registered handlers.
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
            let title = obj
                .get("title")
                .and_then(|v| v.as_str())
                .ok_or("missing title")?
                .to_string();
            Ok(Todo {
                title,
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
        r.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |_ctx| async { Ok(()) });
        assert_eq!(r.len(), 1);
        assert_eq!(r.entries[0].collection, "todos");
        assert_eq!(r.entries[0].kind, EventKind::Create);
    }

    #[test]
    fn register_multiple_kinds() {
        let mut r = HandlerRegistry::new();
        let q = serde_json::json!({"todos": {}});
        r.on_create::<Todo, _, _>(q.clone(), |_ctx| async { Ok(()) });
        r.on_update::<Todo, _, _>(q.clone(), |_ctx| async { Ok(()) });
        r.on_delete::<Todo, _, _>(q, |_ctx| async { Ok(()) });
        assert_eq!(r.len(), 3);
        assert_eq!(r.collections(), vec!["todos"]);
    }

    #[tokio::test]
    async fn erased_handler_fires_with_typed_context() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();

        let mut r = HandlerRegistry::new();
        r.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), move |ctx| {
            let c = c.clone();
            async move {
                assert_eq!(ctx.data.entity.title, "Buy milk");
                assert!(!ctx.data.entity.done);
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let handler = &r.entries[0].handler;
        let mut map = BTreeMap::new();
        map.insert("title".to_string(), CoreValue::from("Buy milk"));
        map.insert("done".to_string(), CoreValue::Bool(false));
        let outcome = (handler)("id-1".into(), CoreValue::Object(map), None, None).await;
        assert_eq!(outcome, HandlerOutcome::Ok);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn update_handler_receives_previous() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();

        let mut r = HandlerRegistry::new();
        r.on_update::<Todo, _, _>(serde_json::json!({"todos": {}}), move |ctx| {
            let c = c.clone();
            async move {
                assert!(!ctx.previous.entity.done);
                assert!(ctx.data.entity.done);
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

        let handler = &r.entries[0].handler;
        let mut old_map = BTreeMap::new();
        old_map.insert("title".to_string(), CoreValue::from("Buy milk"));
        old_map.insert("done".to_string(), CoreValue::Bool(false));
        let mut new_map = BTreeMap::new();
        new_map.insert("title".to_string(), CoreValue::from("Buy milk"));
        new_map.insert("done".to_string(), CoreValue::Bool(true));
        let outcome = (handler)(
            "id-1".into(),
            CoreValue::Object(new_map),
            Some(CoreValue::Object(old_map)),
            None,
        )
        .await;
        assert_eq!(outcome, HandlerOutcome::Ok);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn decode_failure_and_handler_error_are_returned_explicitly() {
        let mut r = HandlerRegistry::new();
        r.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |_ctx| async {
            Err("downstream failed".into())
        });

        let handler = &r.entries[0].handler;
        // Missing required `title` -> DecodeFailed.
        let bad_row = CoreValue::Object(BTreeMap::new());
        assert_eq!(
            (handler)("id-bad".into(), bad_row, None, None).await,
            HandlerOutcome::DecodeFailed("missing title".into())
        );

        // Valid row -> handler runs and returns Failed.
        let mut ok_row = BTreeMap::new();
        ok_row.insert("title".to_string(), CoreValue::from("Valid"));
        assert_eq!(
            (handler)("id-err".into(), CoreValue::Object(ok_row), None, None).await,
            HandlerOutcome::Failed("downstream failed".into())
        );
    }
}
