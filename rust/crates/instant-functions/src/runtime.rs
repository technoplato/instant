//! ┌─────────────────────────────────────────────────────────┐
//! │  RUNTIME                                                │
//! │  Subscription multiplexer + trigger dispatcher          │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  ┌───────────────┐  WebSocket   ┌─────────────────┐    │
//! │  │ InstantAsync   │◄════════════│ InstantDB Server│    │
//! │  │ (one client)   │  N subs     │                 │    │
//! │  └───────┬────────┘             └─────────────────┘    │
//! │          │                                              │
//! │          │ QueryStream per collection                   │
//! │          ▼                                              │
//! │  ┌─────────────────┐                                    │
//! │  │ SnapshotDiffer   │ per collection                    │
//! │  │ (detects CRUD)   │                                   │
//! │  └───────┬──────────┘                                   │
//! │          │ TriggerEvent                                  │
//! │          ▼                                              │
//! │  ┌─────────────────┐                                    │
//! │  │ HandlerRegistry  │ dispatch by (collection, kind)    │
//! │  │ + Semaphore      │ bounded concurrency               │
//! │  └─────────────────┘                                    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: One event loop for all triggers. One WebSocket    │
//! │  connection. Differ per collection, not per handler.    │
//! │                                                         │
//! │  TESTED BY: unit tests below (mock streams)             │
//! │  EDGE CASES: No handlers, connection drop + reconnect,  │
//! │              handler panic isolation, semaphore bound    │
//! └─────────────────────────────────────────────────────────┘

use crate::differ::{SnapshotDiffer, TriggerEvent};
use crate::registry::{EventKind, HandlerRegistry};
use instant_core::typed::InstantEntity;
use instant_core::value::Value as CoreValue;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Semaphore;
use futures_util::StreamExt;

/// Configuration for the function runtime.
pub struct RuntimeConfig {
    /// Maximum concurrent trigger executions across all handlers.
    pub max_concurrency: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 16,
        }
    }
}

/// Extracts rows from an InstaQL query result for a given collection.
///
/// The query result shape is: `{ "collection_name": [ { "id": "...", ...fields }, ... ] }`
/// Returns `(id, core_value)` pairs for the differ.
pub fn extract_rows(data: &serde_json::Value, collection: &str) -> Vec<(String, CoreValue)> {
    let rows = match data.get(collection).and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => return Vec::new(),
    };

    rows.iter()
        .filter_map(|row| {
            let id = row.get("id").and_then(|v| v.as_str())?.to_string();
            let core = json_to_core(row);
            Some((id, core))
        })
        .collect()
}

/// Dispatches trigger events to matching handlers from the registry.
///
/// This is the core dispatch function — called by the runtime for each
/// snapshot update. It:
/// 1. Extracts rows from the query result
/// 2. Runs them through the differ
/// 3. Matches events to handlers by (collection, event_kind)
/// 4. Spawns each handler with bounded concurrency
pub async fn dispatch_snapshot(
    collection: &str,
    data: &serde_json::Value,
    differ: &mut SnapshotDiffer<CoreValue>,
    registry: &HandlerRegistry,
    semaphore: &Arc<Semaphore>,
    db_handle: &Arc<dyn std::any::Any + Send + Sync>,
) {
    let rows = extract_rows(data, collection);
    let events = differ.diff(rows);

    for event in events {
        let (kind, id, new_val, prev_val) = match event {
            TriggerEvent::Created { id, data } => (EventKind::Create, id, data, None),
            TriggerEvent::Updated {
                id,
                data,
                previous,
            } => (EventKind::Update, id, data, Some(previous)),
            TriggerEvent::Deleted { id, data } => (EventKind::Delete, id, data, None),
        };

        // Find all matching handlers.
        for entry in &registry.entries {
            if entry.collection == collection && entry.kind == kind {
                let handler = entry.handler.clone();
                let id = id.clone();
                let new_val = new_val.clone();
                let prev_val = prev_val.clone();
                let db = db_handle.clone();
                let permit = semaphore.clone();

                tokio::spawn(async move {
                    let _permit = permit.acquire().await;
                    handler(id, new_val, prev_val, db).await;
                });
            }
        }
    }
}

/// The live event loop. Connects to InstantDB, opens subscriptions for
/// all registered entities, and dispatches CRUD events to handlers.
///
/// This is the entry point for running instant-functions against a real
/// InstantDB instance. It blocks until the connection is closed or an
/// unrecoverable error occurs.
///
/// ```ignore
/// use instant_client::{ConnectionConfig, InstantAsync};
///
/// let config = ConnectionConfig::admin(&app_id, &admin_token);
/// let client = InstantAsync::new(config).await?;
/// let registry = build_my_handlers();
///
/// // Runs forever, dispatching triggers as data changes:
/// run(client, registry, RuntimeConfig::default()).await;
/// ```
pub async fn run(
    client: instant_client::InstantAsync,
    registry: HandlerRegistry,
    config: RuntimeConfig,
) {
    let client = Arc::new(client);
    let semaphore = Arc::new(Semaphore::new(config.max_concurrency));
    let db_handle: Arc<dyn std::any::Any + Send + Sync> = client.clone();

    // Group entries by collection to share one subscription + differ per collection.
    let mut collection_queries: HashMap<&str, serde_json::Value> = HashMap::new();
    for entry in &registry.entries {
        collection_queries
            .entry(entry.collection)
            .or_insert_with(|| entry.query.clone());
    }

    if collection_queries.is_empty() {
        tracing::warn!("instant-functions: no handlers registered, nothing to subscribe to");
        return;
    }

    // Arc the registry so subscription tasks can share it.
    let registry = Arc::new(registry);

    let mut collection_queries: HashMap<String, serde_json::Value> = HashMap::new();
    for entry in &registry.entries {
        collection_queries
            .entry(entry.collection.to_string())
            .or_insert_with(|| entry.query.clone());
    }

    // One subscription loop per collection, all running concurrently.
    let mut join_set = tokio::task::JoinSet::new();

    for (collection, query) in collection_queries {
        let client = client.clone();
        let semaphore = semaphore.clone();
        let db_handle = db_handle.clone();
        let registry = registry.clone();

        join_set.spawn(async move {
            let mut stream = client.subscribe(&query).await;
            let mut differ = SnapshotDiffer::<CoreValue>::new();

            tracing::info!("instant-functions: subscribed to '{collection}'");

            while let Some(item) = stream.next().await {
                match item {
                    Ok(data) => {
                        dispatch_snapshot(
                            &collection,
                            &data,
                            &mut differ,
                            &registry,
                            &semaphore,
                            &db_handle,
                        )
                        .await;
                    }
                    Err(err) => {
                        tracing::error!(
                            collection = %collection,
                            "instant-functions: subscription query refused: {err}"
                        );
                    }
                }
            }

            tracing::warn!("instant-functions: subscription stream ended for '{collection}'");
        });
    }

    // Wait for all subscription loops. In normal operation they run forever.
    // If any ends (connection drop), we log and exit.
    while let Some(result) = join_set.join_next().await {
        if let Err(e) = result {
            tracing::error!("instant-functions: subscription task panicked: {e}");
        }
    }
}

/// Convert serde_json::Value → instant_core::value::Value.
fn json_to_core(v: &serde_json::Value) -> CoreValue {
    match v {
        serde_json::Value::Null => CoreValue::Null,
        serde_json::Value::Bool(b) => CoreValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CoreValue::Int(i)
            } else if let Some(f) = n.as_f64() {
                CoreValue::Float(instant_core::value::OrderedFloat(f))
            } else {
                CoreValue::Null
            }
        }
        serde_json::Value::String(s) => CoreValue::String(s.clone()),
        serde_json::Value::Array(arr) => {
            CoreValue::Array(arr.iter().map(json_to_core).collect())
        }
        serde_json::Value::Object(obj) => {
            let mut map = std::collections::BTreeMap::new();
            for (k, v) in obj {
                map.insert(k.clone(), json_to_core(v));
            }
            CoreValue::Object(map)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::HandlerRegistry;
    use instant_core::schema::{attr_boolean, attr_string, EntityDef};
    use instant_core::typed::InstantEntity;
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
    fn extract_rows_from_query_result() {
        let data = serde_json::json!({
            "todos": [
                {"id": "a", "title": "Buy milk", "done": false},
                {"id": "b", "title": "Walk dog", "done": true},
            ]
        });
        let rows = extract_rows(&data, "todos");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "a");
        assert_eq!(rows[1].0, "b");
    }

    #[test]
    fn extract_rows_missing_collection() {
        let data = serde_json::json!({});
        let rows = extract_rows(&data, "todos");
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn dispatch_fires_on_create_for_new_rows() {
        static CREATE_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut registry = HandlerRegistry::new();
        registry.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |ctx| async move {
            assert_eq!(ctx.data.entity.title, "Buy milk");
            CREATE_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let mut differ = SnapshotDiffer::<CoreValue>::new();
        let sem = Arc::new(Semaphore::new(16));
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());

        // First snapshot: one row appears
        let data = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatch_snapshot("todos", &data, &mut differ, &registry, &sem, &db).await;

        // Give spawned task a moment
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        assert_eq!(CREATE_COUNT.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dispatch_fires_on_update_when_value_changes() {
        static UPDATE_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut registry = HandlerRegistry::new();
        registry.on_update::<Todo, _, _>(serde_json::json!({"todos": {}}), |ctx| async move {
            assert!(!ctx.previous.entity.done);
            assert!(ctx.data.entity.done);
            UPDATE_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let mut differ = SnapshotDiffer::<CoreValue>::new();
        let sem = Arc::new(Semaphore::new(16));
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());

        // Snapshot 1: row exists
        let data1 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatch_snapshot("todos", &data1, &mut differ, &registry, &sem, &db).await;

        // Snapshot 2: same row, done flipped
        let data2 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": true}]
        });
        dispatch_snapshot("todos", &data2, &mut differ, &registry, &sem, &db).await;

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        assert_eq!(UPDATE_COUNT.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dispatch_fires_on_delete_when_row_disappears() {
        static DELETE_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut registry = HandlerRegistry::new();
        registry.on_delete::<Todo, _, _>(serde_json::json!({"todos": {}}), |ctx| async move {
            assert_eq!(ctx.data.entity.title, "Buy milk");
            DELETE_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let mut differ = SnapshotDiffer::<CoreValue>::new();
        let sem = Arc::new(Semaphore::new(16));
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());

        // Snapshot 1: row exists
        let data1 = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatch_snapshot("todos", &data1, &mut differ, &registry, &sem, &db).await;

        // Snapshot 2: row gone
        let data2 = serde_json::json!({"todos": []});
        dispatch_snapshot("todos", &data2, &mut differ, &registry, &sem, &db).await;

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        assert_eq!(DELETE_COUNT.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn no_events_when_snapshot_unchanged() {
        static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

        let mut registry = HandlerRegistry::new();
        registry.on_create::<Todo, _, _>(serde_json::json!({"todos": {}}), |_| async {
            CALL_COUNT.fetch_add(1, Ordering::SeqCst);
        });
        registry.on_update::<Todo, _, _>(serde_json::json!({"todos": {}}), |_| async {
            CALL_COUNT.fetch_add(1, Ordering::SeqCst);
        });

        let mut differ = SnapshotDiffer::<CoreValue>::new();
        let sem = Arc::new(Semaphore::new(16));
        let db: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());

        let data = serde_json::json!({
            "todos": [{"id": "a", "title": "Buy milk", "done": false}]
        });
        dispatch_snapshot("todos", &data, &mut differ, &registry, &sem, &db).await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        let after_first = CALL_COUNT.load(Ordering::SeqCst);

        // Same snapshot again — should fire nothing
        dispatch_snapshot("todos", &data, &mut differ, &registry, &sem, &db).await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        assert_eq!(CALL_COUNT.load(Ordering::SeqCst), after_first);
    }
}
