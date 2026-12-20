//! ┌─────────────────────────────────────────────────┐
//! │  POOL                                            │
//! │  Ephemeral database pool for integration tests   │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   DbPool                                         │
//! │   ├── init(size) ── create/load pool             │
//! │   ├── checkout(schema) ── EphemeralDb            │
//! │   ├── checkin(db) ── return to pool              │
//! │   └── save() ── persist to JSON                  │
//! │                                                  │
//! │   .instant-test-pool.json                        │
//! │   ┌──────┬──────┬──────┐                        │
//! │   │ db-0 │ db-1 │ db-2 │  (14-day TTL)          │
//! │   └──────┴──────┴──────┘                        │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Avoid creating a fresh InstantDB app per   │
//! │       test -- reuse ephemeral apps across runs.   │
//! │  ALTERNATIVES: One app per test (too slow)       │
//! │  TESTED BY: pool::tests::pool_state_serialization│
//! │  EDGE CASES: Pool file missing; all dbs in use;  │
//! │              ephemeral app creation failure       │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-test/src/pool.rs                │
//! └─────────────────────────────────────────────────┘
//!
//! Ephemeral database pool for integration tests.
//!
//! Manages a pool of ephemeral InstantDB apps (14-day TTL) persisted to
//! `.instant-test-pool.json`. Tests check out a database, run against it,
//! and check it back in -- avoiding the overhead of creating a fresh app
//! for every test.
//!
//! Key types: [`DbPool`], [`EphemeralDb`].

use instant_admin::AdminClient;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;

/// An ephemeral database checked out from the pool.
pub struct EphemeralDb {
    pub app_id: String,
    pub admin_token: String,
    pub admin_client: AdminClient,
}

/// Persisted state for a single pool entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PoolEntry {
    app_id: String,
    admin_token: String,
    title: String,
    in_use: bool,
}

/// Persisted pool state.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PoolState {
    entries: Vec<PoolEntry>,
}

/// Manages a pool of ephemeral InstantDB apps for testing.
///
/// Pool entries are persisted to `.instant-test-pool.json` so they
/// survive across test runs (14-day TTL from InstantDB).
pub struct DbPool {
    state: Arc<Mutex<PoolState>>,
    pool_file: PathBuf,
    api_uri: String,
}

impl DbPool {
    /// Initialize the pool, loading from disk if the pool file exists.
    pub async fn init(size: usize) -> Self {
        Self::init_with_uri(size, instant_admin::client::DEFAULT_API_URI).await
    }

    /// Initialize with a custom API URI.
    pub async fn init_with_uri(size: usize, api_uri: &str) -> Self {
        let pool_file = PathBuf::from(".instant-test-pool.json");
        let mut state = if pool_file.exists() {
            let content = tokio::fs::read_to_string(&pool_file).await.unwrap_or_default();
            serde_json::from_str(&content).unwrap_or_default()
        } else {
            PoolState::default()
        };

        // Create new entries to reach desired size
        let current_count = state.entries.len();
        for i in current_count..size {
            let title = format!("instant-test-{}", i);
            match instant_admin::ephemeral::create_ephemeral_app_with_uri(api_uri, &title).await {
                Ok(app) => {
                    state.entries.push(PoolEntry {
                        app_id: app.id,
                        admin_token: app.admin_token,
                        title: app.title,
                        in_use: false,
                    });
                }
                Err(e) => {
                    eprintln!("Warning: failed to create ephemeral app: {}", e);
                }
            }
        }

        let pool = DbPool {
            state: Arc::new(Mutex::new(state)),
            pool_file,
            api_uri: api_uri.to_string(),
        };
        pool.save().await;
        pool
    }

    /// Check out a database from the pool, optionally deploying a schema.
    pub async fn checkout(&self, schema: Option<&Value>) -> Option<EphemeralDb> {
        let mut state = self.state.lock().await;

        // Find a free entry
        let entry = state.entries.iter_mut().find(|e| !e.in_use)?;
        entry.in_use = true;

        let client = AdminClient::with_api_uri(&entry.app_id, &entry.admin_token, &self.api_uri);

        // Deploy schema if provided
        if let Some(schema) = schema {
            if let Err(e) = client.deploy_schema(schema).await {
                eprintln!("Warning: schema deployment failed: {}", e);
            }
        }

        let db = EphemeralDb {
            app_id: entry.app_id.clone(),
            admin_token: entry.admin_token.clone(),
            admin_client: client,
        };

        drop(state);
        self.save().await;

        Some(db)
    }

    /// Return a database to the pool.
    pub async fn checkin(&self, db: EphemeralDb) {
        let mut state = self.state.lock().await;
        if let Some(entry) = state.entries.iter_mut().find(|e| e.app_id == db.app_id) {
            entry.in_use = false;
        }
        drop(state);
        self.save().await;
    }

    /// Save pool state to disk.
    async fn save(&self) {
        let state = self.state.lock().await;
        if let Ok(json) = serde_json::to_string_pretty(&*state) {
            let _ = tokio::fs::write(&self.pool_file, json).await;
        }
    }

    /// Get the number of available (not in-use) entries.
    pub async fn available(&self) -> usize {
        let state = self.state.lock().await;
        state.entries.iter().filter(|e| !e.in_use).count()
    }

    /// Get the total pool size.
    pub async fn size(&self) -> usize {
        let state = self.state.lock().await;
        state.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_state_serialization() {
        let state = PoolState {
            entries: vec![PoolEntry {
                app_id: "app-1".into(),
                admin_token: "tok-1".into(),
                title: "test-0".into(),
                in_use: false,
            }],
        };
        let json = serde_json::to_string(&state).unwrap();
        let parsed: PoolState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].app_id, "app-1");
    }
}
