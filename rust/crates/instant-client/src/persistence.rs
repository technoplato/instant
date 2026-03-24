//! Local persistence layer for offline-first behavior.
//!
//! Provides a trait [`PersistenceStore`] for saving/loading reactor state
//! (pending mutations, auth state, query cache) across restarts.
//! The default [`InMemoryStore`] keeps everything in memory (no persistence).
//! Implementors can provide filesystem, SQLite, or other backends.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;

/// Trait for persisting reactor state across restarts.
///
/// Implementors store key-value pairs where keys are strings and
/// values are JSON. The reactor uses well-known keys:
///
/// - `"pending_mutations"` — array of unconfirmed mutations
/// - `"auth_user"` — the authenticated user object
/// - `"query_cache:{hash}"` — cached query results
/// - `"local_id:{name}"` — device-local IDs
pub trait PersistenceStore: Send + Sync {
    /// Get a value by key. Returns None if not found.
    fn get(&self, key: &str) -> Option<Value>;

    /// Set a value by key.
    fn set(&self, key: &str, value: Value);

    /// Remove a key.
    fn remove(&self, key: &str);

    /// List all keys matching a prefix.
    fn keys_with_prefix(&self, prefix: &str) -> Vec<String>;
}

/// In-memory persistence (default). Data is lost on restart.
pub struct InMemoryStore {
    data: Mutex<HashMap<String, Value>>,
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
        }
    }
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PersistenceStore for InMemoryStore {
    fn get(&self, key: &str) -> Option<Value> {
        self.data
            .lock()
            .expect("persistence lock poisoned")
            .get(key)
            .cloned()
    }

    fn set(&self, key: &str, value: Value) {
        self.data
            .lock()
            .expect("persistence lock poisoned")
            .insert(key.to_string(), value);
    }

    fn remove(&self, key: &str) {
        self.data
            .lock()
            .expect("persistence lock poisoned")
            .remove(key);
    }

    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.data
            .lock()
            .expect("persistence lock poisoned")
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }
}

/// File-system based persistence. Stores each key as a JSON file
/// in the given directory.
pub struct FileStore {
    dir: std::path::PathBuf,
}

impl FileStore {
    pub fn new(dir: impl Into<std::path::PathBuf>) -> std::io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    fn path_for_key(&self, key: &str) -> std::path::PathBuf {
        // Sanitize key for filesystem: replace non-alphanumeric with _
        let safe_key: String = key
            .chars()
            .map(|c| if c.is_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
            .collect();
        self.dir.join(format!("{}.json", safe_key))
    }
}

impl PersistenceStore for FileStore {
    fn get(&self, key: &str) -> Option<Value> {
        let path = self.path_for_key(key);
        let data = std::fs::read_to_string(&path).ok()?;
        serde_json::from_str(&data).ok()
    }

    fn set(&self, key: &str, value: Value) {
        let path = self.path_for_key(key);
        let data = serde_json::to_string_pretty(&value)
            .expect("failed to serialize persistence value");
        let _ = std::fs::write(&path, data);
    }

    fn remove(&self, key: &str) {
        let path = self.path_for_key(key);
        let _ = std::fs::remove_file(&path);
    }

    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        let safe_prefix: String = prefix
            .chars()
            .map(|c| if c.is_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
            .collect();
        std::fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let entry = entry.ok()?;
                let name = entry.file_name().to_str()?.to_string();
                if name.starts_with(&safe_prefix) && name.ends_with(".json") {
                    Some(name.trim_end_matches(".json").to_string())
                } else {
                    None
                }
            })
            .collect()
    }
}
