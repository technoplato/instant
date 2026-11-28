//! ┌─────────────────────────────────────────────────────────┐
//! │  PERSISTENCE                                            │
//! │  Local key-value storage trait for offline-first state   │
//! │  (pending mutations, auth, query cache)                  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   PersistenceStore trait                                 │
//! │   ┌──────────────────────────────────────┐              │
//! │   │  get(key) -> Option<Value>           │              │
//! │   │  set(key, Value)                     │              │
//! │   │  remove(key)                         │              │
//! │   │  keys_with_prefix(prefix) -> Vec     │              │
//! │   └──────────────┬───────────────────────┘              │
//! │                  │                                       │
//! │         ┌────────┴────────┐                              │
//! │         ▼                 ▼                               │
//! │   ┌──────────────┐ ┌──────────────┐                     │
//! │   │ InMemoryStore│ │  FileStore   │                     │
//! │   │ HashMap<K,V> │ │  dir/*.json  │                     │
//! │   │ (volatile)   │ │ (persistent) │                     │
//! │   └──────────────┘ └──────────────┘                     │
//! │                                                         │
//! │   Well-known keys:                                      │
//! │   • "pending_mutations"  — unconfirmed mutation array    │
//! │   • "auth_user"          — authenticated user object     │
//! │   • "query_cache:{hash}" — cached query results          │
//! │   • "local_id:{name}"    — device-local stable IDs       │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Offline-first needs persist-and-replay of pending │
//! │  mutations. A trait lets users choose their backend      │
//! │  (memory for tests, file for CLI, SQLite for mobile).   │
//! │                                                         │
//! │  ALTERNATIVES: Could hardcode SQLite, but the trait     │
//! │  approach keeps the crate dependency-light and lets     │
//! │  WASM targets use IndexedDB or localStorage.            │
//! │                                                         │
//! │  TESTED BY: persistence::tests (inline) — InMemoryStore │
//! │  CRUD, prefix queries, FileStore round-trip             │
//! │  EDGE CASES:                                            │
//! │  • FileStore sanitizes keys (non-alnum -> underscore)   │
//! │  • Mutex lock poisoning uses expect() with message      │
//! │  • FileStore::new creates directory if missing          │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from JS SDK                    │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow -- persistence.rs  │
//! └─────────────────────────────────────────────────────────┘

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
            .map(|c| {
                if c.is_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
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
        let data =
            serde_json::to_string_pretty(&value).expect("failed to serialize persistence value");
        let _ = std::fs::write(&path, data);
    }

    fn remove(&self, key: &str) {
        let path = self.path_for_key(key);
        let _ = std::fs::remove_file(&path);
    }

    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        let safe_prefix: String = prefix
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_memory_store_basic_operations() {
        let store = InMemoryStore::new();

        assert!(store.get("key1").is_none());

        store.set("key1", serde_json::json!("hello"));
        assert_eq!(store.get("key1"), Some(serde_json::json!("hello")));

        store.set("key1", serde_json::json!(42));
        assert_eq!(store.get("key1"), Some(serde_json::json!(42)));

        store.remove("key1");
        assert!(store.get("key1").is_none());
    }

    #[test]
    fn in_memory_store_keys_with_prefix() {
        let store = InMemoryStore::new();
        store.set("query_cache:abc", serde_json::json!(1));
        store.set("query_cache:def", serde_json::json!(2));
        store.set("auth_user", serde_json::json!(3));

        let mut keys = store.keys_with_prefix("query_cache:");
        keys.sort();
        assert_eq!(keys, vec!["query_cache:abc", "query_cache:def"]);
    }

    #[test]
    fn file_store_roundtrip() {
        let dir = std::env::temp_dir().join(format!(
            "instant_test_{}",
            instant_core::utils::id::uuid_v4()
        ));
        let store = FileStore::new(&dir).expect("should create file store");

        store.set("test_key", serde_json::json!({"nested": true}));
        let val = store.get("test_key");
        assert_eq!(val, Some(serde_json::json!({"nested": true})));

        store.remove("test_key");
        assert!(store.get("test_key").is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
