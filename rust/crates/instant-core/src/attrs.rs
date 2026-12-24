//! ┌─────────────────────────────────────────────────────┐
//! │  ATTRS                                              │
//! │  Runtime attribute catalog from the InstantDB server│
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  InstantDBAttr (wire format, kebab-case serde)      │
//! │  ├── id, value_type (blob|ref), cardinality         │
//! │  ├── forward_identity: (id, etype, label)           │
//! │  ├── reverse_identity: Option<(id, etype, label)>   │
//! │  └── flags: unique, index, required, primary        │
//! │                                                     │
//! │  AttrsStore (indexed catalog)                       │
//! │  ├── attrs: HashMap<id, InstantDBAttr>              │
//! │  └── lazy caches (invalidated on mutation):         │
//! │       ├── blob_attrs:     etype → label → attr      │
//! │       ├── primary_keys:   etype → attr              │
//! │       ├── forward_idents: etype → label → attr      │
//! │       └── rev_idents:     etype → label → attr      │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: The server sends an attribute catalog at      │
//! │  connection time. Every query and mutation needs     │
//! │  fast attr lookups by id, etype+label, or type.     │
//! │  Lazy caches avoid rebuilding indexes on every call.│
//! │                                                     │
//! │  ALTERNATIVES: Eagerly rebuilding on every change   │
//! │  (wasteful); exposing raw HashMap (no encapsulation)│
//! │                                                     │
//! │  TESTED BY: attrs::tests (inline)                   │
//! │  EDGE CASES: serde kebab-case roundtrip, cache      │
//! │  invalidation on add/delete/update, primary key     │
//! │  fallback to "id" label                             │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/attrs.rs                              │
//! └─────────────────────────────────────────────────────┘
//!
//! Attribute catalog -- metadata about every attribute in an InstantDB app.
//!
//! Rust port of `attrs.ts` from the InstantDB JS client SDK.
//! Each attribute has an id, value type (blob or ref), cardinality,
//! forward/reverse identities, and constraint flags. The [`AttrsStore`]
//! indexes these for fast lookup by id, name, or (etype, label) pair.
//!
//! Key types: [`InstantDBAttr`], [`AttrsStore`].

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use serde::{Deserialize, Serialize};
use crate::schema::LinkIndex;

/// [id, etype, label]
pub type Ident = (String, String, String);

// ---------------------------------------------------------------------------
// InstantDBAttr
// ---------------------------------------------------------------------------

/// An attribute definition as stored in the InstantDB server's attr catalog.
/// JSON keys use kebab-case (e.g. "forward-identity", "value-type").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstantDBAttr {
    pub id: String,

    #[serde(rename = "value-type")]
    pub value_type: String, // "blob" or "ref"

    pub cardinality: String, // "one" or "many"

    #[serde(rename = "forward-identity")]
    pub forward_identity: (String, String, String),

    #[serde(
        rename = "reverse-identity",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub reverse_identity: Option<(String, String, String)>,

    #[serde(rename = "unique?", default)]
    pub unique: bool,

    #[serde(rename = "index?", default)]
    pub index: bool,

    #[serde(rename = "required?", default)]
    pub required: bool,

    #[serde(rename = "primary?", default)]
    pub primary: bool,

    #[serde(
        rename = "inferred-types",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub inferred_types: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,

    #[serde(
        rename = "on-delete",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub on_delete: Option<String>, // "cascade"

    #[serde(
        rename = "on-delete-reverse",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub on_delete_reverse: Option<String>,

    #[serde(
        rename = "checked-data-type",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub checked_data_type: Option<String>, // "number", "string", "boolean", "date"

    #[serde(
        rename = "indexing?",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub indexing: Option<bool>,

    #[serde(
        rename = "setting-unique?",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub setting_unique: Option<bool>,

    #[serde(
        rename = "isUnsynced",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub is_unsynced: Option<bool>,
}

/// A part more does not compile here: [`InstantDBAttr::READ_AS`] goes up with it.
const _: fn(InstantDBAttr) = |InstantDBAttr {
    id: _,
    value_type: _,
    cardinality: _,
    forward_identity: _,
    reverse_identity: _,
    unique: _,
    index: _,
    required: _,
    primary: _,
    inferred_types: _,
    catalog: _,
    on_delete: _,
    on_delete_reverse: _,
    checked_data_type: _,
    indexing: _,
    setting_unique: _,
    is_unsynced: _,
}| {};

impl InstantDBAttr {
    /// Which parts of an attribute are read and written here. What a build
    /// stored is all a server said only to builds that read the same parts.
    pub const READ_AS: u32 = 1;

    /// True when the attribute stores a blob value (not a reference).
    pub fn is_blob(&self) -> bool {
        self.value_type == "blob"
    }

    /// True when the attribute stores a reference to another entity.
    pub fn is_ref(&self) -> bool {
        self.value_type == "ref"
    }

    /// True when cardinality is "one" (entity-attribute uniqueness).
    pub fn has_ea(&self) -> bool {
        self.cardinality == "one"
    }

    /// The entity type from the forward identity.
    pub fn fwd_etype(&self) -> &str {
        &self.forward_identity.1
    }

    /// The label from the forward identity.
    pub fn fwd_label(&self) -> &str {
        &self.forward_identity.2
    }

    /// The entity type from the reverse identity, if present.
    pub fn rev_etype(&self) -> Option<&str> {
        self.reverse_identity.as_ref().map(|r| r.1.as_str())
    }

    /// The label from the reverse identity, if present.
    pub fn rev_label(&self) -> Option<&str> {
        self.reverse_identity.as_ref().map(|r| r.2.as_str())
    }
}

// ---------------------------------------------------------------------------
// AttrsStore
// ---------------------------------------------------------------------------

/// Stores attributes by ID with lazy-computed indexes for fast lookups.
///
/// Caches are built on first access and invalidated whenever the underlying
/// attrs map changes (add/delete/update).
///
/// The map and every lookup table are shared: a copy of the catalog is a
/// handful of pointers, whatever the number of attributes, and the tables
/// one copy built are the other's too. A copy that then changes (an
/// attribute added, deleted or updated) gets its own map at that moment and
/// leaves the original as it was.
pub struct AttrsStore {
    pub attrs: Arc<HashMap<String, InstantDBAttr>>,
    pub link_index: Option<Arc<LinkIndex>>,

    // Lookup tables, each built the first time it is asked for and then
    // shared by every copy of this catalog that still holds the same
    // attributes (a copy that changes gets new, empty ones).
    // etype -> label -> attr (blob attrs only)
    blob_attrs_cache: Arc<OnceLock<ByTypeAndLabel>>,
    // etype -> attr (primary key attrs)
    primary_keys_cache: Arc<OnceLock<HashMap<String, InstantDBAttr>>>,
    // etype -> label -> attr (forward idents)
    forward_idents_cache: Arc<OnceLock<ByTypeAndLabel>>,
    // etype -> label -> attr (reverse idents)
    rev_idents_cache: Arc<OnceLock<ByTypeAndLabel>>,
}

/// Attributes by entity type, then by label.
type ByTypeAndLabel = HashMap<String, HashMap<String, InstantDBAttr>>;

/// A copy of the catalog: shared, so its cost does not grow with the number
/// of attributes. Still counted for tests (`probe::catalog_copies`), which
/// hold the client to making none where none is needed.
impl Clone for AttrsStore {
    fn clone(&self) -> Self {
        crate::probe::count_catalog_copy();
        AttrsStore {
            attrs: self.attrs.clone(),
            link_index: self.link_index.clone(),
            blob_attrs_cache: self.blob_attrs_cache.clone(),
            primary_keys_cache: self.primary_keys_cache.clone(),
            forward_idents_cache: self.forward_idents_cache.clone(),
            rev_idents_cache: self.rev_idents_cache.clone(),
        }
    }
}

impl AttrsStore {
    /// Create a new store from a map of attrs and an optional link index.
    pub fn new(attrs: HashMap<String, InstantDBAttr>, link_index: Option<LinkIndex>) -> Self {
        AttrsStore {
            attrs: Arc::new(attrs),
            link_index: link_index.map(Arc::new),
            blob_attrs_cache: Arc::default(),
            primary_keys_cache: Arc::default(),
            forward_idents_cache: Arc::default(),
            rev_idents_cache: Arc::default(),
        }
    }

    /// Clear all cached indexes. Called after any mutation to attrs. The
    /// tables other copies of the catalog hold are left as they are: theirs
    /// are of the attributes they still hold.
    pub fn reset_indexes(&mut self) {
        self.blob_attrs_cache = Arc::default();
        self.primary_keys_cache = Arc::default();
        self.forward_idents_cache = Arc::default();
        self.rev_idents_cache = Arc::default();
    }

    /// Add an attribute, resetting caches.
    pub fn add_attr(&mut self, attr: InstantDBAttr) {
        Arc::make_mut(&mut self.attrs).insert(attr.id.clone(), attr);
        self.reset_indexes();
    }

    /// Delete an attribute by ID, resetting caches.
    pub fn delete_attr(&mut self, attr_id: &str) {
        Arc::make_mut(&mut self.attrs).remove(attr_id);
        self.reset_indexes();
    }

    /// Merge a partial attribute into an existing one.
    /// Only fields present in `partial` overwrite the existing attr.
    pub fn update_attr(&mut self, partial: InstantDBAttr) {
        let attrs = Arc::make_mut(&mut self.attrs);
        if let Some(existing) = attrs.get_mut(&partial.id) {
            existing.value_type = partial.value_type;
            existing.cardinality = partial.cardinality;
            existing.forward_identity = partial.forward_identity;
            if partial.reverse_identity.is_some() {
                existing.reverse_identity = partial.reverse_identity;
            }
            existing.unique = partial.unique;
            existing.index = partial.index;
            existing.required = partial.required;
            existing.primary = partial.primary;
            if partial.inferred_types.is_some() {
                existing.inferred_types = partial.inferred_types;
            }
            if partial.catalog.is_some() {
                existing.catalog = partial.catalog;
            }
            if partial.on_delete.is_some() {
                existing.on_delete = partial.on_delete;
            }
            if partial.on_delete_reverse.is_some() {
                existing.on_delete_reverse = partial.on_delete_reverse;
            }
            if partial.checked_data_type.is_some() {
                existing.checked_data_type = partial.checked_data_type;
            }
            if partial.indexing.is_some() {
                existing.indexing = partial.indexing;
            }
            if partial.setting_unique.is_some() {
                existing.setting_unique = partial.setting_unique;
            }
            if partial.is_unsynced.is_some() {
                existing.is_unsynced = partial.is_unsynced;
            }
        } else {
            // No existing attr to merge into; just insert.
            attrs.insert(partial.id.clone(), partial);
        }
        self.reset_indexes();
    }

    /// Get an attribute by ID.
    pub fn get_attr(&self, id: &str) -> Option<&InstantDBAttr> {
        self.attrs.get(id)
    }

    // -----------------------------------------------------------------------
    // Lazy-computed indexes
    // -----------------------------------------------------------------------

    /// Build and cache: etype -> label -> attr for all blob attrs.
    pub fn blob_attrs(&mut self) -> &HashMap<String, HashMap<String, InstantDBAttr>> {
        self.blob_attrs_table()
    }

    fn blob_attrs_table(&self) -> &ByTypeAndLabel {
        self.blob_attrs_cache.get_or_init(|| {
            let mut index: ByTypeAndLabel = HashMap::new();
            for attr in self.attrs.values() {
                if attr.is_blob() {
                    let etype = attr.fwd_etype().to_string();
                    let label = attr.fwd_label().to_string();
                    index.entry(etype).or_default().insert(label, attr.clone());
                }
            }
            index
        })
    }

    /// Build and cache: etype -> attr for primary key attrs.
    pub fn primary_keys(&mut self) -> &HashMap<String, InstantDBAttr> {
        self.primary_keys_table()
    }

    fn primary_keys_table(&self) -> &HashMap<String, InstantDBAttr> {
        self.primary_keys_cache.get_or_init(|| {
            let mut index: HashMap<String, InstantDBAttr> = HashMap::new();
            for attr in self.attrs.values() {
                if attr.primary {
                    let etype = attr.fwd_etype().to_string();
                    index.insert(etype, attr.clone());
                }
            }
            index
        })
    }

    /// Build and cache: etype -> label -> attr for forward identities.
    pub fn forward_idents(&mut self) -> &HashMap<String, HashMap<String, InstantDBAttr>> {
        self.forward_idents_table()
    }

    fn forward_idents_table(&self) -> &ByTypeAndLabel {
        self.forward_idents_cache.get_or_init(|| {
            let mut index: ByTypeAndLabel = HashMap::new();
            for attr in self.attrs.values() {
                let etype = attr.fwd_etype().to_string();
                let label = attr.fwd_label().to_string();
                index.entry(etype).or_default().insert(label, attr.clone());
            }
            index
        })
    }

    /// Build and cache: etype -> label -> attr for reverse identities.
    pub fn rev_idents(&mut self) -> &HashMap<String, HashMap<String, InstantDBAttr>> {
        self.rev_idents_table()
    }

    fn rev_idents_table(&self) -> &ByTypeAndLabel {
        self.rev_idents_cache.get_or_init(|| {
            let mut index: ByTypeAndLabel = HashMap::new();
            for attr in self.attrs.values() {
                if let (Some(etype), Some(label)) = (attr.rev_etype(), attr.rev_label()) {
                    index
                        .entry(etype.to_string())
                        .or_default()
                        .insert(label.to_string(), attr.clone());
                }
            }
            index
        })
    }

    /// Look up an attr by forward identity (etype, label).
    pub fn get_attr_by_fwd_ident(
        &mut self,
        etype: &str,
        label: &str,
    ) -> Option<&InstantDBAttr> {
        self.fwd_ident(etype, label)
    }

    /// Look up an attr by reverse identity (etype, label).
    pub fn get_attr_by_rev_ident(
        &mut self,
        etype: &str,
        label: &str,
    ) -> Option<&InstantDBAttr> {
        self.rev_ident(etype, label)
    }

    /// The attribute `etype` declares under `label`: one lookup in a table
    /// built once, for a caller that only reads the catalog.
    pub fn fwd_ident(&self, etype: &str, label: &str) -> Option<&InstantDBAttr> {
        self.forward_idents_table().get(etype).and_then(|labels| labels.get(label))
    }

    /// The link whose far end `etype` sees under `label`: one lookup, as
    /// [`Self::fwd_ident`].
    pub fn rev_ident(&self, etype: &str, label: &str) -> Option<&InstantDBAttr> {
        self.rev_idents_table().get(etype).and_then(|labels| labels.get(label))
    }

    /// Get all blob attrs for a given entity type.
    pub fn get_blob_attrs(
        &mut self,
        etype: &str,
    ) -> Option<&HashMap<String, InstantDBAttr>> {
        self.blob_attrs_table().get(etype)
    }

    /// Get the primary key attr for an entity type.
    /// Checks the explicit primary_keys index first, then falls back
    /// to looking for a forward-ident attr with label "id".
    pub fn get_primary_key_attr(&mut self, etype: &str) -> Option<&InstantDBAttr> {
        self.primary_keys_table()
            .get(etype)
            .or_else(|| self.fwd_ident(etype, "id"))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to build a minimal blob attr.
    fn blob_attr(id: &str, etype: &str, label: &str) -> InstantDBAttr {
        InstantDBAttr {
            id: id.into(),
            value_type: "blob".into(),
            cardinality: "one".into(),
            forward_identity: ("fwd-id".into(), etype.into(), label.into()),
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

    /// Helper to build a ref attr with reverse identity.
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
            forward_identity: ("fwd-id".into(), fwd_etype.into(), fwd_label.into()),
            reverse_identity: Some(("rev-id".into(), rev_etype.into(), rev_label.into())),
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

    #[test]
    fn attr_type_checks() {
        let b = blob_attr("a1", "users", "name");
        assert!(b.is_blob());
        assert!(!b.is_ref());
        assert!(b.has_ea()); // cardinality "one"

        let r = ref_attr("a2", "users", "posts", "posts", "author");
        assert!(r.is_ref());
        assert!(!r.is_blob());
        assert!(!r.has_ea()); // cardinality "many"
    }

    #[test]
    fn attr_identity_accessors() {
        let r = ref_attr("a2", "users", "posts", "posts", "author");
        assert_eq!(r.fwd_etype(), "users");
        assert_eq!(r.fwd_label(), "posts");
        assert_eq!(r.rev_etype(), Some("posts"));
        assert_eq!(r.rev_label(), Some("author"));

        let b = blob_attr("a1", "users", "name");
        assert_eq!(b.rev_etype(), None);
        assert_eq!(b.rev_label(), None);
    }

    #[test]
    fn store_blob_attrs_index() {
        let mut attrs = HashMap::new();
        attrs.insert("a1".into(), blob_attr("a1", "users", "name"));
        attrs.insert("a2".into(), blob_attr("a2", "users", "email"));
        attrs.insert("a3".into(), blob_attr("a3", "posts", "title"));
        attrs.insert(
            "a4".into(),
            ref_attr("a4", "users", "posts", "posts", "author"),
        );

        let mut store = AttrsStore::new(attrs, None);

        let user_blobs = store.get_blob_attrs("users").unwrap();
        assert_eq!(user_blobs.len(), 2);
        assert!(user_blobs.contains_key("name"));
        assert!(user_blobs.contains_key("email"));

        let post_blobs = store.get_blob_attrs("posts").unwrap();
        assert_eq!(post_blobs.len(), 1);
        assert!(post_blobs.contains_key("title"));

        // ref attr should not appear in blob index
        assert!(store.get_blob_attrs("nonexistent").is_none());
    }

    #[test]
    fn store_forward_and_reverse_idents() {
        let mut attrs = HashMap::new();
        attrs.insert("a1".into(), blob_attr("a1", "users", "name"));
        attrs.insert(
            "a2".into(),
            ref_attr("a2", "users", "posts", "posts", "author"),
        );

        let mut store = AttrsStore::new(attrs, None);

        // Forward lookup
        let fwd = store.get_attr_by_fwd_ident("users", "name");
        assert!(fwd.is_some());
        assert_eq!(fwd.unwrap().id, "a1");

        let fwd_ref = store.get_attr_by_fwd_ident("users", "posts");
        assert!(fwd_ref.is_some());
        assert_eq!(fwd_ref.unwrap().id, "a2");

        // Reverse lookup
        let rev = store.get_attr_by_rev_ident("posts", "author");
        assert!(rev.is_some());
        assert_eq!(rev.unwrap().id, "a2");

        assert!(store.get_attr_by_rev_ident("users", "name").is_none());
    }

    #[test]
    fn store_primary_key_explicit() {
        let mut pk_attr = blob_attr("a-pk", "users", "handle");
        pk_attr.primary = true;

        let mut attrs = HashMap::new();
        attrs.insert("a-pk".into(), pk_attr);
        attrs.insert("a-id".into(), blob_attr("a-id", "users", "id"));

        let mut store = AttrsStore::new(attrs, None);

        // Explicit primary key should win over "id" fallback
        let pk = store.get_primary_key_attr("users").unwrap();
        assert_eq!(pk.id, "a-pk");
    }

    #[test]
    fn store_primary_key_fallback_to_id() {
        let mut attrs = HashMap::new();
        attrs.insert("a-id".into(), blob_attr("a-id", "users", "id"));
        attrs.insert("a-name".into(), blob_attr("a-name", "users", "name"));

        let mut store = AttrsStore::new(attrs, None);

        // No explicit primary, should fall back to "id" label
        let pk = store.get_primary_key_attr("users").unwrap();
        assert_eq!(pk.fwd_label(), "id");
    }

    #[test]
    fn store_add_delete_resets_cache() {
        let mut attrs = HashMap::new();
        attrs.insert("a1".into(), blob_attr("a1", "users", "name"));

        let mut store = AttrsStore::new(attrs, None);

        // Build cache
        assert!(store.get_blob_attrs("users").is_some());

        // Add new attr
        store.add_attr(blob_attr("a2", "users", "email"));
        let user_blobs = store.get_blob_attrs("users").unwrap();
        assert_eq!(user_blobs.len(), 2);

        // Delete attr
        store.delete_attr("a1");
        let user_blobs = store.get_blob_attrs("users").unwrap();
        assert_eq!(user_blobs.len(), 1);
        assert!(user_blobs.contains_key("email"));
    }

    #[test]
    fn serde_roundtrip() {
        let attr = blob_attr("abc-123", "users", "name");
        let json = serde_json::to_string(&attr).unwrap();
        let parsed: InstantDBAttr = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.id, "abc-123");
        assert_eq!(parsed.fwd_etype(), "users");
        assert_eq!(parsed.fwd_label(), "name");
    }

    #[test]
    fn serde_from_kebab_case_json() {
        let json = r#"{
            "id": "attr-1",
            "value-type": "blob",
            "cardinality": "one",
            "forward-identity": ["fwd-id-1", "users", "name"],
            "unique?": true,
            "index?": false,
            "required?": true,
            "primary?": false
        }"#;
        let attr: InstantDBAttr = serde_json::from_str(json).unwrap();
        assert_eq!(attr.id, "attr-1");
        assert_eq!(attr.value_type, "blob");
        assert!(attr.unique);
        assert!(attr.required);
        assert!(!attr.primary);
        assert_eq!(attr.fwd_etype(), "users");
        assert_eq!(attr.fwd_label(), "name");
    }
}
