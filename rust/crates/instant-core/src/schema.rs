//! ┌─────────────────────────────────────────────────────┐
//! │  SCHEMA                                             │
//! │  Entity, attribute, and link definitions for apps   │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  InstantSchemaDef                                   │
//! │  ├── entities: HashMap<String, EntityDef>           │
//! │  │     └── attrs: HashMap<String, AttrDef>          │
//! │  │          ├── value_type: string|number|bool|...  │
//! │  │          ├── unique / indexed / required         │
//! │  │          └── .optional().unique().indexed()      │
//! │  └── links: HashMap<String, LinkDef>                │
//! │        ├── forward:  LinkSide { on, has, label }    │
//! │        └── reverse:  LinkSide { on, has, label }    │
//! │                                                     │
//! │  LinkIndex (derived):                               │
//! │    etype → label → LinkInfo { is_forward, link }    │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Mirrors JS `i.schema()` / `i.entity()` /     │
//! │  `i.graph()` so Rust apps declare schemas the same  │
//! │  way. Separate from attrs.rs (which is the runtime  │
//! │  catalog from the server, not the user declaration).│
//! │                                                     │
//! │  ALTERNATIVES: Using attrs.rs for both (rejected:   │
//! │  user-facing schema API should be high-level, not   │
//! │  wire-format structs).                              │
//! │                                                     │
//! │  TESTED BY: schema::tests (inline)                  │
//! │  EDGE CASES: bidirectional link index (forward +    │
//! │  reverse entries), singular vs plural cardinality   │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/schema.rs                             │
//! └─────────────────────────────────────────────────────┘
//!
//! Schema definition types for InstantDB apps.
//!
//! Mirrors the `i.schema()` / `i.entity()` / `i.graph()` API from
//! the JS SDK's `@instantdb/core` schema module. Provides builder
//! functions (`attr_string`, `attr_number`, etc.) and container types
//! ([`EntityDef`], [`LinkDef`], [`InstantSchemaDef`]) that describe
//! an app's entities, attributes, and relationships.

use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Attribute definition (used in schema entity declarations)
// ---------------------------------------------------------------------------

/// Defines a single attribute on an entity, specifying its type and constraints.
/// Mirrors the JS SDK's `i.string()`, `i.number()`, etc.
#[derive(Debug, Clone)]
pub struct AttrDef {
    pub value_type: String, // "string", "number", "boolean", "date", "json", "any"
    pub unique: bool,
    pub indexed: bool,
    pub required: bool, // true unless .optional() was called
}

impl AttrDef {
    pub fn optional(mut self) -> Self {
        self.required = false;
        self
    }

    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    pub fn indexed(mut self) -> Self {
        self.indexed = true;
        self
    }
}

// ---------------------------------------------------------------------------
// Builder functions mirroring JS SDK: i.string(), i.number(), etc.
// ---------------------------------------------------------------------------

pub fn attr_string() -> AttrDef {
    AttrDef {
        value_type: "string".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

pub fn attr_number() -> AttrDef {
    AttrDef {
        value_type: "number".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

pub fn attr_boolean() -> AttrDef {
    AttrDef {
        value_type: "boolean".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

pub fn attr_date() -> AttrDef {
    AttrDef {
        value_type: "date".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

pub fn attr_json() -> AttrDef {
    AttrDef {
        value_type: "json".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

pub fn attr_any() -> AttrDef {
    AttrDef {
        value_type: "any".into(),
        unique: false,
        indexed: false,
        required: true,
    }
}

// ---------------------------------------------------------------------------
// Entity definition
// ---------------------------------------------------------------------------

/// Defines a single entity type and its attributes.
#[derive(Debug, Clone)]
pub struct EntityDef {
    pub attrs: HashMap<String, AttrDef>,
}

// ---------------------------------------------------------------------------
// Link definitions
// ---------------------------------------------------------------------------

/// One side of a link relationship.
#[derive(Debug, Clone)]
pub struct LinkSide {
    pub on: String,              // entity name
    pub has: String,             // "one" or "many"
    pub label: String,           // relation label
    pub on_delete: Option<String>, // "cascade"
}

/// A bidirectional link between two entities.
#[derive(Debug, Clone)]
pub struct LinkDef {
    pub forward: LinkSide,
    pub reverse: LinkSide,
}

// ---------------------------------------------------------------------------
// Schema definition
// ---------------------------------------------------------------------------

/// Top-level schema combining entities and links.
/// Mirrors JS `i.schema({ entities: {...}, links: {...} })`.
#[derive(Debug, Clone)]
pub struct InstantSchemaDef {
    pub entities: HashMap<String, EntityDef>,
    pub links: HashMap<String, LinkDef>,
}

/// Build a schema from entities and links.
pub fn schema(
    entities: HashMap<String, EntityDef>,
    links: HashMap<String, LinkDef>,
) -> InstantSchemaDef {
    InstantSchemaDef { entities, links }
}

// ---------------------------------------------------------------------------
// Link index for quick lookup: etype -> label -> LinkInfo
// ---------------------------------------------------------------------------

/// Information about a resolved link, used for fast lookup during queries.
#[derive(Debug, Clone)]
pub struct LinkInfo {
    pub is_forward: bool,
    pub is_singular: bool, // true if cardinality is "one"
    pub link: LinkDef,
}

/// Nested map: entity_name -> label -> LinkInfo
pub type LinkIndex = HashMap<String, HashMap<String, LinkInfo>>;

/// Build a link index from a schema definition.
///
/// For each link, creates two entries:
/// - forward: forward.on entity, forward.label -> LinkInfo(is_forward=true)
/// - reverse: reverse.on entity, reverse.label -> LinkInfo(is_forward=false)
pub fn create_link_index(schema: &InstantSchemaDef) -> LinkIndex {
    let mut index: LinkIndex = HashMap::new();

    for (_name, link_def) in &schema.links {
        // Forward entry: the forward side's entity + label
        let fwd_entry = index
            .entry(link_def.forward.on.clone())
            .or_default();
        fwd_entry.insert(
            link_def.forward.label.clone(),
            LinkInfo {
                is_forward: true,
                is_singular: link_def.forward.has == "one",
                link: link_def.clone(),
            },
        );

        // Reverse entry: the reverse side's entity + label
        let rev_entry = index
            .entry(link_def.reverse.on.clone())
            .or_default();
        rev_entry.insert(
            link_def.reverse.label.clone(),
            LinkInfo {
                is_forward: false,
                is_singular: link_def.reverse.has == "one",
                link: link_def.clone(),
            },
        );
    }

    index
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attr_def_builders() {
        let a = attr_string();
        assert_eq!(a.value_type, "string");
        assert!(a.required);
        assert!(!a.unique);
        assert!(!a.indexed);

        let b = attr_number().optional().unique().indexed();
        assert_eq!(b.value_type, "number");
        assert!(!b.required);
        assert!(b.unique);
        assert!(b.indexed);
    }

    #[test]
    fn create_link_index_basic() {
        let mut links = HashMap::new();
        links.insert(
            "authorPosts".into(),
            LinkDef {
                forward: LinkSide {
                    on: "authors".into(),
                    has: "many".into(),
                    label: "posts".into(),
                    on_delete: None,
                },
                reverse: LinkSide {
                    on: "posts".into(),
                    has: "one".into(),
                    label: "author".into(),
                    on_delete: None,
                },
            },
        );

        let schema_def = schema(HashMap::new(), links);
        let idx = create_link_index(&schema_def);

        // Forward: authors -> posts
        let authors_links = idx.get("authors").unwrap();
        let posts_info = authors_links.get("posts").unwrap();
        assert!(posts_info.is_forward);
        assert!(!posts_info.is_singular); // "many"

        // Reverse: posts -> author
        let posts_links = idx.get("posts").unwrap();
        let author_info = posts_links.get("author").unwrap();
        assert!(!author_info.is_forward);
        assert!(author_info.is_singular); // "one"
    }
}
