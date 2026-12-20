//! ┌─────────────────────────────────────────────────────┐
//! │  QUERY_VALIDATION                                   │
//! │  Validates InstaQL queries against the app schema   │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  InstantSchemaDef                                   │
//! │       │                                             │
//! │       ▼  enrich_schema()                            │
//! │  EnrichedSchema                                     │
//! │  ├── entities: HashMap<name, EnrichedEntity>        │
//! │  │     ├── attrs: HashMap<name, AttrDef>            │
//! │  │     └── links: HashMap<label, EnrichedLink>      │
//! │  │          └── entity_name (target)                │
//! │  │                                                  │
//! │  validate_query(query, enriched)                    │
//! │    ├─ entity name exists?                           │
//! │    ├─ $ clause: where keys are attrs or links?      │
//! │    ├─ nested sub-queries: link label exists?        │
//! │    └─ recurse into sub-query targets                │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Catches typos and schema mismatches at query  │
//! │  time instead of returning empty results silently.  │
//! │  Separate from tx_validation because query shape    │
//! │  (nested JSON) differs from tx shape (op arrays).   │
//! │                                                     │
//! │  ALTERNATIVES: Server-only validation (rejected:    │
//! │  wastes a round-trip); combining with tx_validation │
//! │  (different input shapes, hard to share logic).     │
//! │                                                     │
//! │  TESTED BY: query_validation::tests (inline)        │
//! │  EDGE CASES: nested link traversal validation,      │
//! │  unknown entity with helpful "available" message,   │
//! │  $ clause with mix of valid attrs and bad links     │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/query_validation.rs                   │
//! └─────────────────────────────────────────────────────┘
//!
//! InstaQL query validation against a schema.
//!
//! Before executing a query, this module checks that referenced entity types,
//! attributes, and links actually exist in the schema. It enriches the raw
//! schema with pre-computed link lookups ([`EnrichedSchema`]) to make
//! validation efficient.
//!
//! Key function: [`validate_query`].

use std::collections::HashMap;
use std::fmt;

use crate::schema::{AttrDef, InstantSchemaDef};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Enriched schema types (computed link index for validation)
// ---------------------------------------------------------------------------

/// A link from one entity to another, resolved from the schema's LinkDefs.
#[derive(Debug, Clone)]
pub struct EnrichedLink {
    pub entity_name: String,
}

/// An entity with its attrs and computed link map.
#[derive(Debug, Clone)]
pub struct EnrichedEntity {
    pub attrs: HashMap<String, AttrDef>,
    pub links: HashMap<String, EnrichedLink>,
}

/// Schema with pre-computed link lookups for every entity.
#[derive(Debug, Clone)]
pub struct EnrichedSchema {
    pub entities: HashMap<String, EnrichedEntity>,
}

/// Build an EnrichedSchema from an InstantSchemaDef.
///
/// For each LinkDef, we add two entries:
/// - On the forward entity (forward.on), label = forward.label, target = reverse.on
/// - On the reverse entity (reverse.on), label = reverse.label, target = forward.on
pub fn enrich_schema(schema: &InstantSchemaDef) -> EnrichedSchema {
    let mut entities: HashMap<String, EnrichedEntity> = HashMap::new();

    // Seed with all declared entities and their attrs.
    for (ename, edef) in &schema.entities {
        entities.insert(
            ename.clone(),
            EnrichedEntity {
                attrs: edef.attrs.clone(),
                links: HashMap::new(),
            },
        );
    }

    // Add links from LinkDefs.
    for (_link_name, link_def) in &schema.links {
        // Forward side: entity = forward.on, label = forward.label, target = reverse.on
        if let Some(ent) = entities.get_mut(&link_def.forward.on) {
            ent.links.insert(
                link_def.forward.label.clone(),
                EnrichedLink {
                    entity_name: link_def.reverse.on.clone(),
                },
            );
        }

        // Reverse side: entity = reverse.on, label = reverse.label, target = forward.on
        if let Some(ent) = entities.get_mut(&link_def.reverse.on) {
            ent.links.insert(
                link_def.reverse.label.clone(),
                EnrichedLink {
                    entity_name: link_def.forward.on.clone(),
                },
            );
        }
    }

    EnrichedSchema { entities }
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct QueryValidationError {
    pub message: String,
    pub path: Option<String>,
}

impl fmt::Display for QueryValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ref path) = self.path {
            write!(f, "At path '{}': {}", path, self.message)
        } else {
            write!(f, "{}", self.message)
        }
    }
}

impl std::error::Error for QueryValidationError {}

impl QueryValidationError {
    fn new(message: impl Into<String>, path: Option<&str>) -> Self {
        QueryValidationError {
            message: message.into(),
            path: path.map(|s| s.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const DOLLAR_SIGN_KEYS: &[&str] = &[
    "where",
    "order",
    "limit",
    "last",
    "first",
    "offset",
    "after",
    "afterInclusive",
    "before",
    "beforeInclusive",
    "fields",
    "aggregate",
];

const PAGINATION_PARAMS: &[&str] = &[
    "offset",
    "before",
    "beforeInclusive",
    "after",
    "afterInclusive",
    "first",
    "last",
];

// ---------------------------------------------------------------------------
// UUID validation (simple regex-like: 8-4-4-4-12 lowercase hex)
// ---------------------------------------------------------------------------

fn is_valid_uuid(s: &str) -> bool {
    let parts: Vec<&str> = s.split('-').collect();
    if parts.len() != 5 {
        return false;
    }
    let expected_lens = [8, 4, 4, 4, 12];
    for (part, &expected_len) in parts.iter().zip(expected_lens.iter()) {
        if part.len() != expected_len {
            return false;
        }
        if !part.chars().all(|c| c.is_ascii_hexdigit()) {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Type helpers
// ---------------------------------------------------------------------------

fn value_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Int(_) | Value::Float(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Check if a value is valid for the given expected type.
/// "any" / "json" types accept everything. null is always valid.
fn is_valid_value_for_type(value: &Value, expected_type: &str, is_any_type: bool) -> bool {
    if is_any_type {
        return true;
    }
    if value.is_null() {
        return true;
    }
    match expected_type {
        "string" => value.is_string(),
        "number" => value.is_number(),
        "boolean" => value.is_bool(),
        "date" => value.is_string() || value.is_number(),
        _ => true, // unknown / json / any
    }
}

// ---------------------------------------------------------------------------
// Operator validation
// ---------------------------------------------------------------------------

fn validate_operator(
    op: &str,
    op_value: &Value,
    expected_type: &str,
    attr_name: &str,
    entity_name: &str,
    attr_def: &AttrDef,
    path: &str,
) -> Result<(), QueryValidationError> {
    let is_any_type = attr_def.value_type == "json";

    let assert_valid_value =
        |op_name: &str, exp_type: &str, val: &Value| -> Result<(), QueryValidationError> {
            if !is_valid_value_for_type(val, exp_type, is_any_type) {
                return Err(QueryValidationError::new(
                    format!(
                        "Invalid value for operator '{}' on attribute '{}' in entity '{}'. \
                         Expected {}, but received: {}",
                        op_name,
                        attr_name,
                        entity_name,
                        exp_type,
                        value_type_name(val),
                    ),
                    Some(path),
                ));
            }
            Ok(())
        };

    match op {
        "in" | "$in" => {
            if let Some(arr) = op_value.as_array() {
                for item in arr {
                    assert_valid_value(op, expected_type, item)?;
                }
            } else {
                return Err(QueryValidationError::new(
                    format!(
                        "Operator '{}' for attribute '{}' in entity '{}' must be an array, \
                         but received: {}",
                        op,
                        attr_name,
                        entity_name,
                        value_type_name(op_value),
                    ),
                    Some(path),
                ));
            }
        }
        "$not" | "$ne" | "$gt" | "$lt" | "$gte" | "$lte" => {
            assert_valid_value(op, expected_type, op_value)?;
        }
        "$like" | "$ilike" => {
            assert_valid_value(op, "string", op_value)?;
            if op == "$ilike" && !attr_def.indexed {
                return Err(QueryValidationError::new(
                    format!(
                        "Operator '{}' can only be used with indexed attributes, \
                         but '{}' in entity '{}' is not indexed",
                        op, attr_name, entity_name,
                    ),
                    Some(path),
                ));
            }
        }
        "$isNull" => {
            assert_valid_value(op, "boolean", op_value)?;
        }
        _ => {
            return Err(QueryValidationError::new(
                format!(
                    "Unknown operator '{}' for attribute '{}' in entity '{}'",
                    op, attr_name, entity_name,
                ),
                Some(path),
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// WHERE clause value validation
// ---------------------------------------------------------------------------

fn validate_where_clause_value(
    value: &Value,
    attr_name: &str,
    attr_def: &AttrDef,
    entity_name: &str,
    path: &str,
) -> Result<(), QueryValidationError> {
    let expected_type = &attr_def.value_type;
    let is_any_type = attr_def.value_type == "json";

    // If it is an object (not array, not null), treat keys as operators
    if let Some(obj) = value.as_object() {
        // For "json" / any type, allow complex objects without treating them as operators
        if is_any_type {
            return Ok(());
        }

        for (op, op_value) in obj {
            let op_path = format!("{}.{}", path, op);
            validate_operator(
                op, op_value, expected_type, attr_name, entity_name, attr_def, &op_path,
            )?;
        }
    } else {
        // Direct value comparison
        if !is_valid_value_for_type(value, expected_type, is_any_type) {
            return Err(QueryValidationError::new(
                format!(
                    "Invalid value for attribute '{}' in entity '{}'. \
                     Expected {}, but received: {}",
                    attr_name,
                    entity_name,
                    expected_type,
                    value_type_name(value),
                ),
                Some(path),
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Dot-notation path validation
// ---------------------------------------------------------------------------

fn validate_dot_notation_attribute(
    dot_path: &str,
    value: &Value,
    start_entity_name: &str,
    enriched: &EnrichedSchema,
    path: &str,
) -> Result<(), QueryValidationError> {
    let parts: Vec<&str> = dot_path.split('.').collect();
    if parts.len() < 2 {
        return Err(QueryValidationError::new(
            format!(
                "Invalid dot notation path '{}'. Must contain at least one dot.",
                dot_path
            ),
            Some(path),
        ));
    }

    let mut current_entity_name = start_entity_name.to_string();

    // Traverse all parts except the last (those are links)
    for i in 0..parts.len() - 1 {
        let link_name = parts[i];
        let current_entity = enriched.entities.get(&current_entity_name).ok_or_else(|| {
            QueryValidationError::new(
                format!(
                    "Entity '{}' does not exist in schema while traversing \
                     dot notation path '{}'.",
                    current_entity_name, dot_path,
                ),
                Some(path),
            )
        })?;

        let link = current_entity.links.get(link_name).ok_or_else(|| {
            let available: Vec<&String> = current_entity.links.keys().collect();
            let available_str = if available.is_empty() {
                "none".to_string()
            } else {
                available
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            QueryValidationError::new(
                format!(
                    "Link '{}' does not exist on entity '{}' in dot notation path '{}'. \
                     Available links: {}",
                    link_name, current_entity_name, dot_path, available_str,
                ),
                Some(path),
            )
        })?;

        current_entity_name = link.entity_name.clone();
    }

    // Validate the final attribute
    let final_attr_name = parts[parts.len() - 1];
    let final_entity = enriched.entities.get(&current_entity_name).ok_or_else(|| {
        QueryValidationError::new(
            format!(
                "Target entity '{}' does not exist in schema for dot notation path '{}'.",
                current_entity_name, dot_path,
            ),
            Some(path),
        )
    })?;

    // "id" is always valid (string type, indexed)
    if final_attr_name == "id" {
        if let Some(s) = value.as_str() {
            if !is_valid_uuid(s) {
                return Err(QueryValidationError::new(
                    format!(
                        "Invalid value for id field in entity '{}'. \
                         Expected a UUID, but received: {}",
                        current_entity_name, s,
                    ),
                    Some(path),
                ));
            }
        }
        let id_attr = AttrDef {
            value_type: "string".into(),
            unique: false,
            indexed: true,
            required: true,
        };
        return validate_where_clause_value(value, dot_path, &id_attr, start_entity_name, path);
    }

    // Check if it is a link name on the final entity
    if final_entity.links.contains_key(final_attr_name) {
        if let Some(s) = value.as_str() {
            if !is_valid_uuid(s) {
                return Err(QueryValidationError::new(
                    format!(
                        "Invalid value for link '{}' in entity '{}'. \
                         Expected a UUID, but received: {}",
                        final_attr_name, current_entity_name, s,
                    ),
                    Some(path),
                ));
            }
        }
        let link_attr = AttrDef {
            value_type: "string".into(),
            unique: false,
            indexed: true,
            required: true,
        };
        return validate_where_clause_value(value, dot_path, &link_attr, start_entity_name, path);
    }

    // Must be a real attribute
    let attr_def = final_entity.attrs.get(final_attr_name).ok_or_else(|| {
        let available: Vec<&String> = final_entity.attrs.keys().collect();
        let available_str = if available.is_empty() {
            "id".to_string()
        } else {
            let mut parts: Vec<&str> = available.iter().map(|s| s.as_str()).collect();
            parts.push("id");
            parts.join(", ")
        };
        QueryValidationError::new(
            format!(
                "Attribute '{}' does not exist on entity '{}' in dot notation path '{}'. \
                 Available attributes: {}",
                final_attr_name, current_entity_name, dot_path, available_str,
            ),
            Some(path),
        )
    })?;

    validate_where_clause_value(value, dot_path, attr_def, start_entity_name, path)
}

// ---------------------------------------------------------------------------
// WHERE clause validation
// ---------------------------------------------------------------------------

fn validate_where_clause(
    where_clause: &std::collections::BTreeMap<String, Value>,
    entity_name: &str,
    enriched: &EnrichedSchema,
    path: &str,
) -> Result<(), QueryValidationError> {
    for (key, value) in where_clause {
        // or / and
        if key == "or" || key == "and" {
            if let Some(arr) = value.as_array() {
                for clause in arr {
                    if let Some(clause_obj) = clause.as_object() {
                        let clause_path = format!("{}.{}[...]", path, key);
                        validate_where_clause(clause_obj, entity_name, enriched, &clause_path)?;
                    }
                }
            }
            continue;
        }

        // id field
        if key == "id" {
            let id_attr = AttrDef {
                value_type: "string".into(),
                unique: false,
                indexed: true,
                required: true,
            };
            let id_path = format!("{}.id", path);
            validate_where_clause_value(value, "id", &id_attr, entity_name, &id_path)?;
            continue;
        }

        // Dot notation
        if key.contains('.') {
            let dot_path = format!("{}.{}", path, key);
            validate_dot_notation_attribute(key, value, entity_name, enriched, &dot_path)?;
            continue;
        }

        // Regular attr or link
        let entity_def = match enriched.entities.get(entity_name) {
            Some(e) => e,
            None => continue,
        };

        let attr_def = entity_def.attrs.get(key.as_str());
        let link_def = entity_def.links.get(key.as_str());

        if attr_def.is_none() && link_def.is_none() {
            let available_attrs: Vec<&String> = entity_def.attrs.keys().collect();
            let available_links: Vec<&String> = entity_def.links.keys().collect();
            let attrs_str = if available_attrs.is_empty() {
                "none".to_string()
            } else {
                available_attrs
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let links_str = if available_links.is_empty() {
                "none".to_string()
            } else {
                available_links
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            return Err(QueryValidationError::new(
                format!(
                    "Attribute or link '{}' does not exist on entity '{}'. \
                     Available attributes: {}. Available links: {}",
                    key, entity_name, attrs_str, links_str,
                ),
                Some(&format!("{}.{}", path, key)),
            ));
        }

        let key_path = format!("{}.{}", path, key);

        if let Some(ad) = attr_def {
            validate_where_clause_value(value, key, ad, entity_name, &key_path)?;
        } else if link_def.is_some() {
            // For links, validate as string (UUID)
            if let Some(s) = value.as_str() {
                if !is_valid_uuid(s) {
                    return Err(QueryValidationError::new(
                        format!(
                            "Invalid value for link '{}' in entity '{}'. \
                             Expected a UUID, but received: {}",
                            key, entity_name, s,
                        ),
                        Some(&key_path),
                    ));
                }
            }
            let link_attr = AttrDef {
                value_type: "string".into(),
                unique: false,
                indexed: true,
                required: true,
            };
            validate_where_clause_value(value, key, &link_attr, entity_name, &key_path)?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// $ object validation
// ---------------------------------------------------------------------------

fn validate_dollar_object(
    dollar_obj: &std::collections::BTreeMap<String, Value>,
    entity_name: &str,
    enriched: Option<&EnrichedSchema>,
    path: &str,
    depth: usize,
) -> Result<(), QueryValidationError> {
    // Check that all keys are in the allowed set
    for key in dollar_obj.keys() {
        if !DOLLAR_SIGN_KEYS.contains(&key.as_str()) {
            return Err(QueryValidationError::new(
                format!(
                    "Invalid query parameter '{}' in $ object. Valid parameters are: {}. Found: {}",
                    key,
                    DOLLAR_SIGN_KEYS.join(", "),
                    key,
                ),
                Some(path),
            ));
        }
    }

    // Pagination params only at depth 0
    for param in PAGINATION_PARAMS {
        if dollar_obj.contains_key(*param) && depth > 0 {
            return Err(QueryValidationError::new(
                format!(
                    "'{}' can only be used on top-level namespaces. \
                     It cannot be used in nested queries.",
                    param,
                ),
                Some(path),
            ));
        }
    }

    // Validate where clause
    if let Some(where_val) = dollar_obj.get("where") {
        if let Some(enriched_schema) = enriched {
            if let Some(where_obj) = where_val.as_object() {
                let where_path = format!("{}.where", path);
                validate_where_clause(where_obj, entity_name, enriched_schema, &where_path)?;
            } else {
                return Err(QueryValidationError::new(
                    format!(
                        "'where' clause must be an object in entity '{}', but received: {}",
                        entity_name,
                        value_type_name(where_val),
                    ),
                    Some(&format!("{}.where", path)),
                ));
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Entity-level query validation
// ---------------------------------------------------------------------------

fn validate_entity_in_query(
    query_part: &Value,
    entity_name: &str,
    enriched: Option<&EnrichedSchema>,
    path: &str,
    depth: usize,
) -> Result<(), QueryValidationError> {
    let obj = match query_part.as_object() {
        Some(o) => o,
        None => {
            return Err(QueryValidationError::new(
                format!(
                    "Query part for entity '{}' must be an object, but received: {}",
                    entity_name,
                    value_type_name(query_part),
                ),
                Some(path),
            ));
        }
    };

    for (key, value) in obj {
        if key == "$" {
            // Validate $ object
            if let Some(dollar_obj) = value.as_object() {
                let dollar_path = format!("{}.$", path);
                validate_dollar_object(dollar_obj, entity_name, enriched, &dollar_path, depth)?;
            } else {
                return Err(QueryValidationError::new(
                    format!(
                        "Query parameter '$' must be an object in entity '{}', but received: {}",
                        entity_name,
                        value_type_name(value),
                    ),
                    Some(&format!("{}.$", path)),
                ));
            }
        } else {
            // This key should be a link name
            if let Some(enriched_schema) = enriched {
                if let Some(entity_def) = enriched_schema.entities.get(entity_name) {
                    if !entity_def.links.contains_key(key.as_str()) {
                        let available: Vec<&String> = entity_def.links.keys().collect();
                        let available_str = if available.is_empty() {
                            "none".to_string()
                        } else {
                            available
                                .iter()
                                .map(|s| s.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        };
                        return Err(QueryValidationError::new(
                            format!(
                                "Link '{}' does not exist on entity '{}'. Available links: {}",
                                key, entity_name, available_str,
                            ),
                            Some(&format!("{}.{}", path, key)),
                        ));
                    }
                }
            }

            // Recursively validate nested query
            if value.is_object() {
                let linked_entity_name = enriched.and_then(|es| {
                    es.entities
                        .get(entity_name)
                        .and_then(|e| e.links.get(key.as_str()))
                        .map(|l| l.entity_name.as_str())
                });
                if let Some(linked) = linked_entity_name {
                    let nested_path = format!("{}.{}", path, key);
                    validate_entity_in_query(
                        value,
                        linked,
                        enriched,
                        &nested_path,
                        depth + 1,
                    )?;
                }
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Validate an InstaQL query.
///
/// The query must be an object (not array, string, number, null).
/// Each top-level key must be an entity name that exists in the schema (if provided).
/// The value for each entity must be an object describing subqueries and options.
///
/// Without a schema, only structural validation is performed (no type checking).
pub fn validate_query(
    q: &Value,
    schema: Option<&InstantSchemaDef>,
) -> Result<(), QueryValidationError> {
    // Must be an object
    match q {
        Value::Array(_) => {
            return Err(QueryValidationError::new(
                format!("Query must be an object, but received: array"),
                None,
            ));
        }
        Value::Object(_) => {}
        _ => {
            let type_desc = if q.is_null() {
                format!("{} (null)", value_type_name(q))
            } else {
                value_type_name(q).to_string()
            };
            return Err(QueryValidationError::new(
                format!("Query must be an object, but received: {}", type_desc),
                None,
            ));
        }
    }

    let query_obj = q.as_object().unwrap();
    let enriched = schema.map(|s| enrich_schema(s));

    for (top_level_key, top_level_value) in query_obj {
        // Array values at top level are invalid
        if top_level_value.is_array() {
            return Err(QueryValidationError::new(
                format!(
                    "Query keys must be strings, but found key of type: string",
                ),
                Some(top_level_key),
            ));
        }

        // Skip $$ruleParams
        if top_level_key == "$$ruleParams" {
            continue;
        }

        // Validate entity exists in schema
        if let Some(ref enriched_schema) = enriched {
            if !enriched_schema.entities.contains_key(top_level_key.as_str()) {
                let available: Vec<&String> = enriched_schema.entities.keys().collect();
                let available_str = if available.is_empty() {
                    "none".to_string()
                } else {
                    available
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                return Err(QueryValidationError::new(
                    format!(
                        "Entity '{}' does not exist in schema. Available entities: {}",
                        top_level_key, available_str,
                    ),
                    Some(top_level_key),
                ));
            }
        }

        validate_entity_in_query(
            top_level_value,
            top_level_key,
            enriched.as_ref(),
            top_level_key,
            0,
        )?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::*;
    use crate::val;
    use std::collections::HashMap;

    /// Build a small test schema with authors and posts.
    fn test_schema() -> InstantSchemaDef {
        let mut authors_attrs = HashMap::new();
        authors_attrs.insert("name".into(), attr_string());
        authors_attrs.insert("email".into(), attr_string().indexed());

        let mut posts_attrs = HashMap::new();
        posts_attrs.insert("title".into(), attr_string());
        posts_attrs.insert("body".into(), attr_string());
        posts_attrs.insert("score".into(), attr_number());
        posts_attrs.insert("published".into(), attr_boolean());
        posts_attrs.insert("metadata".into(), attr_json());

        let mut tags_attrs = HashMap::new();
        tags_attrs.insert("label".into(), attr_string().indexed());

        let mut entities = HashMap::new();
        entities.insert(
            "authors".into(),
            EntityDef {
                attrs: authors_attrs,
            },
        );
        entities.insert(
            "posts".into(),
            EntityDef {
                attrs: posts_attrs,
            },
        );
        entities.insert(
            "tags".into(),
            EntityDef {
                attrs: tags_attrs,
            },
        );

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
        links.insert(
            "postTags".into(),
            LinkDef {
                forward: LinkSide {
                    on: "posts".into(),
                    has: "many".into(),
                    label: "tags".into(),
                    on_delete: None,
                },
                reverse: LinkSide {
                    on: "tags".into(),
                    has: "many".into(),
                    label: "posts".into(),
                    on_delete: None,
                },
            },
        );

        schema(entities, links)
    }

    // -----------------------------------------------------------------------
    // Top-level structural validation
    // -----------------------------------------------------------------------

    #[test]
    fn rejects_null() {
        let r = validate_query(&Value::Null, None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("object"));
    }

    #[test]
    fn rejects_string() {
        let r = validate_query(&Value::from("hello"), None);
        assert!(r.is_err());
    }

    #[test]
    fn rejects_number() {
        let r = validate_query(&Value::from(42_i64), None);
        assert!(r.is_err());
    }

    #[test]
    fn rejects_array() {
        let r = validate_query(&val!([1_i64, 2_i64]), None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("array"));
    }

    #[test]
    fn accepts_empty_object_no_schema() {
        let r = validate_query(&val!({}), None);
        assert!(r.is_ok());
    }

    #[test]
    fn accepts_basic_query_no_schema() {
        let q = val!({
            "users": {}
        });
        assert!(validate_query(&q, None).is_ok());
    }

    // -----------------------------------------------------------------------
    // Entity existence
    // -----------------------------------------------------------------------

    #[test]
    fn rejects_unknown_entity() {
        let s = test_schema();
        let q = val!({ "nonexistent": {} });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        let err = r.unwrap_err();
        assert!(err.message.contains("nonexistent"));
        assert!(err.message.contains("does not exist"));
    }

    #[test]
    fn accepts_known_entity() {
        let s = test_schema();
        let q = val!({ "authors": {} });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // $ object validation
    // -----------------------------------------------------------------------

    #[test]
    fn rejects_invalid_dollar_key() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "bogus": true
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("bogus"));
    }

    #[test]
    fn accepts_valid_dollar_keys() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "limit": 10_i64,
                    "offset": 0_i64
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_pagination_in_nested_query() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "posts": {
                    "$": {
                        "offset": 5_i64
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("offset"));
    }

    // -----------------------------------------------------------------------
    // Link validation
    // -----------------------------------------------------------------------

    #[test]
    fn rejects_unknown_link() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "nonexistent_link": {}
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("nonexistent_link"));
    }

    #[test]
    fn accepts_valid_link() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "posts": {}
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_nested_link_chain() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "posts": {
                    "tags": {}
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // WHERE clause: basic attr validation
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_valid_where_string() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": "Alice"
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_wrong_type_in_where() {
        let s = test_schema();
        let q = val!({
            "posts": {
                "$": {
                    "where": {
                        "score": "not a number"
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("score"));
    }

    #[test]
    fn rejects_unknown_attr_in_where() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "nonexistent": "value"
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("nonexistent"));
    }

    // -----------------------------------------------------------------------
    // WHERE clause: operators
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_in_operator() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$in": ["Alice", "Bob"]
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_in_operator_non_array() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$in": "not an array"
                        }
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("$in"));
    }

    #[test]
    fn accepts_comparison_operators() {
        let s = test_schema();
        let q = val!({
            "posts": {
                "$": {
                    "where": {
                        "score": {
                            "$gt": 5_i64
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_unknown_operator() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$bogus": "value"
                        }
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("$bogus"));
    }

    #[test]
    fn accepts_like_operator() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$like": "%Alice%"
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_ilike_on_non_indexed() {
        let s = test_schema();
        // "name" is not indexed in our test schema
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$ilike": "%alice%"
                        }
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("indexed"));
    }

    #[test]
    fn accepts_ilike_on_indexed() {
        let s = test_schema();
        // "email" is indexed in our test schema
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "email": {
                            "$ilike": "%alice%"
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_is_null_operator() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "name": {
                            "$isNull": true
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // WHERE clause: or / and
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_or_clause() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "or": [
                            { "name": "Alice" },
                            { "name": "Bob" }
                        ]
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_and_clause() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "and": [
                            { "name": "Alice" },
                            { "email": "alice@example.com" }
                        ]
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // WHERE clause: dot notation
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_dot_notation() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "posts.title": "Hello"
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_dot_notation_bad_link() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "boguslink.title": "Hello"
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("boguslink"));
    }

    #[test]
    fn rejects_dot_notation_bad_attr() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "posts.nonexistent": "Hello"
                    }
                }
            }
        });
        let r = validate_query(&q, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("nonexistent"));
    }

    #[test]
    fn accepts_deep_dot_notation() {
        let s = test_schema();
        // authors -> posts -> tags -> label
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "posts.tags.label": "rust"
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // WHERE clause: json / any type accepts everything
    // -----------------------------------------------------------------------

    #[test]
    fn json_type_accepts_any_value() {
        let s = test_schema();
        let q = val!({
            "posts": {
                "$": {
                    "where": {
                        "metadata": {
                            "nested": "object"
                        }
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // WHERE clause: id field
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_valid_id_in_where() {
        let s = test_schema();
        let q = val!({
            "authors": {
                "$": {
                    "where": {
                        "id": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // Enrich schema
    // -----------------------------------------------------------------------

    #[test]
    fn enrich_schema_builds_links() {
        let s = test_schema();
        let enriched = enrich_schema(&s);

        // authors should have link "posts" -> entity "posts"
        let author_ent = enriched.entities.get("authors").unwrap();
        assert!(author_ent.links.contains_key("posts"));
        assert_eq!(author_ent.links.get("posts").unwrap().entity_name, "posts");

        // posts should have link "author" -> entity "authors"
        let post_ent = enriched.entities.get("posts").unwrap();
        assert!(post_ent.links.contains_key("author"));
        assert_eq!(
            post_ent.links.get("author").unwrap().entity_name,
            "authors"
        );

        // posts should also have link "tags" -> entity "tags"
        assert!(post_ent.links.contains_key("tags"));
    }

    // -----------------------------------------------------------------------
    // $$ruleParams is skipped
    // -----------------------------------------------------------------------

    #[test]
    fn skips_rule_params() {
        let s = test_schema();
        let q = val!({
            "authors": {},
            "$$ruleParams": {
                "someParam": "value"
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // No schema means structural validation only
    // -----------------------------------------------------------------------

    #[test]
    fn no_schema_accepts_any_entity_name() {
        let q = val!({
            "anything": {
                "$": {
                    "where": {
                        "foo": "bar"
                    }
                }
            }
        });
        assert!(validate_query(&q, None).is_ok());
    }

    // -----------------------------------------------------------------------
    // UUID validation helper
    // -----------------------------------------------------------------------

    #[test]
    fn uuid_validation() {
        assert!(is_valid_uuid("550e8400-e29b-41d4-a716-446655440000"));
        assert!(is_valid_uuid("00000000-0000-0000-0000-000000000000"));
        assert!(!is_valid_uuid("not-a-uuid"));
        assert!(!is_valid_uuid("550e8400-e29b-41d4-a716"));
        assert!(!is_valid_uuid(""));
        assert!(!is_valid_uuid("550e8400-e29b-41d4-a716-44665544000g")); // 'g' not hex
    }

    // -----------------------------------------------------------------------
    // WHERE clause: link value in where
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_link_value_in_where() {
        let s = test_schema();
        let q = val!({
            "posts": {
                "$": {
                    "where": {
                        "author": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }
            }
        });
        assert!(validate_query(&q, Some(&s)).is_ok());
    }
}
