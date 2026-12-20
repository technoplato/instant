//! ┌─────────────────────────────────────────────────────┐
//! │  TX_VALIDATION                                      │
//! │  Validates transactions against the app schema      │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  validate_transactions(input, schema?)               │
//! │    │                                                │
//! │    ├─ structural checks (no schema needed):         │
//! │    │   chunk is object? __ops is array?             │
//! │    │   each op is array?                            │
//! │    │                                                │
//! │    └─ schema checks (when schema provided):         │
//! │        ├─ entity name exists?                       │
//! │        ├─ id is valid UUID or lookup?               │
//! │        ├─ create/update/merge:                      │
//! │        │    attr value types match schema defs      │
//! │        └─ link/unlink:                              │
//! │             link label exists? target id valid?     │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Catches schema violations client-side before  │
//! │  mutations hit the wire. Separate from              │
//! │  query_validation because tx ops have different     │
//! │  structure (action arrays vs nested JSON queries).  │
//! │                                                     │
//! │  ALTERNATIVES: Server-only validation (rejected:    │
//! │  wastes a round-trip for obvious errors);           │
//! │  combining with query_validation (different shapes).│
//! │                                                     │
//! │  TESTED BY: tx_validation::tests (inline)           │
//! │  EDGE CASES: unknown attrs silently allowed (JS     │
//! │  compat), lookup refs as entity ids, null values    │
//! │  for any attr type, multiple chunks with one bad    │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/tx_validation.rs                      │
//! └─────────────────────────────────────────────────────┘
//!
//! Transaction validation against a schema.
//!
//! Validates that transaction operations (create, update, link, delete, etc.)
//! reference valid entity types, attributes, and link labels, and that entity
//! ids are well-formed UUIDs or lookup refs. Runs before mutations reach the
//! store or the server.
//!
//! Key function: [`validate_tx_steps`].

use std::fmt;

use crate::instatx::is_lookup;
use crate::query_validation::{enrich_schema, EnrichedSchema};
use crate::schema::{AttrDef, InstantSchemaDef};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TransactionValidationError {
    pub message: String,
}

impl fmt::Display for TransactionValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for TransactionValidationError {}

impl TransactionValidationError {
    fn new(message: impl Into<String>) -> Self {
        TransactionValidationError {
            message: message.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// UUID validation
// ---------------------------------------------------------------------------

/// Validates whether a string matches the UUID v4 format: 8-4-4-4-12 hex chars.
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

/// Check if a Value is a valid entity ID.
///
/// Valid entity IDs are:
/// - Strings that are lookup refs (start with "lookup__")
/// - Strings that match UUID format (8-4-4-4-12 hex)
pub fn is_valid_entity_id(value: &Value) -> bool {
    match value.as_str() {
        Some(s) => {
            if is_lookup(&Value::from(s)) {
                return true;
            }
            is_valid_uuid(s)
        }
        None => false,
    }
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

fn format_available_strings(items: &[&String]) -> String {
    if items.is_empty() {
        "none".to_string()
    } else {
        items
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

// ---------------------------------------------------------------------------
// Type validation for attribute values
// ---------------------------------------------------------------------------

fn is_valid_value_for_attr(value: &Value, attr_def: &AttrDef) -> bool {
    if value.is_null() {
        return true;
    }
    match attr_def.value_type.as_str() {
        "string" => value.is_string(),
        "number" => value.is_number(),
        "boolean" => value.is_bool(),
        "date" => value.is_string() || value.is_number(),
        "json" => true,
        "any" => true,
        _ => false,
    }
}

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

// ---------------------------------------------------------------------------
// Data operation validation (create, update, merge)
// ---------------------------------------------------------------------------

fn validate_data_operation(
    entity_name: &str,
    data: &Value,
    enriched: &EnrichedSchema,
) -> Result<(), TransactionValidationError> {
    let entity_def = enriched.entities.get(entity_name).ok_or_else(|| {
        let available: Vec<&String> = enriched.entities.keys().collect();
        TransactionValidationError::new(format!(
            "Entity '{}' does not exist in schema. Available entities: {}",
            entity_name,
            format_available_strings(&available),
        ))
    })?;

    let obj = match data.as_object() {
        Some(o) => o,
        None => {
            return Err(TransactionValidationError::new(format!(
                "Arguments for data operation on entity '{}' must be an object, but received: {}",
                entity_name,
                value_type_name(data),
            )));
        }
    };

    for (attr_name, value) in obj {
        // "id" is handled specially
        if attr_name == "id" {
            continue;
        }

        if let Some(attr_def) = entity_def.attrs.get(attr_name.as_str()) {
            if !is_valid_value_for_attr(value, attr_def) {
                return Err(TransactionValidationError::new(format!(
                    "Invalid value for attribute '{}' in entity '{}'. \
                     Expected {}, but received: {}",
                    attr_name,
                    entity_name,
                    attr_def.value_type,
                    value_type_name(value),
                )));
            }
        }
        // If attr not in schema, silently allow (the JS does the same --
        // it only validates attrs that exist in the schema definition).
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Link operation validation (link, unlink)
// ---------------------------------------------------------------------------

fn validate_link_operation(
    entity_name: &str,
    links: &Value,
    enriched: &EnrichedSchema,
) -> Result<(), TransactionValidationError> {
    let entity_def = enriched.entities.get(entity_name).ok_or_else(|| {
        let available: Vec<&String> = enriched.entities.keys().collect();
        TransactionValidationError::new(format!(
            "Entity '{}' does not exist in schema. Available entities: {}",
            entity_name,
            format_available_strings(&available),
        ))
    })?;

    let obj = match links.as_object() {
        Some(o) => o,
        None => {
            return Err(TransactionValidationError::new(format!(
                "Arguments for link operation on entity '{}' must be an object, but received: {}",
                entity_name,
                value_type_name(links),
            )));
        }
    };

    for (link_name, link_value) in obj {
        if !entity_def.links.contains_key(link_name.as_str()) {
            let available: Vec<&String> = entity_def.links.keys().collect();
            return Err(TransactionValidationError::new(format!(
                "Link '{}' does not exist on entity '{}'. Available links: {}",
                link_name,
                entity_name,
                format_available_strings(&available),
            )));
        }

        // Validate UUID format for link values
        if link_value.is_null() {
            continue;
        }

        if let Some(arr) = link_value.as_array() {
            // Array of entity IDs
            for item in arr {
                if !is_valid_entity_id(item) {
                    return Err(TransactionValidationError::new(format!(
                        "Invalid entity ID in link '{}' for entity '{}'. \
                         Expected a UUID or a lookup, but received: {}",
                        link_name, entity_name, item,
                    )));
                }
            }
        } else {
            // Single entity ID
            if !is_valid_entity_id(link_value) {
                return Err(TransactionValidationError::new(format!(
                    "Invalid UUID in link '{}' for entity '{}'. \
                     Expected a UUID, but received: {}",
                    link_name, entity_name, link_value,
                )));
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Single op validation
// ---------------------------------------------------------------------------

fn validate_op(
    op: &Value,
    enriched: Option<&EnrichedSchema>,
) -> Result<(), TransactionValidationError> {
    let arr = match op.as_array() {
        Some(a) => a,
        None => {
            return Err(TransactionValidationError::new(format!(
                "Transaction operation must be an array, but received: {}",
                value_type_name(op),
            )));
        }
    };

    // Without schema, we only do structural validation (is array, has enough elements).
    let enriched = match enriched {
        Some(e) => e,
        None => return Ok(()),
    };

    // op format: [action, entityName, id, args] or [action, entityName, id, args, opts]
    if arr.len() < 3 {
        return Ok(());
    }

    let action = arr.get(0).and_then(|v| v.as_str()).unwrap_or("");
    let entity_name_val = arr.get(1);
    let id_val = arr.get(2);
    let args = arr.get(3);

    // Validate entity name is a string
    let entity_name = match entity_name_val.and_then(|v| v.as_str()) {
        Some(s) => s,
        None => {
            return Err(TransactionValidationError::new(format!(
                "Entity name must be a string, but received: {}",
                entity_name_val
                    .map(value_type_name)
                    .unwrap_or("undefined"),
            )));
        }
    };

    // Validate ID is a valid UUID (unless it is an array, i.e. a lookup)
    if let Some(id) = id_val {
        if !id.is_array() {
            if let Some(id_str) = id.as_str() {
                if !is_lookup(id) && !is_valid_uuid(id_str) {
                    return Err(TransactionValidationError::new(format!(
                        "Invalid id for entity '{}'. Expected a UUID, but received: {}",
                        entity_name, id_str,
                    )));
                }
            }
        }
    }

    // Validate based on action
    if let Some(args_val) = args {
        match action {
            "create" | "update" | "merge" => {
                validate_data_operation(entity_name, args_val, enriched)?;
            }
            "link" | "unlink" => {
                validate_link_operation(entity_name, args_val, enriched)?;
            }
            "delete" | "rule-params" => {
                // No additional validation needed
            }
            _ => {
                // Unknown action, allow it (JS also does not reject unknown actions)
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Validate transaction chunks.
///
/// Input can be:
/// - A single chunk (object with `__ops` and `__etype`)
/// - An array of chunks
///
/// Each chunk must have `__ops` (an array of operations) and `__etype` (string).
/// Each operation must be an array.
///
/// When a schema is provided, also validates:
/// - Entity names exist in the schema
/// - UUIDs are well-formed
/// - create/update/merge: attribute value types match schema
/// - link/unlink: link names exist, link values are valid UUIDs
///
/// Without a schema, only structural validation is performed.
pub fn validate_transactions(
    input: &Value,
    schema: Option<&InstantSchemaDef>,
) -> Result<(), TransactionValidationError> {
    let enriched = schema.map(|s| enrich_schema(s));

    // Normalize to array of chunks
    let chunks: Vec<&Value> = if let Some(arr) = input.as_array() {
        arr.iter().collect()
    } else {
        vec![input]
    };

    for chunk in chunks {
        // Each chunk must be an object
        let obj = match chunk.as_object() {
            Some(o) => o,
            None => {
                return Err(TransactionValidationError::new(format!(
                    "Transaction chunk must be an object, but received: {}",
                    value_type_name(chunk),
                )));
            }
        };

        // Must have __ops as an array
        let ops = match obj.get("__ops") {
            Some(ops_val) => match ops_val.as_array() {
                Some(arr) => arr,
                None => {
                    return Err(TransactionValidationError::new(format!(
                        "Transaction chunk must have __ops array, but received: {}",
                        value_type_name(ops_val),
                    )));
                }
            },
            None => {
                return Err(TransactionValidationError::new(
                    "Transaction chunk must have __ops array, but received: undefined",
                ));
            }
        };

        // Validate each op
        for op_val in ops {
            if !op_val.is_array() {
                return Err(TransactionValidationError::new(format!(
                    "Transaction operation must be an array, but received: {}",
                    value_type_name(op_val),
                )));
            }
            validate_op(op_val, enriched.as_ref())?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instatx::{lookup, tx};
    use crate::schema::*;
    use crate::val;
    use std::collections::HashMap;

    /// Build a test schema matching query_validation tests.
    fn test_schema() -> InstantSchemaDef {
        let mut authors_attrs = HashMap::new();
        authors_attrs.insert("name".into(), attr_string());
        authors_attrs.insert("email".into(), attr_string().indexed());

        let mut posts_attrs = HashMap::new();
        posts_attrs.insert("title".into(), attr_string());
        posts_attrs.insert("body".into(), attr_string());
        posts_attrs.insert("score".into(), attr_number());
        posts_attrs.insert("published".into(), attr_boolean());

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

        schema(entities, links)
    }

    fn valid_uuid() -> &'static str {
        "550e8400-e29b-41d4-a716-446655440000"
    }

    // -----------------------------------------------------------------------
    // is_valid_entity_id
    // -----------------------------------------------------------------------

    #[test]
    fn valid_uuid_accepted() {
        assert!(is_valid_entity_id(&Value::from(valid_uuid())));
    }

    #[test]
    fn lookup_accepted() {
        let lk = lookup("email", "test@test.com");
        assert!(is_valid_entity_id(&lk));
    }

    #[test]
    fn invalid_uuid_rejected() {
        assert!(!is_valid_entity_id(&Value::from("not-a-uuid")));
    }

    #[test]
    fn non_string_rejected() {
        assert!(!is_valid_entity_id(&Value::from(42_i64)));
        assert!(!is_valid_entity_id(&Value::Null));
        assert!(!is_valid_entity_id(&Value::from(true)));
    }

    // -----------------------------------------------------------------------
    // Structural validation (no schema)
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_valid_chunk_no_schema() {
        let chunk_val = tx("users", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        assert!(validate_transactions(&chunk_val, None).is_ok());
    }

    #[test]
    fn accepts_array_of_chunks_no_schema() {
        let c1 = tx("users", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        let c2 = tx("posts", valid_uuid())
            .create(val!({"title": "Hello"}))
            .to_value();
        let input = Value::Array(vec![c1, c2]);
        assert!(validate_transactions(&input, None).is_ok());
    }

    #[test]
    fn rejects_non_object_chunk() {
        let input = Value::from("not an object");
        let r = validate_transactions(&input, None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("object"));
    }

    #[test]
    fn rejects_chunk_without_ops() {
        let input = val!({ "__etype": "users" });
        let r = validate_transactions(&input, None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("__ops"));
    }

    #[test]
    fn rejects_ops_not_array() {
        let input = val!({
            "__etype": "users",
            "__ops": "not an array"
        });
        let r = validate_transactions(&input, None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("__ops"));
    }

    #[test]
    fn rejects_op_not_array() {
        let input = val!({
            "__etype": "users",
            "__ops": ["not an array op"]
        });
        let r = validate_transactions(&input, None);
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("operation"));
    }

    // -----------------------------------------------------------------------
    // Schema validation: entity existence
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_known_entity_with_schema() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_unknown_entity_with_schema() {
        let s = test_schema();
        let chunk = tx("nonexistent", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("nonexistent"));
    }

    // -----------------------------------------------------------------------
    // Schema validation: data operations
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_valid_create() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .create(val!({"name": "Alice", "email": "alice@example.com"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_wrong_type_in_create() {
        let s = test_schema();
        let chunk = tx("posts", valid_uuid())
            .create(val!({"score": "not a number"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("score"));
    }

    #[test]
    fn accepts_null_value_for_attr() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .create(val!({"name": null}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_valid_update() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .update(val!({"name": "Bob"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_valid_merge() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .merge(val!({"name": "Bob"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_wrong_type_in_update() {
        let s = test_schema();
        let chunk = tx("posts", valid_uuid())
            .update(val!({"published": "not a boolean"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("published"));
    }

    // -----------------------------------------------------------------------
    // Schema validation: link operations
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_valid_link() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .link(val!({"posts": "550e8400-e29b-41d4-a716-446655440001"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_unknown_link_name() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .link(val!({"nonexistent": "550e8400-e29b-41d4-a716-446655440001"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("nonexistent"));
    }

    #[test]
    fn rejects_invalid_uuid_in_link() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .link(val!({"posts": "not-a-uuid"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("UUID"));
    }

    #[test]
    fn accepts_lookup_in_link() {
        let s = test_schema();
        let lk = lookup("email", "test@test.com");
        let lk_str = lk.as_str().unwrap().to_string();
        let chunk = tx("authors", valid_uuid())
            .link(val!({"posts": (lk_str)}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    #[test]
    fn accepts_valid_unlink() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid())
            .unlink(val!({"posts": "550e8400-e29b-41d4-a716-446655440001"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // Schema validation: delete
    // -----------------------------------------------------------------------

    #[test]
    fn accepts_delete() {
        let s = test_schema();
        let chunk = tx("authors", valid_uuid()).delete().to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // ID validation
    // -----------------------------------------------------------------------

    #[test]
    fn rejects_invalid_entity_id() {
        let s = test_schema();
        let chunk = tx("authors", "bad-id")
            .create(val!({"name": "Alice"}))
            .to_value();
        let r = validate_transactions(&chunk, Some(&s));
        assert!(r.is_err());
        assert!(r.unwrap_err().message.contains("UUID"));
    }

    #[test]
    fn accepts_lookup_as_entity_id() {
        let s = test_schema();
        let chunk = tx("authors", lookup("email", "test@test.com"))
            .create(val!({"name": "Alice", "email": "test@test.com"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }

    // -----------------------------------------------------------------------
    // Multiple chunks
    // -----------------------------------------------------------------------

    #[test]
    fn validates_multiple_chunks() {
        let s = test_schema();
        let c1 = tx("authors", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        let c2 = tx("posts", valid_uuid())
            .create(val!({"title": "Hello"}))
            .to_value();
        let input = Value::Array(vec![c1, c2]);
        assert!(validate_transactions(&input, Some(&s)).is_ok());
    }

    #[test]
    fn rejects_if_any_chunk_invalid() {
        let s = test_schema();
        let c1 = tx("authors", valid_uuid())
            .create(val!({"name": "Alice"}))
            .to_value();
        let c2 = tx("nonexistent", valid_uuid())
            .create(val!({"name": "Bob"}))
            .to_value();
        let input = Value::Array(vec![c1, c2]);
        let r = validate_transactions(&input, Some(&s));
        assert!(r.is_err());
    }

    // -----------------------------------------------------------------------
    // Edge: unknown attrs silently allowed in data ops
    // -----------------------------------------------------------------------

    #[test]
    fn unknown_attr_silently_allowed() {
        let s = test_schema();
        // "unknown_field" is not in the schema, but we allow it
        let chunk = tx("authors", valid_uuid())
            .create(val!({"name": "Alice", "unknown_field": "value"}))
            .to_value();
        assert!(validate_transactions(&chunk, Some(&s)).is_ok());
    }
}
