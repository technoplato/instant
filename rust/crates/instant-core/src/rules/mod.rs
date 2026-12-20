//! ┌─────────────────────────────────────────────────┐
//! │  RULES                                           │
//! │  Permission rules engine for InstantDB apps      │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   InstantRules                                   │
//! │   ├── "products" ─► EntityRule                    │
//! │   │    ├── allow                                 │
//! │   │    │   ├── view:   "true"                    │
//! │   │    │   ├── create: "auth.id != null"         │
//! │   │    │   ├── update: "isOwner"                 │
//! │   │    │   └── delete: "false"                   │
//! │   │    └── bind                                  │
//! │   │        └── isOwner: "auth.id == data.uid"    │
//! │   └── "users" ─► EntityRule { ... }              │
//! │                                                  │
//! │   check_permission(rules, entity, op, auth, data)│
//! │          │                                       │
//! │          ▼                                       │
//! │   eval::evaluate(expr, auth, data, binds)        │
//! │          │                                       │
//! │          ▼                                       │
//! │   Allowed | Denied(reason)                       │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: InstantDB apps define per-entity CRUD      │
//! │  permissions as CEL-like expression strings.     │
//! │  This module owns the rule types, builder API,   │
//! │  and the check_permission entry point, while     │
//! │  delegating expression evaluation to eval.rs.    │
//! │                                                  │
//! │  ALTERNATIVES: Generic RBAC library — rejected   │
//! │  because InstantDB's rule format is bespoke and  │
//! │  tightly coupled to auth/data/bind semantics.    │
//! │                                                  │
//! │  TESTED BY: inline #[cfg(test)] mod tests below  │
//! │  EDGE CASES: missing entity, missing operation,  │
//! │  no auth context, bind variable resolution,      │
//! │  owner-check with mismatched user IDs            │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --          │
//! │    crates/instant-core/src/rules/mod.rs          │
//! └─────────────────────────────────────────────────┘
//!
//! Permission rules engine for InstantDB apps.
//!
//! Mirrors the `rules` / `perms` system from the JS SDK where each entity
//! type can have `allow` expressions for view/create/update/delete, plus
//! `bind` variable definitions. Expressions are evaluated by the CEL-like
//! evaluator in [`eval`].
//!
//! Key types: [`InstantRules`], [`EntityRule`], [`check_permission`].

use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Permission rule types
// ---------------------------------------------------------------------------

/// Top-level rules definition for an InstantDB app.
///
/// Maps entity names to their permission rules.
#[derive(Debug, Clone, Default)]
pub struct InstantRules {
    pub entities: HashMap<String, EntityRule>,
}

/// Permission rules for a single entity type.
///
/// Each field is an optional rule expression string.
/// When `None`, the operation uses the default (typically "false" / denied).
#[derive(Debug, Clone, Default)]
pub struct EntityRule {
    pub allow: AllowBlock,
    pub bind: Vec<RuleBind>,
}

/// The allow/deny block for an entity's operations.
#[derive(Debug, Clone, Default)]
pub struct AllowBlock {
    pub view: Option<String>,
    pub create: Option<String>,
    pub update: Option<String>,
    pub delete: Option<String>,
}

/// A variable binding for rule evaluation.
///
/// Binds a named variable to a CEL-like expression that can reference
/// `auth`, `data`, or other bound variables.
#[derive(Debug, Clone)]
pub struct RuleBind {
    pub name: String,
    pub expr: String,
}

// ---------------------------------------------------------------------------
// Rule builder API
// ---------------------------------------------------------------------------

impl InstantRules {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add rules for an entity type.
    pub fn entity(mut self, name: &str, rule: EntityRule) -> Self {
        self.entities.insert(name.to_string(), rule);
        self
    }

    /// Convert to the JSON format expected by InstantDB's schema push.
    pub fn to_value(&self) -> serde_json::Value {
        let mut entities = serde_json::Map::new();
        for (name, rule) in &self.entities {
            let mut entity_obj = serde_json::Map::new();

            let mut allow = serde_json::Map::new();
            if let Some(ref v) = rule.allow.view {
                allow.insert("view".into(), serde_json::Value::String(v.clone()));
            }
            if let Some(ref v) = rule.allow.create {
                allow.insert("create".into(), serde_json::Value::String(v.clone()));
            }
            if let Some(ref v) = rule.allow.update {
                allow.insert("update".into(), serde_json::Value::String(v.clone()));
            }
            if let Some(ref v) = rule.allow.delete {
                allow.insert("delete".into(), serde_json::Value::String(v.clone()));
            }
            entity_obj.insert("allow".into(), serde_json::Value::Object(allow));

            if !rule.bind.is_empty() {
                let mut bind = serde_json::Map::new();
                for b in &rule.bind {
                    bind.insert(b.name.clone(), serde_json::Value::String(b.expr.clone()));
                }
                entity_obj.insert("bind".into(), serde_json::Value::Object(bind));
            }

            entities.insert(name.clone(), serde_json::Value::Object(entity_obj));
        }
        serde_json::Value::Object(entities)
    }
}

impl EntityRule {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn view(mut self, expr: &str) -> Self {
        self.allow.view = Some(expr.to_string());
        self
    }

    pub fn create(mut self, expr: &str) -> Self {
        self.allow.create = Some(expr.to_string());
        self
    }

    pub fn update(mut self, expr: &str) -> Self {
        self.allow.update = Some(expr.to_string());
        self
    }

    pub fn delete(mut self, expr: &str) -> Self {
        self.allow.delete = Some(expr.to_string());
        self
    }

    pub fn bind(mut self, name: &str, expr: &str) -> Self {
        self.bind.push(RuleBind {
            name: name.to_string(),
            expr: expr.to_string(),
        });
        self
    }
}

pub mod eval;

// ---------------------------------------------------------------------------
// Permission check
// ---------------------------------------------------------------------------

/// Result of a permission check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionResult {
    Allowed,
    Denied(String),
}

/// Check whether an operation is permitted.
///
/// Evaluates the rule expression for the given entity and operation
/// against the provided auth and data contexts.
///
/// If no rule is defined for the operation, it defaults to denied.
/// The special expression `"true"` always allows.
pub fn check_permission(
    rules: &InstantRules,
    entity: &str,
    operation: &str,
    auth: Option<&serde_json::Value>,
    data: Option<&serde_json::Value>,
) -> PermissionResult {
    let entity_rule = match rules.entities.get(entity) {
        Some(r) => r,
        None => return PermissionResult::Denied(format!("no rules for entity '{}'", entity)),
    };

    let expr = match operation {
        "view" => &entity_rule.allow.view,
        "create" => &entity_rule.allow.create,
        "update" => &entity_rule.allow.update,
        "delete" => &entity_rule.allow.delete,
        _ => return PermissionResult::Denied(format!("unknown operation '{}'", operation)),
    };

    let expr = match expr {
        Some(e) => e,
        None => return PermissionResult::Denied(format!("no '{}' rule for '{}'", operation, entity)),
    };

    // Build binds map
    let binds: std::collections::HashMap<String, String> = entity_rule
        .bind
        .iter()
        .map(|b| (b.name.clone(), b.expr.clone()))
        .collect();

    let binds_ref = if binds.is_empty() { None } else { Some(&binds) };

    match eval::evaluate(expr, auth, data, None, binds_ref) {
        Ok(true) => PermissionResult::Allowed,
        Ok(false) => PermissionResult::Denied(format!(
            "'{}' denied for '{}': expression evaluated to false",
            operation, entity
        )),
        Err(e) => PermissionResult::Denied(format!("rule evaluation error: {}", e)),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_rules() {
        let rules = InstantRules::new();
        assert!(rules.entities.is_empty());
    }

    #[test]
    fn entity_rule_builder() {
        let rule = EntityRule::new()
            .view("true")
            .create("auth.id != null")
            .update("auth.id == data.creatorId")
            .delete("false");

        assert_eq!(rule.allow.view.as_deref(), Some("true"));
        assert_eq!(rule.allow.create.as_deref(), Some("auth.id != null"));
        assert_eq!(rule.allow.update.as_deref(), Some("auth.id == data.creatorId"));
        assert_eq!(rule.allow.delete.as_deref(), Some("false"));
    }

    #[test]
    fn entity_rule_with_bind() {
        let rule = EntityRule::new()
            .bind("isOwner", "auth.id == data.creatorId")
            .view("isOwner")
            .update("isOwner");

        assert_eq!(rule.bind.len(), 1);
        assert_eq!(rule.bind[0].name, "isOwner");
        assert_eq!(rule.bind[0].expr, "auth.id == data.creatorId");
    }

    #[test]
    fn rules_builder() {
        let rules = InstantRules::new()
            .entity("products", EntityRule::new().view("true").create("auth.id != null"))
            .entity("users", EntityRule::new().view("true"));

        assert_eq!(rules.entities.len(), 2);
        assert!(rules.entities.contains_key("products"));
        assert!(rules.entities.contains_key("users"));
    }

    #[test]
    fn rules_to_value() {
        let rules = InstantRules::new()
            .entity(
                "products",
                EntityRule::new()
                    .view("true")
                    .create("auth.id != null")
                    .bind("isOwner", "auth.id == data.creatorId"),
            );

        let v = rules.to_value();
        let products = v.get("products").unwrap();
        let allow = products.get("allow").unwrap();
        assert_eq!(allow.get("view").unwrap().as_str(), Some("true"));
        assert_eq!(allow.get("create").unwrap().as_str(), Some("auth.id != null"));

        let bind = products.get("bind").unwrap();
        assert_eq!(bind.get("isOwner").unwrap().as_str(), Some("auth.id == data.creatorId"));
    }

    #[test]
    fn check_permission_true_allows() {
        let rules = InstantRules::new()
            .entity("products", EntityRule::new().view("true"));

        let result = check_permission(&rules, "products", "view", None, None);
        assert_eq!(result, PermissionResult::Allowed);
    }

    #[test]
    fn check_permission_false_denies() {
        let rules = InstantRules::new()
            .entity("products", EntityRule::new().view("false"));

        let result = check_permission(&rules, "products", "view", None, None);
        assert!(matches!(result, PermissionResult::Denied(_)));
    }

    #[test]
    fn check_permission_auth_required() {
        let rules = InstantRules::new()
            .entity("products", EntityRule::new().create("auth.id != null"));

        // No auth → denied
        let result = check_permission(&rules, "products", "create", None, None);
        assert!(matches!(result, PermissionResult::Denied(_)));

        // With auth → allowed
        let auth = serde_json::json!({"id": "user-1"});
        let result = check_permission(&rules, "products", "create", Some(&auth), None);
        assert_eq!(result, PermissionResult::Allowed);
    }

    #[test]
    fn check_permission_owner_rule() {
        let rules = InstantRules::new()
            .entity(
                "products",
                EntityRule::new()
                    .bind("isOwner", "auth.id == data.creatorId")
                    .update("isOwner"),
            );

        let auth = serde_json::json!({"id": "user-1"});
        let data = serde_json::json!({"creatorId": "user-1"});
        let result = check_permission(&rules, "products", "update", Some(&auth), Some(&data));
        assert_eq!(result, PermissionResult::Allowed);

        let auth2 = serde_json::json!({"id": "user-2"});
        let result = check_permission(&rules, "products", "update", Some(&auth2), Some(&data));
        assert!(matches!(result, PermissionResult::Denied(_)));
    }

    #[test]
    fn check_permission_missing_entity() {
        let rules = InstantRules::new();
        let result = check_permission(&rules, "products", "view", None, None);
        assert!(matches!(result, PermissionResult::Denied(_)));
    }

    #[test]
    fn check_permission_missing_operation() {
        let rules = InstantRules::new()
            .entity("products", EntityRule::new().view("true"));

        // create rule not defined
        let result = check_permission(&rules, "products", "create", None, None);
        assert!(matches!(result, PermissionResult::Denied(_)));
    }
}
