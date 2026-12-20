//! ┌─────────────────────────────────────────────────────────┐
//! │  SCHEMA_DEPLOY                                          │
//! │  Schema migrations and permission rule management       │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │   pull_schema()          GET  /dash/apps/:id/schema/pull│
//! │   push_schema_plan()     POST /dash/apps/:id/.../plan   │
//! │   push_schema_apply()    POST /dash/apps/:id/.../apply  │
//! │   apply_schema_steps()   POST /dash/apps/:id/.../apply  │
//! │   pull_perms()           GET  /dash/apps/:id/perms/pull │
//! │   push_perms()           POST /dash/apps/:id/rules      │
//! │   deploy_schema()        = push_schema_apply()          │
//! │                                                         │
//! │   schema_def_to_push_value(InstantSchemaDef) → JSON     │
//! │     └──▶ converts instant-core types to push API format │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Schema-as-code needs a programmatic push path.    │
//! │  Equivalent to `npx instant-cli push-schema` but        │
//! │  callable from Rust without shelling out to Node.       │
//! │                                                         │
//! │  ALTERNATIVES: Could call the CLI via subprocess,       │
//! │  but native Rust is faster and more testable.           │
//! │                                                         │
//! │  TESTED BY: schema_def_to_push_value_basic unit test,   │
//! │             integration tests via ephemeral apps         │
//! │  EDGE CASES: Empty schemas, link cycles, attribute      │
//! │              type changes that require migration steps   │
//! │                                                         │
//! │  CHANGELOG:                                             │
//! │  • v0.1.0 — Initial port from @instantdb/admin JS SDK  │
//! │                                                         │
//! │  HISTORY: git log --oneline --follow --                 │
//! │           crates/instant-admin/src/schema_deploy.rs     │
//! └─────────────────────────────────────────────────────────┘

use crate::client::AdminClient;
use crate::error::Result;
use serde_json::{json, Value};

fn push_perms_path(app_id: &str) -> String {
    format!("/dash/apps/{app_id}/rules")
}

impl AdminClient {
    /// Pull the current schema from an InstantDB app.
    pub async fn pull_schema(&self) -> Result<Value> {
        self.get(&format!("/dash/apps/{}/schema/pull", self.app_id))
            .await
    }

    /// Plan schema changes: computes migration steps without applying them.
    ///
    /// Returns the planned steps and the new/current schemas.
    pub async fn push_schema_plan(&self, schema: &Value) -> Result<Value> {
        let body = json!({
            "schema": schema,
            "check_types": true,
            "supports_background_updates": true,
        });
        self.post(
            &format!("/dash/apps/{}/schema/push/plan", self.app_id),
            &body,
        )
        .await
    }

    /// Apply schema changes in one step (plan + apply).
    pub async fn push_schema_apply(&self, schema: &Value) -> Result<Value> {
        let body = json!({
            "schema": schema,
            "check_types": true,
            "supports_background_updates": true,
        });
        self.post(
            &format!("/dash/apps/{}/schema/push/apply", self.app_id),
            &body,
        )
        .await
    }

    /// Apply pre-planned schema steps.
    pub async fn apply_schema_steps(&self, steps: &Value) -> Result<Value> {
        let body = json!({ "steps": steps });
        self.post(
            &format!("/dash/apps/{}/schema/steps/apply", self.app_id),
            &body,
        )
        .await
    }

    /// Pull the current permission rules from an InstantDB app.
    pub async fn pull_perms(&self) -> Result<Value> {
        self.get(&format!("/dash/apps/{}/perms/pull", self.app_id))
            .await
    }

    /// Push permission rules to an InstantDB app.
    ///
    /// The `perms` value should be a JSON object mapping entity types to
    /// permission rules. Example:
    /// ```json
    /// {
    ///   "todos": {
    ///     "allow": { "view": "true", "create": "true" },
    ///     "bind": ["isOwner", "auth.id == data.ownerId"]
    ///   }
    /// }
    /// ```
    pub async fn push_perms(&self, perms: &Value) -> Result<Value> {
        let body = serde_json::json!({ "code": perms });
        self.post(&push_perms_path(&self.app_id), &body).await
    }

    /// High-level schema deployment: pull current → plan diff → apply steps.
    ///
    /// This is the equivalent of `npx instant-cli push-schema`.
    pub async fn deploy_schema(&self, schema: &Value) -> Result<Value> {
        self.push_schema_apply(schema).await
    }

    /// Convert an `InstantSchemaDef` from instant-core into the JSON format
    /// expected by the InstantDB schema push API.
    pub fn schema_def_to_push_value(
        schema: &instant_core::schema::InstantSchemaDef,
    ) -> Value {
        let mut entities = serde_json::Map::new();
        for (name, entity_def) in &schema.entities {
            let mut attrs = serde_json::Map::new();
            for (attr_name, attr_def) in &entity_def.attrs {
                let mut attr_obj = serde_json::Map::new();
                attr_obj
                    .insert("type".into(), Value::String(attr_def.value_type.clone()));
                if attr_def.unique {
                    attr_obj.insert("unique".into(), Value::Bool(true));
                }
                if attr_def.indexed {
                    attr_obj.insert("indexed".into(), Value::Bool(true));
                }
                if !attr_def.required {
                    attr_obj.insert("required".into(), Value::Bool(false));
                }
                attrs.insert(attr_name.clone(), Value::Object(attr_obj));
            }
            let mut entity_obj = serde_json::Map::new();
            entity_obj.insert("attrs".into(), Value::Object(attrs));
            entities.insert(name.clone(), Value::Object(entity_obj));
        }

        let mut links = serde_json::Map::new();
        for (name, link_def) in &schema.links {
            let mut link_obj = serde_json::Map::new();

            let mut fwd = serde_json::Map::new();
            fwd.insert("on".into(), Value::String(link_def.forward.on.clone()));
            fwd.insert("has".into(), Value::String(link_def.forward.has.clone()));
            fwd.insert("label".into(), Value::String(link_def.forward.label.clone()));
            if let Some(ref od) = link_def.forward.on_delete {
                fwd.insert("onDelete".into(), Value::String(od.clone()));
            }
            link_obj.insert("forward".into(), Value::Object(fwd));

            let mut rev = serde_json::Map::new();
            rev.insert("on".into(), Value::String(link_def.reverse.on.clone()));
            rev.insert("has".into(), Value::String(link_def.reverse.has.clone()));
            rev.insert("label".into(), Value::String(link_def.reverse.label.clone()));
            if let Some(ref od) = link_def.reverse.on_delete {
                rev.insert("onDelete".into(), Value::String(od.clone()));
            }
            link_obj.insert("reverse".into(), Value::Object(rev));

            links.insert(name.clone(), Value::Object(link_obj));
        }

        json!({
            "entities": entities,
            "links": links,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::schema::*;
    use std::collections::HashMap;

    #[test]
    fn schema_def_to_push_value_basic() {
        let mut attrs = HashMap::new();
        attrs.insert("title".into(), attr_string());
        attrs.insert("price".into(), attr_number().optional());
        attrs.insert("slug".into(), attr_string().unique().indexed());

        let mut entities = HashMap::new();
        entities.insert("products".into(), EntityDef { attrs });

        let mut links = HashMap::new();
        links.insert(
            "productReviews".into(),
            LinkDef {
                forward: LinkSide {
                    on: "products".into(),
                    has: "many".into(),
                    label: "reviews".into(),
                    on_delete: None,
                },
                reverse: LinkSide {
                    on: "reviews".into(),
                    has: "one".into(),
                    label: "product".into(),
                    on_delete: None,
                },
            },
        );

        let schema = InstantSchemaDef { entities, links };
        let v = AdminClient::schema_def_to_push_value(&schema);

        // Check entities
        let products = &v["entities"]["products"]["attrs"];
        assert_eq!(products["title"]["type"], "string");
        assert_eq!(products["slug"]["unique"], true);
        assert_eq!(products["slug"]["indexed"], true);
        assert_eq!(products["price"]["required"], false);

        // Check links
        let link = &v["links"]["productReviews"];
        assert_eq!(link["forward"]["on"], "products");
        assert_eq!(link["forward"]["has"], "many");
        assert_eq!(link["reverse"]["on"], "reviews");
        assert_eq!(link["reverse"]["has"], "one");
    }

    #[test]
    fn push_perms_uses_dash_rules_endpoint() {
        assert_eq!(
            push_perms_path("app-123"),
            "/dash/apps/app-123/rules"
        );
    }
}
