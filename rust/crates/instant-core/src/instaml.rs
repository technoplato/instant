//! ┌─────────────────────────────────────────────────────┐
//! │  INSTAML                                            │
//! │  Mutation transform: high-level ops → triple steps  │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  TransactionChunk (from instatx)                    │
//! │  ├── ["create", "users", id, {name:"Alice"}]        │
//! │  ├── ["link",   "users", id, {posts:"post-1"}]     │
//! │  └── ["delete", "users", id, {}]                    │
//! │       │                                             │
//! │       ▼  transform(ctx, chunks)                     │
//! │  Low-level tx steps:                                │
//! │  ├── ["add-triple",     eid, attr-id, value]        │
//! │  ├── ["retract-triple", eid, attr-id, value]        │
//! │  ├── ["add-attr",       attr-def]                   │
//! │  └── ["delete-entity",  eid]                        │
//! │                                                     │
//! │  Also handles:                                      │
//! │  • lookup ref resolution (lookup__ → eid)           │
//! │  • schema-aware attr creation (auto-add-attr)       │
//! │  • deep merge for "merge" action                    │
//! │  • link/unlink → ref triple add/retract             │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Separates the user-friendly tx builder API    │
//! │  (instatx) from the store-level operations. The     │
//! │  server and optimistic client updates both consume  │
//! │  the low-level steps this module produces.          │
//! │                                                     │
//! │  ALTERNATIVES: Applying high-level ops directly to  │
//! │  the store (rejected: server expects low-level      │
//! │  steps); combining with instatx (too large).        │
//! │                                                     │
//! │  TESTED BY: instaml::tests (inline),               │
//! │  tests/instaml_test.rs (integration)                │
//! │  EDGE CASES: lookup ref explosion, auto-attr        │
//! │  creation for unknown attrs, deep merge vs shallow  │
//! │  update, link to self, delete with cascade          │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/instaml.rs                            │
//! └─────────────────────────────────────────────────────┘
//!
//! Mutation transform: converts high-level transaction operations into
//! low-level transaction steps (add-triple, retract-triple, etc.).
//!
//! This is the Rust port of the JS `instaml.ts` module from the InstantDB
//! client SDK.
//!
//! The key function is [`transform`], which takes a context and a list of
//! [`TransactionChunk`]s and produces `Vec<Vec<Value>>` -- a flat list of
//! low-level tx steps ready to be applied to the store or sent to the server.

use std::collections::{BTreeMap, HashSet};

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::instatx::{get_ops, is_lookup, parse_lookup, Op, TransactionChunk};
use crate::schema::{InstantSchemaDef, LinkDef};
use crate::store::Store;
use crate::utils::id::uuid_v4;
use crate::value::Value;

// ---------------------------------------------------------------------------
// Context
// ---------------------------------------------------------------------------

/// Context passed through the transform pipeline.
pub struct TransformCtx<'a> {
    pub attrs_store: &'a AttrsStore,
    pub schema: Option<&'a InstantSchemaDef>,
    /// Optional stores for checking entity existence (used by convertOpts).
    pub stores: Option<&'a [Option<&'a Store>]>,
}

// ---------------------------------------------------------------------------
// Action sets (mirrors JS const sets)
// ---------------------------------------------------------------------------

fn is_obj_action(action: &str) -> bool {
    matches!(action, "create" | "update" | "merge" | "link" | "unlink")
}

fn is_ref_action(action: &str) -> bool {
    matches!(action, "link" | "unlink")
}

fn is_update_action(action: &str) -> bool {
    matches!(action, "create" | "update" | "merge")
}

fn supports_lookup(action: &str) -> bool {
    matches!(
        action,
        "link" | "unlink" | "create" | "update" | "merge" | "delete" | "ruleParams"
    )
}

// ---------------------------------------------------------------------------
// Lookup helpers
// ---------------------------------------------------------------------------

/// Explode a lookup ref. If `eid` is an array (already exploded), return as-is.
/// If it's an object `{ attr: value }`, extract the single entry.
fn explode_lookup_ref(eid: &Value) -> (String, Value) {
    if let Some(arr) = eid.as_array() {
        if arr.len() == 2 {
            let attr = arr[0].as_str().unwrap_or("").to_string();
            return (attr, arr[1].clone());
        }
    }
    if let Some(obj) = eid.as_object() {
        if obj.len() == 1 {
            let (k, v) = obj.iter().next().unwrap();
            return (k.clone(), v.clone());
        }
        panic!("lookup must be an object with a single unique attr and value.");
    }
    panic!("invalid lookup ref: {}", eid);
}

/// Check if an ident name is a ref lookup (contains '.' and no attr with
/// that exact name exists as a forward ident).
fn is_ref_lookup_ident(attrs: &AttrsStore, etype: &str, ident_name: &str) -> bool {
    ident_name.contains('.')
        && get_attr_by_fwd_ident_name(attrs, etype, ident_name).is_none()
}

/// Extract the forward name from a ref lookup ident.
/// e.g. "author.id" -> "author"
fn extract_ref_lookup_fwd_name(ident_name: &str) -> String {
    let parts: Vec<&str> = ident_name.split('.').collect();
    if parts.len() != 2 || parts[1] != "id" {
        panic!("{} is not a valid lookup attribute.", ident_name);
    }
    parts[0].to_string()
}

/// Look up the attr for a lookup ident. If the ident is a ref lookup
/// (like "author.id"), resolve through the ref attr.
fn lookup_ident_to_attr<'a>(
    attrs: &'a AttrsStore,
    etype: &str,
    ident_name: &str,
) -> Option<&'a InstantDBAttr> {
    if !is_ref_lookup_ident(attrs, etype, ident_name) {
        return get_attr_by_fwd_ident_name(attrs, etype, ident_name);
    }

    let fwd_name = extract_ref_lookup_fwd_name(ident_name);
    let ref_attr = get_attr_by_fwd_ident_name(attrs, etype, &fwd_name)
        .or_else(|| get_attr_by_rev_ident_name(attrs, etype, &fwd_name));

    if let Some(attr) = ref_attr {
        if attr.value_type != "ref" {
            panic!(
                "{} does not reference a valid link attribute.",
                ident_name
            );
        }
    }
    ref_attr
}

/// Returns Some((attr_name, value)) if the eid is a lookup, None otherwise.
fn lookup_pair_of_eid(eid: &Value) -> Option<(String, Value)> {
    match eid {
        Value::String(_) => {
            if is_lookup(eid) {
                parse_lookup(eid)
            } else {
                None
            }
        }
        Value::Array(arr) if arr.len() == 2 => {
            // Already-exploded lookup ref [attr, value]
            let attr = arr[0].as_str().unwrap_or("").to_string();
            Some((attr, arr[1].clone()))
        }
        Value::Object(obj) if !obj.is_empty() => {
            let (attr, val) = explode_lookup_ref(eid);
            Some((attr, val))
        }
        _ => None,
    }
}

/// Extract a lookup from an eid. If it's a lookup, resolves it to
/// `Value::Array([attr_id, value])`. Otherwise returns the eid as-is.
fn extract_lookup(attrs: &AttrsStore, etype: &str, eid: &Value) -> Value {
    let lookup_pair = lookup_pair_of_eid(eid);

    if lookup_pair.is_none() {
        return eid.clone();
    }

    let (ident_name, value) = lookup_pair.unwrap();
    let attr = lookup_ident_to_attr(attrs, etype, &ident_name);
    match attr {
        Some(a) if a.unique => {
            Value::Array(vec![Value::String(a.id.clone()), value])
        }
        _ => {
            panic!("{} is not a unique attribute.", ident_name);
        }
    }
}

/// For a lookup eid, prepend an id-attr triple to ensure the entity gets
/// its id set. For non-lookup eids, returns tx_steps unchanged.
fn with_id_attr_for_lookup(
    attrs: &AttrsStore,
    etype: &str,
    eid_a: &Value,
    tx_steps: Vec<Vec<Value>>,
) -> Vec<Vec<Value>> {
    let lookup = extract_lookup(attrs, etype, eid_a);
    if !lookup.is_array() {
        return tx_steps;
    }
    let id_attr = get_attr_by_fwd_ident_name(attrs, etype, "id");
    if let Some(attr) = id_attr {
        let id_tuple = vec![
            Value::from("add-triple"),
            lookup.clone(),
            Value::String(attr.id.clone()),
            lookup,
        ];
        let mut result = vec![id_tuple];
        result.extend(tx_steps);
        result
    } else {
        tx_steps
    }
}

// ---------------------------------------------------------------------------
// Attr lookup wrappers (non-mutable access to the caches)
// ---------------------------------------------------------------------------

/// Look up an attr by forward identity. This reads from pre-built caches
/// inside the AttrsStore. Since the caches are built by create_missing_attrs
/// before we call the expand functions, we search attrs directly.
fn get_attr_by_fwd_ident_name<'a>(
    attrs: &'a AttrsStore,
    etype: &str,
    label: &str,
) -> Option<&'a InstantDBAttr> {
    // Search through all attrs for matching forward identity
    attrs.attrs.values().find(|attr| {
        attr.forward_identity.1 == etype && attr.forward_identity.2 == label
    })
}

/// Look up an attr by reverse identity.
fn get_attr_by_rev_ident_name<'a>(
    attrs: &'a AttrsStore,
    etype: &str,
    label: &str,
) -> Option<&'a InstantDBAttr> {
    attrs.attrs.values().find(|attr| {
        attr.reverse_identity
            .as_ref()
            .map_or(false, |ri| ri.1 == etype && ri.2 == label)
    })
}

// ---------------------------------------------------------------------------
// Remove undefined / null values from object (immutableRemoveUndefined)
// ---------------------------------------------------------------------------

/// Return a new object with all null values removed (mirrors JS
/// `immutableRemoveUndefined` which strips `undefined` values).
/// In Rust/JSON, we treat `Value::Null` as the equivalent of JS `undefined`
/// for this purpose -- but note: the JS version only removes literal
/// `undefined`, not `null`. In practice, our Rust Value type doesn't have
/// a separate undefined, so we skip null values to match behavior.
fn immutable_remove_undefined(obj: &Value) -> BTreeMap<String, Value> {
    let mut result = BTreeMap::new();
    if let Some(map) = obj.as_object() {
        for (k, v) in map {
            // Skip Null values (our equivalent of JS undefined removal)
            if !v.is_null() {
                result.insert(k.clone(), v.clone());
            }
        }
    }
    result
}

// ---------------------------------------------------------------------------
// Remove "id" key from op args
// ---------------------------------------------------------------------------

/// Returns a new op with the "id" key removed from the args object (index 3).
fn remove_id_from_args(op: &Op) -> Op {
    let mut new_op = op.clone();
    if new_op.len() > 3 {
        if let Some(obj) = new_op[3].as_object() {
            let mut new_obj = obj.clone();
            new_obj.remove("id");
            new_op[3] = Value::Object(new_obj);
        }
    }
    new_op
}

// ---------------------------------------------------------------------------
// Convert opts (upsert handling)
// ---------------------------------------------------------------------------

/// Determine server opts based on the upsert setting and entity existence.
fn convert_opts(
    ctx: &TransformCtx,
    etype: &str,
    eid: &Value,
    _obj: &Value,
    opts: Option<&Value>,
) -> Option<Value> {
    let upsert = opts.and_then(|o| o.get("upsert")).and_then(|u| u.as_bool());
    match upsert {
        Some(false) => {
            let mut m = BTreeMap::new();
            m.insert("mode".to_string(), Value::from("update"));
            Some(Value::Object(m))
        }
        Some(true) => None,
        None => {
            // Auto mode: check if entity exists
            if check_entity_exists(ctx, etype, eid) {
                let mut m = BTreeMap::new();
                m.insert("mode".to_string(), Value::from("update"));
                Some(Value::Object(m))
            } else {
                None
            }
        }
    }
}

/// Check if an entity exists in any of the stores.
fn check_entity_exists(ctx: &TransformCtx, etype: &str, eid: &Value) -> bool {
    let stores = match ctx.stores {
        Some(s) => s,
        None => return false,
    };

    if let Some(arr) = eid.as_array() {
        // lookup ref: [attr_id, value]
        if arr.len() == 2 {
            let entity_a = &arr[0];
            let entity_v = &arr[1];
            for store_opt in stores {
                if let Some(store) = store_opt {
                    if let Some(ev) = store.aev.get(entity_a) {
                        for inner in ev.values() {
                            for (_e, triple) in inner {
                                // triple is [e, a, v, t] -- check if v matches
                                if triple.len() >= 3 && triple[2] == *entity_v {
                                    return true;
                                }
                            }
                        }
                    }
                }
            }
        }
    } else {
        // Regular eid
        for store_opt in stores {
            if let Some(store) = store_opt {
                if let Some(av) = store.eav.get(eid) {
                    for attr_id in av.keys() {
                        if let Some(attr) = ctx.attrs_store.attrs.get(
                            attr_id.as_str().unwrap_or(""),
                        ) {
                            if attr.forward_identity.1 == etype {
                                return true;
                            }
                        }
                    }
                }
            }
        }
    }
    false
}

// ---------------------------------------------------------------------------
// Expand functions: convert high-level ops to low-level tx steps
// ---------------------------------------------------------------------------

/// Expand a "link" operation into add-triple steps.
fn expand_link(attrs: &AttrsStore, etype: &str, eid_a: &Value, obj: &Value) -> Vec<Vec<Value>> {
    let mut add_triples = Vec::new();

    if let Some(map) = obj.as_object() {
        for (label, eid_or_eids) in map {
            let eids: Vec<&Value> = if let Some(arr) = eid_or_eids.as_array() {
                arr.iter().collect()
            } else {
                vec![eid_or_eids]
            };

            let fwd_attr = get_attr_by_fwd_ident_name(attrs, etype, label);
            let rev_attr = get_attr_by_rev_ident_name(attrs, etype, label);

            for eid_b in eids {
                let tx_step = if let Some(fa) = fwd_attr {
                    let rev_etype = fa
                        .reverse_identity
                        .as_ref()
                        .map(|ri| ri.1.as_str())
                        .unwrap_or(label);
                    vec![
                        Value::from("add-triple"),
                        extract_lookup(attrs, etype, eid_a),
                        Value::String(fa.id.clone()),
                        extract_lookup(attrs, rev_etype, eid_b),
                    ]
                } else if let Some(ra) = rev_attr {
                    let fwd_etype = ra.forward_identity.1.as_str();
                    vec![
                        Value::from("add-triple"),
                        extract_lookup(attrs, fwd_etype, eid_b),
                        Value::String(ra.id.clone()),
                        extract_lookup(attrs, etype, eid_a),
                    ]
                } else {
                    panic!(
                        "No forward or reverse attr found for {}.{}",
                        etype, label
                    );
                };
                add_triples.push(tx_step);
            }
        }
    }

    with_id_attr_for_lookup(attrs, etype, eid_a, add_triples)
}

/// Expand an "unlink" operation into retract-triple steps.
fn expand_unlink(attrs: &AttrsStore, etype: &str, eid_a: &Value, obj: &Value) -> Vec<Vec<Value>> {
    let mut retract_triples = Vec::new();

    if let Some(map) = obj.as_object() {
        for (label, eid_or_eids) in map {
            let eids: Vec<&Value> = if let Some(arr) = eid_or_eids.as_array() {
                arr.iter().collect()
            } else {
                vec![eid_or_eids]
            };

            let fwd_attr = get_attr_by_fwd_ident_name(attrs, etype, label);
            let rev_attr = get_attr_by_rev_ident_name(attrs, etype, label);

            for eid_b in eids {
                let tx_step = if let Some(fa) = fwd_attr {
                    let rev_etype = fa
                        .reverse_identity
                        .as_ref()
                        .map(|ri| ri.1.as_str())
                        .unwrap_or(label);
                    vec![
                        Value::from("retract-triple"),
                        extract_lookup(attrs, etype, eid_a),
                        Value::String(fa.id.clone()),
                        extract_lookup(attrs, rev_etype, eid_b),
                    ]
                } else if let Some(ra) = rev_attr {
                    let fwd_etype = ra.forward_identity.1.as_str();
                    vec![
                        Value::from("retract-triple"),
                        extract_lookup(attrs, fwd_etype, eid_b),
                        Value::String(ra.id.clone()),
                        extract_lookup(attrs, etype, eid_a),
                    ]
                } else {
                    panic!(
                        "No forward or reverse attr found for {}.{}",
                        etype, label
                    );
                };
                retract_triples.push(tx_step);
            }
        }
    }

    with_id_attr_for_lookup(attrs, etype, eid_a, retract_triples)
}

/// Expand a "create" operation into add-triple steps with mode=create.
fn expand_create(ctx: &TransformCtx, etype: &str, eid: &Value, obj_: &Value) -> Vec<Vec<Value>> {
    let attrs = ctx.attrs_store;
    let obj = immutable_remove_undefined(obj_);
    let lookup = extract_lookup(attrs, etype, eid);

    let create_mode = {
        let mut m = BTreeMap::new();
        m.insert("mode".to_string(), Value::from("create"));
        Value::Object(m)
    };

    // id first so that we don't clobber updates on the lookup field
    let mut attr_tuples = Vec::new();

    // Add "id" -> lookup
    if let Some(id_attr) = get_attr_by_fwd_ident_name(attrs, etype, "id") {
        attr_tuples.push(vec![
            Value::from("add-triple"),
            lookup.clone(),
            Value::String(id_attr.id.clone()),
            lookup.clone(),
            create_mode.clone(),
        ]);
    }

    // Add each field from obj
    for (ident_name, value) in &obj {
        if let Some(attr) = get_attr_by_fwd_ident_name(attrs, etype, ident_name) {
            attr_tuples.push(vec![
                Value::from("add-triple"),
                lookup.clone(),
                Value::String(attr.id.clone()),
                value.clone(),
                create_mode.clone(),
            ]);
        }
    }

    attr_tuples
}

/// Expand an "update" operation into add-triple steps.
fn expand_update(
    ctx: &TransformCtx,
    etype: &str,
    eid: &Value,
    obj_: &Value,
    opts: Option<&Value>,
) -> Vec<Vec<Value>> {
    let attrs = ctx.attrs_store;
    let obj = immutable_remove_undefined(obj_);
    let lookup = extract_lookup(attrs, etype, eid);
    let server_opts = convert_opts(ctx, etype, &lookup, obj_, opts);

    // id first
    let mut attr_tuples = Vec::new();

    if let Some(id_attr) = get_attr_by_fwd_ident_name(attrs, etype, "id") {
        let mut step = vec![
            Value::from("add-triple"),
            lookup.clone(),
            Value::String(id_attr.id.clone()),
            lookup.clone(),
        ];
        if let Some(ref so) = server_opts {
            step.push(so.clone());
        }
        attr_tuples.push(step);
    }

    for (ident_name, value) in &obj {
        if let Some(attr) = get_attr_by_fwd_ident_name(attrs, etype, ident_name) {
            let mut step = vec![
                Value::from("add-triple"),
                lookup.clone(),
                Value::String(attr.id.clone()),
                value.clone(),
            ];
            if let Some(ref so) = server_opts {
                step.push(so.clone());
            }
            attr_tuples.push(step);
        }
    }

    attr_tuples
}

/// Expand a "delete" operation.
fn expand_delete(attrs: &AttrsStore, etype: &str, eid: &Value) -> Vec<Vec<Value>> {
    let lookup = extract_lookup(attrs, etype, eid);
    vec![vec![
        Value::from("delete-entity"),
        lookup,
        Value::from(etype),
    ]]
}

/// Expand a "merge" (deep merge) operation.
fn expand_deep_merge(
    ctx: &TransformCtx,
    etype: &str,
    eid: &Value,
    obj_: &Value,
    opts: Option<&Value>,
) -> Vec<Vec<Value>> {
    let attrs = ctx.attrs_store;
    let obj = immutable_remove_undefined(obj_);
    let lookup = extract_lookup(attrs, etype, eid);
    let server_opts = convert_opts(ctx, etype, &lookup, obj_, opts);

    let mut attr_tuples = Vec::new();

    for (ident_name, value) in &obj {
        if let Some(attr) = get_attr_by_fwd_ident_name(attrs, etype, ident_name) {
            let mut step = vec![
                Value::from("deep-merge-triple"),
                lookup.clone(),
                Value::String(attr.id.clone()),
                value.clone(),
            ];
            if let Some(ref so) = server_opts {
                step.push(so.clone());
            }
            attr_tuples.push(step);
        }
    }

    // id first
    let id_attr = get_attr_by_fwd_ident_name(attrs, etype, "id");
    if let Some(ia) = id_attr {
        let mut id_tuple = vec![
            Value::from("add-triple"),
            lookup.clone(),
            Value::String(ia.id.clone()),
            lookup.clone(),
        ];
        if let Some(ref so) = server_opts {
            id_tuple.push(so.clone());
        }
        let mut result = vec![id_tuple];
        result.extend(attr_tuples);
        return result;
    }

    attr_tuples
}

/// Expand a "ruleParams" operation.
fn expand_rule_params(
    attrs: &AttrsStore,
    etype: &str,
    eid: &Value,
    rule_params: &Value,
) -> Vec<Vec<Value>> {
    let lookup = extract_lookup(attrs, etype, eid);
    vec![vec![
        Value::from("rule-params"),
        lookup,
        Value::from(etype),
        rule_params.clone(),
    ]]
}

// ---------------------------------------------------------------------------
// to_tx_steps: dispatch op to the correct expand function
// ---------------------------------------------------------------------------

/// Convert a single high-level op to low-level tx steps.
fn to_tx_steps(ctx: &TransformCtx, op: &Op) -> Vec<Vec<Value>> {
    let cleaned = remove_id_from_args(op);
    if cleaned.is_empty() {
        return Vec::new();
    }

    let action = cleaned[0].as_str().unwrap_or("");
    let etype = if cleaned.len() > 1 {
        cleaned[1].as_str().unwrap_or("")
    } else {
        ""
    };
    let eid = if cleaned.len() > 2 {
        &cleaned[2]
    } else {
        &Value::Null
    };
    let obj = if cleaned.len() > 3 {
        &cleaned[3]
    } else {
        &Value::Null
    };
    let opts = if cleaned.len() > 4 {
        Some(&cleaned[4])
    } else {
        None
    };

    match action {
        "merge" => expand_deep_merge(ctx, etype, eid, obj, opts),
        "create" => expand_create(ctx, etype, eid, obj),
        "update" => expand_update(ctx, etype, eid, obj, opts),
        "link" => expand_link(ctx.attrs_store, etype, eid, obj),
        "unlink" => expand_unlink(ctx.attrs_store, etype, eid, obj),
        "delete" => expand_delete(ctx.attrs_store, etype, eid),
        "ruleParams" | "rule-params" => expand_rule_params(ctx.attrs_store, etype, eid, obj),
        _ => panic!("unsupported action: {}", action),
    }
}

// ---------------------------------------------------------------------------
// Attr creation helpers
// ---------------------------------------------------------------------------

/// Check what checked-data-type a schema value-type maps to.
fn checked_data_type_of_value_type(value_type: &str) -> Option<String> {
    match value_type {
        "string" | "date" | "boolean" | "number" => Some(value_type.to_string()),
        _ => None,
    }
}

/// Derive object attr properties from the schema definition.
fn object_props_from_schema(
    schema: &InstantSchemaDef,
    etype: &str,
    label: &str,
) -> Option<ObjectAttrProps> {
    if label == "id" {
        return None;
    }
    let entity = schema.entities.get(etype)?;
    let attr_def = entity.attrs.get(label).unwrap_or_else(|| {
        panic!("{}.{} does not exist in your schema", etype, label)
    });
    let checked_data_type = checked_data_type_of_value_type(&attr_def.value_type);
    Some(ObjectAttrProps {
        index: attr_def.indexed,
        unique: attr_def.unique,
        checked_data_type,
    })
}

struct ObjectAttrProps {
    index: bool,
    unique: bool,
    checked_data_type: Option<String>,
}

/// Create a new blob attr definition.
fn create_object_attr(
    schema: Option<&InstantSchemaDef>,
    etype: &str,
    label: &str,
    props: Option<&AttrCreationProps>,
) -> InstantDBAttr {
    let schema_props = schema.and_then(|s| object_props_from_schema(s, etype, label));

    let attr_id = uuid_v4();
    let fwd_ident_id = uuid_v4();

    let mut attr = InstantDBAttr {
        id: attr_id,
        forward_identity: (fwd_ident_id, etype.to_string(), label.to_string()),
        reverse_identity: None,
        value_type: "blob".to_string(),
        cardinality: "one".to_string(),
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
        is_unsynced: Some(true),
    };

    // Apply schema props
    if let Some(sp) = &schema_props {
        attr.index = sp.index;
        attr.unique = sp.unique;
        attr.checked_data_type = sp.checked_data_type.clone();
    }

    // Apply explicit props (override schema)
    if let Some(p) = props {
        if let Some(u) = p.unique {
            attr.unique = u;
        }
        if let Some(i) = p.index {
            attr.index = i;
        }
        if let Some(ref c) = p.cardinality {
            attr.cardinality = c.clone();
        }
    }

    attr
}

/// Find a link definition in the schema matching etype + label.
fn find_schema_link<'a>(
    schema: &'a InstantSchemaDef,
    etype: &str,
    label: &str,
) -> Option<&'a LinkDef> {
    schema.links.values().find(|link| {
        (link.forward.on == etype && link.forward.label == label)
            || (link.reverse.on == etype && link.reverse.label == label)
    })
}

/// Derive ref attr properties from the schema definition.
fn ref_props_from_schema(schema: &InstantSchemaDef, etype: &str, label: &str) -> RefAttrProps {
    let link = find_schema_link(schema, etype, label).unwrap_or_else(|| {
        panic!(
            "Couldn't find the link {}.{} in your schema",
            etype, label
        )
    });

    RefAttrProps {
        fwd_identity: (
            uuid_v4(),
            link.forward.on.clone(),
            link.forward.label.clone(),
        ),
        rev_identity: (
            uuid_v4(),
            link.reverse.on.clone(),
            link.reverse.label.clone(),
        ),
        cardinality: if link.forward.has == "one" {
            "one".to_string()
        } else {
            "many".to_string()
        },
        unique: link.reverse.has == "one",
        on_delete: link.forward.on_delete.clone(),
        on_delete_reverse: link.reverse.on_delete.clone(),
    }
}

struct RefAttrProps {
    fwd_identity: (String, String, String),
    rev_identity: (String, String, String),
    cardinality: String,
    unique: bool,
    on_delete: Option<String>,
    on_delete_reverse: Option<String>,
}

/// Properties that can be overridden when creating attrs.
#[derive(Clone)]
struct AttrCreationProps {
    unique: Option<bool>,
    index: Option<bool>,
    cardinality: Option<String>,
}

/// Lookup props: unique + indexed.
fn lookup_props() -> AttrCreationProps {
    AttrCreationProps {
        unique: Some(true),
        index: Some(true),
        cardinality: None,
    }
}

/// Ref lookup props: unique + indexed + cardinality one.
fn ref_lookup_props() -> AttrCreationProps {
    AttrCreationProps {
        unique: Some(true),
        index: Some(true),
        cardinality: Some("one".to_string()),
    }
}

/// Create a new ref attr definition.
fn create_ref_attr(
    schema: Option<&InstantSchemaDef>,
    etype: &str,
    label: &str,
    props: Option<&AttrCreationProps>,
) -> InstantDBAttr {
    let schema_ref_props = schema.map(|s| ref_props_from_schema(s, etype, label));

    let attr_id = uuid_v4();
    let fwd_ident = (uuid_v4(), etype.to_string(), label.to_string());
    let rev_ident = (uuid_v4(), label.to_string(), etype.to_string());

    let mut attr = InstantDBAttr {
        id: attr_id,
        forward_identity: fwd_ident,
        reverse_identity: Some(rev_ident),
        value_type: "ref".to_string(),
        cardinality: "many".to_string(),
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
        is_unsynced: Some(true),
    };

    // Apply schema props
    if let Some(sp) = schema_ref_props {
        attr.forward_identity = sp.fwd_identity;
        attr.reverse_identity = Some(sp.rev_identity);
        attr.cardinality = sp.cardinality;
        attr.unique = sp.unique;
        attr.on_delete = sp.on_delete;
        attr.on_delete_reverse = sp.on_delete_reverse;
    }

    // Apply explicit props
    if let Some(p) = props {
        if let Some(u) = p.unique {
            attr.unique = u;
        }
        if let Some(i) = p.index {
            attr.index = i;
        }
        if let Some(ref c) = p.cardinality {
            attr.cardinality = c.clone();
        }
    }

    attr
}

// ---------------------------------------------------------------------------
// Lookup pairs of an op
// ---------------------------------------------------------------------------

struct LookupPairInfo {
    etype: String,
    lookup_pair: (String, Value),
    link_label: Option<String>,
}

/// Extract all lookup pairs from a single op.
fn lookup_pairs_of_op(op: &Op) -> Vec<LookupPairInfo> {
    let mut res = Vec::new();
    if op.is_empty() {
        return res;
    }

    let action = op[0].as_str().unwrap_or("");
    if !supports_lookup(action) {
        return res;
    }

    let etype = op[1].as_str().unwrap_or("").to_string();
    let eid = if op.len() > 2 { &op[2] } else { &Value::Null };
    let obj = if op.len() > 3 { &op[3] } else { &Value::Null };

    // Check the eid itself
    if let Some(pair) = lookup_pair_of_eid(eid) {
        res.push(LookupPairInfo {
            etype: etype.clone(),
            lookup_pair: pair,
            link_label: None,
        });
    }

    // For link operations, also check eid values in the object
    if action == "link" {
        if let Some(map) = obj.as_object() {
            for (label, eid_or_eids) in map {
                let eids: Vec<&Value> = if let Some(arr) = eid_or_eids.as_array() {
                    arr.iter().collect()
                } else {
                    vec![eid_or_eids]
                };
                for link_eid in eids {
                    if let Some(pair) = lookup_pair_of_eid(link_eid) {
                        res.push(LookupPairInfo {
                            etype: etype.clone(),
                            lookup_pair: pair,
                            link_label: Some(label.clone()),
                        });
                    }
                }
            }
        }
    }

    res
}

// ---------------------------------------------------------------------------
// create_missing_attrs
// ---------------------------------------------------------------------------

/// Attr struct for searching local attrs created during this pass.
/// We need both local attrs (not yet in the store) and store attrs.
struct AttrSearcher<'a> {
    store: &'a AttrsStore,
    local_attrs: Vec<InstantDBAttr>,
}

impl<'a> AttrSearcher<'a> {
    fn new(store: &'a AttrsStore) -> Self {
        AttrSearcher {
            store,
            local_attrs: Vec::new(),
        }
    }

    /// Find attr by forward identity, checking both store and local.
    fn attr_by_fwd_ident(&self, etype: &str, label: &str) -> Option<&InstantDBAttr> {
        // Check store first
        if let Some(attr) = get_attr_by_fwd_ident_name(self.store, etype, label) {
            return Some(attr);
        }
        // Check locally created attrs
        self.local_attrs.iter().find(|a| {
            a.forward_identity.1 == etype && a.forward_identity.2 == label
        })
    }

    /// Find attr by reverse identity, checking both store and local.
    fn attr_by_rev_ident(&self, etype: &str, label: &str) -> Option<&InstantDBAttr> {
        if let Some(attr) = get_attr_by_rev_ident_name(self.store, etype, label) {
            return Some(attr);
        }
        self.local_attrs.iter().find(|a| {
            a.reverse_identity
                .as_ref()
                .map_or(false, |ri| ri.1 == etype && ri.2 == label)
        })
    }

    /// Check if ident is a ref lookup using local knowledge.
    fn is_ref_lookup_ident_local(&self, etype: &str, ident_name: &str) -> bool {
        ident_name.contains('.') && self.attr_by_fwd_ident(etype, ident_name).is_none()
    }
}

/// Create any missing attrs that are needed by the ops.
/// Returns a new AttrsStore with the added attrs and a list of add-attr
/// tx steps.
fn create_missing_attrs(
    attrs_store: &AttrsStore,
    schema: Option<&InstantSchemaDef>,
    ops: &[Op],
) -> (AttrsStore, Vec<Vec<Value>>) {
    let mut added_ids: HashSet<String> = HashSet::new();
    let mut add_ops: Vec<Vec<Value>> = Vec::new();
    let mut searcher = AttrSearcher::new(attrs_store);

    // Helper closures implemented as local functions due to borrow checker
    fn add_attr(
        searcher: &mut AttrSearcher,
        added_ids: &mut HashSet<String>,
        add_ops: &mut Vec<Vec<Value>>,
        attr: InstantDBAttr,
    ) {
        added_ids.insert(attr.id.clone());
        add_ops.push(vec![Value::from("add-attr"), attr_to_value(&attr)]);
        searcher.local_attrs.push(attr);
    }

    fn add_unsynced(
        searcher: &mut AttrSearcher,
        added_ids: &mut HashSet<String>,
        add_ops: &mut Vec<Vec<Value>>,
        attr: Option<&InstantDBAttr>,
    ) {
        if let Some(a) = attr {
            if a.is_unsynced == Some(true) && !added_ids.contains(&a.id) {
                added_ids.insert(a.id.clone());
                add_ops.push(vec![Value::from("add-attr"), attr_to_value(a)]);
                searcher.local_attrs.push(a.clone());
            }
        }
    }

    // Helper: add attrs needed for a ref link
    fn add_for_ref(
        searcher: &mut AttrSearcher,
        added_ids: &mut HashSet<String>,
        add_ops: &mut Vec<Vec<Value>>,
        schema: Option<&InstantSchemaDef>,
        etype: &str,
        label: &str,
    ) {
        let fwd_attr = searcher.attr_by_fwd_ident(etype, label).cloned();
        let rev_attr = searcher.attr_by_rev_ident(etype, label).cloned();
        add_unsynced(searcher, added_ids, add_ops, fwd_attr.as_ref());
        add_unsynced(searcher, added_ids, add_ops, rev_attr.as_ref());
        if fwd_attr.is_none() && rev_attr.is_none() {
            let new_attr =
                create_ref_attr(schema, etype, label, Some(&ref_lookup_props()));
            add_attr(searcher, added_ids, add_ops, new_attr);
        }
    }

    // -----------------------------------------------------------------------
    // Pass 1: Create attrs for lookups
    // -----------------------------------------------------------------------
    for op in ops {
        for info in lookup_pairs_of_op(op) {
            let etype = &info.etype;
            let ident_name = &info.lookup_pair.0;

            if let Some(ref link_label) = info.link_label {
                // Link eid lookup: add ref attr for the link
                add_for_ref(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    schema,
                    etype,
                    link_label,
                );

                // Figure out the link etype
                let fwd_attr = searcher.attr_by_fwd_ident(etype, link_label).cloned();
                let rev_attr = searcher.attr_by_rev_ident(etype, link_label).cloned();
                add_unsynced(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    fwd_attr.as_ref(),
                );
                add_unsynced(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    rev_attr.as_ref(),
                );

                let link_etype = fwd_attr
                    .as_ref()
                    .and_then(|a| a.reverse_identity.as_ref())
                    .map(|ri| ri.1.clone())
                    .or_else(|| {
                        rev_attr
                            .as_ref()
                            .map(|a| a.forward_identity.1.clone())
                    })
                    .unwrap_or_else(|| link_label.clone());

                if searcher.is_ref_lookup_ident_local(&link_etype, ident_name) {
                    let fwd_name = extract_ref_lookup_fwd_name(ident_name);
                    add_for_ref(
                        &mut searcher,
                        &mut added_ids,
                        &mut add_ops,
                        schema,
                        &link_etype,
                        &fwd_name,
                    );
                } else {
                    let attr = searcher
                        .attr_by_fwd_ident(&link_etype, ident_name)
                        .cloned();
                    if attr.is_none() {
                        let new_attr = create_object_attr(
                            schema,
                            &link_etype,
                            ident_name,
                            Some(&lookup_props()),
                        );
                        add_attr(&mut searcher, &mut added_ids, &mut add_ops, new_attr);
                    }
                    let attr2 = searcher
                        .attr_by_fwd_ident(&link_etype, ident_name)
                        .cloned();
                    add_unsynced(
                        &mut searcher,
                        &mut added_ids,
                        &mut add_ops,
                        attr2.as_ref(),
                    );
                }
            } else if searcher.is_ref_lookup_ident_local(etype, ident_name) {
                let fwd_name = extract_ref_lookup_fwd_name(ident_name);
                add_for_ref(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    schema,
                    etype,
                    &fwd_name,
                );
            } else {
                let attr = searcher.attr_by_fwd_ident(etype, ident_name).cloned();
                if attr.is_none() {
                    let new_attr = create_object_attr(
                        schema,
                        etype,
                        ident_name,
                        Some(&lookup_props()),
                    );
                    add_attr(&mut searcher, &mut added_ids, &mut add_ops, new_attr);
                }
                let attr2 = searcher.attr_by_fwd_ident(etype, ident_name).cloned();
                add_unsynced(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    attr2.as_ref(),
                );
            }
        }
    }

    // -----------------------------------------------------------------------
    // Pass 2: Create object and ref attrs for all ops
    // -----------------------------------------------------------------------
    for op in ops {
        if op.is_empty() {
            continue;
        }
        let action = op[0].as_str().unwrap_or("");
        let etype = op[1].as_str().unwrap_or("");
        let obj = if op.len() > 3 { &op[3] } else { &Value::Null };

        if !is_obj_action(action) {
            continue;
        }

        // Ensure "id" attr exists
        let id_attr = searcher.attr_by_fwd_ident(etype, "id").cloned();
        add_unsynced(
            &mut searcher,
            &mut added_ids,
            &mut add_ops,
            id_attr.as_ref(),
        );
        if id_attr.is_none() {
            let unique_props = AttrCreationProps {
                unique: Some(true),
                index: None,
                cardinality: None,
            };
            let new_id_attr =
                create_object_attr(schema, etype, "id", Some(&unique_props));
            add_attr(&mut searcher, &mut added_ids, &mut add_ops, new_id_attr);
        }

        // Process each key in the object
        if let Some(map) = obj.as_object() {
            for label in map.keys() {
                let fwd_attr = searcher.attr_by_fwd_ident(etype, label).cloned();
                add_unsynced(
                    &mut searcher,
                    &mut added_ids,
                    &mut add_ops,
                    fwd_attr.as_ref(),
                );

                if is_update_action(action) {
                    if fwd_attr.is_none() {
                        let props = if label == "id" {
                            Some(AttrCreationProps {
                                unique: Some(true),
                                index: None,
                                cardinality: None,
                            })
                        } else {
                            None
                        };
                        let new_attr =
                            create_object_attr(schema, etype, label, props.as_ref());
                        add_attr(&mut searcher, &mut added_ids, &mut add_ops, new_attr);
                    }
                }

                if is_ref_action(action) {
                    let rev_attr = searcher.attr_by_rev_ident(etype, label).cloned();
                    let fwd_attr2 = searcher.attr_by_fwd_ident(etype, label).cloned();
                    if fwd_attr2.is_none() && rev_attr.is_none() {
                        let new_attr =
                            create_ref_attr(schema, etype, label, None);
                        add_attr(&mut searcher, &mut added_ids, &mut add_ops, new_attr);
                    }
                    add_unsynced(
                        &mut searcher,
                        &mut added_ids,
                        &mut add_ops,
                        rev_attr.as_ref(),
                    );
                }
            }
        }
    }

    // Build new AttrsStore with local attrs added
    if !searcher.local_attrs.is_empty() {
        let mut next_attrs = attrs_store.attrs.clone();
        for attr in &searcher.local_attrs {
            next_attrs.insert(attr.id.clone(), attr.clone());
        }
        let new_store = AttrsStore::new(next_attrs, attrs_store.link_index.clone());
        (new_store, add_ops)
    } else {
        // Clone the store as-is when no new attrs
        let new_store =
            AttrsStore::new(attrs_store.attrs.clone(), attrs_store.link_index.clone());
        (new_store, add_ops)
    }
}

// ---------------------------------------------------------------------------
// Convert InstantDBAttr to Value (for "add-attr" steps)
// ---------------------------------------------------------------------------

/// Serialize an InstantDBAttr to a Value::Object using the kebab-case
/// keys that the server expects.
fn attr_to_value(attr: &InstantDBAttr) -> Value {
    let mut m = BTreeMap::new();
    m.insert("id".to_string(), Value::from(attr.id.as_str()));
    m.insert(
        "value-type".to_string(),
        Value::from(attr.value_type.as_str()),
    );
    m.insert(
        "cardinality".to_string(),
        Value::from(attr.cardinality.as_str()),
    );
    m.insert(
        "forward-identity".to_string(),
        Value::Array(vec![
            Value::from(attr.forward_identity.0.as_str()),
            Value::from(attr.forward_identity.1.as_str()),
            Value::from(attr.forward_identity.2.as_str()),
        ]),
    );
    if let Some(ref ri) = attr.reverse_identity {
        m.insert(
            "reverse-identity".to_string(),
            Value::Array(vec![
                Value::from(ri.0.as_str()),
                Value::from(ri.1.as_str()),
                Value::from(ri.2.as_str()),
            ]),
        );
    }
    m.insert("unique?".to_string(), Value::Bool(attr.unique));
    m.insert("index?".to_string(), Value::Bool(attr.index));
    if let Some(true) = attr.is_unsynced {
        m.insert("isUnsynced".to_string(), Value::Bool(true));
    }
    if let Some(ref on_del) = attr.on_delete {
        m.insert("on-delete".to_string(), Value::from(on_del.as_str()));
    }
    if let Some(ref on_del_rev) = attr.on_delete_reverse {
        m.insert(
            "on-delete-reverse".to_string(),
            Value::from(on_del_rev.as_str()),
        );
    }
    if let Some(ref cdt) = attr.checked_data_type {
        m.insert("checked-data-type".to_string(), Value::from(cdt.as_str()));
    }
    Value::Object(m)
}

// ---------------------------------------------------------------------------
// Rewrite step (for mapping optimistic attr ids to server attr ids)
// ---------------------------------------------------------------------------

/// Mapping from optimistic attr IDs to server attr IDs, plus a set of
/// ref attrs whose direction needs swapping.
pub struct AttrMapping {
    pub attr_id_map: std::collections::HashMap<String, String>,
    pub ref_swap_attr_ids: HashSet<String>,
}

/// Rewrite a tx step by replacing optimistic attr IDs with server IDs.
pub fn rewrite_step(mapping: &AttrMapping, tx_step: &[Value]) -> Vec<Value> {
    let mut rewritten: Vec<Value> = Vec::new();

    for part in tx_step {
        if let Some(s) = part.as_str() {
            if let Some(new_id) = mapping.attr_id_map.get(s) {
                rewritten.push(Value::from(new_id.as_str()));
                continue;
            }
        }
        // Check for lookup arrays: [attr_id, value]
        if let Some(arr) = part.as_array() {
            if arr.len() == 2 {
                if let Some(aid) = arr[0].as_str() {
                    if let Some(new_id) = mapping.attr_id_map.get(aid) {
                        rewritten.push(Value::Array(vec![
                            Value::from(new_id.as_str()),
                            arr[1].clone(),
                        ]));
                        continue;
                    }
                }
            }
        }
        rewritten.push(part.clone());
    }

    // Swap entity and value for ref attrs that are backwards
    if tx_step.len() > 2 {
        let action = tx_step[0].as_str().unwrap_or("");
        if (action == "add-triple" || action == "retract-triple") && tx_step.len() > 3 {
            if let Some(attr_id) = tx_step[2].as_str() {
                if mapping.ref_swap_attr_ids.contains(attr_id) {
                    let tmp = rewritten[1].clone();
                    rewritten[1] = rewritten[3].clone();
                    rewritten[3] = tmp;
                }
            }
        }
    }

    rewritten
}

// ---------------------------------------------------------------------------
// transform: the main entry point
// ---------------------------------------------------------------------------

/// Transform high-level transaction chunks into low-level tx steps.
///
/// This is the main entry point for the mutation pipeline. It:
/// 1. Extracts ops from all chunks
/// 2. Creates any missing attrs (auto-schema)
/// 3. Expands each op into low-level add-triple / retract-triple /
///    delete-entity / deep-merge-triple steps
/// 4. Returns add-attr steps followed by expanded tx steps
///
/// # Arguments
/// * `ctx` - Transform context with attrs store and optional schema
/// * `chunks` - Slice of TransactionChunks to transform
///
/// # Returns
/// A flat `Vec<Vec<Value>>` where each inner Vec is a tx step like:
/// - `["add-attr", {...}]`
/// - `["add-triple", eid, attr_id, value]`
/// - `["retract-triple", eid, attr_id, value]`
/// - `["delete-entity", eid, etype]`
/// - `["deep-merge-triple", eid, attr_id, value]`
pub fn transform(ctx: &TransformCtx, chunks: &[TransactionChunk]) -> Vec<Vec<Value>> {
    // 1. Extract all ops from all chunks
    let ops: Vec<Op> = chunks.iter().flat_map(|c| get_ops(c).to_vec()).collect();

    // 2. Create missing attrs
    let (new_attrs, add_attr_tx_steps) =
        create_missing_attrs(ctx.attrs_store, ctx.schema, &ops);

    // 3. Build a new context with the updated attrs store
    let new_ctx = TransformCtx {
        attrs_store: &new_attrs,
        schema: ctx.schema,
        stores: ctx.stores,
    };

    // 4. Expand each op to tx steps
    let tx_steps: Vec<Vec<Value>> = ops.iter().flat_map(|op| to_tx_steps(&new_ctx, op)).collect();

    // 5. Return add-attr steps + expanded tx steps
    let mut result = add_attr_tx_steps;
    result.extend(tx_steps);
    result
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instatx::{lookup, tx};
    use crate::val;
    use std::collections::HashMap;

    // ---- Test helpers -------------------------------------------------------

    /// Create a minimal blob attr for testing.
    fn blob_attr(id: &str, etype: &str, label: &str) -> InstantDBAttr {
        InstantDBAttr {
            id: id.into(),
            value_type: "blob".into(),
            cardinality: "one".into(),
            forward_identity: (format!("{}-fwd", id), etype.into(), label.into()),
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

    /// Create a blob attr marked as unique.
    #[allow(dead_code)]
    fn unique_blob_attr(id: &str, etype: &str, label: &str) -> InstantDBAttr {
        let mut a = blob_attr(id, etype, label);
        a.unique = true;
        a
    }

    /// Create a ref attr for testing.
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
            forward_identity: (format!("{}-fwd", id), fwd_etype.into(), fwd_label.into()),
            reverse_identity: Some((
                format!("{}-rev", id),
                rev_etype.into(),
                rev_label.into(),
            )),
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

    /// Build a basic AttrsStore for "books" with id and title attrs.
    fn books_store() -> AttrsStore {
        let mut attrs = HashMap::new();
        let mut id_attr = blob_attr("books-id-attr", "books", "id");
        id_attr.unique = true;
        attrs.insert("books-id-attr".into(), id_attr);
        attrs.insert("books-title-attr".into(), blob_attr("books-title-attr", "books", "title"));
        AttrsStore::new(attrs, None)
    }

    /// Build a store with users, posts, and a ref link between them.
    fn users_posts_store() -> AttrsStore {
        let mut attrs = HashMap::new();

        // users attrs
        let mut uid = blob_attr("users-id-attr", "users", "id");
        uid.unique = true;
        attrs.insert("users-id-attr".into(), uid);
        attrs.insert("users-name-attr".into(), blob_attr("users-name-attr", "users", "name"));
        let mut email_attr = blob_attr("users-email-attr", "users", "email");
        email_attr.unique = true;
        attrs.insert("users-email-attr".into(), email_attr);

        // posts attrs
        let mut pid = blob_attr("posts-id-attr", "posts", "id");
        pid.unique = true;
        attrs.insert("posts-id-attr".into(), pid);
        attrs.insert("posts-title-attr".into(), blob_attr("posts-title-attr", "posts", "title"));

        // ref: users.posts -> posts.author
        attrs.insert(
            "users-posts-ref".into(),
            ref_attr("users-posts-ref", "users", "posts", "posts", "author"),
        );

        AttrsStore::new(attrs, None)
    }

    fn make_ctx(store: &AttrsStore) -> TransformCtx<'_> {
        TransformCtx {
            attrs_store: store,
            schema: None,
            stores: None,
        }
    }

    // ---- Helper to get action string from a step ----------------------------

    fn step_action(step: &[Value]) -> &str {
        step[0].as_str().unwrap_or("")
    }

    #[allow(dead_code)]
    fn step_attr_id(step: &[Value]) -> &str {
        step[2].as_str().unwrap_or("")
    }

    // ---- Tests: basic update ------------------------------------------------

    #[test]
    fn test_update_produces_add_triples() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let test_id = "test-book-id";
        let chunk = tx("books", test_id).update(val!({"title": "New Title"}));
        let result = transform(&ctx, &[chunk]);

        // Should have steps: add-triple for id + add-triple for title
        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        assert!(
            add_triples.len() >= 2,
            "expected at least 2 add-triples, got {}",
            add_triples.len()
        );

        // First add-triple should be the id
        let id_step = &add_triples[0];
        assert_eq!(id_step[1], Value::from(test_id));
        assert_eq!(id_step[2], Value::from("books-id-attr"));
        assert_eq!(id_step[3], Value::from(test_id));

        // Second should be the title
        let title_step = &add_triples[1];
        assert_eq!(title_step[1], Value::from(test_id));
        assert_eq!(title_step[2], Value::from("books-title-attr"));
        assert_eq!(title_step[3], Value::from("New Title"));
    }

    // ---- Tests: create with mode -------------------------------------------

    #[test]
    fn test_create_produces_add_triples_with_create_mode() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let chunk = tx("books", "book-1").create(val!({"title": "Hello World"}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        assert!(add_triples.len() >= 2);

        // Each should have opts { mode: "create" }
        for step in &add_triples {
            assert!(step.len() >= 5, "create steps should have opts");
            let opts = &step[4];
            assert_eq!(
                opts.get("mode").and_then(|v| v.as_str()),
                Some("create"),
                "step should have mode=create"
            );
        }
    }

    // ---- Tests: delete ------------------------------------------------------

    #[test]
    fn test_delete_produces_delete_entity() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let chunk = tx("books", "book-1").delete();
        let result = transform(&ctx, &[chunk]);

        let deletes: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "delete-entity")
            .collect();
        assert_eq!(deletes.len(), 1);
        assert_eq!(deletes[0][1], Value::from("book-1"));
        assert_eq!(deletes[0][2], Value::from("books"));
    }

    // ---- Tests: link --------------------------------------------------------

    #[test]
    fn test_link_produces_add_triple_with_ref_attr() {
        let store = users_posts_store();
        let ctx = make_ctx(&store);
        let chunk = tx("users", "user-1").link(val!({"posts": "post-1"}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        // Should have a triple with the ref attr
        let ref_step = add_triples.iter().find(|s| {
            s[2].as_str() == Some("users-posts-ref")
        });
        assert!(
            ref_step.is_some(),
            "should have add-triple with users-posts-ref attr"
        );
        let rs = ref_step.unwrap();
        assert_eq!(rs[1], Value::from("user-1")); // entity
        assert_eq!(rs[3], Value::from("post-1")); // value (target entity)
    }

    // ---- Tests: unlink ------------------------------------------------------

    #[test]
    fn test_unlink_produces_retract_triple() {
        let store = users_posts_store();
        let ctx = make_ctx(&store);
        let chunk = tx("users", "user-1").unlink(val!({"posts": "post-1"}));
        let result = transform(&ctx, &[chunk]);

        let retracts: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "retract-triple")
            .collect();
        assert!(!retracts.is_empty(), "should have retract-triple steps");
        let ref_step = retracts.iter().find(|s| {
            s[2].as_str() == Some("users-posts-ref")
        });
        assert!(ref_step.is_some());
    }

    // ---- Tests: link via reverse attr --------------------------------------

    #[test]
    fn test_link_via_reverse_attr() {
        let store = users_posts_store();
        let ctx = make_ctx(&store);
        // Link from posts side using the reverse label "author"
        let chunk = tx("posts", "post-1").link(val!({"author": "user-1"}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        // The ref attr should be used, with reversed entity/value
        let ref_step = add_triples.iter().find(|s| {
            s[2].as_str() == Some("users-posts-ref")
        });
        assert!(
            ref_step.is_some(),
            "should use users-posts-ref attr via reverse"
        );
        let rs = ref_step.unwrap();
        // When going through reverse, entity=eid_b and value=eid_a
        assert_eq!(rs[1], Value::from("user-1")); // the fwd entity
        assert_eq!(rs[3], Value::from("post-1")); // the rev entity
    }

    // ---- Tests: merge -------------------------------------------------------

    #[test]
    fn test_merge_produces_deep_merge_triples() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let chunk = tx("books", "book-1").merge(val!({"title": "Updated"}));
        let result = transform(&ctx, &[chunk]);

        // Should have an add-triple for id and a deep-merge-triple for title
        let id_step = result.iter().find(|s| {
            step_action(s) == "add-triple" && s[2].as_str() == Some("books-id-attr")
        });
        assert!(id_step.is_some(), "merge should add id triple");

        let merge_steps: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "deep-merge-triple")
            .collect();
        assert!(!merge_steps.is_empty(), "should have deep-merge-triple steps");
        assert_eq!(merge_steps[0][2], Value::from("books-title-attr"));
        assert_eq!(merge_steps[0][3], Value::from("Updated"));
    }

    // ---- Tests: auto-create missing attrs -----------------------------------

    #[test]
    fn test_auto_creates_missing_attrs() {
        // Start with empty store -- update should auto-create attrs
        let store = AttrsStore::new(HashMap::new(), None);
        let ctx = make_ctx(&store);
        let chunk = tx("books", "book-1").update(val!({"title": "Hello"}));
        let result = transform(&ctx, &[chunk]);

        // Should have add-attr steps
        let add_attr_steps: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-attr")
            .collect();
        assert!(
            !add_attr_steps.is_empty(),
            "should auto-create attrs when store is empty"
        );

        // Should create id attr and title attr at minimum
        assert!(
            add_attr_steps.len() >= 2,
            "should create at least id + title attrs, got {}",
            add_attr_steps.len()
        );
    }

    // ---- Tests: auto-create ref attrs for link ---

    #[test]
    fn test_auto_creates_ref_attr_for_link() {
        // Start with just id attrs for users and posts, no ref attr
        let mut attrs = HashMap::new();
        let mut uid = blob_attr("users-id-attr", "users", "id");
        uid.unique = true;
        attrs.insert("users-id-attr".into(), uid);
        let mut pid = blob_attr("posts-id-attr", "posts", "id");
        pid.unique = true;
        attrs.insert("posts-id-attr".into(), pid);

        let store = AttrsStore::new(attrs, None);
        let ctx = make_ctx(&store);
        let chunk = tx("users", "user-1").link(val!({"posts": "post-1"}));
        let result = transform(&ctx, &[chunk]);

        // Should have an add-attr step for the ref attr
        let add_attr_steps: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-attr")
            .collect();
        let ref_attr_step = add_attr_steps.iter().find(|s| {
            s[1]
                .get("value-type")
                .and_then(|v| v.as_str())
                == Some("ref")
        });
        assert!(
            ref_attr_step.is_some(),
            "should auto-create a ref attr for the link"
        );
    }

    // ---- Tests: id is removed from obj before expanding --------------------

    #[test]
    fn test_id_removed_from_obj() {
        let store = books_store();
        let ctx = make_ctx(&store);
        // Include "id" in the update obj -- it should be stripped
        let chunk =
            tx("books", "book-1").update(val!({"id": "book-1", "title": "Hello"}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();

        // The id triple should only appear once (from the expand_update id prepend)
        let id_triples: Vec<_> = add_triples
            .iter()
            .filter(|s| s[2].as_str() == Some("books-id-attr"))
            .collect();
        assert_eq!(
            id_triples.len(),
            1,
            "id should appear exactly once after stripping from obj"
        );
    }

    // ---- Tests: lookup eid --------------------------------------------------

    #[test]
    fn test_update_with_lookup_eid() {
        let store = users_posts_store();
        let ctx = make_ctx(&store);
        let lk = lookup("email", "test@example.com");
        let chunk = tx("users", lk).update(val!({"name": "Test User"}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        assert!(!add_triples.is_empty());

        // The eid in each step should be the resolved lookup [attr_id, value]
        let first = &add_triples[0];
        assert!(
            first[1].is_array(),
            "eid should be resolved lookup array"
        );
        let lookup_arr = first[1].as_array().unwrap();
        assert_eq!(lookup_arr[0], Value::from("users-email-attr"));
        assert_eq!(lookup_arr[1], Value::from("test@example.com"));
    }

    // ---- Tests: multiple chunks ---------------------------------------------

    #[test]
    fn test_multiple_chunks() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let chunk1 = tx("books", "book-1").update(val!({"title": "Book One"}));
        let chunk2 = tx("books", "book-2").update(val!({"title": "Book Two"}));
        let result = transform(&ctx, &[chunk1, chunk2]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        // 2 updates x 2 triples each (id + title) = 4
        assert_eq!(add_triples.len(), 4);
    }

    // ---- Tests: link with array of eids ------------------------------------

    #[test]
    fn test_link_with_array_of_eids() {
        let store = users_posts_store();
        let ctx = make_ctx(&store);
        let chunk = tx("users", "user-1").link(
            val!({"posts": ["post-1", "post-2", "post-3"]}),
        );
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| {
                step_action(s) == "add-triple"
                    && s[2].as_str() == Some("users-posts-ref")
            })
            .collect();
        assert_eq!(
            add_triples.len(),
            3,
            "should create one add-triple per eid in the array"
        );
    }

    // ---- Tests: rewrite_step -----------------------------------------------

    #[test]
    fn test_rewrite_step_replaces_attr_id() {
        let mut id_map = std::collections::HashMap::new();
        id_map.insert("opt-attr-1".to_string(), "server-attr-1".to_string());
        let mapping = AttrMapping {
            attr_id_map: id_map,
            ref_swap_attr_ids: HashSet::new(),
        };

        let step = vec![
            Value::from("add-triple"),
            Value::from("entity-1"),
            Value::from("opt-attr-1"),
            Value::from("value"),
        ];
        let result = rewrite_step(&mapping, &step);
        assert_eq!(result[2], Value::from("server-attr-1"));
    }

    #[test]
    fn test_rewrite_step_swaps_ref_direction() {
        let mut id_map = std::collections::HashMap::new();
        id_map.insert("opt-ref".to_string(), "server-ref".to_string());
        let mut swap = HashSet::new();
        swap.insert("opt-ref".to_string());
        let mapping = AttrMapping {
            attr_id_map: id_map,
            ref_swap_attr_ids: swap,
        };

        let step = vec![
            Value::from("add-triple"),
            Value::from("entity-a"),
            Value::from("opt-ref"),
            Value::from("entity-b"),
        ];
        let result = rewrite_step(&mapping, &step);
        // Entity and value should be swapped
        assert_eq!(result[1], Value::from("entity-b"));
        assert_eq!(result[3], Value::from("entity-a"));
    }

    // ---- Tests: null values stripped from update ----------------------------

    #[test]
    fn test_null_values_stripped_from_update() {
        let mut attrs = HashMap::new();
        let mut id_attr = blob_attr("things-id-attr", "things", "id");
        id_attr.unique = true;
        attrs.insert("things-id-attr".into(), id_attr);
        attrs.insert(
            "things-name-attr".into(),
            blob_attr("things-name-attr", "things", "name"),
        );
        attrs.insert(
            "things-desc-attr".into(),
            blob_attr("things-desc-attr", "things", "desc"),
        );

        let store = AttrsStore::new(attrs, None);
        let ctx = make_ctx(&store);
        // "desc" is null, should be stripped
        let chunk = tx("things", "t-1").update(val!({"name": "hello", "desc": null}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        // Should be id + name only (desc stripped)
        assert_eq!(
            add_triples.len(),
            2,
            "null values should be stripped; expected 2 steps (id + name)"
        );
        let has_desc = add_triples
            .iter()
            .any(|s| s[2].as_str() == Some("things-desc-attr"));
        assert!(!has_desc, "desc should not appear in results");
    }

    // ---- Tests: empty object update -----------------------------------------

    #[test]
    fn test_empty_object_update_still_creates_id() {
        let store = books_store();
        let ctx = make_ctx(&store);
        let chunk = tx("books", "book-1").update(val!({}));
        let result = transform(&ctx, &[chunk]);

        let add_triples: Vec<_> = result
            .iter()
            .filter(|s| step_action(s) == "add-triple")
            .collect();
        // Even with empty obj, should have the id triple
        assert_eq!(add_triples.len(), 1);
        assert_eq!(add_triples[0][2], Value::from("books-id-attr"));
    }
}
