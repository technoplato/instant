//! Integration tests for instaml.rs
//! Ported from: reference/client/packages/core/__tests__/src/instaml.test.ts

mod common;

use instant_core::instaml::{self, TransformCtx};
use instant_core::instatx::{tx, lookup};
use instant_core::utils::id::uuid_v4;
use instant_core::value::Value;
use instant_core::val;
use std::collections::BTreeMap;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn setup() -> instant_core::attrs::AttrsStore {
    common::load_zeneca_attrs()
}

fn zeneca_aid(attrs_store: &instant_core::attrs::AttrsStore) -> std::collections::HashMap<String, String> {
    common::zeneca_attr_to_id(attrs_store)
}

fn obj1(key: &str, value: impl Into<Value>) -> Value {
    let mut m = BTreeMap::new();
    m.insert(key.to_string(), value.into());
    Value::Object(m)
}

// ===========================================================================
// Tests
// ===========================================================================

#[test]
fn simple_update_transform() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).update(val!({"title": "New Title"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let books_title_id = attr_map.get("books/title").expect("books/title attr not found");
    let books_id_id = attr_map.get("books/id").expect("books/id attr not found");

    // Should contain: add-triple for title and add-triple for id
    assert_eq!(result.len(), 2, "Expected 2 tx steps, got {}: {:?}", result.len(), result);

    // Check that the title step exists
    let has_title_step = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[1].as_str() == Some(test_id.as_str())
            && step[2].as_str() == Some(books_title_id.as_str())
            && step[3].as_str() == Some("New Title")
    });
    assert!(has_title_step, "Should have add-triple for title");

    // Check that the id step exists
    let has_id_step = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[1].as_str() == Some(test_id.as_str())
            && step[2].as_str() == Some(books_id_id.as_str())
            && step[3].as_str() == Some(test_id.as_str())
    });
    assert!(has_id_step, "Should have add-triple for id");
}

#[test]
fn undefined_is_ignored_in_update() {
    // In Rust, we use null to represent undefined. The transform should skip null values.
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    let ops = tx("users", test_id.as_str()).update(val!({"handle": "bobby", "fullName": null}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let users_handle_id = attr_map.get("users/handle").expect("users/handle attr not found");
    let users_id_id = attr_map.get("users/id").expect("users/id attr not found");

    // Should have 2 steps: handle and id (fullName=null should be skipped)
    assert_eq!(result.len(), 2, "Expected 2 tx steps (fullName=null skipped), got {}", result.len());

    let has_handle = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(users_handle_id.as_str())
            && step[3].as_str() == Some("bobby")
    });
    assert!(has_handle, "Should have add-triple for handle");

    let has_id = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(users_id_id.as_str())
    });
    assert!(has_id, "Should have add-triple for id");
}

#[test]
fn ignores_id_attrs() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    // Including "id" in the args -- it should be ignored (not create a separate add-triple for "id": "ploop")
    let ops = tx("books", test_id.as_str()).update(val!({"title": "New Title", "id": "ploop"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let books_title_id = attr_map.get("books/title").expect("books/title attr not found");
    let books_id_id = attr_map.get("books/id").expect("books/id attr not found");

    assert_eq!(result.len(), 2, "Expected 2 tx steps, got {}", result.len());

    // id triple should use the entity's real id, not "ploop"
    let has_id_step = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(books_id_id.as_str())
            && step[3].as_str() == Some(test_id.as_str())
    });
    assert!(has_id_step, "id triple should use entity's real id, not 'ploop'");

    let has_title_step = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(books_title_id.as_str())
            && step[3].as_str() == Some("New Title")
    });
    assert!(has_title_step, "Should have add-triple for title");
}

#[test]
fn optimistically_adds_attrs_if_they_dont_exist() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).update(val!({"newAttr": "New Title"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have 3 steps: add-attr for newAttr, add-triple for newAttr value, add-triple for id
    assert_eq!(result.len(), 3, "Expected 3 tx steps (add-attr + 2 add-triple), got {}: {:?}", result.len(), result);

    // Check for add-attr step
    let has_add_attr = result.iter().any(|step| {
        step.len() >= 2 && step[0].as_str() == Some("add-attr")
    });
    assert!(has_add_attr, "Should have an add-attr step for newAttr");

    // Check the add-attr details
    let add_attr_step = result.iter().find(|step| step[0].as_str() == Some("add-attr")).unwrap();
    let attr_def = &add_attr_step[1];
    assert_eq!(attr_def.get("cardinality").and_then(|v| v.as_str()), Some("one"));
    assert_eq!(attr_def.get("value-type").and_then(|v| v.as_str()), Some("blob"));
    assert_eq!(attr_def.get("isUnsynced").and_then(|v| v.as_bool()), Some(true));

    // Check forward-identity contains correct etype and label
    let fwd_ident = attr_def.get("forward-identity").and_then(|v| v.as_array()).unwrap();
    assert_eq!(fwd_ident[1].as_str(), Some("books"));
    assert_eq!(fwd_ident[2].as_str(), Some("newAttr"));
}

#[test]
fn lookup_resolves_attr_ids() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);

    let ops = tx("users", lookup("email", "stopa@instantdb.com"))
        .update(val!({"handle": "stopa"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let users_email_id = attr_map.get("users/email").expect("users/email attr not found");
    let users_handle_id = attr_map.get("users/handle").expect("users/handle attr not found");
    let users_id_id = attr_map.get("users/id").expect("users/id attr not found");

    // Should have 2 steps: add-triple for handle and add-triple for id
    assert_eq!(result.len(), 2, "Expected 2 tx steps, got {}: {:?}", result.len(), result);

    // The entity id should be a lookup array [email_attr_id, "stopa@instantdb.com"]
    let has_handle_step = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(users_handle_id.as_str())
            && step[3].as_str() == Some("stopa")
    });
    assert!(has_handle_step, "Should have add-triple for handle with lookup eid");

    // Check the eid is a lookup array
    let handle_step = result.iter().find(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[2].as_str() == Some(users_handle_id.as_str())
    }).expect("handle step not found");

    let eid = &handle_step[1];
    assert!(eid.is_array(), "Entity ID should be a lookup array, got: {:?}", eid);
    let eid_arr = eid.as_array().unwrap();
    assert_eq!(eid_arr[0].as_str(), Some(users_email_id.as_str()));
    assert_eq!(eid_arr[1].as_str(), Some("stopa@instantdb.com"));
}

#[test]
fn lookup_creates_unique_attrs_for_custom_lookups() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);

    let ops = tx("users", lookup("newAttr", "newAttrValue"))
        .update(val!({"handle": "stopa"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have add-attr for the new unique attr, plus add-triple steps
    let has_add_attr = result.iter().any(|step| {
        step.len() >= 2 && step[0].as_str() == Some("add-attr")
    });
    assert!(has_add_attr, "Should create a new attr for the lookup");

    // The new attr should be unique and indexed
    let add_attr_step = result.iter().find(|step| step[0].as_str() == Some("add-attr")).unwrap();
    let attr_def = &add_attr_step[1];
    assert_eq!(attr_def.get("unique?").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(attr_def.get("index?").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(attr_def.get("isUnsynced").and_then(|v| v.as_bool()), Some(true));

    let fwd_ident = attr_def.get("forward-identity").and_then(|v| v.as_array()).unwrap();
    assert_eq!(fwd_ident[1].as_str(), Some("users"));
    assert_eq!(fwd_ident[2].as_str(), Some("newAttr"));
}

#[test]
fn create_operation() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).create(val!({"title": "Created Book"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have add-triple steps with create mode
    assert!(result.len() >= 2, "Should have at least 2 steps (title + id)");

    let has_title = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[3].as_str() == Some("Created Book")
    });
    assert!(has_title, "Should have add-triple for title");
}

#[test]
fn delete_operation() {
    let attrs_store = setup();
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).delete();
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have a delete-entity step
    let has_delete = result.iter().any(|step| {
        step.len() >= 1 && step[0].as_str() == Some("delete-entity")
    });
    assert!(has_delete, "Should have a delete-entity step");
}

#[test]
fn link_operation() {
    let attrs_store = setup();
    let user_id = uuid_v4();
    let bookshelf_id = uuid_v4();

    let ops = tx("users", user_id.as_str())
        .update(val!({"handle": "test"}))
        .link(obj1("bookshelves", bookshelf_id.as_str()));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have add-triple steps for the link
    let has_link_triple = result.iter().any(|step| {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            // The link triple will have the bookshelf_id as the value (or entity depending on direction)
    });
    assert!(has_link_triple, "Should have add-triple for the link");
}

#[test]
fn merge_operation() {
    let attrs_store = setup();
    let test_id = uuid_v4();

    let ops = tx("books", test_id.as_str()).merge(val!({"metadata": {"key": "value"}}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    // Should have deep-merge-triple step(s)
    let has_merge = result.iter().any(|step| {
        step.len() >= 1 && step[0].as_str() == Some("deep-merge-triple")
    });
    assert!(has_merge, "Should have a deep-merge-triple step");
}

// ===========================================================================
// Tests ported from JS: lookup in link values, ref lookups, mode, validation
// ===========================================================================

/// Helper: create a minimal InstantDBAttr for testing.
fn make_blob_attr(
    id: &str,
    etype: &str,
    label: &str,
    unique: bool,
    index: bool,
) -> instant_core::attrs::InstantDBAttr {
    instant_core::attrs::InstantDBAttr {
        id: id.to_string(),
        value_type: "blob".to_string(),
        cardinality: "one".to_string(),
        forward_identity: (uuid_v4(), etype.to_string(), label.to_string()),
        reverse_identity: None,
        unique,
        index,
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

/// Helper: create a ref attr for testing.
fn make_ref_attr(
    id: &str,
    fwd_etype: &str,
    fwd_label: &str,
    rev_etype: &str,
    rev_label: &str,
    unique: bool,
    index: bool,
) -> instant_core::attrs::InstantDBAttr {
    instant_core::attrs::InstantDBAttr {
        id: id.to_string(),
        value_type: "ref".to_string(),
        cardinality: "one".to_string(),
        forward_identity: (uuid_v4(), fwd_etype.to_string(), fwd_label.to_string()),
        reverse_identity: Some((uuid_v4(), rev_etype.to_string(), rev_label.to_string())),
        unique,
        index,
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

/// Helper: count steps of a certain action type.
fn count_action(result: &[Vec<Value>], action: &str) -> usize {
    result.iter().filter(|s| s[0].as_str() == Some(action)).count()
}

/// Helper: get all add-attr steps from a result.
fn get_add_attr_steps(result: &[Vec<Value>]) -> Vec<&Vec<Value>> {
    result.iter().filter(|s| s[0].as_str() == Some("add-attr")).collect()
}

/// Helper: check if any add-attr step has a given forward-identity (etype, label).
fn has_add_attr_fwd(result: &[Vec<Value>], etype: &str, label: &str) -> bool {
    get_add_attr_steps(result).iter().any(|step| {
        let attr_def = &step[1];
        let fwd = attr_def.get("forward-identity").and_then(|v| v.as_array());
        if let Some(fwd) = fwd {
            fwd[1].as_str() == Some(etype) && fwd[2].as_str() == Some(label)
        } else {
            false
        }
    })
}

/// Helper: check if any add-attr step has a given reverse-identity (etype, label).
fn has_add_attr_rev(result: &[Vec<Value>], etype: &str, label: &str) -> bool {
    get_add_attr_steps(result).iter().any(|step| {
        let attr_def = &step[1];
        let rev = attr_def.get("reverse-identity").and_then(|v| v.as_array());
        if let Some(rev) = rev {
            rev[1].as_str() == Some(etype) && rev[2].as_str() == Some(label)
        } else {
            false
        }
    })
}

/// Helper: check if any add-attr step has a given value-type.
fn has_add_attr_with_value_type(result: &[Vec<Value>], vtype: &str, etype: &str, label: &str) -> bool {
    get_add_attr_steps(result).iter().any(|step| {
        let attr_def = &step[1];
        let fwd = attr_def.get("forward-identity").and_then(|v| v.as_array());
        let vt = attr_def.get("value-type").and_then(|v| v.as_str());
        if let (Some(fwd), Some(vt)) = (fwd, vt) {
            vt == vtype && fwd[1].as_str() == Some(etype) && fwd[2].as_str() == Some(label)
        } else {
            false
        }
    })
}

// ---------------------------------------------------------------------------
// 1. lookup creates unique attrs for lookups in link values
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_attrs_for_lookups_in_link_values() {
    // JS: tx.users[uid].update({}).link({ posts: lookup('slug', 'life-is-good') })
    // with empty attrs store
    let uid = uuid_v4();
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("posts", lookup("slug", "life-is-good")));
    let result = instaml::transform(&ctx, &[ops]);

    // Should create: ref attr (users.posts / posts.users), blob attr (posts.slug), blob attr (users.id)
    let add_attrs = get_add_attr_steps(&result);

    // Ref attr for users.posts -> posts.users
    assert!(
        has_add_attr_with_value_type(&result, "ref", "users", "posts"),
        "Should create ref attr for users.posts"
    );
    assert!(
        has_add_attr_rev(&result, "posts", "users"),
        "Ref attr should have reverse-identity posts.users"
    );

    // Blob attr for posts.slug (unique, indexed)
    assert!(
        has_add_attr_fwd(&result, "posts", "slug"),
        "Should create blob attr for posts.slug"
    );
    let slug_attr = add_attrs.iter().find(|s| {
        let fwd = s[1].get("forward-identity").and_then(|v| v.as_array());
        fwd.map_or(false, |f| f[1].as_str() == Some("posts") && f[2].as_str() == Some("slug"))
    }).expect("slug add-attr step should exist");
    assert_eq!(
        slug_attr[1].get("unique?").and_then(|v| v.as_bool()),
        Some(true),
        "posts.slug should be unique"
    );
    assert_eq!(
        slug_attr[1].get("index?").and_then(|v| v.as_bool()),
        Some(true),
        "posts.slug should be indexed"
    );

    // Blob attr for users.id (unique)
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create blob attr for users.id"
    );

    // Should have add-triple for id and for the link
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 2, "Should have 2 add-triple steps (id + link), got {:?}", add_triples);

    // The id triple
    let has_id_triple = add_triples.iter().any(|s| {
        s[1].as_str() == Some(uid.as_str()) && s[3].as_str() == Some(uid.as_str())
    });
    assert!(has_id_triple, "Should have id triple for uid");

    // The link triple: value should be a lookup array [slug_attr_id, "life-is-good"]
    let link_triple = add_triples.iter().find(|s| {
        s[1].as_str() == Some(uid.as_str()) && s[3].is_array()
    });
    assert!(link_triple.is_some(), "Should have link triple with lookup value");
    let link_val = link_triple.expect("link triple should exist")[3].as_array().expect("link value should be array");
    assert_eq!(link_val[1].as_str(), Some("life-is-good"), "Lookup value should be 'life-is-good'");
}

// ---------------------------------------------------------------------------
// 2. lookup creates unique attrs for lookups in link values with arrays
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_attrs_for_lookups_in_link_values_with_arrays() {
    // JS: tx.users[uid].update({}).link({
    //   posts: [lookup('slug', 'life-is-good'), lookup('slug', 'check-this-out')]
    // })
    let uid = uuid_v4();
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    // Build the link value as an array of two lookups
    let lookup1 = lookup("slug", "life-is-good");
    let lookup2 = lookup("slug", "check-this-out");
    let link_val = Value::Array(vec![lookup1, lookup2]);
    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("posts", link_val));
    let result = instaml::transform(&ctx, &[ops]);

    // Should create same attrs as single lookup case
    assert!(
        has_add_attr_with_value_type(&result, "ref", "users", "posts"),
        "Should create ref attr for users.posts"
    );
    assert!(
        has_add_attr_fwd(&result, "posts", "slug"),
        "Should create blob attr for posts.slug"
    );
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create blob attr for users.id"
    );

    // Should have 3 add-triples: id + 2 link triples
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 3, "Should have 3 add-triple steps (id + 2 links), got {}", add_triples.len());

    // Both link triples should be lookups
    let link_triples: Vec<_> = add_triples.iter().filter(|s| s[3].is_array()).collect();
    assert_eq!(link_triples.len(), 2, "Should have 2 link triples with lookup values");
}

// ---------------------------------------------------------------------------
// 3. lookup creates unique attrs when fwd ident exists
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_attrs_when_fwd_ident_exists() {
    // When the forward ref attr (users.posts -> posts.users) already exists,
    // we should NOT create the ref attr again, but still create posts.slug and users.id.
    let uid = uuid_v4();
    let ref_attr_id = uuid_v4();

    let existing_ref = make_ref_attr(
        ref_attr_id.as_str(),
        "users", "posts",
        "posts", "users",
        true, true,
    );

    let mut attrs = std::collections::HashMap::new();
    attrs.insert(ref_attr_id.clone(), existing_ref);
    let store = instant_core::attrs::AttrsStore::new(attrs, None);
    let ctx = TransformCtx {
        attrs_store: &store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("posts", lookup("slug", "life-is-good")));
    let result = instaml::transform(&ctx, &[ops]);

    // Should NOT create ref attr (it exists already)
    assert!(
        !has_add_attr_with_value_type(&result, "ref", "users", "posts"),
        "Should NOT create ref attr for users.posts (already exists)"
    );

    // Should create posts.slug and users.id attrs
    assert!(
        has_add_attr_fwd(&result, "posts", "slug"),
        "Should create blob attr for posts.slug"
    );
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create blob attr for users.id"
    );

    // Should have add-triple steps
    let add_triples = count_action(&result, "add-triple");
    assert_eq!(add_triples, 2, "Should have 2 add-triple steps (id + link)");
}

// ---------------------------------------------------------------------------
// 4. lookup creates unique attrs when rev ident exists
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_attrs_when_rev_ident_exists() {
    // The ref attr exists but with reversed direction: fwd=posts.users, rev=users.posts
    // The link is on users.posts, which matches the reverse side.
    let uid = uuid_v4();
    let ref_attr_id = uuid_v4();

    let existing_ref = make_ref_attr(
        ref_attr_id.as_str(),
        "posts", "users",   // forward is posts.users
        "users", "posts",   // reverse is users.posts
        true, true,
    );

    let mut attrs = std::collections::HashMap::new();
    attrs.insert(ref_attr_id.clone(), existing_ref);
    let store = instant_core::attrs::AttrsStore::new(attrs, None);
    let ctx = TransformCtx {
        attrs_store: &store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("posts", lookup("slug", "life-is-good")));
    let result = instaml::transform(&ctx, &[ops]);

    // Should NOT create ref attr (the reverse ident already exists)
    let ref_add_attrs: Vec<_> = get_add_attr_steps(&result).iter().filter(|s| {
        s[1].get("value-type").and_then(|v| v.as_str()) == Some("ref")
    }).cloned().collect();
    assert!(
        ref_add_attrs.is_empty(),
        "Should NOT create any new ref attr (reverse exists)"
    );

    // Should create posts.slug and users.id
    assert!(
        has_add_attr_fwd(&result, "posts", "slug"),
        "Should create blob attr for posts.slug"
    );
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create blob attr for users.id"
    );
}

// ---------------------------------------------------------------------------
// 5. lookup doesnt override attrs for lookups in link values
// ---------------------------------------------------------------------------

#[test]
fn lookup_doesnt_override_attrs_for_lookups_in_link_values() {
    // All 3 attrs already exist: ref (users.posts), users.id, posts.slug
    // Should produce zero add-attr steps and just the triples.
    let uid = uuid_v4();
    let ref_attr_id = uuid_v4();
    let user_id_attr_id = uuid_v4();
    let posts_slug_attr_id = uuid_v4();

    let mut attrs = std::collections::HashMap::new();
    attrs.insert(
        ref_attr_id.clone(),
        make_ref_attr(ref_attr_id.as_str(), "users", "posts", "posts", "users", true, true),
    );
    attrs.insert(
        user_id_attr_id.clone(),
        make_blob_attr(user_id_attr_id.as_str(), "users", "id", true, false),
    );
    attrs.insert(
        posts_slug_attr_id.clone(),
        make_blob_attr(posts_slug_attr_id.as_str(), "posts", "slug", true, true),
    );

    let store = instant_core::attrs::AttrsStore::new(attrs, None);
    let ctx = TransformCtx {
        attrs_store: &store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("posts", lookup("slug", "life-is-good")));
    let result = instaml::transform(&ctx, &[ops]);

    // Should have ZERO add-attr steps -- all attrs exist
    let add_attrs = count_action(&result, "add-attr");
    assert_eq!(add_attrs, 0, "Should not create any new attrs when all exist, got {}", add_attrs);

    // Should have 2 add-triple steps: id + link
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 2, "Should have 2 add-triple steps");

    // Check id triple
    let has_id = add_triples.iter().any(|s| {
        s[1].as_str() == Some(uid.as_str())
            && s[2].as_str() == Some(user_id_attr_id.as_str())
            && s[3].as_str() == Some(uid.as_str())
    });
    assert!(has_id, "Should have id triple");

    // Check link triple
    let has_link = add_triples.iter().any(|s| {
        s[1].as_str() == Some(uid.as_str())
            && s[2].as_str() == Some(ref_attr_id.as_str())
    });
    assert!(has_link, "Should have link triple with ref attr");

    // The link value should be a lookup [posts_slug_attr_id, "life-is-good"]
    let link_step = add_triples.iter().find(|s| {
        s[2].as_str() == Some(ref_attr_id.as_str())
    }).expect("link step should exist");
    let link_val = link_step[3].as_array().expect("link value should be a lookup array");
    assert_eq!(link_val[0].as_str(), Some(posts_slug_attr_id.as_str()));
    assert_eq!(link_val[1].as_str(), Some("life-is-good"));
}

// ---------------------------------------------------------------------------
// 6. lookup creates unique ref attrs for ref lookup
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_ref_attrs_for_ref_lookup() {
    // JS: [tx.users[uid].update({}), tx.user_prefs[lookup('users.id', uid)].update({})]
    // With empty store, should create: users.id, user_prefs.id, and a ref attr user_prefs.users
    let uid = uuid_v4();
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    let ops1 = tx("users", uid.as_str()).update(val!({}));
    let ops2 = tx("user_prefs", lookup("users.id", uid.as_str())).update(val!({}));
    let result = instaml::transform(&ctx, &[ops1, ops2]);

    let add_attrs = get_add_attr_steps(&result);

    // Should create: users.id, user_prefs.id, and ref attr user_prefs.users
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create users.id attr"
    );
    assert!(
        has_add_attr_fwd(&result, "user_prefs", "id"),
        "Should create user_prefs.id attr"
    );

    // Ref attr: forward = user_prefs.users, reverse = users.user_prefs
    assert!(
        has_add_attr_with_value_type(&result, "ref", "user_prefs", "users"),
        "Should create ref attr with fwd user_prefs.users"
    );

    // Should have 2 add-triple steps: users id + user_prefs id (both as lookups)
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 2, "Should have 2 add-triple steps, got {}: {:?}", add_triples.len(), add_triples);
}

// ---------------------------------------------------------------------------
// 7. lookup creates unique ref attrs for ref lookup in link value
// ---------------------------------------------------------------------------

#[test]
fn lookup_creates_unique_ref_attrs_for_ref_lookup_in_link_value() {
    // JS: tx.users[uid].update({}).link({ user_prefs: lookup('users.id', uid) })
    let uid = uuid_v4();
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", uid.as_str())
        .update(val!({}))
        .link(obj1("user_prefs", lookup("users.id", uid.as_str())));
    let result = instaml::transform(&ctx, &[ops]);

    // Should create: ref attr users.user_prefs, blob attr users.id
    assert!(
        has_add_attr_with_value_type(&result, "ref", "users", "user_prefs"),
        "Should create ref attr for users.user_prefs"
    );
    assert!(
        has_add_attr_fwd(&result, "users", "id"),
        "Should create users.id attr"
    );

    // Should have add-triple steps: id + link
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 2, "Should have 2 add-triple steps, got {}", add_triples.len());
}

// ---------------------------------------------------------------------------
// 8. lookups create entities from links
// ---------------------------------------------------------------------------

#[test]
fn lookups_create_entities_from_links() {
    // JS: tx.users[lookup('handle', 'bobby_newuser')].link({ bookshelves: bookshelfId })
    // Using zeneca store (has users/handle attr already)
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let bookshelf_id = uuid_v4();

    let ops = tx("users", lookup("handle", "bobby_newuser"))
        .link(obj1("bookshelves", bookshelf_id.as_str()));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let users_handle_id = attr_map.get("users/handle").expect("users/handle attr");
    let users_id_id = attr_map.get("users/id").expect("users/id attr");
    let users_bookshelves_id = attr_map.get("users/bookshelves").expect("users/bookshelves attr");

    // Expected lookup: [users/handle attr id, "bobby_newuser"]
    let expected_lookup = Value::Array(vec![
        Value::from(users_handle_id.as_str()),
        Value::from("bobby_newuser"),
    ]);

    // Should have 2 add-triple steps: id triple + link triple
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert_eq!(add_triples.len(), 2, "Should have 2 add-triple steps, got {}: {:?}", add_triples.len(), add_triples);

    // id triple: [add-triple, lookup, users/id attr, lookup]
    let has_id = add_triples.iter().any(|s| {
        s[1] == expected_lookup
            && s[2].as_str() == Some(users_id_id.as_str())
            && s[3] == expected_lookup
    });
    assert!(has_id, "Should have id triple with lookup entity");

    // link triple: [add-triple, lookup, users/bookshelves attr, bookshelf_id]
    let has_link = add_triples.iter().any(|s| {
        s[1] == expected_lookup
            && s[2].as_str() == Some(users_bookshelves_id.as_str())
            && s[3].as_str() == Some(bookshelf_id.as_str())
    });
    assert!(has_link, "Should have link triple with lookup entity");
}

// ---------------------------------------------------------------------------
// 9. lookups create entities from unlinks
// ---------------------------------------------------------------------------

#[test]
fn lookups_create_entities_from_unlinks() {
    // JS: tx.users[lookup('handle', 'bobby_newuser')].unlink({ bookshelves: bookshelfId })
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let bookshelf_id = uuid_v4();

    let ops = tx("users", lookup("handle", "bobby_newuser"))
        .unlink(obj1("bookshelves", bookshelf_id.as_str()));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let result = instaml::transform(&ctx, &[ops]);

    let users_handle_id = attr_map.get("users/handle").expect("users/handle attr");
    let users_id_id = attr_map.get("users/id").expect("users/id attr");
    let users_bookshelves_id = attr_map.get("users/bookshelves").expect("users/bookshelves attr");

    let expected_lookup = Value::Array(vec![
        Value::from(users_handle_id.as_str()),
        Value::from("bobby_newuser"),
    ]);

    // Should have id add-triple + retract-triple for unlink
    let has_id = result.iter().any(|s| {
        s[0].as_str() == Some("add-triple")
            && s[1] == expected_lookup
            && s[2].as_str() == Some(users_id_id.as_str())
            && s[3] == expected_lookup
    });
    assert!(has_id, "Should have id add-triple with lookup entity");

    let has_retract = result.iter().any(|s| {
        s[0].as_str() == Some("retract-triple")
            && s[1] == expected_lookup
            && s[2].as_str() == Some(users_bookshelves_id.as_str())
            && s[3].as_str() == Some(bookshelf_id.as_str())
    });
    assert!(has_retract, "Should have retract-triple for the unlink");
}

// ---------------------------------------------------------------------------
// 10. mode: update (upsert:false omits id triple)
// ---------------------------------------------------------------------------

#[test]
fn mode_update() {
    let attrs_store = setup();
    let attr_map = zeneca_aid(&attrs_store);
    let store = common::load_zeneca_store(&attrs_store);

    // Part 1: new entity (not in store) => no mode opts on steps
    let new_id = uuid_v4();
    let ops = tx("users", new_id.as_str()).update(val!({"handle": "test"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: Some(&[Some(&store)]),
    };
    let result = instaml::transform(&ctx, &[ops]);
    for step in &result {
        // Steps should have no 5th element (no opts) for a new entity
        assert!(
            step.len() <= 4 || step[4].is_null(),
            "New entity steps should have no mode opts, got {:?}",
            step
        );
    }

    // Part 2: existing entity by id => mode: update
    let existing_id = "ce942051-2d74-404a-9c7d-4aa3f2d54ae4";
    let ops = tx("users", existing_id).update(val!({"handle": "joe2"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: Some(&[Some(&store)]),
    };
    let result = instaml::transform(&ctx, &[ops]);
    for step in &result {
        assert!(
            step.len() >= 5,
            "Existing entity steps should have mode opts"
        );
        assert_eq!(
            step[4].get("mode").and_then(|v| v.as_str()),
            Some("update"),
            "Should have mode=update for existing entity"
        );
    }

    // Part 3: existing entity by lookup => mode: update
    let ops = tx("users", lookup("email", "stopa@instantdb.com"))
        .update(val!({"handle": "stopa2"}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: Some(&[Some(&store)]),
    };
    let result = instaml::transform(&ctx, &[ops]);
    for step in &result {
        assert!(
            step.len() >= 5,
            "Lookup existing entity steps should have mode opts"
        );
        assert_eq!(
            step[4].get("mode").and_then(|v| v.as_str()),
            Some("update"),
            "Should have mode=update for existing lookup entity"
        );
    }

    // Part 4: forced upsert:false => mode: update even for new entity
    let ops = tx("users", new_id.as_str())
        .update_with_opts(val!({"handle": "test"}), val!({"upsert": false}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: Some(&[Some(&store)]),
    };
    let result = instaml::transform(&ctx, &[ops]);
    for step in &result {
        assert!(
            step.len() >= 5,
            "upsert:false steps should have mode opts"
        );
        assert_eq!(
            step[4].get("mode").and_then(|v| v.as_str()),
            Some("update"),
            "Should have mode=update when upsert=false"
        );
    }

    // Part 5: forced upsert:true => no mode opts even for existing entity
    let ops = tx("users", existing_id)
        .update_with_opts(val!({"handle": "test"}), val!({"upsert": true}));
    let ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: Some(&[Some(&store)]),
    };
    let result = instaml::transform(&ctx, &[ops]);
    for step in &result {
        assert!(
            step.len() <= 4 || step[4].is_null(),
            "upsert:true steps should have no mode opts, got {:?}",
            step
        );
    }
}

// ---------------------------------------------------------------------------
// 11. it throws if you use an invalid link attr (period in lookup on wrong etype)
// ---------------------------------------------------------------------------

#[test]
fn it_throws_if_you_use_an_invalid_link_attr() {
    // JS: lookup('user_pref.email', 'test@example.com') on users etype
    // 'user_pref.email' is treated as a ref lookup, which requires <refLabel>.id format
    // 'user_pref.email' has ".email" not ".id", so it should error.
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let ops = tx("users", lookup("user_pref.email", "test@example.com"))
            .update(val!({"a": 1}));
        instaml::transform(&ctx, &[ops]);
    }));

    assert!(result.is_err(), "Should panic/error for invalid ref lookup attr 'user_pref.email'");
}

// ---------------------------------------------------------------------------
// 12. it doesn't throw if you have a period in your attr (attr.with.dot exists)
// ---------------------------------------------------------------------------

#[test]
fn it_doesnt_throw_if_you_have_a_period_in_your_attr() {
    // If an attr named "attr.with.dot" exists in the store, using it as a lookup
    // should NOT be treated as a ref lookup -- it should resolve to the blob attr.
    let aid = uuid_v4();
    let iid = uuid_v4();
    let pid = uuid_v4();

    let mut attrs = std::collections::HashMap::new();
    attrs.insert(
        aid.clone(),
        make_blob_attr(aid.as_str(), "users", "attr.with.dot", true, true),
    );
    attrs.insert(
        iid.clone(),
        make_blob_attr(iid.as_str(), "users", "id", false, true),
    );
    attrs.insert(
        pid.clone(),
        make_blob_attr(pid.as_str(), "users", "a", false, false),
    );

    let store = instant_core::attrs::AttrsStore::new(attrs, None);
    let ctx = TransformCtx {
        attrs_store: &store,
        schema: None,
        stores: None,
    };

    let ops = tx("users", lookup("attr.with.dot", "value"))
        .update(val!({"a": 1}));

    // Should NOT panic
    let result = instaml::transform(&ctx, &[ops]);

    // Should produce add-triple steps with lookup [aid, "value"] as entity
    let add_triples: Vec<_> = result.iter().filter(|s| s[0].as_str() == Some("add-triple")).collect();
    assert!(add_triples.len() >= 2, "Should have at least 2 add-triple steps");

    // Check that entity is a lookup array
    let expected_lookup = Value::Array(vec![
        Value::from(aid.as_str()),
        Value::from("value"),
    ]);
    let has_id = add_triples.iter().any(|s| {
        s[1] == expected_lookup
            && s[2].as_str() == Some(iid.as_str())
            && s[3] == expected_lookup
    });
    assert!(has_id, "Should have id triple with lookup for attr.with.dot");

    let has_a = add_triples.iter().any(|s| {
        s[1] == expected_lookup
            && s[2].as_str() == Some(pid.as_str())
    });
    assert!(has_a, "Should have add-triple for attr 'a'");
}

// ---------------------------------------------------------------------------
// 13. it doesn't create duplicate ref attrs
// ---------------------------------------------------------------------------

#[test]
fn it_doesnt_create_duplicate_ref_attrs() {
    // JS: two ops that both want the same ref (nsA.nsB / nsB.nsA):
    //   tx.nsA[aid].update({}).link({ nsB: bid })
    //   tx.nsB[bid].update({}).link({ nsA: aid })
    // Should only create ONE ref attr, not two.
    let aid = uuid_v4();
    let bid = uuid_v4();
    let empty_store = instant_core::attrs::AttrsStore::new(std::collections::HashMap::new(), None);
    let ctx = TransformCtx {
        attrs_store: &empty_store,
        schema: None,
        stores: None,
    };

    let ops1 = tx("nsA", aid.as_str())
        .update(val!({}))
        .link(obj1("nsB", bid.as_str()));
    let ops2 = tx("nsB", bid.as_str())
        .update(val!({}))
        .link(obj1("nsA", aid.as_str()));
    let result = instaml::transform(&ctx, &[ops1, ops2]);

    // Count ref add-attr steps
    let ref_add_attrs: Vec<_> = get_add_attr_steps(&result).iter().filter(|s| {
        s[1].get("value-type").and_then(|v| v.as_str()) == Some("ref")
    }).cloned().collect();

    // Should have exactly 1 ref attr (not duplicated)
    assert_eq!(
        ref_add_attrs.len(),
        1,
        "Should create exactly 1 ref attr (not duplicated), got {}: {:?}",
        ref_add_attrs.len(),
        ref_add_attrs
    );

    // Should have 2 blob add-attr steps (nsA.id + nsB.id)
    let blob_add_attrs: Vec<_> = get_add_attr_steps(&result).iter().filter(|s| {
        s[1].get("value-type").and_then(|v| v.as_str()) == Some("blob")
    }).cloned().collect();
    assert_eq!(blob_add_attrs.len(), 2, "Should have 2 blob attrs (nsA.id + nsB.id)");

    // Should have 4 add-triple steps: nsA id, nsA link, nsB id, nsB link
    let add_triples = count_action(&result, "add-triple");
    assert_eq!(add_triples, 4, "Should have 4 add-triple steps, got {}", add_triples);
}
