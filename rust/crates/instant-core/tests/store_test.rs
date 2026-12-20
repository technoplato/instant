//! ┌─────────────────────────────────────────────────────┐
//! │  STORE INTEGRATION TESTS                            │
//! │  Triple store operations ported from JS SDK         │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  Triples ──► EAV/AEV/VAE indexes ──► Query          │
//! │     ↕                                               │
//! │  Transact (add/retract/merge/cascade)               │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Integration tests exercise the full store     │
//! │  lifecycle — create, query, transact, serialize —   │
//! │  complementing unit tests in store.rs.              │
//! │                                                     │
//! │  TESTED BY: self (17 tests)                         │
//! │  UPSTREAM: store.test.ts                            │
//! │  EDGE CASES: cascade deletes, deep merge,           │
//! │  reverse links, date conversion, v0 restore         │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/store_test.rs          │
//! └─────────────────────────────────────────────────────┘
//!
//! Integration tests for store.rs
//! Ported from: reference/client/packages/core/__tests__/src/store.test.ts

mod common;

use instant_core::attrs::AttrsStore;
use instant_core::datalog::{self, DatalogQuery};
use instant_core::instaml::{self, TransformCtx};
use instant_core::instaql::{self, QueryCtx, QueryResult};
use instant_core::instatx::tx;
use instant_core::schema::{
    self, EntityDef, LinkDef, LinkSide, create_link_index,
};
use instant_core::store::{
    transact, create_store, store_to_json, store_from_json, all_map_values,
    TransactResult,
};
use instant_core::utils::id::uuid_v4;
use instant_core::value::Value;
use instant_core::val;
use std::collections::{BTreeMap, HashMap};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn setup() -> (instant_core::store::Store, instant_core::attrs::AttrsStore) {
    let attrs_store = common::load_zeneca_attrs();
    let store = common::load_zeneca_store(&attrs_store);
    (store, attrs_store)
}

/// Build a single-key object Value: { key: value }
fn obj1(key: &str, value: impl Into<Value>) -> Value {
    let mut m = BTreeMap::new();
    m.insert(key.to_string(), value.into());
    Value::Object(m)
}

/// Build a two-key object Value
fn obj2(k1: &str, v1: impl Into<Value>, k2: &str, v2: impl Into<Value>) -> Value {
    let mut m = BTreeMap::new();
    m.insert(k1.to_string(), v1.into());
    m.insert(k2.to_string(), v2.into());
    Value::Object(m)
}

fn query_ctx(ctx: &TransactResult, q: Value) -> QueryResult {
    let mut qctx = QueryCtx {
        store: instant_core::store::Store {
            eav: ctx.store.eav.clone(),
            aev: ctx.store.aev.clone(),
            vae: ctx.store.vae.clone(),
            cardinality_inference: ctx.store.cardinality_inference,
            use_date_objects: ctx.store.use_date_objects,
        },
        attrs_store: ctx.attrs_store.clone(),
        page_info: None,
    };
    let result = instaql::query(&mut qctx, &q);
    common::assert_compact_answers_the_same(&ctx.store, &ctx.attrs_store, &q, None, &result);
    result
}

fn query_store(store: &instant_core::store::Store, attrs_store: &instant_core::attrs::AttrsStore, q: Value) -> QueryResult {
    let mut qctx = QueryCtx {
        store: instant_core::store::Store {
            eav: store.eav.clone(),
            aev: store.aev.clone(),
            vae: store.vae.clone(),
            cardinality_inference: store.cardinality_inference,
            use_date_objects: store.use_date_objects,
        },
        attrs_store: attrs_store.clone(),
        page_info: None,
    };
    let result = instaql::query(&mut qctx, &q);
    common::assert_compact_answers_the_same(store, attrs_store, &q, None, &result);
    result
}

fn extract_handles(result: &QueryResult) -> Vec<String> {
    let users = result.data.get("users").and_then(|v| v.as_array());
    match users {
        Some(arr) => arr
            .iter()
            .filter_map(|u| u.get("handle").and_then(|h| h.as_str()).map(|s| s.to_string()))
            .collect(),
        None => vec![],
    }
}

fn check_index_integrity(ctx: &TransactResult) {
    let eav_triples = all_map_values(&ctx.store.eav, 3);
    let aev_triples = all_map_values(&ctx.store.aev, 3);
    assert_eq!(
        eav_triples.len(),
        aev_triples.len(),
        "EAV and AEV should have the same number of triples"
    );
}

// ===========================================================================
// Tests
// ===========================================================================

#[test]
fn simple_add() {
    let (store, attrs_store) = setup();
    let id = uuid_v4();

    let chunk = tx("users", id.as_str()).update(val!({"handle": "bobby"}));
    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);

    let result = query_ctx(&new_ctx, val!({"users": {}}));
    let handles = extract_handles(&result);
    assert!(handles.contains(&"bobby".to_string()));
    check_index_integrity(&new_ctx);
}

#[test]
fn cardinality_one_add() {
    let (store, attrs_store) = setup();
    let id = uuid_v4();

    let chunk = tx("users", id.as_str())
        .update(val!({"handle": "bobby"}))
        .update(val!({"handle": "bob"}));
    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);

    let ret = datalog::query(
        &new_ctx.store,
        &DatalogQuery {
            find: vec![val!("?v")],
            where_clauses: vec![Value::Array(vec![Value::from(id.as_str()), val!("?attr"), val!("?v")])],
        },
    );
    let values: Vec<Value> = ret.into_iter().map(|v| v[0].clone()).collect();
    let has_bob = values.iter().any(|v| v.as_str() == Some("bob"));
    let has_bobby = values.iter().any(|v| v.as_str() == Some("bobby"));
    assert!(has_bob, "Should contain 'bob'");
    assert!(!has_bobby, "Should not contain 'bobby' (replaced by cardinality one)");
    check_index_integrity(&new_ctx);
}

#[test]
fn link_unlink() {
    let (store, attrs_store) = setup();
    let bookshelf_id = uuid_v4();
    let user_id = uuid_v4();

    let user_chunk = tx("users", user_id.as_str())
        .update(val!({"handle": "bobby"}))
        .link(obj1("bookshelves", bookshelf_id.as_str()));
    let bookshelf_chunk = tx("bookshelves", bookshelf_id.as_str())
        .update(val!({"name": "my books"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[user_chunk, bookshelf_chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);
    check_index_integrity(&new_ctx);

    let result = query_ctx(&new_ctx, val!({
        "users": {
            "$": {"where": {"handle": "bobby"}},
            "bookshelves": {}
        }
    }));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert_eq!(users.len(), 1);
    let shelves = users[0].get("bookshelves").and_then(|v| v.as_array()).unwrap();
    assert_eq!(shelves.len(), 1);
    assert_eq!(shelves[0].get("name").and_then(|v| v.as_str()), Some("my books"));

    // unlink first, link second
    let second_bookshelf_id = uuid_v4();
    let second_bookshelf_chunk = tx("bookshelves", second_bookshelf_id.as_str())
        .update(val!({"name": "my second books"}));
    let unlink_first_chunk = tx("users", user_id.as_str())
        .unlink(obj1("bookshelves", bookshelf_id.as_str()))
        .link(obj1("bookshelves", second_bookshelf_id.as_str()));

    let tx_ctx2 = TransformCtx {
        attrs_store: &new_ctx.attrs_store,
        schema: None,
        stores: None,
    };
    let second_tx_steps = instaml::transform(&tx_ctx2, &[unlink_first_chunk, second_bookshelf_chunk]);
    let second_ctx = transact(&new_ctx.store, &new_ctx.attrs_store, &second_tx_steps);

    let result2 = query_ctx(&second_ctx, val!({
        "users": {
            "$": {"where": {"handle": "bobby"}},
            "bookshelves": {}
        }
    }));
    let users2 = result2.data.get("users").and_then(|v| v.as_array()).unwrap();
    let shelves2 = users2[0].get("bookshelves").and_then(|v| v.as_array()).unwrap();
    assert_eq!(shelves2.len(), 1);
    assert_eq!(shelves2[0].get("name").and_then(|v| v.as_str()), Some("my second books"));
    check_index_integrity(&second_ctx);
}

#[test]
fn link_unlink_multi() {
    let (store, attrs_store) = setup();
    let bookshelf_id1 = uuid_v4();
    let bookshelf_id2 = uuid_v4();
    let user_id = uuid_v4();

    let link_val = Value::from(serde_json::json!({"bookshelves": [bookshelf_id1.as_str(), bookshelf_id2.as_str()]}));
    let user_chunk = tx("users", user_id.as_str())
        .update(val!({"handle": "bobby"}))
        .link(link_val);
    let b1_chunk = tx("bookshelves", bookshelf_id1.as_str())
        .update(val!({"name": "my books 1"}));
    let b2_chunk = tx("bookshelves", bookshelf_id2.as_str())
        .update(val!({"name": "my books 2"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[user_chunk, b1_chunk, b2_chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);
    check_index_integrity(&new_ctx);

    let result = query_ctx(&new_ctx, val!({
        "users": {
            "$": {"where": {"handle": "bobby"}},
            "bookshelves": {}
        }
    }));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let shelves = users[0].get("bookshelves").and_then(|v| v.as_array()).unwrap();
    let mut names: Vec<&str> = shelves.iter().filter_map(|s| s.get("name").and_then(|v| v.as_str())).collect();
    names.sort();
    assert!(names.contains(&"my books 1"));
    assert!(names.contains(&"my books 2"));
}

#[test]
fn delete_entity() {
    let (store, attrs_store) = setup();
    let bookshelf_id = uuid_v4();
    let user_id = uuid_v4();

    let user_chunk = tx("users", user_id.as_str())
        .update(val!({"handle": "bobby"}))
        .link(obj1("bookshelves", bookshelf_id.as_str()));
    let bookshelf_chunk = tx("bookshelves", bookshelf_id.as_str())
        .update(val!({"name": "my books"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[user_chunk, bookshelf_chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);
    check_index_integrity(&new_ctx);

    // Verify bookshelf exists
    let ret_one = datalog::query(
        &new_ctx.store,
        &DatalogQuery {
            find: vec![val!("?v")],
            where_clauses: vec![Value::Array(vec![Value::from(bookshelf_id.as_str()), val!("?attr"), val!("?v")])],
        },
    );
    let values_one: Vec<Value> = ret_one.into_iter().map(|v| v[0].clone()).collect();
    assert!(values_one.iter().any(|v| v.as_str() == Some("my books")));

    // Verify reverse link exists
    let ret_two = datalog::query(
        &new_ctx.store,
        &DatalogQuery {
            find: vec![val!("?v")],
            where_clauses: vec![Value::Array(vec![val!("?v"), val!("?attr"), Value::from(bookshelf_id.as_str())])],
        },
    );
    let values_two: Vec<Value> = ret_two.into_iter().map(|v| v[0].clone()).collect();
    assert!(values_two.iter().any(|v| v.as_str() == Some(user_id.as_str())));

    // Delete the bookshelf
    let delete_chunk = tx("bookshelves", bookshelf_id.as_str()).delete();
    let tx_ctx2 = TransformCtx {
        attrs_store: &new_ctx.attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps_two = instaml::transform(&tx_ctx2, &[delete_chunk]);
    let new_ctx_two = transact(&new_ctx.store, &new_ctx.attrs_store, &tx_steps_two);

    let ret_three = datalog::query(
        &new_ctx_two.store,
        &DatalogQuery {
            find: vec![val!("?v")],
            where_clauses: vec![Value::Array(vec![Value::from(bookshelf_id.as_str()), val!("?attr"), val!("?v")])],
        },
    );
    assert!(ret_three.is_empty(), "Bookshelf triples should be deleted");

    let ret_four = datalog::query(
        &new_ctx_two.store,
        &DatalogQuery {
            find: vec![val!("?v")],
            where_clauses: vec![Value::Array(vec![val!("?v"), val!("?attr"), Value::from(bookshelf_id.as_str())])],
        },
    );
    assert!(ret_four.is_empty(), "Reverse link triples should be deleted");
    check_index_integrity(&new_ctx_two);
}

#[test]
fn new_attrs() {
    let (store, attrs_store) = setup();
    let color_id = uuid_v4();
    let user_id = uuid_v4();

    let user_chunk = tx("users", user_id.as_str())
        .update(val!({"handle": "bobby"}))
        .link(obj1("colors", color_id.as_str()));
    let color_chunk = tx("colors", color_id.as_str())
        .update(val!({"name": "red"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[user_chunk, color_chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);

    let result = query_ctx(&new_ctx, val!({
        "users": {
            "$": {"where": {"handle": "bobby"}},
            "colors": {}
        }
    }));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let bobby = &users[0];
    assert_eq!(bobby.get("handle").and_then(|v| v.as_str()), Some("bobby"));
    let colors = bobby.get("colors").and_then(|v| v.as_array()).unwrap();
    assert_eq!(colors.len(), 1);
    assert_eq!(colors[0].get("name").and_then(|v| v.as_str()), Some("red"));
    check_index_integrity(&new_ctx);
}

#[test]
fn delete_attr() {
    let (store, attrs_store) = setup();

    let result = query_store(&store, &attrs_store, val!({"users": {}}));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let has_full_name = users.iter().any(|u| {
        u.get("fullName").map_or(false, |v| !v.is_null())
    });
    assert!(has_full_name, "At least one user should have fullName before deletion");

    let full_name_attr = common::get_attr_by_fwd_ident_name(&attrs_store, "users", "fullName");
    let attr_id = full_name_attr.unwrap().id.clone();

    let delete_step = vec![Value::from("delete-attr"), Value::from(attr_id.as_str())];
    let new_ctx = transact(&store, &attrs_store, &[delete_step]);

    let result2 = query_ctx(&new_ctx, val!({"users": {}}));
    let users2 = result2.data.get("users").and_then(|v| v.as_array()).unwrap();
    for user in users2 {
        let full_name = user.get("fullName");
        assert!(
            full_name.is_none() || full_name.unwrap().is_null(),
            "fullName should be absent or null after deletion"
        );
    }
    check_index_integrity(&new_ctx);
}

#[test]
fn update_attr() {
    let (store, attrs_store) = setup();

    let full_name_attr = common::get_attr_by_fwd_ident_name(&attrs_store, "users", "fullName").unwrap();
    let fwd_ident = &full_name_attr.forward_identity;

    let update_step = vec![
        Value::from("update-attr"),
        Value::from(serde_json::json!({
            "id": full_name_attr.id,
            "value-type": "blob",
            "cardinality": "one",
            "forward-identity": [fwd_ident.0.as_str(), "users", "fullNamez"],
            "unique?": false,
            "index?": false,
            "required?": false,
            "primary?": false
        })),
    ];
    let new_ctx = transact(&store, &attrs_store, &[update_step]);

    let result = query_ctx(&new_ctx, val!({"users": {}}));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let has_fullnamez = users.iter().any(|u| {
        u.get("fullNamez").map_or(false, |v| !v.is_null())
    });
    assert!(has_fullnamez, "Users should have 'fullNamez' after attr rename");
}

#[test]
fn json_serialization_roundtrips() {
    let (store, attrs_store) = setup();

    let json = store_to_json(&store);
    let new_store = store_from_json(&attrs_store, &json);

    let orig_triples = all_map_values(&store.eav, 3);
    let new_triples = all_map_values(&new_store.eav, 3);
    assert_eq!(orig_triples.len(), new_triples.len());
}

#[test]
fn rule_params_no_ops() {
    let (store, attrs_store) = setup();
    let id = uuid_v4();

    let chunk = tx("users", id.as_str())
        .rule_params(val!({"guestId": "bobby"}))
        .update(val!({"handle": "bobby"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);

    let result = query_ctx(&new_ctx, val!({"users": {}}));
    let handles = extract_handles(&result);
    assert!(handles.contains(&"bobby".to_string()));
    check_index_integrity(&new_ctx);
}

#[test]
fn deep_merge() {
    let (store, attrs_store) = setup();
    let game_id = uuid_v4();

    let create_chunk = tx("games", game_id.as_str()).update(val!({
        "state": {
            "score": 100_i64,
            "playerStats": {"health": 50_i64, "mana": 30_i64, "ambitions": {"win": true}},
            "inventory": ["sword", "potion"],
            "locations": ["forest", "castle"],
            "level": 2_i64
        }
    }));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let create_steps = instaml::transform(&tx_ctx, &[create_chunk]);
    let game_ctx = transact(&store, &attrs_store, &create_steps);
    check_index_integrity(&game_ctx);

    let merge_chunk = tx("games", game_id.as_str()).merge(val!({
        "state": {
            "playerStats": {
                "mana": 40_i64,
                "stamina": 20_i64,
                "ambitions": {"acquireWisdom": true, "find": ["love"]}
            },
            "inventory": ["shield"],
            "score": null
        }
    }));

    let tx_ctx2 = TransformCtx {
        attrs_store: &game_ctx.attrs_store,
        schema: None,
        stores: None,
    };
    let merge_steps = instaml::transform(&tx_ctx2, &[merge_chunk]);
    let updated_ctx = transact(&game_ctx.store, &game_ctx.attrs_store, &merge_steps);

    // Query the game by id -- need to use serde_json for the dynamic id
    let q = Value::from(serde_json::json!({
        "games": {"$": {"where": {"id": game_id.as_str()}}}
    }));
    let result = query_ctx(&updated_ctx, q);
    let games = result.data.get("games").and_then(|v| v.as_array()).unwrap();
    assert!(!games.is_empty(), "Should find the game");
    let game = &games[0];
    let state = game.get("state").unwrap();

    let ps = state.get("playerStats").unwrap();
    assert_eq!(ps.get("health").and_then(|v| v.as_i64()), Some(50));
    assert_eq!(ps.get("mana").and_then(|v| v.as_i64()), Some(40));
    assert_eq!(ps.get("stamina").and_then(|v| v.as_i64()), Some(20));

    let ambitions = ps.get("ambitions").unwrap();
    assert_eq!(ambitions.get("win").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(ambitions.get("acquireWisdom").and_then(|v| v.as_bool()), Some(true));

    let inv = state.get("inventory").and_then(|v| v.as_array()).unwrap();
    assert_eq!(inv.len(), 1);
    assert_eq!(inv[0].as_str(), Some("shield"));

    assert!(
        state.get("score").is_none() || state.get("score").unwrap().is_null(),
        "score should be removed by null merge"
    );
    assert_eq!(state.get("level").and_then(|v| v.as_i64()), Some(2));
    check_index_integrity(&updated_ctx);
}

#[test]
fn link_unlink_without_update() {
    let (store, attrs_store) = setup();
    let bookshelf_id = uuid_v4();
    let user_id = uuid_v4();

    let user_chunk = tx("users", user_id.as_str())
        .update(val!({"handle": "bobby"}));
    let bookshelf_chunk = tx("bookshelves", bookshelf_id.as_str())
        .update(val!({"name": "my books"}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[user_chunk, bookshelf_chunk]);
    let ctx2 = transact(&store, &attrs_store, &tx_steps);

    let link_chunk = tx("users", user_id.as_str())
        .link(obj1("bookshelves", bookshelf_id.as_str()));
    let tx_ctx2 = TransformCtx {
        attrs_store: &ctx2.attrs_store,
        schema: None,
        stores: None,
    };
    let link_steps = instaml::transform(&tx_ctx2, &[link_chunk]);
    let ctx3 = transact(&ctx2.store, &ctx2.attrs_store, &link_steps);

    let result = query_ctx(&ctx3, val!({
        "users": {
            "$": {"where": {"handle": "bobby"}},
            "bookshelves": {}
        }
    }));
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let bobby = &users[0];
    let shelves = bobby.get("bookshelves").and_then(|v| v.as_array()).unwrap();
    assert_eq!(shelves.len(), 1);
    assert_eq!(shelves[0].get("name").and_then(|v| v.as_str()), Some("my books"));
    check_index_integrity(&ctx3);
}

// ---------------------------------------------------------------------------
// Cascade delete tests
// ---------------------------------------------------------------------------

#[test]
fn on_delete_cascade() {
    // The zeneca fixture has books.prequel (ref) with on-delete=cascade.
    // When book1 is deleted, book2 (which links to book1 via prequel) should
    // cascade-delete, and then book3 (linked to book2) should also cascade.
    let (store, attrs_store) = setup();
    let book1 = uuid_v4();
    let book2 = uuid_v4();
    let book3 = uuid_v4();

    let chunk1 = tx("books", book1.as_str())
        .update(val!({"title": "book1", "description": "series"}));
    let chunk2 = tx("books", book2.as_str())
        .update(val!({"title": "book2", "description": "series"}))
        .link(obj1("prequel", book1.as_str()));
    let chunk3 = tx("books", book3.as_str())
        .update(val!({"title": "book3", "description": "series"}))
        .link(obj1("prequel", book2.as_str()));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk1, chunk2, chunk3]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);
    check_index_integrity(&new_ctx);

    // Verify all three books exist
    let result = query_ctx(&new_ctx, val!({
        "books": {"$": {"where": {"description": "series"}}}
    }));
    let books = result.data.get("books").and_then(|v| v.as_array())
        .expect("books query should return an array");
    let mut titles: Vec<&str> = books.iter()
        .filter_map(|b| b.get("title").and_then(|t| t.as_str()))
        .collect();
    titles.sort();
    assert_eq!(titles, vec!["book1", "book2", "book3"]);

    // Delete book1 -- should cascade to book2 and book3
    let delete_chunk = tx("books", book1.as_str()).delete();
    let tx_ctx2 = TransformCtx {
        attrs_store: &new_ctx.attrs_store,
        schema: None,
        stores: None,
    };
    let delete_steps = instaml::transform(&tx_ctx2, &[delete_chunk]);
    let deleted_ctx = transact(&new_ctx.store, &new_ctx.attrs_store, &delete_steps);

    let result2 = query_ctx(&deleted_ctx, val!({
        "books": {"$": {"where": {"description": "series"}}}
    }));
    let books2 = result2.data.get("books").and_then(|v| v.as_array())
        .expect("books query should return an array after delete");
    assert!(
        books2.is_empty(),
        "All books should be cascade-deleted, but found: {:?}",
        books2.iter()
            .filter_map(|b| b.get("title").and_then(|t| t.as_str()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn on_delete_reverse_cascade() {
    // The zeneca fixture has books.next (ref) with on-delete-reverse=cascade.
    // book1 links to book2 and book3 via "next". Deleting book1 should
    // cascade-delete book2 and book3 through the reverse cascade.
    let (store, attrs_store) = setup();
    let book1 = uuid_v4();
    let book2 = uuid_v4();
    let book3 = uuid_v4();

    let chunk2 = tx("books", book2.as_str())
        .update(val!({"title": "book2", "description": "series"}));
    let chunk3 = tx("books", book3.as_str())
        .update(val!({"title": "book3", "description": "series"}));
    let chunk1 = tx("books", book1.as_str())
        .update(val!({"title": "book1", "description": "series"}))
        .link(Value::from(serde_json::json!({"next": [book2.as_str(), book3.as_str()]})));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk2, chunk3, chunk1]);
    let new_ctx = transact(&store, &attrs_store, &tx_steps);
    check_index_integrity(&new_ctx);

    // Verify all three books exist
    let result = query_ctx(&new_ctx, val!({
        "books": {"$": {"where": {"description": "series"}}}
    }));
    let books = result.data.get("books").and_then(|v| v.as_array())
        .expect("books query should return an array");
    assert_eq!(books.len(), 3, "Should have 3 books before delete");

    // Delete book1 -- should cascade to book2 and book3 via on-delete-reverse
    let delete_chunk = tx("books", book1.as_str()).delete();
    let tx_ctx2 = TransformCtx {
        attrs_store: &new_ctx.attrs_store,
        schema: None,
        stores: None,
    };
    let delete_steps = instaml::transform(&tx_ctx2, &[delete_chunk]);
    let deleted_ctx = transact(&new_ctx.store, &new_ctx.attrs_store, &delete_steps);

    let result2 = query_ctx(&deleted_ctx, val!({
        "books": {"$": {"where": {"description": "series"}}}
    }));
    let books2 = result2.data.get("books").and_then(|v| v.as_array())
        .expect("books query should return an array after delete");
    assert!(
        books2.is_empty(),
        "All books should be cascade-deleted via reverse cascade, but found: {:?}",
        books2.iter()
            .filter_map(|b| b.get("title").and_then(|t| t.as_str()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn recursive_links_w_same_id() {
    // Two entity types (todos, fakeUsers) share the same UUID. The todo links
    // to the fakeUser via "createdBy" with on-delete=cascade on the forward
    // side. Deleting the todo should NOT delete the fakeUser (cascade only
    // affects the forward link target when the reverse link entity is deleted).
    let same_id = uuid_v4();

    // Build a schema with a link: todos.createdBy -> fakeUsers (onDelete cascade)
    let mut entities = HashMap::new();
    let mut todo_attrs = HashMap::new();
    todo_attrs.insert("completed".to_string(), schema::attr_boolean().optional());
    todo_attrs.insert("title".to_string(), schema::attr_string().optional());
    entities.insert("todos".to_string(), EntityDef { attrs: todo_attrs });

    let mut fake_user_attrs = HashMap::new();
    fake_user_attrs.insert("email".to_string(), schema::attr_string().unique().indexed().optional());
    entities.insert("fakeUsers".to_string(), EntityDef { attrs: fake_user_attrs });

    let mut links = HashMap::new();
    links.insert("todosCreatedBy".to_string(), LinkDef {
        forward: LinkSide {
            on: "todos".to_string(),
            has: "one".to_string(),
            label: "createdBy".to_string(),
            on_delete: Some("cascade".to_string()),
        },
        reverse: LinkSide {
            on: "fakeUsers".to_string(),
            has: "many".to_string(),
            label: "todos".to_string(),
            on_delete: None,
        },
    });

    let schema_def = schema::schema(entities, links);
    let link_index = create_link_index(&schema_def);
    let attrs_store = AttrsStore::new(HashMap::new(), Some(link_index));

    // Create the todo and fakeUser with the same ID, then link them
    let chunk_todo = tx("todos", same_id.as_str())
        .update(val!({"title": "todo", "completed": false}));
    let chunk_user = tx("fakeUsers", same_id.as_str())
        .update(val!({"email": "test@test.com"}));
    let chunk_link = tx("todos", same_id.as_str())
        .link(obj1("createdBy", same_id.as_str()));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: Some(&schema_def),
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk_todo, chunk_user, chunk_link]);

    let empty_store = create_store(&attrs_store, &[], Some(true), Some(true));
    let new_ctx = transact(&empty_store, &attrs_store, &tx_steps);

    // Verify both exist
    let result = query_ctx(&new_ctx, val!({"todos": {}, "fakeUsers": {}}));
    let todos = result.data.get("todos").and_then(|v| v.as_array())
        .expect("todos should be an array");
    let fake_users = result.data.get("fakeUsers").and_then(|v| v.as_array())
        .expect("fakeUsers should be an array");
    assert_eq!(todos.len(), 1, "Should have 1 todo");
    assert_eq!(fake_users.len(), 1, "Should have 1 fakeUser");

    // Delete the todo -- fakeUser should survive
    let remove_chunk = tx("todos", same_id.as_str()).delete();
    let tx_ctx2 = TransformCtx {
        attrs_store: &new_ctx.attrs_store,
        schema: Some(&schema_def),
        stores: None,
    };
    let remove_steps = instaml::transform(&tx_ctx2, &[remove_chunk]);
    let post_remove_ctx = transact(&new_ctx.store, &new_ctx.attrs_store, &remove_steps);

    let remove_result = query_ctx(&post_remove_ctx, val!({"todos": {}, "fakeUsers": {}}));
    let todos2 = remove_result.data.get("todos").and_then(|v| v.as_array())
        .expect("todos should be an array after delete");
    let fake_users2 = remove_result.data.get("fakeUsers").and_then(|v| v.as_array())
        .expect("fakeUsers should be an array after delete");
    assert_eq!(todos2.len(), 0, "Todo should be deleted");
    assert_eq!(fake_users2.len(), 1, "FakeUser should survive the delete");
}

#[test]
fn date_conversion() {
    // Date values (stored as epoch millis) should survive the transact/query cycle.
    // The JS test verifies that when use_date_objects is true, dates come back as
    // Date objects. In Rust we just verify the numeric value round-trips.
    let todo_id = uuid_v4();
    let now_millis: i64 = 1700000000000; // a representative timestamp

    // Build a minimal schema with a date attr
    let mut entities = HashMap::new();
    let mut todo_attrs = HashMap::new();
    todo_attrs.insert("completed".to_string(), schema::attr_boolean().optional());
    todo_attrs.insert("createdAt".to_string(), schema::attr_date().optional());
    todo_attrs.insert("title".to_string(), schema::attr_string().optional());
    entities.insert("todos".to_string(), EntityDef { attrs: todo_attrs });

    let schema_def = schema::schema(entities, HashMap::new());
    let attrs_store = AttrsStore::new(HashMap::new(), None);

    let chunk = tx("todos", todo_id.as_str())
        .update(val!({"title": "todo", "completed": false, "createdAt": now_millis}));

    let tx_ctx = TransformCtx {
        attrs_store: &attrs_store,
        schema: Some(&schema_def),
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, &[chunk]);

    let empty_store = create_store(&attrs_store, &[], Some(true), Some(true));
    let new_ctx = transact(&empty_store, &attrs_store, &tx_steps);

    let result = query_ctx(&new_ctx, val!({"todos": {}}));
    let todos = result.data.get("todos").and_then(|v| v.as_array())
        .expect("todos should be an array");
    assert_eq!(todos.len(), 1, "Should have 1 todo");

    let created_at = todos[0].get("createdAt")
        .expect("todo should have a createdAt field");
    // The date value should round-trip as a number
    assert!(
        created_at.as_i64().is_some() || created_at.as_f64().is_some(),
        "createdAt should be a numeric value, got: {:?}",
        created_at
    );
}

/// Ported from JS: "v0 store restores"
/// The v0 JSON format omits the "version" field and stores attrs inline.
/// Verify that store_from_json can restore from this older format.
#[test]
fn v0_store_restores() {
    let (store, attrs_store) = setup();

    // Simulate v0 JSON format: triples from EAV + attrs inline, no version key.
    let triples = all_map_values(&store.eav, 3);
    let triples_val: Vec<Value> = triples
        .into_iter()
        .map(|t| Value::Array(t))
        .collect();

    let mut v0_json = std::collections::BTreeMap::new();
    v0_json.insert("triples".to_string(), Value::Array(triples_val));
    v0_json.insert(
        "cardinalityInference".to_string(),
        match store.cardinality_inference {
            Some(b) => Value::Bool(b),
            None => Value::Null,
        },
    );
    v0_json.insert(
        "useDateObjects".to_string(),
        match store.use_date_objects {
            Some(b) => Value::Bool(b),
            None => Value::Null,
        },
    );
    // v0 format: NO "version" key
    let v0_value = Value::Object(v0_json);

    // Restore from v0 format
    let restored = store_from_json(&attrs_store, &v0_value);

    // Compare triple counts — the restored store should have the same data
    let orig_triples = all_map_values(&store.eav, 3);
    let restored_triples = all_map_values(&restored.eav, 3);
    assert_eq!(
        orig_triples.len(),
        restored_triples.len(),
        "restored store should have same number of triples"
    );

    // Verify cardinality_inference and use_date_objects are preserved
    assert_eq!(
        store.cardinality_inference,
        restored.cardinality_inference,
        "cardinality_inference should be preserved"
    );
    assert_eq!(
        store.use_date_objects,
        restored.use_date_objects,
        "use_date_objects should be preserved"
    );
}
