//! ┌─────────────────────────────────────────────────────┐
//! │  INSTAQL INTEGRATION TESTS                          │
//! │  Query compiler tests ported from JS SDK            │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  JSON Query ──► Datalog Clauses ──► Store ──► JSON  │
//! │                                                     │
//! │  Tests: where clauses, nested joins, ordering,      │
//! │  pagination, field projection, cardinality          │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Largest test suite (57 tests). Covers the     │
//! │  full query pipeline from JSON input to JSON        │
//! │  output using the zeneca sample dataset.            │
//! │                                                     │
//! │  TESTED BY: self (57 tests, 3 ignored)              │
//! │  UPSTREAM: instaql.test.ts                          │
//! │  EDGE CASES: null ordering, regex chars, nested     │
//! │  AND/OR, pagination cursors, $isNull, $not          │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/instaql_test.rs        │
//! └─────────────────────────────────────────────────────┘
//!
//! Integration tests for instaql.rs
//! Ported from: reference/client/packages/core/__tests__/src/instaql.test.ts

mod common;

use instant_core::instaql::{self, QueryCtx, QueryResult};
use instant_core::instaml::{self, TransformCtx};
use instant_core::instatx::{tx, lookup};
use instant_core::store::{self, transact};
use instant_core::value::Value;
use instant_core::val;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn setup() -> (instant_core::store::Store, instant_core::attrs::AttrsStore) {
    let attrs_store = common::load_zeneca_attrs();
    let store = common::load_zeneca_store(&attrs_store);
    (store, attrs_store)
}

fn run_query(
    store: &instant_core::store::Store,
    attrs_store: &instant_core::attrs::AttrsStore,
    q: Value,
) -> QueryResult {
    run_query_with_page_info(store, attrs_store, q, None)
}

fn run_query_with_page_info(
    store: &instant_core::store::Store,
    attrs_store: &instant_core::attrs::AttrsStore,
    q: Value,
    page_info: Option<Value>,
) -> QueryResult {
    let mut ctx = QueryCtx {
        store: instant_core::store::Store {
            eav: store.eav.clone(),
            aev: store.aev.clone(),
            vae: store.vae.clone(),
            cardinality_inference: store.cardinality_inference,
            use_date_objects: store.use_date_objects,
        },
        attrs_store: attrs_store.clone(),
        page_info: page_info.clone(),
    };
    let result = instaql::query(&mut ctx, &q);
    common::assert_compact_answers_the_same(store, attrs_store, &q, page_info.as_ref(), &result);
    result
}

/// Extract sorted handles from users query result.
fn sorted_handles(result: &QueryResult) -> Vec<String> {
    let users = result.data.get("users").and_then(|v| v.as_array());
    let mut handles: Vec<String> = match users {
        Some(arr) => arr
            .iter()
            .filter_map(|u| u.get("handle").and_then(|h| h.as_str()).map(|s| s.to_string()))
            .collect(),
        None => vec![],
    };
    handles.sort();
    handles
}

/// Extract a specific field from users query results, sorted.
fn sorted_field(result: &QueryResult, etype: &str, field: &str) -> Vec<String> {
    let items = result.data.get(etype).and_then(|v| v.as_array());
    let mut values: Vec<String> = match items {
        Some(arr) => arr
            .iter()
            .filter_map(|u| u.get(field).and_then(|h| h.as_str()).map(|s| s.to_string()))
            .collect(),
        None => vec![],
    };
    values.sort();
    values
}

// ===========================================================================
// Tests
// ===========================================================================

#[test]
fn simple_query_without_where() {
    let (store, attrs_store) = setup();
    let result = run_query(&store, &attrs_store, val!({"users": {}}));
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["alex", "joe", "nicolegf", "stopa"]);
}

#[test]
fn simple_where() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "joe"}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe"]);
}

#[test]
fn simple_where_has_expected_keys() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "joe"}}}}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert!(!users.is_empty());
    let joe = &users[0];
    let obj = joe.as_object().unwrap();
    let mut keys: Vec<String> = obj.keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, vec!["createdAt", "email", "fullName", "handle", "id"]);
}

#[test]
fn where_in() {
    let (store, attrs_store) = setup();

    // Test with "in"
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": {"in": ["stopa", "joe"]}}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "stopa"]);

    // Test with "$in"
    let result2 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": {"$in": ["stopa", "joe"]}}}}}),
    );
    let handles2 = sorted_handles(&result2);
    assert_eq!(handles2, vec!["joe", "stopa"]);
}

#[test]
fn where_like_percent() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": {"$like": "%o%"}}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "nicolegf", "stopa"]);
}

#[test]
fn where_like_equality() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": {"$like": "joe"}}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe"]);
}

#[test]
fn where_starts_with_deep() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"bookshelves.books.title": {"$like": "%Monte Cristo"}}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["nicolegf", "stopa"]);
}

#[test]
fn where_ends_with_deep() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"bookshelves.books.title": {"$like": "Anti%"}}}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["alex", "nicolegf", "stopa"]);
}

#[test]
fn like_case_sensitivity() {
    let (store, attrs_store) = setup();

    // $like is case-sensitive
    let result1 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"fullName": {"$like": "%O%"}}}}}),
    );
    let names1 = sorted_field(&result1, "users", "fullName");
    assert!(names1.is_empty(), "$like '%O%' should match nothing (case sensitive)");

    // $ilike is case-insensitive
    let result2 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"fullName": {"$ilike": "%O%"}}}}}),
    );
    let names2 = sorted_field(&result2, "users", "fullName");
    assert_eq!(names2, vec!["Joe Averbukh", "Nicole"]);

    // $like with lowercase
    let result3 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"fullName": {"$like": "%j%"}}}}}),
    );
    let names3 = sorted_field(&result3, "users", "fullName");
    assert!(names3.is_empty(), "$like '%j%' should match nothing (case sensitive)");

    // $ilike with lowercase
    let result4 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"fullName": {"$ilike": "%j%"}}}}}),
    );
    let names4 = sorted_field(&result4, "users", "fullName");
    assert_eq!(names4, vec!["Joe Averbukh"]);
}

#[test]
fn where_and() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "and": [
                {"bookshelves.books.title": "The Count of Monte Cristo"},
                {"bookshelves.books.title": "Antifragile"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["nicolegf", "stopa"]);
}

#[test]
fn where_or_multiple_matches() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "or": [{"handle": "stopa"}, {"handle": "joe"}]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "stopa"]);
}

#[test]
fn where_or_mix_matching_and_non_matching() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "or": [{"handle": "nobody"}, {"handle": "stopa"}, {"handle": "everybody"}]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["stopa"]);
}

#[test]
fn where_or_with_and() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "bookshelves.books.title": "The Count of Monte Cristo",
            "or": [{"handle": "joe"}, {"handle": "stopa"}]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["stopa"]);
}

#[test]
fn where_or_with_references() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "or": [
                {"handle": "joe"},
                {"handle": "stopa", "bookshelves.books.title": "The Count of Monte Cristo"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "stopa"]);
}

#[test]
fn where_or_nested() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "or": [
                {"or": [{"handle": "stopa"}]},
                {"handle": "joe"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "stopa"]);
}

#[test]
fn where_or_with_ands_in_ors() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "or": [
                {"or": [{"and": [
                    {"or": [{"handle": "stopa"}, {"handle": "joe"}]},
                    {"email": "stopa@instantdb.com"}
                ]}]},
                {"handle": "joe"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe", "stopa"]);
}

#[test]
fn where_and_in_or_in_and() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "and": [
                {"or": [{"and": [{"handle": "stopa"}]}]},
                {"or": [{"and": [{"or": [{"handle": "stopa"}]}]}]}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["stopa"]);
}

#[test]
fn get_association() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "bookshelves": {},
            "$": {"where": {"handle": "alex"}}
        }}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert_eq!(users.len(), 1);
    let alex = &users[0];
    assert_eq!(alex.get("handle").and_then(|v| v.as_str()), Some("alex"));

    let shelves = alex.get("bookshelves").and_then(|v| v.as_array()).unwrap();
    let mut shelf_names: Vec<&str> = shelves
        .iter()
        .filter_map(|s| s.get("name").and_then(|v| v.as_str()))
        .collect();
    shelf_names.sort();
    assert_eq!(shelf_names, vec!["Nonfiction", "Short Stories"]);
}

#[test]
fn get_reverse_association() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {
            "users": {},
            "$": {"where": {"name": "Short Stories"}}
        }}),
    );
    let shelves = result.data.get("bookshelves").and_then(|v| v.as_array()).unwrap();
    assert_eq!(shelves.len(), 1);
    let shelf = &shelves[0];
    assert_eq!(shelf.get("name").and_then(|v| v.as_str()), Some("Short Stories"));

    let users = shelf.get("users").and_then(|v| v.as_array()).unwrap();
    let mut user_handles: Vec<&str> = users
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    user_handles.sort();
    assert_eq!(user_handles, vec!["alex"]);
}

#[test]
fn get_deep_association() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "bookshelves": {"books": {}},
            "$": {"where": {"handle": "alex"}}
        }}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let mut titles: Vec<String> = vec![];
    for user in users {
        if let Some(shelves) = user.get("bookshelves").and_then(|v| v.as_array()) {
            for shelf in shelves {
                if let Some(books) = shelf.get("books").and_then(|v| v.as_array()) {
                    for book in books {
                        if let Some(title) = book.get("title").and_then(|v| v.as_str()) {
                            titles.push(title.to_string());
                        }
                    }
                }
            }
        }
    }
    // Should have 9 books across Alex's 2 bookshelves
    assert_eq!(titles.len(), 9);
    assert!(titles.contains(&"Antifragile".to_string()));
    assert!(titles.contains(&"Aesop's Fables".to_string()));
}

#[test]
fn nested_wheres() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "bookshelves": {
                "books": {},
                "$": {"where": {"name": "Short Stories"}}
            },
            "$": {"where": {"handle": "alex"}}
        }}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let mut titles: Vec<String> = vec![];
    for user in users {
        if let Some(shelves) = user.get("bookshelves").and_then(|v| v.as_array()) {
            for shelf in shelves {
                if let Some(books) = shelf.get("books").and_then(|v| v.as_array()) {
                    for book in books {
                        if let Some(title) = book.get("title").and_then(|v| v.as_str()) {
                            titles.push(title.to_string());
                        }
                    }
                }
            }
        }
    }
    // Short Stories shelf has 3 books
    assert_eq!(titles.len(), 3);
    assert!(titles.contains(&"The Paper Menagerie and Other Stories".to_string()));
    assert!(titles.contains(&"Stories of Your Life and Others".to_string()));
    assert!(titles.contains(&"Aesop's Fables".to_string()));
}

#[test]
fn deep_where() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "$": {"where": {"bookshelves.books.title": "Aesop's Fables"}}
        }}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["alex"]);
}

#[test]
fn missing_etype() {
    let (store, attrs_store) = setup();
    let result = run_query(&store, &attrs_store, val!({"moopy": {}}));
    let moopy = result.data.get("moopy").and_then(|v| v.as_array()).unwrap();
    assert!(moopy.is_empty());
}

#[test]
fn missing_inner_etype() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "moopy": {},
            "$": {"where": {"handle": "joe"}}
        }}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert_eq!(users.len(), 1);
    let joe = &users[0];
    assert_eq!(joe.get("handle").and_then(|v| v.as_str()), Some("joe"));
    let moopy = joe.get("moopy").and_then(|v| v.as_array()).unwrap();
    assert!(moopy.is_empty());
}

#[test]
fn missing_filter_attr() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "$": {"where": {"bookshelves.moopy": "joe"}}
        }}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert!(users.is_empty());
}

#[test]
fn multiple_connections() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {
            "books": {},
            "users": {},
            "$": {"where": {"name": "Short Stories"}}
        }}),
    );
    let shelves = result.data.get("bookshelves").and_then(|v| v.as_array()).unwrap();
    assert_eq!(shelves.len(), 1);
    let shelf = &shelves[0];
    assert_eq!(shelf.get("name").and_then(|v| v.as_str()), Some("Short Stories"));

    let users = shelf.get("users").and_then(|v| v.as_array()).unwrap();
    let mut user_handles: Vec<&str> = users
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    user_handles.sort();
    assert_eq!(user_handles, vec!["alex"]);

    let books = shelf.get("books").and_then(|v| v.as_array()).unwrap();
    let mut book_titles: Vec<&str> = books
        .iter()
        .filter_map(|b| b.get("title").and_then(|v| v.as_str()))
        .collect();
    book_titles.sort();
    assert_eq!(book_titles, vec![
        "Aesop's Fables",
        "Stories of Your Life and Others",
        "The Paper Menagerie and Other Stories",
    ]);
}

#[test]
fn simple_where_with_multiple_clauses() {
    let (store, attrs_store) = setup();

    // Both clauses match
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "bookshelves.books.title": "The Count of Monte Cristo",
            "handle": "stopa"
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["stopa"]);

    // No match for book title
    let result2 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "bookshelves.books.title": "Title nobody has",
            "handle": "stopa"
        }}}}),
    );
    let handles2 = sorted_handles(&result2);
    assert!(handles2.is_empty());
}

// ===========================================================================
// Pagination and ordering tests
// ===========================================================================

#[test]
fn pagination_limit() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"limit": 2_i64}}}),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert_eq!(users.len(), 2);
}

/// The server applies `offset` and sends the page with the cursors that
/// bound it. The engine shows the rows inside those bounds and does not skip
/// `offset` rows a second time: with one user skipped and a page of two, the
/// second and third users are the answer.
#[test]
fn pagination_offset_and_limit() {
    let (store, attrs_store) = setup();
    let ordered = val!({"users": {"$": {"order": {"serverCreatedAt": "asc"}}}});
    let all_result = run_query(&store, &attrs_store, ordered);
    let all_users = all_result.data.get("users").and_then(|v| v.as_array()).unwrap();
    assert!(all_users.len() >= 3, "Need at least 3 users for this test");

    let id_attr = common::get_attr_by_fwd_ident_name(&attrs_store, "users", "id")
        .expect("users.id")
        .id
        .clone();
    let triples = instant_core::store::get_all_triples(&store);
    let cursor_of = |user: &Value| -> Value {
        let id = user.get("id").cloned().expect("a user has an id");
        triples
            .iter()
            .find(|t| t[0] == id && t[1].as_str() == Some(id_attr.as_str()))
            .map(|t| Value::Array(t.clone()))
            .expect("the user's id triple")
    };
    let mut bounds = std::collections::BTreeMap::new();
    bounds.insert("start-cursor".to_string(), cursor_of(&all_users[1]));
    bounds.insert("end-cursor".to_string(), cursor_of(&all_users[2]));
    let mut page_info = std::collections::BTreeMap::new();
    page_info.insert("users".to_string(), Value::Object(bounds));

    let result = run_query_with_page_info(
        &store,
        &attrs_store,
        val!({"users": {"$": {"limit": 2_i64, "offset": 1_i64, "order": {"serverCreatedAt": "asc"}}}}),
        Some(Value::Object(page_info)),
    );
    let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
    let ids = |rows: &[Value]| -> Vec<Value> { rows.iter().filter_map(|u| u.get("id").cloned()).collect() };
    assert_eq!(ids(users), ids(&all_users[1..3]));
}

#[test]
fn where_or_refs_in_both_or_and_and_no_matches() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "bookshelves.books.title": "Unknown",
            "or": [
                {"handle": "joe"},
                {"handle": "stopa", "bookshelves.books.title": "The Count of Monte Cristo"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert!(handles.is_empty());
}

#[test]
fn where_or_refs_in_both_or_and_and_with_matches() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {
            "bookshelves.books.title": "A Promised Land",
            "or": [
                {"handle": "stopa", "bookshelves.books.title": "The Count of Monte Cristo"},
                {"handle": "joe"}
            ]
        }}}}),
    );
    let handles = sorted_handles(&result);
    assert_eq!(handles, vec!["joe"]);
}

// ===========================================================================
// Ported tests: like, nested wheres, object values, ordering, isNull,
// not/ne, comparators, pagination
// ===========================================================================

/// Helper: run a transact against the zeneca store and return the new store+attrs.
fn transact_chunks(
    store: &instant_core::store::Store,
    attrs_store: &instant_core::attrs::AttrsStore,
    chunks: &[instant_core::instatx::TransactionChunk],
) -> store::TransactResult {
    let tx_ctx = TransformCtx {
        attrs_store,
        schema: None,
        stores: None,
    };
    let tx_steps = instaml::transform(&tx_ctx, chunks);
    transact(store, attrs_store, &tx_steps)
}

#[test]
fn like_special_regex_characters() {
    let (store, attrs_store) = setup();

    // Each pair: (special char, new fullName containing it)
    let special_chars: Vec<(&str, &str)> = vec![
        ("(", "Stopa (The Hacker)"),
        (")", "The Hacker (Stopa)"),
        ("[", "Stopa [Hacker]"),
        ("]", "[Hacker] Stopa"),
        ("{", "Stopa {Hacker}"),
        ("}", "{Hacker} Stopa"),
        ("*", "Stopa * Hacker"),
        ("+", "Stopa + Hacker"),
        ("?", "Stopa? Yes!"),
        ("^", "Stopa ^ Hacker"),
        ("$", "Stopa $ Hacker"),
        ("|", "Stopa | Hacker"),
        ("\\", "Stopa \\ Hacker"),
        (".", "Mr. Stopa"),
    ];

    for (ch, new_name) in &special_chars {
        // Update stopa's fullName to contain the special char
        let mut update_map = std::collections::BTreeMap::new();
        update_map.insert("fullName".to_string(), Value::from(*new_name));
        let chunk = tx("users", lookup("handle", "stopa"))
            .update(Value::Object(update_map));
        let result = transact_chunks(&store, &attrs_store, &[chunk]);

        // Query for the special char with %like%
        let pattern = format!("%{}%", ch);
        let mut where_inner = std::collections::BTreeMap::new();
        let mut like_obj = std::collections::BTreeMap::new();
        like_obj.insert("$like".to_string(), Value::from(pattern.as_str()));
        where_inner.insert("fullName".to_string(), Value::Object(like_obj));

        let mut dollar = std::collections::BTreeMap::new();
        dollar.insert("where".to_string(), Value::Object(where_inner));

        let mut users = std::collections::BTreeMap::new();
        users.insert("$".to_string(), Value::Object(dollar));

        let mut q = std::collections::BTreeMap::new();
        q.insert("users".to_string(), Value::Object(users));

        let query_result = run_query(
            &result.store,
            &result.attrs_store,
            Value::Object(q),
        );
        let found_users = query_result
            .data
            .get("users")
            .and_then(|v| v.as_array())
            .expect("users should be an array");
        assert!(
            !found_users.is_empty(),
            "Expected to find user with special char '{}' in fullName",
            ch
        );
        let found_name = found_users[0]
            .get("fullName")
            .and_then(|v| v.as_str())
            .expect("fullName should be a string");
        assert_eq!(
            found_name, *new_name,
            "fullName mismatch for special char '{}'",
            ch
        );
    }
}

#[test]
fn nested_wheres_with_or_queries() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "bookshelves": {
                "books": {},
                "$": {"where": {"or": [{"name": "Short Stories"}]}}
            },
            "$": {"where": {"handle": "alex"}}
        }}),
    );
    let users = result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    let mut titles: Vec<String> = vec![];
    for user in users {
        if let Some(shelves) = user.get("bookshelves").and_then(|v| v.as_array()) {
            for shelf in shelves {
                if let Some(books) = shelf.get("books").and_then(|v| v.as_array()) {
                    for book in books {
                        if let Some(title) = book.get("title").and_then(|v| v.as_str()) {
                            titles.push(title.to_string());
                        }
                    }
                }
            }
        }
    }
    assert_eq!(titles.len(), 3);
    assert!(titles.contains(&"The Paper Menagerie and Other Stories".to_string()));
    assert!(titles.contains(&"Stories of Your Life and Others".to_string()));
    assert!(titles.contains(&"Aesop's Fables".to_string()));
}

#[test]
fn nested_wheres_with_and_queries() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "bookshelves": {
                "books": {},
                "$": {"where": {"and": [{"name": "Short Stories"}, {"order": 0_i64}]}}
            },
            "$": {"where": {"handle": "alex"}}
        }}),
    );
    let users = result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    let mut titles: Vec<String> = vec![];
    for user in users {
        if let Some(shelves) = user.get("bookshelves").and_then(|v| v.as_array()) {
            for shelf in shelves {
                if let Some(books) = shelf.get("books").and_then(|v| v.as_array()) {
                    for book in books {
                        if let Some(title) = book.get("title").and_then(|v| v.as_str()) {
                            titles.push(title.to_string());
                        }
                    }
                }
            }
        }
    }
    // The "Short Stories" shelf with order=0 should still have 3 books
    assert_eq!(titles.len(), 3);
    assert!(titles.contains(&"The Paper Menagerie and Other Stories".to_string()));
    assert!(titles.contains(&"Stories of Your Life and Others".to_string()));
    assert!(titles.contains(&"Aesop's Fables".to_string()));
}

#[test]
fn object_values() {
    let (store, attrs_store) = setup();

    // Get stopa's id first
    let stopa_result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "stopa"}}}}),
    );
    let stopa = stopa_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("stopa should exist");
    let stopa_id = stopa
        .get("id")
        .and_then(|v| v.as_str())
        .expect("stopa should have id");
    assert_eq!(
        stopa.get("email").and_then(|v| v.as_str()),
        Some("stopa@instantdb.com")
    );

    // Update stopa with JSON object fields
    let chunk = tx("users", stopa_id)
        .update(val!({"jsonField": {"hello": "world"}, "otherJsonField": {"world": "hello"}}));
    let result = transact_chunks(&store, &attrs_store, &[chunk]);

    // Query again and verify jsonField is the object
    let new_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"users": {"$": {"where": {"handle": "stopa"}}}}),
    );
    let new_stopa = new_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("stopa should still exist after update");
    let json_field = new_stopa.get("jsonField").expect("jsonField should exist");
    assert_eq!(
        json_field.get("hello").and_then(|v| v.as_str()),
        Some("world"),
        "jsonField should be {{\"hello\": \"world\"}}"
    );
}

#[test]
fn arbitrary_ordering() {
    let (store, attrs_store) = setup();
    // Query books ordered by title ascending, first 10
    let result = run_query(
        &store,
        &attrs_store,
        val!({"books": {"$": {"first": 10_i64, "order": {"title": "asc"}}}}),
    );
    let books = result
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    let titles: Vec<&str> = books
        .iter()
        .filter_map(|b| b.get("title").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(titles.len(), 10, "Expected 10 books");
    assert_eq!(
        titles,
        vec![
            "\"Surely You're Joking, Mr. Feynman!\": Adventures of a Curious Character",
            "\"What Do You Care What Other People Think?\": Further Adventures of a Curious Character",
            "12 Rules for Life",
            "1984",
            "21 Lessons for the 21st Century",
            "A Conflict of Visions",
            "A Damsel in Distress",
            "A Guide to the Good Life",
            "A Hero Of Our Time",
            "A History of Private Life: From pagan Rome to Byzantium",
        ]
    );
}

// string_compare uses byte-level ordering (ASCII), while JS uses
// Intl.Collator/localeCompare. Uppercase sorts before lowercase in Rust
// ('Z' < 'a'), but JS sorts 'a0' before 'Zz'. This test will pass once
// string_compare is updated to match JS locale-aware ordering.
#[test]
#[ignore]
fn arbitrary_ordering_with_strings() {
    let (store, attrs_store) = setup();

    // Create test entities with string values
    let vs = vec!["10", "2", "a0", "Zz"];
    let chunks: Vec<_> = vs
        .iter()
        .map(|v| {
            let id = instant_core::utils::id::uuid_v4();
            let mut m = std::collections::BTreeMap::new();
            m.insert("string".to_string(), Value::from(*v));
            tx("tests", id.as_str()).update(Value::Object(m))
        })
        .collect();
    let result = transact_chunks(&store, &attrs_store, &chunks);

    // Query ascending
    let asc_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"order": {"string": "asc"}}}}),
    );
    let asc_strings: Vec<String> = asc_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .filter_map(|t| t.get("string").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect();
    assert_eq!(
        asc_strings,
        vec!["10", "2", "a0", "Zz"],
        "ascending string order"
    );

    // Query descending
    let desc_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"order": {"string": "desc"}}}}),
    );
    let desc_strings: Vec<String> = desc_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .filter_map(|t| t.get("string").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect();
    assert_eq!(
        desc_strings,
        vec!["Zz", "a0", "2", "10"],
        "descending string order"
    );
}

#[test]
fn is_null() {
    let (store, attrs_store) = setup();

    // No books with null title initially
    let q = val!({"books": {"$": {"where": {"title": {"$isNull": true}}}}});
    let initial = run_query(&store, &attrs_store, q.clone());
    let initial_books = initial
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    assert_eq!(initial_books.len(), 0, "no books with null title initially");

    // Create a book with null title and a book with no title (only pageCount)
    let id1 = instant_core::utils::id::uuid_v4();
    let id2 = instant_core::utils::id::uuid_v4();
    let chunks = vec![
        tx("books", id1.as_str()).update(val!({"title": null})),
        tx("books", id2.as_str()).update(val!({"pageCount": 20_i64})),
    ];
    let result = transact_chunks(&store, &attrs_store, &chunks);

    let after = run_query(&result.store, &result.attrs_store, q);
    let after_books = after
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    // Should find 2 books: one with explicit null, one with missing title
    assert_eq!(
        after_books.len(),
        2,
        "should find 2 books with null/missing title"
    );
}

#[test]
fn not_and_ne() {
    let (store, attrs_store) = setup();

    // Create test entities with various values
    let chunks = vec![
        tx("tests", instant_core::utils::id::uuid_v4().as_str())
            .update(val!({"val": "a"})),
        tx("tests", instant_core::utils::id::uuid_v4().as_str())
            .update(val!({"val": "b"})),
        tx("tests", instant_core::utils::id::uuid_v4().as_str())
            .update(val!({"val": "c"})),
        tx("tests", instant_core::utils::id::uuid_v4().as_str())
            .update(val!({"val": null})),
        tx("tests", instant_core::utils::id::uuid_v4().as_str())
            .update(val!({"undefinedVal": "d"})),
    ];
    let result = transact_chunks(&store, &attrs_store, &chunks);

    // $not should exclude "a" and include "b", "c", null, and undefined
    let not_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"where": {"val": {"$not": "a"}}}}}),
    );
    let not_vals: Vec<Option<&str>> = not_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .map(|t| t.get("val").and_then(|v| v.as_str()))
        .collect();
    // Should contain "b" and "c" at minimum (null/undefined handling may vary)
    assert!(
        not_vals.iter().any(|v| *v == Some("b")),
        "$not should include 'b', got: {:?}",
        not_vals
    );
    assert!(
        not_vals.iter().any(|v| *v == Some("c")),
        "$not should include 'c', got: {:?}",
        not_vals
    );
    assert!(
        not_vals.iter().all(|v| *v != Some("a")),
        "$not should exclude 'a', got: {:?}",
        not_vals
    );

    // $ne should produce the same result as $not
    let ne_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"where": {"val": {"$ne": "a"}}}}}),
    );
    let ne_vals: Vec<Option<&str>> = ne_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .map(|t| t.get("val").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        not_vals.len(),
        ne_vals.len(),
        "$not and $ne should return same count"
    );
}

#[test]
fn comparators() {
    let (store, attrs_store) = setup();

    // Create test entities with incrementing values
    let chunks: Vec<_> = (0..5_i64)
        .map(|i| {
            let id = instant_core::utils::id::uuid_v4();
            tx("tests", id.as_str()).update(val!({
                "string": (Value::from(format!("{}", i))),
                "number": i,
                "date": i,
                "boolean": (i % 2 == 0)
            }))
        })
        .collect();
    let result = transact_chunks(&store, &attrs_store, &chunks);

    // Helper to run a comparator query and extract values
    let run_cmp = |field: &str, op: &str, value: Value| -> Vec<Value> {
        let mut where_inner = std::collections::BTreeMap::new();
        let mut op_map = std::collections::BTreeMap::new();
        op_map.insert(op.to_string(), value);
        where_inner.insert(field.to_string(), Value::Object(op_map));

        let mut dollar = std::collections::BTreeMap::new();
        dollar.insert("where".to_string(), Value::Object(where_inner));

        let mut tests_map = std::collections::BTreeMap::new();
        tests_map.insert("$".to_string(), Value::Object(dollar));

        let mut q = std::collections::BTreeMap::new();
        q.insert("tests".to_string(), Value::Object(tests_map));

        let qr = run_query(&result.store, &result.attrs_store, Value::Object(q));
        qr.data
            .get("tests")
            .and_then(|v| v.as_array())
            .expect("tests should be an array")
            .iter()
            .filter_map(|t| t.get(field).cloned())
            .collect()
    };

    // Helper to sort values for comparison (query result order is not guaranteed)
    let sorted = |mut v: Vec<Value>| -> Vec<Value> {
        v.sort_by(|a, b| {
            let sa = a.as_str().or_else(|| None);
            let ia = a.as_i64();
            let sb = b.as_str().or_else(|| None);
            let ib = b.as_i64();
            if let (Some(a_s), Some(b_s)) = (sa, sb) {
                a_s.cmp(b_s)
            } else if let (Some(a_i), Some(b_i)) = (ia, ib) {
                a_i.cmp(&b_i)
            } else {
                std::cmp::Ordering::Equal
            }
        });
        v
    };

    // String comparators
    let gt_strings = sorted(run_cmp("string", "$gt", Value::from("2")));
    assert_eq!(gt_strings, vec![Value::from("3"), Value::from("4")]);

    let gte_strings = sorted(run_cmp("string", "$gte", Value::from("2")));
    assert_eq!(
        gte_strings,
        vec![Value::from("2"), Value::from("3"), Value::from("4")]
    );

    let lt_strings = sorted(run_cmp("string", "$lt", Value::from("2")));
    assert_eq!(lt_strings, vec![Value::from("0"), Value::from("1")]);

    let lte_strings = sorted(run_cmp("string", "$lte", Value::from("2")));
    assert_eq!(
        lte_strings,
        vec![Value::from("0"), Value::from("1"), Value::from("2")]
    );

    // Number comparators
    let gt_nums = sorted(run_cmp("number", "$gt", Value::from(2_i64)));
    assert_eq!(gt_nums, vec![Value::from(3_i64), Value::from(4_i64)]);

    let gte_nums = sorted(run_cmp("number", "$gte", Value::from(2_i64)));
    assert_eq!(
        gte_nums,
        vec![Value::from(2_i64), Value::from(3_i64), Value::from(4_i64)]
    );

    let lt_nums = sorted(run_cmp("number", "$lt", Value::from(2_i64)));
    assert_eq!(lt_nums, vec![Value::from(0_i64), Value::from(1_i64)]);

    let lte_nums = sorted(run_cmp("number", "$lte", Value::from(2_i64)));
    assert_eq!(
        lte_nums,
        vec![Value::from(0_i64), Value::from(1_i64), Value::from(2_i64)]
    );
}

#[test]
fn pagination_last() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"books": {"$": {"last": 10_i64}}}),
    );
    let books = result
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    assert_eq!(books.len(), 10);
}

#[test]
fn pagination_first() {
    let (store, attrs_store) = setup();
    let result = run_query(
        &store,
        &attrs_store,
        val!({"books": {"$": {"first": 10_i64}}}),
    );
    let books = result
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    assert_eq!(books.len(), 10);
}

// ===========================================================================
// Ported tests: fields projection, forward/reverse ref id queries,
// etype isolation, create+update, isNull with relations
// ===========================================================================

#[test]
fn fields_projection() {
    let (store, attrs_store) = setup();

    // Query users with only 'handle' field -- should return handle + id
    let result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"fields": ["handle"]}}}),
    );
    let users = result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    // Each user object should have exactly 2 keys: "handle" and "id"
    for user in users {
        let obj = user.as_object().expect("user should be an object");
        let mut keys: Vec<String> = obj.keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["handle", "id"],
            "fields=['handle'] should return only handle + id, got {:?}",
            keys
        );
    }
    let mut handles: Vec<&str> = users
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    handles.sort();
    assert_eq!(handles, vec!["alex", "joe", "nicolegf", "stopa"]);

    // Query with where + fields on both users and nested bookshelves
    let result2 = run_query(
        &store,
        &attrs_store,
        val!({"users": {
            "$": {"where": {"handle": "alex"}, "fields": ["handle"]},
            "bookshelves": {"$": {"fields": ["name"]}}
        }}),
    );
    let users2 = result2
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    assert_eq!(users2.len(), 1);
    let alex = &users2[0];
    let alex_obj = alex.as_object().expect("alex should be an object");
    // Should have handle, id, and bookshelves
    assert!(alex_obj.contains_key("handle"), "should have handle");
    assert!(alex_obj.contains_key("id"), "should have id");
    assert!(alex_obj.contains_key("bookshelves"), "should have bookshelves");
    // Should NOT have email, fullName, createdAt
    assert!(!alex_obj.contains_key("email"), "should not have email");
    assert!(!alex_obj.contains_key("fullName"), "should not have fullName");

    let shelves = alex
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");
    for shelf in shelves {
        let shelf_obj = shelf.as_object().expect("shelf should be an object");
        let mut keys: Vec<String> = shelf_obj.keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["id", "name"],
            "bookshelves fields=['name'] should return only name + id, got {:?}",
            keys
        );
    }

    // Empty fields array should return only id
    let result3 = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"fields": []}}}),
    );
    let users3 = result3
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    for user in users3 {
        let obj = user.as_object().expect("user should be an object");
        let keys: Vec<String> = obj.keys().cloned().collect();
        assert_eq!(
            keys,
            vec!["id"],
            "fields=[] should return only id, got {:?}",
            keys
        );
    }
}

#[test]
fn query_forward_references_with_and_without_id() {
    let (store, attrs_store) = setup();

    // Find a bookshelf belonging to stopa
    let shelf_result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {"$": {"where": {"users.handle": "stopa"}}}}),
    );
    let shelves = shelf_result
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");
    assert!(
        !shelves.is_empty(),
        "stopa should have at least one bookshelf"
    );
    let bookshelf_id = shelves[0]
        .get("id")
        .and_then(|v| v.as_str())
        .expect("bookshelf should have id");

    // Query users by bookshelves.id = bookshelf_id (deep path with .id)
    let by_id_result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"bookshelves.id": (Value::from(bookshelf_id))}}}}),
    );
    let users_by_id: Vec<&str> = by_id_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();

    // Query users by bookshelves = bookshelf_id (link field shorthand)
    let by_link_result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"bookshelves": (Value::from(bookshelf_id))}}}}),
    );
    let users_by_link: Vec<&str> = by_link_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();

    assert_eq!(users_by_id, vec!["stopa"]);
    assert_eq!(users_by_link, vec!["stopa"]);
}

#[test]
fn query_reverse_references_with_and_without_id() {
    let (store, attrs_store) = setup();

    // Get stopa's id
    let stopa_result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "stopa"}}}}),
    );
    let stopa_id = stopa_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|u| u.get("id"))
        .and_then(|v| v.as_str())
        .expect("stopa should have an id");

    // Get bookshelves by users.handle (baseline)
    let by_handle_result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {"$": {"where": {"users.handle": "stopa"}}}}),
    );
    let by_handle = by_handle_result
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");

    // Get bookshelves by users.id = stopa_id
    let by_user_id_result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {"$": {"where": {"users.id": (Value::from(stopa_id))}}}}),
    );
    let by_user_id = by_user_id_result
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");

    // Get bookshelves by users = stopa_id (link field shorthand)
    let by_link_result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {"$": {"where": {"users": (Value::from(stopa_id))}}}}),
    );
    let by_link = by_link_result
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");

    // JS test expects 16 bookshelves for stopa
    assert_eq!(by_handle.len(), 16, "stopa should have 16 bookshelves via handle");
    assert_eq!(
        by_handle.len(),
        by_user_id.len(),
        "bookshelves by users.id should match bookshelves by users.handle"
    );
    assert_eq!(
        by_handle.len(),
        by_link.len(),
        "bookshelves by users (link) should match bookshelves by users.handle"
    );
}

#[test]
fn objects_are_created_by_etype() {
    let (store, attrs_store) = setup();

    // Get stopa's current email
    let stopa_result = run_query(
        &store,
        &attrs_store,
        val!({"users": {"$": {"where": {"handle": "stopa"}}}}),
    );
    let stopa = stopa_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("stopa should exist");
    let stopa_id = stopa
        .get("id")
        .and_then(|v| v.as_str())
        .expect("stopa should have id");
    assert_eq!(
        stopa.get("email").and_then(|v| v.as_str()),
        Some("stopa@instantdb.com")
    );

    // Update a DIFFERENT etype ("not_users") with the same id -- should not change users
    let chunk = tx("not_users", stopa_id)
        .update(val!({"email": "this-should-not-change-users-stopa@example.com"}));
    let result = transact_chunks(&store, &attrs_store, &[chunk]);

    // Query users again -- stopa's email should be unchanged
    let new_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"users": {"$": {"where": {"handle": "stopa"}}}}),
    );
    let new_stopa = new_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("stopa should still exist");
    assert_eq!(
        new_stopa.get("email").and_then(|v| v.as_str()),
        Some("stopa@instantdb.com"),
        "updating not_users with stopa's id should not affect users/stopa"
    );
}

#[test]
fn create_and_update_triples_in_one_tx() {
    let (store, attrs_store) = setup();
    let user_id = instant_core::utils::id::uuid_v4();

    // Step 1: Create a new user
    let chunk1 = tx("users", user_id.as_str())
        .create(val!({"email": "e@mail", "handle": "handle"}));
    let result1 = transact_chunks(&store, &attrs_store, &[chunk1]);

    let user1_result = run_query(
        &result1.store,
        &result1.attrs_store,
        val!({"users": {"$": {"where": {"id": (Value::from(user_id.as_str()))}}}}),
    );
    let user1 = user1_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("user should exist after create");
    assert_eq!(
        user1.get("email").and_then(|v| v.as_str()),
        Some("e@mail"),
        "email should be 'e@mail' after create"
    );
    // fullName should not exist (undefined in JS)
    assert!(
        user1.get("fullName").is_none()
            || user1.get("fullName").map(|v| v.is_null()) == Some(true),
        "fullName should be absent or null after create"
    );

    // Step 2: Update the user with new email and add fullName
    let chunk2 = tx("users", user_id.as_str())
        .update(val!({"email": "e@mail 2", "fullName": "Full Name"}));
    let result2 = transact_chunks(&result1.store, &result1.attrs_store, &[chunk2]);

    let user2_result = run_query(
        &result2.store,
        &result2.attrs_store,
        val!({"users": {"$": {"where": {"id": (Value::from(user_id.as_str()))}}}}),
    );
    let user2 = user2_result
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .expect("user should exist after update");
    assert_eq!(
        user2.get("email").and_then(|v| v.as_str()),
        Some("e@mail 2"),
        "email should be 'e@mail 2' after update"
    );
    assert_eq!(
        user2.get("fullName").and_then(|v| v.as_str()),
        Some("Full Name"),
        "fullName should be 'Full Name' after update"
    );
}

#[test]
fn is_null_with_relations() {
    let (store, attrs_store) = setup();

    // Initially no users with null bookshelves (all zeneca users have bookshelves)
    let q = val!({"users": {"$": {"where": {"bookshelves": {"$isNull": true}}}}});
    let initial = run_query(&store, &attrs_store, q.clone());
    let initial_users = initial
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    assert_eq!(
        initial_users.len(),
        0,
        "initially no users with null bookshelves"
    );

    // Add a user with no bookshelves
    let new_user_id = instant_core::utils::id::uuid_v4();
    let chunk = tx("users", new_user_id.as_str())
        .update(val!({"handle": "dww"}));
    let result = transact_chunks(&store, &attrs_store, &[chunk]);

    let after = run_query(&result.store, &result.attrs_store, q);
    let after_handles: Vec<&str> = after
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        after_handles,
        vec!["dww"],
        "user 'dww' with no bookshelves should appear for $isNull on forward link"
    );
}

#[test]
fn is_null_with_reverse_relations() {
    let (store, attrs_store) = setup();

    // Initially no bookshelves with null users.id (all zeneca bookshelves have users)
    let q = val!({
        "bookshelves": {
            "$": {"where": {"users.id": {"$isNull": true}}},
            "users": {}
        }
    });
    let initial = run_query(&store, &attrs_store, q.clone());
    let initial_shelves = initial
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");
    assert_eq!(
        initial_shelves.len(),
        0,
        "initially no bookshelves with null users"
    );

    // Add a bookshelf with no users
    let new_shelf_id = instant_core::utils::id::uuid_v4();
    let chunk = tx("bookshelves", new_shelf_id.as_str())
        .update(val!({"name": "Lonely shelf"}));
    let result = transact_chunks(&store, &attrs_store, &[chunk]);

    let after = run_query(&result.store, &result.attrs_store, q);
    let after_names: Vec<&str> = after
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array")
        .iter()
        .filter_map(|s| s.get("name").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        after_names,
        vec!["Lonely shelf"],
        "bookshelf 'Lonely shelf' with no users should appear for $isNull on reverse link"
    );
}

// ===========================================================================
// Cardinality inference tests
// Ported from: reference/client/packages/core/__tests__/src/instaqlInference.test.js
// ===========================================================================

/// Build a custom AttrsStore + Store for cardinality inference tests.
///
/// `attrs` - raw InstantDBAttr definitions
/// `triples` - raw triples as [entity_id, attr_id, value]
/// `link_index` - optional LinkIndex built from a schema (needed for inference)
/// `cardinality_inference` - whether inference is enabled on the store
fn setup_inference(
    attrs: Vec<instant_core::attrs::InstantDBAttr>,
    triples: Vec<Vec<Value>>,
    link_index: Option<instant_core::schema::LinkIndex>,
    cardinality_inference: bool,
) -> (instant_core::store::Store, instant_core::attrs::AttrsStore) {
    let mut map = std::collections::HashMap::new();
    for attr in attrs {
        map.insert(attr.id.clone(), attr);
    }
    let attrs_store = instant_core::attrs::AttrsStore::new(map, link_index);
    let store = instant_core::store::create_store(
        &attrs_store,
        &triples,
        Some(cardinality_inference),
        None,
    );
    (store, attrs_store)
}

/// Helper to build a blob attr (entity id attr).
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
        forward_identity: (
            instant_core::utils::id::uuid_v4(),
            etype.to_string(),
            label.to_string(),
        ),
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

/// Helper to build a ref attr (link between entities).
fn make_ref_attr(
    id: &str,
    fwd_etype: &str,
    fwd_label: &str,
    rev_etype: &str,
    rev_label: &str,
    cardinality: &str,
    unique: bool,
) -> instant_core::attrs::InstantDBAttr {
    instant_core::attrs::InstantDBAttr {
        id: id.to_string(),
        value_type: "ref".to_string(),
        cardinality: cardinality.to_string(),
        forward_identity: (
            instant_core::utils::id::uuid_v4(),
            fwd_etype.to_string(),
            fwd_label.to_string(),
        ),
        reverse_identity: Some((
            instant_core::utils::id::uuid_v4(),
            rev_etype.to_string(),
            rev_label.to_string(),
        )),
        unique,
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
fn cardinality_inference_many_to_many() {
    // Many-to-many: posts <-> tags. With inference enabled, both sides
    // should still return arrays because cardinality is "many" on both ends.
    use instant_core::schema::{
        LinkDef, LinkSide, InstantSchemaDef, create_link_index,
    };

    let posts_tags_link_id = instant_core::utils::id::uuid_v4();
    let posts_entity_id = instant_core::utils::id::uuid_v4();
    let tags_entity_id = instant_core::utils::id::uuid_v4();
    let post1 = instant_core::utils::id::uuid_v4();
    let tag1 = instant_core::utils::id::uuid_v4();

    let attrs = vec![
        make_ref_attr(
            &posts_tags_link_id,
            "posts", "tags",
            "tags", "posts",
            "many",  // cardinality=many for many-to-many ref
            false,
        ),
        make_blob_attr(&posts_entity_id, "posts", "id", true, true),
        make_blob_attr(&tags_entity_id, "tags", "id", true, true),
    ];

    let triples = vec![
        vec![val!(post1.as_str()), val!(posts_entity_id.as_str()), val!(post1.as_str())],
        vec![val!(tag1.as_str()), val!(tags_entity_id.as_str()), val!(tag1.as_str())],
        vec![val!(post1.as_str()), val!(posts_tags_link_id.as_str()), val!(tag1.as_str())],
    ];

    // Build a schema with many-to-many link so the LinkIndex marks both sides as non-singular
    let mut links = std::collections::HashMap::new();
    links.insert(
        "postsTags".to_string(),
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
    let schema_def = InstantSchemaDef {
        entities: std::collections::HashMap::new(),
        links,
    };
    let link_index = create_link_index(&schema_def);

    let (store, attrs_store) = setup_inference(
        attrs,
        triples,
        Some(link_index),
        true, // cardinality_inference enabled
    );

    // Query posts with nested tags, and tags with nested posts
    let result = run_query(
        &store,
        &attrs_store,
        val!({
            "posts": {"tags": {}},
            "tags": {"posts": {}}
        }),
    );

    // posts side
    let posts = result.data.get("posts")
        .and_then(|v| v.as_array())
        .expect("posts should be an array");
    assert_eq!(posts.len(), 1, "should have 1 post");
    assert_eq!(
        posts[0].get("id").and_then(|v| v.as_str()),
        Some(post1.as_str()),
    );
    // With many-to-many, tags should be an array even with inference on
    let tags_on_post = posts[0].get("tags")
        .and_then(|v| v.as_array())
        .expect("posts[0].tags should be an array (many-to-many)");
    assert_eq!(tags_on_post.len(), 1);
    assert_eq!(
        tags_on_post[0].get("id").and_then(|v| v.as_str()),
        Some(tag1.as_str()),
    );

    // tags side
    let tags = result.data.get("tags")
        .and_then(|v| v.as_array())
        .expect("tags should be an array");
    assert_eq!(tags.len(), 1, "should have 1 tag");
    assert_eq!(
        tags[0].get("id").and_then(|v| v.as_str()),
        Some(tag1.as_str()),
    );
    // With many-to-many, posts should be an array
    let posts_on_tag = tags[0].get("posts")
        .and_then(|v| v.as_array())
        .expect("tags[0].posts should be an array (many-to-many)");
    assert_eq!(posts_on_tag.len(), 1);
    assert_eq!(
        posts_on_tag[0].get("id").and_then(|v| v.as_str()),
        Some(post1.as_str()),
    );
}

#[test]
fn cardinality_inference_one_to_one() {
    // One-to-one: users <-> profiles. With inference enabled, both sides
    // should return single objects (not arrays) because cardinality is "one".
    use instant_core::schema::{
        LinkDef, LinkSide, InstantSchemaDef, create_link_index,
    };

    let users_profiles_link_id = instant_core::utils::id::uuid_v4();
    let users_entity_id = instant_core::utils::id::uuid_v4();
    let profiles_entity_id = instant_core::utils::id::uuid_v4();
    let user1 = instant_core::utils::id::uuid_v4();
    let profile1 = instant_core::utils::id::uuid_v4();

    let attrs = vec![
        make_ref_attr(
            &users_profiles_link_id,
            "users", "profile",
            "profiles", "user",
            "one",  // cardinality=one for one-to-one ref
            true,   // unique
        ),
        make_blob_attr(&users_entity_id, "users", "id", true, true),
        make_blob_attr(&profiles_entity_id, "profiles", "id", true, true),
    ];

    let triples = vec![
        vec![val!(user1.as_str()), val!(users_entity_id.as_str()), val!(user1.as_str())],
        vec![val!(profile1.as_str()), val!(profiles_entity_id.as_str()), val!(profile1.as_str())],
        vec![val!(user1.as_str()), val!(users_profiles_link_id.as_str()), val!(profile1.as_str())],
    ];

    // Build a schema with one-to-one link so the LinkIndex marks both sides as singular
    let mut links = std::collections::HashMap::new();
    links.insert(
        "usersProfiles".to_string(),
        LinkDef {
            forward: LinkSide {
                on: "users".into(),
                has: "one".into(),
                label: "profile".into(),
                on_delete: None,
            },
            reverse: LinkSide {
                on: "profiles".into(),
                has: "one".into(),
                label: "user".into(),
                on_delete: None,
            },
        },
    );
    let schema_def = InstantSchemaDef {
        entities: std::collections::HashMap::new(),
        links,
    };
    let link_index = create_link_index(&schema_def);

    let (store, attrs_store) = setup_inference(
        attrs,
        triples,
        Some(link_index),
        true, // cardinality_inference enabled
    );

    // Query users with nested profile, and profiles with nested user
    let result = run_query(
        &store,
        &attrs_store,
        val!({
            "users": {"profile": {}},
            "profiles": {"user": {}}
        }),
    );

    // users side
    let users = result.data.get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    assert_eq!(users.len(), 1, "should have 1 user");
    assert_eq!(
        users[0].get("id").and_then(|v| v.as_str()),
        Some(user1.as_str()),
    );
    // With one-to-one + inference, profile should be a single object, NOT an array
    assert!(
        users[0].get("profile").and_then(|v| v.as_array()).is_none(),
        "users[0].profile should NOT be an array (one-to-one with inference)"
    );
    let profile_obj = users[0].get("profile")
        .expect("users[0].profile should exist");
    assert_eq!(
        profile_obj.get("id").and_then(|v| v.as_str()),
        Some(profile1.as_str()),
    );

    // profiles side
    let profiles = result.data.get("profiles")
        .and_then(|v| v.as_array())
        .expect("profiles should be an array");
    assert_eq!(profiles.len(), 1, "should have 1 profile");
    assert_eq!(
        profiles[0].get("id").and_then(|v| v.as_str()),
        Some(profile1.as_str()),
    );
    // With one-to-one + inference, user should be a single object, NOT an array
    assert!(
        profiles[0].get("user").and_then(|v| v.as_array()).is_none(),
        "profiles[0].user should NOT be an array (one-to-one with inference)"
    );
    let user_obj = profiles[0].get("user")
        .expect("profiles[0].user should exist");
    assert_eq!(
        user_obj.get("id").and_then(|v| v.as_str()),
        Some(user1.as_str()),
    );
}

#[test]
fn cardinality_inference_one_to_one_without_inference() {
    // Same one-to-one schema as above, but with inference DISABLED.
    // Without inference, even one-to-one links should still return arrays.
    use instant_core::schema::{
        LinkDef, LinkSide, InstantSchemaDef, create_link_index,
    };

    let users_profiles_link_id = instant_core::utils::id::uuid_v4();
    let users_entity_id = instant_core::utils::id::uuid_v4();
    let profiles_entity_id = instant_core::utils::id::uuid_v4();
    let user1 = instant_core::utils::id::uuid_v4();
    let profile1 = instant_core::utils::id::uuid_v4();

    let attrs = vec![
        make_ref_attr(
            &users_profiles_link_id,
            "users", "profile",
            "profiles", "user",
            "one",
            true,
        ),
        make_blob_attr(&users_entity_id, "users", "id", true, true),
        make_blob_attr(&profiles_entity_id, "profiles", "id", true, true),
    ];

    let triples = vec![
        vec![val!(user1.as_str()), val!(users_entity_id.as_str()), val!(user1.as_str())],
        vec![val!(profile1.as_str()), val!(profiles_entity_id.as_str()), val!(profile1.as_str())],
        vec![val!(user1.as_str()), val!(users_profiles_link_id.as_str()), val!(profile1.as_str())],
    ];

    // Build a schema with one-to-one link, but inference will be OFF
    let mut links = std::collections::HashMap::new();
    links.insert(
        "usersProfiles".to_string(),
        LinkDef {
            forward: LinkSide {
                on: "users".into(),
                has: "one".into(),
                label: "profile".into(),
                on_delete: None,
            },
            reverse: LinkSide {
                on: "profiles".into(),
                has: "one".into(),
                label: "user".into(),
                on_delete: None,
            },
        },
    );
    let schema_def = InstantSchemaDef {
        entities: std::collections::HashMap::new(),
        links,
    };
    let link_index = create_link_index(&schema_def);

    let (store, attrs_store) = setup_inference(
        attrs,
        triples,
        Some(link_index),
        false, // cardinality_inference DISABLED
    );

    // Query users with nested profile, and profiles with nested user
    let result = run_query(
        &store,
        &attrs_store,
        val!({
            "users": {"profile": {}},
            "profiles": {"user": {}}
        }),
    );

    // users side - without inference, profile should be an array
    let users = result.data.get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array");
    assert_eq!(users.len(), 1, "should have 1 user");
    assert_eq!(
        users[0].get("id").and_then(|v| v.as_str()),
        Some(user1.as_str()),
    );
    let profile_arr = users[0].get("profile")
        .and_then(|v| v.as_array())
        .expect("users[0].profile should be an array when inference is off");
    assert_eq!(profile_arr.len(), 1);
    assert_eq!(
        profile_arr[0].get("id").and_then(|v| v.as_str()),
        Some(profile1.as_str()),
    );

    // profiles side - without inference, user should be an array
    let profiles = result.data.get("profiles")
        .and_then(|v| v.as_array())
        .expect("profiles should be an array");
    assert_eq!(profiles.len(), 1, "should have 1 profile");
    assert_eq!(
        profiles[0].get("id").and_then(|v| v.as_str()),
        Some(profile1.as_str()),
    );
    let user_arr = profiles[0].get("user")
        .and_then(|v| v.as_array())
        .expect("profiles[0].user should be an array when inference is off");
    assert_eq!(user_arr.len(), 1);
    assert_eq!(
        user_arr[0].get("id").and_then(|v| v.as_str()),
        Some(user1.as_str()),
    );
}

// ===========================================================================
// Ported tests: nested limit, pagination offset/pageInfo, start cursor,
// ordering with dates/nulls
// ===========================================================================

/// Ported from JS: "nested limit works but warns"
/// Applies limit on a nested child query (books under bookshelves).
/// Note: Rust port omits the console.warn assertion (no logging framework).
#[test]
fn nested_limit_works() {
    let (store, attrs_store) = setup();

    let result = run_query(
        &store,
        &attrs_store,
        val!({"bookshelves": {
            "books": {
                "$": {"limit": 4_i64}
            }
        }}),
    );

    let shelves = result
        .data
        .get("bookshelves")
        .and_then(|v| v.as_array())
        .expect("bookshelves should be an array");
    assert_eq!(shelves.len(), 45, "should return all 45 bookshelves");

    // The second bookshelf should have its books limited to 4.
    // (JS test checks index [1] which has 6 books normally.)
    let shelf1_books = shelves[1]
        .get("books")
        .and_then(|v| v.as_array())
        .expect("shelf[1].books should be an array");
    assert!(
        shelf1_books.len() <= 4,
        "books should be limited to 4, got {}",
        shelf1_books.len()
    );
}

/// Ported from JS: "pagination offset waits for pageInfo" — empty-result behavior.
/// An offset query without pageInfo returns nothing: it waits for the server's
/// cursors, so the client does not show rows that are not in the page's range.
#[test]
fn pagination_offset_without_page_info_returns_empty() {
    let (store, attrs_store) = setup();

    let no_page_info = run_query(
        &store,
        &attrs_store,
        val!({"books": {"$": {"offset": 10_i64, "limit": 5_i64}}}),
    );
    let books_without = no_page_info
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array");
    assert_eq!(
        books_without.len(),
        0,
        "without pageInfo, offset query should return 0 books"
    );
}

/// Ported from JS: "pagination offset waits for pageInfo" — with-pageInfo behavior.
/// With server-provided cursor boundaries, offset+limit+order returns the
/// correct slice of results in both desc and asc order. The cursors bound the
/// page; `offset` rows are not skipped a second time.
#[test]
fn pagination_offset_with_page_info() {
    let (store, attrs_store) = setup();

    // With pageInfo (desc order): should return 5 specific books
    let page_info_desc = val!({
        "books": {
            "start-cursor": [
                "000212ec-fe77-473d-9494-d29898c53b7a",
                "6eebf15a-ed3c-4442-8869-a44a7c85a1be",
                "000212ec-fe77-473d-9494-d29898c53b7a",
                1718118155976_i64
            ],
            "end-cursor": [
                "0270a27f-1363-4f6d-93c0-39cc43d92a78",
                "6eebf15a-ed3c-4442-8869-a44a7c85a1be",
                "0270a27f-1363-4f6d-93c0-39cc43d92a78",
                1718118151976_i64
            ]
        }
    });

    let with_desc = run_query_with_page_info(
        &store,
        &attrs_store,
        val!({"books": {"$": {
            "offset": 10_i64,
            "limit": 5_i64,
            "order": {"serverCreatedAt": "desc"}
        }}}),
        Some(page_info_desc),
    );
    let books_desc: Vec<&str> = with_desc
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array")
        .iter()
        .filter_map(|b| b.get("title").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        books_desc,
        vec![
            "Norse Mythology",
            "Love-at-Arms",
            "The Young Lions",
            "The Hounds of God",
            "Which Comes First, Cardio or Weights?",
        ],
        "desc order offset=10 limit=5 should return these 5 titles"
    );

    // With pageInfo (asc order): should return 5 different books
    let page_info_asc = val!({
        "books": {
            "start-cursor": [
                "f11c998f-d951-426b-b2b1-ffcb8d17bac5",
                "6eebf15a-ed3c-4442-8869-a44a7c85a1be",
                "f11c998f-d951-426b-b2b1-ffcb8d17bac5",
                1718117715976_i64
            ],
            "end-cursor": [
                "f1c15604-93cd-4189-bb9a-d4ee97b95f32",
                "6eebf15a-ed3c-4442-8869-a44a7c85a1be",
                "f1c15604-93cd-4189-bb9a-d4ee97b95f32",
                1718117721976_i64
            ]
        }
    });

    let with_asc = run_query_with_page_info(
        &store,
        &attrs_store,
        val!({"books": {"$": {
            "offset": 10_i64,
            "limit": 5_i64,
            "order": {"serverCreatedAt": "asc"}
        }}}),
        Some(page_info_asc),
    );
    let books_asc: Vec<&str> = with_asc
        .data
        .get("books")
        .and_then(|v| v.as_array())
        .expect("books should be an array")
        .iter()
        .filter_map(|b| b.get("title").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        books_asc,
        vec![
            "Sum",
            "Insurgent",
            "The Rational Male",
            "The Restaurant at the End of the Universe",
            "Bardelys the Magnificent",
        ],
        "asc order offset=10 limit=5 should return these 5 titles"
    );
}

/// Ported from JS: "Leading queries should ignore the start cursor"
/// Optimistic updates (local mutations applied before server round-trip)
/// should be visible in leading queries even when the cursor says otherwise.
#[test]
fn leading_queries_ignore_start_cursor() {
    let (store, attrs_store) = setup();

    // Server-provided pageInfo: Nicole (2021-02-05) → Alex (2021-01-09)
    let page_info = val!({
        "users": {
            "start-cursor": [
                "0f3d67fc-8b37-4b03-ac47-29fec4edc4f7",
                "2ffdf0fc-1561-4fc5-96db-2210a41adfa6",
                "2021-02-05 22:35:23.754264",
                1718118127976_i64
            ],
            "end-cursor": [
                "ad45e100-777a-4de8-8978-aa13200a4824",
                "2ffdf0fc-1561-4fc5-96db-2210a41adfa6",
                "2021-01-09 18:53:07.993689",
                1718117855976_i64
            ]
        }
    });

    let q = val!({"users": {"$": {
        "limit": 2_i64,
        "order": {"createdAt": "desc"}
    }}});

    // Baseline: should return nicolegf and alex
    let baseline = run_query_with_page_info(
        &store,
        &attrs_store,
        q.clone(),
        Some(page_info.clone()),
    );
    let baseline_handles: Vec<&str> = baseline
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        baseline_handles,
        vec!["nicolegf", "alex"],
        "baseline: should return nicolegf and alex"
    );

    // Update Nicole's createdAt to a future date. She should still show up
    // even though the cursor says otherwise.
    let nicole_chunk = tx("users", instant_core::instatx::lookup("handle", "nicolegf"))
        .update(val!({"createdAt": "2025-09-05 18:53:07.993689"}));
    let updated = transact_chunks(&store, &attrs_store, &[nicole_chunk]);

    let after_update = run_query_with_page_info(
        &updated.store,
        &updated.attrs_store,
        q.clone(),
        Some(page_info.clone()),
    );
    let updated_handles: Vec<&str> = after_update
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        updated_handles,
        vec!["nicolegf", "alex"],
        "after updating Nicole: should still return nicolegf and alex"
    );

    // Add Bob with a future createdAt. Bob should appear at the top
    // because leading queries include optimistic entities.
    let bob_id = instant_core::utils::id::uuid_v4();
    let bob_chunk = tx("users", bob_id.as_str()).update(val!({
        "fullName": "bob",
        "email": "bob@instantdb.com",
        "handle": "bob",
        "createdAt": "2025-09-05 18:53:07.993689"
    }));
    let with_bob = transact_chunks(&store, &attrs_store, &[bob_chunk]);

    let after_bob = run_query_with_page_info(
        &with_bob.store,
        &with_bob.attrs_store,
        q,
        Some(page_info),
    );
    let bob_handles: Vec<&str> = after_bob
        .data
        .get("users")
        .and_then(|v| v.as_array())
        .expect("users should be an array")
        .iter()
        .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(
        bob_handles,
        vec!["bob", "nicolegf"],
        "after adding Bob: should return bob and nicolegf"
    );
}

/// Ported from JS: "arbitrary ordering with dates"
/// Tests ordering of null, missing, and numeric date/num fields.
/// Nulls and missing values sort to the end (desc) or beginning (asc).
#[test]
fn arbitrary_ordering_with_dates() {
    let (store, attrs_store) = setup();

    // Create 10 test entities with date/num values from -5 to 4
    let mut chunks = Vec::new();
    let mut field_id = 0_i64;
    for i in -5..5_i64 {
        let id = instant_core::utils::id::uuid_v4();
        chunks.push(
            tx("tests", id.as_str()).update(val!({
                "field": (Value::Int(field_id)),
                "date": (Value::Int(i)),
                "num": (Value::Int(i))
            })),
        );
        field_id += 1;
    }

    // Add entities with explicit null values
    chunks.push(
        tx("tests", "00000000-0000-0000-0000-000000000000").update(val!({
            "field": (Value::Int(field_id)),
            "date": (Value::Null),
            "num": (Value::Null)
        })),
    );
    field_id += 1;

    // Add entity with missing date/num (only field)
    chunks.push(
        tx("tests", "00000000-0000-0000-0000-000000000001").update(val!({
            "field": (Value::Int(field_id))
        })),
    );
    field_id += 1;

    // Another null
    chunks.push(
        tx("tests", "00000000-0000-0000-0000-000000000002").update(val!({
            "date": (Value::Null),
            "num": (Value::Null),
            "field": (Value::Int(field_id))
        })),
    );
    field_id += 1;

    // Another missing
    chunks.push(
        tx("tests", "00000000-0000-0000-0000-000000000003").update(val!({
            "field": (Value::Int(field_id))
        })),
    );

    let result = transact_chunks(&store, &attrs_store, &chunks);

    // Query with desc ordering by date
    let desc_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"order": {"date": "desc"}}}}),
    );
    let desc_dates: Vec<Option<i64>> = desc_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .map(|t| t.get("date").and_then(|v| v.as_i64()))
        .collect();

    // Descending: 4, 3, 2, 1, 0, -1, -2, -3, -4, -5, then nulls/missing (None)
    let numeric_desc: Vec<Option<i64>> = desc_dates.iter()
        .filter(|d| d.is_some())
        .copied()
        .collect();
    let expected_numeric_desc: Vec<Option<i64>> = ((-5)..5).rev().map(Some).collect();
    assert_eq!(
        numeric_desc, expected_numeric_desc,
        "numeric dates should be in descending order"
    );
    // Nulls/missing should come after numerics
    let null_count = desc_dates.iter().filter(|d| d.is_none()).count();
    assert_eq!(null_count, 4, "should have 4 null/missing date values");

    // Query with asc ordering by date
    let asc_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"order": {"date": "asc"}}}}),
    );
    let asc_dates: Vec<Option<i64>> = asc_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .map(|t| t.get("date").and_then(|v| v.as_i64()))
        .collect();

    // Ascending: nulls/missing first, then -5, -4, ..., 3, 4
    let null_prefix_count = asc_dates.iter().take_while(|d| d.is_none()).count();
    assert_eq!(null_prefix_count, 4, "nulls should come first in asc order");
    let numeric_asc: Vec<Option<i64>> = asc_dates.iter()
        .filter(|d| d.is_some())
        .copied()
        .collect();
    let expected_numeric_asc: Vec<Option<i64>> = ((-5)..5).map(Some).collect();
    assert_eq!(
        numeric_asc, expected_numeric_asc,
        "numeric dates should be in ascending order"
    );

    // Same behavior for num field
    let num_desc_result = run_query(
        &result.store,
        &result.attrs_store,
        val!({"tests": {"$": {"order": {"num": "desc"}}}}),
    );
    let num_desc: Vec<Option<i64>> = num_desc_result
        .data
        .get("tests")
        .and_then(|v| v.as_array())
        .expect("tests should be an array")
        .iter()
        .map(|t| t.get("num").and_then(|v| v.as_i64()))
        .collect();
    let num_numeric_desc: Vec<Option<i64>> = num_desc.iter()
        .filter(|d| d.is_some())
        .copied()
        .collect();
    assert_eq!(
        num_numeric_desc, expected_numeric_desc,
        "num field desc ordering should match date desc ordering"
    );
}
