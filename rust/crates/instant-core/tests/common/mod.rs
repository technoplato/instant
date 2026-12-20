//! ┌─────────────────────────────────────────────────────┐
//! │  TEST COMMON MODULE                                 │
//! │  Shared test fixtures and helpers for instant-core  │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  zeneca_attrs() ──► AttrsStore (sample book DB)     │
//! │  zeneca_data()  ──► Store (populated triples)       │
//! │  run_query()    ──► Execute InstaQL against store   │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: The "zeneca" dataset (books/authors/users)    │
//! │  is used across all integration tests. Centralizing │
//! │  fixture creation prevents duplication.             │
//! │                                                     │
//! │  TESTED BY: used by datalog_test, instaql_test,     │
//! │  instaml_test, store_test                           │
//! │  EDGE CASES: N/A (helper module)                    │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/common/mod.rs          │
//! └─────────────────────────────────────────────────────┘

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::store::{create_store, Store};
use instant_core::value::Value;
use std::collections::HashMap;

/// Load zeneca attrs from fixture JSON (array format).
pub fn load_zeneca_attrs() -> AttrsStore {
    let json_str = include_str!("../fixtures/zeneca/attrs.json");
    let attrs: Vec<InstantDBAttr> = serde_json::from_str(json_str).unwrap();
    let mut map = HashMap::new();
    for attr in attrs {
        map.insert(attr.id.clone(), attr);
    }
    AttrsStore::new(map, None)
}

/// Load zeneca store from fixture triples.
pub fn load_zeneca_store(attrs_store: &AttrsStore) -> Store {
    let json_str = include_str!("../fixtures/zeneca/triples.json");
    let raw: Vec<Vec<Value>> = serde_json::from_str(json_str).unwrap();
    create_store(attrs_store, &raw, None, None)
}

/// Load movie attrs from fixture JSON (object/record format keyed by attr id).
pub fn load_movie_attrs() -> AttrsStore {
    let json_str = include_str!("../fixtures/movies/attrs.json");
    let map: HashMap<String, InstantDBAttr> = serde_json::from_str(json_str).unwrap();
    AttrsStore::new(map, None)
}

/// Load movie store from fixture triples.
pub fn load_movie_store(attrs_store: &AttrsStore) -> Store {
    let json_str = include_str!("../fixtures/movies/triples.json");
    let raw: Vec<Vec<Value>> = serde_json::from_str(json_str).unwrap();
    create_store(attrs_store, &raw, None, None)
}

/// Build a zeneca attr-to-id map: "etype/label" -> attr_id
pub fn zeneca_attr_to_id(attrs_store: &AttrsStore) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for attr in attrs_store.attrs.values() {
        let etype = &attr.forward_identity.1;
        let label = &attr.forward_identity.2;
        map.insert(format!("{}/{}", etype, label), attr.id.clone());
    }
    map
}

/// Get an attr by forward ident name from the attrs store.
pub fn get_attr_by_fwd_ident_name<'a>(
    attrs_store: &'a AttrsStore,
    etype: &str,
    label: &str,
) -> Option<&'a InstantDBAttr> {
    attrs_store.attrs.values().find(|attr| {
        attr.forward_identity.1 == etype && attr.forward_identity.2 == label
    })
}

// ---------------------------------------------------------------------------
// The compact store, held against the reference store
// ---------------------------------------------------------------------------

/// A compact store holding exactly the triples `store` holds.
#[allow(dead_code)]
pub fn compact_of(
    store: &Store,
    attrs_store: &AttrsStore,
) -> instant_core::compact::CompactStore {
    let triples = instant_core::store::get_all_triples(store);
    instant_core::compact::CompactStore::from_triples(
        attrs_store,
        &triples,
        store.cardinality_inference,
        store.use_date_objects,
    )
}

/// Answer `q` from a compact store holding `store`'s triples and hold the
/// answer equal to `expected`, the reference engine's.
///
/// Every test that runs a query through its file's helper calls this, so the
/// whole InstaQL suite is also the compact engine's suite.
#[allow(dead_code)]
pub fn assert_compact_answers_the_same(
    store: &Store,
    attrs_store: &AttrsStore,
    q: &Value,
    page_info: Option<&Value>,
    expected: &instant_core::instaql::QueryResult,
) {
    let compact = compact_of(store, attrs_store);
    let mut attrs = attrs_store.clone();
    let snapshot = instant_core::compact::query(&compact, &mut attrs, page_info, q);
    assert_eq!(
        snapshot.to_value(),
        expected.data,
        "the compact store answers {q} differently from the reference store"
    );
    assert_eq!(
        snapshot.page_info, expected.page_info,
        "the compact store's page info for {q} differs from the reference store's"
    );
    // The same answer as JSON for a subscriber, by the client's conversion.
    assert_eq!(
        snapshot.to_json(),
        instant_core::compact::val::value_to_json(&expected.data),
        "the compact store's JSON for {q} differs from the reference store's"
    );
}
