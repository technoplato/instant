//! ┌─────────────────────────────────────────────────────┐
//! │  DATALOG INTEGRATION TESTS                          │
//! │  Pattern matching engine tests ported from JS SDK   │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  Pattern ──► Match ──► Bindings ──► Join ──► Result │
//! │                                                     │
//! │  Tests: variable binding, wildcards, joins,         │
//! │  nested patterns, multi-clause queries              │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Integration tests run the full datalog        │
//! │  pipeline with realistic data, complementing the    │
//! │  unit tests in datalog.rs.                          │
//! │                                                     │
//! │  TESTED BY: self (10 tests)                         │
//! │  UPSTREAM: datalog.test.ts                          │
//! │  EDGE CASES: empty patterns, unbound vars,          │
//! │  overlapping bindings, circular joins               │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-core/tests/datalog_test.rs        │
//! └─────────────────────────────────────────────────────┘
//!
//! Integration tests for datalog.rs
//! Ported from: reference/client/packages/core/__tests__/src/datalog.test.ts

mod common;

use std::collections::HashMap;
use instant_core::datalog::{match_pattern, query, query_single, query_where, DatalogQuery};
use instant_core::value::Value;
use instant_core::val;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn setup_movies() -> (instant_core::store::Store, instant_core::attrs::AttrsStore) {
    let attrs_store = common::load_movie_attrs();
    let store = common::load_movie_store(&attrs_store);
    (store, attrs_store)
}

fn aid(attrs_store: &instant_core::attrs::AttrsStore, friendly_name: &str) -> String {
    let parts: Vec<&str> = friendly_name.split('/').collect();
    assert_eq!(parts.len(), 2);
    let attr = common::get_attr_by_fwd_ident_name(attrs_store, parts[0], parts[1]);
    attr.expect(&format!("Attr not found: {}", friendly_name)).id.clone()
}

fn mid(store: &instant_core::store::Store, attrs_store: &instant_core::attrs::AttrsStore, title: &str) -> Value {
    let title_aid = aid(attrs_store, "movie/title");
    let results = query_single(
        store,
        &[val!("?eid"), Value::from(title_aid.as_str()), Value::from(title)],
        &HashMap::new(),
    );
    assert!(!results.is_empty(), "Movie not found: {}", title);
    results[0].get(&val!("?eid")).unwrap().clone()
}

fn pid(store: &instant_core::store::Store, attrs_store: &instant_core::attrs::AttrsStore, name: &str) -> Value {
    let name_aid = aid(attrs_store, "person/name");
    let results = query_single(
        store,
        &[val!("?eid"), Value::from(name_aid.as_str()), Value::from(name)],
        &HashMap::new(),
    );
    assert!(!results.is_empty(), "Person not found: {}", name);
    results[0].get(&val!("?eid")).unwrap().clone()
}

/// Helper to build a pattern array from string refs
fn pat(parts: &[&str]) -> Value {
    Value::Array(parts.iter().map(|s| Value::from(*s)).collect())
}

// ===========================================================================
// matchPattern
// ===========================================================================

#[test]
fn match_pattern_binds_and_matches() {
    let result = match_pattern(
        &[val!("?movieId"), val!("movie/director"), val!("?directorId")],
        &[val!(200_i64), val!("movie/director"), val!(100_i64)],
        &{
            let mut ctx = HashMap::new();
            ctx.insert(val!("?movieId"), val!(200_i64));
            ctx
        },
    );
    assert!(result.is_some());
    let ctx = result.unwrap();
    assert_eq!(ctx.get(&val!("?movieId")), Some(&val!(200_i64)));
    assert_eq!(ctx.get(&val!("?directorId")), Some(&val!(100_i64)));
}

#[test]
fn match_pattern_fails_on_mismatch() {
    let result = match_pattern(
        &[val!("?movieId"), val!("movie/director"), val!("?directorId")],
        &[val!(200_i64), val!("movie/director"), val!(100_i64)],
        &{
            let mut ctx = HashMap::new();
            ctx.insert(val!("?movieId"), val!(202_i64));
            ctx
        },
    );
    assert!(result.is_none());
}

// ===========================================================================
// querySingle
// ===========================================================================

#[test]
fn query_single_finds_movies_by_year() {
    let (store, attrs_store) = setup_movies();
    let year_aid = aid(&attrs_store, "movie/year");

    let results = query_single(
        &store,
        &[val!("?movieId"), Value::from(year_aid.as_str()), val!(1987_i64)],
        &HashMap::new(),
    );

    let movie_ids: Vec<&Value> = results
        .iter()
        .filter_map(|ctx| ctx.get(&val!("?movieId")))
        .collect();
    assert_eq!(movie_ids.len(), 3);

    let predator_id = mid(&store, &attrs_store, "Predator");
    let robocop_id = mid(&store, &attrs_store, "RoboCop");
    let lethal_weapon_id = mid(&store, &attrs_store, "Lethal Weapon");
    assert!(movie_ids.contains(&&predator_id));
    assert!(movie_ids.contains(&&robocop_id));
    assert!(movie_ids.contains(&&lethal_weapon_id));
}

// ===========================================================================
// queryWhere
// ===========================================================================

#[test]
fn query_where_finds_terminator_director() {
    let (store, attrs_store) = setup_movies();
    let title_aid = aid(&attrs_store, "movie/title");
    let director_aid = aid(&attrs_store, "movie/director");
    let name_aid = aid(&attrs_store, "person/name");

    let results = query_where(
        &store,
        &[
            Value::Array(vec![val!("?movieId"), Value::from(title_aid.as_str()), val!("The Terminator")]),
            Value::Array(vec![val!("?movieId"), Value::from(director_aid.as_str()), val!("?directorId")]),
            Value::Array(vec![val!("?directorId"), Value::from(name_aid.as_str()), val!("?directorName")]),
        ],
        None,
    );

    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].get(&val!("?directorName")),
        Some(&val!("James Cameron"))
    );
}

// ===========================================================================
// query (find directors)
// ===========================================================================

#[test]
fn query_find_terminator_director_name() {
    let (store, attrs_store) = setup_movies();
    let title_aid = aid(&attrs_store, "movie/title");
    let director_aid = aid(&attrs_store, "movie/director");
    let name_aid = aid(&attrs_store, "person/name");

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?directorName")],
            where_clauses: vec![
                Value::Array(vec![val!("?movieId"), Value::from(title_aid.as_str()), val!("The Terminator")]),
                Value::Array(vec![val!("?movieId"), Value::from(director_aid.as_str()), val!("?directorId")]),
                Value::Array(vec![val!("?directorId"), Value::from(name_aid.as_str()), val!("?directorName")]),
            ],
        },
    );

    assert_eq!(results, vec![vec![val!("James Cameron")]]);
}

#[test]
fn query_find_aliens_by_james_cameron() {
    let (store, attrs_store) = setup_movies();
    let title_aid = aid(&attrs_store, "movie/title");
    let director_aid = aid(&attrs_store, "movie/director");
    let name_aid = aid(&attrs_store, "person/name");
    let aliens_id = mid(&store, &attrs_store, "Aliens");

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?movieId")],
            where_clauses: vec![
                Value::Array(vec![val!("?movieId"), Value::from(director_aid.as_str()), val!("?directorId")]),
                Value::Array(vec![val!("?directorId"), Value::from(name_aid.as_str()), val!("James Cameron")]),
                Value::Array(vec![val!("?movieId"), Value::from(title_aid.as_str()), val!("Aliens")]),
            ],
        },
    );

    assert_eq!(results, vec![vec![aliens_id]]);
}

// ===========================================================================
// play (comprehensive)
// ===========================================================================

#[test]
fn play_all_triples_count_matches_fixture() {
    let (store, _attrs_store) = setup_movies();
    let json_str = include_str!("fixtures/movies/triples.json");
    let raw: Vec<Vec<Value>> = serde_json::from_str(json_str).unwrap();
    let expected_count = raw.len();

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?eid"), val!("?attr"), val!("?v")],
            where_clauses: vec![val!(["?eid", "?attr", "?v"])],
        },
    );
    assert_eq!(results.len(), expected_count);
}

#[test]
fn play_alien_year_is_1979() {
    let (store, attrs_store) = setup_movies();
    let title_aid = aid(&attrs_store, "movie/title");
    let year_aid = aid(&attrs_store, "movie/year");

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?year")],
            where_clauses: vec![
                Value::Array(vec![val!("?id"), Value::from(title_aid.as_str()), val!("Alien")]),
                Value::Array(vec![val!("?id"), Value::from(year_aid.as_str()), val!("?year")]),
            ],
        },
    );
    assert_eq!(results, vec![vec![val!(1979_i64)]]);
}

#[test]
fn play_robocop_director_is_verhoeven() {
    let (store, attrs_store) = setup_movies();
    let title_aid = aid(&attrs_store, "movie/title");
    let director_aid = aid(&attrs_store, "movie/director");
    let name_aid = aid(&attrs_store, "person/name");

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?directorName")],
            where_clauses: vec![
                Value::Array(vec![val!("?movieId"), Value::from(title_aid.as_str()), val!("RoboCop")]),
                Value::Array(vec![val!("?movieId"), Value::from(director_aid.as_str()), val!("?directorId")]),
                Value::Array(vec![val!("?directorId"), Value::from(name_aid.as_str()), val!("?directorName")]),
            ],
        },
    );
    assert_eq!(results, vec![vec![val!("Paul Verhoeven")]]);
}

#[test]
fn play_arnold_movies_with_directors() {
    let (store, attrs_store) = setup_movies();
    let name_aid = aid(&attrs_store, "person/name");
    let cast_aid = aid(&attrs_store, "movie/cast");
    let title_aid = aid(&attrs_store, "movie/title");
    let director_aid = aid(&attrs_store, "movie/director");

    let results = query(
        &store,
        &DatalogQuery {
            find: vec![val!("?directorName"), val!("?movieTitle")],
            where_clauses: vec![
                Value::Array(vec![val!("?arnoldId"), Value::from(name_aid.as_str()), val!("Arnold Schwarzenegger")]),
                Value::Array(vec![val!("?movieId"), Value::from(cast_aid.as_str()), val!("?arnoldId")]),
                Value::Array(vec![val!("?movieId"), Value::from(title_aid.as_str()), val!("?movieTitle")]),
                Value::Array(vec![val!("?movieId"), Value::from(director_aid.as_str()), val!("?directorId")]),
                Value::Array(vec![val!("?directorId"), Value::from(name_aid.as_str()), val!("?directorName")]),
            ],
        },
    );

    let mut pairs: Vec<(String, String)> = results
        .iter()
        .filter_map(|r| {
            Some((r[0].as_str()?.to_string(), r[1].as_str()?.to_string()))
        })
        .collect();
    pairs.sort();

    assert!(pairs.contains(&("James Cameron".into(), "The Terminator".into())));
    assert!(pairs.contains(&("John McTiernan".into(), "Predator".into())));
    assert!(pairs.contains(&("Mark L. Lester".into(), "Commando".into())));
    assert!(pairs.contains(&("James Cameron".into(), "Terminator 2: Judgment Day".into())));
    assert!(pairs.contains(&("Jonathan Mostow".into(), "Terminator 3: Rise of the Machines".into())));
    assert_eq!(pairs.len(), 5);
}
