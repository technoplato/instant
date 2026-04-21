//! ┌─────────────────────────────────────────────────────┐
//! │  DATALOG                                            │
//! │  Variable-based pattern matching over triples       │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  query(store, DatalogQuery)                         │
//! │    │                                                │
//! │    ▼                                                │
//! │  queryWhere(patterns, contexts=[{}])                │
//! │    │  for each pattern:                             │
//! │    │    ├─ or  → union of sub-pattern results       │
//! │    │    ├─ and → intersection of sub-patterns       │
//! │    │    └─ [e,a,v] → querySingle                    │
//! │    │         │                                      │
//! │    │         ▼                                      │
//! │    │    relevant_triples → match_pattern            │
//! │    │         bind ?vars, extend context             │
//! │    ▼                                                │
//! │  actualize(find, contexts) → projected rows         │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: InstaQL compiles user queries into datalog    │
//! │  patterns. Keeping the pattern matcher separate     │
//! │  lets us test query logic without the InstaQL       │
//! │  compiler, and mirrors the JS SDK's module split.   │
//! │                                                     │
//! │  ALTERNATIVES: Embedding pattern matching directly  │
//! │  in InstaQL (rejected: harder to test, less reuse). │
//! │                                                     │
//! │  TESTED BY: datalog::tests (inline),               │
//! │  tests/datalog_test.rs (integration)                │
//! │  EDGE CASES: args-map passthrough ($in, $not),     │
//! │  variable re-binding with conflicting values,       │
//! │  or/and compound patterns, empty where clause       │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/datalog.rs                            │
//! └─────────────────────────────────────────────────────┘
//!
//! Datalog pattern matching engine.
//!
//! Rust port of `datalog.ts` from the InstantDB JS client SDK.
//! Provides variable-based pattern matching over triples, with support
//! for `or` and `and` compound patterns. InstaQL compiles its queries
//! into datalog patterns that this module evaluates.
//!
//! Key types/functions: [`DatalogQuery`], [`query`], [`query_where`].

use std::collections::HashMap;

use crate::store::{get_triples, Store, Triple};
use crate::value::Value;

// ---------------------------------------------------------------------------
// DatalogQuery
// ---------------------------------------------------------------------------

/// A datalog query with `find` (projection) and `where` (patterns) clauses.
pub struct DatalogQuery {
    pub find: Vec<Value>,
    pub where_clauses: Vec<Value>,
}

// ---------------------------------------------------------------------------
// Variable detection
// ---------------------------------------------------------------------------

/// Check if a value is a datalog variable (a string starting with "?").
pub fn is_variable(v: &Value) -> bool {
    v.as_str().map_or(false, |s| s.starts_with('?'))
}

// ---------------------------------------------------------------------------
// Args-map detection
// ---------------------------------------------------------------------------

/// Valid keys that indicate a value is an "args map" (filter object)
/// rather than a concrete value. These are handled by get_triples, not
/// by pattern matching.
const VALID_ARG_MAP_PROPS: &[&str] = &["in", "$in", "$not", "$isNull", "$comparator"];

/// Check if a value is an args map (a filter object like {$in: [...]}).
fn is_args_map(v: &Value) -> bool {
    if let Some(obj) = v.as_object() {
        VALID_ARG_MAP_PROPS.iter().any(|key| obj.contains_key(*key))
    } else {
        false
    }
}

// ---------------------------------------------------------------------------
// Pattern matching
// ---------------------------------------------------------------------------

/// Match a single part of a pattern against a single part of a triple,
/// extending the context with any new variable bindings.
///
/// Returns the updated context if matching succeeds, or None on failure.
fn match_part(
    pattern_part: &Value,
    triple_part: &Value,
    context: &HashMap<Value, Value>,
) -> Option<HashMap<Value, Value>> {
    // If context is "dead" (represented by None at call site), propagate None.
    // Here we receive a reference, so the caller handles the None case.

    // If pattern_part is an object, check if it's an args map
    if pattern_part.is_object() {
        if is_args_map(pattern_part) {
            // Args maps are already filtered by get_triples, so just pass through
            return Some(context.clone());
        }
        // Non-args-map objects don't match
        return None;
    }

    if is_variable(pattern_part) {
        // Variable matching
        if let Some(bound) = context.get(pattern_part) {
            // Already bound: check that the bound value matches the triple part
            match_part(bound, triple_part, context)
        } else {
            // Unbound: bind it
            let mut new_ctx = context.clone();
            new_ctx.insert(pattern_part.clone(), triple_part.clone());
            Some(new_ctx)
        }
    } else {
        // Exact value matching
        if *pattern_part == *triple_part {
            Some(context.clone())
        } else {
            None
        }
    }
}

/// Match a full pattern against a triple, extending the context.
///
/// The pattern and triple are both sequences of values. For each position,
/// the pattern part is matched against the corresponding triple part.
/// Returns the extended context on success, or None on failure.
pub fn match_pattern(
    pattern: &[Value],
    triple: &[Value],
    context: &HashMap<Value, Value>,
) -> Option<HashMap<Value, Value>> {
    let mut ctx = context.clone();
    for (i, pattern_part) in pattern.iter().enumerate() {
        let triple_part = match triple.get(i) {
            Some(t) => t,
            None => return None, // Triple shorter than pattern
        };
        ctx = match match_part(pattern_part, triple_part, &ctx) {
            Some(c) => c,
            None => return None,
        };
    }
    Some(ctx)
}

// ---------------------------------------------------------------------------
// Actualize
// ---------------------------------------------------------------------------

/// Replace variables in a value with their bound values from the context.
/// If the value is an array, recursively actualize each element.
/// If the value is a variable, look it up in the context.
/// Otherwise, return as-is.
fn actualize(context: &HashMap<Value, Value>, find: &Value) -> Value {
    if let Some(arr) = find.as_array() {
        Value::Array(arr.iter().map(|f| actualize(context, f)).collect())
    } else if is_variable(find) {
        context.get(find).cloned().unwrap_or(Value::Null)
    } else {
        find.clone()
    }
}

/// Get relevant triples by actualizing the pattern (replacing bound variables)
/// then querying the store.
fn relevant_triples(
    store: &Store,
    pattern: &[Value],
    context: &HashMap<Value, Value>,
) -> Vec<Triple> {
    let actualized: Vec<Value> = pattern.iter().map(|p| actualize(context, p)).collect();
    get_triples(store, &actualized)
}

// ---------------------------------------------------------------------------
// querySingle
// ---------------------------------------------------------------------------

/// Query a single pattern against the store with a given context.
/// Returns all contexts that extend the given context with matches.
pub fn query_single(
    store: &Store,
    pattern: &[Value],
    context: &HashMap<Value, Value>,
) -> Vec<HashMap<Value, Value>> {
    relevant_triples(store, pattern, context)
        .iter()
        .filter_map(|triple| match_pattern(pattern, triple, context))
        .collect()
}

// ---------------------------------------------------------------------------
// queryWhere
// ---------------------------------------------------------------------------

/// Query a single pattern or compound pattern (or/and) against the store,
/// refining the given contexts.
fn query_pattern(
    store: &Store,
    pattern: &Value,
    contexts: &[HashMap<Value, Value>],
) -> Vec<HashMap<Value, Value>> {
    // Check for "or" pattern: { or: { patterns: [...] } }
    if let Some(or_obj) = pattern.get("or") {
        if let Some(pattern_lists) = or_obj.get("patterns").and_then(|v| v.as_array()) {
            // Union: flatMap over each alternative
            let mut result = Vec::new();
            for patterns_val in pattern_lists {
                if let Some(patterns) = patterns_val.as_array() {
                    let patterns_vec: Vec<Value> = patterns.clone();
                    result.extend(query_where(store, &patterns_vec, Some(contexts.to_vec())));
                }
            }
            return result;
        }
    }

    // Check for "and" pattern: { and: { patterns: [...] } }
    if let Some(and_obj) = pattern.get("and") {
        if let Some(pattern_lists) = and_obj.get("patterns").and_then(|v| v.as_array()) {
            // Intersection: reduce through each alternative
            let mut current_contexts = contexts.to_vec();
            for patterns_val in pattern_lists {
                if let Some(patterns) = patterns_val.as_array() {
                    let patterns_vec: Vec<Value> = patterns.clone();
                    current_contexts =
                        query_where(store, &patterns_vec, Some(current_contexts));
                }
            }
            return current_contexts;
        }
    }

    // Regular triple pattern: should be an array [e, a, v]
    if let Some(pattern_arr) = pattern.as_array() {
        contexts
            .iter()
            .flat_map(|context| query_single(store, pattern_arr, context))
            .collect()
    } else {
        // Unknown pattern shape, pass through
        contexts.to_vec()
    }
}

/// Query multiple patterns (a WHERE clause), threading contexts through each.
///
/// `patterns` is a list where each element is:
/// - A triple pattern [e, a, v] (array)
/// - An object with "or" key for union
/// - An object with "and" key for intersection
///
/// `contexts` defaults to a single empty context [{}] if not provided.
pub fn query_where(
    store: &Store,
    patterns: &[Value],
    contexts: Option<Vec<HashMap<Value, Value>>>,
) -> Vec<HashMap<Value, Value>> {
    let mut current = contexts.unwrap_or_else(|| vec![HashMap::new()]);
    for pattern in patterns {
        current = query_pattern(store, pattern, &current);
    }
    current
}

// ---------------------------------------------------------------------------
// query
// ---------------------------------------------------------------------------

/// Execute a full datalog query.
///
/// 1. Run queryWhere to get all matching contexts.
/// 2. For each context, project the "find" variables.
pub fn query(store: &Store, q: &DatalogQuery) -> Vec<Vec<Value>> {
    let contexts = query_where(store, &q.where_clauses, None);
    contexts
        .iter()
        .map(|ctx| {
            q.find
                .iter()
                .map(|f| actualize(ctx, f))
                .collect()
        })
        .collect()
}

/// Convenience wrapper that takes a Value object with "find" and "where" keys.
pub fn query_from_value(store: &Store, q: &Value) -> Vec<Vec<Value>> {
    let find = q
        .get("find")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let where_clauses = q
        .get("where")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let dq = DatalogQuery {
        find,
        where_clauses,
    };
    query(store, &dq)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attrs::{AttrsStore, InstantDBAttr};
    use crate::store::{create_store, reset_seed};
    use crate::val;

    /// Build a minimal blob attr for testing.
    fn blob_attr(id: &str, etype: &str, label: &str) -> InstantDBAttr {
        InstantDBAttr {
            id: id.into(),
            value_type: "blob".into(),
            cardinality: "one".into(),
            forward_identity: ("fwd".into(), etype.into(), label.into()),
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
            forward_identity: ("fwd".into(), fwd_etype.into(), fwd_label.into()),
            reverse_identity: Some(("rev".into(), rev_etype.into(), rev_label.into())),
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

    /// Set up a mini movie database for testing datalog queries.
    fn setup_movies() -> (Store, AttrsStore, MovieIds) {
        reset_seed();
        let mut attrs = std::collections::HashMap::new();
        attrs.insert("a-title".into(), blob_attr("a-title", "movie", "title"));
        attrs.insert("a-year".into(), blob_attr("a-year", "movie", "year"));
        attrs.insert("a-name".into(), blob_attr("a-name", "person", "name"));
        attrs.insert(
            "a-director".into(),
            ref_attr("a-director", "movie", "director", "director", "movie"),
        );
        attrs.insert(
            "a-cast".into(),
            ref_attr("a-cast", "movie", "cast", "cast", "movie"),
        );

        let attrs_store = AttrsStore::new(attrs, None);

        // People
        let cameron = "person-cameron";
        let arnold = "person-arnold";
        let verhoeven = "person-verhoeven";

        // Movies
        let terminator = "movie-terminator";
        let t2 = "movie-t2";
        let robocop = "movie-robocop";
        let predator = "movie-predator";

        let triples = vec![
            // People
            vec![val!(cameron), val!("a-name"), val!("James Cameron")],
            vec![val!(arnold), val!("a-name"), val!("Arnold Schwarzenegger")],
            vec![val!(verhoeven), val!("a-name"), val!("Paul Verhoeven")],
            // The Terminator
            vec![val!(terminator), val!("a-title"), val!("The Terminator")],
            vec![val!(terminator), val!("a-year"), val!(1984_i64)],
            vec![val!(terminator), val!("a-director"), val!(cameron)],
            vec![val!(terminator), val!("a-cast"), val!(arnold)],
            // T2
            vec![val!(t2), val!("a-title"), val!("Terminator 2")],
            vec![val!(t2), val!("a-year"), val!(1991_i64)],
            vec![val!(t2), val!("a-director"), val!(cameron)],
            vec![val!(t2), val!("a-cast"), val!(arnold)],
            // RoboCop
            vec![val!(robocop), val!("a-title"), val!("RoboCop")],
            vec![val!(robocop), val!("a-year"), val!(1987_i64)],
            vec![val!(robocop), val!("a-director"), val!(verhoeven)],
            // Predator
            vec![val!(predator), val!("a-title"), val!("Predator")],
            vec![val!(predator), val!("a-year"), val!(1987_i64)],
            vec![val!(predator), val!("a-cast"), val!(arnold)],
        ];

        let store = create_store(&attrs_store, &triples, None, None);

        let ids = MovieIds {
            cameron: val!(cameron),
            arnold: val!(arnold),
            verhoeven: val!(verhoeven),
            terminator: val!(terminator),
            t2: val!(t2),
            robocop: val!(robocop),
            predator: val!(predator),
        };

        (store, attrs_store, ids)
    }

    struct MovieIds {
        cameron: Value,
        arnold: Value,
        verhoeven: Value,
        terminator: Value,
        t2: Value,
        robocop: Value,
        predator: Value,
    }

    // -----------------------------------------------------------------------
    // is_variable
    // -----------------------------------------------------------------------

    #[test]
    fn test_is_variable() {
        assert!(is_variable(&val!("?x")));
        assert!(is_variable(&val!("?movieId")));
        assert!(!is_variable(&val!("hello")));
        assert!(!is_variable(&val!(42_i64)));
        assert!(!is_variable(&Value::Null));
    }

    // -----------------------------------------------------------------------
    // matchPattern
    // -----------------------------------------------------------------------

    #[test]
    fn match_pattern_binds_variables() {
        let pattern = vec![val!("?movieId"), val!("movie/director"), val!("?directorId")];
        let triple = vec![val!(200_i64), val!("movie/director"), val!(100_i64)];
        let mut ctx = HashMap::new();
        ctx.insert(val!("?movieId"), val!(200_i64));

        let result = match_pattern(&pattern, &triple, &ctx);
        assert!(result.is_some());
        let ctx = result.unwrap();
        assert_eq!(ctx.get(&val!("?movieId")), Some(&val!(200_i64)));
        assert_eq!(ctx.get(&val!("?directorId")), Some(&val!(100_i64)));
    }

    #[test]
    fn match_pattern_fails_on_mismatch() {
        let pattern = vec![val!("?movieId"), val!("movie/director"), val!("?directorId")];
        let triple = vec![val!(200_i64), val!("movie/director"), val!(100_i64)];
        let mut ctx = HashMap::new();
        ctx.insert(val!("?movieId"), val!(202_i64)); // doesn't match 200

        let result = match_pattern(&pattern, &triple, &ctx);
        assert!(result.is_none());
    }

    #[test]
    fn match_pattern_with_args_map() {
        // Args maps should pass through (already filtered by get_triples)
        let in_val = val!({"$in": [1_i64, 2_i64]});
        let pattern = vec![val!("?e"), val!("?a"), in_val];
        let triple = vec![val!("e1"), val!("a1"), val!(1_i64)];

        let result = match_pattern(&pattern, &triple, &HashMap::new());
        assert!(result.is_some());
        let ctx = result.unwrap();
        assert_eq!(ctx.get(&val!("?e")), Some(&val!("e1")));
        assert_eq!(ctx.get(&val!("?a")), Some(&val!("a1")));
    }

    // -----------------------------------------------------------------------
    // querySingle
    // -----------------------------------------------------------------------

    #[test]
    fn query_single_finds_by_year() {
        let (store, _, ids) = setup_movies();

        let results = query_single(
            &store,
            &[val!("?movieId"), val!("a-year"), val!(1987_i64)],
            &HashMap::new(),
        );

        let movie_ids: Vec<&Value> = results.iter().filter_map(|ctx| ctx.get(&val!("?movieId"))).collect();
        assert_eq!(movie_ids.len(), 2);
        assert!(movie_ids.contains(&&ids.robocop));
        assert!(movie_ids.contains(&&ids.predator));
    }

    // -----------------------------------------------------------------------
    // queryWhere
    // -----------------------------------------------------------------------

    #[test]
    fn query_where_joins_patterns() {
        let (store, _, ids) = setup_movies();

        // Find the director of "The Terminator"
        let results = query_where(
            &store,
            &[
                val!(["?movieId", "a-title", "The Terminator"]),
                val!(["?movieId", "a-director", "?directorId"]),
                val!(["?directorId", "a-name", "?directorName"]),
            ],
            None,
        );

        assert_eq!(results.len(), 1);
        let ctx = &results[0];
        assert_eq!(ctx.get(&val!("?movieId")), Some(&ids.terminator));
        assert_eq!(ctx.get(&val!("?directorId")), Some(&ids.cameron));
        assert_eq!(
            ctx.get(&val!("?directorName")),
            Some(&val!("James Cameron"))
        );
    }

    // -----------------------------------------------------------------------
    // query
    // -----------------------------------------------------------------------

    #[test]
    fn query_projects_find_variables() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?directorName")],
                where_clauses: vec![
                    val!(["?movieId", "a-title", "The Terminator"]),
                    val!(["?movieId", "a-director", "?directorId"]),
                    val!(["?directorId", "a-name", "?directorName"]),
                ],
            },
        );

        assert_eq!(results, vec![vec![val!("James Cameron")]]);
    }

    #[test]
    fn query_find_movie_year() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?year")],
                where_clauses: vec![
                    val!(["?id", "a-title", "RoboCop"]),
                    val!(["?id", "a-year", "?year"]),
                ],
            },
        );

        assert_eq!(results, vec![vec![val!(1987_i64)]]);
    }

    #[test]
    fn query_robocop_director() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?directorName")],
                where_clauses: vec![
                    val!(["?movieId", "a-title", "RoboCop"]),
                    val!(["?movieId", "a-director", "?directorId"]),
                    val!(["?directorId", "a-name", "?directorName"]),
                ],
            },
        );

        assert_eq!(results, vec![vec![val!("Paul Verhoeven")]]);
    }

    #[test]
    fn query_all_triples_count() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?eid"), val!("?attr"), val!("?v")],
                where_clauses: vec![val!(["?eid", "?attr", "?v"])],
            },
        );

        // We inserted 17 triples
        assert_eq!(results.len(), 17);
    }

    #[test]
    fn query_all_values_for_entity() {
        let (store, _, ids) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?value")],
                where_clauses: vec![val!([
                    "movie-terminator",
                    "?attr",
                    "?value"
                ])],
            },
        );

        let values: Vec<Value> = results.into_iter().map(|r| r[0].clone()).collect();
        assert!(values.contains(&val!("The Terminator")));
        assert!(values.contains(&val!(1984_i64)));
        assert!(values.contains(&ids.cameron));
        assert!(values.contains(&ids.arnold));
    }

    #[test]
    fn query_movies_with_arnold() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?movieTitle")],
                where_clauses: vec![
                    val!(["?arnoldId", "a-name", "Arnold Schwarzenegger"]),
                    val!(["?movieId", "a-cast", "?arnoldId"]),
                    val!(["?movieId", "a-title", "?movieTitle"]),
                ],
            },
        );

        let mut titles: Vec<String> = results
            .iter()
            .filter_map(|r| r[0].as_str().map(String::from))
            .collect();
        titles.sort();

        assert_eq!(titles, vec!["Predator", "Terminator 2", "The Terminator"]);
    }

    #[test]
    fn query_directors_of_arnold_movies() {
        let (store, _, _) = setup_movies();

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?directorName"), val!("?movieTitle")],
                where_clauses: vec![
                    val!(["?arnoldId", "a-name", "Arnold Schwarzenegger"]),
                    val!(["?movieId", "a-cast", "?arnoldId"]),
                    val!(["?movieId", "a-title", "?movieTitle"]),
                    val!(["?movieId", "a-director", "?directorId"]),
                    val!(["?directorId", "a-name", "?directorName"]),
                ],
            },
        );

        // Arnold movies with directors: Terminator (Cameron), T2 (Cameron)
        // Predator has no director set in our test data
        let mut pairs: Vec<(String, String)> = results
            .iter()
            .filter_map(|r| {
                Some((r[0].as_str()?.to_string(), r[1].as_str()?.to_string()))
            })
            .collect();
        pairs.sort();

        assert_eq!(
            pairs,
            vec![
                ("James Cameron".into(), "Terminator 2".into()),
                ("James Cameron".into(), "The Terminator".into()),
            ]
        );
    }

    #[test]
    fn query_or_pattern() {
        let (store, _, _) = setup_movies();

        // Find movies from 1984 OR 1987
        let or_pattern = val!({
            "or": {
                "patterns": [
                    [["?movieId", "a-year", 1984_i64]],
                    [["?movieId", "a-year", 1987_i64]]
                ]
            }
        });

        let results = query(
            &store,
            &DatalogQuery {
                find: vec![val!("?movieId")],
                where_clauses: vec![or_pattern],
            },
        );

        // Should get 3 movies: Terminator (1984), RoboCop (1987), Predator (1987)
        assert_eq!(results.len(), 3);
    }

    #[test]
    fn query_from_value_convenience() {
        let (store, _, _) = setup_movies();

        let q = val!({
            "find": ["?title"],
            "where": [["?id", "a-title", "?title"]]
        });

        let results = query_from_value(&store, &q);
        assert_eq!(results.len(), 4); // 4 movies
    }
}
