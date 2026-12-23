//! ┌─────────────────────────────────────────────────────┐
//! │  INSTAQL                                            │
//! │  JSON query compiler → datalog → nested results     │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  User query (JSON):                                 │
//! │  { "users": { "$": { "where": {"name":"Alice"} } } }│
//! │       │                                             │
//! │       ▼  plan()                                     │
//! │  InstaQL plan nodes (where/join/aggregate)          │
//! │       │                                             │
//! │       ▼  datalog patterns                           │
//! │  [?user-0, attr-id-name, "Alice"]                   │
//! │       │                                             │
//! │       ▼  datalog::query_where()                     │
//! │  binding contexts [{?user-0: "uuid-1"}]             │
//! │       │                                             │
//! │       ▼  resolve + assemble                         │
//! │  { "users": [{ "id":"uuid-1", "name":"Alice" }] }  │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: InstaQL is the high-level query language that │
//! │  users write. It must be compiled to datalog for    │
//! │  execution against the triple store. Separate from  │
//! │  datalog.rs so each layer can be tested alone.      │
//! │                                                     │
//! │  ALTERNATIVES: Direct store scan without datalog    │
//! │  (rejected: loses join/variable-binding power);     │
//! │  GraphQL-like parser (rejected: InstaQL is JSON).   │
//! │                                                     │
//! │  TESTED BY: instaql::tests (inline),               │
//! │  tests/instaql_test.rs (integration)                │
//! │  EDGE CASES: nested link traversal, $where/$order/  │
//! │  $limit/$offset, missing attrs → empty result,      │
//! │  aggregate pagination, reverse link resolution      │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │           src/instaql.rs                            │
//! └─────────────────────────────────────────────────────┘
//!
//! InstaQL query engine -- translates JSON queries into datalog and resolves results.
//!
//! This is the Rust port of `instaql.ts` from the InstantDB JS client SDK.
//! It takes a high-level JSON query (e.g. `{"users": {"$": {"where": ...}}}`)
//! and compiles it into datalog patterns, executes them against the triple
//! [`Store`](crate::store::Store), then assembles the results into nested JSON.
//!
//! Key function: [`query`].

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::datalog::{self, DatalogQuery};
use crate::store::{self, Store};
use crate::utils::id::uuid_compare;
use crate::utils::strings::string_compare;
use crate::value::Value;

// ---------------------------------------------------------------------------
// QueryCtx / QueryResult
// ---------------------------------------------------------------------------

/// Context for running an InstaQL query.
pub struct QueryCtx {
    pub store: Store,
    pub attrs_store: AttrsStore,
    pub page_info: Option<Value>,
}

/// Result of running an InstaQL query.
pub struct QueryResult {
    pub data: Value,
    pub page_info: Option<Value>,
}

// ---------------------------------------------------------------------------
// Error types (internal, used for control flow)
// ---------------------------------------------------------------------------

/// Sentinel error: an attribute was not found. Swallowed by the outer query
/// to produce empty results for entities/attrs that don't exist yet.
#[derive(Debug)]
pub(crate) struct AttrNotFoundError;

// ---------------------------------------------------------------------------
// Pattern variable helpers
// ---------------------------------------------------------------------------

static WILDCARD_SEED: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn make_var(etype: &str, level: usize) -> String {
    format!("?{}-{}", etype, level)
}

fn wildcard(friendly_name: &str) -> String {
    let n = WILDCARD_SEED.fetch_add(1, AtomicOrdering::Relaxed);
    format!("?_{}-{}", friendly_name, n)
}

/// Reset the wildcard seed (for deterministic tests).
pub fn reset_wildcard_seed() {
    WILDCARD_SEED.store(0, AtomicOrdering::Relaxed);
}

// ---------------------------------------------------------------------------
// Type alias for patterns
// ---------------------------------------------------------------------------

pub(crate) type Pat = Vec<Value>;

// ---------------------------------------------------------------------------
// Attr lookup helpers
// ---------------------------------------------------------------------------

fn id_attr(attrs_store: &mut AttrsStore, ns: &str) -> Result<InstantDBAttr, AttrNotFoundError> {
    attrs_store
        .get_primary_key_attr(ns)
        .cloned()
        .ok_or(AttrNotFoundError)
}

// ---------------------------------------------------------------------------
// Default WHERE
// ---------------------------------------------------------------------------

/// The pattern every query starts from: the row's id triple. Its fourth
/// place binds the triple's creation time to `?time-<level>`, the variable
/// `make_find` asks for, so rows with no named order sort by when they were
/// created (as `eidWhere` does in the TypeScript client).
fn eid_where(attrs_store: &mut AttrsStore, etype: &str, level: usize) -> Result<Pat, AttrNotFoundError> {
    let id = id_attr(attrs_store, etype)?;
    Ok(vec![
        Value::from(make_var(etype, level)),
        Value::from(id.id.clone()),
        Value::from(make_var(etype, level)),
        Value::from(make_var("time", level)),
    ])
}

fn default_where(attrs_store: &mut AttrsStore, etype: &str, level: usize) -> Result<Vec<Pat>, AttrNotFoundError> {
    Ok(vec![eid_where(attrs_store, etype, level)?])
}

// ---------------------------------------------------------------------------
// replace_in_attr_pat
// ---------------------------------------------------------------------------

fn replace_in_attr_pat(pat: &Pat, needle: &str, v: &Value) -> Pat {
    pat.iter()
        .map(|x| {
            if x.as_str() == Some(needle) {
                v.clone()
            } else {
                x.clone()
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// LIKE matching
// ---------------------------------------------------------------------------

/// Build a segment-based LIKE matcher.
/// `%` matches any sequence of chars, `_` matches any single char,
/// everything else is literal.
#[allow(dead_code)]
fn make_like_matcher(case_sensitive: bool, pattern: &str) -> Box<dyn Fn(&str) -> bool + Send + Sync> {
    let segments = parse_like_segments(pattern);
    let case_sensitive = case_sensitive;

    Box::new(move |value: &str| {
        like_match(&segments, value, case_sensitive)
    })
}

#[allow(dead_code)]
fn regex_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for ch in s.chars() {
        if ".*+?^${}()|[]\\".contains(ch) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[derive(Debug, Clone)]
pub(crate) enum LikeSegment {
    Literal(String),
    AnyOne,   // _
    AnyMany,  // %
}

pub(crate) fn parse_like_segments(pattern: &str) -> Vec<LikeSegment> {
    let mut segments = Vec::new();
    let mut literal = String::new();
    for ch in pattern.chars() {
        match ch {
            '%' => {
                if !literal.is_empty() {
                    segments.push(LikeSegment::Literal(std::mem::take(&mut literal)));
                }
                // Collapse consecutive %
                if !matches!(segments.last(), Some(LikeSegment::AnyMany)) {
                    segments.push(LikeSegment::AnyMany);
                }
            }
            '_' => {
                if !literal.is_empty() {
                    segments.push(LikeSegment::Literal(std::mem::take(&mut literal)));
                }
                segments.push(LikeSegment::AnyOne);
            }
            _ => {
                literal.push(ch);
            }
        }
    }
    if !literal.is_empty() {
        segments.push(LikeSegment::Literal(literal));
    }
    segments
}

pub(crate) fn like_match(segments: &[LikeSegment], text: &str, case_sensitive: bool) -> bool {
    like_match_impl(segments, text, case_sensitive)
}

fn like_match_impl(segments: &[LikeSegment], text: &str, case_sensitive: bool) -> bool {
    if segments.is_empty() {
        return text.is_empty();
    }

    match &segments[0] {
        LikeSegment::AnyMany => {
            let rest = &segments[1..];
            // Try matching rest against every suffix of text (including empty)
            let chars: Vec<char> = text.chars().collect();
            for i in 0..=chars.len() {
                let suffix: String = chars[i..].iter().collect();
                if like_match_impl(rest, &suffix, case_sensitive) {
                    return true;
                }
            }
            false
        }
        LikeSegment::AnyOne => {
            let mut chars = text.chars();
            if chars.next().is_none() {
                return false; // need at least one char
            }
            let rest_text: String = chars.collect();
            like_match_impl(&segments[1..], &rest_text, case_sensitive)
        }
        LikeSegment::Literal(lit) => {
            if case_sensitive {
                if text.starts_with(lit.as_str()) {
                    like_match_impl(&segments[1..], &text[lit.len()..], case_sensitive)
                } else {
                    false
                }
            } else {
                let text_lower = text.to_lowercase();
                let lit_lower = lit.to_lowercase();
                if text_lower.starts_with(&lit_lower) {
                    like_match_impl(&segments[1..], &text[lit.len()..], case_sensitive)
                } else {
                    false
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// parseValue
// ---------------------------------------------------------------------------

/// Convert operator objects ($gt, $gte, $lt, $lte, $like, $ilike) to internal
/// representation that the store's `triples_by_value` can handle.
///
/// A date is the moment it names, and one moment is written in many ways. So
/// whatever is asked of a date is a comparison, a plain value too.
fn parse_value(attr: &InstantDBAttr, v: &Value) -> Value {
    let is_date = attr.checked_data_type.as_deref() == Some("date");
    let obj = match v.as_object() {
        Some(o) => o,
        None if is_date && !v.is_null() => return make_comparator("is", v, true),
        None => return v.clone(),
    };

    // Pass through $in / in
    if let Some(values) = obj.get("$in").or_else(|| obj.get("in")) {
        return if is_date { make_comparator("in", values, true) } else { v.clone() };
    }
    if let (true, Some(not)) = (is_date, obj.get("$not")) {
        return make_comparator("not", not, true);
    }

    if let Some(val) = obj.get("$gt") {
        return make_comparator("gt", val, is_date);
    }
    if let Some(val) = obj.get("$gte") {
        return make_comparator("gte", val, is_date);
    }
    if let Some(val) = obj.get("$lt") {
        return make_comparator("lt", val, is_date);
    }
    if let Some(val) = obj.get("$lte") {
        return make_comparator("lte", val, is_date);
    }
    if let Some(pattern) = obj.get("$like") {
        return make_like_comparator("like", pattern, true);
    }
    if let Some(pattern) = obj.get("$ilike") {
        return make_like_comparator("ilike", pattern, false);
    }

    v.clone()
}

fn make_comparator(op: &str, val: &Value, is_date: bool) -> Value {
    let mut m = BTreeMap::new();
    m.insert("$comparator".to_string(), Value::Bool(true));
    m.insert("$op_type".to_string(), Value::from(op));
    m.insert("$val".to_string(), val.clone());
    m.insert("$is_date".to_string(), Value::Bool(is_date));
    Value::Object(m)
}

/// Whether `held` stands to `named` as a comparison asks ([`make_comparator`]).
///
/// Before and after are said of two values of one kind. Nothing, and a value
/// of another kind, are on neither side: the server compares by the
/// attribute's kind too.
pub(crate) fn compares(op: &str, held: &Value, named: &Value, is_date: bool) -> bool {
    let of = |v: &Value| if is_date { comparable_date(v) } else { v.clone() };
    let held = of(held);
    if op == "in" {
        return named.as_array().is_some_and(|values| values.iter().any(|named| of(named) == held));
    }
    let named = of(named);
    let ordering = held.is_of_one_kind_with(&named).then(|| held.cmp(&named));
    match op {
        "is" => held == named,
        "not" => held != named,
        "gt" => ordering == Some(Ordering::Greater),
        "gte" => matches!(ordering, Some(Ordering::Greater | Ordering::Equal)),
        "lt" => ordering == Some(Ordering::Less),
        "lte" => matches!(ordering, Some(Ordering::Less | Ordering::Equal)),
        _ => false,
    }
}

fn make_like_comparator(op: &str, pattern: &Value, case_sensitive: bool) -> Value {
    let mut m = BTreeMap::new();
    m.insert("$comparator".to_string(), Value::Bool(true));
    m.insert("$op_type".to_string(), Value::from(op));
    m.insert("$val".to_string(), pattern.clone());
    m.insert("$is_date".to_string(), Value::Bool(false));
    m.insert(
        "$case_sensitive".to_string(),
        Value::Bool(case_sensitive),
    );
    Value::Object(m)
}

// ---------------------------------------------------------------------------
// refAttrPat
// ---------------------------------------------------------------------------

/// Given an etype and a link label, find the ref attr and create a pattern.
/// Returns (next_etype, next_level, pattern, attr, is_forward).
pub(crate) fn ref_attr_pat(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    label: &str,
) -> Result<(String, usize, Pat, InstantDBAttr, bool), AttrNotFoundError> {
    let fwd_attr = attrs_store.get_attr_by_fwd_ident(etype, label).cloned();
    let rev_attr = attrs_store.get_attr_by_rev_ident(etype, label).cloned();

    let (attr, is_forward) = match (&fwd_attr, &rev_attr) {
        (Some(a), _) => (a.clone(), true),
        (_, Some(a)) => (a.clone(), false),
        _ => return Err(AttrNotFoundError),
    };

    if attr.value_type != "ref" {
        return Err(AttrNotFoundError);
    }

    let fwd_etype = attr.fwd_etype().to_string();
    let rev_etype = attr
        .rev_etype()
        .map(|s| s.to_string())
        .unwrap_or_default();

    let next_level = level + 1;

    let pat = if is_forward {
        vec![
            Value::from(make_var(&fwd_etype, level)),
            Value::from(attr.id.clone()),
            Value::from(make_var(&rev_etype, next_level)),
            Value::from(wildcard("time")),
        ]
    } else {
        vec![
            Value::from(make_var(&fwd_etype, next_level)),
            Value::from(attr.id.clone()),
            Value::from(make_var(&rev_etype, level)),
            Value::from(wildcard("time")),
        ]
    };

    let next_etype = if is_forward {
        rev_etype
    } else {
        fwd_etype
    };

    Ok((next_etype, next_level, pat, attr, is_forward))
}

// ---------------------------------------------------------------------------
// valueAttrPat
// ---------------------------------------------------------------------------

fn value_attr_pat(
    attrs_store: &mut AttrsStore,
    value_etype: &str,
    value_level: usize,
    value_label: &str,
    v: &Value,
) -> Result<Pat, AttrNotFoundError> {
    let fwd_attr = attrs_store
        .get_attr_by_fwd_ident(value_etype, value_label)
        .cloned();
    let rev_attr = attrs_store
        .get_attr_by_rev_ident(value_etype, value_label)
        .cloned();

    let attr = match fwd_attr.as_ref().or(rev_attr.as_ref()) {
        Some(a) => a,
        None => return Err(AttrNotFoundError),
    };

    // Handle $isNull
    if let Some(is_null_val) = v.get("$isNull") {
        let id_attr = attrs_store
            .get_attr_by_fwd_ident(value_etype, "id")
            .cloned();
        let id_attr = match id_attr {
            Some(a) => a,
            None => return Err(AttrNotFoundError),
        };

        let mut is_null_map = BTreeMap::new();
        is_null_map.insert("attrId".to_string(), Value::from(attr.id.clone()));
        is_null_map.insert("isNull".to_string(), is_null_val.clone());
        is_null_map.insert("reverse".to_string(), Value::Bool(fwd_attr.is_none()));

        let mut outer = BTreeMap::new();
        outer.insert("$isNull".to_string(), Value::Object(is_null_map));

        return Ok(vec![
            Value::from(make_var(value_etype, value_level)),
            Value::from(id_attr.id),
            Value::Object(outer),
            Value::from(wildcard("time")),
        ]);
    }

    if fwd_attr.is_some() {
        Ok(vec![
            Value::from(make_var(value_etype, value_level)),
            Value::from(attr.id.clone()),
            parse_value(attr, v),
            Value::from(wildcard("time")),
        ])
    } else {
        // Reverse: value goes in entity position
        Ok(vec![
            v.clone(),
            Value::from(attr.id.clone()),
            Value::from(make_var(value_etype, value_level)),
            Value::from(wildcard("time")),
        ])
    }
}

// ---------------------------------------------------------------------------
// refAttrPats (chain of ref patterns for dot-notation)
// ---------------------------------------------------------------------------

fn ref_attr_pats(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    refs_path: &[&str],
) -> Result<(String, usize, Vec<Pat>), AttrNotFoundError> {
    let mut current_etype = etype.to_string();
    let mut current_level = level;
    let mut pats = Vec::new();

    for label in refs_path {
        let (next_etype, next_level, pat, _attr, _is_forward) =
            ref_attr_pat(attrs_store, &current_etype, current_level, label)?;
        pats.push(pat);
        current_etype = next_etype;
        current_level = next_level;
    }

    Ok((current_etype, current_level, pats))
}

// ---------------------------------------------------------------------------
// whereCondAttrPats
// ---------------------------------------------------------------------------

fn where_cond_attr_pats(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    path: &[&str],
    v: &Value,
) -> Result<Vec<Pat>, AttrNotFoundError> {
    if path.is_empty() {
        return Ok(Vec::new());
    }

    let refs_path = &path[..path.len() - 1];
    let value_label = path[path.len() - 1];

    let (last_etype, last_level, ref_pats) =
        ref_attr_pats(attrs_store, etype, level, refs_path)?;

    let value_pat =
        value_attr_pat(attrs_store, &last_etype, last_level, value_label, v)?;

    let mut result = ref_pats;
    result.push(value_pat);
    Ok(result)
}

// ---------------------------------------------------------------------------
// whereCondAttrPatsForNullIsTrue
// ---------------------------------------------------------------------------

/// Given a path, returns a list of paths leading up to this path:
/// grow_path(&["a", "b", "c"]) -> [["a"], ["a", "b"], ["a", "b", "c"]]
fn grow_path<'a>(path: &'a [&'a str]) -> Vec<&'a [&'a str]> {
    (1..=path.len()).map(|i| &path[..i]).collect()
}

fn where_cond_attr_pats_for_null_is_true(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    path: &[&str],
) -> Result<Vec<Vec<Pat>>, AttrNotFoundError> {
    let is_null_val = {
        let mut m = BTreeMap::new();
        m.insert("$isNull".to_string(), Value::Bool(true));
        Value::Object(m)
    };

    let mut result = Vec::new();
    for sub_path in grow_path(path) {
        let pats = where_cond_attr_pats(attrs_store, etype, level, sub_path, &is_null_val)?;
        result.push(pats);
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// genMakeVar (namespaced variables for or-clauses)
// ---------------------------------------------------------------------------

fn gen_make_var(_base_etype: &str, _base_level: usize, join_sym: &str, or_idx: usize, x: &str, lvl: usize) -> String {
    let base = make_var(x, lvl);
    if join_sym == base {
        base
    } else {
        format!("{}-{}", base, or_idx)
    }
}

// ---------------------------------------------------------------------------
// parseWhere / parseWhereClauses
// ---------------------------------------------------------------------------

/// Parse where clauses into pattern values. Each entry in the returned vec
/// is either a plain Pat (as Value::Array) or a compound or/and pattern
/// (as Value::Object).
fn parse_where_clauses(
    clause_type: &str, // "or" | "and"
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    where_value: &[Value],
    _base_etype: &str,
    _base_level: usize,
) -> Result<Value, AttrNotFoundError> {
    let join_sym = make_var(etype, level);

    let mut all_patterns = Vec::new();
    for (i, w) in where_value.iter().enumerate() {
        let w_obj = match w.as_object() {
            Some(o) => o,
            None => continue,
        };
        let pats = parse_where_namespaced(
            attrs_store,
            etype,
            level,
            w_obj,
            &join_sym,
            i,
        )?;
        all_patterns.push(Value::Array(pats));
    }

    let mut inner = BTreeMap::new();
    inner.insert("patterns".to_string(), Value::Array(all_patterns));
    inner.insert("joinSym".to_string(), Value::from(join_sym));

    let mut outer = BTreeMap::new();
    outer.insert(clause_type.to_string(), Value::Object(inner));

    Ok(Value::Object(outer))
}

/// Parse a where clause with namespaced variables (for or-clause branches).
fn parse_where_namespaced(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    where_obj: &BTreeMap<String, Value>,
    join_sym: &str,
    or_idx: usize,
) -> Result<Vec<Value>, AttrNotFoundError> {
    let mut result = Vec::new();

    for (k, v) in where_obj {
        if k == "or" {
            if let Some(arr) = v.as_array() {
                let compound = parse_where_clauses(
                    "or", attrs_store, etype, level, arr, etype, level,
                )?;
                result.push(compound);
            }
            continue;
        }
        if k == "and" {
            if let Some(arr) = v.as_array() {
                let compound = parse_where_clauses(
                    "and", attrs_store, etype, level, arr, etype, level,
                )?;
                result.push(compound);
            }
            continue;
        }
        if k == "$entityIdStartsWith" {
            continue;
        }

        let path_strs: Vec<&str> = k.split('.').collect();

        // Normalize $ne to $not
        let v = normalize_ne(v);

        // Handle $not
        if v.get("$not").is_some() {
            let not_pats = where_cond_attr_pats_namespaced(
                attrs_store, etype, level, &path_strs, &v, join_sym, or_idx,
            )?;
            let nil_pats = where_cond_attr_pats_for_null_is_true_namespaced(
                attrs_store, etype, level, &path_strs, join_sym, or_idx,
            )?;

            let ns_join_sym = gen_make_var(etype, level, join_sym, or_idx, etype, level);
            let mut all_patterns = vec![Value::Array(
                not_pats.into_iter().map(Value::Array).collect(),
            )];
            for np in nil_pats {
                all_patterns.push(Value::Array(
                    np.into_iter().map(Value::Array).collect(),
                ));
            }

            let mut inner = BTreeMap::new();
            inner.insert("patterns".to_string(), Value::Array(all_patterns));
            inner.insert("joinSym".to_string(), Value::from(ns_join_sym));

            let mut outer = BTreeMap::new();
            outer.insert("or".to_string(), Value::Object(inner));
            result.push(Value::Object(outer));
            continue;
        }

        // Handle $isNull with multi-segment path
        if let Some(is_null_val) = v.get("$isNull") {
            if is_null_val.as_bool() == Some(true) && path_strs.len() > 1 {
                let nil_pats = where_cond_attr_pats_for_null_is_true_namespaced(
                    attrs_store, etype, level, &path_strs, join_sym, or_idx,
                )?;

                let ns_join_sym =
                    gen_make_var(etype, level, join_sym, or_idx, etype, level);
                let all_patterns: Vec<Value> = nil_pats
                    .into_iter()
                    .map(|np| Value::Array(np.into_iter().map(Value::Array).collect()))
                    .collect();

                let mut inner = BTreeMap::new();
                inner.insert("patterns".to_string(), Value::Array(all_patterns));
                inner.insert("joinSym".to_string(), Value::from(ns_join_sym));

                let mut outer = BTreeMap::new();
                outer.insert("or".to_string(), Value::Object(inner));
                result.push(Value::Object(outer));
                continue;
            }
        }

        // Normal where condition
        let pats = where_cond_attr_pats_namespaced(
            attrs_store, etype, level, &path_strs, &v, join_sym, or_idx,
        )?;
        for p in pats {
            result.push(Value::Array(p));
        }
    }

    Ok(result)
}

/// Normalize $ne to $not
fn normalize_ne(v: &Value) -> Value {
    if let Some(obj) = v.as_object() {
        if let Some(ne_val) = obj.get("$ne") {
            let mut new_obj = obj.clone();
            new_obj.insert("$not".to_string(), ne_val.clone());
            new_obj.remove("$ne");
            return Value::Object(new_obj);
        }
    }
    v.clone()
}

/// Build attr patterns with namespaced variables.
fn where_cond_attr_pats_namespaced(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    path: &[&str],
    v: &Value,
    join_sym: &str,
    or_idx: usize,
) -> Result<Vec<Pat>, AttrNotFoundError> {
    let pats = where_cond_attr_pats(attrs_store, etype, level, path, v)?;
    Ok(namespace_pats(&pats, join_sym, or_idx))
}

fn where_cond_attr_pats_for_null_is_true_namespaced(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    path: &[&str],
    join_sym: &str,
    or_idx: usize,
) -> Result<Vec<Vec<Pat>>, AttrNotFoundError> {
    let pats_list = where_cond_attr_pats_for_null_is_true(attrs_store, etype, level, path)?;
    Ok(pats_list
        .into_iter()
        .map(|pats| namespace_pats(&pats, join_sym, or_idx))
        .collect())
}

fn namespace_pats(pats: &[Pat], join_sym: &str, or_idx: usize) -> Vec<Pat> {
    pats.iter()
        .map(|pat| namespace_pat(pat, join_sym, or_idx))
        .collect()
}

fn namespace_pat(pat: &Pat, join_sym: &str, or_idx: usize) -> Pat {
    pat.iter()
        .map(|v| {
            if let Some(s) = v.as_str() {
                if s.starts_with('?') && s != join_sym {
                    Value::from(format!("{}-{}", s, or_idx))
                } else {
                    v.clone()
                }
            } else {
                v.clone()
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// parseWhere (top-level)
// ---------------------------------------------------------------------------

fn parse_where(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    where_obj: &BTreeMap<String, Value>,
) -> Result<Vec<Value>, AttrNotFoundError> {
    let join_sym = make_var(etype, level);
    let mut result = Vec::new();

    for (k, v) in where_obj {
        if k == "or" {
            if let Some(arr) = v.as_array() {
                let compound = parse_where_clauses(
                    "or", attrs_store, etype, level, arr, etype, level,
                )?;
                result.push(compound);
            }
            continue;
        }
        if k == "and" {
            if let Some(arr) = v.as_array() {
                let compound = parse_where_clauses(
                    "and", attrs_store, etype, level, arr, etype, level,
                )?;
                result.push(compound);
            }
            continue;
        }
        if k == "$entityIdStartsWith" {
            continue;
        }

        let path_strs: Vec<&str> = k.split('.').collect();

        // Normalize $ne to $not
        let v = normalize_ne(v);

        // Handle $not
        if v.get("$not").is_some() {
            let not_pats = where_cond_attr_pats(attrs_store, etype, level, &path_strs, &v)?;
            let nil_pats =
                where_cond_attr_pats_for_null_is_true(attrs_store, etype, level, &path_strs)?;

            let mut all_patterns = vec![Value::Array(
                not_pats.into_iter().map(Value::Array).collect(),
            )];
            for np in nil_pats {
                all_patterns.push(Value::Array(
                    np.into_iter().map(Value::Array).collect(),
                ));
            }

            let mut inner = BTreeMap::new();
            inner.insert("patterns".to_string(), Value::Array(all_patterns));
            inner.insert(
                "joinSym".to_string(),
                Value::from(join_sym.clone()),
            );

            let mut outer = BTreeMap::new();
            outer.insert("or".to_string(), Value::Object(inner));
            result.push(Value::Object(outer));
            continue;
        }

        // Handle $isNull with multi-segment path
        if let Some(is_null_val) = v.get("$isNull") {
            if is_null_val.as_bool() == Some(true) && path_strs.len() > 1 {
                let nil_pats = where_cond_attr_pats_for_null_is_true(
                    attrs_store, etype, level, &path_strs,
                )?;
                let all_patterns: Vec<Value> = nil_pats
                    .into_iter()
                    .map(|np| {
                        Value::Array(np.into_iter().map(Value::Array).collect())
                    })
                    .collect();

                let mut inner = BTreeMap::new();
                inner.insert("patterns".to_string(), Value::Array(all_patterns));
                inner.insert(
                    "joinSym".to_string(),
                    Value::from(join_sym.clone()),
                );

                let mut outer = BTreeMap::new();
                outer.insert("or".to_string(), Value::Object(inner));
                result.push(Value::Object(outer));
                continue;
            }
        }

        let pats = where_cond_attr_pats(attrs_store, etype, level, &path_strs, &v)?;
        for p in pats {
            result.push(Value::Array(p));
        }
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// makeWhere
// ---------------------------------------------------------------------------

pub(crate) fn make_where(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    where_clause: Option<&BTreeMap<String, Value>>,
) -> Result<Vec<Value>, AttrNotFoundError> {
    match where_clause {
        None => {
            let def = default_where(attrs_store, etype, level)?;
            Ok(def.into_iter().map(Value::Array).collect())
        }
        Some(wc) => {
            let mut parsed = parse_where(attrs_store, etype, level, wc)?;
            let def = default_where(attrs_store, etype, level)?;
            parsed.extend(def.into_iter().map(Value::Array));
            Ok(parsed)
        }
    }
}

// ---------------------------------------------------------------------------
// makeFind
// ---------------------------------------------------------------------------

pub(crate) fn make_find(etype: &str, level: usize) -> Vec<Value> {
    vec![
        Value::from(make_var(etype, level)),
        Value::from(make_var("time", level)),
    ]
}

// ---------------------------------------------------------------------------
// withJoin
// ---------------------------------------------------------------------------

fn with_join(where_pats: Vec<Value>, join: Option<&Pat>) -> Vec<Value> {
    match join {
        Some(j) => {
            let mut result = vec![Value::Array(j.clone())];
            result.extend(where_pats);
            result
        }
        None => where_pats,
    }
}

// ---------------------------------------------------------------------------
// compare functions
// ---------------------------------------------------------------------------

/// Compare two values for ordering, with null handling and type awareness.
pub fn compare_order(
    id_a: &str,
    v_a: &Value,
    id_b: &str,
    v_b: &Value,
    data_type: Option<&str>,
) -> Ordering {
    let a_null = v_a.is_null();
    let b_null = v_b.is_null();

    if (v_a == v_b) || (a_null && b_null) {
        return uuid_compare(id_a, id_b);
    }

    if b_null {
        return Ordering::Greater;
    }
    if a_null {
        return Ordering::Less;
    }

    compare_disparate_values(v_a, v_b, data_type)
}

fn compare_disparate_values(a: &Value, b: &Value, data_type: Option<&str>) -> Ordering {
    if data_type == Some("string") {
        if let (Some(sa), Some(sb)) = (a.as_str(), b.as_str()) {
            return string_compare(sa, sb);
        }
    }
    a.cmp(b)
}

fn compare_order_triples(
    id_a: &str,
    v_a: &Value,
    id_b: &str,
    v_b: &Value,
    data_type: Option<&str>,
) -> Ordering {
    compare_order(id_a, v_a, id_b, v_b, data_type)
}

/// The moment a date in text names, in milliseconds since 1970, when the
/// text is a date. TypeScript's `comparableDate` is `new Date(x).getTime()`.
///
/// The form the server and `Date.prototype.toISOString` write
/// (`2024-01-01T00:00:00.000Z`) is read here with no allocation, because an
/// order by a date attribute asks this once per row. Every other form goes
/// to the SDK's own date reader.
pub(crate) fn date_ms(text: &str) -> Option<f64> {
    iso_utc_ms(text.as_bytes())
        .or_else(|| crate::utils::dates::coerce_to_date_ms(text).ok())
        .map(|ms| ms as f64)
}

/// `YYYY-MM-DDTHH:MM:SS[.fff…]Z`, exactly.
fn iso_utc_ms(b: &[u8]) -> Option<i64> {
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (&last, body) = b.split_last()?;
    if last != b'Z' {
        return None;
    }
    let number = |from: usize, to: usize| -> Option<i64> {
        body.get(from..to)?.iter().try_fold(0_i64, |n, c| {
            c.is_ascii_digit().then(|| n * 10 + i64::from(c - b'0'))
        })
    };
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let (hour, minute, second) = (number(11, 13)?, number(14, 16)?, number(17, 19)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let millis = match body.get(19..)? {
        [] => 0,
        [b'.', digits @ ..] if !digits.is_empty() && digits.iter().all(u8::is_ascii_digit) => {
            // Milliseconds are the first three digits; any more are finer
            // than a date's value and are dropped, as `Date` drops them.
            let mut ms = 0_i64;
            for i in 0..3 {
                ms = ms * 10 + digits.get(i).map_or(0, |d| i64::from(d - b'0'));
            }
            ms
        }
        _ => return None,
    };
    // Days from 1970-01-01 to the civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let year_of_era = y.rem_euclid(400);
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Some(((days * 24 + hour) * 60 + minute) * 60_000 + second * 1000 + millis)
}

/// A date's order value: the moment it names, as a number. A number is
/// milliseconds already; text is read as a date. Text that is no date is
/// left as it is and orders as text.
fn comparable_date(v: &Value) -> Value {
    if v.is_null() {
        return Value::Null;
    }
    if let Some(n) = v.as_f64() {
        Value::from(n)
    } else if let Some(ms) = v.as_str().and_then(date_ms) {
        Value::from(ms)
    } else {
        v.clone()
    }
}

// ---------------------------------------------------------------------------
// Cursor comparison
// ---------------------------------------------------------------------------

fn compare_to_cursor(
    cursor: &[Value],
    order_attr: &InstantDBAttr,
    id: &str,
    v: &Value,
) -> Ordering {
    let c_e = cursor.first().and_then(|v| v.as_str()).unwrap_or("");
    let c_v = cursor.get(2).cloned().unwrap_or(Value::Null);

    if order_attr.fwd_label() == "id" {
        let c_t = cursor.get(3).cloned().unwrap_or(Value::Null);
        return compare_order_triples(id, v, c_e, &c_t, None);
    }

    let data_type = order_attr.checked_data_type.as_deref();
    let v_new = if data_type == Some("date") {
        comparable_date(v)
    } else {
        v.clone()
    };
    let c_v_new = if data_type == Some("date") {
        comparable_date(&c_v)
    } else {
        c_v
    };

    compare_order_triples(id, &v_new, c_e, &c_v_new, data_type)
}

pub(crate) fn is_before(
    start_cursor: &[Value],
    order_attr: &InstantDBAttr,
    direction: &str,
    id: &str,
    v: &Value,
) -> bool {
    let cmp = compare_to_cursor(start_cursor, order_attr, id, v);
    if direction == "desc" {
        cmp == Ordering::Greater
    } else {
        cmp == Ordering::Less
    }
}

pub(crate) fn is_after(
    end_cursor: &[Value],
    order_attr: &InstantDBAttr,
    direction: &str,
    id: &str,
    v: &Value,
) -> bool {
    let cmp = compare_to_cursor(end_cursor, order_attr, id, v);
    if direction == "desc" {
        cmp == Ordering::Less
    } else {
        cmp == Ordering::Greater
    }
}

// ---------------------------------------------------------------------------
// Order attr resolution
// ---------------------------------------------------------------------------

fn order_attr_from_cursor(
    attrs_store: &mut AttrsStore,
    cursor: &[Value],
) -> Option<InstantDBAttr> {
    let cursor_attr_id = cursor.get(1).and_then(|v| v.as_str())?;
    attrs_store.get_attr(cursor_attr_id).cloned()
}

fn order_attr_from_order(
    attrs_store: &mut AttrsStore,
    etype: &str,
    order: &BTreeMap<String, Value>,
) -> Option<InstantDBAttr> {
    let label = order.keys().next()?;
    attrs_store.get_attr_by_fwd_ident(etype, label).cloned()
}

pub(crate) fn get_order_attr(
    attrs_store: &mut AttrsStore,
    etype: &str,
    cursor: Option<&Vec<Value>>,
    order: Option<&BTreeMap<String, Value>>,
) -> Option<InstantDBAttr> {
    if let Some(c) = cursor {
        return order_attr_from_cursor(attrs_store, c);
    }
    if let Some(o) = order {
        return order_attr_from_order(attrs_store, etype, o);
    }
    None
}

// ---------------------------------------------------------------------------
// objectAttrs - determine which attrs to include in result objects
// ---------------------------------------------------------------------------

fn object_attrs(
    attrs_store: &mut AttrsStore,
    etype: &str,
    fields: Option<&Vec<Value>>,
) -> Option<HashMap<String, InstantDBAttr>> {
    match fields {
        None => attrs_store.get_blob_attrs(etype).cloned(),
        Some(field_list) => {
            let mut attrs = HashMap::new();
            for field_val in field_list {
                if let Some(field_name) = field_val.as_str() {
                    if let Some(attr) = attrs_store
                        .get_attr_by_fwd_ident(etype, field_name)
                        .cloned()
                    {
                        if attr.is_blob() {
                            let label = attr.fwd_label().to_string();
                            attrs.insert(label, attr);
                        }
                    }
                }
            }
            // Always include "id"
            if !attrs.contains_key("id") {
                if let Some(attr) = attrs_store
                    .get_attr_by_fwd_ident(etype, "id")
                    .cloned()
                {
                    let label = attr.fwd_label().to_string();
                    attrs.insert(label, attr);
                }
            }
            Some(attrs)
        }
    }
}

// ---------------------------------------------------------------------------
// determineDirection / isLeading
// ---------------------------------------------------------------------------

pub(crate) fn determine_direction(form: &BTreeMap<String, Value>) -> &'static str {
    let order_opts = form
        .get("$")
        .and_then(|d| d.get("order"))
        .and_then(|o| o.as_object());

    match order_opts {
        None => "asc",
        Some(o) => {
            if let Some((_, v)) = o.iter().next() {
                match v.as_str() {
                    Some("desc") => "desc",
                    _ => "asc",
                }
            } else {
                "asc"
            }
        }
    }
}

/// A "leading" query starts at the beginning of its order: it has no
/// `offset`, `before` or `after`. Any other is a page the server cut, and
/// only the server's cursors say which of the rows held are in it.
pub(crate) fn is_leading(form: &BTreeMap<String, Value>) -> bool {
    let dollar = match form.get("$").and_then(|d| d.as_object()) {
        Some(d) => d,
        None => return true,
    };
    // An offset of zero skips nothing (TypeScript's `!offset`).
    let has_offset = dollar
        .get("offset")
        .is_some_and(|v| !v.is_null() && v.as_f64() != Some(0.0));
    let has_before = dollar.get("before").map_or(false, |v| !v.is_null());
    let has_after = dollar.get("after").map_or(false, |v| !v.is_null());
    !has_offset && !has_before && !has_after
}

// ---------------------------------------------------------------------------
// runDatalogAndReturnObjects
// ---------------------------------------------------------------------------

/// An ordered map that preserves insertion order, used to maintain
/// the sort order of query results (BTreeMap would re-sort by key).
type OrderedObjects = Vec<(String, Value)>;

/// The ids a query has already looked at, so that a row which matched more
/// than once is kept once, in the place of its first match. One hash probe
/// per row, whatever the size of the result.
#[derive(Default)]
struct SeenIds<'a>(HashSet<&'a str>);

impl<'a> SeenIds<'a> {
    /// Record `id`; `true` if this is the first time it is seen.
    fn first_time(&mut self, id: &'a str) -> bool {
        crate::probe::count_dedup_probe();
        self.0.insert(id)
    }
}

fn run_datalog_and_return_objects(
    store: &Store,
    attrs_store: &mut AttrsStore,
    etype: &str,
    page_info: Option<&Value>,
    form: &BTreeMap<String, Value>,
    where_pats: Vec<Value>,
    find: Vec<Value>,
    fields: Option<&Vec<Value>>,
) -> OrderedObjects {
    let order = form
        .get("$")
        .and_then(|d| d.get("order"))
        .and_then(|o| o.as_object());

    let is_leading_query = is_leading(form);
    let direction = determine_direction(form);

    let dq = DatalogQuery {
        find,
        where_clauses: where_pats,
    };

    let raw_results = datalog::query(store, &dq);

    // Get start/end cursors from page_info
    let start_cursor = page_info
        .and_then(|pi| pi.get("start-cursor"))
        .and_then(|c| c.as_array())
        .cloned();
    let end_cursor = page_info
        .and_then(|pi| pi.get("end-cursor"))
        .and_then(|c| c.as_array())
        .cloned();

    let order_attr = get_order_attr(
        attrs_store,
        etype,
        start_cursor.as_ref(),
        order,
    );

    // Build id_vecs: [(id_string, order_value)]
    let mut id_vecs: Vec<(String, Value)> = raw_results
        .iter()
        .filter_map(|row| {
            let id = row.first()?;
            let id_str = id.as_str()?;
            Some((id_str.to_string(), row.get(1).cloned().unwrap_or(Value::Null)))
        })
        .collect();

    // If we have an order attr that's not "id", look up the order value
    if let Some(ref oa) = order_attr {
        if oa.fwd_label() != "id" {
            let is_date = oa.checked_data_type.as_deref() == Some("date");
            let a = Value::from(oa.id.clone());
            id_vecs = id_vecs
                .into_iter()
                .map(|(id_str, _)| {
                    let eid = Value::from(id_str.as_str());
                    let mut v = store
                        .eav
                        .get(&eid)
                        .and_then(|e_map| e_map.get(&a))
                        .and_then(|v_map| v_map.values().next())
                        .and_then(|triple| triple.get(2))
                        .cloned()
                        .unwrap_or(Value::Null);
                    if is_date {
                        v = comparable_date(&v);
                    }
                    (id_str, v)
                })
                .collect();
        }
    }

    let data_type = order_attr
        .as_ref()
        .and_then(|oa| oa.checked_data_type.as_deref());

    // Sort
    if direction == "asc" {
        id_vecs.sort_by(|(id_a, v_a), (id_b, v_b)| {
            compare_order_triples(id_a, v_a, id_b, v_b, data_type)
        });
    } else {
        id_vecs.sort_by(|(id_a, v_a), (id_b, v_b)| {
            compare_order_triples(id_b, v_b, id_a, v_a, data_type)
        });
    }

    // Build objects (preserving sort order via Vec)
    let blob_attrs = object_attrs(attrs_store, etype, fields);
    let mut objects: OrderedObjects = Vec::new();
    let mut seen = SeenIds::default();

    for (id_str, order_val) in &id_vecs {
        if !seen.first_time(id_str) {
            continue;
        }

        // Start cursor filtering
        if !is_leading_query {
            if let (Some(ref sc), Some(ref oa)) = (&start_cursor, &order_attr) {
                if is_before(sc, oa, direction, id_str, order_val) {
                    continue;
                }
            }
        }

        // End cursor filtering. Only a page is cut at its end: a query from
        // the beginning shows a row written locally past the last row the
        // server sent, and its limit keeps the count.
        if !is_leading_query {
            if let (Some(ref ec), Some(ref oa)) = (&end_cursor, &order_attr) {
                if is_after(ec, oa, direction, id_str, order_val) {
                    continue;
                }
            }
        }

        let eid = Value::from(id_str.as_str());
        let obj = store::get_as_object(store, blob_attrs.as_ref(), &eid);
        if obj.is_object() {
            objects.push((id_str.clone(), obj));
        }
    }

    objects
}

// ---------------------------------------------------------------------------
// resolveObjects
// ---------------------------------------------------------------------------

struct QueryOneOpts<'a> {
    etype: String,
    level: usize,
    form: BTreeMap<String, Value>,
    join: Option<Pat>,
    page_info: Option<&'a Value>,
}

fn resolve_objects(
    store: &Store,
    attrs_store: &mut AttrsStore,
    opts: &QueryOneOpts<'_>,
) -> Result<OrderedObjects, AttrNotFoundError> {
    // If not leading and no start-cursor in pageInfo, return empty
    if !is_leading(&opts.form) {
        let has_start_cursor = opts
            .page_info
            .and_then(|pi| pi.get("start-cursor"))
            .map_or(false, |c| !c.is_null());
        if !has_start_cursor {
            return Ok(Vec::new());
        }
    }

    let where_clause = opts
        .form
        .get("$")
        .and_then(|d| d.get("where"))
        .and_then(|w| w.as_object());

    let where_pats = make_where(attrs_store, &opts.etype, opts.level, where_clause)?;
    let where_pats = with_join(where_pats, opts.join.as_ref());
    let find = make_find(&opts.etype, opts.level);

    let fields = opts
        .form
        .get("$")
        .and_then(|d| d.get("fields"))
        .and_then(|f| f.as_array());

    let objs = run_datalog_and_return_objects(
        store,
        attrs_store,
        &opts.etype,
        opts.page_info,
        &opts.form,
        where_pats,
        find,
        fields,
    );

    // `offset` is not applied here. The server skipped those rows before it
    // sent the page, and the page's cursors (above) keep the answer to its
    // range; skipping again would drop rows of the page itself.

    // Apply limit
    let limit = opts
        .form
        .get("$")
        .and_then(|d| {
            d.get("limit")
                .or_else(|| d.get("first"))
                .or_else(|| d.get("last"))
        })
        .and_then(|v| v.as_i64());

    if let Some(limit) = limit {
        let limit = limit as usize;
        if objs.len() <= limit {
            return Ok(objs);
        }
        let truncated: OrderedObjects = objs.into_iter().take(limit).collect();
        return Ok(truncated);
    }

    Ok(objs)
}

fn guarded_resolve_objects(
    store: &Store,
    attrs_store: &mut AttrsStore,
    opts: &QueryOneOpts<'_>,
) -> OrderedObjects {
    match resolve_objects(store, attrs_store, opts) {
        Ok(objs) => objs,
        Err(AttrNotFoundError) => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// makeJoin
// ---------------------------------------------------------------------------

fn make_join(
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    label: &str,
    eid: &str,
) -> Result<(String, usize, Pat, InstantDBAttr, bool), AttrNotFoundError> {
    let (next_etype, next_level, pat, attr, is_forward) =
        ref_attr_pat(attrs_store, etype, level, label)?;
    let etype_var = make_var(etype, level);
    let actualized = replace_in_attr_pat(&pat, &etype_var, &Value::from(eid));
    Ok((next_etype, next_level, actualized, attr, is_forward))
}

// ---------------------------------------------------------------------------
// extendObjects
// ---------------------------------------------------------------------------

fn extend_objects(
    store: &Store,
    attrs_store: &mut AttrsStore,
    etype: &str,
    level: usize,
    form: &BTreeMap<String, Value>,
    objects: OrderedObjects,
) -> Vec<Value> {
    let child_queries: Vec<&String> = form.keys().filter(|c| c.as_str() != "$").collect();

    if child_queries.is_empty() {
        return objects.into_iter().map(|(_, v)| v).collect();
    }

    objects
        .into_iter()
        .map(|(eid, parent)| {
            let mut merged = parent
                .as_object()
                .cloned()
                .unwrap_or_else(BTreeMap::new);

            for label in &child_queries {
                let is_singular = store
                    .cardinality_inference
                    .unwrap_or(false)
                    && attrs_store
                        .link_index
                        .as_ref()
                        .and_then(|li| li.get(etype))
                        .and_then(|labels| labels.get(label.as_str()))
                        .map_or(false, |info| info.is_singular);

                let child_form = form
                    .get(label.as_str())
                    .and_then(|v| v.as_object())
                    .cloned()
                    .unwrap_or_default();

                match make_join(attrs_store, etype, level, label, &eid) {
                    Ok((next_etype, next_level, join, _attr, _is_forward)) => {
                        let child_opts = QueryOneOpts {
                            etype: next_etype,
                            level: next_level,
                            form: child_form,
                            join: Some(join),
                            page_info: None,
                        };

                        let children_array = query_one(store, attrs_store, &child_opts);

                        if is_singular {
                            let child = children_array.into_iter().next().unwrap_or(Value::Null);
                            merged.insert(label.to_string(), child);
                        } else {
                            merged.insert(
                                label.to_string(),
                                Value::Array(children_array),
                            );
                        }
                    }
                    Err(AttrNotFoundError) => {
                        if is_singular {
                            merged.insert(label.to_string(), Value::Null);
                        } else {
                            merged.insert(label.to_string(), Value::Array(vec![]));
                        }
                    }
                }
            }

            Value::Object(merged)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// queryOne
// ---------------------------------------------------------------------------

fn query_one(
    store: &Store,
    attrs_store: &mut AttrsStore,
    opts: &QueryOneOpts<'_>,
) -> Vec<Value> {
    let objects = guarded_resolve_objects(store, attrs_store, opts);
    extend_objects(
        store,
        attrs_store,
        &opts.etype,
        opts.level,
        &opts.form,
        objects,
    )
}

// ---------------------------------------------------------------------------
// formatPageInfo
// ---------------------------------------------------------------------------

pub(crate) fn format_page_info(page_info: &Value) -> Value {
    let pi_obj = match page_info.as_object() {
        Some(o) => o,
        None => return Value::Null,
    };

    let mut result = BTreeMap::new();
    for (k, v) in pi_obj {
        let v_obj = match v.as_object() {
            Some(o) => o,
            None => continue,
        };
        let mut entry = BTreeMap::new();
        if let Some(sc) = v_obj.get("start-cursor") {
            entry.insert("startCursor".to_string(), sc.clone());
        }
        if let Some(ec) = v_obj.get("end-cursor") {
            entry.insert("endCursor".to_string(), ec.clone());
        }
        if let Some(hn) = v_obj.get("has-next-page?") {
            entry.insert("hasNextPage".to_string(), hn.clone());
        }
        if let Some(hp) = v_obj.get("has-previous-page?") {
            entry.insert("hasPreviousPage".to_string(), hp.clone());
        }
        result.insert(k.clone(), Value::Object(entry));
    }
    Value::Object(result)
}

// ---------------------------------------------------------------------------
// query (main entry point)
// ---------------------------------------------------------------------------

/// Execute an InstaQL query.
///
/// `q` is a Value::Object like:
/// ```json
/// {
///   "users": {
///     "$": { "where": { "handle": "joe" }, "order": { "createdAt": "desc" }, "limit": 10 },
///     "bookshelves": { "books": {} }
///   }
/// }
/// ```
pub fn query(ctx: &mut QueryCtx, q: &Value) -> QueryResult {
    query_with(&ctx.store, &mut ctx.attrs_store, ctx.page_info.as_ref(), q)
}

/// Execute an InstaQL query against a store the caller keeps.
///
/// The same as [`query`], for a caller that holds the store and should not
/// have to copy it into a [`QueryCtx`] to read it. `attrs_store` is mutable
/// only so that its lookup tables can be built on first use; a query never
/// changes the attributes themselves.
pub fn query_with(
    store: &Store,
    attrs_store: &mut AttrsStore,
    page_info: Option<&Value>,
    q: &Value,
) -> QueryResult {
    crate::probe::count_query_run();
    let q_obj = match q.as_object() {
        Some(o) => o,
        None => {
            return QueryResult {
                data: Value::Object(BTreeMap::new()),
                page_info: None,
            };
        }
    };

    let mut data = BTreeMap::new();

    for (k, v) in q_obj {
        // Skip aggregate keys and $$ruleParams
        if k == "$$ruleParams" {
            continue;
        }

        let form = v.as_object().cloned().unwrap_or_default();

        let entity_page_info = page_info.and_then(|pi| pi.get(k));

        let opts = QueryOneOpts {
            etype: k.clone(),
            form,
            level: 0,
            join: None,
            page_info: entity_page_info,
        };

        let result_array = query_one(store, attrs_store, &opts);
        data.insert(k.clone(), Value::Array(result_array));
    }

    let page_info = page_info.map(format_page_info);

    QueryResult {
        data: Value::Object(data),
        page_info,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{create_store, reset_seed};
    use crate::val;
    use std::collections::HashMap;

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

    /// Set up a users + posts + comments database.
    fn setup_users_posts() -> (Store, AttrsStore) {
        reset_seed();
        reset_wildcard_seed();

        let mut attrs = HashMap::new();
        attrs.insert("a-user-id".into(), blob_attr("a-user-id", "users", "id"));
        attrs.insert("a-user-handle".into(), blob_attr("a-user-handle", "users", "handle"));
        attrs.insert("a-user-name".into(), blob_attr("a-user-name", "users", "name"));
        attrs.insert("a-user-created".into(), blob_attr("a-user-created", "users", "createdAt"));
        attrs.insert("a-post-id".into(), blob_attr("a-post-id", "posts", "id"));
        attrs.insert("a-post-title".into(), blob_attr("a-post-title", "posts", "title"));
        attrs.insert(
            "a-post-author".into(),
            ref_attr("a-post-author", "posts", "author", "users", "posts"),
        );
        attrs.insert("a-comment-id".into(), blob_attr("a-comment-id", "comments", "id"));
        attrs.insert("a-comment-body".into(), blob_attr("a-comment-body", "comments", "body"));
        attrs.insert(
            "a-comment-post".into(),
            ref_attr("a-comment-post", "comments", "post", "posts", "comments"),
        );

        let attrs_store = AttrsStore::new(attrs, None);

        let triples = vec![
            // User 1
            vec![val!("user-1"), val!("a-user-id"), val!("user-1")],
            vec![val!("user-1"), val!("a-user-handle"), val!("alice")],
            vec![val!("user-1"), val!("a-user-name"), val!("Alice Smith")],
            vec![val!("user-1"), val!("a-user-created"), val!(1000_i64)],
            // User 2
            vec![val!("user-2"), val!("a-user-id"), val!("user-2")],
            vec![val!("user-2"), val!("a-user-handle"), val!("bob")],
            vec![val!("user-2"), val!("a-user-name"), val!("Bob Jones")],
            vec![val!("user-2"), val!("a-user-created"), val!(2000_i64)],
            // User 3
            vec![val!("user-3"), val!("a-user-id"), val!("user-3")],
            vec![val!("user-3"), val!("a-user-handle"), val!("charlie")],
            vec![val!("user-3"), val!("a-user-name"), val!("Charlie Brown")],
            vec![val!("user-3"), val!("a-user-created"), val!(3000_i64)],
            // Post 1 by Alice
            vec![val!("post-1"), val!("a-post-id"), val!("post-1")],
            vec![val!("post-1"), val!("a-post-title"), val!("Hello World")],
            vec![val!("post-1"), val!("a-post-author"), val!("user-1")],
            // Post 2 by Bob
            vec![val!("post-2"), val!("a-post-id"), val!("post-2")],
            vec![val!("post-2"), val!("a-post-title"), val!("Goodbye World")],
            vec![val!("post-2"), val!("a-post-author"), val!("user-2")],
            // Post 3 by Alice
            vec![val!("post-3"), val!("a-post-id"), val!("post-3")],
            vec![val!("post-3"), val!("a-post-title"), val!("Another Post")],
            vec![val!("post-3"), val!("a-post-author"), val!("user-1")],
            // Comment 1 on Post 1
            vec![val!("comment-1"), val!("a-comment-id"), val!("comment-1")],
            vec![val!("comment-1"), val!("a-comment-body"), val!("Great post!")],
            vec![val!("comment-1"), val!("a-comment-post"), val!("post-1")],
            // Comment 2 on Post 1
            vec![val!("comment-2"), val!("a-comment-id"), val!("comment-2")],
            vec![val!("comment-2"), val!("a-comment-body"), val!("Thanks!")],
            vec![val!("comment-2"), val!("a-comment-post"), val!("post-1")],
        ];

        let store = create_store(&attrs_store, &triples, None, None);
        (store, attrs_store)
    }

    // -----------------------------------------------------------------------
    // Basic query: get all users
    // -----------------------------------------------------------------------

    #[test]
    fn query_all_users() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({ "users": {} });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 3);

        // Each user should have id, handle, name, createdAt
        for user in users {
            assert!(user.get("id").is_some());
            assert!(user.get("handle").is_some());
            assert!(user.get("name").is_some());
        }
    }

    // -----------------------------------------------------------------------
    // Query with simple where clause
    // -----------------------------------------------------------------------

    #[test]
    fn query_users_with_where() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "where": { "handle": "alice" } }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(
            users[0].get("handle").and_then(|v| v.as_str()),
            Some("alice")
        );
    }

    // -----------------------------------------------------------------------
    // Query with $in
    // -----------------------------------------------------------------------

    #[test]
    fn query_users_with_in() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "where": { "handle": { "$in": ["alice", "bob"] } } }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 2);
    }

    // -----------------------------------------------------------------------
    // Query with child association (forward ref)
    // -----------------------------------------------------------------------

    #[test]
    fn query_users_with_posts() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "where": { "handle": "alice" } },
                "posts": {}
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 1);

        let alice = &users[0];
        let posts = alice.get("posts").and_then(|v| v.as_array()).unwrap();
        assert_eq!(posts.len(), 2); // Alice has 2 posts
    }

    // -----------------------------------------------------------------------
    // Query with nested associations
    // -----------------------------------------------------------------------

    #[test]
    fn query_users_with_posts_and_comments() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "where": { "handle": "alice" } },
                "posts": {
                    "comments": {}
                }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 1);

        let alice = &users[0];
        let posts = alice.get("posts").and_then(|v| v.as_array()).unwrap();

        // Find the post with comments (post-1 has 2 comments)
        let mut found_comments = false;
        for post in posts {
            let comments = post.get("comments").and_then(|v| v.as_array());
            if let Some(comments) = comments {
                if !comments.is_empty() {
                    assert_eq!(comments.len(), 2);
                    found_comments = true;
                }
            }
        }
        assert!(found_comments, "Should have found post with 2 comments");
    }

    // -----------------------------------------------------------------------
    // Query with limit
    // -----------------------------------------------------------------------

    #[test]
    fn query_with_limit() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "limit": 2_i64 }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 2);
    }

    // -----------------------------------------------------------------------
    // Query for all posts (no where)
    // -----------------------------------------------------------------------

    #[test]
    fn query_all_posts() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({ "posts": {} });
        let result = query(&mut ctx, &q);

        let posts = result.data.get("posts").and_then(|v| v.as_array()).unwrap();
        assert_eq!(posts.len(), 3);
    }

    // -----------------------------------------------------------------------
    // Query for nonexistent entity type returns empty
    // -----------------------------------------------------------------------

    #[test]
    fn query_nonexistent_etype_returns_empty() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({ "widgets": {} });
        let result = query(&mut ctx, &q);

        let widgets = result.data.get("widgets").and_then(|v| v.as_array()).unwrap();
        assert_eq!(widgets.len(), 0);
    }

    // -----------------------------------------------------------------------
    // Query with nonexistent where attr returns empty
    // -----------------------------------------------------------------------

    #[test]
    fn query_nonexistent_where_attr_returns_empty() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "where": { "nonExistent": "value" } }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 0);
    }

    // -----------------------------------------------------------------------
    // Query with order (desc)
    // -----------------------------------------------------------------------

    #[test]
    fn query_with_order_desc() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {
                "$": { "order": { "createdAt": "desc" } }
            }
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 3);

        // Collect createdAt values
        let created_vals: Vec<i64> = users
            .iter()
            .filter_map(|u| u.get("createdAt").and_then(|v| v.as_i64()))
            .collect();

        // With desc order, values should be decreasing
        assert_eq!(created_vals.len(), 3, "All users should have createdAt");
        assert!(
            created_vals[0] >= created_vals[1] && created_vals[1] >= created_vals[2],
            "Expected descending order, got: {:?}",
            created_vals,
        );
    }

    // -----------------------------------------------------------------------
    // compare_order tests
    // -----------------------------------------------------------------------

    #[test]
    fn compare_order_both_null() {
        let result = compare_order("aaa", &Value::Null, "bbb", &Value::Null, None);
        // Should fall back to uuid compare
        assert_eq!(result, Ordering::Less); // "aaa" < "bbb"
    }

    #[test]
    fn compare_order_one_null() {
        let result = compare_order(
            "aaa",
            &Value::Null,
            "bbb",
            &Value::from("x"),
            None,
        );
        assert_eq!(result, Ordering::Less); // null sorts first
    }

    #[test]
    fn compare_order_equal_values() {
        let result = compare_order(
            "bbb",
            &Value::from("x"),
            "aaa",
            &Value::from("x"),
            None,
        );
        // Equal values -> compare by uuid
        assert_eq!(result, Ordering::Greater); // "bbb" > "aaa"
    }

    // -----------------------------------------------------------------------
    // LIKE matching tests
    // -----------------------------------------------------------------------

    #[test]
    fn like_match_basic() {
        let segments = parse_like_segments("%hello%");
        assert!(like_match(&segments, "say hello world", true));
        assert!(!like_match(&segments, "say HELLO world", true));
    }

    #[test]
    fn like_match_case_insensitive() {
        let segments = parse_like_segments("%hello%");
        assert!(like_match(&segments, "say HELLO world", false));
    }

    #[test]
    fn like_match_underscore() {
        let segments = parse_like_segments("h_llo");
        assert!(like_match(&segments, "hello", true));
        assert!(like_match(&segments, "hallo", true));
        assert!(!like_match(&segments, "hllo", true));
    }

    #[test]
    fn like_match_exact() {
        let segments = parse_like_segments("hello");
        assert!(like_match(&segments, "hello", true));
        assert!(!like_match(&segments, "hello world", true));
    }

    // -----------------------------------------------------------------------
    // Multiple top-level entities
    // -----------------------------------------------------------------------

    #[test]
    fn query_multiple_entities() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "users": {},
            "posts": {}
        });
        let result = query(&mut ctx, &q);

        let users = result.data.get("users").and_then(|v| v.as_array()).unwrap();
        let posts = result.data.get("posts").and_then(|v| v.as_array()).unwrap();
        assert_eq!(users.len(), 3);
        assert_eq!(posts.len(), 3);
    }

    // -----------------------------------------------------------------------
    // Reverse associations
    // -----------------------------------------------------------------------

    #[test]
    fn query_posts_with_author() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let q = val!({
            "posts": {
                "$": { "where": { "title": "Hello World" } },
                "author": {}
            }
        });
        let result = query(&mut ctx, &q);

        let posts = result.data.get("posts").and_then(|v| v.as_array()).unwrap();
        assert_eq!(posts.len(), 1);

        let post = &posts[0];
        // author is a forward ref from posts, so it links to users
        let author = post.get("author");
        assert!(author.is_some(), "Post should have author association");
    }

    // -----------------------------------------------------------------------
    // Cost of the duplicate check
    // -----------------------------------------------------------------------

    /// A store of `n` rows of one entity type, each with an id and a text.
    fn setup_items(n: usize) -> (Store, AttrsStore) {
        let mut attrs = HashMap::new();
        attrs.insert("a-item-id".into(), blob_attr("a-item-id", "items", "id"));
        attrs.insert(
            "a-item-text".into(),
            blob_attr("a-item-text", "items", "text"),
        );
        let attrs_store = AttrsStore::new(attrs, None);

        let mut triples = Vec::with_capacity(n * 2);
        for i in 0..n {
            let id = format!("item-{i:06}");
            let t = 1_700_000_000_000_i64 + i as i64;
            triples.push(vec![
                val!(id.as_str()),
                val!("a-item-id"),
                val!(id.as_str()),
                val!(t),
            ]);
            triples.push(vec![
                val!(id.as_str()),
                val!("a-item-text"),
                val!("text"),
                val!(t),
            ]);
        }
        let store = create_store(&attrs_store, &triples, None, None);
        (store, attrs_store)
    }

    /// How many duplicate checks one run of `{"items": {}}` makes per row.
    fn dedup_probes_per_row(n: usize) -> f64 {
        let (store, attrs_store) = setup_items(n);
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };
        crate::probe::reset();
        let result = query(&mut ctx, &val!({ "items": {} }));
        let probes = crate::probe::dedup_probes();
        let rows = result.data.get("items").and_then(|v| v.as_array()).unwrap();
        assert_eq!(rows.len(), n, "every row comes back once");
        probes as f64 / n as f64
    }

    /// Checking a row against the rows already kept must cost the same at
    /// any size of result. A count, not a time: it reads the same on every
    /// machine.
    #[test]
    fn dedup_cost_per_row_at_10000_rows_is_within_1_5_times_the_cost_at_1000() {
        let small = dedup_probes_per_row(1_000);
        let large = dedup_probes_per_row(10_000);
        assert!(
            large <= small * 1.5,
            "duplicate checks per row grew with the result: {small:.1} at 1,000 rows, {large:.1} at 10,000"
        );
    }

    /// A row that matches more than once (two of its posts match) is returned
    /// once, in the place of its first match.
    #[test]
    fn duplicate_ids_keep_the_first_row_and_its_position() {
        let (store, attrs_store) = setup_users_posts();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        // Alice wrote post-1 and post-3; Bob wrote post-2.
        let q = val!({
            "users": {
                "$": { "where": { "posts.id": { "$in": ["post-1", "post-2", "post-3"] } } }
            }
        });
        let result = query(&mut ctx, &q);

        let handles: Vec<&str> = result
            .data
            .get("users")
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .filter_map(|u| u.get("handle").and_then(|v| v.as_str()))
            .collect();
        assert_eq!(handles, vec!["alice", "bob"]);
    }

    // -----------------------------------------------------------------------
    // Default order: by creation time, as the TypeScript client orders
    // -----------------------------------------------------------------------

    /// Seven rows whose ids sort differently from the times they were made.
    /// Returns the ids in the order they were created.
    fn setup_notes_with_shuffled_ids() -> (Store, AttrsStore, Vec<&'static str>) {
        let ids_by_creation = vec![
            "6b0f6f4e-3a0c-4b0e-9d58-7f1a35a8d003",
            "e1c2a9a4-93cf-4a5f-8a1e-0d7b7f0c2005",
            "9d3c58b2-5d0a-4c6b-b7b3-4a6f1c1e9004",
            "1f7f2b10-7c1b-4f8e-8f4b-2c3d4e5f6001",
            "3a9e8c77-0b6d-4d2a-a1c9-9e8d7c6b5002",
            "f4d0c1b2-a3e4-4f56-9789-0a1b2c3d4006",
            "0a1b2c3d-4e5f-4a6b-8c7d-8e9f0a1b2000",
        ];

        let mut attrs = HashMap::new();
        attrs.insert("a-note-id".into(), blob_attr("a-note-id", "notes", "id"));
        attrs.insert(
            "a-note-text".into(),
            blob_attr("a-note-text", "notes", "text"),
        );
        let attrs_store = AttrsStore::new(attrs, None);

        let mut triples = Vec::new();
        for (i, id) in ids_by_creation.iter().enumerate() {
            let t = 1_700_000_000_000_i64 + i as i64;
            triples.push(vec![val!(*id), val!("a-note-id"), val!(*id), val!(t)]);
            triples.push(vec![val!(*id), val!("a-note-text"), val!("text"), val!(t)]);
        }
        let store = create_store(&attrs_store, &triples, None, None);
        (store, attrs_store, ids_by_creation)
    }

    fn ids_of(result: &QueryResult, etype: &str) -> Vec<String> {
        result
            .data
            .get(etype)
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .filter_map(|row| row.get("id").and_then(|v| v.as_str()).map(String::from))
            .collect()
    }

    #[test]
    fn default_order_returns_rows_by_creation_time_not_by_id() {
        let (store, attrs_store, ids_by_creation) = setup_notes_with_shuffled_ids();
        let mut ctx = QueryCtx {
            store,
            attrs_store,
            page_info: None,
        };

        let result = query(&mut ctx, &val!({ "notes": {} }));
        assert_eq!(ids_of(&result, "notes"), ids_by_creation);

        // Naming the server's creation time gives the same order, and
        // "desc" reverses it.
        let asc = query(
            &mut ctx,
            &val!({ "notes": { "$": { "order": { "serverCreatedAt": "asc" } } } }),
        );
        assert_eq!(ids_of(&asc, "notes"), ids_by_creation);

        let desc = query(
            &mut ctx,
            &val!({ "notes": { "$": { "order": { "serverCreatedAt": "desc" } } } }),
        );
        let newest_first: Vec<&str> = ids_by_creation.iter().rev().copied().collect();
        assert_eq!(ids_of(&desc, "notes"), newest_first);
    }

    /// A row written locally has not been given a time by the server yet. It
    /// sorts after every row the server sent, wherever its id falls.
    #[test]
    fn a_locally_written_row_sorts_after_server_rows_in_default_order() {
        let (store, mut attrs_store, ids_by_creation) = setup_notes_with_shuffled_ids();
        // An id that sorts before every server row's id.
        let local_id = "00000000-0000-4000-8000-000000000000";
        let steps = vec![
            vec![
                val!("add-triple"),
                val!(local_id),
                val!("a-note-id"),
                val!(local_id),
            ],
            vec![
                val!("add-triple"),
                val!(local_id),
                val!("a-note-text"),
                val!("new"),
            ],
        ];
        let after = crate::store::transact(&store, &attrs_store, &steps);
        attrs_store = after.attrs_store;

        let mut ctx = QueryCtx {
            store: after.store,
            attrs_store,
            page_info: None,
        };
        let result = query(&mut ctx, &val!({ "notes": {} }));

        let mut expected: Vec<&str> = ids_by_creation.clone();
        expected.push(local_id);
        assert_eq!(ids_of(&result, "notes"), expected);
    }
}
