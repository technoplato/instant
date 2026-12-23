//! Which rows a condition on a value lets through, asked of both stores.
//!
//! - A date is the moment it names. The server keeps a date as it was
//!   written: a number of milliseconds, or text in any of the forms a date
//!   has. One answer can hold them all, and a question names its moment in a
//!   form of its own.
//! - Before and after are said of two values of one kind. A row that holds
//!   nothing there, or a value of another kind, is on neither side, as on
//!   the server.

use std::collections::HashMap;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore};
use instant_core::instaql::{self, QueryCtx};
use instant_core::store;
use instant_core::val;
use instant_core::value::Value;

/// Notes: an id, `at` (a date), `n` (a number) and `word` (a text).
fn notes() -> AttrsStore {
    let attr = |label: &str, kind: Option<&str>| InstantDBAttr {
        id: format!("notes/{label}"),
        value_type: "blob".into(),
        cardinality: "one".into(),
        forward_identity: (format!("f-{label}"), "notes".into(), label.into()),
        reverse_identity: None,
        unique: label == "id",
        index: true,
        required: false,
        primary: false,
        inferred_types: None,
        catalog: None,
        on_delete: None,
        on_delete_reverse: None,
        checked_data_type: kind.map(String::from),
        indexing: None,
        setting_unique: None,
        is_unsynced: None,
    };
    let attrs = [attr("id", None), attr("at", Some("date")), attr("n", Some("number")), attr("word", Some("string"))];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

/// The places of the notes a question shows.
fn places(answer: &Value) -> Vec<usize> {
    let rows = answer.get("notes").and_then(Value::as_array).expect("notes");
    rows.iter()
        .map(|row| row.get("id").and_then(Value::as_str).expect("an id")["note-".len()..].parse().expect("a place"))
        .collect()
}

/// Note `i` holds `held[i]` of `label`, or nothing at all. The places of the
/// notes that `asked` lets through, which both stores agree on.
fn shown(label: &str, held: &[Option<Value>], asked: &serde_json::Value) -> Vec<usize> {
    let attrs = notes();
    let mut triples = Vec::new();
    for (i, value) in held.iter().enumerate() {
        let (id, made) = (Value::from(format!("note-{i}")), Value::Int(i as i64 + 1));
        triples.push(vec![id.clone(), val!("notes/id"), id.clone(), made.clone()]);
        if let Some(value) = value {
            triples.push(vec![id, Value::from(format!("notes/{label}")), value.clone(), made]);
        }
    }
    let question = Value::from_json(&serde_json::json!({"notes": {"$": {"where": asked}}}));
    let mut ctx = QueryCtx {
        store: store::create_store(&attrs, &triples, None, None),
        attrs_store: attrs.clone(),
        page_info: None,
    };
    let reference = places(&instaql::query(&mut ctx, &question).data);
    let compact = CompactStore::from_triples(&attrs, &triples, None, None);
    let shown = places(&compact::query(&compact, &mut attrs.clone(), None, &question).to_value());
    assert_eq!(shown, reference, "the compact store and the reference store, asked {asked}");
    shown
}

/// Ten o'clock on the first of March 2026.
const TEN: i64 = 1_772_359_200_000;

fn moments() -> Vec<Option<Value>> {
    vec![
        Some(Value::Int(TEN)),
        Some(val!("2026-03-01T10:00:00Z")),
        Some(val!("2026-03-01T12:00:00+02:00")),
        // A quarter of a second later.
        Some(val!("2026-03-01T10:00:00.250Z")),
        Some(Value::Int(TEN + 250)),
        // The year before.
        Some(val!("2025-12-31T23:59:59Z")),
        // Nothing, no date, and no word of one.
        Some(Value::Null),
        Some(val!("not a date")),
        None,
    ]
}

#[test]
fn a_date_is_the_moment_it_names() {
    let held = moments();
    for ten in [serde_json::json!("2026-03-01T10:00:00.000Z"), serde_json::json!(TEN)] {
        let of = |condition: serde_json::Value| shown("at", &held, &serde_json::json!({ "at": condition }));
        assert_eq!(of(serde_json::json!({ "$gte": ten })), [0, 1, 2, 3, 4], "from {ten} on");
        assert_eq!(of(serde_json::json!({ "$gt": ten })), [3, 4], "after {ten}");
        assert_eq!(of(serde_json::json!({ "$lte": ten })), [0, 1, 2, 5], "up to {ten}");
        assert_eq!(of(serde_json::json!({ "$lt": ten })), [5], "before {ten}");
        assert_eq!(of(ten.clone()), [0, 1, 2], "at {ten}");
        assert_eq!(of(serde_json::json!({ "$in": [ten, "2025-12-31T23:59:59.000Z"] })), [0, 1, 2, 5], "at {ten} or then");
        assert_eq!(of(serde_json::json!({ "$not": ten })), [3, 4, 5, 6, 7, 8], "not at {ten}");
    }
}

#[test]
fn a_window_is_from_one_date_up_to_another() {
    let window = serde_json::json!({"and": [
        {"at": {"$gte": "2025-01-01T00:00:00.000Z"}},
        {"at": {"$lt": "2026-03-01T10:00:00.250Z"}},
    ]});
    assert_eq!(shown("at", &moments(), &window), [0, 1, 2, 5]);
}

#[test]
fn before_and_after_are_said_of_two_values_of_one_kind() {
    let n = [Some(Value::Int(1)), Some(Value::from(2.5)), Some(Value::Int(3)), Some(Value::Null), None, Some(val!("2")), Some(Value::Bool(true))];
    let of = |condition: serde_json::Value| shown("n", &n, &serde_json::json!({ "n": condition }));
    assert_eq!(of(serde_json::json!({ "$lt": 3 })), [0, 1]);
    assert_eq!(of(serde_json::json!({ "$lte": 3 })), [0, 1, 2]);
    assert_eq!(of(serde_json::json!({ "$gt": 1 })), [1, 2]);
    assert_eq!(of(serde_json::json!({ "$gte": 1 })), [0, 1, 2]);

    let word = [Some(val!("alpha")), Some(val!("beta")), Some(val!("")), Some(Value::Null), None, Some(Value::Int(7)), Some(Value::Bool(false))];
    let of = |condition: serde_json::Value| shown("word", &word, &serde_json::json!({ "word": condition }));
    assert_eq!(of(serde_json::json!({ "$gt": "alpha" })), [1]);
    assert_eq!(of(serde_json::json!({ "$gte": "alpha" })), [0, 1]);
    assert_eq!(of(serde_json::json!({ "$lt": "beta" })), [0, 2]);
    assert_eq!(of(serde_json::json!({ "$lte": "alpha" })), [0, 2]);
}
