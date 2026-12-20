//! What a result says beside its rows, and the types a caller pages with.
//!
//! - A refresh delta's `page-info` and `aggregate`: taken when the delta
//!   carries them, left alone when it does not.
//! - A result read from a frame's text: its page info and aggregate.
//! - A row's cursor, from what the client holds of the row.
//! - A number with a fraction in a field of whole numbers: named, not read
//!   as zero.

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::wire::read_result;
use instant_core::compact::{self, CompactStore};
use instant_core::delta::TriplesDelta;
use instant_core::paging::{Cursor, PageInfo};
use instant_core::schema::{attr_number, attr_string, EntityDef};
use instant_core::typed::InstantEntity;
use instant_core::typed_rows::{check_row, integer_field, FieldProblem};
use instant_core::value::Value;
use serde_json::json;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// A delta's page info
// ---------------------------------------------------------------------------

#[test]
fn a_delta_carries_the_results_new_page_info_and_aggregate() {
    let delta = TriplesDelta::from_json(&json!({
        "base-version": 2,
        "added": [["l4", "a-id", "l4", 1004]],
        "removed": [],
        "removed-entities": ["l1"],
        "page-info": {"lines": {
            "start-cursor": ["l2", "a-id", "l2", 1002],
            "end-cursor": ["l4", "a-id", "l4", 1004],
            "has-next-page?": false,
            "has-previous-page?": true,
        }},
        "aggregate": {"lines": {"count": 3}},
    }))
    .expect("a delta");

    let page_info = delta.page_info.as_ref().expect("the delta's page info");
    let lines = PageInfo::from_value(page_info.get("lines").expect("by entity type")).expect("page info");
    assert_eq!(lines.end_cursor, Some(Cursor::of_row("a-id", "l4", 1004)));
    assert!(lines.has_previous_page && !lines.has_next_page);
    assert_eq!(
        delta.aggregate.as_ref().and_then(|a| a.get("lines")).and_then(|l| l.get("count")),
        Some(&Value::Int(3))
    );
    assert_eq!(delta.len(), 2, "page info is not one of the triples a delta names");
}

#[test]
fn a_delta_that_says_nothing_about_page_info_leaves_it_alone() {
    let silent = TriplesDelta::from_json(&json!({"base-version": 1, "added": []})).expect("a delta");
    assert_eq!((silent.page_info, silent.aggregate), (None, None));

    // A null is said: the result has no page info now.
    let cleared = TriplesDelta::from_json(&json!({"base-version": 1, "page-info": null, "aggregate": null}))
        .expect("a delta");
    assert_eq!((cleared.page_info, cleared.aggregate), (Some(Value::Null), Some(Value::Null)));
}

// ---------------------------------------------------------------------------
// A result read from a frame's text
// ---------------------------------------------------------------------------

#[test]
fn a_result_read_from_text_keeps_its_page_info() {
    let text = r#"[{"data":{"datalog-result":{"join-rows":[[["l3","a-id","l3",1003],["l4","a-id","l4",1004]]]},
        "page-info":{"lines":{"start-cursor":["l3","a-id","l3",1003],"end-cursor":["l4","a-id","l4",1004],
                              "has-next-page?":true,"has-previous-page?":true}}},
      "child-nodes":[]}]"#;
    let result = read_result(text).expect("a result");
    assert_eq!(result.len(), 2);
    let lines = result
        .page_info()
        .and_then(|pi| pi.get("lines"))
        .and_then(PageInfo::from_value)
        .expect("the page info of lines");
    assert_eq!(lines.start_cursor, Some(Cursor::of_row("a-id", "l3", 1003)));
    assert_eq!(lines.end_cursor, Some(Cursor::of_row("a-id", "l4", 1004)));
    assert!(lines.has_next_page);
    assert!(result.aggregate().is_none());
}

// ---------------------------------------------------------------------------
// A row's cursor
// ---------------------------------------------------------------------------

fn lines_attrs() -> AttrsStore {
    let catalog = json!([
        {"id": "a-id", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f-id", "lines", "id"], "unique?": true, "index?": true},
        {"id": "a-text", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f-text", "lines", "text"], "unique?": false, "index?": false},
    ]);
    let map: HashMap<String, InstantDBAttr> = catalog
        .as_array()
        .unwrap()
        .iter()
        .map(|a| serde_json::from_value::<InstantDBAttr>(a.clone()).unwrap())
        .map(|a| (a.id.clone(), a))
        .collect();
    AttrsStore::new(map, None)
}

/// The server's cursor for a row in the order `serverCreatedAt` is the row's
/// `id` triple. A client that holds the row can name it: the row's id and
/// the time of that triple are in the rows a query answers with.
#[test]
fn a_row_the_client_holds_gives_its_id_and_its_creation_time() {
    let attrs = lines_attrs();
    let triples: Vec<Vec<Value>> = serde_json::from_value(json!([
        ["l1", "a-id", "l1", 1001], ["l1", "a-text", "one", 2001],
        ["l2", "a-id", "l2", 1002], ["l2", "a-text", "two", 2002],
    ]))
    .unwrap();
    let store = CompactStore::from_triples(&attrs, &triples, None, None);
    let q = Value::from(json!({"lines": {"$": {"order": {"serverCreatedAt": "asc"}}}}));
    let answer = compact::query(&store, &mut attrs.clone(), None, &q);
    let rows = answer.rows("lines").expect("rows of lines");

    assert_eq!((rows.id(0).as_deref(), rows.created_at(0)), (Some("l1"), Some(1001)));
    assert_eq!((rows.id(1).as_deref(), rows.created_at(1)), (Some("l2"), Some(1002)));
    assert_eq!((rows.id(2), rows.created_at(2)), (None, None));
    // The time is the id triple's, not another field's.
    let cursor = Cursor::of_row("a-id", rows.id(1).unwrap(), rows.created_at(1).unwrap());
    assert_eq!(cursor.to_json(), json!(["l2", "a-id", "l2", 1002]));

    // With only some fields asked for, a row still has its id and its time.
    let narrow = Value::from(json!({"lines": {"$": {"fields": ["text"]}}}));
    let answer = compact::query(&store, &mut attrs.clone(), None, &narrow);
    let rows = answer.rows("lines").expect("rows of lines");
    assert!(rows.created_at(0).is_some());
}

// ---------------------------------------------------------------------------
// Whole numbers
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq)]
struct Line {
    seq: i64,
    text: String,
}

impl InstantEntity for Line {
    const COLLECTION_NAME: &'static str = "lines";

    fn entity_def() -> EntityDef {
        let mut attrs = HashMap::new();
        attrs.insert("seq".to_string(), attr_number().indexed());
        attrs.insert("text".to_string(), attr_string());
        attrs.insert("weight".to_string(), attr_number().optional());
        EntityDef { attrs }
    }

    fn to_value(&self) -> Value {
        Value::from(json!({"seq": self.seq, "text": self.text}))
    }

    fn from_value(v: &Value) -> Result<Self, String> {
        let obj = v.as_object().ok_or("expected object")?;
        Ok(Line {
            seq: integer_field(obj.get("seq").unwrap_or(&Value::Null), "seq")?,
            text: obj.get("text").and_then(Value::as_str).unwrap_or("").to_string(),
        })
    }

    fn integer_fields() -> &'static [&'static str] {
        &["seq"]
    }
}

fn problems(row: serde_json::Value) -> Vec<FieldProblem> {
    check_row::<Line>(&Value::from(row))
}

/// The schema calls every number `number`. A field the entity reads as an
/// integer takes a whole one and names any other.
#[test]
fn a_fraction_in_a_field_of_whole_numbers_is_named() {
    assert_eq!(
        problems(json!({"seq": 3.5, "text": "t"})),
        [FieldProblem {
            field: "seq".to_string(),
            expected: "integer".to_string(),
            found: "fraction",
        }]
    );
    // A whole number fits however it was written, and a number field that
    // is not an integer takes a fraction.
    assert!(problems(json!({"seq": 3, "text": "t"})).is_empty());
    assert!(problems(json!({"seq": 3.0, "text": "t"})).is_empty());
    assert!(problems(json!({"seq": 3, "text": "t", "weight": 0.25})).is_empty());
    // The wrong kind altogether is still named as before.
    assert_eq!(problems(json!({"seq": "3", "text": "t"}))[0].expected, "number");
}

#[test]
fn reading_a_fraction_into_an_integer_is_an_error_not_a_zero() {
    let refused = Line::from_value(&Value::from(json!({"seq": 3.5, "text": "t"})));
    let message = refused.expect_err("3.5 is not an i64");
    assert!(message.contains("seq") && message.contains("3.5"), "{message}");

    assert_eq!(
        Line::from_value(&Value::from(json!({"seq": 7.0, "text": "t"}))),
        Ok(Line { seq: 7, text: "t".to_string() })
    );
}

#[test]
fn an_integer_field_takes_what_its_type_holds() {
    let v = |j: serde_json::Value| Value::from(j);
    assert_eq!(integer_field::<i64>(&v(json!(-9)), "n"), Ok(-9));
    assert_eq!(integer_field::<u32>(&v(json!(9)), "n"), Ok(9));
    assert_eq!(integer_field::<i32>(&v(json!(2.0)), "n"), Ok(2));
    assert_eq!(integer_field::<usize>(&v(json!(12)), "n"), Ok(12));

    // Out of the type's range: an error that names the field, never a
    // number wrapped around.
    for refused in [
        integer_field::<u32>(&v(json!(-1)), "n").map(i64::from),
        integer_field::<u64>(&v(json!(-1)), "n").map(|n| n as i64),
        integer_field::<i32>(&v(json!(4_294_967_296_i64)), "n").map(i64::from),
        integer_field::<i64>(&v(json!(0.5)), "n"),
        integer_field::<i64>(&v(json!(1e300)), "n"),
    ] {
        let message = refused.expect_err("does not fit");
        assert!(message.contains("field n"), "{message}");
    }

    // Not a number at all: the lenient default, which `check_row` names.
    assert_eq!(integer_field::<i64>(&v(json!("7")), "n"), Ok(0));
    assert_eq!(integer_field::<i64>(&v(json!(null)), "n"), Ok(0));
}
