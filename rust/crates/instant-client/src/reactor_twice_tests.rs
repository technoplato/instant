//! What a later write leaves of an earlier one, step by step.

use super::*;
use instant_core::attrs::InstantDBAttr;
use serde_json::json;

/// `todos` with one value of `id`, `title` and `status`, many of `tag`, and
/// many links to `notes`.
fn catalog() -> AttrsStore {
    let attr = |name: &str, many: bool, link: bool| {
        let definition = json!({
            "id": format!("a-{name}"),
            "forward-identity": [format!("i-{name}"), "todos", name],
            "reverse-identity": link.then(|| json!([format!("r-{name}"), "notes", "todo"])),
            "value-type": if link { "ref" } else { "blob" },
            "cardinality": if many { "many" } else { "one" },
            "unique?": name == "id",
            "index?": false,
        });
        let attr: InstantDBAttr = serde_json::from_value(definition).expect("an attribute");
        (attr.id.clone(), attr)
    };
    let attrs = [
        attr("id", false, false),
        attr("title", false, false),
        attr("status", false, false),
        attr("tag", true, false),
        attr("notes", true, true),
    ];
    AttrsStore::new(attrs.into_iter().collect(), None)
}

/// The steps of `earlier` that still say something once `later` was taken.
fn left(earlier: Value, later: Value) -> Vec<Value> {
    let attrs = catalog();
    let mut said = Said::default();
    said.add(&later, &attrs);
    let steps = earlier.as_array().expect("steps");
    let leaves = said.leaves(&earlier, &attrs);
    assert!(leaves.is_none() || said.is_about(&subjects(&earlier, &attrs)), "the quick look sees nothing of it");
    match leaves {
        None => steps.clone(),
        Some(places) => places.into_iter().map(|place| steps[place].clone()).collect(),
    }
}

fn add(attribute: &str, value: impl Into<Value>) -> Value {
    json!(["add-triple", "t1", format!("a-{attribute}"), value.into()])
}

fn all(steps: &[Value]) -> Value {
    Value::Array(steps.to_vec())
}

#[test]
fn a_field_of_one_value_says_nothing_once_another_value_was_taken() {
    let earlier = all(&[add("id", "t1"), add("title", "older"), add("status", "open")]);
    let later = all(&[add("id", "t1"), add("title", "newer")]);
    // The row's own id stays with what else is said of it.
    assert_eq!(left(earlier.clone(), later), [add("id", "t1"), add("status", "open")]);
    let all_of_it = all(&[add("id", "t1"), add("title", "newer"), add("status", "done")]);
    assert_eq!(left(earlier, all_of_it), Vec::<Value>::new());
}

#[test]
fn a_value_taken_away_later_is_not_said_any_more() {
    let earlier = all(&[add("title", "older")]);
    let gone = |value: &str| json!([["retract-triple", "t1", "a-title", value]]);
    assert_eq!(left(earlier.clone(), gone("older")), Vec::<Value>::new());
    assert_eq!(left(earlier, gone("another")), [add("title", "older")]);
}

#[test]
fn one_value_of_many_is_undone_by_itself_alone() {
    let earlier = all(&[add("tag", "a"), add("tag", "b")]);
    assert_eq!(left(earlier.clone(), all(&[add("tag", "c")])), [add("tag", "a"), add("tag", "b")]);
    assert_eq!(left(earlier.clone(), all(&[add("tag", "a")])), [add("tag", "b")]);
    let taken_away = json!([["retract-triple", "t1", "a-tag", "b"]]);
    assert_eq!(left(earlier, taken_away), [add("tag", "a")]);
    // Taken away, then said again: it is the later word that holds.
    let away = json!([["retract-triple", "t1", "a-tag", "a"]]);
    assert_eq!(left(away.clone(), all(&[add("tag", "a")])), Vec::<Value>::new());
    assert_eq!(left(away.clone(), all(&[add("tag", "b")])), away.as_array().unwrap().clone());
}

#[test]
fn what_is_merged_into_a_value_stands_unless_the_value_is_set() {
    let merge = |value: Value| json!([["deep-merge-triple", "t1", "a-status", value]]);
    let earlier = merge(json!({"x": 1}));
    assert_eq!(left(earlier.clone(), merge(json!({"y": 2}))), earlier.as_array().unwrap().clone());
    assert_eq!(left(earlier.clone(), merge(json!({"x": 1}))), Vec::<Value>::new());
    assert_eq!(left(earlier, all(&[add("status", "whole")])), Vec::<Value>::new());
}

#[test]
fn nothing_is_left_of_a_row_that_was_deleted_later() {
    let earlier = all(&[add("id", "t1"), add("title", "older")]);
    let whole = json!([["delete-entity", "t1"]]);
    let of = |namespace: &str| json!([["delete-entity", "t1", namespace]]);
    assert_eq!(left(earlier.clone(), whole.clone()), Vec::<Value>::new());
    assert_eq!(left(earlier.clone(), of("todos")), Vec::<Value>::new());
    assert_eq!(left(earlier.clone(), of("notes")), earlier.as_array().unwrap().clone());
    // A deletion is said again only by the same deletion.
    assert_eq!(left(of("todos"), earlier), of("todos").as_array().unwrap().clone());
    assert_eq!(left(of("todos"), of("todos")), Vec::<Value>::new());
}

#[test]
fn a_row_named_by_a_value_of_it_is_nobodys() {
    let by_title = json!([["add-triple", ["a-title", "one"], "a-status", "open"]]);
    let by_id = all(&[add("status", "done")]);
    assert_eq!(left(by_title.clone(), by_id.clone()), by_title.as_array().unwrap().clone());
    assert_eq!(left(by_id.clone(), by_title), by_id.as_array().unwrap().clone());
}

#[test]
fn what_a_rule_is_told_goes_with_the_write_it_is_told_beside() {
    let told = json!(["rule-params", "t1", "todos", {"knows": true}]);
    let earlier = all(&[told.clone(), add("title", "older"), add("status", "open")]);
    assert_eq!(left(earlier.clone(), all(&[add("title", "newer")])), [told.clone(), add("status", "open")]);
    // Alone it writes nothing.
    assert_eq!(left(earlier, all(&[add("title", "newer"), add("status", "done")])), Vec::<Value>::new());
}

#[test]
fn an_attribute_the_catalog_does_not_have_is_undone_by_the_same_value_alone() {
    let earlier = all(&[add("unheard", 1)]);
    assert_eq!(left(earlier.clone(), all(&[add("unheard", 2)])), [add("unheard", 1)]);
    assert_eq!(left(earlier.clone(), all(&[add("unheard", 1)])), Vec::<Value>::new());
}

#[test]
fn places_follow_the_steps_that_are_kept() {
    assert_eq!(still_at(&[0, 2, 3], &[0, 3]), [0, 1]);
    assert_eq!(still_at(&[1], &[0, 2]), Vec::<usize>::new());
}

/// Writes may wait for long while the ones made after them go: for an
/// attribute the server does not have yet. Each write that is taken is held
/// against each of them, and what those say is read once.
#[tokio::test]
async fn what_waits_is_read_once_however_many_writes_after_it_are_taken() {
    let reactor = Reactor::new(ConnectionConfig::anonymous("app").with_ws_uri("ws://127.0.0.1:9"));
    let mut s = reactor.state.write().await;
    s.catalogs.server_says(catalog(), None);
    let titles = |number: u64, row: u64| {
        let steps = json!([["add-triple", format!("t{row}"), "a-title", format!("said by {number}")]]);
        PendingMutation {
            event_id: number,
            client_event_id: format!("w{number}"),
            tx_steps: core_steps(&steps).into(),
            tx_steps_json: steps,
            ..Default::default()
        }
    };
    s.pending_mutations.extend((0..300).map(|row| titles(row, row)));

    let mut read = Vec::new();
    for taken in [1_000, 1_001] {
        s.pending_mutations.push(titles(taken, taken));
        let before = WRITES_READ.get();
        assert_eq!(said_again(&mut s, vec![format!("w{taken}")]), [format!("w{taken}")]);
        read.push(WRITES_READ.get() - before);
    }
    assert!(read[1] < 5, "{read:?} writes were read as two were taken");

    // What one of them says again is found among them all the same.
    s.pending_mutations.push(titles(1_002, 7));
    assert_eq!(said_again(&mut s, vec!["w1002".into()]), ["w1002", "w7"]);
}
