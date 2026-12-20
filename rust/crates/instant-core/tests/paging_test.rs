//! Pages of a query's result, as the server cuts them and the client shows
//! them.
//!
//! The server does the paging: it skips `offset` rows, stops at `first`,
//! starts after a cursor. What it sends is the page and, beside it, where the
//! page starts and ends (`page-info`). The client's engine runs the same query
//! over the rows it was sent, so that a local write shows at once. It must
//! not page a second time.
//!
//! Each test here answers the query twice, from the reference store and from
//! the compact store, and holds both to the same rows. The rules are the
//! TypeScript client's (`client/packages/core/src/instaql.ts`): `isLeading`,
//! `resolveObjects`, `runDataloadAndReturnObjects`, `comparableDate`.

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore};
use instant_core::instaql;
use instant_core::schema::{attr_number, attr_string, EntityDef};
use instant_core::store::create_store;
use instant_core::typed::{InstantEntity, NumberField, OrderDir, StringField};
use instant_core::value::Value;
use serde_json::json;
use std::collections::HashMap;

const ID: &str = "a-lines-id";
const TEXT: &str = "a-lines-text";
const AT: &str = "a-lines-at";

/// A catalog of one entity type, `lines`, with an `id`, a `text` and a date
/// attribute `at` that the server checks and indexes.
fn attrs() -> AttrsStore {
    let catalog = json!([
        {"id": ID, "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f-lines-id", "lines", "id"], "unique?": true, "index?": true},
        {"id": TEXT, "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f-lines-text", "lines", "text"], "unique?": false, "index?": false},
        {"id": AT, "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f-lines-at", "lines", "at"], "unique?": false, "index?": true,
         "checked-data-type": "date"},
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

/// A line's triples: its id (created at `created_at`) and its text.
fn line(id: &str, created_at: i64) -> Vec<Vec<Value>> {
    vec![
        vec![Value::from(id), Value::from(ID), Value::from(id), Value::from(created_at)],
        vec![
            Value::from(id),
            Value::from(TEXT),
            Value::from(format!("text of {id}")),
            Value::from(created_at),
        ],
    ]
}

fn lines(rows: &[(&str, i64)]) -> Vec<Vec<Value>> {
    rows.iter().flat_map(|(id, at)| line(id, *at)).collect()
}

fn cursor(id: &str, created_at: i64) -> serde_json::Value {
    json!([id, ID, id, created_at])
}

/// The ids both engines answer `q` with, in the answer's order. Fails when
/// the two engines disagree.
fn ids(triples: &[Vec<Value>], page_info: Option<serde_json::Value>, q: serde_json::Value) -> Vec<String> {
    let attrs = attrs();
    let q = Value::from(q);
    let page_info = page_info.map(Value::from);

    let reference = create_store(&attrs, triples, None, None);
    let by_reference = instaql::query_with(&reference, &mut attrs.clone(), page_info.as_ref(), &q);
    let compact_store = CompactStore::from_triples(&attrs, triples, None, None);
    let by_compact = compact::query(&compact_store, &mut attrs.clone(), page_info.as_ref(), &q);
    assert_eq!(
        by_compact.to_value(),
        by_reference.data,
        "the compact store answers {q} differently from the reference store"
    );

    by_reference
        .data
        .get("lines")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.get("id").and_then(Value::as_str).map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// offset: the server skipped the rows; the client must not skip them again
// ---------------------------------------------------------------------------

/// `offset: 2, limit: 2` over five lines: the server sends lines 3 and 4 and
/// says where that page starts and ends. Those two rows are the answer.
#[test]
fn an_offset_page_shows_the_rows_the_server_sent() {
    let sent = lines(&[("l3", 1003), ("l4", 1004)]);
    let page_info = json!({"lines": {
        "start-cursor": cursor("l3", 1003),
        "end-cursor": cursor("l4", 1004),
        "has-next-page?": true,
        "has-previous-page?": true,
    }});
    let q = json!({"lines": {"$": {"offset": 2, "limit": 2, "order": {"serverCreatedAt": "asc"}}}});

    assert_eq!(ids(&sent, Some(page_info), q), ["l3", "l4"]);
}

/// `offset: 20, limit: 10`: ten rows arrive and ten rows show. Skipping
/// twenty of them locally would leave none.
#[test]
fn an_offset_larger_than_the_page_does_not_empty_it() {
    let rows: Vec<(String, i64)> = (21..=30).map(|n| (format!("l{n:02}"), 1000 + n)).collect();
    let borrowed: Vec<(&str, i64)> = rows.iter().map(|(id, at)| (id.as_str(), *at)).collect();
    let sent = lines(&borrowed);
    let page_info = json!({"lines": {
        "start-cursor": cursor("l21", 1021),
        "end-cursor": cursor("l30", 1030),
        "has-next-page?": false,
        "has-previous-page?": true,
    }});
    let q = json!({"lines": {"$": {"offset": 20, "limit": 10}}});

    assert_eq!(ids(&sent, Some(page_info), q).len(), 10);
}

/// Until the server has said where an offset page starts, the client cannot
/// know which of the rows it holds are in it, so it shows none. (TypeScript:
/// "Wait for server to tell us where we start if we don't start from the
/// beginning".)
#[test]
fn an_offset_page_waits_for_the_server_to_say_where_it_starts() {
    let held = lines(&[("l1", 1001), ("l2", 1002), ("l3", 1003)]);
    let q = json!({"lines": {"$": {"offset": 1, "limit": 2}}});

    assert!(ids(&held, None, q).is_empty());
}

/// An offset of zero skips nothing: the query starts at the beginning and
/// needs no page info to show its rows.
#[test]
fn an_offset_of_zero_is_a_query_from_the_beginning() {
    let held = lines(&[("l1", 1001), ("l2", 1002)]);
    let q = json!({"lines": {"$": {"offset": 0, "limit": 5}}});

    assert_eq!(ids(&held, None, q), ["l1", "l2"]);
}

/// A row written locally into an offset page, outside the page's range, is
/// not shown: the page is the server's range, not "rows after skipping N of
/// what happens to be held".
#[test]
fn an_offset_page_keeps_to_the_servers_range() {
    let mut held = lines(&[("l3", 1003), ("l4", 1004)]);
    // Written locally: older than the page's start, newer than its end.
    held.extend(lines(&[("l0", 900), ("l9", 2000)]));
    let page_info = json!({"lines": {
        "start-cursor": cursor("l3", 1003),
        "end-cursor": cursor("l4", 1004),
    }});
    let q = json!({"lines": {"$": {"offset": 2, "limit": 2, "order": {"serverCreatedAt": "asc"}}}});

    assert_eq!(ids(&held, Some(page_info), q), ["l3", "l4"]);
}

// ---------------------------------------------------------------------------
// cursors
// ---------------------------------------------------------------------------

/// `first: 2, after: <l2>`: the next two rows, once the server has said where
/// the page starts.
#[test]
fn a_page_after_a_cursor_shows_the_next_rows() {
    let sent = lines(&[("l3", 1003), ("l4", 1004)]);
    let page_info = json!({"lines": {
        "start-cursor": cursor("l3", 1003),
        "end-cursor": cursor("l4", 1004),
        "has-next-page?": true,
        "has-previous-page?": true,
    }});
    let q = json!({"lines": {"$": {
        "first": 2,
        "after": cursor("l2", 1002),
        "order": {"serverCreatedAt": "asc"},
    }}});

    assert_eq!(ids(&sent, Some(page_info.clone()), q.clone()), ["l3", "l4"]);
    // And none before the server has answered.
    assert!(ids(&sent, None, q).is_empty());
}

/// A query from the beginning is not cut at the end cursor. A row this client
/// just wrote sorts after the last row the server sent; it shows at once, as
/// it does in the TypeScript client (`!isLeadingQuery && endCursor`).
#[test]
fn a_query_from_the_beginning_shows_a_row_written_past_the_end_cursor() {
    let mut held = lines(&[("l1", 1001), ("l2", 1002)]);
    held.extend(lines(&[("mine", 5000)]));
    let page_info = json!({"lines": {
        "start-cursor": cursor("l1", 1001),
        "end-cursor": cursor("l2", 1002),
        "has-next-page?": false,
        "has-previous-page?": false,
    }});
    let q = json!({"lines": {"$": {"order": {"serverCreatedAt": "asc"}}}});

    assert_eq!(ids(&held, Some(page_info), q), ["l1", "l2", "mine"]);
}

/// An ascending `last: 3` tail whose store was patched by a refresh delta:
/// the oldest row left, a new one arrived, and the page info moved with it.
/// The three rows held are the three rows shown.
#[test]
fn an_ascending_tail_shows_the_row_a_delta_added() {
    let held = lines(&[("l2", 1002), ("l3", 1003), ("l4", 1004)]);
    let moved = json!({"lines": {
        "start-cursor": cursor("l2", 1002),
        "end-cursor": cursor("l4", 1004),
        "has-next-page?": false,
        "has-previous-page?": true,
    }});
    let q = json!({"lines": {"$": {"last": 3, "order": {"serverCreatedAt": "asc"}}}});

    assert_eq!(ids(&held, Some(moved), q.clone()), ["l2", "l3", "l4"]);

    // Even with the page info the result had before the delta, the tail is a
    // query from the beginning of its order: the new row is not cut.
    let stale = json!({"lines": {
        "start-cursor": cursor("l1", 1001),
        "end-cursor": cursor("l3", 1003),
    }});
    assert_eq!(ids(&held, Some(stale), q), ["l2", "l3", "l4"]);
}

/// A live read from a cursor (`after`, no limit) is cut at its end cursor,
/// as in TypeScript: a row past it shows when the server's next result moves
/// the end cursor, which a refresh delta's `page-info` does.
#[test]
fn a_read_from_a_cursor_shows_a_new_row_once_its_page_info_moves() {
    let held = lines(&[("l3", 1003), ("l4", 1004), ("l5", 1005)]);
    let q = json!({"lines": {"$": {"after": cursor("l2", 1002), "order": {"serverCreatedAt": "asc"}}}});
    let before = json!({"lines": {
        "start-cursor": cursor("l3", 1003),
        "end-cursor": cursor("l4", 1004),
    }});
    let after = json!({"lines": {
        "start-cursor": cursor("l3", 1003),
        "end-cursor": cursor("l5", 1005),
    }});

    assert_eq!(ids(&held, Some(before), q.clone()), ["l3", "l4"]);
    assert_eq!(ids(&held, Some(after), q), ["l3", "l4", "l5"]);
}

// ---------------------------------------------------------------------------
// date order
// ---------------------------------------------------------------------------

/// A date attribute holds what was written to it: a number of milliseconds
/// or a date as text. Both name a moment, and rows are ordered by the
/// moment, as TypeScript orders them (`new Date(x).getTime()`).
#[test]
fn a_date_attribute_orders_text_and_numbers_by_the_moment() {
    let mut held = lines(&[("early", 1), ("middle", 2), ("late", 3), ("undated", 4)]);
    let at = |id: &str, v: Value| vec![Value::from(id), Value::from(AT), v, Value::from(10_i64)];
    // 2024-01-01T00:00:00Z is 1_704_067_200_000.
    held.push(at("early", Value::from("2023-12-31T23:59:59.000Z")));
    held.push(at("middle", Value::from(1_704_067_200_000_i64)));
    held.push(at("late", Value::from("2024-01-01T00:00:00.001Z")));

    let asc = json!({"lines": {"$": {"order": {"at": "asc"}}}});
    assert_eq!(ids(&held, None, asc), ["undated", "early", "middle", "late"]);
    let desc = json!({"lines": {"$": {"order": {"at": "desc"}}}});
    assert_eq!(ids(&held, None, desc), ["late", "middle", "early", "undated"]);
}

/// The same moment written two ways is one moment: the tie is broken by id,
/// not by which of the two was text.
#[test]
fn the_same_moment_as_text_and_as_a_number_is_a_tie() {
    let mut held = lines(&[("b", 1), ("a", 2)]);
    let at = |id: &str, v: Value| vec![Value::from(id), Value::from(AT), v, Value::from(10_i64)];
    held.push(at("b", Value::from("2024-01-01T00:00:00Z")));
    held.push(at("a", Value::from(1_704_067_200_000_i64)));

    let q = json!({"lines": {"$": {"order": {"at": "asc"}}}});
    assert_eq!(ids(&held, None, q), ["a", "b"]);
}

/// A cursor on a date attribute is compared by the moment too: a page that
/// starts at a cursor whose value is text keeps a row whose value is the
/// number of a later moment.
#[test]
fn a_cursor_on_a_date_attribute_compares_moments() {
    let mut held = lines(&[("first", 1), ("second", 2)]);
    let at = |id: &str, v: Value| vec![Value::from(id), Value::from(AT), v, Value::from(10_i64)];
    held.push(at("first", Value::from("2024-01-01T00:00:00Z")));
    held.push(at("second", Value::from(1_704_067_200_500_i64)));
    let page_info = json!({"lines": {
        "start-cursor": ["first", AT, "2024-01-01T00:00:00Z", 10],
        "end-cursor": ["second", AT, 1_704_067_200_500_i64, 10],
    }});
    let q = json!({"lines": {"$": {
        "after": ["zero", AT, "2023-12-31T00:00:00Z", 10],
        "order": {"at": "asc"},
    }}});

    assert_eq!(ids(&held, Some(page_info), q), ["first", "second"]);
}

// ---------------------------------------------------------------------------
// the typed builder's order
// ---------------------------------------------------------------------------

struct Line;

impl InstantEntity for Line {
    const COLLECTION_NAME: &'static str = "lines";

    fn entity_def() -> EntityDef {
        let mut attrs = HashMap::new();
        attrs.insert("text".to_string(), attr_string());
        attrs.insert("seq".to_string(), attr_number().indexed());
        EntityDef { attrs }
    }

    fn to_value(&self) -> Value {
        Value::Object(Default::default())
    }

    fn from_value(_: &Value) -> Result<Self, String> {
        Ok(Line)
    }
}

const SEQ: NumberField<Line> = NumberField::new("seq");
const TITLE: StringField<Line> = StringField::new("text");

/// The server takes an `order` of exactly one key and refuses any other
/// ("We only support a single key in the `order` clause."). The builder
/// writes the field it was given and nothing beside it.
#[test]
fn a_typed_order_names_one_key() {
    for (query, key, direction) in [
        (Line::query().order(SEQ, OrderDir::Desc).build(), "seq", "desc"),
        (Line::query().order(TITLE, OrderDir::Asc).build(), "text", "asc"),
    ] {
        let order = query
            .get("lines")
            .and_then(|l| l.get("$"))
            .and_then(|d| d.get("order"))
            .and_then(Value::as_object)
            .expect("an order");
        assert_eq!(order.len(), 1, "the order has more than one key: {order:?}");
        assert_eq!(order.get(key).and_then(Value::as_str), Some(direction));
    }
}
