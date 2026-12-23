//! Cursors and page info: where a page of a query's result starts and ends.
//!
//! ```text
//!   { "lines": { "$": { "order": {"serverCreatedAt": "asc"}, "first": 100, "after": <cursor> } } }
//!                                                                            ▲
//!   add-query-ok ─▶ result[0].data["page-info"]["lines"]                     │
//!                     start-cursor, end-cursor ──────────────────────────────┘
//!                     has-next-page?, has-previous-page?
//! ```
//!
//! A [`Cursor`] is the server's name for a place in a query's order: one
//! triple of the row at that place, `[entity, attribute, value, created-at]`.
//! For the order `serverCreatedAt` it is the row's `id` triple, so a client
//! that holds a row holds every part of its cursor ([`Cursor::of_row`]). The
//! server checks a cursor's shape and that its attribute is the one the query
//! orders by; it keeps no record of the cursors it handed out.
//!
//! A cursor is opaque to a caller: it is given back as it came, as `after` or
//! `before`. It is kept as JSON text ([`Cursor::to_text`]).

use std::fmt;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::value::Value;

/// A place in a query's order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cursor {
    entity_id: String,
    attr_id: String,
    value: Value,
    created_at_ms: i64,
}

impl Cursor {
    /// The cursor of a row in the order `serverCreatedAt`, from what a client
    /// holds of the row: the id of the entity type's `id` attribute, the
    /// row's id, and the creation time of the row's `id` triple.
    pub fn of_row(id_attr_id: impl Into<String>, entity_id: impl Into<String>, created_at_ms: i64) -> Cursor {
        let entity_id = entity_id.into();
        Cursor {
            value: Value::String(entity_id.clone()),
            entity_id,
            attr_id: id_attr_id.into(),
            created_at_ms,
        }
    }

    /// The row the cursor is at.
    pub fn entity_id(&self) -> &str {
        &self.entity_id
    }

    /// The attribute the query that gave this cursor orders by.
    pub fn attr_id(&self) -> &str {
        &self.attr_id
    }

    /// The row's value of that attribute: where the row stands in the
    /// query's order.
    pub fn value(&self) -> &Value {
        &self.value
    }

    /// When the cursor's triple was created, by the server's clock, in
    /// milliseconds. For the order `serverCreatedAt` this is what the rows
    /// are ordered by.
    pub fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    /// Read a cursor as the server sends it: an array of four, an entity id,
    /// an attribute id, a value and a whole number of milliseconds. `None`
    /// for anything else.
    pub fn from_value(value: &Value) -> Option<Cursor> {
        let [entity_id, attr_id, value, created_at] = value.as_array()?.as_slice() else {
            return None;
        };
        Some(Cursor {
            entity_id: entity_id.as_str()?.to_string(),
            attr_id: attr_id.as_str()?.to_string(),
            value: value.clone(),
            created_at_ms: created_at.as_i64()?,
        })
    }

    /// [`Cursor::from_value`], from JSON.
    pub fn from_json(json: &serde_json::Value) -> Option<Cursor> {
        Cursor::from_value(&Value::from_json(json))
    }

    /// The cursor as the server takes it back: the array of four.
    pub fn to_value(&self) -> Value {
        Value::Array(vec![
            Value::String(self.entity_id.clone()),
            Value::String(self.attr_id.clone()),
            self.value.clone(),
            Value::Int(self.created_at_ms),
        ])
    }

    /// [`Cursor::to_value`], as JSON.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::Value::from(self.to_value())
    }

    /// The cursor as JSON text, to keep it.
    pub fn to_text(&self) -> String {
        self.to_json().to_string()
    }

    /// A cursor kept with [`Cursor::to_text`].
    pub fn from_text(text: &str) -> Option<Cursor> {
        Cursor::from_json(&serde_json::from_str(text).ok()?)
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_text())
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Cursor, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Cursor::from_value(&value).ok_or_else(|| {
            D::Error::custom("a cursor is [entity id, attribute id, value, created-at in milliseconds]")
        })
    }
}

impl From<&Cursor> for Value {
    fn from(cursor: &Cursor) -> Value {
        cursor.to_value()
    }
}

impl From<Cursor> for Value {
    fn from(cursor: Cursor) -> Value {
        cursor.to_value()
    }
}

impl From<&Cursor> for serde_json::Value {
    fn from(cursor: &Cursor) -> serde_json::Value {
        cursor.to_json()
    }
}

/// What the server says about one page of one entity type's rows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PageInfo {
    /// The first row of the page. `None` for a page with no rows.
    pub start_cursor: Option<Cursor>,
    /// The last row of the page. `None` for a page with no rows. Where a
    /// permission rule hid every row of a page it is `None` although
    /// `has_next_page` is true: such a page cannot be read past.
    pub end_cursor: Option<Cursor>,
    pub has_next_page: bool,
    pub has_previous_page: bool,
}

impl PageInfo {
    /// Read one entity type's page info, in the spelling the server sends
    /// (`start-cursor`, `has-next-page?`) or the one a query result carries
    /// (`startCursor`, `hasNextPage`). `None` when `value` is not an object.
    pub fn from_value(value: &Value) -> Option<PageInfo> {
        let fields = value.as_object()?;
        let either = |wire: &str, camel: &str| fields.get(wire).or_else(|| fields.get(camel));
        let cursor = |wire: &str, camel: &str| either(wire, camel).and_then(Cursor::from_value);
        let flag = |wire: &str, camel: &str| either(wire, camel).and_then(Value::as_bool).unwrap_or(false);
        Some(PageInfo {
            start_cursor: cursor("start-cursor", "startCursor"),
            end_cursor: cursor("end-cursor", "endCursor"),
            has_next_page: flag("has-next-page?", "hasNextPage"),
            has_previous_page: flag("has-previous-page?", "hasPreviousPage"),
        })
    }

    /// [`PageInfo::from_value`], from JSON.
    pub fn from_json(json: &serde_json::Value) -> Option<PageInfo> {
        PageInfo::from_value(&Value::from_json(json))
    }

    /// The page info as the server sends it, for an engine that is to run
    /// the page's query again.
    pub fn to_wire(&self) -> Value {
        let cursor = |c: &Option<Cursor>| c.as_ref().map_or(Value::Null, Cursor::to_value);
        Value::Object(
            [
                ("start-cursor".to_string(), cursor(&self.start_cursor)),
                ("end-cursor".to_string(), cursor(&self.end_cursor)),
                ("has-next-page?".to_string(), Value::Bool(self.has_next_page)),
                ("has-previous-page?".to_string(), Value::Bool(self.has_previous_page)),
            ]
            .into_iter()
            .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_cursor_goes_back_to_the_server_as_it_came() {
        let wire = json!(["e-1", "a-id", "e-1", 1_700_000_000_123_i64]);
        let cursor = Cursor::from_json(&wire).expect("a cursor");
        assert_eq!(cursor.to_json(), wire);
        assert_eq!((cursor.entity_id(), cursor.attr_id(), cursor.created_at_ms()), ("e-1", "a-id", 1_700_000_000_123));
        assert_eq!(Cursor::from_text(&cursor.to_text()), Some(cursor.clone()));
        assert_eq!(serde_json::to_value(&cursor).unwrap(), wire);
        assert_eq!(serde_json::from_value::<Cursor>(wire).unwrap(), cursor);
    }

    #[test]
    fn a_cursor_of_an_indexed_attribute_keeps_its_value() {
        // A row with no value for the order attribute: the server sends null.
        for value in [json!(7), json!("b"), json!(null), json!(1.5)] {
            let wire = json!(["e-1", "a-seq", value, 10]);
            assert_eq!(Cursor::from_json(&wire).expect("a cursor").to_json(), wire);
        }
    }

    #[test]
    fn a_row_a_client_holds_names_its_own_cursor() {
        let cursor = Cursor::of_row("a-id", "e-9", 42);
        assert_eq!(cursor.to_json(), json!(["e-9", "a-id", "e-9", 42]));
    }

    #[test]
    fn what_is_not_a_cursor_is_not_read_as_one() {
        for not_one in [
            json!(null),
            json!("e-1"),
            json!(["e-1", "a-id", "e-1"]),
            json!(["e-1", "a-id", "e-1", 1, "extra"]),
            json!([1, "a-id", "e-1", 1]),
            json!(["e-1", 2, "e-1", 1]),
            json!(["e-1", "a-id", "e-1", "soon"]),
            json!(["e-1", "a-id", "e-1", 1.5]),
        ] {
            assert_eq!(Cursor::from_json(&not_one), None, "{not_one}");
            assert!(serde_json::from_value::<Cursor>(not_one).is_err());
        }
    }

    #[test]
    fn page_info_is_read_in_the_servers_spelling_and_in_a_results() {
        let start = json!(["e-1", "a-id", "e-1", 1]);
        let end = json!(["e-2", "a-id", "e-2", 2]);
        let expected = PageInfo {
            start_cursor: Cursor::from_json(&start),
            end_cursor: Cursor::from_json(&end),
            has_next_page: true,
            has_previous_page: false,
        };
        let wire = json!({"start-cursor": start, "end-cursor": end, "has-next-page?": true, "has-previous-page?": false});
        let camel = json!({"startCursor": start, "endCursor": end, "hasNextPage": true, "hasPreviousPage": false});
        assert_eq!(PageInfo::from_json(&wire), Some(expected.clone()));
        assert_eq!(PageInfo::from_json(&camel), Some(expected.clone()));
        assert_eq!(PageInfo::from_value(&expected.to_wire()), Some(expected));
    }

    #[test]
    fn an_empty_page_has_no_cursors() {
        let empty = json!({"start-cursor": null, "end-cursor": null, "has-next-page?": false, "has-previous-page?": true});
        assert_eq!(
            PageInfo::from_json(&empty),
            Some(PageInfo {
                has_previous_page: true,
                ..PageInfo::default()
            })
        );
        assert_eq!(PageInfo::from_json(&json!("not page info")), None);
    }
}
