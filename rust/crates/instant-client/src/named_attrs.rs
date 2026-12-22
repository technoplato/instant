//! Writes that name an attribute by what it is called.
//!
//! ```text
//!   ["add-triple", "e1", "todos/title", "one"]        as the Swift client stored it
//!        └─ resolve, with the catalog from init-ok
//!   ["add-triple", "e1", "8f0c…", "one"]              as the server reads it
//!
//!   ["add-triple", "u1", "users/todos", "e1", {..}]   a link named from its far end
//!        └─ the entity and the value change places, and what was asked of
//!           the entity is dropped: it was asked of the other end
//!   ["add-triple", "e1", "41aa…", "u1"]
//! ```
//!
//! A write made by this client names every attribute by the server's id, or
//! by an id it made for an attribute the same write declares. A write brought
//! across from a store the Swift client wrote does not: that client keeps the
//! name (`namespace/name`) and looks the id up each time it sends, so the
//! name is what its store holds. This is that lookup, done by the same rule,
//! so that such a write is sent as the Swift client would have sent it:
//!
//! - an id the catalog holds stays;
//! - a name some attribute declares (its forward identity) becomes that
//!   attribute's id;
//! - a name some link is seen under from its far end (its reverse identity)
//!   becomes that link's id, and a step that sets or removes it is turned to
//!   point forward;
//! - any other name is one the catalog does not have ([`Unread`]). The step
//!   that uses it stays as it is written, and no attribute is made for it.
//!   A write is never sent in part: with such a step, it is not sent.
//!
//! Only a text with a `/` in it is taken for a name. An id is a UUID and has
//! none, so a write of this client's own is never changed here.

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use serde_json::Value;

/// Why a catalog cannot read a step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Unread {
    /// It has no attribute of this name. It may have one another time.
    NoAttribute(String),
    /// A link is named from its far end, by this name, and points at no
    /// entity there: there is nothing to turn round, and never will be.
    NoEntity(String),
}

/// A write's steps, read by a catalog.
#[derive(Debug, PartialEq)]
pub(crate) struct Named {
    /// The steps, with the catalog's id for every attribute it could read.
    /// `None` when none needed a change.
    pub(crate) steps: Option<Value>,
    /// The steps it could not read, by their place. They are as written.
    pub(crate) unread: Vec<(usize, Unread)>,
}

impl Named {
    /// The first name the catalog has no attribute for.
    pub(crate) fn lacks(&self) -> Option<&str> {
        self.unread.iter().find_map(|(_, why)| match why {
            Unread::NoAttribute(name) => Some(name.as_str()),
            Unread::NoEntity(_) => None,
        })
    }

    /// The steps the catalog could read, of those that were `written`.
    /// `None` when that is all of them, as they are.
    pub(crate) fn readable(self, written: &Value) -> Option<Value> {
        if self.unread.is_empty() {
            return self.steps;
        }
        let steps = self.steps.as_ref().unwrap_or(written).as_array()?;
        let is_read = |place: usize| self.unread.iter().all(|(unread, _)| *unread != place);
        let read = steps.iter().enumerate().filter(|(place, _)| is_read(*place));
        Some(read.map(|(_, step)| step.clone()).collect())
    }
}

fn looks_named(id: &str) -> bool {
    id.contains('/')
}

/// What an attribute named in a write is to the server.
enum Attr<'a> {
    /// Already the server's id, or an id this client made.
    AsWritten,
    /// The attribute that declares the name.
    Forward(&'a str),
    /// The link the name is the far end of.
    Reverse(&'a str),
}

impl<'a> Attr<'a> {
    fn id(&self, written: &'a str) -> &'a str {
        match self {
            Attr::AsWritten => written,
            Attr::Forward(id) | Attr::Reverse(id) => id,
        }
    }
}

fn attribute<'a>(written: &'a str, attrs: &'a AttrsStore) -> Result<Attr<'a>, Unread> {
    if !looks_named(written) || attrs.get_attr(written).is_some() {
        return Ok(Attr::AsWritten);
    }
    // A name is a namespace, a `/` and a label. Either may hold a `/` of its
    // own, so every place the name can be cut is asked.
    let cuts = || {
        written
            .match_indices('/')
            .map(|(at, _)| (&written[..at], &written[at + 1..]))
    };
    if let Some(attr) = cuts().find_map(|(namespace, label)| attrs.fwd_ident(namespace, label)) {
        return Ok(Attr::Forward(&attr.id));
    }
    if let Some(attr) = cuts().find_map(|(namespace, label)| attrs.rev_ident(namespace, label)) {
        return Ok(Attr::Reverse(&attr.id));
    }
    Err(Unread::NoAttribute(written.to_string()))
}

/// The attribute a step means by `written`: its id, or the name it declares.
/// `None` for one the catalog does not hold, and for a link's far end.
pub(crate) fn attribute_of<'a>(written: &str, attrs: &'a AttrsStore) -> Option<&'a InstantDBAttr> {
    attrs.get_attr(written).or_else(|| {
        written
            .match_indices('/')
            .find_map(|(at, _)| attrs.fwd_ident(&written[..at], &written[at + 1..]))
    })
}

/// A lookup, `[attribute, value]`, with its attribute named by the server's
/// id. `None` when `value` is not a lookup or needs no change.
fn lookup(value: &Value, attrs: &AttrsStore) -> Result<Option<Value>, Unread> {
    let Some([Value::String(written), of]) = value.as_array().map(Vec::as_slice) else {
        return Ok(None);
    };
    Ok(match attribute(written, attrs)? {
        Attr::AsWritten => None,
        found => Some(Value::Array(vec![
            Value::String(found.id(written).to_string()),
            of.clone(),
        ])),
    })
}

/// One step as the server reads it, or `None` when it already is.
fn step(parts: &[Value], attrs: &AttrsStore) -> Result<Option<Vec<Value>>, Unread> {
    let action = parts.first().and_then(Value::as_str);
    match (action, parts) {
        (
            Some("add-triple" | "retract-triple"),
            [kind, entity, Value::String(written), value, rest @ ..],
        ) => {
            let found = attribute(written, attrs)?;
            let id = found.id(written);
            let entity_now = lookup(entity, attrs)?;
            // A list is a lookup only as the value of a link; anywhere else
            // it is data, and data is never read for names.
            let is_link = attrs.get_attr(id).is_some_and(|attr| attr.is_ref());
            let value_now = if is_link { lookup(value, attrs)? } else { None };
            if matches!(found, Attr::AsWritten) && entity_now.is_none() && value_now.is_none() {
                return Ok(None);
            }
            let entity = entity_now.unwrap_or_else(|| entity.clone());
            let value = value_now.unwrap_or_else(|| value.clone());
            let attribute = Value::String(id.to_string());
            Ok(Some(match found {
                Attr::Reverse(_) => {
                    let points_at_an_entity = match &value {
                        Value::String(_) => true,
                        Value::Array(pair) => pair.len() == 2 && pair[0].is_string(),
                        _ => false,
                    };
                    if !points_at_an_entity {
                        return Err(Unread::NoEntity(written.clone()));
                    }
                    vec![kind.clone(), value, attribute, entity]
                }
                Attr::AsWritten | Attr::Forward(_) => {
                    let mut step = vec![kind.clone(), entity, attribute, value];
                    step.extend(rest.iter().cloned());
                    step
                }
            }))
        }
        (Some("deep-merge-triple"), [kind, entity, Value::String(written), rest @ ..]) => {
            let found = attribute(written, attrs)?;
            let entity_now = lookup(entity, attrs)?;
            if matches!(found, Attr::AsWritten) && entity_now.is_none() {
                return Ok(None);
            }
            let mut step = vec![
                kind.clone(),
                entity_now.unwrap_or_else(|| entity.clone()),
                Value::String(found.id(written).to_string()),
            ];
            step.extend(rest.iter().cloned());
            Ok(Some(step))
        }
        (Some("delete-entity" | "rule-params"), [kind, entity, rest @ ..]) => {
            Ok(lookup(entity, attrs)?.map(|entity| {
                let mut step = vec![kind.clone(), entity];
                step.extend(rest.iter().cloned());
                step
            }))
        }
        _ => Ok(None),
    }
}

/// Whether a step of `steps` may name an attribute by what it is called: a
/// quick look that needs no catalog. Only such a write is given to
/// [`resolve`]; one this client made is not.
pub(crate) fn may_be_named(steps: &Value) -> bool {
    let named = |value: &Value| value.as_str().is_some_and(looks_named);
    let lookup_named = |value: Option<&Value>| {
        value
            .and_then(Value::as_array)
            .is_some_and(|pair| pair.len() == 2 && named(&pair[0]))
    };
    steps.as_array().into_iter().flatten().any(|step| {
        let Some(parts) = step.as_array() else {
            return false;
        };
        match parts.first().and_then(Value::as_str) {
            Some("add-triple" | "retract-triple" | "deep-merge-triple") => {
                parts.get(2).is_some_and(named)
                    || lookup_named(parts.get(1))
                    || lookup_named(parts.get(3))
            }
            Some("delete-entity" | "rule-params") => lookup_named(parts.get(1)),
            _ => false,
        }
    })
}

/// `steps` as the catalog `attrs` reads them: a step is given its ids whole
/// or not at all.
pub(crate) fn resolve(steps: &Value, attrs: &AttrsStore) -> Named {
    let mut changed: Option<Vec<Value>> = None;
    let mut unread = Vec::new();
    let list = steps.as_array().map(Vec::as_slice).unwrap_or_default();
    for (place, one) in list.iter().enumerate() {
        let Some(parts) = one.as_array() else {
            continue;
        };
        match step(parts, attrs) {
            Ok(None) => {}
            Ok(Some(now)) => changed.get_or_insert_with(|| list.to_vec())[place] = Value::Array(now),
            Err(why) => unread.push((place, why)),
        }
    }
    Named { steps: changed.map(Value::Array), unread }
}

/// `steps` with every attribute the catalog holds named by what it is called
/// (`todos/title`), as a host that keeps names reads them: [`resolve`] the
/// other way. An id the catalog does not hold, and a step of any other kind,
/// stay as they are.
pub(crate) fn name_steps(steps: &Value, attrs: &AttrsStore) -> Value {
    let name = |id: &Value| -> Option<Value> {
        let attr = attrs.get_attr(id.as_str()?)?;
        Some(Value::String(format!(
            "{}/{}",
            attr.forward_identity.1, attr.forward_identity.2
        )))
    };
    let lookup = |value: &Value| -> Option<Value> {
        let [written, of] = value.as_array()?.as_slice() else {
            return None;
        };
        Some(Value::Array(vec![name(written)?, of.clone()]))
    };
    let Some(list) = steps.as_array() else {
        return steps.clone();
    };
    Value::Array(
        list.iter()
            .map(|one| {
                let Some(parts) = one.as_array() else {
                    return one.clone();
                };
                let mut now = parts.clone();
                match parts.first().and_then(Value::as_str) {
                    Some("add-triple" | "retract-triple" | "deep-merge-triple")
                        if parts.len() >= 4 =>
                    {
                        let is_link = parts[2]
                            .as_str()
                            .and_then(|id| attrs.get_attr(id))
                            .is_some_and(|attr| attr.is_ref());
                        if let Some(entity) = lookup(&parts[1]) {
                            now[1] = entity;
                        }
                        if is_link {
                            if let Some(value) = lookup(&parts[3]) {
                                now[3] = value;
                            }
                        }
                        if let Some(named) = name(&parts[2]) {
                            now[2] = named;
                        }
                    }
                    Some("delete-entity" | "rule-params") if parts.len() >= 2 => {
                        if let Some(entity) = lookup(&parts[1]) {
                            now[1] = entity;
                        }
                    }
                    _ => {}
                }
                Value::Array(now)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::attrs::InstantDBAttr;
    use serde_json::json;
    use std::collections::HashMap;

    fn catalog() -> AttrsStore {
        let attrs: Vec<InstantDBAttr> = serde_json::from_value(json!([
            {"id": "id-title", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f1", "todos", "title"]},
            {"id": "id-tags", "value-type": "blob", "cardinality": "many",
             "forward-identity": ["f2", "todos", "tags"]},
            {"id": "id-owner", "value-type": "ref", "cardinality": "one",
             "forward-identity": ["f3", "todos", "owner"],
             "reverse-identity": ["r3", "users", "todos"]},
            {"id": "id-odd", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f4", "a/b", "c"]},
        ]))
        .unwrap();
        AttrsStore::new(
            attrs
                .into_iter()
                .map(|attr| (attr.id.clone(), attr))
                .collect::<HashMap<_, _>>(),
            None,
        )
    }

    /// The steps when all of them can be read, or the first reason one cannot.
    fn resolved(steps: Value) -> Result<Option<Value>, Unread> {
        let named = resolve(&steps, &catalog());
        named.unread.into_iter().next().map_or(Ok(named.steps), |(_, why)| Err(why))
    }

    #[test]
    fn a_write_of_this_clients_own_is_left_as_it_is() {
        let own = json!([
            ["add-attr", {"id": "0e9d5c1c-0000-4000-8000-000000000001", "forward-identity": ["x", "todos", "new/field"]}],
            ["add-triple", "e1", "0e9d5c1c-0000-4000-8000-000000000001", "v"],
            ["add-triple", "e1", "id-title", ["todos/title", "t"]],
            ["add-triple", ["id-title", "t"], "id-owner", ["id-title", "u"], {"mode": "update"}],
            ["delete-entity", "e1", "todos"],
            ["rule-params", "e1", "todos", {"k": ["todos/title", "t"]}],
        ]);
        assert!(!may_be_named(&json!([[
            "add-triple",
            "e1",
            "id-title",
            "a/b"
        ]])));
        assert_eq!(resolved(own), Ok(None));
    }

    #[test]
    fn a_name_becomes_the_id_of_the_attribute_that_declares_it() {
        let named = json!([
            ["add-triple", "e1", "todos/title", "one", {"mode": "create"}],
            ["add-triple", "e1", "id-tags", "x"],
            ["retract-triple", "e1", "todos/tags", "y"],
            ["deep-merge-triple", "e1", "todos/title", {"a": 1}, {"mode": "update"}],
            ["add-triple", "e1", "a/b/c", 1],
        ]);
        assert!(may_be_named(&named));
        assert_eq!(
            resolved(named),
            Ok(Some(json!([
                ["add-triple", "e1", "id-title", "one", {"mode": "create"}],
                ["add-triple", "e1", "id-tags", "x"],
                ["retract-triple", "e1", "id-tags", "y"],
                ["deep-merge-triple", "e1", "id-title", {"a": 1}, {"mode": "update"}],
                ["add-triple", "e1", "id-odd", 1],
            ])))
        );
    }

    #[test]
    fn a_lookup_names_its_attribute_where_the_server_reads_one() {
        let named = json!([
            ["add-triple", ["todos/title", "t"], "todos/tags", "x"],
            ["add-triple", "e1", "todos/owner", ["todos/title", "u"]],
            // The value of an attribute that is no link is data.
            ["add-triple", "e1", "todos/title", ["todos/title", "u"]],
            ["delete-entity", ["todos/title", "t"], "todos"],
            ["rule-params", ["todos/title", "t"], "todos", {"k": "v"}],
        ]);
        assert_eq!(
            resolved(named),
            Ok(Some(json!([
                ["add-triple", ["id-title", "t"], "id-tags", "x"],
                ["add-triple", "e1", "id-owner", ["id-title", "u"]],
                ["add-triple", "e1", "id-title", ["todos/title", "u"]],
                ["delete-entity", ["id-title", "t"], "todos"],
                ["rule-params", ["id-title", "t"], "todos", {"k": "v"}],
            ])))
        );
    }

    #[test]
    fn a_link_named_from_its_far_end_is_turned_to_point_forward() {
        let named = json!([
            ["add-triple", "u1", "users/todos", "e1", {"mode": "update"}],
            ["retract-triple", "u1", "users/todos", "e2"],
            ["add-triple", ["todos/title", "t"], "users/todos", ["todos/title", "u"]],
        ]);
        assert_eq!(
            resolved(named),
            Ok(Some(json!([
                ["add-triple", "e1", "id-owner", "u1"],
                ["retract-triple", "e2", "id-owner", "u1"],
                [
                    "add-triple",
                    ["id-title", "u"],
                    "id-owner",
                    ["id-title", "t"]
                ],
            ])))
        );
        assert_eq!(
            resolved(json!([["add-triple", "u1", "users/todos", 7]])),
            Err(Unread::NoEntity("users/todos".into()))
        );
    }

    #[test]
    fn a_name_nothing_answers_to_is_said_wherever_it_stands() {
        for steps in [
            json!([["add-triple", "e1", "todos/missing", "x"]]),
            json!([["add-triple", ["todos/missing", "t"], "id-title", "x"]]),
            json!([["add-triple", "e1", "id-owner", ["todos/missing", "t"]]]),
            json!([["delete-entity", ["todos/missing", "t"]]]),
        ] {
            assert!(may_be_named(&steps));
            assert_eq!(resolved(steps), Err(Unread::NoAttribute("todos/missing".into())));
        }
    }

    /// What can be read is named and shown beside what cannot, which stays
    /// as it was written.
    #[test]
    fn a_step_that_cannot_be_read_hides_no_other() {
        let written = json!([
            ["add-triple", "e1", "todos/title", "one"],
            ["add-triple", "e1", "todos/missing", "x"],
            ["add-triple", "u1", "users/todos", 7],
            ["add-triple", "e1", "id-tags", "a"],
        ]);
        let title = json!(["add-triple", "e1", "id-title", "one"]);
        let named = resolve(&written, &catalog());
        assert_eq!(named.lacks(), Some("todos/missing"));
        let unread = [(1, Unread::NoAttribute("todos/missing".into())), (2, Unread::NoEntity("users/todos".into()))];
        assert_eq!(named.unread, unread);
        assert_eq!(named.steps, Some(json!([title, written[1], written[2], written[3]])));
        assert_eq!(named.readable(&written), Some(json!([title, written[3]])));

        // Read once more, nothing is left to name.
        let again = json!([title, written[1]]);
        assert_eq!(resolve(&again, &catalog()).steps, None);
        assert_eq!(resolve(&again, &catalog()).readable(&again), Some(json!([title])));
        assert_eq!(resolve(&json!([title]), &catalog()).readable(&json!([title])), None);
    }

    #[test]
    fn steps_are_named_back_as_a_host_names_them() {
        let own = json!([
            ["add-triple", "e1", "id-title", "t", {"mode": "create"}],
            ["add-triple", ["id-title", "t"], "id-owner", ["id-title", "u"]],
            ["deep-merge-triple", "e1", "id-tags", {"a": 1}],
            ["retract-triple", "e1", "id-unknown", ["id-title", "data, not a lookup"]],
            ["delete-entity", ["id-title", "t"], "todos"],
            ["rule-params", "e1", "todos", {"k": "v"}],
            ["add-attr", {"id": "id-title"}],
        ]);
        assert_eq!(
            name_steps(&own, &catalog()),
            json!([
                ["add-triple", "e1", "todos/title", "t", {"mode": "create"}],
                ["add-triple", ["todos/title", "t"], "todos/owner", ["todos/title", "u"]],
                ["deep-merge-triple", "e1", "todos/tags", {"a": 1}],
                ["retract-triple", "e1", "id-unknown", ["id-title", "data, not a lookup"]],
                ["delete-entity", ["todos/title", "t"], "todos"],
                ["rule-params", "e1", "todos", {"k": "v"}],
                ["add-attr", {"id": "id-title"}],
            ])
        );
        // And back again is where it started.
        let named = name_steps(&own, &catalog());
        assert_eq!(
            resolved(named),
            Ok(Some(json!([
                ["add-triple", "e1", "id-title", "t", {"mode": "create"}],
                ["add-triple", ["id-title", "t"], "id-owner", ["id-title", "u"]],
                ["deep-merge-triple", "e1", "id-tags", {"a": 1}],
                ["retract-triple", "e1", "id-unknown", ["id-title", "data, not a lookup"]],
                ["delete-entity", ["id-title", "t"], "todos"],
                ["rule-params", "e1", "todos", {"k": "v"}],
                ["add-attr", {"id": "id-title"}],
            ])))
        );
    }
}
