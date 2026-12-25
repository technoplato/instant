//! What decides whether a row is in the answer to a question, and since when
//! the device has it.
//!
//! An answer says which rows it holds. A row that it does not hold may be one
//! of them by now, and the device may know: another question told it, or this
//! device did it. Only what the question asks for can have brought the row
//! in. A new title is no news of whose the note is.
//!
//! ```text
//!   {notes: {$: {where: {owner: me, board.name: first}}}}
//!
//!     of a note        notes/owner, notes/board
//!     of its board     boards/name
//! ```
//!
//! Of a page, what it is ordered by decides too. Of a question that asks for
//! every row it is the row's id: that it is there.

use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::Eid;
use serde_json::Value;

use super::device::name_of;
use super::laid::Laid;
use super::{Result, Tx};

/// The options that make an answer end before its last row: which rows it
/// holds is then a matter of their order too.
pub(crate) const CUTS: [&str; 6] = ["limit", "first", "last", "offset", "after", "before"];

/// Whether one of a question's `options` cuts its answer.
pub(crate) fn is_cut_by(options: &Value) -> bool {
    CUTS.iter().any(|cut| options.get(cut).is_some_and(|by| !by.is_null()))
}

/// What decides about the rows of one namespace.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Decides {
    /// The attributes of the row that do, by name. A link that lies in it is
    /// one of them.
    own: Vec<Arc<str>>,
    across: Vec<Across>,
    /// Something is asked for that is no attribute known here.
    is_unknown: bool,
}

/// What decides in the rows that a link leads to.
#[derive(Debug, PartialEq)]
struct Across {
    /// `namespace/label`, its forward name.
    link: Arc<str>,
    /// It lies in the rows it leads to.
    reverse: bool,
    there: Decides,
}

/// Since when the device has of a row what decides about it, by the server's
/// transactions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Since {
    /// The newest that told it something of that.
    pub told: i64,
    /// For something of it that the device holds nothing of: the newest that
    /// can have taken it away. `None` when nothing lacks.
    pub lacks: Option<i64>,
    /// No row that is left here says since when something is not there: who
    /// held a link that is gone, or a row that the device never had.
    pub is_unsaid: bool,
}

impl Decides {
    /// What decides which rows of `root` are in the answer to `question`,
    /// read by `attrs`.
    pub(super) fn of(question: &str, root: &str, attrs: &AttrsStore) -> Decides {
        let question: Value = serde_json::from_str(question).unwrap_or_default();
        let Some(asked) = question.get(root) else { return Decides::unknown() };
        let (options, mut decides) = (&asked["$"], Decides::default());
        decides.conditions(root, &options["where"], attrs);
        let is_every = decides == Decides::default();
        if is_every || is_cut_by(options) {
            // When a row was made is said with its id.
            let order = options["order"].as_object().and_then(|order| order.keys().next());
            let by_a_field = order.filter(|label| *label != "serverCreatedAt" && is_cut_by(options));
            decides.path(root, by_a_field.map_or("id", String::as_str), attrs);
        }
        decides
    }

    /// Nobody here can say what does.
    pub(super) fn unknown() -> Decides {
        Decides { is_unknown: true, ..Decides::default() }
    }

    fn conditions(&mut self, space: &str, conditions: &Value, attrs: &AttrsStore) {
        if let Some(each) = conditions.as_array() {
            return each.iter().for_each(|conditions| self.conditions(space, conditions, attrs));
        }
        for (path, says) in conditions.as_object().into_iter().flatten() {
            match path.as_str() {
                "and" | "or" => self.conditions(space, says, attrs),
                path => self.path(space, path, attrs),
            }
        }
    }

    /// `board.owner.name`: each link on the way decides, and where it ends.
    fn path(&mut self, space: &str, path: &str, attrs: &AttrsStore) {
        let (label, beyond) = path.split_once('.').map_or((path, None), |(label, beyond)| (label, Some(beyond)));
        if let Some(attr) = attrs.fwd_ident(space, label) {
            let name: Arc<str> = name_of(attr).into();
            self.look_at(&name);
            if let Some(beyond) = beyond {
                match attr.rev_etype() {
                    Some(there) => self.across(&name, false).path(there, beyond, attrs),
                    None => self.is_unknown = true,
                }
            }
        } else if let Some(attr) = attrs.rev_ident(space, label) {
            let name: Arc<str> = name_of(attr).into();
            let there = self.across(&name, true);
            there.look_at(&name);
            if let Some(beyond) = beyond {
                there.path(attr.fwd_etype(), beyond, attrs);
            }
        } else {
            self.is_unknown = true;
        }
    }

    fn look_at(&mut self, name: &Arc<str>) {
        if !self.own.contains(name) {
            self.own.push(name.clone());
        }
    }

    fn across(&mut self, link: &Arc<str>, reverse: bool) -> &mut Decides {
        let held = self.across.iter().position(|across| across.link == *link && across.reverse == reverse);
        let at = held.unwrap_or_else(|| {
            self.across.push(Across { link: link.clone(), reverse, there: Decides::default() });
            self.across.len() - 1
        });
        &mut self.across[at].there
    }

    /// Whether the row alone says all of it.
    pub(super) fn is_of_the_row(&self) -> bool {
        self.across.is_empty()
    }
}

impl Since {
    /// A write that the server has not answered says it.
    const NOW: Since = Since { told: i64::MAX, lacks: None, is_unsaid: false };

    fn and(self, other: Since) -> Since {
        Since {
            told: self.told.max(other.told),
            lacks: self.lacks.max(other.lacks),
            is_unsaid: self.is_unsaid || other.is_unsaid,
        }
    }
}

impl Tx<'_> {
    /// Since when the device has what `decides` about the entity `id`, which
    /// no write of `laid` names. Of the rows that links lead to one may.
    pub(super) fn since(&mut self, laid: &Laid, id: &Eid, decides: &Decides) -> Result<Since> {
        let own: Vec<&str> = decides.own.iter().map(|name| &**name).collect();
        let (number, told) = self.device_told(id, &own)?;
        let lacks = decides.is_unknown || told.contains(&None);
        let mut since = Since {
            told: told.into_iter().flatten().max().unwrap_or(i64::MIN),
            lacks: lacks.then_some(number),
            is_unsaid: false,
        };
        for Across { link, reverse, there } in &decides.across {
            let far = self.across_from(laid, id, link, *reverse)?;
            if far.is_empty() {
                // A link that lies in the row is one of its own.
                since = since.and(Since { told: i64::MIN, lacks: Some(number), is_unsaid: *reverse });
            }
            for far in far {
                since = since.and(match laid.says_of(&far, &there.own) {
                    true => Since::NOW,
                    false => {
                        let far = self.since(laid, &far, there)?;
                        // Nothing is older than a row there is not.
                        Since { is_unsaid: far.is_unsaid || far.lacks == Some(i64::MIN), ..far }
                    }
                });
            }
        }
        // What lacks elsewhere may lack since this one came to lead there.
        since.lacks = since.lacks.map(|newest| newest.max(number));
        Ok(since)
    }

    /// The entities that `link` leads to from `id`, by the rows and by the
    /// writes that wait.
    fn across_from(&mut self, laid: &Laid, id: &Eid, link: &Arc<str>, reverse: bool) -> Result<Vec<Eid>> {
        if !reverse {
            let facts = self.device_entity(id)?.map_or_else(Vec::new, |entity| entity.facts);
            return Ok(facts.iter().filter(|fact| fact.attr == *link).map(|fact| fact.value.to_eid()).collect());
        }
        let mut holders = self.device_linking(link, id)?;
        let by_a_write = laid.valued(id).filter(|holder| laid.says_of(holder, std::slice::from_ref(link)));
        holders.extend(by_a_write.cloned());
        Ok(holders)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use instant_core::attrs::InstantDBAttr;
    use serde_json::json;

    use super::*;

    /// A note has an owner and a place, and is on one board. A board has a
    /// name, and notes are pinned to it.
    fn catalog() -> AttrsStore {
        let attr = |space: &str, label: &str, link: Option<[&str; 2]>| -> InstantDBAttr {
            serde_json::from_value(json!({
                "id": format!("{space}/{label}"),
                "value-type": if link.is_some() { "ref" } else { "blob" },
                "cardinality": if label == "pins" { "many" } else { "one" },
                "forward-identity": ["f", space, label],
                "reverse-identity": link.map(|[space, label]| json!(["r", space, label])),
            }))
            .expect("an attribute")
        };
        let mut attrs: Vec<InstantDBAttr> =
            ["id", "owner", "at"].iter().map(|label| attr("notes", label, None)).collect();
        attrs.extend(["id", "name"].iter().map(|label| attr("boards", label, None)));
        attrs.push(attr("notes", "board", Some(["boards", "notes"])));
        attrs.push(attr("boards", "pins", Some(["notes", "pinnedTo"])));
        AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect::<HashMap<_, _>>(), None)
    }

    /// What decides, in one line: `notes/board>(boards/name)`.
    fn text(decides: &Decides) -> String {
        let mut parts: Vec<String> = decides.own.iter().map(|name| name.to_string()).collect();
        parts.extend(decides.across.iter().map(|Across { link, reverse, there }| {
            format!("{link}{}({})", if *reverse { "<" } else { ">" }, text(there))
        }));
        parts.extend(decides.is_unknown.then(|| "?".to_string()));
        parts.join(" ")
    }

    #[test]
    fn what_a_question_asks_for_decides_and_nothing_else() {
        let attrs = catalog();
        for (options, decides) in [
            (json!({}), "notes/id"),
            (json!({"fields": ["at"], "order": {"at": "asc"}}), "notes/id"),
            (json!({"where": {"owner": "me"}, "order": {"at": "asc"}}), "notes/owner"),
            (json!({"where": {"owner": "me"}, "order": {"at": "asc"}, "limit": null}), "notes/owner"),
            (json!({"where": {"owner": "me"}, "order": {"at": "asc"}, "limit": 3}), "notes/owner notes/at"),
            (json!({"where": {"owner": "me"}, "limit": 3}), "notes/owner notes/id"),
            (
                json!({"where": {"owner": "me"}, "order": {"serverCreatedAt": "desc"}, "first": 3}),
                "notes/owner notes/id",
            ),
            (
                json!({"where": {"or": [{"owner": "me"}, {"and": [{"at": 1}, {"owner": {"$not": "x"}}]}]}}),
                "notes/owner notes/at",
            ),
            (json!({"where": {"board": {"$isNull": true}}}), "notes/board"),
            (json!({"where": {"board": "b"}}), "notes/board"),
            (json!({"where": {"board.name": "b"}}), "notes/board notes/board>(boards/name)"),
            (
                json!({"where": {"board.name": "b", "board.notes.at": 1}}),
                "notes/board notes/board>(boards/name notes/board<(notes/board notes/at))",
            ),
            (json!({"where": {"pinnedTo": "b"}}), "boards/pins<(boards/pins)"),
            (json!({"where": {"pinnedTo.name": "b"}}), "boards/pins<(boards/pins boards/name)"),
            (json!({"where": {"nobody knows": 1}}), "?"),
            (json!({"where": {"owner": "me", "owner.name": 1}}), "notes/owner ?"),
        ] {
            let question = json!({"notes": {"$": options}}).to_string();
            assert_eq!(text(&Decides::of(&question, "notes", &attrs)), decides, "{question}");
        }
        assert_eq!(text(&Decides::of(r#"{"notes": {}}"#, "notes", &attrs)), "notes/id");
        assert_eq!(text(&Decides::of(r#"{"notes": {}}"#, "boards", &attrs)), "?");
    }
}
