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
//!
//! A question may show rows under others. What it asks for at such a place
//! decides about those in the same way, beside the link that leads there
//! ([`Deciding::across`]).
//!
//! What lies in another row brings one in though that one is as it was. So
//! the store knows what the questions look at there ([`Beyond`]), and names
//! the rows that this decides about when it changes.

use std::collections::HashSet;
use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::Eid;
use serde_json::Value;

use super::device::{name_of, Coverage, Fact, Held};
use super::laid::Laid;
use super::{Result, Tx};

/// The options that make an answer end before its last row: which rows it
/// holds is then a matter of their order too.
pub(crate) const CUTS: [&str; 6] = ["limit", "first", "last", "offset", "after", "before"];

/// Whether one of a question's `options` cuts its answer.
pub(crate) fn is_cut_by(options: &Value) -> bool {
    CUTS.iter().any(|cut| options.get(cut).is_some_and(|by| !by.is_null()))
}

/// What decides about the rows that a question shows, at each of its places.
#[derive(Debug)]
pub(super) struct Deciding {
    /// About those that it asks for by themselves.
    pub itself: Arc<Decides>,
    across: Vec<There>,
}

/// A place of a question that a link leads to.
#[derive(Debug)]
struct There {
    /// `namespace/label`, its forward name.
    link: Arc<str>,
    /// It lies in the rows it leads to.
    reverse: bool,
    decides: Arc<Decides>,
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

impl Deciding {
    /// What decides which rows of `root` are in the answer to `question`, and
    /// which are under those, read by `attrs`.
    pub(super) fn of(question: &str, root: &str, attrs: &AttrsStore) -> Deciding {
        let question: Value = serde_json::from_str(question).unwrap_or_default();
        let Some(asked) = question.get(root) else { return Deciding::unknown() };
        let mut deciding = Deciding { itself: Arc::new(Decides::of(root, asked, attrs)), across: Vec::new() };
        deciding.goes_on(root, asked, attrs);
        deciding
    }

    /// Nobody here can say what does.
    pub(super) fn unknown() -> Deciding {
        Deciding { itself: Arc::new(Decides::unknown()), across: Vec::new() }
    }

    /// Across each link that is `asked` for beside the rows of `space`.
    fn goes_on(&mut self, space: &str, asked: &Value, attrs: &AttrsStore) {
        for (label, asked) in asked.as_object().into_iter().flatten().filter(|(label, _)| *label != "$") {
            let (link, reverse) = match attrs.fwd_ident(space, label) {
                Some(link) => (Some(link), false),
                None => (attrs.rev_ident(space, label), true),
            };
            let Some(link) = link else { continue };
            let Some(there) = (if reverse { Some(link.fwd_etype()) } else { link.rev_etype() }) else { continue };
            let mut decides = Decides::of(there, asked, attrs);
            // That a row is there, and since when, is said with the link.
            decides.own.retain(|name| name.strip_prefix(there) != Some("/id"));
            self.across.push(There { link: name_of(link).into(), reverse, decides: Arc::new(decides) });
            self.goes_on(there, asked, attrs);
        }
    }

    /// What decides, beside the link itself, about a row that a link leads
    /// to: at each place where the question follows it.
    pub(super) fn across(&self, link: &str, reverse: bool) -> Vec<Arc<Decides>> {
        let there = self.across.iter().filter(|there| *there.link == *link && there.reverse == reverse);
        let mut decides: Vec<Arc<Decides>> = there.map(|there| there.decides.clone()).collect();
        if decides.is_empty() {
            decides.push(Arc::new(Decides::unknown()));
        }
        decides
    }
}

impl Decides {
    /// What decides which rows of `space` stand where all this is `asked`.
    fn of(space: &str, asked: &Value, attrs: &AttrsStore) -> Decides {
        let (options, mut decides) = (&asked["$"], Decides::default());
        decides.conditions(space, &options["where"], attrs);
        let is_every = decides == Decides::default();
        if is_every || is_cut_by(options) {
            // When a row was made is said with its id.
            let order = options["order"].as_object().and_then(|order| order.keys().next());
            let by_a_field = order.filter(|label| *label != "serverCreatedAt" && is_cut_by(options));
            decides.path(space, by_a_field.map_or("id", String::as_str), attrs);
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

    /// Whether an answer can tell all of it of an entity in it. What lies in
    /// other rows no answer says of one.
    pub(super) fn can_be_told(&self) -> bool {
        self.is_of_the_row() && !self.is_unknown
    }

    /// Whether an answer that `says` so much of each entity in it does.
    pub(super) fn is_told_by(&self, says: &Coverage) -> bool {
        self.can_be_told() && self.own.iter().all(|name| says.says_all_of(name))
    }

    /// Those of its attributes that lie in other rows.
    fn beyond(&self, attrs: &mut HashSet<Arc<str>>) {
        for Across { there, .. } in &self.across {
            attrs.extend(there.own.iter().cloned());
            there.beyond(attrs);
        }
    }
}

/// What the questions that reads were for look at in other rows than their
/// own.
///
/// ```text
///   {notes: {$: {where: {owner: me, board.name: first}}}}
///
///     board 9 is called "first" now   ─▶   each note on board 9 may be in the answer
/// ```
#[derive(Default)]
pub(super) struct Beyond {
    /// Each way they go there, once.
    ways: Vec<Arc<Decides>>,
    /// The attributes they look at there, by name.
    attrs: Arc<HashSet<Arc<str>>>,
    /// What rows came to say of these that nobody has looked at.
    said: Vec<Said>,
}

/// An entity came to say something else of an attribute, or nothing.
#[derive(Clone, Debug)]
pub(super) struct Said {
    pub attr: Arc<str>,
    pub by: Eid,
    /// One it linked to by that, or links to now.
    pub to: Option<Eid>,
}

impl Beyond {
    /// A question that reads are for is decided so.
    pub(super) fn learns(&mut self, deciding: &Deciding) {
        let there = deciding.across.iter().map(|there| &there.decides);
        for decides in std::iter::once(&deciding.itself).chain(there) {
            if !decides.is_of_the_row() && !self.ways.contains(decides) {
                decides.beyond(Arc::make_mut(&mut self.attrs));
                self.ways.push(decides.clone());
            }
        }
    }

    pub(super) fn attrs(&self) -> &Arc<HashSet<Arc<str>>> {
        &self.attrs
    }

    /// The row of `id` says `facts` from here on, each since the transaction
    /// `told` has at its place. Until now it was `old`.
    pub(super) fn hears(&mut self, id: &Eid, old: Option<&Held>, facts: &[Fact], told: &[i64]) {
        fn of<'a>(facts: &'a [Fact], attr: &str) -> (usize, &'a [Fact]) {
            let from = facts.partition_point(|fact| *fact.attr < *attr);
            (from, &facts[from..from + facts[from..].partition_point(|fact| *fact.attr == *attr)])
        }
        if self.attrs.is_empty() {
            return;
        }
        let held = old.and_then(|old| Some((old, &old.entity.as_ref()?.facts[..])));
        for attr in self.attrs.iter() {
            let (at, now) = of(facts, attr);
            let since = now.first().map(|_| told[at]);
            let (was, before) = held.map_or((&[][..], None), |(old, held)| {
                let (at, was) = of(held, attr);
                (was, was.first().map(|_| old.told_at(at)))
            });
            let is_as_it_was = since == before && now.iter().map(|now| &now.value).eq(was.iter().map(|was| &was.value));
            // What a host brings by itself is older than every answer.
            if is_as_it_was || since.is_some_and(|since| since <= 0) {
                continue;
            }
            let said = |to| Said { attr: attr.clone(), by: id.clone(), to };
            let is_gone = |was: &&Fact| now.binary_search_by(|now| now.value.cmp(&was.value)).is_err();
            self.said.push(said(None));
            self.said.extend(was.iter().filter(is_gone).filter_map(|was| was.value.as_eid()).map(|to| said(Some(to))));
        }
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

    /// Whom it decides about what the rows came to say since this was last
    /// asked.
    ///
    /// The writes that wait are not asked: where one lies on the way, it has
    /// brought the entity in by itself.
    pub(super) fn decided_by_the_rows(&mut self) -> Result<Vec<Eid>> {
        let said = std::mem::take(&mut self.beside.beyond.said);
        self.decided_by(&Laid::default(), &said)
    }

    /// The entities that a question may ask for by now, or no more, for what
    /// others came to say, as the rows have it under the writes of `laid`.
    pub(super) fn decided_by(&mut self, laid: &Laid, said: &[Said]) -> Result<Vec<Eid>> {
        let mut decided = HashSet::new();
        if !said.is_empty() {
            for way in self.beside.beyond.ways.clone() {
                self.led_back(laid, &way, said, &mut decided)?;
            }
        }
        Ok(decided.into_iter().collect())
    }

    /// Add to `near` the entities from which `decides` leads across links to
    /// something of what is `said`.
    fn led_back(&mut self, laid: &Laid, decides: &Decides, said: &[Said], near: &mut HashSet<Eid>) -> Result<()> {
        for Across { link, reverse, there } in &decides.across {
            let is_looked_at = |said: &&Said| there.own.contains(&said.attr);
            let mut far: HashSet<Eid> = said.iter().filter(is_looked_at).map(|said| said.by.clone()).collect();
            self.led_back(laid, there, said, &mut far)?;
            for far in &far {
                near.extend(self.across_from(laid, far, link, !reverse)?);
                if *reverse {
                    near.extend(laid.linked(far, link));
                }
            }
            if *reverse {
                // A link that is gone leads there no more.
                near.extend(said.iter().filter(|said| said.attr == *link).filter_map(|said| said.to.clone()));
            }
        }
        Ok(())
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
            assert_eq!(text(&Deciding::of(&question, "notes", &attrs).itself), decides, "{question}");
        }
        assert_eq!(text(&Deciding::of(r#"{"notes": {}}"#, "notes", &attrs).itself), "notes/id");
        assert_eq!(text(&Deciding::of(r#"{"notes": {}}"#, "boards", &attrs).itself), "?");
    }

    /// And so it does of the rows that are shown under others, at each place
    /// a link leads to.
    #[test]
    fn what_a_question_asks_for_under_a_row_decides_there() {
        let attrs = catalog();
        let mine = json!({"$": {"where": {"owner": "me"}, "fields": ["at"]}});
        let first = json!({"$": {"where": {"owner": "me"}, "order": {"at": "asc"}, "first": 1}});
        for (question, pins, notes, board, pinned_to) in [
            (json!({"boards": {}}), "?", "?", "?", "?"),
            (json!({"boards": {"pins": {}}}), "", "?", "?", "?"),
            (json!({"boards": {"$": {"where": {"name": 1}}, "pins": mine}}), "notes/owner", "?", "?", "?"),
            (json!({"boards": {"notes": first}}), "?", "notes/owner notes/at", "?", "?"),
            (json!({"boards": {"notes": {"$": {"where": {"at": 1}, "first": 1}}}}), "?", "notes/at", "?", "?"),
            (json!({"boards": {"notes": {"$": {"where": {"pinnedTo.name": 1}}}}}), "?",
             "boards/pins<(boards/pins boards/name)", "?", "?"),
            // At two places of the question.
            (json!({"boards": {"pins": {"board": {"pins": mine}}}}), ", notes/owner", "?", "", "?"),
            (json!({"boards": {"notes": {"pinnedTo": {}}, "nobody knows": {}}}), "?", "", "?", ""),
        ] {
            let deciding = Deciding::of(&question.to_string(), "boards", &attrs);
            let across = |link, reverse| {
                let there = deciding.across(link, reverse);
                there.iter().map(|decides| text(decides)).collect::<Vec<_>>().join(", ")
            };
            let is = [("boards/pins", false), ("notes/board", true), ("notes/board", false), ("boards/pins", true)];
            let is = is.map(|(link, reverse)| across(link, reverse));
            assert_eq!(is, [pins, notes, board, pinned_to], "{question}");
        }
    }
}
