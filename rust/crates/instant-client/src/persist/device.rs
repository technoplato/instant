//! The device's one copy of every entity it was shown or wrote.
//!
//! A query's result is kept under that query ([`super::cache`]): the rows of
//! one are not found by another, and a host that asks what the device holds
//! with no query open finds nothing. Here each entity is kept once, whoever
//! brought it:
//!
//! ```text
//!   a query's result changed ──┐
//!   the server took a write ───┼─▶ device_entities   one row an entity, by its number
//!   an older store's rows ─────┘   device_ids        id            -> number
//!                                  device_scopes     namespace     -> number
//!                                  device_values     attribute, id -> number
//! ```
//!
//! A number says only when the device came to hold the entity: what comes
//! together lies together, whatever its ids, and is written and read back
//! so. An id is what everything outside this module names an entity by.
//!
//! An attribute is kept by what it is called (`todos/title`), never by its
//! id: the rows read the same under the server's catalog, under the one a
//! host declared before any session, and under an older store's.
//!
//! What is kept is what the server said and what it took. A write it has not
//! answered is not in these rows: a read lays it over them ([`super::laid`])
//! from the list the client holds, so a refused write leaves nothing to undo.
//!
//! When an entity goes:
//!
//! - this device deleted it, and the server took the write;
//! - a query that held it stopped holding it, no other result that is kept
//!   holds it, and the device holds nothing of it that the query did not
//!   state. An entity this device changed since a query last stated it stays
//!   (a row moved to another list has left the first list's result, not the
//!   device). One that the server said is gone ([`Removed::is_gone`]) goes all
//!   the same. One that changed since it left the result stays.
//!
//! A read may carry a page ([`super::page`]): the part of its filter, order
//! and bound the store answers itself, from an index, so that a host is
//! handed a page of a namespace and not the namespace. And it may name the
//! facts its host uses: the others are passed over where they lie
//! ([`Part`]).
//!
//! It may say which question it is for, and is then held to what the server
//! last answered that question ([`super::answered`]). For that a row has a
//! number beside its facts: the server's transaction that last changed it,
//! as far as this device was told. And it says since which of them the device
//! has each attribute as it is ([`Tx::device_told`]): a new title is no news
//! of whose the note is.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{CompactDiff, Datom, Eid, SVal};
use instant_core::value::Value;
use rusqlite::params;

use super::answered::{Asking, Judge, Open, Stands, Via};
use super::codec::{
    decode_eid, encode_eid, put_sval, put_varint, read_sval, skip_sval, unzigzag, zigzag, Reader, SortedKeys,
};
use super::found;
use super::laid::{Laid, Waiting};
use super::older_rows::OlderRow;
use super::page::{held, Order, Page};
use super::{Result, Tx};

/// The first byte of an entity's stored facts. The device has each of them
/// since the transaction the row is numbered by,
const TOLD_AS_ONE: u8 = 1;
/// or some since an earlier one, and which is said behind the facts
/// ([`put_told`]).
const TOLD_APART: u8 = 2;

/// The key of [`Tx::device_note`] that says whether an older store's rows
/// are still being brought over.
pub(crate) const IMPORTING: &str = "importing";

/// What `device_entities.local` says of a row, a bit each: this device
/// changed the entity since a query last stated it ([`Entity::local`]),
const CHANGED_HERE: i64 = 1;
/// and the row is not as an older store held it ([`super::hand_back`]).
const SINCE_THE_COPY: i64 = 2;

// ---------------------------------------------------------------------------
// What is kept
// ---------------------------------------------------------------------------

/// One thing held of an entity: an attribute by what it is called, a value,
/// and when the server (or the write) made it.
#[derive(Clone, Debug, PartialEq)]
pub struct Fact {
    /// `namespace/label`, the forward name of the attribute.
    pub attr: Arc<str>,
    pub value: SVal,
    pub time: i64,
}

/// An entity's facts, sorted by attribute, then by value, and shared by
/// whoever reads them.
pub type Facts = Arc<Vec<Fact>>;

/// An entity as the device keeps it.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Entity {
    /// Sorted by attribute, then by value.
    pub facts: Vec<Fact>,
    /// This device changed it since a query last stated it.
    pub local: bool,
}

/// What a read gives back.
#[derive(Clone, Debug, Default)]
pub struct Rows {
    pub entities: Vec<(Eid, Facts)>,
    /// Of the ids a read by ids named: those the device holds nothing of.
    pub gone: Vec<Eid>,
    /// For each question a read by ids was for: which of the entities it
    /// does not show, each by its place in `entities`, though they may look
    /// like its rows. `None` when a read by ids cannot tell: its scopes are
    /// to be read again.
    pub left_out: Vec<Option<Vec<usize>>>,
}

/// Which entities a read wants: those of a namespace, perhaps only those
/// with one value of one attribute, and what they link to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scope {
    pub ns: String,
    /// `(namespace/label, value)`: only the entities that hold it.
    pub filter: Option<(String, Value)>,
    pub follow: Vec<Follow>,
    /// Which of those entities to hand over, when not all.
    pub page: Option<Page>,
    /// The facts its host uses of them, each attribute as `namespace/label`.
    /// `None`: all they hold. What the read chooses them by need not be
    /// named, and is then not handed over. An entity comes with what any
    /// place of the scope names, and whole when a place that names nothing
    /// leads to it.
    pub fields: Option<Vec<String>>,
    /// Hand over which entities the read reaches, and nothing they hold:
    /// for a host that holds the rows and asks which are in the scope now.
    pub only_ids: bool,
    /// The question the read is for. An entity that only looks like one of
    /// its rows, and that the server's last answer to it leaves out, is not
    /// handed over.
    pub asked: Option<Asked>,
}

/// The question a read of the device's rows is for.
#[derive(Clone, Debug, PartialEq)]
pub struct Asked {
    /// What the question is kept under ([`crate::query_hash`]).
    pub key: String,
    /// The order the question states, when it is by one attribute: it says
    /// on which side of a page's end an entity lies. The read's own page may
    /// state none, for a host that reads a page to its end. With none here
    /// the question's own text says whether it is in the order the server
    /// made the rows in.
    pub order: Option<Order>,
    /// Nobody goes on from what the read hands over ([`Scope::once`]).
    pub once: bool,
    /// The host shows the rows the scope itself names already, and reads what
    /// they lead to: a row that a read by its id said to be shown may link to
    /// rows that did not change, and it alone is named then.
    ///
    /// ```text
    ///   {notes: {board: {pins: {}}}}     note 1 is put on board 9
    ///
    ///   named, and read by their ids     note 1, board 9
    ///   read of board 9, and shown       what is pinned to it
    /// ```
    ///
    /// Such rows may be of any place of the question. So the scope says
    /// neither what the question asks for by itself nor by which links it
    /// goes on, and one of them that the question does not show after all
    /// leads nowhere.
    pub shown: bool,
}

/// A link to read across, from the entities one level up.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Follow {
    /// `namespace/label`, the forward name of the link.
    pub attr: String,
    /// The entities one level up are the link's values, not its holders.
    pub reverse: bool,
    pub follow: Vec<Follow>,
    /// Which of the entities across the link to hand over for each entity
    /// one level up, when not all.
    pub page: Option<Page>,
    /// The facts its host uses of those across the link ([`Scope::fields`]).
    pub fields: Option<Vec<String>>,
    /// It is read only because the question filters by what lies across it.
    /// The answer does not say which entities do, so all of them are handed
    /// over.
    pub for_filter: bool,
}

impl Scope {
    pub fn of(ns: &str) -> Scope {
        Scope { ns: ns.to_string(), ..Scope::default() }
    }

    /// Only the entities whose `attr` (`namespace/label`) is `value`.
    pub fn with(mut self, attr: &str, value: serde_json::Value) -> Scope {
        self.filter = Some((attr.to_string(), Value::from_json(&value)));
        self
    }

    pub fn following(mut self, follow: Follow) -> Scope {
        self.follow.push(follow);
        self
    }

    /// Whether the entity `id`, which holds `facts`, is one of those it
    /// names, whatever its page keeps of them.
    pub(super) fn names(&self, id: &Eid, facts: &[Fact]) -> bool {
        facts.iter().any(|fact| namespace_of(&fact.attr) == self.ns)
            && self.filter.as_ref().is_none_or(|(attr, value)| {
                held(id, facts, attr, false).iter().any(|held| held.eq_value(value))
            })
    }

    /// Hand over only what `page` keeps of them.
    pub fn paged(mut self, page: Page) -> Scope {
        self.page = Some(page);
        self
    }

    /// Hand over only these facts of them, each `namespace/label`.
    pub fn selecting(mut self, fields: Vec<String>) -> Scope {
        self.fields = Some(fields);
        self
    }

    /// Read for the question kept under `key`, which orders by `order`.
    pub fn for_question(mut self, key: &str, order: Option<Order>) -> Scope {
        self.asked = Some(Asked { key: key.to_string(), order, once: false, shown: false });
        self
    }

    /// The host shows the rows the scope itself names, and reads what they
    /// lead to ([`Asked::shown`]).
    pub fn of_shown(mut self) -> Scope {
        if let Some(asked) = &mut self.asked {
            asked.shown = true;
        }
        self
    }

    /// The host reads this once, and does not follow what becomes of it. A
    /// screen that has the same question open holds what it was handed
    /// itself, and is told of what this read alone was handed.
    pub fn once(mut self) -> Scope {
        if let Some(asked) = &mut self.asked {
            asked.once = true;
        }
        self
    }

    /// Whether a page is carried, here or on a link.
    pub(crate) fn is_paged(&self) -> bool {
        self.page.is_some() || self.follow.iter().any(Follow::is_paged)
    }

    /// The attributes the pages are read by an index of.
    pub(crate) fn indexes(&self) -> Vec<String> {
        let mut attrs = Vec::new();
        if let Some(page) = &self.page {
            page.indexes(&mut attrs);
        }
        attrs.sort();
        attrs.dedup();
        attrs
    }

    /// From a host's text: `{"ns": "todos", "where": ["todos/status",
    /// "done"], "follow": [{"attr": "todos/owner", "reverse": false,
    /// "follow": []}]}`. The scope, and each link, may carry a `"page"`
    /// ([`Page::from_json`]), and the `"fields"` its host uses
    /// ([`Scope::fields`]); with `"only": "ids"` the read hands over which
    /// entities, and no fact of them. `"asked": {"key": .., "order":
    /// ..}` is the question it is for, with the order the question states,
    /// if any; a read made once says `"once": true` there ([`Scope::once`]),
    /// and one of what rows that are shown lead to `"shown": true`
    /// ([`Asked::shown`]). A link read only to filter by says `"filter":
    /// true`.
    pub fn from_json(json: &serde_json::Value) -> Option<Scope> {
        let filter = match json.get("where") {
            None | Some(serde_json::Value::Null) => None,
            Some(pair) => {
                let pair = pair.as_array()?;
                Some((pair.first()?.as_str()?.to_string(), Value::from_json(pair.get(1)?)))
            }
        };
        Some(Scope {
            ns: json.get("ns")?.as_str()?.to_string(),
            filter,
            follow: Follow::list(json.get("follow"))?,
            page: json.get("page").and_then(Page::from_json),
            fields: fields_of(json),
            only_ids: json.get("only").and_then(|only| only.as_str()) == Some("ids"),
            asked: json.get("asked").and_then(|asked| {
                let says = |what: &str| asked.get(what).and_then(|says| says.as_bool()).unwrap_or(false);
                Some(Asked {
                    key: asked.get("key")?.as_str()?.to_string(),
                    order: asked.get("order").and_then(Order::from_json),
                    once: says("once"),
                    shown: says("shown"),
                })
            }),
        })
    }
}

impl Follow {
    pub fn forward(attr: &str) -> Follow {
        Follow { attr: attr.to_string(), ..Follow::default() }
    }

    pub fn reverse(attr: &str) -> Follow {
        Follow { attr: attr.to_string(), reverse: true, ..Follow::default() }
    }

    pub fn then(mut self, follow: Follow) -> Follow {
        self.follow.push(follow);
        self
    }

    /// Read it only to filter by.
    pub fn to_filter(mut self) -> Follow {
        self.for_filter = true;
        self
    }

    /// Hand over, for each entity one level up, only what `page` keeps of
    /// the entities across the link.
    pub fn paged(mut self, page: Page) -> Follow {
        self.page = Some(page);
        self
    }

    /// Hand over only these facts of the entities across the link, each
    /// `namespace/label`.
    pub fn selecting(mut self, fields: Vec<String>) -> Follow {
        self.fields = Some(fields);
        self
    }

    fn is_paged(&self) -> bool {
        self.page.is_some() || self.follow.iter().any(Follow::is_paged)
    }

    fn list(json: Option<&serde_json::Value>) -> Option<Vec<Follow>> {
        let Some(items) = json.filter(|v| !v.is_null()) else { return Some(Vec::new()) };
        items
            .as_array()?
            .iter()
            .map(|item| {
                Some(Follow {
                    attr: item.get("attr")?.as_str()?.to_string(),
                    reverse: item.get("reverse").and_then(|r| r.as_bool()).unwrap_or(false),
                    follow: Follow::list(item.get("follow"))?,
                    page: item.get("page").and_then(Page::from_json),
                    fields: fields_of(item),
                    for_filter: item.get("filter").and_then(|f| f.as_bool()).unwrap_or(false),
                })
            })
            .collect()
    }
}

/// The attributes a host names in `"fields"`. `None` when it names none, or
/// something that is no name: it is then handed all there is.
fn fields_of(json: &serde_json::Value) -> Option<Vec<String>> {
    let names = json.get("fields")?.as_array()?.iter();
    names.map(|name| name.as_str().map(str::to_string)).collect()
}

/// The namespace of an attribute's name: what is before the first `/`.
pub fn namespace_of(name: &str) -> &str {
    name.split_once('/').map_or(name, |(ns, _)| ns)
}

/// What a host calls an attribute: `namespace/label`.
pub(crate) fn name_of(attr: &InstantDBAttr) -> String {
    format!("{}/{}", attr.fwd_etype(), attr.fwd_label())
}

pub(crate) fn sort(facts: &mut Vec<Fact>) {
    facts.sort_by(|x, y| x.attr.cmp(&y.attr).then_with(|| x.value.cmp(&y.value)));
    facts.dedup_by(|later, earlier| later.attr == earlier.attr && later.value == earlier.value);
}

// ---------------------------------------------------------------------------
// What a query's change brings
// ---------------------------------------------------------------------------

/// An attribute of a query's result, as the catalog had it when the result
/// came.
#[derive(Clone, Debug)]
pub struct Kept {
    /// `namespace/label`.
    pub name: Arc<str>,
    pub many: bool,
}

impl Kept {
    pub(crate) fn of(attr: &InstantDBAttr) -> Kept {
        Kept { name: name_of(attr).into(), many: !attr.has_ea() }
    }
}

/// What these triples say, by the names of their attributes. `kept` has each
/// attribute at its number; one it does not know says nothing.
pub(crate) fn facts_of(datoms: &[Datom], kept: &[Option<Kept>]) -> Vec<Fact> {
    let fact = |datom: &Datom| {
        let kept = kept.get(datom.a as usize)?.as_ref()?;
        Some(Fact { attr: kept.name.clone(), value: datom.v.clone(), time: datom.time().unwrap_or(0) })
    };
    datoms.iter().filter_map(fact).collect()
}

/// What an answer to a query says of the entities in it beyond their facts:
/// the attributes of which it says every value the server holds. One that an
/// entity in the answer came without is one the server does not hold for it.
///
/// ```text
///   {notes: {}}                              all of a note but its links to many
///   {notes: {$: {fields: [at]}}}             notes/at, and notes/id
///   {boards: {pins: {}}}                     all of both, and boards/pins too
///   {boards: {pins: {$: {where: …}}}}        not boards/pins: only those it found
///   {notes: {$: {where: {board.name: …}}}}   nothing of boards: a filter brings the
///                                            rows it looked at, with no more than it
///                                            looked at
/// ```
#[derive(Clone, Debug, Default)]
pub struct Coverage {
    /// By name, `namespace/label`.
    says: HashSet<Arc<str>>,
}

/// Where a query brings the rows of a namespace from.
#[derive(Default)]
struct Brings<'q> {
    /// Each place where the query names the namespace.
    named: Vec<Place<'q>>,
    /// A filter looks at rows of it too, from another namespace.
    looked_at: bool,
}

/// What a query asks for at one place.
#[derive(Default)]
struct Place<'q> {
    /// `None`: every field.
    fields: Option<Vec<&'q str>>,
    /// The links it follows to all they lead to.
    follows: Vec<&'q str>,
}

impl Coverage {
    /// What an InstaQL query covers, read by `attrs`.
    pub fn of(query: &serde_json::Value, attrs: &AttrsStore) -> Coverage {
        let mut brings = HashMap::new();
        for (space, node) in query.as_object().into_iter().flatten() {
            Coverage::walk(space, node, attrs, &mut brings);
        }
        let says = attrs.attrs.values().filter(|attr| {
            let Some(space) = brings.get(attr.fwd_etype()).filter(|space| !space.looked_at) else { return false };
            let label = attr.fwd_label();
            // The server names an entity by its id whatever is asked for.
            let as_a_field = |place: &Place<'_>| {
                attr.has_ea() && place.fields.as_ref().is_none_or(|fields| label == "id" || fields.contains(&label))
            };
            !space.named.is_empty()
                && space.named.iter().all(|place| as_a_field(place) || place.follows.contains(&label))
        });
        let name = |attr: &instant_core::attrs::InstantDBAttr| format!("{}/{}", attr.fwd_etype(), attr.fwd_label());
        Coverage { says: says.map(|attr| Arc::from(name(attr))).collect() }
    }

    fn walk<'q>(
        space: &str,
        node: &'q serde_json::Value,
        attrs: &AttrsStore,
        brings: &mut HashMap<String, Brings<'q>>,
    ) {
        let mut place = Place::default();
        for (key, child) in node.as_object().into_iter().flatten() {
            if key == "$" {
                let fields = child.get("fields").and_then(serde_json::Value::as_array);
                place.fields = fields.map(|fields| fields.iter().filter_map(serde_json::Value::as_str).collect());
                if let Some(filter) = child.get("where") {
                    Coverage::look(space, filter, attrs, brings);
                }
                continue;
            }
            // What is asked for across the link may be some of it: those a
            // filter finds, or a page.
            let options = child.get("$").and_then(serde_json::Value::as_object).into_iter().flatten();
            let mut some = options.filter(|(option, says)| !matches!(option.as_str(), "fields" | "order") && !says.is_null());
            let there = if let Some(attr) = attrs.fwd_ident(space, key) {
                if some.next().is_none() {
                    place.follows.push(key);
                }
                attr.rev_etype()
            } else {
                attrs.rev_ident(space, key).map(|attr| attr.fwd_etype())
            };
            if let Some(there) = there {
                Coverage::walk(there, child, attrs, brings);
            }
        }
        brings.entry(space.to_string()).or_default().named.push(place);
    }

    /// Note the namespaces a filter over `space` looks at beside it.
    fn look(space: &str, filter: &serde_json::Value, attrs: &AttrsStore, brings: &mut HashMap<String, Brings<'_>>) {
        if let Some(parts) = filter.as_array() {
            return parts.iter().for_each(|part| Coverage::look(space, part, attrs, brings));
        }
        for (path, says) in filter.as_object().into_iter().flatten() {
            if matches!(path.as_str(), "and" | "or") {
                Coverage::look(space, says, attrs, brings);
                continue;
            }
            let labels: Vec<&str> = path.split('.').collect();
            let mut space = space;
            for (at, label) in labels.iter().enumerate() {
                let is_last = at + 1 == labels.len();
                let there = match attrs.fwd_ident(space, label) {
                    // The link itself lies in the row it is followed from.
                    Some(attr) if attr.is_ref() && !is_last => attr.rev_etype(),
                    Some(_) => None,
                    None => attrs.rev_ident(space, label).map(|attr| attr.fwd_etype()),
                };
                let Some(there) = there else { break };
                brings.entry(there.to_string()).or_default().looked_at = true;
                space = there;
            }
        }
    }

    /// Whether the answer says every value of this attribute that an entity
    /// in it has.
    pub fn says_all_of(&self, name: &str) -> bool {
        self.says.contains(name)
    }
}

/// An entity that is in a query's result no more.
#[derive(Clone, Debug)]
pub struct Removed {
    pub id: Eid,
    /// As of this transaction of the server's. When the device was told a
    /// change of it since, that is the newer word, and it stays.
    pub upto: i64,
    /// The server said that it was deleted, or meets the query's conditions no
    /// more: it goes whole. Any other stays when this device changed it, or
    /// holds more of it than the query asks for, for a page can leave out one
    /// that is still there.
    pub is_gone: bool,
}

/// One change of a query's result, as the device is to take it.
pub struct Brought<'a> {
    pub diff: &'a CompactDiff,
    /// What changed since the device last took the result, when that is
    /// known: `diff` itself, or a part of it where `diff` says all there is.
    pub change: Option<&'a CompactDiff>,
    /// Each attribute the result ever stated, by the number its triples
    /// carry.
    pub kept: &'a [Option<Kept>],
    pub coverage: &'a Coverage,
    /// The entities that left the result which no other open query holds
    /// and no unanswered write touches.
    pub removable: &'a [Removed],
    /// The result holds every transaction of the server's up to this one.
    pub upto: i64,
    /// This device's writes that the server took as later ones: they stand
    /// over what the result says.
    pub(crate) since: &'a Arc<Waiting>,
    pub leads: &'a Leads,
}

/// The links, by name, that hosts read across from the entity that holds
/// them. An entity that a row comes to link to by one of these is one a host
/// may not have read yet.
pub type Leads = HashSet<Arc<str>>;

/// The entities that `new` links to by one of `leads`, and `old` does not.
/// Both are in the order of [`sort`].
fn led_to(old: &[Fact], new: &[Fact], leads: &Leads) -> Vec<Eid> {
    let mut found = Vec::new();
    if leads.is_empty() {
        return found;
    }
    for links in new.chunk_by(|x, y| x.attr == y.attr).filter(|links| leads.contains(&links[0].attr)) {
        let attr = &links[0].attr;
        let mut held = old[old.partition_point(|fact| fact.attr < *attr)..].iter().peekable();
        for link in links {
            while held.next_if(|fact| fact.attr == *attr && fact.value < link.value).is_some() {}
            if held.peek().is_none_or(|fact| fact.attr != *attr || fact.value != link.value) {
                found.push(link.value.to_eid());
            }
        }
    }
    found
}

/// What the device holds of an entity once an answer said `new` of it.
///
/// What it held before stays where the answer does not speak of it. A fact
/// goes when the answer says every value its attribute has ([`Coverage`]) and
/// not this one, when it was the one value of an attribute that says another
/// now, and when it is among the `unsaid`.
fn merged(
    old: Option<&Entity>,
    mut new: Vec<Fact>,
    coverage: &Coverage,
    many: &HashSet<&str>,
    unsaid: &[Fact],
) -> Entity {
    sort(&mut new);
    let Some(old) = old else { return Entity { facts: new, local: false } };
    let stated: HashSet<&str> = new.iter().map(|fact| &*fact.attr).collect();
    let spaces: HashSet<&str> = new.iter().map(|fact| namespace_of(&fact.attr)).collect();
    let stays = |fact: &&Fact| {
        let name = &*fact.attr;
        let is_said = |among: &[Fact]| {
            let place = |held: &Fact| held.attr.cmp(&fact.attr).then_with(|| held.value.cmp(&fact.value));
            among.binary_search_by(place).is_ok()
        };
        let says_all = coverage.says_all_of(name) && spaces.contains(namespace_of(name));
        let is_replaced = stated.contains(name) && !many.contains(name);
        !(says_all || is_replaced || is_said(unsaid) || is_said(&new))
    };
    let kept: Vec<Fact> = old.facts.iter().filter(stays).cloned().collect();
    if !kept.is_empty() {
        new.extend(kept);
        sort(&mut new);
    }
    Entity { facts: new, local: false }
}

// ---------------------------------------------------------------------------
// Names
// ---------------------------------------------------------------------------

/// The names the rows use, each under a small number, read once and kept
/// with the connection. Forgotten when a transaction that may have added
/// one is undone.
#[derive(Default)]
pub(crate) struct Names {
    loaded: bool,
    by_name: HashMap<Arc<str>, i64>,
    by_id: HashMap<i64, Arc<str>>,
    /// Of these, the ones that say which entity it is: `todos/id`.
    ids: HashSet<i64>,
    /// Whether an entity that goes is written down ([`IMPORTING`]).
    gone_kept: Option<bool>,
    /// The attributes that have an index ([`super::page`]), each with the
    /// number it is kept under; `None` until they are read.
    pub(super) indexed: Option<Arc<Vec<(i64, Arc<str>)>>>,
    /// What is known of the run and of the entities' numbers.
    pub(super) gathering: found::Gathering,
}

impl Names {
    pub(crate) fn forget(&mut self) {
        *self = Names::default();
    }

    fn add(&mut self, id: i64, name: String) {
        let name: Arc<str> = Arc::from(name);
        if name.ends_with("/id") {
            self.ids.insert(id);
        }
        self.by_name.insert(name.clone(), id);
        self.by_id.insert(id, name);
    }

    /// Whether an older store's rows are being brought, as far as is known.
    pub(super) fn copying(&self) -> bool {
        self.gone_kept != Some(false)
    }
}

// ---------------------------------------------------------------------------
// A row's bytes
// ---------------------------------------------------------------------------

/// What a read looks at of an entity it does not hand over whole. The rest is
/// passed over where it lies: a link to thousands, or a long text, is not
/// copied to be thrown away.
///
/// ```text
///   the row      notes/at    notes/body   notes/id     notes/pins   notes/title
///   looked at    the order       ·        whose it is      ·        asked for
///   handed over      ·           ·            ·            ·        asked for
/// ```
///
/// What a read chooses its entities by is looked at whether or not its host
/// asked for it. So is every `id`: it says which namespace the entity is of.
/// Where a row has facts of a namespace and no `id` among them, the first
/// one says it ([`decode`]). So whatever a read asks of an entity, a part of
/// it answers as the whole does.
pub(super) struct Part {
    /// What is handed over, each `namespace/label`, in order.
    asked_for: Vec<String>,
    /// What is looked at, by the numbers its names are kept under.
    looked_at: HashSet<i64>,
    /// Nothing is handed over but which entities there are.
    only_ids: bool,
}

impl Part {
    /// This part, at a place of the scope that asks for `fields`. `None`: the
    /// entities there are handed over whole.
    pub(super) fn at<'p>(part: Option<&'p Part>, fields: &Option<Vec<String>>) -> Option<&'p Part> {
        part.filter(|part| part.only_ids || fields.is_some())
    }

    /// Leave of `facts` what is asked for.
    fn cut(&self, facts: &mut Facts) {
        let is_asked_for = |fact: &Fact| self.asked_for.binary_search_by(|name| (**name).cmp(&fact.attr)).is_ok();
        match Arc::get_mut(facts) {
            Some(own) => own.retain(is_asked_for),
            None => *facts = Arc::new(facts.iter().filter(|fact| is_asked_for(fact)).cloned().collect()),
        }
    }
}

/// Write since when the device has each fact, `told`, behind the facts of a
/// row that is numbered `upto`: how many one after another it has since the
/// same transaction, and by how much that is before `upto`.
///
/// ```text
///   notes/at 5   notes/id 5   notes/owner 5   notes/text 9     the row is of 9
///   ───────────────── 3, 4 ────────────────   ──── 1, 0 ──
/// ```
///
/// Whoever reads the facts alone stops before it.
fn put_told(data: &mut Vec<u8>, told: &[i64], upto: i64) {
    for since in told.chunk_by(|x, y| x == y) {
        put_varint(data, since.len() as u64);
        put_varint(data, upto.saturating_sub(since[0]).max(0) as u64);
    }
}

/// What [`put_told`] wrote of `n` facts.
fn read_told(r: &mut Reader<'_>, n: usize, upto: i64) -> Option<Vec<i64>> {
    let mut told = Vec::with_capacity(n);
    while told.len() < n {
        let (many, before) = (r.varint()? as usize, r.varint()?);
        if many == 0 || many > n - told.len() {
            return None;
        }
        told.resize(told.len() + many, upto.saturating_sub_unsigned(before));
    }
    Some(told)
}

/// The entity a row's bytes say, or as much of it as `part` looks at. `None`
/// when this build cannot read them.
fn decode(data: &[u8], local: i64, names: &Names, part: Option<&Part>) -> Option<Entity> {
    decode_from(&mut Reader::new(data), local, names, part)
}

/// The same, up to what lies behind the facts.
fn decode_from(r: &mut Reader<'_>, local: i64, names: &Names, part: Option<&Part>) -> Option<Entity> {
    fn fact(attr: &Arc<str>, r: &mut Reader<'_>) -> Option<Fact> {
        let value = read_sval(r)?;
        Some(Fact { attr: attr.clone(), value, time: unzigzag(r.varint()?) })
    }
    let told = r.byte()?;
    if !matches!(told, TOLD_AS_ONE | TOLD_APART) {
        return None;
    }
    let n = r.count()?;
    let mut facts = Vec::with_capacity(part.map_or(n, |part| n.min(part.asked_for.len() + 4)));
    // The facts of one attribute lie together, and so do a namespace's: each
    // is asked about once. `first` is where the first fact lies of a
    // namespace none of whose facts is taken so far.
    let mut attr: Option<(i64, &Arc<str>, bool)> = None;
    let (mut space, mut is_said) = ("", false);
    let mut first: Option<(&Arc<str>, Reader<'_>)> = None;
    for _ in 0..n {
        let number = r.varint()? as i64;
        let (name, is_taken) = match attr {
            Some((held, name, is_taken)) if held == number => (name, is_taken),
            _ => {
                let name = names.by_id.get(&number)?;
                if part.is_some() && namespace_of(name) != space {
                    if let Some((name, mut r)) = first.take() {
                        facts.push(fact(name, &mut r)?);
                    }
                    (space, is_said) = (namespace_of(name), false);
                }
                (name, part.is_none_or(|part| part.looked_at.contains(&number)))
            }
        };
        attr = Some((number, name, is_taken));
        if is_taken {
            facts.push(fact(name, r)?);
            (is_said, first) = (true, None);
            continue;
        }
        if !is_said && first.is_none() {
            first = Some((name, r.clone()));
        }
        skip_sval(r)?;
        r.varint()?;
    }
    if let Some((name, mut r)) = first {
        facts.push(fact(name, &mut r)?);
    }
    (told == TOLD_APART || r.is_empty()).then_some(Entity { facts, local: local & CHANGED_HERE != 0 })
}

pub(super) fn key_of(id: &Eid) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    encode_eid(id, &mut key);
    key
}

impl Tx<'_> {
    fn load_names(&mut self) -> Result<()> {
        if self.names.loaded {
            return Ok(());
        }
        let mut read = self.tx.prepare_cached("SELECT id, name FROM device_names")?;
        let mut rows = read.query(())?;
        while let Some(row) = rows.next()? {
            self.names.add(row.get(0)?, row.get(1)?);
        }
        self.names.loaded = true;
        Ok(())
    }

    /// The number a name is kept under, given one if it is new.
    pub(super) fn name_id(&mut self, name: &str) -> Result<i64> {
        self.load_names()?;
        if let Some(id) = self.names.by_name.get(name) {
            return Ok(*id);
        }
        self.exec("INSERT INTO device_names (name) VALUES (?1)", params![name])?;
        let id = self.tx.last_insert_rowid();
        self.names.add(id, name.to_string());
        Ok(id)
    }

    /// The name kept under a number.
    pub(super) fn name_of(&mut self, id: i64) -> Result<Option<Arc<str>>> {
        self.load_names()?;
        Ok(self.names.by_id.get(&id).cloned())
    }

    /// The number a name is kept under, if any row uses it.
    pub(super) fn known_name(&mut self, name: &str) -> Result<Option<i64>> {
        self.load_names()?;
        Ok(self.names.by_name.get(name).copied())
    }

    // -----------------------------------------------------------------------
    // One entity
    // -----------------------------------------------------------------------

    /// The entity under `key` ([`encode_eid`]), if the device holds it, with
    /// its number. A row this build cannot read holds nothing it can say:
    /// the next statement of the entity writes it again, in its place.
    pub(crate) fn device_held(&mut self, key: &[u8]) -> Result<Option<Held>> {
        self.load_names()?;
        self.row(
            "SELECT n, local, tx, data FROM device_entities WHERE n = (SELECT n FROM found_ids WHERE e = ?1)",
            params![key],
            |r| {
                let upto = r.get(2)?;
                let mut data = Reader::new(r.get_ref(3)?.as_blob().unwrap_or_default());
                let entity = decode_from(&mut data, r.get(1)?, self.names, None);
                let facts = entity.as_ref().map_or(0, |entity| entity.facts.len());
                // Nothing lies behind facts that are all of one time.
                let told = if data.is_empty() { None } else { read_told(&mut data, facts, upto) };
                Ok(Held { n: r.get(0)?, upto, entity, told })
            },
        )
    }

    /// As much of the entity under `key` as `part` looks at; `None` within
    /// for a row this build cannot read.
    fn device_part(&mut self, key: &[u8], part: Option<&Part>) -> Result<Option<Option<Entity>>> {
        self.load_names()?;
        self.row(
            "SELECT local, data FROM device_entities WHERE n = (SELECT n FROM found_ids WHERE e = ?1)",
            params![key],
            |r| Ok(decode(r.get_ref(1)?.as_blob().unwrap_or_default(), r.get(0)?, self.names, part)),
        )
    }

    /// The server's transaction that last changed the entity's row, as far
    /// as this device was told. For a row as an older store held it, a number
    /// below 0: that of the newest answer kept there that held it
    /// ([`super::older_answers`]). One that none did is older than them all,
    /// and so is an entity with no row.
    pub(super) fn device_number(&mut self, id: &Eid) -> Result<i64> {
        let number = self.row(
            "SELECT tx FROM device_entities WHERE n = (SELECT n FROM found_ids WHERE e = ?1)",
            params![key_of(id)],
            |r| r.get(0),
        )?;
        Ok(number.map_or(i64::MIN, or_never))
    }

    /// Since which of the server's transactions the device has the entity's
    /// facts of each of these attributes as they are, and `None` for an
    /// attribute it holds nothing of. With the number of the row, as
    /// [`Tx::device_number`] has it.
    pub(crate) fn device_told(&mut self, id: &Eid, attrs: &[&str]) -> Result<(i64, Vec<Option<i64>>)> {
        self.load_names()?;
        let numbers: Vec<Option<i64>> = attrs.iter().map(|attr| self.names.by_name.get(*attr).copied()).collect();
        let since = |data: &[u8], upto: i64| -> Option<Vec<Option<i64>>> {
            let mut r = Reader::new(data);
            let is_apart = r.byte()? == TOLD_APART;
            let n = r.count()?;
            let mut held = Vec::with_capacity(n);
            for _ in 0..n {
                held.push(r.varint()? as i64);
                skip_sval(&mut r)?;
                r.varint()?;
            }
            let told = if is_apart { read_told(&mut r, n, upto)? } else { vec![upto; n] };
            let of = |attr: &Option<i64>| {
                let all = held.iter().zip(&told).filter(|(held, _)| Some(**held) == *attr);
                all.map(|(_, told)| or_never(*told)).max()
            };
            Some(numbers.iter().map(of).collect())
        };
        let told = self.row(
            "SELECT tx, data FROM device_entities WHERE n = (SELECT n FROM found_ids WHERE e = ?1)",
            params![key_of(id)],
            |r| {
                let upto = r.get(0)?;
                Ok((or_never(upto), since(r.get_ref(1)?.as_blob().unwrap_or_default(), upto)))
            },
        )?;
        let (upto, told) = told.unwrap_or((i64::MIN, None));
        Ok((upto, told.unwrap_or_else(|| vec![None; attrs.len()])))
    }

    /// What the device holds of `id`, wherever it is: in its rows, or still
    /// in an older store whose rows have not all come.
    pub(crate) fn device_entity(&mut self, id: &Eid) -> Result<Option<Entity>> {
        self.device_entity_part(id, None)
    }

    /// The same, or at least as much of it as `part` looks at.
    pub(super) fn device_entity_part(&mut self, id: &Eid, part: Option<&Part>) -> Result<Option<Entity>> {
        let key = key_of(id);
        match self.device_part(&key, part)? {
            Some(entity) => Ok(entity),
            None => self.still_behind(&key, id),
        }
    }

    /// The id of the entity numbered `n`, and as much of the entity as `part`
    /// looks at, when `wanted` says so of the id: what is not wanted is not
    /// read.
    pub(super) fn device_row(
        &mut self,
        n: i64,
        part: Option<&Part>,
        wanted: impl FnOnce(&Eid) -> bool,
    ) -> Result<Option<(Eid, Option<Entity>)>> {
        self.load_names()?;
        let names = &*self.names;
        let found = self.tx.prepare_cached("SELECT e, local, data FROM device_entities WHERE n = ?1")?.query_row(
            params![n],
            |r| {
                let Some(id) = decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default()) else { return Ok(None) };
                if !wanted(&id) {
                    return Ok(Some((id, None)));
                }
                let entity = decode(r.get_ref(2)?.as_blob().unwrap_or_default(), r.get(1)?, names, part);
                Ok(entity.map(|entity| (id, Some(entity))))
            },
        );
        Ok(super::optional(found)?.flatten())
    }

    /// Write an entity's row, which is `by` this one's word: over the one
    /// numbered `held`, or a new one under the number `new` gives. The device
    /// has each of its facts since `told`, or with none all of them since
    /// that word. Returns its number. What finds it is not written.
    #[allow(clippy::too_many_arguments)]
    fn write_entity(
        &mut self,
        held: Option<i64>,
        new: fn(&mut Self) -> Result<i64>,
        key: &[u8],
        id: &Eid,
        entity: &Entity,
        by: Word,
        told: &[i64],
    ) -> Result<i64> {
        self.laid.row_changed(id, &entity.facts);
        let (since, upto) = match by {
            Word::OfTheOlder(upto) => (0, upto),
            Word::Since(upto) => (SINCE_THE_COPY, upto),
        };
        let is_apart = told.iter().any(|told| *told != upto);
        let mut data = Vec::with_capacity(8 + entity.facts.len() * 24);
        data.push(if is_apart { TOLD_APART } else { TOLD_AS_ONE });
        put_varint(&mut data, entity.facts.len() as u64);
        for fact in &entity.facts {
            let name = self.name_id(&fact.attr)?;
            put_varint(&mut data, name as u64);
            put_sval(&mut data, &fact.value);
            put_varint(&mut data, zigzag(fact.time));
        }
        if is_apart {
            put_told(&mut data, told, upto);
        }
        let local = since | if entity.local { CHANGED_HERE } else { 0 };
        match held {
            Some(n) => {
                // A row that keeps its marks is written without them: an
                // index finds an older row by its marks, and would be
                // written with them.
                let marks_kept = self.exec(
                    "UPDATE device_entities SET tx = ?3, data = ?4 WHERE n = ?1 AND local = ?2",
                    params![n, local, upto, data],
                )?;
                if marks_kept == 0 {
                    self.exec(
                        "UPDATE device_entities SET local = ?2, tx = ?3, data = ?4 WHERE n = ?1",
                        params![n, local, upto, data],
                    )?;
                }
                Ok(n)
            }
            None => {
                let n = new(self)?;
                self.exec(
                    "INSERT INTO device_entities (n, e, local, tx, data) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![n, key, local, upto, data],
                )?;
                Ok(n)
            }
        }
    }

    /// Write `new` under `key`, in place of `old` (what the device held, as
    /// just read), as `news` left it, and leave in `rows` how what it is
    /// found by changed.
    ///
    /// The row's number never goes back: an answer worked out before a write
    /// of this device's was taken may come after it. And what is said again
    /// is no newer for it.
    fn device_put(
        &mut self,
        key: &[u8],
        id: &Eid,
        old: Option<&Held>,
        new: &Entity,
        news: News<'_>,
        rows: &mut found::Rows,
    ) -> Result<()> {
        let upto = old.map_or(news.upto, |old| old.upto.max(news.upto));
        let told = news.told(old, &new.facts);
        self.beside.beyond.hears(id, old, &new.facts, &told);
        let n = self.write_entity(old.map(|old| old.n), Tx::next_own, key, id, new, Word::Since(upto), &told)?;
        let was = match old.and_then(|old| old.entity.as_ref()) {
            Some(old) => self.finds(id, old)?,
            None => Default::default(),
        };
        let is = self.finds(id, new)?;
        rows.moved(n, was, is);
        Ok(())
    }

    /// The row of `id` holds these facts from here on; with none it goes.
    #[cfg(test)]
    pub(super) fn device_row_is(&mut self, id: &Eid, mut facts: Vec<Fact>) -> Result<()> {
        sort(&mut facts);
        let key = key_of(id);
        let old = self.device_held(&key)?;
        let mut rows = found::Rows::default();
        match facts.is_empty() {
            true => self.device_drop(&key, id, old.as_ref(), &mut rows)?,
            false => {
                let entity = Entity { facts, local: false };
                self.device_put(&key, id, old.as_ref(), &entity, News::up_to(0), &mut rows)?
            }
        }
        self.write_rows(&mut rows)
    }

    /// Whether any entity that goes is written down, so that an older
    /// store's rows, still being brought over, do not bring it back.
    pub(super) fn gone_is_kept(&mut self) -> Result<bool> {
        if let Some(kept) = self.names.gone_kept {
            return Ok(kept);
        }
        let kept = self.device_note(IMPORTING)?.is_some();
        self.names.gone_kept = Some(kept);
        Ok(kept)
    }

    /// Whether the entity under `key` is one that went.
    pub(super) fn is_gone(&self, key: &[u8]) -> Result<bool> {
        Ok(self.row("SELECT 1 FROM device_gone WHERE e = ?1", params![key], |_| Ok(()))?.is_some())
    }

    /// Let go of the entity under `key`, which the device holds as `old`,
    /// and leave in `rows` what found it.
    ///
    /// One an older store held is written down for good: that store holds it
    /// still, and is told should it be used again ([`super::hand_back`]).
    fn device_drop(&mut self, key: &[u8], id: &Eid, old: Option<&Held>, rows: &mut found::Rows) -> Result<()> {
        self.laid.row_changed(id, &[]);
        self.beside.beyond.hears(id, old, &[], &[]);
        if let Some(Held { n, entity, .. }) = old {
            self.exec("DELETE FROM device_entities WHERE n = ?1", params![n])?;
            let was = self.finds(id, entity.as_ref().unwrap_or(&Entity::default()))?;
            rows.moved(*n, was, Default::default());
        }
        if old.is_some_and(|old| old.n < found::OWN) || self.gone_is_kept()? {
            self.exec("INSERT OR IGNORE INTO device_gone (e) VALUES (?1)", params![key])?;
        }
        Ok(())
    }

    /// The entity under `key` is held again: it is not one that went.
    fn device_back(&mut self, key: &[u8]) -> Result<()> {
        if self.gone_is_kept()? {
            self.exec("DELETE FROM device_gone WHERE e = ?1", params![key])?;
        }
        Ok(())
    }

    /// A note the device keeps beside its rows, by key.
    pub(crate) fn device_note(&mut self, key: &str) -> Result<Option<String>> {
        self.row("SELECT value FROM device_notes WHERE key = ?1", params![key], |r| r.get(0))
    }

    /// Write a note, or with `None` remove it.
    pub(crate) fn set_device_note(&mut self, key: &str, value: Option<&str>) -> Result<()> {
        match value {
            Some(value) => self.exec(
                "INSERT INTO device_notes (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![key, value],
            )?,
            None => self.exec("DELETE FROM device_notes WHERE key = ?1", params![key])?,
        };
        if key == IMPORTING {
            self.names.gone_kept = Some(value.is_some());
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // What is not as an older store held it
    // -----------------------------------------------------------------------

    /// The entities that came, or changed, since the copy of an older store,
    /// or with `all` every one: the newest first, from below the number
    /// `before` on, until `facts` facts are read. With them, the number the
    /// next such read goes on from, when there may be more.
    pub(super) fn device_since_the_copy(
        &mut self,
        all: bool,
        before: Option<i64>,
        facts: usize,
    ) -> Result<(Rows, Option<i64>)> {
        self.load_names()?;
        let names = &*self.names;
        // The ones that came since are numbered past every older one; an
        // older one that changed is in an index of its own.
        let came = format!(
            "SELECT n, e, local, data FROM device_entities WHERE n >= {OWN} AND n < ?1 ORDER BY n DESC",
            OWN = found::OWN
        );
        let changed = format!(
            "SELECT n, e, local, data FROM device_entities INDEXED BY device_changed
              WHERE local >= {SINCE_THE_COPY} AND n < {OWN} AND n < ?1 ORDER BY n DESC",
            OWN = found::OWN
        );
        let every = "SELECT n, e, local, data FROM device_entities WHERE n < ?1 ORDER BY n DESC".to_string();
        let mut rows = Rows::default();
        let mut taken = 0;
        for sql in if all { vec![every] } else { vec![came, changed] } {
            let mut read = self.tx.prepare_cached(&sql)?;
            let mut found = read.query(params![before.unwrap_or(i64::MAX)])?;
            while let Some(row) = found.next()? {
                let id = decode_eid(row.get_ref(1)?.as_blob().unwrap_or_default());
                let entity = decode(row.get_ref(3)?.as_blob().unwrap_or_default(), row.get(2)?, names, None);
                let Some((id, entity)) = id.zip(entity) else { continue };
                taken += entity.facts.len().max(1);
                rows.entities.push((id, Arc::new(entity.facts)));
                if taken >= facts {
                    return Ok((rows, Some(row.get(0)?)));
                }
            }
        }
        Ok((rows, None))
    }

    /// The entities `ids` name, each as the server left it: no waiting write
    /// is laid over it. One an older store still has to bring is read there.
    pub(super) fn device_bare(&mut self, ids: &[Eid]) -> Result<Rows> {
        let mut rows = Rows::default();
        for id in ids {
            match self.device_entity(id)?.filter(|entity| !entity.facts.is_empty()) {
                Some(entity) => rows.entities.push((id.clone(), Arc::new(entity.facts))),
                None => rows.gone.push(id.clone()),
            }
        }
        Ok(rows)
    }

    /// The entities an older store held that the device let go of since.
    pub(super) fn device_gone_since_the_copy(&mut self) -> Result<Vec<Eid>> {
        let mut read = self.tx.prepare_cached(
            "SELECT e FROM device_gone WHERE NOT EXISTS (SELECT 1 FROM found_ids i WHERE i.e = device_gone.e)",
        )?;
        let ids = read
            .query_map((), |r| Ok(decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default())))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(ids.into_iter().flatten().collect())
    }

    // -----------------------------------------------------------------------
    // What changes the rows
    // -----------------------------------------------------------------------

    /// Take one change of a query's result. Returns the entities whose rows
    /// changed, those these link to from now on, and those that a question
    /// asks for by what changed ([`super::deciding`]).
    pub(crate) fn device_merge(&mut self, brought: &Brought<'_>) -> Result<Vec<Eid>> {
        // Apart from the kept one, which holds the writes nobody answered.
        let mut since = Laid::default();
        if !brought.since.writes.is_empty() {
            since.follow(self, brought.since)?;
        }
        let many: HashSet<&str> =
            brought.kept.iter().flatten().filter(|kept| kept.many).map(|kept| &*kept.name).collect();
        let changed_at: HashMap<&Eid, (&CompactDiff, usize)> = brought.change.map_or_else(HashMap::new, |change| {
            change.upserted.iter().enumerate().map(|(at, (id, _))| (id, (change, at))).collect()
        });
        let (mut changed, mut linked) = (Vec::new(), Vec::new());
        let mut covered = false;
        let mut rows = found::Rows::default();
        let written = since.attrs_named();
        // In the order the rows lie in, not the order a hash map gave: an
        // answer of thousands then writes each page of them once.
        let upserted = &brought.diff.upserted;
        let keys = SortedKeys::of(upserted.iter().map(|(id, _)| id));
        for (at, key) in keys.iter() {
            let (id, datoms) = &upserted[at];
            let new = facts_of(datoms, brought.kept);
            if new.is_empty() {
                continue;
            }
            // The server states these now: a refused write that said the
            // same lost nothing.
            covered |= self.cover_what_the_server_states(id, &new)?;
            let old = self.device_held(key)?;
            // One an older store still holds is stated over all that store
            // holds of it, as if it had come.
            let behind = match &old {
                Some(_) => None,
                None => self.still_behind(key, id)?,
            };
            let held = old.as_ref().and_then(|old| old.entity.as_ref()).or(behind.as_ref());
            let unsaid = match (held, changed_at.get(id)) {
                (Some(held), Some((change, at))) => self.unsaid(key, held, &new, change, *at, brought)?,
                _ => Vec::new(),
            };
            let mut entity = merged(held, new, brought.coverage, &many, &unsaid);
            if since.touches(id) {
                let Some(facts) = since.lay(id, Some(Arc::new(entity.facts)), 0) else {
                    // This device has deleted it since.
                    if old.is_some() {
                        self.device_drop(key, id, old.as_ref(), &mut rows)?;
                        changed.push(id.clone());
                    }
                    continue;
                };
                entity = Entity { facts: Arc::unwrap_or_clone(facts), local: true };
            }
            if held == Some(&entity) {
                if behind.is_some() {
                    // It comes now, as it is: whoever reads the rows finds
                    // what the server just stated.
                    let by = Word::OfTheOlder(brought.upto);
                    let n = self.write_entity(None, Tx::next_older, key, id, &entity, by, &[])?;
                    rows.put_all(n, self.finds(id, &entity)?);
                    linked.extend(led_to(&[], &entity.facts, brought.leads));
                    changed.push(id.clone());
                }
                continue;
            }
            let in_the_rows = old.as_ref().and_then(|old| old.entity.as_ref());
            linked.extend(led_to(in_the_rows.map_or(&[], |old| &old.facts), &entity.facts, brought.leads));
            // The writes that stand over the answer are in the row, so they
            // were taken no later than it says.
            let taken = old.as_ref().map_or(brought.upto, |old| old.upto.max(brought.upto));
            let news = News { upto: brought.upto, written: written.get(id).map(|attrs| (taken, attrs)) };
            self.device_put(key, id, old.as_ref(), &entity, news, &mut rows)?;
            self.device_back(key)?;
            // What this device had written can be the server's word now, and
            // say nothing else: whoever read it has it.
            if in_the_rows.is_none_or(|old| old.facts != entity.facts) {
                changed.push(id.clone());
            }
        }
        if !brought.removable.is_empty() {
            let stated: HashSet<&str> = brought.kept.iter().flatten().map(|kept| &*kept.name).collect();
            let keys = SortedKeys::of(brought.removable.iter().map(|removed| &removed.id));
            let mut going = Vec::new();
            for (at, key) in keys.iter() {
                let Removed { id, upto, is_gone } = &brought.removable[at];
                let old = self.device_held(key)?;
                if old.as_ref().is_some_and(|old| old.upto > *upto) {
                    continue;
                }
                // One an older store still holds goes before it has come.
                let behind = match &old {
                    Some(_) => None,
                    None => self.still_behind(key, id)?,
                };
                // Changed here since, or held beyond what the query asks for:
                // it left the query's result, and perhaps not the device.
                let is_of_it =
                    |fact: &Fact| stated.contains(&*fact.attr) || brought.coverage.says_all_of(&fact.attr);
                let is_all_of_it = |held: &Entity| !held.local && held.facts.iter().all(is_of_it);
                let held = old.as_ref().and_then(|old| old.entity.as_ref()).or(behind.as_ref());
                if held.is_some_and(|held| *is_gone || is_all_of_it(held)) {
                    going.push((at, key, old));
                }
            }
            // Nor has one that a query nobody has open now was answered
            // with: what is kept of that answer is shown when it is asked
            // again.
            let kept = self.held_by_results(&going.iter().map(|(_, key, _)| *key).collect::<Vec<_>>())?;
            for ((at, key, old), _) in going.into_iter().zip(kept).filter(|(_, is_kept)| !is_kept) {
                let id = &brought.removable[at].id;
                self.device_drop(key, id, old.as_ref(), &mut rows)?;
                changed.push(id.clone());
            }
        }
        self.write_rows(&mut rows)?;
        if covered {
            self.covered_by_the_server()?;
        }
        linked.extend(self.decided_by_the_rows()?);
        // Nearly every one came with what links to it.
        let named: HashSet<&Eid> = changed.iter().collect();
        linked.retain(|id| !named.contains(id));
        changed.extend(linked);
        Ok(changed)
    }

    /// What the answer said until `change` of the entity at this place there
    /// and says no more, and no other answer that is kept says either.
    ///
    /// An answer that says a link in part may have let go of it for two
    /// reasons: the link was taken away, or it leads to something the query
    /// does not ask for any more. Who else says it settles that, as far as
    /// anybody here knows.
    fn unsaid(
        &self,
        key: &[u8],
        held: &Entity,
        new: &[Fact],
        change: &CompactDiff,
        at: usize,
        brought: &Brought<'_>,
    ) -> Result<Vec<Fact>> {
        let mut went = Vec::new();
        for datom in change.went(at) {
            let Some(kept) = brought.kept.get(datom.a as usize).and_then(Option::as_ref) else { continue };
            // What goes anyhow is not asked about: nearly all there is.
            let is_replaced = !kept.many && new.iter().any(|fact| fact.attr == kept.name);
            if is_replaced || brought.coverage.says_all_of(&kept.name) {
                continue;
            }
            let place = |held: &Fact| held.attr.cmp(&kept.name).then_with(|| held.value.cmp(&datom.v));
            if held.facts.binary_search_by(place).is_ok() {
                went.push((kept, datom));
            }
        }
        let triples: Vec<(&str, &SVal)> = went.iter().map(|(_, datom)| (change.attr_id(datom), &datom.v)).collect();
        let said = self.said_by_results(key, &triples)?;
        let unsaid = went.iter().zip(said).filter(|(_, said)| !said);
        let mut unsaid: Vec<Fact> = unsaid
            .map(|((kept, datom), _)| Fact { attr: kept.name.clone(), value: datom.v.clone(), time: 0 })
            .collect();
        sort(&mut unsaid);
        Ok(unsaid)
    }

    /// What the entities `ids` link to by one of `leads`, as the device holds
    /// them under the writes of `waiting`.
    pub(crate) fn device_led_to(&mut self, ids: &[Eid], leads: &Leads, waiting: &Arc<Waiting>) -> Result<Vec<Eid>> {
        self.under(waiting, |tx, laid| {
            let mut found = Vec::new();
            for id in ids {
                found.extend(laid.state(tx, id)?.iter().flat_map(|facts| led_to(&[], facts, leads)));
            }
            Ok(found)
        })
    }

    /// Take writes the server accepted as its transaction `upto`. Returns
    /// the entities they touched, and those that a question asks for by that.
    pub(crate) fn device_apply(&mut self, taken: &Arc<Waiting>, upto: i64) -> Result<Vec<Eid>> {
        // Apart from the kept one, which these writes have not left yet.
        let mut laid = Laid::default();
        laid.follow(self, taken)?;
        let touched = laid.touched();
        let written = laid.attrs_named();
        let mut changed = Vec::new();
        let mut rows = found::Rows::default();
        let keys = SortedKeys::of(touched.iter());
        for (at, key) in keys.iter() {
            let id = &touched[at];
            let old = self.device_held(key)?;
            let held = match &old {
                Some(old) => old.entity.as_ref().map(|entity| entity.facts.clone()),
                None => self.still_behind(key, id)?.map(|entity| entity.facts),
            };
            match laid.lay(id, held.map(Arc::new), 0) {
                Some(facts) => {
                    let entity = Entity { facts: Arc::unwrap_or_clone(facts), local: true };
                    // Though it says what the row said, it is newer: until
                    // now the write alone showed it to a question whose
                    // answer leaves it out.
                    let news = News { upto, written: written.get(id).map(|attrs| (upto, attrs)) };
                    self.device_put(key, id, old.as_ref(), &entity, news, &mut rows)?;
                    changed.push(id.clone());
                    self.device_back(key)?;
                }
                None => {
                    self.device_drop(key, id, old.as_ref(), &mut rows)?;
                    if old.is_some() {
                        changed.push(id.clone());
                    }
                }
            }
        }
        self.write_rows(&mut rows)?;
        if self.gone_is_kept()? {
            self.remember_deletes(laid.steps())?;
        }
        self.beside.are_saved(&touched, upto);
        changed.extend(self.decided_by_the_rows()?);
        Ok(changed)
    }

    /// Take entities an older store held: each is written only if the
    /// device holds nothing of it and it is not one that went since. Returns
    /// how many were written.
    pub(crate) fn device_import<R: Into<OlderRow>>(&mut self, entities: Vec<R>) -> Result<u64> {
        let mut rows = found::Rows::default();
        let mut written = 0;
        for row in entities {
            let OlderRow { id, facts, number } = row.into();
            let key = key_of(&id);
            if self.device_held(&key)?.is_some() {
                continue;
            }
            if let Some(Held { n, entity: Some(entity), .. }) = self.import(None, &key, &id, facts, number)? {
                rows.put_all(n, self.finds(&id, &entity)?);
                written += 1;
            }
            if rows.are_many() {
                self.write_rows(&mut rows)?;
            }
        }
        self.write_rows(&mut rows)?;
        Ok(written)
    }

    /// Take rows that the host has from the server by a way of its own. What
    /// the device holds of an entity is at least as new, and stays: only one
    /// it holds nothing of is written, also one that went. Returns those.
    ///
    /// They are older than every answer ([`Tx::device_number`]): a list that
    /// the server has answered without one of them is right not to have it.
    pub(crate) fn device_take(&mut self, stated: Vec<(Eid, Vec<Fact>)>) -> Result<Vec<Eid>> {
        let mut rows = found::Rows::default();
        let mut taken = Vec::new();
        for (id, mut facts) in stated {
            let Some(time) = facts.iter().map(|fact| fact.time).min() else { continue };
            if self.device_entity(&id)?.is_some() {
                continue;
            }
            // A row says which one it is, whether its host did or not: that
            // is what a list finds it by.
            let spaces: HashSet<&str> = facts.iter().map(|fact| namespace_of(&fact.attr)).collect();
            let own = spaces.into_iter().map(|ns| Arc::from(format!("{ns}/id")));
            let own: Vec<Arc<str>> = own.filter(|name| !facts.iter().any(|fact| fact.attr == *name)).collect();
            facts.extend(own.into_iter().map(|attr| Fact { attr, value: id.to_sval(), time }));
            sort(&mut facts);
            let key = key_of(&id);
            let unread = self.device_held(&key)?;
            let entity = Entity { facts, local: false };
            self.device_put(&key, &id, unread.as_ref(), &entity, News::up_to(0), &mut rows)?;
            self.device_back(&key)?;
            taken.push(id);
        }
        self.write_rows(&mut rows)?;
        Ok(taken)
    }

    /// [`Tx::device_import`] for one part of many: what finds the entities
    /// waits in the run ([`super::found`]), to be written with the rest.
    /// Their numbers do not wait, for without them the entity could not be
    /// told from one that never came. They cost nothing: the entities come
    /// in the order of their ids.
    ///
    /// What finds an entity the device already held goes into the run too: a
    /// process that ended lost its run, and the copy goes over the entities
    /// of that run again ([`super::older_rows`]).
    pub(super) fn device_import_a_part(&mut self, entities: Vec<OlderRow>) -> Result<u64> {
        let mut written = 0;
        for OlderRow { id, facts, number } in entities {
            let key = key_of(&id);
            let held = match self.device_held(&key)? {
                Some(held) if held.entity.is_some() => Some(held),
                unread => {
                    let brought = self.import(unread.map(|held| held.n), &key, &id, facts, number)?;
                    if let Some(brought) = &brought {
                        self.put_in_table(brought.n, &(found::Table::Id, 0, key))?;
                        written += 1;
                    }
                    brought
                }
            };
            if let Some(Held { n, entity: Some(entity), .. }) = held {
                let mut places = self.finds(&id, &entity)?;
                places.retain(|(table, ..)| *table != found::Table::Id);
                self.put_in_run(n, &places)?;
            }
        }
        Ok(written)
    }

    /// Write the row of an entity the device holds nothing of (`unread`: but
    /// a row it cannot read), and not what finds it. `None` for one that
    /// says nothing, or that went meanwhile.
    fn import(
        &mut self,
        unread: Option<i64>,
        key: &[u8],
        id: &Eid,
        mut facts: Vec<Fact>,
        number: i64,
    ) -> Result<Option<Held>> {
        if facts.is_empty() || self.is_gone(key)? {
            return Ok(None);
        }
        sort(&mut facts);
        let entity = Entity { facts, local: false };
        let n = self.write_entity(unread, Tx::next_older, key, id, &entity, Word::OfTheOlder(number), &[])?;
        Ok(Some(Held { n, upto: number, entity: Some(entity), told: None }))
    }

    // -----------------------------------------------------------------------
    // Reading
    // -----------------------------------------------------------------------

    /// The numbers `sql` finds: its first column.
    pub(super) fn numbers(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<i64>> {
        let mut read = self.tx.prepare_cached(sql)?;
        let numbers = read.query_map(params, |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(numbers)
    }

    /// [`Tx::numbers`], as entities met.
    pub(super) fn rows_met(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<Met>> {
        Ok(self.numbers(sql, params)?.into_iter().map(Met::Row).collect())
    }

    /// The entities whose rows may say `value` of the attribute `name`: they
    /// are to be asked.
    pub(super) fn device_holding(&mut self, name: &str, value: &SVal) -> Result<Vec<Met>> {
        if let SVal::Uuid(uuid) = value {
            let mut found = match self.known_name(name)? {
                Some(attr) => self
                    .rows_met("SELECT n FROM found_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?,
                None => Vec::new(),
            };
            // An entity's `id` is not kept among the values that find it: the
            // entity of that id is asked for itself.
            found.push(Met::Id(Eid::Uuid(*uuid)));
            return Ok(found);
        }
        match self.device_indexed(name, value)? {
            Some(found) => Ok(found),
            None => self.device_of(namespace_of(name)),
        }
    }

    /// The entities whose rows are in a namespace.
    pub(super) fn device_of(&mut self, ns: &str) -> Result<Vec<Met>> {
        match self.known_name(ns)? {
            Some(ns) => self.rows_met("SELECT n FROM found_scopes WHERE ns = ?1", params![ns]),
            None => Ok(Vec::new()),
        }
    }

    /// The entities whose rows hold the link `name` to `target`.
    pub(super) fn device_linking(&mut self, name: &str, target: &Eid) -> Result<Vec<Eid>> {
        let (Eid::Uuid(uuid), Some(attr)) = (target, self.known_name(name)?) else { return Ok(Vec::new()) };
        let holders =
            self.numbers("SELECT n FROM found_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?;
        self.ids_of(&holders)
    }

    /// The entities `ids` name, as the device holds them under the writes of
    /// `waiting`: for the tests, who hold what comes to what comes in part
    /// ([`part_tests`]).
    #[cfg(test)]
    pub(crate) fn device_entities(&mut self, ids: &[Eid], waiting: &Arc<Waiting>) -> Result<Rows> {
        let whole = self.device_entities_for(ids, None, &[], &Arc::default(), waiting)?;
        let fields = part_tests::a_choice(&whole);
        let part = self.device_entities_for(ids, Some(&fields), &[], &Arc::default(), waiting)?;
        part_tests::hold(&whole, &fields, &Default::default(), &part, || "by ids".to_string());
        Ok(whole)
    }

    /// The entities `ids` name, as the device holds them under the writes of
    /// `waiting`, each with the facts of `fields` or, with none, all it
    /// holds; and which of them each of the questions `asked` leaves out. A
    /// question is named by what it is kept under, with what is known of its
    /// answer ([`Asking::stands`]). These are `open`.
    pub(crate) fn device_entities_for(
        &mut self,
        ids: &[Eid],
        fields: Option<&[String]>,
        asked: &[(String, Stands)],
        open: &Arc<Vec<Open>>,
        waiting: &Arc<Waiting>,
    ) -> Result<Rows> {
        let mut judges = self.judges_by_id(asked, open);
        let read = self.under(waiting, |tx, laid| {
            let part = match fields {
                Some(fields) => Some(tx.part(fields.to_vec(), &judges.tells(), false)?),
                None => None,
            };
            let mut rows = Rows::default();
            let mut seen: HashSet<&Eid> = HashSet::new();
            for id in ids.iter().filter(|id| seen.insert(*id)) {
                match laid.state_part(tx, id, part.as_ref())? {
                    Some(facts) => {
                        judges.look(tx, laid, rows.entities.len(), id, &facts)?;
                        rows.entities.push((id.clone(), facts));
                    }
                    None => {
                        judges.gone(id);
                        rows.gone.push(id.clone());
                    }
                }
            }
            judges.follow(tx, laid, &rows.entities)?;
            if let Some(part) = &part {
                rows.entities.iter_mut().for_each(|(_, facts)| part.cut(facts));
            }
            Ok(rows)
        });
        let left_out = self.judged_by_id(judges, read.is_err());
        read.map(|rows| Rows { left_out, ..rows })
    }

    /// The entities of `scope`, and those its links lead to, as the device
    /// holds them under the writes of `waiting`: for the tests, as
    /// [`Tx::device_entities`] is.
    #[cfg(test)]
    pub(crate) fn device_read(&mut self, scope: &Scope, waiting: &Arc<Waiting>) -> Result<Rows> {
        let whole = self.device_read_for(scope, &Asking::default(), waiting)?;
        let fields = part_tests::a_choice(&whole);
        let named = part_tests::naming(scope, &mut || Some(fields.clone()));
        let part = self.device_read_for(&named, &Asking::default(), waiting)?;
        part_tests::hold(&whole, &fields, &Default::default(), &part, || format!("{scope:?}"));
        Ok(whole)
    }

    /// The entities of `scope`, and those its links lead to, as the device
    /// holds them under the writes of `waiting`. `asking` is what the client
    /// knows of the question the scope is for.
    pub(crate) fn device_read_for(&mut self, scope: &Scope, asking: &Asking, waiting: &Arc<Waiting>) -> Result<Rows> {
        let mut judge = self.judge(scope, asking)?;
        let read = self.under(waiting, |tx, laid| {
            judge.begins(tx, laid)?;
            let part = tx.part_of(scope)?;
            let reading = match scope.is_paged() {
                true => tx.device_read_paged(scope, part.as_ref(), laid, &mut judge)?,
                false => tx.device_read_whole(scope, part.as_ref(), laid, &mut judge)?,
            };
            Ok(reading.over(part.as_ref()))
        });
        self.judged(judge, read.is_err());
        read
    }

    /// The part of an entity that is `asked_for`, and beside it what a read
    /// `tells` by which entities to hand over.
    pub(super) fn part(&mut self, mut asked_for: Vec<String>, tells: &[String], only_ids: bool) -> Result<Part> {
        self.load_names()?;
        let mut looked_at = self.names.ids.clone();
        // One that no row uses is in none.
        let numbers = asked_for.iter().chain(tells).filter_map(|name| self.names.by_name.get(name.as_str()));
        looked_at.extend(numbers);
        asked_for.sort_unstable();
        Ok(Part { asked_for, looked_at, only_ids })
    }

    /// The part a read of `scope` looks at of what it does not hand over
    /// whole. `None` when that is nothing.
    fn part_of(&mut self, scope: &Scope) -> Result<Option<Part>> {
        let (mut asked_for, mut tells) = (Vec::new(), Vec::new());
        let mut is_whole = true;
        let mut places = vec![(&scope.fields, &scope.page, &scope.follow)];
        while let Some((fields, page, follows)) = places.pop() {
            is_whole &= fields.is_none();
            asked_for.extend(fields.iter().flatten().cloned());
            if let Some(page) = page {
                page.referenced_attrs(&mut tells);
            }
            for follow in follows {
                tells.push(follow.attr.clone());
                places.push((&follow.fields, &follow.page, &follow.follow));
            }
        }
        if is_whole && !scope.only_ids {
            return Ok(None);
        }
        tells.extend(scope.filter.iter().map(|(attr, _)| attr.clone()));
        let order = scope.asked.as_ref().and_then(|asked| asked.order.as_ref());
        tells.extend(order.map(|order| order.attr.clone()));
        if scope.only_ids {
            asked_for.clear();
        }
        self.part(asked_for, &tells, scope.only_ids).map(Some)
    }

    /// [`Tx::device_read`] of a scope with no page: every entity of it.
    fn device_read_whole(
        &mut self,
        scope: &Scope,
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
    ) -> Result<Reading> {
        let mut reading = Reading::default();
        let there = Part::at(part, &scope.fields);
        // What the rows say is in the scope, by the shortest way to it, and
        // what a write may have put in it.
        let candidates = match &scope.filter {
            Some((attr, value)) if matches!(SVal::from_value(value), SVal::Uuid(_)) => {
                let value = SVal::from_value(value);
                let mut found = self.device_holding(attr, &value)?;
                found.extend(laid.valued(&value.to_eid()).cloned().map(Met::Id));
                found
            }
            _ => {
                let mut found = self.device_of(&scope.ns)?;
                found.extend(laid.within(&scope.ns).cloned().map(Met::Id));
                found
            }
        };
        let mut roots = Vec::new();
        for met in candidates {
            if matches!(&met, Met::Id(id) if reading.at.contains_key(id)) {
                continue;
            }
            let Some((id, facts)) = laid.met(self, &met, there)? else { continue };
            if reading.at.contains_key(&id) {
                continue;
            }
            if !scope.names(&id, &facts) {
                continue;
            }
            if !judge.lets_in(self, laid, &id, &facts)? {
                continue;
            }
            roots.push(reading.take(id, facts, there.is_none()));
        }
        self.follow(&roots, &scope.follow, part, laid, judge, &mut reading)?;
        Ok(reading)
    }

    fn follow(
        &mut self,
        parents: &[usize],
        follows: &[Follow],
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
        reading: &mut Reading,
    ) -> Result<()> {
        for follow in follows {
            // What is read to filter by is in no answer, nor is what lies
            // across it.
            let mut unasked = Judge::default();
            let judge = if follow.for_filter { &mut unasked } else { &mut *judge };
            let children = self.across(parents, follow, part, laid, judge, reading)?;
            self.follow(&children, &follow.follow, part, laid, judge, reading)?;
        }
        Ok(())
    }

    /// Every entity across one link from `parents`, as the device holds it
    /// under the writes: where each is in `reading`.
    pub(super) fn across(
        &mut self,
        parents: &[usize],
        follow: &Follow,
        part: Option<&Part>,
        laid: &mut Laid,
        judge: &mut Judge,
        reading: &mut Reading,
    ) -> Result<Vec<usize>> {
        let there = Part::at(part, &follow.fields);
        let link: Arc<str> = Arc::from(follow.attr.as_str());
        let via = |from: Eid| Via { from, link: link.clone(), reverse: follow.reverse };
        let mut next: Vec<Met> = Vec::new();
        let mut parent_ids: HashSet<Eid> = HashSet::new();
        // Which of the parents link to an entity, for who asks: a link that
        // lies at the other end is in the entity's own facts.
        let mut linked_by: HashMap<Eid, Vec<usize>> = HashMap::new();
        for parent in parents {
            let (id, facts) = &reading.entities[*parent];
            if follow.reverse {
                next.extend(self.linking(&follow.attr, id, laid)?);
                parent_ids.insert(id.clone());
            } else {
                for fact in facts.iter().filter(|fact| *fact.attr == *follow.attr) {
                    let id = fact.value.to_eid();
                    if judge.judges() {
                        linked_by.entry(id.clone()).or_default().push(*parent);
                    }
                    next.push(Met::Id(id));
                }
            }
        }
        // Under the writes, what linked here may do so no longer.
        let links = |facts: &[Fact]| {
            !follow.reverse
                || facts.iter().any(|fact| *fact.attr == *follow.attr && parent_ids.contains(&fact.value.to_eid()))
        };
        let mut children = Vec::new();
        let mut seen = Seen::default();
        for met in next {
            if !seen.new(&met) {
                continue;
            }
            let read = match &met {
                // One that another place read in part, and this one hands
                // over whole, is read again.
                Met::Id(id) => reading.at.get(id).copied().filter(|at| there.is_some() || reading.whole[*at]),
                Met::Row(_) => None,
            };
            let at = match read {
                Some(at) => at,
                None => {
                    let Some((id, facts)) = laid.met(self, &met, there)? else { continue };
                    // One that does not link here may be handed over already,
                    // from another place. This one asks nothing of it.
                    if !seen.read(&met, &id) || !links(&facts) {
                        continue;
                    }
                    if !reading.at.contains_key(&id) {
                        let from = || match follow.reverse {
                            true => facts
                                .iter()
                                .filter(|fact| *fact.attr == *follow.attr)
                                .map(|fact| fact.value.to_eid())
                                .filter(|parent| parent_ids.contains(parent))
                                .map(via)
                                .collect(),
                            false => linked_by
                                .get(&id)
                                .into_iter()
                                .flatten()
                                .map(|parent| via(reading.entities[*parent].0.clone()))
                                .collect(),
                        };
                        if !judge.lets_across(self, laid, &id, from)? {
                            continue;
                        }
                    }
                    reading.take(id, facts, there.is_none())
                }
            };
            if links(&reading.entities[at].1) {
                children.push(at);
            }
        }
        Ok(children)
    }

    /// The entities that may hold the link `name` to `target`: by their rows,
    /// or by a write.
    pub(super) fn linking(&mut self, name: &str, target: &Eid, laid: &Laid) -> Result<Vec<Met>> {
        let mut found = match (self.known_name(name)?, target) {
            (Some(attr), Eid::Uuid(uuid)) => {
                self.rows_met("SELECT n FROM found_values WHERE attr = ?1 AND v = ?2", params![attr, &uuid.0[..]])?
            }
            _ => Vec::new(),
        };
        found.extend(laid.valued(target).cloned().map(Met::Id));
        Ok(found)
    }
}

/// An entity as the device holds it, and the number of its row.
pub(crate) struct Held {
    pub(super) n: i64,
    /// The server's transaction that last changed it ([`Tx::device_number`]).
    upto: i64,
    /// `None` when this build cannot read the row.
    pub(super) entity: Option<Entity>,
    /// Since which of them the device has each fact, one for one, and the
    /// same of all facts of an attribute. `None`: all since the row's.
    told: Option<Vec<i64>>,
}

impl Held {
    /// Since when the device has the fact at this place.
    pub(super) fn told_at(&self, at: usize) -> i64 {
        self.told.as_ref().map_or(self.upto, |told| told[at])
    }
}

/// A number of a row or a fact as it is compared: one that no transaction
/// brought is older than them all. 0 takes no room in the file, and nearly
/// every row of an older store's has it.
fn or_never(number: i64) -> i64 {
    if number == 0 {
        i64::MIN
    } else {
        number
    }
}

/// What a row is written anew by.
struct News<'a> {
    /// The server's transaction up to which the answer that says so holds
    /// all, or as which the server took the write that does.
    upto: i64,
    /// The writes of this device's among it: as which transaction the last of
    /// them was taken, and the attributes they set or take a value of. The
    /// server has those so since then, though the device may have held the
    /// same before.
    written: Option<(i64, &'a HashSet<Arc<str>>)>,
}

impl News<'_> {
    fn up_to(upto: i64) -> Self {
        News { upto, written: None }
    }

    /// Since when the device has each of `facts`, where it held `old`. Both
    /// are in the order of [`sort`].
    ///
    /// It goes by the attribute: where one of several values went, those that
    /// stay say something new too. A question may ask for who lacks the one.
    fn told(&self, old: Option<&Held>, facts: &[Fact]) -> Vec<i64> {
        let held = old.and_then(|old| Some((old, &old.entity.as_ref()?.facts)));
        let mut told = Vec::with_capacity(facts.len());
        for new in facts.chunk_by(|x, y| x.attr == y.attr) {
            let attr = &new[0].attr;
            let before = held.and_then(|(old, held)| {
                let at = held.partition_point(|fact| fact.attr < *attr);
                let was = held[at..].iter().take_while(|fact| fact.attr == *attr);
                let is_as_it_was = was.map(|fact| &fact.value).eq(new.iter().map(|fact| &fact.value));
                is_as_it_was.then(|| old.told_at(at))
            });
            let taken = self.written.filter(|(_, attrs)| attrs.contains(attr)).map(|(taken, _)| taken);
            let since = before.unwrap_or(self.upto).max(taken.unwrap_or(i64::MIN));
            told.resize(told.len() + new.len(), since);
        }
        told
    }
}

/// Whose word a row is, and up to which of the server's transactions
/// ([`Tx::device_number`]).
#[derive(Clone, Copy)]
enum Word {
    /// It is as an older store held it.
    OfTheOlder(i64),
    /// It came, or changed, since.
    Since(i64),
}

/// An entity a read came to: by the number of its row, from what finds one,
/// or by its id, from a link or a write.
#[derive(Clone, Debug)]
pub(super) enum Met {
    Row(i64),
    Id(Eid),
}

/// Which entities a read has come to. The same one may be met by its number
/// and by its id.
#[derive(Default)]
pub(super) struct Seen {
    rows: HashSet<i64>,
    ids: HashSet<Eid>,
}

impl Seen {
    /// Whether `met` is new, as far as can be told without reading it.
    pub(super) fn new(&mut self, met: &Met) -> bool {
        match met {
            Met::Row(n) => self.rows.insert(*n),
            Met::Id(id) => self.ids.insert(id.clone()),
        }
    }

    /// Whether `met` is new, now that it is read and its id is `id`.
    pub(super) fn read(&mut self, met: &Met, id: &Eid) -> bool {
        matches!(met, Met::Id(_)) || self.ids.insert(id.clone())
    }
}

#[derive(Default)]
pub(super) struct Reading {
    pub(super) entities: Vec<(Eid, Facts)>,
    pub(super) at: HashMap<Eid, usize>,
    /// Of each entity, whether it is handed over whole.
    whole: Vec<bool>,
}

impl Reading {
    /// Hand over the entity, whole or in part, and say where it is. One that
    /// was handed over in part before is whole from here on.
    pub(super) fn take(&mut self, id: Eid, facts: Facts, whole: bool) -> usize {
        if let Some(at) = self.at.get(&id).copied() {
            if whole && !self.whole[at] {
                self.entities[at].1 = facts;
                self.whole[at] = true;
            }
            return at;
        }
        let at = self.entities.len();
        self.at.insert(id.clone(), at);
        self.entities.push((id, facts));
        self.whole.push(whole);
        at
    }

    /// What the read hands over: of an entity that is not whole, what is
    /// asked for of the `part` it looked at.
    fn over(mut self, part: Option<&Part>) -> Rows {
        if let Some(part) = part {
            let parts = self.entities.iter_mut().zip(&self.whole).filter(|(_, whole)| !**whole);
            parts.for_each(|((_, facts), _)| part.cut(facts));
        }
        Rows { entities: self.entities, ..Rows::default() }
    }
}

impl super::Store {
    /// What the device holds of the entities `scope` names, as its rows
    /// say: no write is laid over them. A client's read
    /// ([`crate::Reactor::device_read`]) lays its unanswered writes over.
    pub fn device_read(&mut self, scope: &Scope) -> Result<Rows> {
        self.device_read_under(scope, &Waiting::none())
    }

    /// [`Store::device_read`](super::Store::device_read) with the writes of
    /// `waiting` laid over the rows.
    pub(crate) fn device_read_under(&mut self, scope: &Scope, waiting: &Arc<Waiting>) -> Result<Rows> {
        // A page's indexes are made the first time one is read by them.
        let wanted = scope.indexes();
        if !wanted.is_empty() && !self.read(|tx| tx.device_unindexed(&wanted))?.is_empty() {
            self.write(|tx| tx.device_index(&wanted))?;
        }
        self.read(|tx| tx.device_read_for(scope, &Asking::default(), waiting))
    }
}

/// The id a host names by text.
pub fn eid(text: &str) -> Eid {
    Eid::of(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::Store;

    fn fact(attr: &str, value: serde_json::Value) -> Fact {
        Fact { attr: Arc::from(attr), value: SVal::from_value(&Value::from_json(&value)), time: 7 }
    }

    const REC: &str = "11111111-1111-4111-8111-111111111111";
    const SEG_A: &str = "22222222-2222-4222-8222-222222222222";
    const SEG_B: &str = "33333333-3333-4333-8333-333333333333";
    const OTHER: &str = "44444444-4444-4444-8444-444444444444";

    fn seeded() -> Store {
        let mut store = Store::open_in_memory().expect("open");
        store
            .write(|tx| {
                tx.device_import(vec![
                    (
                        eid(REC),
                        vec![
                            fact("recordings/id", serde_json::json!(REC)),
                            fact("recordings/title", serde_json::json!("a talk")),
                        ],
                    ),
                    (
                        eid(SEG_A),
                        vec![
                            fact("segments/id", serde_json::json!(SEG_A)),
                            fact("segments/text", serde_json::json!("hello")),
                            fact("segments/recording", serde_json::json!(REC)),
                        ],
                    ),
                    (
                        eid(SEG_B),
                        vec![
                            fact("segments/id", serde_json::json!(SEG_B)),
                            fact("segments/text", serde_json::json!("there")),
                            fact("segments/recording", serde_json::json!(OTHER)),
                        ],
                    ),
                ])
            })
            .expect("import");
        store
    }

    fn ids(rows: &Rows) -> Vec<String> {
        let mut ids: Vec<String> = rows.entities.iter().filter_map(|(id, _)| id.to_text()).collect();
        ids.sort();
        ids
    }

    #[test]
    fn a_namespace_is_read_whole_and_by_an_id_it_holds() {
        let mut store = seeded();
        let all = store.read(|tx| tx.device_read(&Scope::of("segments"), &Waiting::none())).unwrap();
        assert_eq!(ids(&all), [SEG_A, SEG_B]);
        let of_one = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("segments").with("segments/recording", serde_json::json!(REC)),
                    &Waiting::none(),
                )
            })
            .unwrap();
        assert_eq!(ids(&of_one), [SEG_A]);
        // A value that is no id is found by reading the namespace.
        let by_text = store
            .read(|tx| {
                tx.device_read(&Scope::of("segments").with("segments/text", serde_json::json!("there")), &Waiting::none())
            })
            .unwrap();
        assert_eq!(ids(&by_text), [SEG_B]);
    }

    #[test]
    fn a_link_is_read_across_from_either_end() {
        let mut store = seeded();
        let down = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("recordings").following(Follow::reverse("segments/recording")),
                    &Waiting::none(),
                )
            })
            .unwrap();
        assert_eq!(ids(&down), [REC, SEG_A]);
        let up = store
            .read(|tx| {
                tx.device_read(
                    &Scope::of("segments")
                        .with("segments/text", serde_json::json!("hello"))
                        .following(Follow::forward("segments/recording")),
                    &Waiting::none(),
                )
            })
            .unwrap();
        assert_eq!(ids(&up), [REC, SEG_A]);
    }

    /// A task may stand under itself, and one entity be of two kinds with a
    /// link from the one to the other: what the link says is then the id of
    /// the entity that holds it.
    #[test]
    fn a_link_to_the_entity_that_holds_it_is_found_from_its_other_end() {
        let mut store = seeded();
        // A recording that is its own segment, and one of its two.
        let both = vec![
            fact("recordings/id", serde_json::json!(OTHER)),
            fact("segments/id", serde_json::json!(OTHER)),
            fact("segments/recording", serde_json::json!(OTHER)),
            fact("segments/after", serde_json::json!(SEG_A)),
        ];
        store.write(|tx| tx.device_import(vec![(eid(OTHER), both)])).expect("import");

        // What lies past it is read across it.
        let past = Follow::reverse("segments/recording").then(Follow::forward("segments/after"));
        let scope = Scope::of("recordings").with("recordings/id", serde_json::json!(OTHER)).following(past);
        let rows = store.read(|tx| tx.device_read(&scope, &Waiting::none())).unwrap();
        assert_eq!(ids(&rows), [SEG_A, SEG_B, OTHER]);

        // The recording goes, and the segment stays and links to nothing.
        let step = ["delete-entity", OTHER, "recordings"].map(|part| Value::from_json(&serde_json::json!(part)));
        let waiting = Waiting::of(&catalog(false), &[vec![step.to_vec()]]);
        let rows = store.read(|tx| tx.device_read(&Scope::of("segments"), &waiting)).unwrap();
        assert_eq!(ids(&rows), [SEG_A, SEG_B, OTHER]);
        assert_eq!(links(&rows, OTHER), Vec::<serde_json::Value>::new());
    }

    /// As one this device changed a field of and never read.
    #[test]
    fn an_entity_is_found_by_its_id_though_no_fact_of_it_says_it() {
        let mut store = Store::open_in_memory().expect("open");
        let changed = vec![fact("segments/text", serde_json::json!("changed here"))];
        store.write(|tx| tx.device_import(vec![(eid(SEG_A), changed)])).expect("import");
        for (id, found) in [(SEG_A, vec![SEG_A]), (SEG_B, vec![])] {
            let one = Scope::of("segments").with("segments/id", serde_json::json!(id));
            for scope in [one.clone(), one.paged(Page::default())] {
                let rows = store.read(|tx| tx.device_read(&scope, &Waiting::none())).unwrap();
                assert_eq!(ids(&rows), found);
            }
        }
    }

    /// The catalog of the seeded rows: a segment links to its recording, and
    /// with `cascade` goes when the recording does.
    fn catalog(cascade: bool) -> AttrsStore {
        let mut link = serde_json::json!({
            "id": "a-seg-rec", "value-type": "ref", "cardinality": "one",
            "forward-identity": ["f5", "segments", "recording"],
            "reverse-identity": ["r5", "recordings", "segments"],
        });
        if cascade {
            link["on-delete"] = serde_json::json!("cascade");
        }
        let attrs: Vec<instant_core::attrs::InstantDBAttr> = serde_json::from_value(serde_json::json!([
            {"id": "a-rec-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f1", "recordings", "id"]},
            {"id": "a-rec-title", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f2", "recordings", "title"]},
            {"id": "a-seg-id", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f3", "segments", "id"]},
            {"id": "a-seg-text", "value-type": "blob", "cardinality": "one",
             "forward-identity": ["f4", "segments", "text"]},
            link,
        ]))
        .unwrap();
        AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None)
    }

    /// One write: the recording deleted.
    fn the_recording_deleted() -> Vec<Vec<Vec<Value>>> {
        let step = ["delete-entity", REC, "recordings"];
        vec![vec![step.iter().map(|part| Value::from_json(&serde_json::json!(part))).collect()]]
    }

    fn links(rows: &Rows, id: &str) -> Vec<serde_json::Value> {
        rows.entities
            .iter()
            .filter(|(held, _)| held.to_text().as_deref() == Some(id))
            .flat_map(|(_, facts)| facts.iter())
            .filter(|fact| &*fact.attr == "segments/recording")
            .map(|fact| fact.value.to_json())
            .collect()
    }

    #[test]
    fn an_unanswered_delete_takes_the_links_to_what_it_deleted_from_rows_no_write_names() {
        let mut store = seeded();
        let waiting = Waiting::of(&catalog(false), &the_recording_deleted());
        // The segments are named by no write: only the device's rows hold
        // their links to the recording.
        let rows = store.read(|tx| tx.device_read(&Scope::of("segments"), &waiting)).unwrap();
        assert_eq!(ids(&rows), [SEG_A, SEG_B], "no segment goes with the recording");
        assert!(links(&rows, SEG_A).is_empty(), "its link to the deleted recording is gone");
        assert_eq!(links(&rows, SEG_B), [serde_json::json!(OTHER)], "a link elsewhere stays");
        let one = store.read(|tx| tx.device_entities(&[eid(SEG_A), eid(REC)], &waiting)).unwrap();
        assert_eq!(ids(&one), [SEG_A]);
        assert!(links(&one, SEG_A).is_empty());
        assert_eq!(one.gone, [eid(REC)]);
        // And nothing was written: with no write the rows read as before.
        let before = store.read(|tx| tx.device_read(&Scope::of("segments"), &Waiting::none())).unwrap();
        assert_eq!(links(&before, SEG_A), [serde_json::json!(REC)]);
    }

    #[test]
    fn a_delete_takes_what_it_cascades_to_unanswered_and_once_the_server_took_it() {
        let mut store = seeded();
        let waiting = Waiting::of(&catalog(true), &the_recording_deleted());
        let rows = store.read(|tx| tx.device_read(&Scope::of("segments"), &waiting)).unwrap();
        assert_eq!(ids(&rows), [SEG_B], "the recording's segment goes with it");

        // The server took the delete: the device's rows lose both, and say so.
        let mut changed: Vec<String> = store
            .write(|tx| tx.device_apply(&waiting, 0))
            .unwrap()
            .iter()
            .filter_map(|id| id.to_text())
            .collect();
        changed.sort();
        assert_eq!(changed, [REC, SEG_A]);
        let left = store.read(|tx| tx.device_read(&Scope::of("segments"), &Waiting::none())).unwrap();
        assert_eq!(ids(&left), [SEG_B]);
        let recordings = store.read(|tx| tx.device_read(&Scope::of("recordings"), &Waiting::none())).unwrap();
        assert!(recordings.entities.is_empty());
    }

    #[test]
    fn a_step_that_fails_takes_the_names_it_gave_with_it() {
        let mut store = Store::open_in_memory().expect("open");
        let segment = |id: &str, text: &str| vec![(eid(id), vec![fact("segments/text", serde_json::json!(text))])];
        store
            .write(|tx| {
                let undone = tx.nested(|tx| {
                    tx.device_import(segment(SEG_A, "undone"))?;
                    Err::<(), _>(super::super::Error::Invariant("undone".into()))
                });
                assert!(undone.is_err());
                tx.device_import(segment(SEG_B, "kept"))
            })
            .expect("the rest of the transaction stands");
        // As a client that opens the file later has them: from the file.
        store.names.forget();
        let rows = store.device_read(&Scope::of("segments")).expect("read");
        assert_eq!(ids(&rows), [SEG_B], "a row is under names the file holds");
    }

    /// Since when the device has the id, the recording and the text of a
    /// segment, and the number of its row.
    fn since(store: &mut Store, id: &str) -> (i64, Vec<Option<i64>>) {
        let attrs = ["segments/id", "segments/recording", "segments/text"];
        store.read(|tx| tx.device_told(&eid(id), &attrs)).unwrap()
    }

    /// The text of the first segment set, and taken by the server as `upto`.
    fn set_text(store: &mut Store, text: &str, upto: i64) {
        let step = ["add-triple", SEG_A, "a-seg-text", text].map(|part| Value::from_json(&serde_json::json!(part)));
        let taken = Waiting::of(&catalog(false), &[vec![step.to_vec()]]);
        store.write(|tx| tx.device_apply(&taken, upto)).unwrap();
    }

    #[test]
    fn a_row_says_since_when_it_has_what_is_older_than_itself() {
        let never = Some(i64::MIN);
        let mut store = seeded();
        assert_eq!(since(&mut store, SEG_A), (i64::MIN, vec![never; 3]));
        set_text(&mut store, "new", 9);
        assert_eq!(since(&mut store, SEG_A), (9, vec![never, never, Some(9)]));
        assert_eq!(since(&mut store, SEG_B), (i64::MIN, vec![never; 3]));
        // And with one more it is still what it was of the rest.
        set_text(&mut store, "newer", 12);
        assert_eq!(since(&mut store, SEG_A), (12, vec![never, never, Some(12)]));
        let rows = store.device_read(&Scope::of("segments").with("segments/id", serde_json::json!(SEG_A))).unwrap();
        assert_eq!(links(&rows, SEG_A), [serde_json::json!(REC)]);
        assert_eq!(rows.entities[0].1.len(), 3);
    }

    /// As a build wrote it that had no more to say than the row's number.
    #[test]
    fn a_row_that_says_no_more_than_its_number_has_all_of_it_since_then() {
        let mut store = seeded();
        let of_one = "UPDATE device_entities SET tx = 7 WHERE tx <> 7";
        store.write(|tx| tx.exec(of_one, ())).unwrap();
        assert_eq!(since(&mut store, SEG_A), (7, vec![Some(7); 3]));
        set_text(&mut store, "new", 9);
        assert_eq!(since(&mut store, SEG_A), (9, vec![Some(7), Some(7), Some(9)]));
    }

    #[test]
    fn what_is_said_behind_the_facts_reads_as_it_was_written() {
        let upto = 40;
        for told in [vec![], vec![40], vec![3], vec![3, 3, 40, 3], vec![-9, 0, 0, 40, 40, 1], vec![5; 300]] {
            let mut data = Vec::new();
            put_told(&mut data, &told, upto);
            let mut r = Reader::new(&data);
            assert_eq!(read_told(&mut r, told.len(), upto), Some(told));
            assert!(r.is_empty());
        }
        // Of more facts than there are, or of none.
        for data in [&[2, 0][..], &[0, 0], &[1]] {
            assert_eq!(read_told(&mut Reader::new(data), 1, upto), None, "{data:?}");
        }
    }

    #[test]
    fn an_older_stores_rows_never_replace_what_is_held_or_bring_back_what_went() {
        let mut store = seeded();
        store
            .write(|tx| {
                tx.set_device_note(IMPORTING, Some("0"))?;
                let key = key_of(&eid(SEG_B));
                let old = tx.device_held(&key)?;
                let mut rows = found::Rows::default();
                tx.device_drop(&key, &eid(SEG_B), old.as_ref(), &mut rows)?;
                tx.write_rows(&mut rows)
            })
            .unwrap();
        let written = store
            .write(|tx| {
                tx.device_import(vec![
                    (eid(SEG_A), vec![fact("segments/text", serde_json::json!("older"))]),
                    (eid(SEG_B), vec![fact("segments/text", serde_json::json!("older"))]),
                    (eid(OTHER), vec![fact("recordings/id", serde_json::json!(OTHER))]),
                ])
            })
            .unwrap();
        assert_eq!(written, 1, "only the entity the device held nothing of");
        let all = store.read(|tx| tx.device_read(&Scope::of("segments"), &Waiting::none())).unwrap();
        assert_eq!(ids(&all), [SEG_A]);
        let text = all.entities[0].1.iter().find(|f| &*f.attr == "segments/text").unwrap();
        assert_eq!(text.value.to_json(), serde_json::json!("hello"));
        // What went stays written down once the older store is all brought
        // over: that store still holds it, and is told when it is used again.
        store.write(|tx| tx.set_device_note(IMPORTING, None)).unwrap();
        let gone: i64 = store
            .read(|tx| Ok(tx.row("SELECT COUNT(*) FROM device_gone", (), |r| r.get(0))?.unwrap_or(0)))
            .unwrap();
        assert_eq!(gone, 1);
    }
}

#[cfg(test)]
#[path = "device_page_tests.rs"]
mod page_tests;

#[cfg(test)]
#[path = "part_tests.rs"]
pub(crate) mod part_tests;
