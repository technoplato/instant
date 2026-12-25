//! The unanswered writes, laid over the device's rows and kept so.
//!
//! The rows hold what the server said and what it took ([`super::device`]).
//! A host reads them with the writes laid over that the server has not
//! answered, oldest first. To lay the whole line for each read costs the
//! line each time, whatever is read and whatever changed. So what was laid
//! is kept from one read to the next, an entity at a time:
//!
//! ```text
//!   the line    w1    w2    w3    w4        each write: steps that name one entity each
//!                │     │ ╲   │     │
//!   named        A     A  B  C     A        which steps name an entity, in their order
//!                ╰─────┴─────┼─────╯
//!   states       A: its row, then w1, w2, w4    made when A is first read, and kept
//! ```
//!
//! - A write that joins the line is laid over what is kept of the entities
//!   it names.
//! - A write that leaves it (answered, refused, taken back) is taken off
//!   those it named: each is laid from its row again when it is next read.
//! - So is an entity whose row changed.
//!
//! The cost follows what changed, never how much waits.
//!
//! It stands on one rule: what a step does to an entity asks for no other
//! entity. Two kinds of step break it, and are worked out when their write
//! joins the line, into steps that keep it ([`Worked`]):
//!
//! ```text
//!   delete X        ─▶  delete X, and what the catalog says goes with it,
//!                       and take the links that point at them off their holders
//!   set [email, v]  ─▶  set the entity that holds v as its email
//! ```
//!
//! What such a step was worked out from can change: a row comes that links
//! to X, an earlier write leaves. Then it, and every write behind it, joins
//! the line anew ([`Laid::stale`]).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::{apply_catalog_step, CompactStore, Eid, MadeAt, SVal};
use instant_core::store::step_changes_attrs;
use instant_core::value::Value;

use super::deciding::Said;
use super::device::{name_of, namespace_of, sort, Fact, Facts, Met, Part, Removed};
use super::{Result, Tx};

// ---------------------------------------------------------------------------
// What waits
// ---------------------------------------------------------------------------

/// A write, as it is laid over the rows.
#[derive(Clone)]
pub(crate) struct Wait {
    /// Shared with whoever holds the write: the same steps are the same
    /// write, and are laid once.
    pub steps: Arc<Vec<Vec<Value>>>,
    pub made_at_ms: i64,
    /// It adds, changes or deletes an attribute.
    pub changes_catalog: bool,
}

impl Wait {
    pub(crate) fn of(steps: Vec<Vec<Value>>, made_at_ms: i64) -> Wait {
        let changes_catalog = steps.iter().any(|step| step_changes_attrs(step));
        Wait { steps: Arc::new(steps), made_at_ms, changes_catalog }
    }

    fn is(&self, other: &Wait) -> bool {
        Arc::ptr_eq(&self.steps, &other.steps) && self.made_at_ms == other.made_at_ms
    }

    /// The time of the facts it makes. The server's times are milliseconds:
    /// ten times as many is later than any of them, and the same whenever
    /// the write is laid.
    fn time(&self) -> i64 {
        self.made_at_ms.saturating_mul(10)
    }
}

/// The writes to lay over the rows, oldest first, and the catalog they are
/// read by.
pub(crate) struct Waiting {
    pub attrs: AttrsStore,
    pub writes: Vec<Wait>,
}

impl Waiting {
    /// No write waits.
    pub(crate) fn none() -> Arc<Waiting> {
        Arc::new(Waiting { attrs: AttrsStore::new(HashMap::new(), None), writes: Vec::new() })
    }

    /// Writes of these steps, each made a millisecond after the one before.
    #[cfg(test)]
    pub(crate) fn of(attrs: &AttrsStore, writes: &[Vec<Vec<Value>>]) -> Arc<Waiting> {
        let writes = writes.iter().zip(1..).map(|(steps, at)| Wait::of(steps.clone(), at)).collect();
        Arc::new(Waiting { attrs: attrs.clone(), writes })
    }
}

// ---------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------

fn kind(step: &[Value]) -> &str {
    step.first().and_then(Value::as_str).unwrap_or_default()
}

fn text(step: &[Value], at: usize) -> Option<&str> {
    step.get(at).and_then(Value::as_str)
}

/// Whether the step makes, changes or takes away one fact.
fn is_of_a_fact(step: &[Value]) -> bool {
    matches!(kind(step), "add-triple" | "deep-merge-triple" | "retract-triple")
}

/// `create` or `update`: the step counts only if its entity is not there,
/// or is, before the write.
fn mode(step: &[Value]) -> Option<&str> {
    let mode = step.get(4)?.get("mode")?.as_str()?;
    matches!(mode, "create" | "update").then_some(mode)
}

fn delete_of(id: &Eid, etype: Option<&str>) -> Vec<Value> {
    let mut step = vec!["delete-entity".into(), id.to_value()];
    step.extend(etype.map(Value::from));
    step
}

/// What a step says beside what it does: the entity it names, and by what a
/// read finds that entity because of it.
struct Mark {
    id: Eid,
    /// The namespace of the attribute it is about.
    ns: Option<Arc<str>>,
    /// The entity it links to, or the id it sets.
    value: Option<Eid>,
}

// ---------------------------------------------------------------------------
// The catalog
// ---------------------------------------------------------------------------

struct Attr {
    /// `namespace/label`.
    name: Arc<str>,
    ns: Arc<str>,
    link: bool,
    /// An entity is there when it holds this one ([`mode`]).
    key: bool,
}

/// A link of the catalog, as a delete asks for it.
struct Link {
    id: String,
    name: String,
    /// The type of the entity that holds it.
    holder: String,
    /// The type of the entity it points at.
    target: Option<String>,
    /// The holder goes when what it points at does (`on-delete`).
    takes_holder: bool,
    /// What it points at goes when the holder does (`on-delete-reverse`).
    takes_target: bool,
}

struct Links {
    all: Vec<Arc<Link>>,
    /// The types a delete of which changes other entities.
    reaching: HashSet<String>,
    /// A link does not say what it points at: any delete may.
    unsaid: bool,
}

impl Links {
    fn of(attrs: &AttrsStore) -> Links {
        let mut links = Links { all: Vec::new(), reaching: HashSet::new(), unsaid: false };
        for attr in attrs.attrs.values().filter(|attr| attr.is_ref()) {
            let link = Link {
                id: attr.id.clone(),
                name: name_of(attr),
                holder: attr.fwd_etype().to_string(),
                target: attr.rev_etype().map(str::to_string),
                takes_holder: attr.on_delete.as_deref() == Some("cascade"),
                takes_target: attr.on_delete_reverse.as_deref() == Some("cascade"),
            };
            match &link.target {
                Some(target) => {
                    links.reaching.insert(target.clone());
                }
                None => links.unsaid = true,
            }
            if link.takes_target {
                links.reaching.insert(link.holder.clone());
            }
            links.all.push(Arc::new(link));
        }
        links
    }

    /// Whether to delete an entity, as an `etype` or whole, may change
    /// another one.
    fn reach(&self, etype: Option<&str>) -> bool {
        match etype {
            Some(etype) => self.unsaid || self.reaching.contains(etype),
            None => !self.all.is_empty(),
        }
    }
}

/// Where the reader has an attribute of the rows.
#[derive(Clone, Copy)]
enum Place {
    /// On the bench, under this number.
    Bench(u32),
    /// The catalog does not know it, or not any more: no step can name it,
    /// and its facts are carried beside.
    Beside,
}

/// Reads the line's steps by the catalog, and lays them over one entity at
/// a time by the writes' own rule ([`CompactStore::transact_in_place`]).
struct Reader {
    /// The catalog as it was given.
    given: AttrsStore,
    /// The writes of the line that change it, and what they leave.
    changed_by: Vec<Wait>,
    attrs: AttrsStore,
    by_id: HashMap<String, Option<Arc<Attr>>>,
    /// Read the first time a delete asks.
    links: Option<Arc<Links>>,
    /// Where the entity lies that steps are being laid over: empty between.
    bench: CompactStore,
    places: HashMap<Arc<str>, Place>,
    /// The names of the attributes on the bench, by their numbers.
    names: Vec<Option<Arc<str>>>,
}

impl Reader {
    fn of(waiting: &Waiting) -> Reader {
        let changed_by: Vec<Wait> = waiting.writes.iter().filter(|write| write.changes_catalog).cloned().collect();
        let mut attrs = waiting.attrs.clone();
        for step in changed_by.iter().flat_map(|write| write.steps.iter()) {
            apply_catalog_step(&mut attrs, step);
        }
        Reader {
            given: waiting.attrs.clone(),
            changed_by,
            attrs,
            by_id: HashMap::new(),
            links: None,
            bench: CompactStore::apart(),
            places: HashMap::new(),
            names: Vec::new(),
        }
    }

    /// Whether `waiting` is read by the catalog this one is of.
    fn reads(&self, waiting: &Waiting) -> bool {
        let mut changing = waiting.writes.iter().filter(|write| write.changes_catalog);
        Arc::ptr_eq(&self.given.attrs, &waiting.attrs.attrs)
            && self.changed_by.iter().all(|held| changing.next().is_some_and(|write| write.is(held)))
            && changing.next().is_none()
    }

    /// The attribute a step names by its id.
    fn attr(&mut self, id: &str) -> Option<Arc<Attr>> {
        if let Some(known) = self.by_id.get(id) {
            return known.clone();
        }
        let attr = self.attrs.get_attr(id).map(|attr| (name_of(attr), attr.fwd_etype().to_string(), attr.is_ref()));
        let attr = attr.map(|(name, ns, link)| {
            let key = self.attrs.get_primary_key_attr(&ns).is_some_and(|key| key.id == id);
            Arc::new(Attr { name: name.into(), ns: ns.into(), link, key })
        });
        self.by_id.insert(id.to_string(), attr.clone());
        attr
    }

    fn links(&mut self) -> Arc<Links> {
        self.links.get_or_insert_with(|| Arc::new(Links::of(&self.attrs))).clone()
    }

    /// Whether `name` is a link.
    fn link_id(&self, name: &str) -> Option<&str> {
        let (ns, label) = name.split_once('/')?;
        self.attrs.fwd_ident(ns, label).filter(|attr| attr.is_ref()).map(|attr| attr.id.as_str())
    }

    /// Whether the step names its entity by a lookup, or a value that is one.
    fn looks(&self, step: &[Value]) -> bool {
        step.get(1).is_some_and(Value::is_array) || (is_of_a_fact(step) && self.looked_up(step.get(3)).is_some())
    }

    /// The attribute and the value of a lookup in the place of a value: an
    /// array of two, the first an attribute's id.
    fn looked_up<'v>(&self, value: Option<&'v Value>) -> Option<(&'v Value, &'v Value)> {
        match value?.as_array()?.as_slice() {
            [attr, value] if attr.as_str().is_some_and(|id| self.attrs.get_attr(id).is_some()) => Some((attr, value)),
            _ => None,
        }
    }

    /// `None` for a step that changes no entity.
    fn mark(&mut self, step: &[Value]) -> Option<Mark> {
        let id = Eid::of(text(step, 1)?);
        if kind(step) == "delete-entity" {
            return Some(Mark { id, ns: None, value: None });
        }
        if !is_of_a_fact(step) {
            return None;
        }
        let attr = self.attr(text(step, 2)?)?;
        let value = text(step, 3)
            .filter(|_| kind(step) != "retract-triple")
            .map(Eid::of)
            .filter(|value| attr.link || matches!(value, Eid::Uuid(_)));
        Some(Mark { id, ns: Some(attr.ns.clone()), value })
    }

    /// Whether the entity on the bench may no longer be there, or now be,
    /// once the step is applied.
    fn may_come_or_go(&mut self, step: &[Value]) -> bool {
        if kind(step) == "delete-entity" {
            return true;
        }
        let of_the_key = text(step, 2).and_then(|id| self.attr(id)).is_some_and(|attr| attr.key);
        match kind(step) {
            "retract-triple" => of_the_key,
            // In `update` mode it is there already.
            "add-triple" | "deep-merge-triple" if of_the_key && mode(step) != Some("update") => {
                !self.bench.has_triple(&step[1], &step[2], &step[1])
            }
            _ => false,
        }
    }

    /// Put an entity on the bench. Returns the facts it does not take.
    fn put(&mut self, id: &Eid, facts: &[Fact]) -> Vec<Fact> {
        let Reader { attrs, bench, places, .. } = self;
        let mut beside = Vec::new();
        let attrs = &*attrs;
        let mut loader = bench.load_entities(attrs);
        for of_one in facts.chunk_by(|x, y| Arc::ptr_eq(&x.attr, &y.attr) || x.attr == y.attr) {
            let name = &of_one[0].attr;
            let place = *places.entry(name.clone()).or_insert_with(|| {
                let attr = name.split_once('/').and_then(|(ns, label)| attrs.fwd_ident(ns, label));
                attr.and_then(|attr| loader.attr(&attr.id)).map_or(Place::Beside, Place::Bench)
            });
            match place {
                Place::Bench(number) => {
                    for fact in of_one {
                        loader.triple(number, fact.value.clone(), SVal::Int(fact.time));
                    }
                }
                Place::Beside => beside.extend_from_slice(of_one),
            }
        }
        loader.entity(id.clone());
        beside
    }

    /// Take the entity off the bench, `beside` with it. `None` when there is
    /// nothing left of it.
    fn take(&mut self, id: &Eid, beside: Vec<Fact>) -> Option<Facts> {
        let datoms = self.bench.let_go(id);
        let datoms = datoms.as_deref().unwrap_or_default();
        self.names.resize(self.names.len().max(self.bench.attr_count()), None);
        let mut by_name = Vec::new();
        for of_one in datoms.chunk_by(|x, y| x.a == y.a) {
            let number = of_one[0].a;
            let name = &mut self.names[number as usize];
            if name.is_none() {
                *name = self.attrs.get_attr(self.bench.attr_id(number)).map(|attr| name_of(attr).into());
            }
            by_name.extend(name.clone().map(|name| (name, of_one)));
        }
        by_name.sort_by(|x, y| x.0.cmp(&y.0));
        let mut facts = Vec::with_capacity(datoms.len() + beside.len());
        // Two attributes of one name are one to whoever reads the rows.
        let in_order = beside.is_empty() && by_name.windows(2).all(|two| two[0].0 != two[1].0);
        for (name, of_one) in by_name {
            facts.extend(of_one.iter().map(|datom| Fact {
                attr: name.clone(),
                value: datom.v.clone(),
                time: datom.time().unwrap_or(0),
            }));
        }
        if !in_order {
            facts.extend(beside);
            sort(&mut facts);
        }
        (!facts.is_empty()).then(|| Arc::new(facts))
    }
}

// ---------------------------------------------------------------------------
// The line
// ---------------------------------------------------------------------------

/// A write of the line.
struct Entry {
    /// Later writes have higher ones.
    number: u64,
    given: Wait,
    /// Its steps as they were worked out, when not each names one entity.
    worked: Option<Worked>,
}

/// A write's steps, each naming one entity, and what they were found by.
#[derive(Default)]
struct Worked {
    steps: Vec<Vec<Value>>,
    /// The entities its deletes take.
    taken: Vec<Eid>,
}

impl Entry {
    fn steps(&self) -> &[Vec<Value>] {
        match &self.worked {
            Some(worked) => &worked.steps,
            None => &self.given.steps,
        }
    }

    /// The entities it changes and does not name.
    fn others(&self) -> Vec<Eid> {
        let Some(worked) = &self.worked else { return Vec::new() };
        let named: HashSet<&str> = self.given.steps.iter().filter_map(|step| text(step, 1)).collect();
        let ids = worked.steps.iter().filter_map(|step| text(step, 1));
        ids.filter(|id| !named.contains(id)).map(Eid::of).collect()
    }

    /// The entities it changes otherwise than it did as `was`: the same
    /// write, worked out before.
    fn since(&self, was: &Entry) -> Vec<Eid> {
        fn by_entity(entry: &Entry) -> HashMap<&str, Vec<&[Value]>> {
            let mut steps: HashMap<&str, Vec<&[Value]>> = HashMap::new();
            for step in entry.steps() {
                steps.entry(text(step, 1).unwrap_or_default()).or_default().push(step);
            }
            steps
        }
        if self.worked.is_none() && was.worked.is_none() {
            return Vec::new();
        }
        let (is, was) = (by_entity(self), by_entity(was));
        let ids: HashSet<&str> = is.keys().chain(was.keys()).copied().collect();
        ids.into_iter().filter(|id| is.get(id) != was.get(id)).map(Eid::of).collect()
    }

    /// What it says of the attributes `looked_at`. One that it deletes says
    /// nothing of any.
    fn says(&self, reader: &mut Reader, looked_at: &HashSet<Arc<str>>) -> Vec<Said> {
        let mut said = Vec::new();
        for step in self.steps().iter().filter(|_| !looked_at.is_empty()) {
            let Some(by) = text(step, 1).map(Eid::of) else { continue };
            if kind(step) == "delete-entity" {
                let is_of_it = |attr: &&Arc<str>| text(step, 2).is_none_or(|etype| namespace_of(attr) == etype);
                let of_it = looked_at.iter().filter(is_of_it);
                said.extend(of_it.map(|attr| Said { attr: attr.clone(), by: by.clone(), to: None }));
            } else if let Some(attr) = text(step, 2).filter(|_| is_of_a_fact(step)).and_then(|id| reader.attr(id)) {
                if looked_at.contains(&attr.name) {
                    let to = text(step, 3).filter(|_| attr.link).map(Eid::of);
                    said.push(Said { attr: attr.name.clone(), by, to });
                }
            }
        }
        said
    }
}

/// A step of the line: its write's number, and its place in the write.
#[derive(Clone, Copy)]
struct At {
    write: u64,
    step: u32,
}

/// An entity under the writes.
struct State {
    facts: Option<Facts>,
    /// How many of the steps that name it are laid.
    laid: usize,
}

/// A lookup of the line, and what it found.
struct Look {
    write: u64,
    attr: Arc<str>,
    value: SVal,
    found: Option<Eid>,
}

/// The unanswered writes, laid over the rows. See the module's text.
#[derive(Default)]
pub(crate) struct Laid {
    /// What it is laid by.
    waiting: Option<Arc<Waiting>>,
    reader: Option<Reader>,
    line: Vec<Entry>,
    /// The number the next write to join gets.
    next: u64,

    named: HashMap<Eid, Vec<At>>,
    states: HashMap<Eid, State>,

    /// The entities steps give or take a fact of a namespace, by it, and
    /// those steps give a value, by it, each with how many steps do. An
    /// entity found here may be another by the end of the line: its state
    /// says.
    within: HashMap<Arc<str>, HashMap<Eid, u32>>,
    valued: HashMap<Eid, HashMap<Eid, u32>>,

    /// The entities deletes were worked out to take, each with the numbers
    /// of the writes that do.
    taken: HashMap<Eid, Vec<u64>>,
    looks: Vec<Look>,
    /// The writes, by their numbers, that were worked out from what has
    /// changed since.
    stale: BTreeSet<u64>,

    /// The entities that read differently because of a write that does not
    /// name them, not yet asked for ([`Laid::reached`]).
    reached: HashSet<Eid>,
    /// What writes that came or went say of what a question looks at in
    /// other rows than its own. Whom that decides about is still to be asked
    /// ([`super::deciding`]), and is one of `reached` then.
    said: Vec<Said>,
    /// Writes taken off since the line was last followed, as they were laid:
    /// what they change otherwise from here on is told.
    off: Vec<Entry>,
}

impl Laid {
    /// Something changed that cannot be followed: the next read lays the
    /// whole line anew.
    pub(super) fn forget(&mut self) {
        let Laid { reader, line, reached, said, mut off, .. } = std::mem::take(self);
        off.extend(line);
        *self = Laid { reader, reached, said, off, ..Laid::default() };
    }

    /// The entities that changed since this was last asked because of a
    /// write that does not name them: what a delete takes with it, and the
    /// holders of links to what it takes. And those that a question may ask
    /// for since, or no more, by something that a write says of another.
    pub(crate) fn reached(&mut self) -> Vec<Eid> {
        std::mem::take(&mut self.reached).into_iter().collect()
    }

    /// Whether a write names the entity.
    pub(super) fn touches(&self, id: &Eid) -> bool {
        self.named.contains_key(id)
    }

    /// Whether a write gives the entity a value of one of `attrs`, or takes
    /// one, or deletes it.
    pub(super) fn says_of(&self, id: &Eid, attrs: &[Arc<str>]) -> bool {
        let is_one = |step: &[Value]| self.attr_of(step).is_some_and(|attr| attrs.contains(&attr.name));
        self.steps_of(id).any(|step| kind(step) == "delete-entity" || is_one(step))
    }

    /// The entities that a write says `id` links to by the attribute `link`,
    /// or no more. A later write may say otherwise.
    pub(super) fn linked<'a>(&'a self, id: &Eid, link: &'a str) -> impl Iterator<Item = Eid> + 'a {
        let by_it = self.steps_of(id).filter(move |step| self.attr_of(step).is_some_and(|attr| *attr.name == *link));
        by_it.filter_map(|step| text(step, 3).map(Eid::of))
    }

    /// The steps that name the entity.
    fn steps_of(&self, id: &Eid) -> impl Iterator<Item = &[Value]> {
        let mut place = 0;
        self.named.get(id).into_iter().flatten().map(move |at| {
            place += self.line[place..].partition_point(|entry| entry.number < at.write);
            self.line[place].steps()[at.step as usize].as_slice()
        })
    }

    /// The attribute that a step of the line says something of.
    fn attr_of(&self, step: &[Value]) -> Option<&Arc<Attr>> {
        self.reader.as_ref()?.by_id.get(text(step, 2).filter(|_| is_of_a_fact(step))?)?.as_ref()
    }

    /// The catalog that questions are read by.
    pub(super) fn attrs(&self) -> Option<&AttrsStore> {
        self.waiting.as_ref().map(|waiting| &waiting.attrs)
    }

    /// The entities the writes change.
    pub(super) fn touched(&self) -> Vec<Eid> {
        self.named.keys().cloned().collect()
    }

    /// The entities writes give or take a fact of `ns`.
    pub(super) fn within(&self, ns: &str) -> impl ExactSizeIterator<Item = &Eid> {
        self.within.get(ns).map(HashMap::keys).unwrap_or_default()
    }

    pub(super) fn is_within(&self, ns: &str, id: &Eid) -> bool {
        self.within.get(ns).is_some_and(|ids| ids.contains_key(id))
    }

    /// The entities writes link to `id`, or give it as a value.
    pub(super) fn valued(&self, id: &Eid) -> impl ExactSizeIterator<Item = &Eid> {
        self.valued.get(id).map(HashMap::keys).unwrap_or_default()
    }

    /// Whether a write links `holder` to `id`, or gives it as a value.
    /// Whether `holder` still has it is for its state to say.
    pub(super) fn gives(&self, holder: &Eid, id: &Eid) -> bool {
        self.valued.get(id).is_some_and(|holders| holders.contains_key(holder))
    }

    /// Every step of the line, as it is laid.
    pub(super) fn steps(&self) -> impl Iterator<Item = &[Value]> {
        self.line.iter().flat_map(|entry| entry.steps()).map(Vec::as_slice)
    }

    /// Of each entity, the attributes that the writes set or take a value of,
    /// by name.
    pub(super) fn attrs_named(&mut self) -> HashMap<Eid, HashSet<Arc<str>>> {
        let mut named: HashMap<Eid, HashSet<Arc<str>>> = HashMap::new();
        let Laid { reader: Some(reader), line, .. } = self else { return named };
        for step in line.iter().flat_map(|entry| entry.steps()).filter(|step| is_of_a_fact(step)) {
            let Some(attr) = text(step, 2).and_then(|id| reader.attr(id)) else { continue };
            if let Some(id) = text(step, 1) {
                named.entry(Eid::of(id)).or_default().insert(attr.name.clone());
            }
        }
        named
    }

    // -----------------------------------------------------------------------
    // Following the line
    // -----------------------------------------------------------------------

    /// Be laid by `waiting`, at the cost of what is not as it was.
    pub(super) fn follow(&mut self, tx: &mut Tx<'_>, waiting: &Arc<Waiting>) -> Result<()> {
        let is_same = self.waiting.as_ref().is_some_and(|held| Arc::ptr_eq(held, waiting));
        if is_same && self.stale.is_empty() {
            return Ok(());
        }
        if !self.reader.as_ref().is_some_and(|reader| reader.reads(waiting)) {
            self.forget();
            let mut reader = Reader::of(waiting);
            let brought_to_life = self.known_to_one(&mut reader);
            self.reached.extend(brought_to_life);
            self.reader = Some(reader);
        }

        // A write stays while it is the next one of those that wait.
        let writes = &waiting.writes;
        let stay = self.line.iter().zip(writes).take_while(|(entry, write)| write.is(&entry.given)).count();
        let mut left = Vec::new();
        for entry in self.line.split_off(stay) {
            match writes.get(self.line.len()) {
                Some(write) if write.is(&entry.given) => self.line.push(entry),
                _ => left.push(entry),
            }
        }
        self.take_off(&left);
        self.off.extend(left);

        // What was worked out from something that has changed joins again,
        // and so does all that is behind it.
        if let Some(stale) = self.stale.first().copied() {
            let again = self.line.split_off(self.line.partition_point(|entry| entry.number < stale));
            self.take_off(&again);
            self.stale.clear();
            self.off.extend(again);
        }
        let stayed = self.line.len();
        for write in &writes[stayed..] {
            self.join(tx, write)?;
        }

        // Whoever reads the rows is told of what a write names when it comes
        // and when it goes. Here is what else it changes.
        let mut off: HashMap<_, Entry> = HashMap::with_capacity(self.off.len());
        for entry in self.off.drain(..) {
            off.entry(Arc::as_ptr(&entry.given.steps)).or_insert(entry);
        }
        let looked_at = tx.beside.beyond.attrs();
        let reader = self.reader.get_or_insert_with(|| Reader::of(&Waiting::none()));
        for entry in &self.line[stayed..] {
            self.reached.extend(match off.remove(&Arc::as_ptr(&entry.given.steps)) {
                Some(was) => entry.since(&was),
                None => {
                    self.said.extend(entry.says(reader, looked_at));
                    entry.others()
                }
            });
        }
        for entry in off.values() {
            self.said.extend(entry.says(reader, looked_at));
            self.reached.extend(entry.others());
        }
        self.waiting = Some(waiting.clone());
        Ok(())
    }

    /// The entities of steps that name an attribute the catalog so far does
    /// not know and that of `next` does, or the other way about: they did
    /// nothing, and now do.
    fn known_to_one(&mut self, next: &mut Reader) -> Vec<Eid> {
        let Laid { reader: Some(reader), off, .. } = self else { return Vec::new() };
        let steps = off.iter().flat_map(|entry| entry.steps()).filter(|step| is_of_a_fact(step));
        steps
            .filter(|step| text(step, 2).is_some_and(|id| reader.attr(id).is_some() != next.attr(id).is_some()))
            .filter_map(|step| text(step, 1).map(Eid::of))
            .collect()
    }

    fn reader(&mut self) -> &mut Reader {
        self.reader.get_or_insert_with(|| Reader::of(&Waiting::none()))
    }

    /// Put a write at the end of the line.
    fn join(&mut self, tx: &mut Tx<'_>, write: &Wait) -> Result<()> {
        let number = self.next;
        self.next += 1;
        let reader = self.reader();
        let by_itself = write.steps.iter().all(|step| {
            !(reader.looks(step) || kind(step) == "delete-entity" && reader.links().reach(text(step, 2)))
        });
        self.line.push(Entry { number, given: write.clone(), worked: (!by_itself).then(Worked::default) });
        if by_itself {
            for (place, step) in write.steps.iter().enumerate() {
                self.name(number, place, step);
            }
            return Ok(());
        }
        for step in write.steps.iter() {
            let Some(step) = self.found(tx, step)? else { continue };
            match kind(&step) {
                "delete-entity" => self.delete(tx, &step)?,
                _ => self.record(step),
            }
        }
        Ok(())
    }

    /// Say which entity a step names, and by what that one is found.
    fn name(&mut self, write: u64, place: usize, step: &[Value]) {
        let Some(mark) = self.reader().mark(step) else { return };
        if let Some(ns) = mark.ns {
            *self.within.entry(ns).or_default().entry(mark.id.clone()).or_default() += 1;
        }
        if let Some(value) = mark.value {
            *self.valued.entry(value).or_default().entry(mark.id.clone()).or_default() += 1;
        }
        self.named.entry(mark.id).or_default().push(At { write, step: place as u32 });
    }

    /// Take writes that left the line off the entities they named.
    fn take_off(&mut self, gone: &[Entry]) {
        fn less<K: std::hash::Hash + Eq>(counts: &mut HashMap<K, HashMap<Eid, u32>>, key: &K, id: &Eid) {
            let Some(of_key) = counts.get_mut(key) else { return };
            if let Some(count) = of_key.get_mut(id) {
                *count -= 1;
                if *count == 0 {
                    of_key.remove(id);
                }
            }
            if of_key.is_empty() {
                counts.remove(key);
            }
        }
        if gone.is_empty() {
            return;
        }
        for entry in gone {
            for id in entry.worked.iter().flat_map(|worked| &worked.taken) {
                if let Some(writes) = self.taken.get_mut(id) {
                    writes.retain(|write| *write != entry.number);
                    if writes.is_empty() {
                        self.taken.remove(id);
                    }
                }
            }
        }
        let left = |write: u64| gone.binary_search_by_key(&write, |entry| entry.number).is_ok();
        self.stale.retain(|write| !left(*write));
        self.looks.retain(|look| !left(look.write));
        let mut ids: HashSet<Eid> = HashSet::new();
        for entry in gone {
            let mut matters = false;
            for step in entry.steps() {
                let Some(mark) = self.reader().mark(step) else { continue };
                matters |= self.matters(step, &mark);
                if let Some(ns) = &mark.ns {
                    less(&mut self.within, ns, &mark.id);
                }
                if let Some(value) = &mark.value {
                    less(&mut self.valued, value, &mark.id);
                }
                ids.insert(mark.id);
            }
            if matters {
                self.stale.extend(self.first_worked(entry.number));
            }
        }
        for id in ids {
            self.states.remove(&id);
            if let Some(steps) = self.named.get_mut(&id) {
                steps.retain(|at| !left(at.write));
                if steps.is_empty() {
                    self.named.remove(&id);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // An entity under the writes
    // -----------------------------------------------------------------------

    /// The entity `id`, as it is under the writes.
    pub(super) fn state(&mut self, tx: &mut Tx<'_>, id: &Eid) -> Result<Option<Facts>> {
        self.state_part(tx, id, None)
    }

    /// The same, or at least as much of it as `part` looks at: writes are
    /// laid over all an entity holds, and one that none names is its row.
    pub(super) fn state_part(&mut self, tx: &mut Tx<'_>, id: &Eid, part: Option<&Part>) -> Result<Option<Facts>> {
        let row = |tx: &mut Tx<'_>, part: Option<&Part>| -> Result<Option<Facts>> {
            Ok(tx.device_entity_part(id, part)?.map(|entity| Arc::new(entity.facts)))
        };
        let Some(steps) = self.named.get(id) else { return row(tx, part) };
        let kept = self.states.get(id).filter(|state| {
            // A write is laid whole: a mode is judged by what was before it.
            let next = steps.get(state.laid);
            next.is_none_or(|next| steps[..state.laid].last().is_none_or(|last| last.write != next.write))
        });
        let (facts, from) = match kept {
            Some(State { facts, laid }) if *laid == steps.len() => return Ok(facts.clone()),
            Some(State { facts, laid }) => (facts.clone(), *laid),
            None => (row(tx, None)?, 0),
        };
        let laid = steps.len();
        let facts = self.lay(id, facts, from);
        self.states.insert(id.clone(), State { facts: facts.clone(), laid });
        Ok(facts)
    }

    /// `facts`, with the steps that name `id` laid over them, from the one
    /// at `from` on.
    pub(super) fn lay(&mut self, id: &Eid, facts: Option<Facts>, from: usize) -> Option<Facts> {
        let Laid { reader: Some(reader), line, named, .. } = self else { return facts };
        let steps = named.get(id).and_then(|steps| steps.get(from..)).unwrap_or_default();
        let mut beside = reader.put(id, facts.as_deref().map(Vec::as_slice).unwrap_or_default());
        // Writes are laid together, up to one whose mode asks whether the
        // entity is there when that may be another answer by then.
        let mut together: Vec<MadeAt<'_>> = Vec::with_capacity(steps.len());
        let mut unsure = false;
        let mut place = 0;
        for of_write in steps.chunk_by(|x, y| x.write == y.write) {
            place += line[place..].partition_point(|entry| entry.number < of_write[0].write);
            let entry = &line[place];
            let steps = entry.steps();
            if unsure && of_write.iter().any(|at| mode(&steps[at.step as usize]).is_some()) {
                reader.bench.transact_in_place(&mut reader.attrs, &together);
                together.clear();
                unsure = false;
            }
            for at in of_write {
                let step = &steps[at.step as usize];
                unsure = unsure || reader.may_come_or_go(step);
                if kind(step) == "delete-entity" && !beside.is_empty() {
                    beside.retain(|fact| text(step, 2).is_some_and(|etype| namespace_of(&fact.attr) != etype));
                }
                together.push(MadeAt { step, time: entry.given.time() });
            }
        }
        reader.bench.transact_in_place(&mut reader.attrs, &together);
        reader.take(id, beside)
    }

    /// The entity a read met, as it is under the writes, or at least as much
    /// of it as `part` looks at.
    pub(super) fn met(&mut self, tx: &mut Tx<'_>, met: &Met, part: Option<&Part>) -> Result<Option<(Eid, Facts)>> {
        let id = match met {
            Met::Id(id) => id.clone(),
            Met::Row(n) => match tx.device_row(*n, part, |id| !self.touches(id))? {
                Some((id, None)) => id,
                Some((id, Some(entity))) => return Ok(Some((id, Arc::new(entity.facts)))),
                None => return Ok(None),
            },
        };
        Ok(self.state_part(tx, &id, part)?.map(|facts| (id, facts)))
    }

    // -----------------------------------------------------------------------
    // Working a write out
    // -----------------------------------------------------------------------

    /// Add a step to the write that is joining.
    fn record(&mut self, step: Vec<Value>) {
        let Some(Entry { number, worked: Some(worked), .. }) = self.line.last_mut() else { return };
        let (number, place) = (*number, worked.steps.len());
        worked.steps.push(step.clone());
        self.name(number, place, &step);
    }

    /// The step, with what it names by a lookup named by its id. `None` when
    /// a lookup finds nothing: the step does nothing.
    fn found(&mut self, tx: &mut Tx<'_>, step: &[Value]) -> Result<Option<Vec<Value>>> {
        let mut step = step.to_vec();
        if let Some(lookup) = step.get(1).and_then(Value::as_array) {
            let [attr, value, ..] = lookup.as_slice() else { return Ok(None) };
            let (attr, value) = (attr.clone(), value.clone());
            let Some(id) = self.look(tx, &attr, &value)? else { return Ok(None) };
            step[1] = id.to_value();
        }
        if is_of_a_fact(&step) {
            let lookup = self.reader().looked_up(step.get(3)).map(|(attr, value)| (attr.clone(), value.clone()));
            if let Some((attr, value)) = lookup {
                let Some(id) = self.look(tx, &attr, &value)? else { return Ok(None) };
                step[3] = id.to_value();
            }
        }
        Ok(Some(step))
    }

    /// The entity that holds `value` of the attribute: of several, the one
    /// whose id sorts first, as the core's own lookup has it.
    fn look(&mut self, tx: &mut Tx<'_>, attr: &Value, value: &Value) -> Result<Option<Eid>> {
        let Some(attr) = attr.as_str().and_then(|id| self.reader().attr(id)) else { return Ok(None) };
        let value = SVal::from_value(value);
        let mut candidates = tx.device_holding(&attr.name, &value)?;
        candidates.extend(self.within(&attr.ns).cloned().map(Met::Id));
        let mut found: Option<Eid> = None;
        for met in candidates {
            let Some((id, facts)) = self.met(tx, &met, None)? else { continue };
            let is_first = found.as_ref().is_none_or(|found| id.cmp_text(found).is_lt());
            if is_first && facts.iter().any(|fact| fact.attr == attr.name && fact.value == value) {
                found = Some(id);
            }
        }
        if let Some(write) = self.line.last().map(|entry| entry.number) {
            self.looks.push(Look { write, attr: attr.name.clone(), value, found: found.clone() });
        }
        Ok(found)
    }

    /// Work a delete out into steps that each name one entity:
    ///
    /// ```text
    ///   the deleted entity ──▶ what it owns (on-delete-reverse) ── goes too, and is walked on from
    ///          ▲
    ///          └── a link points at it ── the link is taken off its holder;
    ///                                     with on-delete the holder goes, and is walked on from
    /// ```
    fn delete(&mut self, tx: &mut Tx<'_>, step: &[Value]) -> Result<()> {
        let Some(id) = text(step, 1) else { return Ok(()) };
        let links = self.reader().links();
        let mut going = vec![(Eid::of(id), text(step, 2).map(str::to_string))];
        let mut gone: HashSet<(Eid, Option<String>)> = HashSet::new();
        while let Some((id, etype)) = going.pop() {
            if !gone.insert((id.clone(), etype.clone())) {
                continue;
            }
            // As what it is deleted: one type, or whatever it is.
            let facts = self.state(tx, &id)?.unwrap_or_default();
            let is = |ns: &str| match &etype {
                Some(etype) => etype == ns,
                None => facts.iter().any(|fact| namespace_of(&fact.attr) == ns),
            };
            for link in links.all.iter().filter(|link| link.takes_target && is(&link.holder)) {
                let owned = facts.iter().filter(|fact| *fact.attr == *link.name).map(|fact| fact.value.to_eid());
                going.extend(owned.filter(|_| link.target.is_some()).map(|owned| (owned, link.target.clone())));
            }
            // A delete that says a type leaves the links that point at
            // another type's entity of the same id.
            let pointing: Vec<&Arc<Link>> = links
                .all
                .iter()
                .filter(|link| match (&etype, &link.target) {
                    (Some(etype), Some(target)) => etype == target,
                    _ => true,
                })
                .collect();
            for (holder, link) in self.holders(tx, &id, &pointing)? {
                if link.takes_holder && link.target.as_deref().is_some_and(is) {
                    going.push((holder, Some(link.holder.clone())));
                } else {
                    self.record(vec!["retract-triple".into(), holder.to_value(), link.id.as_str().into(), id.to_value()]);
                }
            }
            if let Some(Entry { number, worked: Some(worked), .. }) = self.line.last_mut() {
                worked.taken.push(id.clone());
                self.taken.entry(id.clone()).or_default().push(*number);
            }
            self.record(delete_of(&id, etype.as_deref()));
        }
        Ok(())
    }

    /// The entities that hold one of `links` to `id`, as the line stands.
    fn holders(&mut self, tx: &mut Tx<'_>, id: &Eid, links: &[&Arc<Link>]) -> Result<Vec<(Eid, Arc<Link>)>> {
        let mut holders = Vec::new();
        // The rows say it of an entity no write names. Of the others, their
        // states do.
        let mut named: HashSet<Eid> = self.valued(id).cloned().collect();
        for link in links {
            for holder in tx.device_linking(&link.name, id)? {
                if self.touches(&holder) {
                    named.insert(holder);
                } else {
                    holders.push((holder, Arc::clone(link)));
                }
            }
        }
        for holder in named {
            let Some(facts) = self.state(tx, &holder)? else { continue };
            for fact in facts.iter().filter(|fact| fact.value.names(id)) {
                let link = links.iter().find(|link| *link.name == *fact.attr);
                holders.extend(link.map(|link| (holder.clone(), Arc::clone(link))));
            }
        }
        Ok(holders)
    }

    // -----------------------------------------------------------------------
    // What a write was worked out from
    // -----------------------------------------------------------------------

    /// The row of `id` changed, and now holds `facts`.
    pub(super) fn row_changed(&mut self, id: &Eid, facts: &[Fact]) {
        if self.line.is_empty() {
            return;
        }
        self.states.remove(id);
        if self.taken.is_empty() && self.looks.is_empty() {
            return;
        }
        // One a delete takes may own others now, or be of another type.
        let mut stale: Vec<u64> = self.taken.get(id).cloned().unwrap_or_default();
        // One that links to what a delete takes is a holder that delete did
        // not know, unless it is one it did.
        for fact in facts {
            let Some(target) = fact.value.as_eid() else { continue };
            let Some(writes) = self.taken.get(&target) else { continue };
            stale.extend(writes.iter().filter(|write| !self.takes_off(**write, id, &fact.attr, &target)));
        }
        for look in &self.looks {
            let holds = facts.iter().any(|fact| fact.attr == look.attr && fact.value == look.value);
            if holds != (look.found.as_ref() == Some(id)) {
                stale.push(look.write);
            }
        }
        // A step that counts only if its entity is there, or is not, may
        // count now: the same of what it says.
        let first = self.named.get(id).and_then(|steps| self.first_unsure(steps));
        stale.extend(first.and_then(|write| self.first_worked(write)));
        self.stale.extend(stale);
    }

    /// Whether the write takes the link `attr` to `target` off `id`, or
    /// `attr` is no link.
    fn takes_off(&self, write: u64, id: &Eid, attr: &str, target: &Eid) -> bool {
        let Some(link) = self.reader.as_ref().and_then(|reader| reader.link_id(attr)) else { return true };
        let entry = self.line.binary_search_by_key(&write, |entry| entry.number).ok().map(|at| &self.line[at]);
        let steps = self.named.get(id).map(Vec::as_slice).unwrap_or_default();
        let from = steps.partition_point(|at| at.write < write);
        steps[from..].iter().take_while(|at| at.write == write).any(|at| {
            entry.is_some_and(|entry| {
                let step = &entry.steps()[at.step as usize];
                kind(step) == "retract-triple" && text(step, 2) == Some(link) && text(step, 3).map(Eid::of).as_ref() == Some(target)
            })
        })
    }

    /// Whether what a later write was worked out from may be another thing
    /// without this step.
    fn matters(&mut self, step: &[Value], mark: &Mark) -> bool {
        if self.taken.is_empty() && self.looks.is_empty() {
            return false;
        }
        if kind(step) == "delete-entity" || self.taken.contains_key(&mark.id) {
            return true;
        }
        let Some(attr) = text(step, 2).and_then(|id| self.reader().attr(id)) else { return false };
        let steps = self.named.get(&mark.id).filter(|_| attr.key);
        self.is_asked_for(&attr) || steps.is_some_and(|steps| self.first_unsure(steps).is_some())
    }

    /// Whether a delete or a lookup of the line may ask who holds `attr`.
    fn is_asked_for(&self, attr: &Attr) -> bool {
        attr.link || self.looks.iter().any(|look| look.attr == attr.name)
    }

    /// The write of the first of `steps` that counts only if its entity is
    /// there, or is not, and says something that is asked for.
    fn first_unsure(&self, steps: &[At]) -> Option<u64> {
        let reader = self.reader.as_ref()?;
        let mut place = 0;
        for at in steps {
            place += self.line[place..].partition_point(|entry| entry.number < at.write);
            let Some(entry) = self.line.get(place).filter(|entry| entry.number == at.write) else { continue };
            let step = &entry.steps()[at.step as usize];
            let attr = mode(step).and_then(|_| reader.by_id.get(text(step, 2)?)?.as_ref());
            if attr.is_some_and(|attr| self.is_asked_for(attr)) {
                return Some(at.write);
            }
        }
        None
    }

    /// The first write from `number` on that was worked out.
    fn first_worked(&self, number: u64) -> Option<u64> {
        let from = self.line.partition_point(|entry| entry.number < number);
        self.line[from..].iter().find(|entry| entry.worked.is_some()).map(|entry| entry.number)
    }
}

impl Tx<'_> {
    /// Read the rows with the writes of `waiting` laid over them.
    pub(super) fn under<T>(
        &mut self,
        waiting: &Arc<Waiting>,
        read: impl FnOnce(&mut Self, &mut Laid) -> Result<T>,
    ) -> Result<T> {
        // Taken out while it is read by, so `read` changes no row: what is
        // kept would not hear of it. After an error it may be laid in part.
        let mut laid = std::mem::take(&mut *self.laid);
        let read = laid.follow(self, waiting).and_then(|()| {
            let decided = self.decided_by(&laid, &laid.said)?;
            laid.said.clear();
            laid.reached.extend(decided);
            read(self, &mut laid)
        });
        if read.is_err() {
            laid.forget();
        }
        *self.laid = laid;
        read
    }

    /// Of `removed`, those no write of `waiting` names or takes with it.
    pub(crate) fn unwritten(&mut self, removed: &[Removed], waiting: &Arc<Waiting>) -> Result<Vec<Removed>> {
        self.under(waiting, |_, laid| Ok(removed.iter().filter(|gone| !laid.touches(&gone.id)).cloned().collect()))
    }

    /// Follow the line, and say which entities a host has to read again
    /// since it was last followed because of a write that does not name them.
    pub(crate) fn reached(&mut self, waiting: &Arc<Waiting>) -> Result<Vec<Eid>> {
        self.under(waiting, |_, laid| Ok(laid.reached()))
    }
}

#[cfg(test)]
#[path = "laid_tests.rs"]
mod tests;
