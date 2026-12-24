//! What is kept, held to the plainest reading of the same rule.
//!
//! [`Plain`] is that reading: every row of a small world in one store, and
//! each waiting write laid over all of them in turn, from the first, each
//! time anything is asked. It keeps nothing, so there is nothing in it to
//! be out of step.
//!
//! The worlds are closely linked: a delete takes others with it, a lookup
//! finds an entity and loses it, and a write that leaves changes what the
//! ones behind it did. Every other world is close: of four entities, that
//! are made, linked and deleted, and whose rows come and go. What seldom
//! meets in the others meets there all the time.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::OnceLock;

use instant_core::attrs::InstantDBAttr;
use instant_core::compact::Datom;
use serde_json::{json, Value as Json};

use super::*;
use crate::persist::answered::Asking;
use crate::persist::device::{eid, part_tests, Follow, Rows, Scope};
use crate::persist::{Error, OpenOptions, Store};

// ---------------------------------------------------------------------------
// A world
// ---------------------------------------------------------------------------

struct Rng {
    state: u64,
    /// Of four entities, and mostly of what makes, links and deletes them.
    close: bool,
}

impl Rng {
    fn next(&mut self) -> u64 {
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        self.state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

/// ```text
///   boards ◀── board ── notes ── files ──▶ files     a note's files go with it,
///     │                 ▲ ▲ ▲ ╲              │        and a file with the note it is of:
///   owner           note│ │ │parent          │of      the two may own each other
///     ▼                 │ │ ╰──╯             │
///   people            words╰─────────────────╯        words and children go with their note
///   cards (one id with people: an entity of two types)
/// ```
fn attributes() -> Vec<InstantDBAttr> {
    let attr = |id: &str, name: &str, more: Json| {
        let (ns, label) = name.split_once('/').expect("a name");
        let mut attr = json!({
            "id": id, "value-type": "blob", "cardinality": "one", "forward-identity": [format!("f-{id}"), ns, label],
        });
        let (attr_, more) = (attr.as_object_mut().expect("an attribute"), more.as_object().expect("more").clone());
        attr_.extend(more);
        serde_json::from_value::<InstantDBAttr>(attr).expect("an attribute")
    };
    let to = |ns: &str, label: &str| json!(["r", ns, label]);
    let link = |more: &[(&str, Json)], to: Json| {
        let mut link = json!({"value-type": "ref", "reverse-identity": to});
        for (key, value) in more {
            link[*key] = value.clone();
        }
        link
    };
    let cascade = || json!("cascade");
    vec![
        attr("b-id", "boards/id", json!({})),
        attr("b-title", "boards/title", json!({})),
        attr("b-owner", "boards/owner", link(&[], to("people", "boards"))),
        attr("n-id", "notes/id", json!({})),
        attr("n-title", "notes/title", json!({})),
        attr("n-at", "notes/at", json!({})),
        attr("n-tags", "notes/tags", json!({"cardinality": "many"})),
        attr("n-meta", "notes/meta", json!({})),
        attr("n-board", "notes/board", link(&[], to("boards", "notes"))),
        attr("n-parent", "notes/parent", link(&[("on-delete", cascade())], to("notes", "children"))),
        attr(
            "n-files",
            "notes/files",
            link(&[("on-delete-reverse", cascade()), ("cardinality", json!("many"))], to("files", "notes")),
        ),
        attr("f-id", "files/id", json!({})),
        attr("f-name", "files/name", json!({})),
        attr("f-of", "files/of", link(&[("on-delete", cascade())], to("notes", "made"))),
        attr("w-id", "words/id", json!({})),
        attr("w-text", "words/text", json!({})),
        attr("w-note", "words/note", link(&[("on-delete", cascade())], to("notes", "words"))),
        attr("p-id", "people/id", json!({})),
        attr("p-email", "people/email", json!({"unique?": true})),
        attr("c-id", "cards/id", json!({})),
        attr("c-nick", "cards/nick", json!({})),
        attr("c-board", "cards/board", link(&[], to("boards", "cards"))),
    ]
}

/// The catalog, as one more answer of the server's brings it.
fn catalog(more: &[&str]) -> AttrsStore {
    static ATTRS: OnceLock<Vec<InstantDBAttr>> = OnceLock::new();
    let attrs = ATTRS.get_or_init(attributes).iter().cloned();
    let more = more.iter().map(|id| serde_json::from_value(lacking(id)).expect("an attribute"));
    AttrsStore::new(attrs.chain(more).map(|attr: InstantDBAttr| (attr.id.clone(), attr)).collect(), None)
}

/// Attributes the catalog lacks: one no catalog has any more, and one that a
/// waiting write, or a later catalog, adds.
const OLD: &str = "n-old";
const NEW: &str = "n-new";

fn lacking(id: &str) -> Json {
    let label = id.trim_start_matches("n-");
    json!({"id": id, "value-type": "blob", "cardinality": "one", "forward-identity": [format!("f-{id}"), "notes", label]})
}

const TYPES: [(&str, usize); 6] = [("boards", 3), ("notes", 7), ("files", 5), ("words", 5), ("people", 3), ("cards", 3)];

/// The entities of a type. People and cards have the same ids.
fn ids_of(ns: &str) -> Vec<String> {
    let (at, (_, count)) = TYPES.iter().enumerate().find(|(_, (of, _))| *of == ns).expect("a type");
    let at = if ns == "cards" { at - 1 } else { at };
    (0..*count).map(|n| format!("{at}0000000-0000-4000-8000-{n:012}")).collect()
}

fn every_id() -> Vec<Eid> {
    let texts: BTreeSet<String> = TYPES.iter().flat_map(|(ns, _)| ids_of(ns)).collect();
    texts.iter().map(|text| eid(text)).collect()
}

/// One of a type: most often one of its first two, so that much of what
/// happens happens to the same few.
fn one_of(rng: &mut Rng, ns: &str) -> String {
    let ids = ids_of(ns);
    let among = match (rng.close, rng.one_in(3)) {
        (true, _) => 1 + usize::from(ns == "notes"),
        (false, true) => ids.len(),
        (false, false) => 2,
    };
    ids[rng.below(among)].clone()
}

fn any_one(rng: &mut Rng) -> Eid {
    let ns = a_type(rng);
    eid(&one_of(rng, ns))
}

/// A value of the attribute: from few, so that steps often say what is held.
fn a_value(rng: &mut Rng, attr: &str) -> Json {
    match attr {
        "n-board" | "c-board" => json!(one_of(rng, "boards")),
        "n-parent" | "f-of" | "w-note" => json!(one_of(rng, "notes")),
        "n-files" => json!(one_of(rng, "files")),
        "b-owner" => json!(one_of(rng, "people")),
        "n-at" => json!(rng.below(4)),
        "n-meta" => json!({*rng.pick(&["x", "y"]): rng.below(3)}),
        "p-email" => json!(rng.pick(&["a@b.c", "d@e.f"])),
        _ => json!(rng.pick(&["red", "green", "blue"])),
    }
}

/// The attributes of a type, beside its id.
fn attrs_of(ns: &str) -> &'static [&'static str] {
    match ns {
        "boards" => &["b-title", "b-owner"],
        "notes" => &["n-title", "n-at", "n-tags", "n-meta", "n-board", "n-parent", "n-files", OLD, NEW],
        "files" => &["f-name", "f-of"],
        "words" => &["w-text", "w-note"],
        "people" => &["p-email"],
        _ => &["c-nick", "c-board"],
    }
}

/// One of a type's attributes: half the time a link.
fn an_attr(rng: &mut Rng, ns: &str) -> &'static str {
    let links: Vec<&'static str> =
        attrs_of(ns).iter().copied().filter(|attr| catalog_has_link(attr)).collect();
    let any = if rng.close { 6 } else { 2 };
    match links.is_empty() || rng.one_in(any) {
        true => rng.pick(attrs_of(ns)),
        false => rng.pick(&links),
    }
}

fn catalog_has_link(attr: &str) -> bool {
    matches!(attr, "b-owner" | "n-board" | "n-parent" | "n-files" | "f-of" | "w-note" | "c-board")
}

fn a_type(rng: &mut Rng) -> &'static str {
    match rng.close {
        true => rng.pick(&["boards", "notes", "notes", "files"]),
        false => rng.pick(&["boards", "notes", "notes", "notes", "files", "words", "people", "cards"]),
    }
}

/// An entity by its id, or by what it holds.
fn an_entity(rng: &mut Rng, ns: &str) -> Json {
    match ns {
        "people" | "cards" if rng.one_in(3) => json!(["p-email", a_value(rng, "p-email")]),
        "notes" if rng.one_in(12) => json!(["n-board", a_value(rng, "n-board")]),
        "notes" if rng.one_in(12) => json!(["n-at", rng.below(4)]),
        _ => json!(one_of(rng, ns)),
    }
}

fn a_step(rng: &mut Rng) -> Json {
    let ns = a_type(rng);
    let entity = an_entity(rng, ns);
    let id_attr = format!("{}-id", &ns[..1]);
    let what = if rng.close { *rng.pick(&[0, 1, 2, 3, 4, 9, 10, 11]) } else { rng.below(12) };
    match what {
        0 if rng.one_in(2) => json!(["delete-entity", entity]),
        0 | 1 => json!(["delete-entity", entity, ns]),
        2 | 3 if entity.is_string() => {
            let mode = rng.pick(&["create", "update", "upsert"]);
            json!(["add-triple", entity, id_attr, entity, {"mode": mode}])
        }
        4 if entity.is_string() => json!(["retract-triple", entity, id_attr, entity]),
        5 | 6 => {
            let attr = an_attr(rng, ns);
            json!(["retract-triple", entity, attr, a_value(rng, attr)])
        }
        7 if ns == "notes" => json!(["deep-merge-triple", entity, "n-meta", a_value(rng, "n-meta")]),
        // A link to whoever holds the address.
        8 => json!(["add-triple", one_of(rng, "boards"), "b-owner", ["p-email", a_value(rng, "p-email")]]),
        _ => {
            let attr = an_attr(rng, ns);
            let value = a_value(rng, attr);
            match rng.below(if rng.close { 3 } else { 4 }) {
                0 => json!(["add-triple", entity, attr, value, {"mode": "update"}]),
                1 => json!(["add-triple", entity, attr, value, {"mode": "create"}]),
                _ => json!(["add-triple", entity, attr, value]),
            }
        }
    }
}

fn a_write(rng: &mut Rng) -> Vec<Vec<Value>> {
    let mut steps: Vec<Json> = (0..rng.below(4) + 1).map(|_| a_step(rng)).collect();
    if rng.one_in(8) {
        // A whole one, as a host makes them: its id, then what it holds.
        let ns = a_type(rng);
        let id = one_of(rng, ns);
        steps = vec![json!(["add-triple", id, format!("{}-id", &ns[..1]), id])];
        steps.extend(attrs_of(ns).iter().map(|attr| json!(["add-triple", id, attr, a_value(rng, attr)])));
    }
    if rng.one_in(20) {
        steps.insert(0, json!(["add-attr", lacking(NEW)]));
    }
    if rng.one_in(30) {
        steps.push(json!(["delete-attr", "n-title"]));
    }
    steps.iter().map(|step| step.as_array().expect("a step").iter().map(Value::from_json).collect()).collect()
}

fn a_row(rng: &mut Rng, id: &str) -> Vec<Fact> {
    let mut facts = Vec::new();
    for (ns, _) in TYPES {
        if !ids_of(ns).iter().any(|of| of == id) || rng.one_in(5) {
            continue;
        }
        let mut say = |attr: &str, value: Json, time: i64| {
            let value = SVal::from_value(&Value::from_json(&value));
            facts.push(Fact { attr: format!("{ns}/{}", &attr[2..]).into(), value, time });
        };
        if !rng.one_in(6) {
            say("x-id", json!(id), 1);
        }
        for attr in attrs_of(ns) {
            for _ in 0..if matches!(*attr, "n-tags" | "n-files") { rng.below(3) } else { usize::from(!rng.one_in(3)) } {
                let value = a_value(rng, attr);
                say(attr, value, rng.below(5) as i64 + 1);
            }
        }
    }
    sort(&mut facts);
    facts
}

// ---------------------------------------------------------------------------
// The plain reading
// ---------------------------------------------------------------------------

type Shown = BTreeMap<String, Vec<Fact>>;

/// Every row in one store, with whole writes laid over all of it.
struct Plain {
    /// Every attribute there is in the world, by its id.
    attrs: AttrsStore,
    /// Those a step may name: the catalog, as the line leaves it.
    known: HashSet<String>,
    all: CompactStore,
}

impl Plain {
    fn of(waiting: &Waiting, rows: &Rows) -> Plain {
        let mut known: HashSet<String> = waiting.attrs.attrs.keys().cloned().collect();
        for step in waiting.writes.iter().flat_map(|write| write.steps.iter()) {
            match kind(step) {
                "add-attr" => {
                    known.insert(NEW.to_string());
                }
                "delete-attr" => {
                    known.remove(text(step, 1).expect("an attribute"));
                }
                _ => {}
            }
        }
        static ALL: OnceLock<AttrsStore> = OnceLock::new();
        let attrs = ALL.get_or_init(|| catalog(&[OLD, NEW]));
        let mut all = CompactStore::new();
        let mut loader = all.load_entities(attrs);
        for (id, facts) in &rows.entities {
            for fact in facts.iter() {
                let attr = fact.attr.split_once('/').and_then(|(ns, label)| attrs.fwd_ident(ns, label));
                let attr = loader.attr(&attr.expect("an attribute of this world").id).expect("a number");
                loader.triple(attr, fact.value.clone(), SVal::Int(fact.time));
            }
            loader.entity(id.clone());
        }
        Plain { attrs: attrs.clone(), known, all }
    }

    /// The entity that holds the value of the attribute, the first by its id.
    fn holding(&self, attr: &str, value: &Value) -> Option<Eid> {
        let value = SVal::from_value(value);
        let holds = |held: &[Datom]| {
            held.iter().any(|datom| &**self.all.attr_id(datom.a) == attr && datom.v == value)
        };
        let mut ids: Vec<&Eid> = self.all.entities().filter(|(_, held)| holds(held)).map(|(id, _)| id).collect();
        ids.sort_by(|x, y| x.cmp_text(y));
        ids.first().map(|id| (*id).clone())
    }

    /// The step with what it looks up found. `None` when a lookup finds
    /// nothing, or it names an attribute it may not.
    fn found(&self, step: &[Value]) -> Option<Vec<Value>> {
        let mut step = step.to_vec();
        let of_a_fact = is_of_a_fact(&step);
        if of_a_fact && !self.known.contains(text(&step, 2)?) {
            return None;
        }
        for place in [1, 3] {
            let Some([attr, value]) = step.get(place).and_then(Value::as_array).map(Vec::as_slice) else { continue };
            let attr = attr.as_str().filter(|attr| self.known.contains(*attr));
            match attr {
                Some(attr) => step[place] = self.holding(attr, value)?.to_value(),
                None if place == 1 => return None,
                None => {}
            }
        }
        Some(step)
    }

    fn is_there(all: &CompactStore, id: &Value, attr: &str) -> bool {
        all.has_triple(id, &Value::from(format!("{}-id", &attr[..1])), id)
    }

    fn lay(&mut self, write: &Wait) {
        let before = self.all.clone();
        let time = write.made_at_ms * 10;
        for step in write.steps.iter() {
            let Some(mut step) = self.found(step) else { continue };
            if let Some(mode) = mode(&step) {
                if Self::is_there(&before, &step[1], text(&step, 2).expect("an attribute")) != (mode == "update") {
                    continue;
                }
            }
            if !is_of_a_fact(&step) && kind(&step) != "delete-entity" {
                continue;
            }
            step.truncate(4);
            if kind(&step) == "delete-entity" && step.len() == 2 {
                // As each of what it is, and then as a whole.
                for (ns, _) in TYPES {
                    if is_a(&self.shown(), &step[1], ns) {
                        let step = delete_of(&Eid::from_value(&step[1]), Some(ns));
                        self.all.apply_tx_step(&mut self.attrs, &MadeAt { step: &step, time });
                    }
                }
            }
            self.all.apply_tx_step(&mut self.attrs, &MadeAt { step: &step, time });
        }
    }

    fn shown(&self) -> Shown {
        let facts = |held: &[Datom]| {
            let mut facts: Vec<Fact> = held
                .iter()
                .map(|datom| Fact {
                    attr: name_of(self.attrs.get_attr(self.all.attr_id(datom.a)).expect("one of this world")).into(),
                    value: datom.v.clone(),
                    time: datom.time().expect("a time"),
                })
                .collect();
            sort(&mut facts);
            facts
        };
        self.all.entities().map(|(id, held)| (id.to_text().expect("a text"), facts(held))).collect()
    }
}

/// Whether `shown` has the entity as an `ns`.
fn is_a(shown: &Shown, id: &Value, ns: &str) -> bool {
    let facts = id.as_str().and_then(|id| shown.get(id));
    facts.is_some_and(|facts| facts.iter().any(|fact| namespace_of(&fact.attr) == ns))
}

/// The ids `scope` reaches, over what is shown, each with whether a place of
/// the scope leads to it that names no fields.
fn reaches(shown: &Shown, scope: &Scope) -> BTreeMap<String, bool> {
    fn reach(ids: &[String], fields: &Option<Vec<String>>, into: &mut BTreeMap<String, bool>) {
        for id in ids {
            *into.entry(id.clone()).or_default() |= fields.is_none();
        }
    }
    fn across(shown: &Shown, from: &[String], follows: &[Follow], into: &mut BTreeMap<String, bool>) {
        let links = |facts: &[Fact], attr: &str| -> Vec<String> {
            facts.iter().filter(|fact| *fact.attr == *attr).filter_map(|fact| fact.value.to_eid().to_text()).collect()
        };
        for follow in follows {
            let next: Vec<String> = if follow.reverse {
                let points = |facts: &[Fact]| links(facts, &follow.attr).iter().any(|to| from.contains(to));
                shown.iter().filter(|(_, facts)| points(facts)).map(|(id, _)| id.clone()).collect()
            } else {
                let to = from.iter().flat_map(|id| links(&shown[id], &follow.attr));
                to.filter(|id| shown.contains_key(id)).collect()
            };
            reach(&next, &follow.fields, into);
            across(shown, &next, &follow.follow, into);
        }
    }
    let of_it = |id: &str, facts: &[Fact]| {
        facts.iter().any(|fact| namespace_of(&fact.attr) == scope.ns)
            && scope.filter.as_ref().is_none_or(|(attr, value)| {
                let value = SVal::from_value(value);
                let mut held = facts.iter().filter(|fact| *fact.attr == **attr).peekable();
                match held.peek() {
                    // An entity is its own id, when no fact says so.
                    None => attr.ends_with("/id") && value.to_eid().to_text().as_deref() == Some(id),
                    Some(_) => held.any(|fact| fact.value == value),
                }
            })
    };
    let roots: Vec<String> = shown.iter().filter(|(id, facts)| of_it(id, facts)).map(|(id, _)| id.clone()).collect();
    let mut all = BTreeMap::new();
    reach(&roots, &scope.fields, &mut all);
    across(shown, &roots, &scope.follow, &mut all);
    all
}

fn a_scope(rng: &mut Rng) -> Scope {
    let note = rng.pick(&ids_of("notes")).clone();
    match rng.below(10) {
        0 => Scope::of("notes"),
        1 => Scope::of("cards"),
        2 => Scope::of("notes").with("notes/board", a_value(rng, "n-board")),
        3 => Scope::of("words").with("words/note", json!(note)),
        4 => Scope::of("notes").with("notes/at", json!(rng.below(4))),
        5 => Scope::of("people").with("people/email", json!("a@b.c")).following(Follow::reverse("boards/owner")),
        6 => Scope::of("boards").following(
            Follow::reverse("notes/board").then(Follow::forward("notes/files")).then(Follow::reverse("words/note")),
        ),
        7 => Scope::of("notes").with("notes/id", json!(note)).following(Follow::reverse("notes/parent")),
        8 => Scope::of("files").following(Follow::forward("files/of").then(Follow::forward("notes/board"))),
        _ => Scope::of("notes").with("notes/title", json!("red")),
    }
}

// ---------------------------------------------------------------------------
// What happens in a world
// ---------------------------------------------------------------------------

struct World {
    rng: Rng,
    /// What part of a read a host uses. What happens does not go by it.
    parts: Rng,
    store: Store,
    attrs: AttrsStore,
    line: Vec<Wait>,
    now: i64,
    /// What a host was told reads differently since it last looked. `None`:
    /// anything may.
    told: Option<HashSet<Eid>>,
    seen: Shown,
    /// What happened, and what came out other than the plain reading has it.
    story: Vec<String>,
    wrong: bool,
}

impl World {
    /// With nothing in it.
    fn empty(seed: u64, store: Store) -> World {
        let rng = Rng { state: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1, close: seed % 2 == 1 };
        let parts = Rng { state: !seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1, close: false };
        let (attrs, line, seen, story) = (catalog(&[]), Vec::new(), Shown::new(), vec![format!("world {seed}")]);
        World { rng, parts, store, attrs, line, now: 0, told: None, seen, story, wrong: false }
    }

    fn new(seed: u64, store: Store) -> World {
        let mut world = World::empty(seed, store);
        for id in every_id() {
            if world.rng.below(3) > 0 {
                let row = a_row(&mut world.rng, &id.to_text().expect("a text"));
                world.store.write(|tx| tx.device_row_is(&id, row)).expect("a row");
            }
        }
        world
    }

    /// Hold what came out to what should have.
    fn same(&mut self, what: &str, have: &Shown, want: &Shown) {
        for id in have.keys().chain(want.keys()).collect::<BTreeSet<_>>() {
            let facts = |shown: &Shown| -> BTreeSet<String> {
                let facts = shown.get(id).into_iter().flatten();
                facts.map(|fact| format!("{} = {:?} at {}", fact.attr, fact.value.to_json(), fact.time)).collect()
            };
            let (have, want) = (facts(have), facts(want));
            if have != want {
                let (more, less) = (&have - &want, &want - &have);
                self.story.push(format!("WRONG in {what}: {id} has {more:?} and lacks {less:?}"));
                self.wrong = true;
            }
        }
    }

    fn waiting(&self) -> Arc<Waiting> {
        Arc::new(Waiting { attrs: self.attrs.clone(), writes: self.line.clone() })
    }

    fn tell(&mut self, ids: impl IntoIterator<Item = Eid>) {
        if let Some(told) = &mut self.told {
            told.extend(ids);
        }
    }

    /// The host is told of what a write names when it comes, and when it goes.
    fn tell_of(&mut self, write: &Wait) {
        self.tell(write.steps.iter().filter_map(|step| text(step, 1)).map(Eid::of).collect::<Vec<_>>());
    }

    fn a_write(&mut self) -> Wait {
        self.now += 1;
        let write = Wait::of(a_write(&mut self.rng), self.now);
        self.tell_of(&write);
        write
    }

    fn somewhere(&mut self) -> usize {
        self.rng.below(self.line.len())
    }

    fn change(&mut self) {
        // The line stays short: what waits meets what else waits.
        let what = match self.line.len() {
            0 => self.rng.below(7),
            1..=6 => self.rng.below(16),
            _ => self.rng.below(7) + 9,
        };
        let what = match what {
            // The catalog comes anew, and all is laid anew: seldom where
            // rows are to change under what is kept.
            5 if self.rng.close && !self.rng.one_in(8) => 3,
            what => what,
        };
        let what = match what {
            0..=2 => {
                let write = self.a_write();
                let said = format!("{:?} joins", write.steps);
                self.line.push(write);
                said
            }
            3 => {
                let id = any_one(&mut self.rng);
                let row = if self.rng.one_in(2) { Vec::new() } else { a_row(&mut self.rng, &id.to_text().unwrap()) };
                let said = format!("the server says {} is {row:?}", id.to_text().unwrap());
                self.store.write(|tx| tx.device_row_is(&id, row)).expect("a row");
                self.tell([id]);
                said
            }
            4 => {
                // Read, changed and read again in one transaction, which may
                // be undone, or a part of it.
                let (id, other) = (any_one(&mut self.rng), any_one(&mut self.rng));
                let row = a_row(&mut self.rng, &id.to_text().unwrap());
                let (whole, part) = (self.rng.one_in(3), self.rng.one_in(2));
                let (waiting, ids) = (self.waiting(), every_id());
                let done = self.store.write(|tx| {
                    tx.device_entities(&ids, &waiting)?;
                    let undone: Result<()> = tx.nested(|tx| {
                        tx.device_row_is(&other, Vec::new())?;
                        tx.device_entities(&ids, &waiting)?;
                        if part { Err(Error::Invariant("undone".into())) } else { Ok(()) }
                    });
                    assert_eq!(undone.is_err(), part);
                    tx.device_row_is(&id, row)?;
                    tx.device_entities(&ids, &waiting)?;
                    if whole { Err(Error::Invariant("undone".into())) } else { Ok(()) }
                });
                assert_eq!(done.is_err(), whole);
                self.tell([id, other]);
                format!("rows change in a transaction, undone: {whole}, in part: {part}")
            }
            5 => {
                self.attrs = if self.rng.one_in(2) { catalog(&[]) } else { catalog(&[NEW]) };
                "the catalog comes anew".to_string()
            }
            6 => {
                let mut rows: Vec<(Eid, Vec<Fact>)> = Vec::new();
                for _ in 0..2 {
                    let id = any_one(&mut self.rng);
                    let row = a_row(&mut self.rng, &id.to_text().unwrap());
                    if !rows.iter().any(|(known, _)| *known == id) {
                        self.tell([id.clone()]);
                        rows.push((id, row));
                    }
                }
                self.store.write(|tx| tx.device_import(rows)).expect("import");
                "older rows come".to_string()
            }
            7 | 8 => {
                let at = self.somewhere();
                let write = self.a_write();
                let said = format!("{:?} joins at {at}", write.steps);
                self.line.insert(at, write);
                said
            }
            9 => {
                let (at, write) = (self.somewhere(), self.a_write());
                let said = format!("{:?} takes the place of {at}", write.steps);
                let was = std::mem::replace(&mut self.line[at], write);
                self.tell_of(&was);
                said
            }
            10 | 11 => {
                let at = self.somewhere();
                let gone = self.line.remove(at);
                self.tell_of(&gone);
                format!("{at} is refused")
            }
            _ => {
                // The server takes some, from the front on.
                let some = self.rng.below(self.line.len().min(3)) + 1;
                let taken: Vec<Wait> = self.line.drain(..some).collect();
                let steps: Vec<_> = taken.iter().map(|write| &write.steps).collect();
                let said = format!("the server takes {steps:?}");
                self.takes(taken);
                said
            }
        };
        self.story.push(what);
    }

    /// The server takes these: they are the rows' from here on, as the plain
    /// reading has it too.
    fn takes(&mut self, taken: Vec<Wait>) {
        for write in &taken {
            self.tell_of(write);
        }
        let taken = Arc::new(Waiting { attrs: self.attrs.clone(), writes: taken });
        let ids = every_id();
        let rows = self.store.read(|tx| tx.device_bare(&ids)).expect("the rows");
        let mut plain = Plain::of(&taken, &rows);
        for write in &taken.writes {
            plain.lay(write);
        }
        let changed = self.store.write(|tx| tx.device_apply(&taken, 0)).expect("apply");
        self.tell(changed);
        let rows = self.store.read(|tx| tx.device_bare(&ids)).expect("the rows");
        self.same("what the server took", &shown_of(&rows), &plain.shown());
    }

    /// Every row with every write of the line laid over all of them.
    fn plainly(&mut self) -> Shown {
        let waiting = self.waiting();
        let rows = self.store.read(|tx| tx.device_bare(&every_id())).expect("the rows");
        let mut plain = Plain::of(&waiting, &rows);
        for write in &waiting.writes {
            plain.lay(write);
        }
        plain.shown()
    }

    fn look(&mut self) {
        let (waiting, want) = (self.waiting(), self.plainly());

        // Now all of it is read, now a part.
        for _ in 0..self.rng.below(3) {
            let scope = a_scope(&mut self.rng);
            let rows = self.store.read(|tx| tx.device_read(&scope, &waiting)).expect("read");
            let reached = reaches(&want, &scope);
            self.look_in_part(&scope, &rows, &want, &waiting);
            let want = want.iter().filter(|(id, _)| reached.contains_key(*id)).map(|(id, facts)| (id.clone(), facts.clone()));
            self.same(&format!("{scope:?}"), &shown_of(&rows), &want.collect());
        }
        if self.rng.one_in(3) {
            return;
        }
        self.look_at_all(want);
    }

    /// The same read, which handed over `rows`, for a host that uses some
    /// facts at some places, and at others all of them.
    fn look_in_part(&mut self, scope: &Scope, rows: &Rows, shown: &Shown, waiting: &Arc<Waiting>) {
        let (parts, mut named) = (&mut self.parts, Vec::new());
        let scope = part_tests::naming(scope, &mut || {
            let some = |parts: &mut Rng| {
                let ns = parts.pick(&TYPES).0;
                let label = parts.pick(attrs_of(ns)).split_once('-').expect("a letter and a label").1;
                format!("{ns}/{}", if parts.one_in(4) { "id" } else { label })
            };
            let fields: Vec<String> = (0..parts.below(5)).map(|_| some(parts)).collect();
            let fields = Some(fields).filter(|_| !parts.one_in(4));
            named.extend(fields.iter().flatten().cloned());
            fields
        });
        let uncut = reaches(shown, &scope).into_iter().filter(|(_, is_whole)| *is_whole).map(|(id, _)| id).collect();
        let part = self.store.read(|tx| tx.device_read_for(&scope, &Asking::default(), waiting)).expect("read in part");
        part_tests::hold(rows, &named, &uncut, &part, || format!("{scope:?}\n{}", self.story.join("\n")));
    }

    /// Every entity, held to what the plain reading has of it: and who reads
    /// otherwise than before was told of.
    fn look_at_all(&mut self, want: Shown) {
        let (waiting, ids) = (self.waiting(), every_id());
        let reached = self.store.read(|tx| tx.reached(&waiting)).expect("follow");
        let rows = self.store.read(|tx| tx.device_entities(&ids, &waiting)).expect("read");
        self.same("the entities", &shown_of(&rows), &want);
        self.tell(reached);
        if let Some(told) = self.told.replace(HashSet::new()) {
            for id in &ids {
                let text = id.to_text().expect("a text");
                if self.seen.get(&text) != want.get(&text) && !told.contains(id) {
                    self.story.push(format!("WRONG: nobody was told of {text}"));
                    self.wrong = true;
                }
            }
        }
        self.seen = want;
    }
}

fn shown_of(rows: &Rows) -> Shown {
    rows.entities.iter().map(|(id, facts)| (id.to_text().expect("a text"), facts.to_vec())).collect()
}

/// Let `turns` go by in each world. Of those in which something came out
/// wrong, the one that took least to is shown.
fn hold(worlds: impl Iterator<Item = World>, turns: usize, mut also: impl FnMut(&mut World)) {
    let mut wrong: Vec<Vec<String>> = Vec::new();
    for mut world in worlds {
        for _ in 0..turns {
            for _ in 0..world.rng.below(3) + 1 {
                world.change();
            }
            also(&mut world);
            world.look();
            if world.wrong {
                wrong.push(world.story);
                break;
            }
        }
    }
    let least = wrong.iter().min_by_key(|story| story.len()).map(|story| story.join("\n"));
    assert!(wrong.is_empty(), "{} worlds went wrong, among them {}", wrong.len(), least.unwrap_or_default());
}

/// A world whose line is these writes, and who the note and the board are.
fn by_hand(writes: &[Json]) -> (World, String, String) {
    let mut world = World::empty(0, Store::open_in_memory().expect("open"));
    let (note, board) = (ids_of("notes").remove(0), ids_of("boards").remove(0));
    let row = vec![Fact { attr: "boards/id".into(), value: SVal::string(&board), time: 1 }];
    world.store.write(|tx| tx.device_row_is(&eid(&board), row)).expect("a row");
    for steps in writes {
        world.now += 1;
        let steps = serde_json::to_string(steps).unwrap().replace("NOTE", &note).replace("BOARD", &board);
        let steps: Vec<Vec<Json>> = serde_json::from_str(&steps).unwrap();
        let steps = steps.iter().map(|step| step.iter().map(Value::from_json).collect()).collect();
        world.line.push(Wait::of(steps, world.now));
    }
    (world, note, board)
}

/// Hold a world to the plain reading, and return what `id` holds.
fn seen(world: &mut World, id: &str) -> Vec<String> {
    let want = world.plainly();
    world.look_at_all(want);
    assert!(!world.wrong, "{}", world.story.join("\n"));
    world.seen.get(id).into_iter().flatten().map(|fact| fact.attr.to_string()).collect()
}

/// A step that counts only if its entity is there comes to count when its row
/// comes: a later delete of what it links to takes that link off as well.
#[test]
fn a_link_that_comes_to_count_when_its_row_comes_goes_with_what_it_points_at() {
    let (mut world, note, _) = by_hand(&[
        json!([["add-triple", "NOTE", "n-board", "BOARD", {"mode": "update"}]]),
        json!([["delete-entity", "BOARD", "boards"]]),
    ]);
    assert!(seen(&mut world, &note).is_empty(), "there is no note");
    let row = vec![Fact { attr: "notes/id".into(), value: SVal::string(&note), time: 1 }];
    world.store.write(|tx| tx.device_row_is(&eid(&note), row)).expect("a row");
    world.tell([eid(&note)]);
    assert_eq!(seen(&mut world, &note), ["notes/id"], "the board it was linked to is deleted");
}

/// And one that counts only if its entity is not there, when the write that
/// made the entity leaves.
#[test]
fn a_link_that_comes_to_count_when_an_earlier_write_goes_does_so_too() {
    let (mut world, note, _) = by_hand(&[
        json!([["add-triple", "NOTE", "n-id", "NOTE"]]),
        json!([["add-triple", "NOTE", "n-board", "BOARD", {"mode": "create"}], ["add-triple", "NOTE", "n-title", "red"]]),
        json!([["delete-entity", "BOARD", "boards"]]),
    ]);
    assert_eq!(seen(&mut world, &note), ["notes/id", "notes/title"], "the note was there: it is not linked");
    let gone = world.line.remove(0);
    world.tell_of(&gone);
    assert_eq!(seen(&mut world, &note), ["notes/title"], "it is linked, and the board is deleted");
}

/// As many worlds as `LAID_WORLDS` says, for a longer run than a suite wants.
fn how_many(or: u64) -> u64 {
    std::env::var("LAID_WORLDS").ok().and_then(|many| many.parse().ok()).unwrap_or(or)
}

#[test]
fn what_is_kept_is_the_rows_with_each_write_laid_over_them_in_turn() {
    let worlds = (0..how_many(60)).map(|seed| World::new(seed, Store::open_in_memory().expect("open")));
    hold(worlds, 30, |_| {});
}

#[test]
fn what_is_kept_follows_rows_that_another_connection_changes() {
    let dir = std::env::temp_dir().join(format!("instant-client-laid-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let open = |seed: u64| {
        let path = dir.join(format!("{seed}.sqlite"));
        Store::open(path, OpenOptions::default()).expect("open")
    };
    let worlds = (0..20).map(|seed| World::new(seed, open(seed)));
    hold(worlds, 12, |world| {
        let id = world.rng.pick(&every_id()).clone();
        let row = a_row(&mut world.rng, &id.to_text().expect("a text"));
        world.story.push(format!("another says {} is {row:?}", id.to_text().expect("a text")));
        let seed = world.story[0].split_once(' ').expect("a world's number").1.parse().expect("a number");
        open(seed).write(|tx| tx.device_row_is(&id, row)).expect("a row");
        world.told = None;
    });
    let _ = std::fs::remove_dir_all(&dir);
}
