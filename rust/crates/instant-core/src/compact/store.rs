//! The compact triple store.
//!
//! One map from an entity's id to that entity's triples, the triples in one
//! shared, sorted slice. That is the whole forward index:
//!
//! ```text
//!   entities: Eid -> Arc<[Datom]>      a Datom is (attribute, value, time): 40 bytes
//!   links:    Eid -> [(attribute, Eid)]   who points at an entity (link attributes only)
//! ```
//!
//! ## Two layers, one way to change them
//!
//! What a client shows is the server's last result with its own unconfirmed
//! writes on top. The store keeps the two apart:
//!
//! ```text
//!   confirmed base   what the server last said               apply_result / apply_delta
//!   pending layer    local writes not yet in a server result   begin_pending .. drop_pending
//! ```
//!
//! - **The base changes only by a patch.** A server delta ([`CompactStore::apply_delta`])
//!   names the triples that came and went. A result the server restates whole
//!   ([`CompactStore::apply_result`]) is compared with the base as it is read
//!   and comes down to the same patch: only the entities that differ are
//!   replaced. A row that did not change is not parsed into values, not
//!   allocated, not touched.
//! - **A pending write is the same patch, remembered.** Between
//!   [`CompactStore::begin_pending`] and [`CompactStore::drop_pending`] every
//!   entity a write touches is kept as the base had it. Dropping the layer
//!   puts those back: its cost is what the writes touched, not what the store
//!   holds. No copy of the store is made for a pending write.
//! - **Rebase is drop, patch, re-apply.** When the server speaks, the pending
//!   layer comes off, the base takes the patch, and the writes the server has
//!   not yet answered go back on, against the new base.
//!
//! Every one of these ends in `set_entity`, the only place an entity's
//! triples are replaced; the reverse links, the count and the pending record
//! are kept in step there and nowhere else.
//!
//! - **A change of the base can be had as the entities it touched.** A copy
//!   of the base kept somewhere else (a cache on disk) stays equal to it by
//!   taking, after each server result or delta, the entities that went and
//!   the entities that are new or changed ([`CompactDiff`], from
//!   [`CompactStore::apply_result_with_diff`] and
//!   [`CompactStore::apply_delta_with_diff`]). It is gathered in `set_entity`
//!   too, costs what the change touched, and costs nothing when nobody asks.
//!   Such a copy is read back with [`CompactStore::load_entities`].
//!
//! - **A copy is a copy of pointers.** An entity's triples are one shared,
//!   sorted slice, so a query result, a second store and the pending record
//!   all point at the same memory. Nothing is copied until an entity changes,
//!   and then only that one.
//!
//! The store this replaces (`crate::store`) keeps every triple in three nested
//! hash maps, each level keyed by an owned value. It stays as the reference:
//! `tests/compact_store_parity.rs` runs both on the same triples, steps and
//! queries and holds their answers equal.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use hashbrown::HashMap;

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::delta::TriplesDelta;
use crate::probe::count_triples_read;
use crate::store::next_created_at;
use crate::utils::object::immutable_deep_merge;
use crate::value::Value;

use super::raw::{strict_eq, RawE, RawT, RawTriple, RawV, TripleSource};
use super::val::{Eid, EidRef, SVal};

/// An attribute, numbered within one store in the order it first appeared.
pub type AttrSym = u32;

/// One triple of an entity: attribute, value, creation time.
#[derive(Clone, Debug)]
pub struct Datom {
    pub v: SVal,
    /// The creation time, or an index into the store's `odd_times` when the
    /// time is not an integer (`TIME_IS_ODD`).
    t: i64,
    pub a: AttrSym,
    flags: u32,
}

/// The triple's time is not an integer; `t` indexes `CompactStore::odd_times`.
const TIME_IS_ODD: u32 = 1;

impl Datom {
    /// The creation time, when it is an integer (the server's always is).
    #[inline]
    pub fn time(&self) -> Option<i64> {
        (self.flags & TIME_IS_ODD == 0).then_some(self.t)
    }
}

/// An entity's triples, sorted by attribute and then by value ([`order`]).
/// It holds one triple of an attribute and a value, so two of them are
/// compared in one walk, and a triple is found in one by halving.
pub type Datoms = Arc<[Datom]>;

/// The order an entity's triples stand in. Two in the same place are the
/// same triple, whatever their times.
#[inline]
fn order(x: &Datom, y: &Datom) -> Ordering {
    x.a.cmp(&y.a).then_with(|| x.v.cmp(&y.v))
}

#[derive(Clone)]
struct Slot {
    datoms: Datoms,
    /// The last [`CompactStore::apply_result`] that saw this entity.
    seen: u32,
}

/// How many triples a mask of the arrived ones has bits for.
const MARKED: usize = 64;

/// How many holders, or values of one attribute, are looked through one by
/// one.
const FEW: usize = 32;

/// Who links to one entity.
#[derive(Clone, Default)]
struct Holders {
    /// The attribute and the entity that holds the link, in no order.
    list: Vec<(AttrSym, Eid)>,
    /// Where each stands in `list`, once there are more than [`FEW`]: one of
    /// the thousands that point at an entity goes without a search.
    places: Option<Box<HashMap<(AttrSym, Eid), usize>>>,
}

impl Holders {
    fn put(&mut self, holder: (AttrSym, Eid)) {
        if let Some(places) = &mut self.places {
            places.insert(holder.clone(), self.list.len());
        }
        self.list.push(holder);
        if self.places.is_none() && self.list.len() > FEW {
            self.places = Some(Box::new(self.list.iter().cloned().zip(0..).collect()));
        }
    }

    fn take(&mut self, holder: (AttrSym, Eid)) {
        let at = match &mut self.places {
            Some(places) => places.remove(&holder),
            None => self.list.iter().inspect(|_| count_triples_read(1)).position(|held| *held == holder),
        };
        let Some(at) = at else { return };
        self.list.swap_remove(at);
        // The last of the list now stands in its place.
        if let (Some(places), Some(moved)) = (&mut self.places, self.list.get(at)) {
            places.insert(moved.clone(), at);
        }
    }

    fn heap_bytes(&self) -> usize {
        use std::mem::size_of;
        let places = self.places.as_ref().map_or(0, |p| p.capacity() * (size_of::<((AttrSym, Eid), usize)>() + 1));
        self.list.capacity() * size_of::<(AttrSym, Eid)>() + places
    }
}

/// A step of a transaction ([`CompactStore::transact_in_place`]).
pub trait Step {
    /// The step itself: `["add-triple", entity, attribute, value]` and its
    /// like.
    fn parts(&self) -> &[Value];

    /// The time of a triple the step makes. `None`: a new one, later than
    /// any this process has given.
    fn made_at(&self) -> Option<i64> {
        None
    }
}

impl Step for [Value] {
    fn parts(&self) -> &[Value] {
        self
    }
}

impl Step for Vec<Value> {
    fn parts(&self) -> &[Value] {
        self
    }
}

/// A step, and the time of the triple it makes.
///
/// For a caller that applies one write again and again, or a part of it at a
/// time: what the write made then has one time, whenever it is applied.
#[derive(Clone, Copy, Debug)]
pub struct MadeAt<'a> {
    pub step: &'a [Value],
    pub time: i64,
}

impl Step for MadeAt<'_> {
    fn parts(&self) -> &[Value] {
        self.step
    }

    fn made_at(&self) -> Option<i64> {
        Some(self.time)
    }
}

/// A value on its way to an entity.
struct Add {
    a: AttrSym,
    /// The attribute holds one value per entity: this one takes the place of
    /// whatever is held.
    only: bool,
    v: SVal,
    /// The time it carries. One without keeps the time of the triple that is
    /// held already, or gets the one its step makes it at.
    time: Option<(i64, u32)>,
    made: Option<i64>,
}

/// One pending write's record: what it changed, so that it can be taken off.
#[derive(Clone, Default)]
struct Layer {
    /// The caller's name for the write.
    key: u64,
    /// Each entity the write touched, as it was just before the write
    /// (`None`: it had no triples).
    entities: HashMap<Eid, Option<Datoms>>,
    /// The write read the store to decide what to do (a lookup by value, a
    /// delete with its cascades, a step that applies only if its entity
    /// exists). Taking an earlier write off may change what this one does,
    /// so it is then put on again rather than left as it is.
    reads_the_store: bool,
}

/// The fewest changed entities a store notes between two readings of
/// [`CompactStore::take_changes`]: a small store notes this many whatever
/// its size.
pub const CHANGES_KEPT: usize = 64;

/// How many changed entities a store of `entity_count` entities notes
/// between two readings of [`CompactStore::take_changes`]: half of them,
/// and never fewer than [`CHANGES_KEPT`]. Past that the store stops noting,
/// and a kept answer is found whole.
///
/// The note of a change is the entity's triples as they were, shared, not
/// copied: a store that notes half its entities holds no more than half of
/// itself twice. Whether a burst the store did note is worth following is
/// for the kept answer to say, which knows how many rows it keeps
/// (`IncrementalQuery`).
#[inline]
pub fn adaptive_change_cap(entity_count: usize) -> usize {
    (entity_count / 2).max(CHANGES_KEPT)
}

/// The entities that changed since a kept answer was last brought in step.
#[derive(Default)]
struct Changes {
    /// Each changed entity's triples as they were then (`None`: it had none).
    before: HashMap<Eid, Option<Datoms>>,
    /// More than the adaptive cap of entities changed, or the store was
    /// rebuilt: which ones is no longer known.
    lost: bool,
}

impl Changes {
    fn lost() -> Changes {
        Changes {
            before: HashMap::new(),
            lost: true,
        }
    }

    #[inline]
    fn note(&mut self, id: &Eid, old: &Option<Datoms>, entity_count: usize) {
        if self.lost || self.before.contains_key(id) {
            return;
        }
        if self.before.len() >= adaptive_change_cap(entity_count) {
            self.lost = true;
            self.before.clear();
            return;
        }
        self.before.insert(id.clone(), old.clone());
    }
}

/// What one change of the confirmed base did, entity by entity: all that a
/// copy of the base kept elsewhere needs to stay equal to it.
///
/// An entity's triples are the shared slice the store holds, so naming an
/// entity here costs one count of a reference, not a copy of its triples.
#[derive(Clone, Debug, Default)]
pub struct CompactDiff {
    /// Entities the base no longer holds.
    pub removed: Vec<Eid>,
    /// What the base held of each of those until now, at the same places.
    gone: Vec<Datoms>,
    /// Entities that are new or changed, each with all its triples.
    pub upserted: Vec<(Eid, Datoms)>,
    /// What the base held of each of those until now, at the same places:
    /// `None` of a new one. Empty when that is not known, as of a whole base
    /// ([`CompactStore::whole`]).
    before: Vec<Option<Datoms>>,
    /// The attribute each triple's number stands for in the store this came
    /// from (shared with it, not copied).
    attr_ids: Arc<Vec<Arc<str>>>,
    /// That store's times that are not integers. The server sends none, so
    /// this is empty and costs nothing.
    odd_times: Vec<Value>,
}

impl CompactDiff {
    /// Whether the change left every entity as it was.
    pub fn is_empty(&self) -> bool {
        self.removed.is_empty() && self.upserted.is_empty()
    }

    /// How many entities it names.
    pub fn len(&self) -> usize {
        self.removed.len() + self.upserted.len()
    }

    /// The removed ones, each with all the base held of it until now.
    pub fn left(&self) -> impl Iterator<Item = (&Eid, &Datoms)> {
        self.removed.iter().zip(&self.gone)
    }

    /// The new ones among the upserted: the base did not hold them. Of a
    /// whole base none is named, though every one is.
    pub fn entered(&self) -> impl Iterator<Item = &Eid> {
        let known = self.upserted.iter().zip(&self.before);
        known.filter(|(_, before)| before.is_none()).map(|((id, _), _)| id)
    }

    /// The triples that the upserted entity at this place had until now and
    /// has no more.
    pub fn went(&self, at: usize) -> impl Iterator<Item = &Datom> {
        let now = self.upserted.get(at).map_or(&[][..], |(_, now)| now);
        let before = self.before.get(at).and_then(Option::as_ref).map_or(&[][..], |before| before);
        let (mut before, mut now) = (before.iter(), now.iter().peekable());
        std::iter::from_fn(move || {
            before.find(|held| {
                while now.next_if(|new| order(new, held) == Ordering::Less).is_some() {}
                now.peek().is_none_or(|new| order(new, held) != Ordering::Equal)
            })
        })
    }

    /// The id of the attribute a triple is of.
    #[inline]
    pub fn attr_id(&self, datom: &Datom) -> &str {
        &self.attr_ids[datom.a as usize]
    }

    /// The ids of the attributes the triples are of, each at its number.
    pub fn attr_ids(&self) -> &[Arc<str>] {
        &self.attr_ids
    }

    /// A triple's creation time as a value.
    pub fn time_of(&self, datom: &Datom) -> SVal {
        match datom.time() {
            Some(t) => SVal::Int(t),
            None => SVal::from_value(&self.odd_times[datom.t as usize]),
        }
    }
}

/// What one [`CompactStore::apply_result`] or [`CompactStore::apply_delta`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ApplyStats {
    /// Triples read from the result (those of unknown attributes left out).
    pub triples: usize,
    /// Entities the result restated exactly as held: nothing was built.
    pub entities_unchanged: usize,
    pub entities_changed: usize,
    pub entities_added: usize,
    pub entities_removed: usize,
    /// Values built from the arriving triples (a held value is reused).
    pub values_built: usize,
}

impl ApplyStats {
    /// Whether the result changed anything the store holds.
    pub fn changed(&self) -> bool {
        self.entities_changed + self.entities_added + self.entities_removed > 0
    }
}

pub struct CompactStore {
    entities: HashMap<Eid, Slot>,
    /// Who links to an entity, link attributes only.
    links: HashMap<Eid, Holders>,
    /// Shared with every [`CompactDiff`] made from this store; copied only if
    /// a new attribute arrives while one of those is still held.
    attr_ids: Arc<Vec<Arc<str>>>,
    attr_syms: HashMap<Arc<str>, AttrSym>,
    /// Whether the attribute was a link when this store first met it.
    attr_is_ref: Vec<bool>,
    /// Whether the confirmed base ever held a triple of the attribute. One
    /// that only pending writes named has a number too.
    attr_is_stated: Vec<bool>,
    odd_times: Vec<Value>,
    pass: u32,
    datoms: usize,
    /// The pending writes on top of the confirmed base, oldest first.
    layers: Vec<Layer>,
    /// How many pending writes hold a record of each entity.
    touched: HashMap<Eid, u32>,
    /// The entities something was laid beneath ([`CompactStore::lay_beneath`]),
    /// each with the write it lies beneath.
    beneath: HashMap<Eid, u64>,
    /// The confirmed base, whole: kept only when a pending write rebuilt the
    /// store (it deleted or changed an attribute), after which the layers'
    /// own records can no longer take the writes off one by one.
    base_snapshot: Option<Box<CompactStore>>,
    /// While a change of the base is being recorded for a [`CompactDiff`]:
    /// each entity it has touched, as it was before. `None` at every other
    /// time, which is what makes an unrecorded change cost nothing here.
    recording: Option<HashMap<Eid, Option<Datoms>>>,
    /// The entities that changed since [`CompactStore::take_changes`] was
    /// last called, each as it was then: what a query's kept answer is
    /// patched from. `None` while no answer is kept.
    changes: Option<Changes>,
    /// Working table of `apply_result`, kept between results so that it is
    /// allocated once. Always empty outside one.
    partly: HashMap<Eid, u64>,
    /// Its entities stand alone ([`CompactStore::apart`]).
    apart: bool,
    pub cardinality_inference: Option<bool>,
    pub use_date_objects: Option<bool>,
}

impl Default for CompactStore {
    fn default() -> Self {
        CompactStore::new()
    }
}

/// A copy of the store: its map and its pointers to every entity's triples,
/// none of the triples themselves. Counted for tests (`probe::store_copies`),
/// which hold the client to making none where none is needed.
impl Clone for CompactStore {
    fn clone(&self) -> Self {
        crate::probe::count_store_copy();
        CompactStore {
            entities: self.entities.clone(),
            links: self.links.clone(),
            attr_ids: self.attr_ids.clone(),
            attr_syms: self.attr_syms.clone(),
            attr_is_ref: self.attr_is_ref.clone(),
            attr_is_stated: self.attr_is_stated.clone(),
            odd_times: self.odd_times.clone(),
            pass: self.pass,
            datoms: self.datoms,
            layers: self.layers.clone(),
            touched: self.touched.clone(),
            beneath: self.beneath.clone(),
            base_snapshot: self.base_snapshot.clone(),
            recording: None,
            // A copy is not the store a kept answer follows.
            changes: None,
            partly: HashMap::new(),
            apart: self.apart,
            cardinality_inference: self.cardinality_inference,
            use_date_objects: self.use_date_objects,
        }
    }
}

/// One arriving triple of the entity being reconciled.
struct Arriving<'s> {
    a: AttrSym,
    v: RawV<'s>,
    t: RawT<'s>,
}

/// One [`CompactStore::apply_result`] in progress.
struct Pass {
    number: u32,
    /// Entities held when the result began to arrive, and how many of them
    /// it has named so far: when the two are equal, none has left.
    held_before: usize,
    held_seen: usize,
    /// Entities whose triples are arriving in several runs, each with the
    /// held triples that have arrived so far (a bit per triple).
    partly: HashMap<Eid, u64>,
    /// Entities that arrive in several runs and are not told from what is
    /// held by such a mask: put together once, when the result has ended.
    gathered: HashMap<Eid, Gathered>,
    stats: ApplyStats,
    /// Working room for reading a string with escapes.
    scratch: String,
    /// Working room for an entity's triples while they are put in order:
    /// they are moved from here into the entity's one shared slice, so an
    /// entity costs one allocation, not a list and then a slice.
    building: Vec<Datom>,
    /// The triples of an entity that holds none, shared by every new one.
    nothing: Datoms,
}

/// An entity whose triples are gathered from the runs they arrive in.
struct Gathered {
    /// What it held when the gathering began: values are shared from here.
    held: Datoms,
    /// What has arrived, in the order it did.
    arrived: Vec<Datom>,
    /// An earlier run of this result settled the entity: it is counted.
    counted: bool,
}

impl CompactStore {
    pub fn new() -> Self {
        CompactStore {
            entities: HashMap::new(),
            links: HashMap::new(),
            attr_ids: Arc::new(Vec::new()),
            attr_syms: HashMap::new(),
            attr_is_ref: Vec::new(),
            attr_is_stated: Vec::new(),
            odd_times: Vec::new(),
            pass: 0,
            datoms: 0,
            layers: Vec::new(),
            touched: HashMap::new(),
            beneath: HashMap::new(),
            base_snapshot: None,
            recording: None,
            changes: None,
            partly: HashMap::new(),
            apart: false,
            cardinality_inference: None,
            use_date_objects: None,
        }
    }

    /// A store whose entities stand alone: who links to whom is not kept, so
    /// a delete takes the entity it names and no other.
    ///
    /// For a caller that holds a few entities at a time and finds itself what
    /// a delete takes with it: an entity of thousands of links goes in and
    /// out at the cost of its triples.
    pub fn apart() -> Self {
        CompactStore {
            apart: true,
            ..CompactStore::new()
        }
    }

    /// A store holding `triples`: what `store::create_store` builds.
    pub fn from_triples(
        attrs: &AttrsStore,
        triples: &[Vec<Value>],
        cardinality_inference: Option<bool>,
        use_date_objects: Option<bool>,
    ) -> Self {
        let mut store = CompactStore::new();
        store.cardinality_inference = cardinality_inference;
        store.use_date_objects = use_date_objects;
        store.apply_result(attrs, triples);
        store
    }

    // -----------------------------------------------------------------------
    // Reading
    // -----------------------------------------------------------------------

    /// How many triples the store holds.
    pub fn len(&self) -> usize {
        self.datoms
    }

    pub fn is_empty(&self) -> bool {
        self.datoms == 0
    }

    pub fn entity_count(&self) -> usize {
        self.entities.len()
    }

    /// About how many bytes of heap the store holds: its maps, every
    /// entity's triples, and every value kept behind a pointer (a string of
    /// more than 22 bytes, an array, an object). Triples shared with a query
    /// result are counted here, once. An array or object is counted by the
    /// length of its text, which is close and cheap.
    pub fn approx_heap_bytes(&self) -> usize {
        use std::mem::size_of;
        // A map slot is its key, its value and a byte of control.
        let mut bytes = self.entities.capacity() * (size_of::<Eid>() + size_of::<Slot>() + 1)
            + self.links.capacity() * (size_of::<Eid>() + size_of::<Holders>() + 1)
            + self.links.values().map(Holders::heap_bytes).sum::<usize>()
            + self.attr_ids.iter().map(|id| id.len() + 16).sum::<usize>() * 2;
        let behind = |v: &SVal| match v {
            SVal::Str(s) => s.len() + 16,
            SVal::Json(v) => v.to_string().len() + 16,
            _ => 0,
        };
        for (id, datoms) in self.entities() {
            if let Eid::Str(s) = id {
                bytes += s.len() + 16;
            }
            bytes += 16 + datoms.len() * size_of::<Datom>();
            bytes += datoms.iter().map(|d| behind(&d.v)).sum::<usize>();
        }
        bytes
    }

    /// An entity's triples, sorted by attribute then value.
    #[inline]
    pub fn entity(&self, id: &Eid) -> Option<&Datoms> {
        self.entities.get(id).map(|slot| &slot.datoms)
    }

    /// The same, by an id read from text.
    #[inline]
    pub fn entity_by_text(&self, id: &str) -> Option<&Datoms> {
        self.entities.get(&EidRef::of(id)).map(|slot| &slot.datoms)
    }

    pub fn has_entity(&self, id: &Eid) -> bool {
        self.entities.contains_key(id)
    }

    /// Every entity with its triples, in no particular order.
    pub fn entities(&self) -> impl Iterator<Item = (&Eid, &Datoms)> {
        self.entities.iter().map(|(id, slot)| (id, &slot.datoms))
    }

    /// The number this store gave an attribute, if it holds any triple of it
    /// (or once did).
    #[inline]
    pub fn attr_sym(&self, id: &str) -> Option<AttrSym> {
        self.attr_syms.get(id).copied()
    }

    #[inline]
    pub fn attr_id(&self, sym: AttrSym) -> &Arc<str> {
        &self.attr_ids[sym as usize]
    }

    /// How many attributes this store has numbered. It only grows, so two
    /// equal readings mean every number stands for what it stood for.
    #[inline]
    pub fn attr_count(&self) -> usize {
        self.attr_ids.len()
    }

    /// Whether triples of the attribute are in the reverse-link index.
    #[inline]
    pub fn attr_is_link(&self, sym: AttrSym) -> bool {
        self.attr_is_ref[sym as usize]
    }

    /// Whether the confirmed base holds triples of the attribute, or once
    /// did. Of one that only pending writes named it says nothing.
    #[inline]
    pub fn attr_is_stated(&self, sym: AttrSym) -> bool {
        self.attr_is_stated[sym as usize]
    }

    /// The entities that link to `target`: (attribute, entity).
    pub fn links_to(&self, target: &Eid) -> &[(AttrSym, Eid)] {
        self.links.get(target).map(|holders| holders.list.as_slice()).unwrap_or(&[])
    }

    /// An entity's triples in the confirmed base, whatever pending writes are
    /// on top of it, and the store whose numbers they carry: this one, but
    /// for the copy that is kept when a pending write has rebuilt it.
    pub fn confirmed(&self, id: &Eid) -> Option<(&CompactStore, &Datoms)> {
        if let Some(base) = &self.base_snapshot {
            return base.confirmed(id);
        }
        // The oldest write that changed it has a record of what it was.
        let before = self.touched.get(id).and_then(|_| self.layers.iter().find_map(|layer| layer.entities.get(id)));
        let datoms = match before {
            Some(before) => before.as_ref(),
            None => self.entity(id),
        };
        datoms.map(|datoms| (self, datoms))
    }

    /// An entity's triples of one attribute.
    #[inline]
    pub fn values_of<'a>(datoms: &'a [Datom], a: AttrSym) -> &'a [Datom] {
        let start = datoms.partition_point(|d| d.a < a);
        let end = start + datoms[start..].partition_point(|d| d.a == a);
        &datoms[start..end]
    }

    /// A triple's creation time as a value.
    pub fn time_of(&self, datom: &Datom) -> SVal {
        match datom.time() {
            Some(t) => SVal::Int(t),
            None => SVal::from_value(&self.odd_times[datom.t as usize]),
        }
    }

    fn time_value(&self, datom: &Datom) -> Value {
        match datom.time() {
            Some(t) => Value::Int(t),
            None => self.odd_times[datom.t as usize].clone(),
        }
    }

    /// One triple as `[entity, attribute, value, created_at]`.
    pub fn triple(&self, id: &Eid, datom: &Datom) -> Vec<Value> {
        vec![
            id.to_value(),
            Value::String(self.attr_id(datom.a).to_string()),
            datom.v.to_value(),
            self.time_value(datom),
        ]
    }

    /// Every triple, in no particular order (`store::get_all_triples`).
    pub fn all_triples(&self) -> Vec<Vec<Value>> {
        let mut out = Vec::with_capacity(self.datoms);
        for (id, datoms) in self.entities() {
            for datom in datoms.iter() {
                out.push(self.triple(id, datom));
            }
        }
        out
    }

    pub fn has_triple(&self, e: &Value, a: &Value, v: &Value) -> bool {
        let Some(sym) = a.as_str().and_then(|a| self.attr_sym(a)) else {
            return false;
        };
        self.entity(&Eid::from_value(e))
            .is_some_and(|datoms| Self::values_of(datoms, sym).iter().any(|d| d.v.eq_value(v)))
    }

    // -----------------------------------------------------------------------
    // Attributes
    // -----------------------------------------------------------------------

    fn intern_attr(&mut self, id: &str, is_ref: bool) -> AttrSym {
        if let Some(sym) = self.attr_syms.get(id) {
            return *sym;
        }
        let sym = self.attr_ids.len() as AttrSym;
        let id: Arc<str> = Arc::from(id);
        Arc::make_mut(&mut self.attr_ids).push(id.clone());
        self.attr_is_ref.push(is_ref);
        self.attr_is_stated.push(false);
        self.attr_syms.insert(id, sym);
        sym
    }

    /// [`Self::intern_attr`] of an attribute the server's own words hold a
    /// triple of.
    fn stated_attr(&mut self, id: &str, is_ref: bool) -> AttrSym {
        let sym = self.intern_attr(id, is_ref);
        self.attr_is_stated[sym as usize] = true;
        sym
    }

    // -----------------------------------------------------------------------
    // Writing one entity
    // -----------------------------------------------------------------------

    /// Replace an entity's triples (`None` or empty: the entity is gone).
    /// The one way an entity changes: the count and the reverse links are
    /// kept in step here, and when a pending write is on top, the write's
    /// record of what the entity was. Returns what the entity held before.
    fn set_entity(&mut self, id: &Eid, new: Option<Datoms>, seen: u32) -> Option<Datoms> {
        let old = self.put_entity(id, new, seen);
        self.record(id, &old);
        old
    }

    /// Have the newest pending write know what an entity was before it.
    fn record(&mut self, id: &Eid, was: &Option<Datoms>) {
        let Some(layer) = self.layers.last_mut() else { return };
        if !layer.entities.contains_key(id) {
            layer.entities.insert(id.clone(), was.clone());
            *self.touched.entry(id.clone()).or_insert(0) += 1;
        }
    }

    /// [`Self::set_entity`] without the pending record: for putting back
    /// what a record holds.
    fn put_entity(&mut self, id: &Eid, new: Option<Datoms>, seen: u32) -> Option<Datoms> {
        let new = new.filter(|datoms| !datoms.is_empty());
        let old = match &new {
            Some(datoms) => self
                .entities
                .insert(
                    id.clone(),
                    Slot {
                        datoms: datoms.clone(),
                        seen,
                    },
                )
                .map(|slot| slot.datoms),
            None => self.entities.remove(id).map(|slot| slot.datoms),
        };
        self.datoms = self.datoms + new.as_ref().map_or(0, |d| d.len()) - old.as_ref().map_or(0, |d| d.len());
        if let Some(recording) = &mut self.recording {
            if !recording.contains_key(id) {
                recording.insert(id.clone(), old.clone());
            }
        }
        let entity_count = self.entities.len();
        if let Some(changes) = &mut self.changes {
            changes.note(id, &old, entity_count);
        }
        self.relink(id, old.as_deref().unwrap_or(&[]), new.as_deref().unwrap_or(&[]));
        old
    }

    /// Bring the reverse-link index in step with an entity's change: one walk
    /// over what it was and what it is, which stand in the same order.
    fn relink(&mut self, id: &Eid, old: &[Datom], new: &[Datom]) {
        if self.apart {
            return;
        }
        let CompactStore { links, attr_is_ref, .. } = self;
        let mut old = old.iter().filter(|d| attr_is_ref[d.a as usize]).peekable();
        let mut new = new.iter().filter(|d| attr_is_ref[d.a as usize]).peekable();
        loop {
            let side = match (old.peek(), new.peek()) {
                (None, None) => return,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(was), Some(is)) => order(was, is),
            };
            count_triples_read(1);
            let gone = if side.is_le() { old.next() } else { None };
            let come = if side.is_ge() { new.next() } else { None };
            match (gone, come) {
                (Some(gone), None) => {
                    let target = link_target(&gone.v);
                    if let Some(holders) = links.get_mut(&target) {
                        holders.take((gone.a, id.clone()));
                        if holders.list.is_empty() {
                            links.remove(&target);
                        }
                    }
                }
                (None, Some(come)) => links.entry(link_target(&come.v)).or_default().put((come.a, id.clone())),
                _ => {}
            }
        }
    }

    /// Take an entity out of the store, whole, with what points at it left as
    /// it is. Returns its triples.
    pub fn let_go(&mut self, id: &Eid) -> Option<Datoms> {
        let pass = self.pass;
        self.set_entity(id, None, pass)
    }

    /// Put `adds` among an entity's triples, one after the other, and replace
    /// the entity once: what it would be after each in turn.
    fn add_to(&mut self, id: &Eid, adds: Vec<Add>) {
        if adds.is_empty() {
            return;
        }
        let held = self.entity(id).map_or(&[] as &[Datom], |held| &held[..]);
        count_triples_read(held.len());
        let mut next = Vec::with_capacity(held.len() + adds.len());
        next.extend_from_slice(held);
        // More values of attributes that hold many: put in order at the end,
        // all at once. With each, whether it came with its time.
        let mut more: Vec<(Datom, bool)> = Vec::new();
        for Add { a, only, v, time, made } in adds {
            let timed = time.is_some();
            let mut datom = Datom { v, t: 0, a, flags: 0 };
            let place = next.binary_search_by(|held| {
                count_triples_read(1);
                order(held, &datom)
            });
            (datom.t, datom.flags) = match (time, place) {
                (Some(time), _) => time,
                (None, Ok(at)) => (next[at].t, next[at].flags),
                (None, Err(_)) => (made.unwrap_or_else(next_created_at), 0),
            };
            match place {
                _ if only => {
                    let start = next.partition_point(|held| held.a < a);
                    let end = start + next[start..].partition_point(|held| held.a == a);
                    next.splice(start..end, [datom]);
                }
                Ok(at) => next[at] = datom,
                Err(_) => more.push((datom, timed)),
            }
        }
        more.sort_by(|(x, _), (y, _)| order(x, y));
        // Said twice: the later one stays, with the time it carries.
        more.dedup_by(|(later, timed), (earlier, _)| {
            let same = order(later, earlier).is_eq();
            if same {
                std::mem::swap(&mut later.v, &mut earlier.v);
                if *timed {
                    (earlier.t, earlier.flags) = (later.t, later.flags);
                }
            }
            same
        });
        if more.len() < 8 {
            for (datom, _) in more {
                let at = next.partition_point(|held| order(held, &datom).is_lt());
                next.insert(at, datom);
            }
        } else {
            count_triples_read(next.len() + more.len());
            next.extend(more.into_iter().map(|(datom, _)| datom));
            // Two stretches in order: they are merged.
            next.sort_by(order);
        }
        let pass = self.pass;
        self.set_entity(id, Some(Arc::from(next)), pass);
    }

    /// Take triples off an entity, and replace it once. Whether it held any
    /// of them.
    fn take_from(&mut self, id: &Eid, mut gone: Vec<(AttrSym, SVal)>) -> bool {
        if gone.is_empty() {
            return false;
        }
        gone.sort();
        let stays = |d: &&Datom| gone.binary_search_by(|(a, v)| a.cmp(&d.a).then_with(|| v.cmp(&d.v))).is_err();
        let Some(held) = self.entity(id) else { return false };
        count_triples_read(held.len());
        let next: Vec<Datom> = held.iter().filter(stays).cloned().collect();
        if next.len() == held.len() {
            return false;
        }
        let pass = self.pass;
        self.set_entity(id, Some(Arc::from(next)), pass);
        true
    }

    fn encode_time(&mut self, t: RawT<'_>) -> (i64, u32) {
        match t {
            RawT::None => (next_created_at(), 0),
            RawT::Int(i) => (i, 0),
            RawT::Value(Value::Int(i)) => (*i, 0),
            RawT::Value(other) => {
                self.odd_times.push(other.clone());
                ((self.odd_times.len() - 1) as i64, TIME_IS_ODD)
            }
        }
    }

    /// Whether an arriving time is the one the held triple has. A triple that
    /// arrives with no time keeps the time it has.
    fn time_is(&self, datom: &Datom, t: RawT<'_>) -> bool {
        match t {
            RawT::None => true,
            RawT::Int(i) => datom.time() == Some(i),
            RawT::Value(Value::Int(i)) => datom.time() == Some(*i),
            RawT::Value(other) => datom.time().is_none() && strict_eq(&self.odd_times[datom.t as usize], other),
        }
    }

    // -----------------------------------------------------------------------
    // A server result
    // -----------------------------------------------------------------------

    /// Make the store hold exactly `source`'s triples: what
    /// `store::create_store` would build from them, reached by changing only
    /// what differs from what is held.
    ///
    /// A triple shorter than three parts or of an attribute the catalog does
    /// not know is skipped. Two triples with the same entity, attribute and
    /// value are one triple with the later one's time.
    ///
    /// The pending layer must be off ([`Self::drop_pending`]): the server's
    /// result is compared with the server's last result.
    pub fn apply_result<S: TripleSource + ?Sized>(&mut self, attrs: &AttrsStore, source: &S) -> ApplyStats {
        debug_assert!(!self.has_pending(), "drop the pending layer before applying a server result");
        self.pass = self.pass.wrapping_add(1);
        let mut pass = Pass {
            number: self.pass,
            held_before: self.entities.len(),
            held_seen: 0,
            partly: std::mem::take(&mut self.partly),
            gathered: HashMap::new(),
            stats: ApplyStats::default(),
            scratch: String::new(),
            building: Vec::new(),
            nothing: Arc::from(Vec::new()),
        };
        // A store that holds nothing takes every entity of the result as
        // new: room for some of them is made once. (An entity is rarely
        // fewer than a handful of triples, and room that is not needed
        // would stay taken, so this asks for less than it expects.)
        if self.entities.is_empty() {
            let expected = source.triples() / 16;
            self.entities.reserve(expected);
            if let Some(recording) = &mut self.recording {
                recording.reserve(expected);
            }
        }
        // Per attribute number: whether the catalog knows it (asked once).
        let mut known: Vec<Option<bool>> = vec![None; self.attr_ids.len()];
        let mut run: Vec<Arriving<'_>> = Vec::new();
        let mut run_of: Option<RawE<'_>> = None;

        source.for_each(|triple: RawTriple<'_>| {
            let sym = match self.attr_syms.get(triple.a) {
                Some(sym) => {
                    let sym = *sym;
                    let slot = &mut known[sym as usize];
                    if slot.is_none() {
                        *slot = Some(attrs.get_attr(triple.a).is_some());
                        self.attr_is_stated[sym as usize] |= *slot == Some(true);
                    }
                    if *slot != Some(true) {
                        return;
                    }
                    sym
                }
                None => {
                    let Some(attr) = attrs.get_attr(triple.a) else { return };
                    let sym = self.stated_attr(triple.a, attr.is_ref());
                    known.push(Some(true));
                    sym
                }
            };
            pass.stats.triples += 1;
            if !run_of.as_ref().is_some_and(|e| e.same(&triple.e)) {
                if let Some(e) = run_of.take() {
                    self.reconcile(e, &mut run, &mut pass);
                }
                run_of = Some(triple.e);
            }
            run.push(Arriving {
                a: sym,
                v: triple.v,
                t: triple.t,
            });
        });
        if let Some(e) = run_of.take() {
            self.reconcile(e, &mut run, &mut pass);
        }

        // An entity whose triples arrived in several runs: what did not
        // arrive in any of them is no longer in the result.
        let number = pass.number;
        for (id, arrived) in pass.partly.drain() {
            let Some(held) = self.entity(&id).cloned() else { continue };
            if arrived.count_ones() as usize == held.len() {
                pass.stats.entities_unchanged += 1;
                continue;
            }
            let kept: Vec<Datom> = held
                .iter()
                .enumerate()
                .filter(|(i, _)| arrived & (1 << i) != 0)
                .map(|(_, d)| d.clone())
                .collect();
            pass.stats.entities_changed += 1;
            self.set_entity(&id, Some(Arc::from(kept)), number);
        }
        for (id, Gathered { held, mut arrived, counted }) in pass.gathered.drain() {
            count_triples_read(arrived.len() + held.len());
            put_in_order(&mut arrived);
            let same = is_as_held(&arrived, &held);
            match (counted, same) {
                (true, _) => {}
                (false, true) => pass.stats.entities_unchanged += 1,
                (false, false) => pass.stats.entities_changed += 1,
            }
            if !same {
                self.set_entity(&id, Some(Arc::from(arrived)), number);
            }
        }
        // Whatever the result did not name at all is no longer in it.
        if pass.held_seen != pass.held_before {
            let gone: Vec<Eid> = self
                .entities
                .iter()
                .filter(|(_, slot)| slot.seen != number)
                .map(|(id, _)| id.clone())
                .collect();
            pass.stats.entities_removed = gone.len();
            for id in gone {
                self.set_entity(&id, None, number);
            }
        }
        // The working table is kept, empty, for the next result.
        self.partly = pass.partly;
        pass.stats
    }

    /// [`Self::apply_result`], and what it changed as a [`CompactDiff`]: the
    /// entities the result no longer names and the entities it names anew or
    /// differently. A result restated with one entity changed gives a diff of
    /// one entity; restated unchanged, an empty one.
    pub fn apply_result_with_diff<S: TripleSource + ?Sized>(
        &mut self,
        attrs: &AttrsStore,
        source: &S,
    ) -> (ApplyStats, CompactDiff) {
        self.recording = Some(HashMap::new());
        let stats = self.apply_result(attrs, source);
        (stats, self.take_diff())
    }

    /// [`Self::apply_delta`], and what it changed as a [`CompactDiff`].
    pub fn apply_delta_with_diff(&mut self, attrs: &AttrsStore, delta: &TriplesDelta) -> (ApplyStats, CompactDiff) {
        self.recording = Some(HashMap::new());
        let stats = self.apply_delta(attrs, delta);
        (stats, self.take_diff())
    }

    /// End the recording `apply_*_with_diff` began: each touched entity is
    /// compared with what it was, and named only if it differs.
    fn take_diff(&mut self) -> CompactDiff {
        let touched = self.recording.take().unwrap_or_default();
        let mut diff = self.diff_of_nothing();
        // Nearly every touched entity is one that changed.
        diff.upserted.reserve(touched.len());
        diff.before.reserve(touched.len());
        for (id, before) in touched {
            match (before, self.entity(&id)) {
                (Some(before), None) => {
                    diff.removed.push(id);
                    diff.gone.push(before);
                }
                (None, None) => {}
                (Some(before), Some(now)) if Arc::ptr_eq(&before, now) => {}
                (before, Some(now)) => {
                    diff.upserted.push((id, now.clone()));
                    diff.before.push(before);
                }
            }
        }
        diff
    }

    fn diff_of_nothing(&self) -> CompactDiff {
        CompactDiff {
            removed: Vec::new(),
            gone: Vec::new(),
            upserted: Vec::new(),
            before: Vec::new(),
            attr_ids: self.attr_ids.clone(),
            // Empty unless a triple arrived with a time that is no integer.
            odd_times: self.odd_times.clone(),
        }
    }

    /// The whole confirmed base as a diff from nothing: every entity, new.
    /// What a copy kept elsewhere is first written from, or written again
    /// from when it can no longer be trusted to be equal. Pending writes may
    /// be on: they are no part of it.
    pub fn whole(&self) -> CompactDiff {
        if let Some(base) = &self.base_snapshot {
            return base.whole();
        }
        if self.has_pending() {
            // One a write deleted is held no longer, and was stated.
            let gone = self.touched.keys().filter(|id| !self.entities.contains_key(*id));
            return self.restated(self.entities.keys().chain(gone));
        }
        let mut diff = self.diff_of_nothing();
        diff.upserted = self.entities().map(|(id, datoms)| (id.clone(), datoms.clone())).collect();
        diff
    }

    /// Those of these entities that the confirmed base holds, as a diff that
    /// says them all again. Pending writes may be on: they are no part of it.
    pub fn restated<'a>(&self, ids: impl IntoIterator<Item = &'a Eid>) -> CompactDiff {
        if let Some(base) = &self.base_snapshot {
            return base.restated(ids);
        }
        let mut diff = self.diff_of_nothing();
        let held = |id: &Eid| self.confirmed(id).map(|(_, datoms)| (id.clone(), datoms.clone()));
        diff.upserted = ids.into_iter().filter_map(held).collect();
        diff
    }

    /// Begin reading entities into this store from a copy of a confirmed
    /// base kept elsewhere ([`EntityLoader`]). The store should be new: an
    /// entity read replaces one held.
    ///
    /// The pending layer must be off ([`Self::drop_pending`]).
    pub fn load_entities<'a>(&'a mut self, attrs: &'a AttrsStore) -> EntityLoader<'a> {
        debug_assert!(!self.has_pending(), "drop the pending layer before loading a confirmed base");
        EntityLoader {
            store: self,
            attrs,
            open: Vec::new(),
        }
    }

    /// Bring one entity in step with a run of its arriving triples.
    ///
    /// An entity's triples usually arrive together, in one run, and the run
    /// is compared with what is held ([`Self::restates`]). When they arrive
    /// in several runs (a nested query names a parent in its own node and
    /// again beside each child), the entity is marked run by run
    /// (`Pass::partly`) and settled at the end. Either way an entity the
    /// result restates as held is never rebuilt.
    ///
    /// One that is new or changed is settled by its first run. If more runs
    /// name it, or it has more triples than a mask has bits, its runs are
    /// gathered (`Pass::gathered`) and it is put together once, at the end:
    /// a parent of thousands is not built again beside each child.
    fn reconcile(&mut self, e: RawE<'_>, run: &mut Vec<Arriving<'_>>, pass: &mut Pass) {
        if run.is_empty() {
            return;
        }
        // Find the entity without building its id.
        let found = match e {
            RawE::Str(text) => self.entities.get_key_value_mut(&EidRef::of(text)),
            RawE::Value(value) => self.entities.get_key_value_mut(&Eid::from_value(value)),
        };
        let Some((id, slot)) = found else {
            pass.stats.entities_added += 1;
            let id = match e {
                RawE::Str(text) => Eid::of(text),
                RawE::Value(value) => Eid::from_value(value),
            };
            let nothing = pass.nothing.clone();
            return self.build_from(&id, &nothing, &nothing, run, pass);
        };
        let first = slot.seen != pass.number;
        if first {
            slot.seen = pass.number;
            pass.held_seen += 1;
            if Self::restates(&self.odd_times, &slot.datoms, run) {
                pass.stats.entities_unchanged += 1;
                run.clear();
                return;
            }
        }
        // The held triples that have arrived so far, as a mask. `None` once
        // the entity is settled: it changed earlier in this result.
        let so_far = if first { Some(0) } else { pass.partly.get(id).copied() };
        if let Some(mask) = so_far.and_then(|so_far| Self::arrived(&self.odd_times, &slot.datoms, run, so_far)) {
            // Every triple of this run is held as it arrived: mark them.
            match pass.partly.get_mut(id) {
                Some(marked) => *marked = mask,
                None => {
                    pass.partly.insert(id.clone(), mask);
                }
            }
            run.clear();
            return;
        }
        let (id, held) = (id.clone(), slot.datoms.clone());
        // The entity differs from what is held. What it is before this run:
        // the held triples that had arrived, and no others,
        if let Some(marked) = pass.partly.remove(&id) {
            pass.stats.entities_changed += 1;
            let start: Vec<Datom> = held
                .iter()
                .enumerate()
                .filter(|(i, _)| marked & (1 << i) != 0)
                .map(|(_, d)| d.clone())
                .collect();
            return self.build_from(&id, &start, &held, run, pass);
        }
        // nothing, when this is its first run,
        if first && held.len() <= MARKED {
            pass.stats.entities_changed += 1;
            return self.build_from(&id, &[], &held, run, pass);
        }
        // or what the runs before this one made it.
        let mut gathered = match pass.gathered.remove(&id) {
            Some(gathered) => gathered,
            None if first => Gathered { held, arrived: Vec::new(), counted: false },
            None if self.holds_all(&held, run, &mut pass.scratch) => {
                run.clear();
                return;
            }
            None => Gathered { arrived: held.to_vec(), held, counted: true },
        };
        self.keep(&gathered.held, run, &mut gathered.arrived, pass);
        pass.gathered.insert(id, gathered);
    }

    /// Replace an entity with `start` plus a run's triples. A value found in
    /// `reuse` (what the entity held) is shared, not built.
    fn build_from(&mut self, id: &Eid, start: &[Datom], reuse: &[Datom], run: &mut Vec<Arriving<'_>>, pass: &mut Pass) {
        // Put in order in the pass's working room, then moved into the
        // entity's slice: the one allocation an entity costs.
        let mut next = std::mem::take(&mut pass.building);
        next.extend(start.iter().cloned());
        self.keep(reuse, run, &mut next, pass);
        put_in_order(&mut next);
        let datoms: Datoms = next.drain(..).collect();
        pass.building = next;
        self.set_entity(id, Some(datoms), pass.number);
    }

    /// The triples of a run as the store keeps them, put behind `next`'s. A
    /// value found in `reuse` is shared, not built.
    fn keep(&mut self, reuse: &[Datom], run: &mut Vec<Arriving<'_>>, next: &mut Vec<Datom>, pass: &mut Pass) {
        next.reserve(run.len());
        for Arriving { a, v, t } in run.drain(..) {
            let same = find_as_held(reuse, a, v, &mut pass.scratch);
            let v = match same {
                Some(d) => d.v.clone(),
                None => {
                    pass.stats.values_built += 1;
                    v.build(&mut pass.scratch)
                }
            };
            let (t, flags) = match (t, same) {
                (RawT::None, Some(d)) => (d.t, d.flags),
                (t, Some(d)) if self.time_is(d, t) => (d.t, d.flags),
                (t, _) => self.encode_time(t),
            };
            next.push(Datom { v, t, a, flags });
        }
    }

    /// Whether every triple of a run is held as it arrived.
    fn holds_all(&self, held: &[Datom], run: &[Arriving<'_>], scratch: &mut String) -> bool {
        run.iter()
            .all(|arriving| find_as_held(held, arriving.a, arriving.v, scratch).is_some_and(|d| self.time_is(d, arriving.t)))
    }

    /// Whether a run is exactly the held triples: each arriving triple is a
    /// held one, and every held one arrived.
    fn restates(odd_times: &[Value], held: &[Datom], run: &[Arriving<'_>]) -> bool {
        run.len() == held.len()
            && Self::arrived(odd_times, held, run, 0).is_some_and(|mask| mask.count_ones() as usize == held.len())
    }

    /// The held triples that have arrived, as a mask: `so_far` with each of
    /// `run`'s triples marked. `None` when a triple of the run is not held
    /// as it arrived (the entity changed), or the entity holds more triples
    /// than a mask has bits.
    fn arrived(odd_times: &[Value], held: &[Datom], run: &[Arriving<'_>], so_far: u64) -> Option<u64> {
        if held.len() > MARKED {
            return None;
        }
        let mut mask = so_far;
        for arriving in run {
            let at = held.iter().position(|d| {
                d.a == arriving.a
                    && match arriving.t {
                        RawT::None => true,
                        RawT::Int(t) => d.time() == Some(t),
                        RawT::Value(Value::Int(t)) => d.time() == Some(*t),
                        RawT::Value(other) => d.time().is_none() && strict_eq(&odd_times[d.t as usize], other),
                    }
                    && arriving.v.is(&d.v)
            })?;
            mask |= 1 << at;
        }
        Some(mask)
    }

    // -----------------------------------------------------------------------
    // A server delta
    // -----------------------------------------------------------------------

    /// Patch the confirmed base with the triples that came and went since
    /// the server's last result: entities removed whole, then triples
    /// removed, then triples added (the TypeScript client's
    /// `applyTriplesDelta`). An added value of an attribute that holds one
    /// value per entity replaces the value held.
    ///
    /// Its cost follows the delta, not the store.
    ///
    /// The delta is the one [`TriplesDelta`] of this crate
    /// ([`crate::delta`]), the same value the reference store takes through
    /// `delta::apply_triples_delta`. Whether it is for the version this store
    /// holds (`base_version`) is the caller's to check: a store does not know
    /// its version.
    ///
    /// The pending layer must be off ([`Self::drop_pending`]).
    pub fn apply_delta(&mut self, attrs: &AttrsStore, delta: &TriplesDelta) -> ApplyStats {
        debug_assert!(!self.has_pending(), "drop the pending layer before applying a server delta");
        let pass = self.pass;
        let mut stats = ApplyStats::default();
        // Whether each touched entity was held before the delta.
        let mut touched: HashMap<Eid, bool> = HashMap::new();

        for id in &delta.removed_entities {
            let id = Eid::from_value(id);
            let was_held = self.has_entity(&id);
            touched.entry(id.clone()).or_insert(was_held);
            self.set_entity(&id, None, pass);
        }

        // The triples of one entity usually arrive together: they are
        // gathered and the entity is replaced once.
        let mut gone: Vec<(AttrSym, SVal)> = Vec::new();
        let mut removed = delta.removed.iter().filter(|triple| triple.len() >= 3).peekable();
        while let Some(triple) = removed.next() {
            if let Some(sym) = triple[1].as_str().and_then(|a| attrs.get_attr(a)).and_then(|a| self.attr_sym(&a.id)) {
                gone.push((sym, SVal::from_value(&triple[2])));
            }
            if removed.peek().is_some_and(|next| next[0] == triple[0]) {
                continue;
            }
            let id = Eid::from_value(&triple[0]);
            if self.take_from(&id, std::mem::take(&mut gone)) {
                touched.entry(id).or_insert(true);
            }
        }

        let mut adds: Vec<Add> = Vec::new();
        let mut added = delta.added.iter().filter(|triple| triple.len() >= 3).peekable();
        while let Some(triple) = added.next() {
            if let Some(attr) = triple[1].as_str().and_then(|a| attrs.get_attr(a)) {
                stats.triples += 1;
                stats.values_built += 1;
                adds.push(Add {
                    a: self.stated_attr(&attr.id, attr.is_ref()),
                    only: attr.has_ea(),
                    v: SVal::from_value(&triple[2]),
                    time: triple.get(3).map(|t| self.encode_time(RawT::Value(t))),
                    made: None,
                });
            }
            if adds.is_empty() || added.peek().is_some_and(|next| next[0] == triple[0]) {
                continue;
            }
            let id = Eid::from_value(&triple[0]);
            let was_held = self.has_entity(&id);
            touched.entry(id.clone()).or_insert(was_held);
            self.add_to(&id, std::mem::take(&mut adds));
        }

        for (id, was_held) in touched {
            match (was_held, self.has_entity(&id)) {
                (true, true) => stats.entities_changed += 1,
                (false, true) => stats.entities_added += 1,
                (true, false) => stats.entities_removed += 1,
                (false, false) => {}
            }
        }
        stats
    }

    // -----------------------------------------------------------------------
    // Rows of another answer
    // -----------------------------------------------------------------------

    /// Have the base hold some entities as another answer states them.
    ///
    /// ```text
    ///   the base    1  2  3        `rows` 2 and 4, `leaving` 3
    ///   `said`         2'    4  5
    ///   after       1  2'    4
    /// ```
    ///
    /// Each of `rows` takes the place of what is held of it, whole; one that
    /// `said` is silent about is no longer held. Every other entity stays as
    /// it is, whatever `said` states of it.
    ///
    /// Returns what that changed. A row held as it is stated, times and all,
    /// is not named: to join what is held already changes nothing.
    ///
    /// `said` is a diff of a store that holds the other answer, with all it
    /// states of an entity ([`Self::whole`]). The pending layer must be off
    /// ([`Self::drop_pending`]).
    pub fn join(
        &mut self,
        attrs: &AttrsStore,
        said: &CompactDiff,
        rows: &HashSet<Eid>,
        leaving: &HashSet<Eid>,
    ) -> CompactDiff {
        debug_assert!(!self.has_pending(), "drop the pending layer before joining another answer's rows");
        self.recording = Some(HashMap::new());
        let pass = self.pass;
        let mut silent: HashSet<&Eid> = rows.iter().collect();
        for (id, facts) in said.upserted.iter().filter(|(id, _)| rows.contains(id)) {
            silent.remove(id);
            let held = self.entity(id).cloned();
            let held = held.as_deref().unwrap_or(&[]);
            let mut now: Vec<Datom> = Vec::with_capacity(facts.len());
            for fact in facts.iter() {
                let Some(attr) = attrs.get_attr(said.attr_id(fact)) else { continue };
                let mut fact = Datom { a: self.stated_attr(&attr.id, attr.is_ref()), ..fact.clone() };
                if let Some(odd) = fact.time().is_none().then(|| &said.odd_times[fact.t as usize]) {
                    // Its time stands in the other store's list: the place in
                    // this one's, if it is held.
                    let same = held.iter().find(|held| order(held, &fact).is_eq());
                    (fact.t, fact.flags) = match same {
                        Some(held) if self.time_is(held, RawT::Value(odd)) => (held.t, held.flags),
                        _ => self.encode_time(RawT::Value(odd)),
                    };
                }
                now.push(fact);
            }
            count_triples_read(held.len() + now.len());
            put_in_order(&mut now);
            if !is_as_held(&now, held) {
                self.set_entity(id, Some(Arc::from(now)), pass);
            }
        }
        for id in silent.into_iter().chain(leaving.difference(rows)) {
            self.set_entity(id, None, pass);
        }
        self.take_diff()
    }

    // -----------------------------------------------------------------------
    // What changed since an answer was last in step
    // -----------------------------------------------------------------------

    /// From here, note each entity that changes (by a server result, a
    /// delta, or a pending write put on or taken off), as it is now. A
    /// query's kept answer is brought in step from those entities alone
    /// ([`super::query::IncrementalQuery`]), at the cost of what changed.
    ///
    /// Noting costs one lookup for an entity that changes, and stops by
    /// itself past [`adaptive_change_cap`] entities.
    pub fn watch_changes(&mut self) {
        self.changes = Some(Changes::default());
    }

    /// Stop noting changes: no answer is kept for this store.
    pub fn unwatch_changes(&mut self) {
        self.changes = None;
    }

    /// The entities that changed since the last call (or since
    /// [`Self::watch_changes`]), each with its triples as they were then
    /// (`None`: it had none). An entity that changed and changed back is
    /// named too; its triples now say so.
    ///
    /// `None` when nothing was being noted, when more entities changed than
    /// [`adaptive_change_cap`] allows, or when the store was rebuilt: the caller reads the
    /// store whole and calls [`Self::watch_changes`] again.
    pub fn take_changes(&mut self) -> Option<Vec<(Eid, Option<Datoms>)>> {
        let changes = self.changes.as_mut()?;
        if changes.lost {
            return None;
        }
        Some(changes.before.drain().collect())
    }

    // -----------------------------------------------------------------------
    // The pending layer
    // -----------------------------------------------------------------------

    /// Put the pending layer on: from here, every entity a write touches is
    /// remembered as it was, so that [`Self::drop_pending`] can put it back.
    /// Calling it again while the layer is on changes nothing.
    ///
    /// All writes that follow are remembered as one. To take them off one at
    /// a time, give each its own name with [`Self::begin_write`].
    pub fn begin_pending(&mut self) {
        if self.layers.is_empty() {
            self.begin_write(0);
        }
    }

    /// Start one pending write, named `key`: what follows, until the next
    /// `begin_write`, is remembered as that write and can be taken off by
    /// name ([`Self::remove_write`]) without touching the others.
    pub fn begin_write(&mut self, key: u64) {
        self.layers.push(Layer {
            key,
            ..Layer::default()
        });
    }

    /// Whether local writes sit on top of the confirmed base.
    pub fn has_pending(&self) -> bool {
        !self.layers.is_empty()
    }

    /// Lay facts of an entity beneath the write that was begun last, before
    /// any of its steps is applied: what is known of it from elsewhere, when
    /// the confirmed base holds nothing of it.
    ///
    /// ```text
    ///   the base             1       3
    ///   beneath the write        2        all that is known of it
    ///   the write                2.owner  lands on that, as it does on a held one
    /// ```
    ///
    /// They are no part of the base ([`Self::confirmed`]), and come off with
    /// the write. With no facts it is said that none are known, so that this
    /// is not asked of a later write again ([`Self::is_laid_beneath`]).
    pub fn lay_beneath<'a>(&mut self, id: &Eid, facts: impl IntoIterator<Item = (&'a InstantDBAttr, SVal, i64)>) {
        debug_assert!(self.has_pending(), "facts lie beneath a write");
        let Some(key) = self.layers.last().map(|layer| layer.key) else { return };
        let was = self.entity(id).cloned();
        self.record(id, &was);
        self.beneath.insert(id.clone(), key);
        let mut adds = Vec::new();
        for (attr, v, time) in facts {
            adds.push(Add {
                a: self.intern_attr(&attr.id, attr.is_ref()),
                only: attr.has_ea(),
                v,
                time: Some((time, 0)),
                made: None,
            });
        }
        self.add_to(id, adds);
    }

    /// Whether a pending write was put on over facts of the entity
    /// ([`Self::lay_beneath`]), or over the word that none are known.
    pub fn is_laid_beneath(&self, id: &Eid) -> bool {
        self.beneath.contains_key(id)
    }

    /// How many pending writes changed the entity, or had it laid beneath.
    pub fn pending_on(&self, id: &Eid) -> usize {
        self.touched.get(id).map_or(0, |writes| *writes as usize)
    }

    /// How many entities the pending writes have changed.
    pub fn pending_entities(&self) -> usize {
        self.touched.len()
    }

    /// The names of the pending writes, oldest first.
    pub fn pending_writes(&self) -> impl Iterator<Item = u64> + '_ {
        self.layers.iter().map(|layer| layer.key)
    }

    /// Take every pending write off: the store holds the confirmed base
    /// again. Costs what the writes touched.
    pub fn drop_pending(&mut self) {
        if let Some(base) = self.base_snapshot.take() {
            let (ci, udo) = (self.cardinality_inference, self.use_date_objects);
            // The whole store is replaced: which entities that changed is
            // not known.
            let changes = self.changes.take().map(|_| Changes::lost());
            *self = *base;
            self.cardinality_inference = ci;
            self.use_date_objects = udo;
            self.changes = changes;
            return;
        }
        while let Some(layer) = self.layers.pop() {
            self.put_back(layer);
        }
    }

    /// Take one pending write off, by name. Costs what that write touched,
    /// whatever else is pending.
    ///
    /// Returns the names of later writes that had to come off with it,
    /// oldest first, for the caller to put on again: those that changed an
    /// entity this write changed, or that read the store to decide what to
    /// do, and every write after the first such one. Empty when the write
    /// stood alone, which is the usual case: each write its own rows.
    pub fn remove_write(&mut self, key: u64) -> Vec<u64> {
        let Some(at) = self.layers.iter().position(|layer| layer.key == key) else {
            return Vec::new();
        };
        if self.base_snapshot.is_some() {
            let others: Vec<u64> = self.pending_writes().filter(|k| *k != key).collect();
            self.drop_pending();
            return others;
        }
        // The first later write that cannot stay as it is.
        let entangled = {
            let removed = &self.layers[at];
            // No other write recorded any of its entities: nothing to check.
            let alone = removed.entities.keys().all(|id| self.touched.get(id) == Some(&1));
            self.layers[at + 1..].iter().position(|later| {
                later.reads_the_store || (!alone && later.entities.keys().any(|id| removed.entities.contains_key(id)))
            })
        };
        match entangled {
            None => {
                let layer = self.layers.remove(at);
                self.put_back(layer);
                Vec::new()
            }
            Some(first) => {
                // Unwind from the top down to the write, newest first.
                let again: Vec<u64> = self.layers[at + 1 + first..].iter().map(|layer| layer.key).collect();
                while self.layers.len() > at + 1 + first {
                    if let Some(layer) = self.layers.pop() {
                        self.put_back(layer);
                    }
                }
                // What is left above the write stood clear of it.
                let layer = self.layers.remove(at);
                self.put_back(layer);
                again
            }
        }
    }

    /// Put back what one write's record holds. The write must be the newest
    /// to have changed each of those entities.
    fn put_back(&mut self, layer: Layer) {
        let pass = self.pass;
        for (id, datoms) in layer.entities {
            if self.beneath.get(&id) == Some(&layer.key) {
                self.beneath.remove(&id);
            }
            self.put_entity(&id, datoms, pass);
            if let Some(count) = self.touched.get_mut(&id) {
                *count -= 1;
                if *count == 0 {
                    self.touched.remove(&id);
                }
            }
        }
    }

    /// Note that the write being applied read the store to decide what to do.
    fn note_read(&mut self) {
        if let Some(layer) = self.layers.last_mut() {
            layer.reads_the_store = true;
        }
    }

    // -----------------------------------------------------------------------
    // Transaction steps
    // -----------------------------------------------------------------------

    /// The entity whose `attr` has the value `v` (a lookup reference). The
    /// attribute should be unique; when several entities hold the value, the
    /// one whose id sorts first is the answer, so that the same store always
    /// gives the same one.
    fn find_by_attr_value(&self, attr: &Value, v: &Value) -> Option<Eid> {
        let sym = self.attr_sym(attr.as_str()?)?;
        self.entities()
            .filter(|(_, datoms)| Self::values_of(datoms, sym).iter().any(|d| d.v.eq_value(v)))
            .map(|(id, _)| id)
            .min_by(|a, b| a.cmp_text(b))
            .cloned()
    }

    fn attr_has_triples(&self, attr: &Value) -> bool {
        let Some(sym) = attr.as_str().and_then(|a| self.attr_sym(a)) else {
            return false;
        };
        self.entities().any(|(_, datoms)| !Self::values_of(datoms, sym).is_empty())
    }

    /// A triple with its lookup references resolved: the entity, and the
    /// value when it too names an entity by lookup. `None` when a lookup
    /// finds nothing.
    fn resolve(&self, raw: &[Value]) -> Option<(Eid, Option<Value>)> {
        let first = raw.first()?;
        let id = match first.as_array() {
            Some(lookup) => {
                if lookup.len() < 2 {
                    return None;
                }
                self.find_by_attr_value(&lookup[0], &lookup[1])?
            }
            None => {
                if first.is_null() {
                    return None;
                }
                Eid::from_value(first)
            }
        };
        if let Some(lookup) = raw.get(2).and_then(Value::as_array) {
            if lookup.len() == 2 && self.attr_has_triples(&lookup[0]) {
                let target = self.find_by_attr_value(&lookup[0], &lookup[1])?;
                return Some((id, Some(target.to_value())));
            }
        }
        Some((id, None))
    }

    /// `store::add_triple`: add a triple, replacing the attribute's value
    /// when the attribute holds one value per entity.
    pub fn add_triple(&mut self, attrs: &AttrsStore, raw: &[Value]) {
        self.add_one(attrs, raw, None);
    }

    fn add_one(&mut self, attrs: &AttrsStore, raw: &[Value], made: Option<i64>) {
        let Some((id, resolved_value)) = self.resolve(raw) else { return };
        if raw.len() < 3 {
            return;
        }
        let Some(attr) = raw[1].as_str().and_then(|a| attrs.get_attr(a)) else {
            return;
        };
        let add = Add {
            a: self.intern_attr(&attr.id, attr.is_ref()),
            only: attr.has_ea(),
            v: SVal::from_value(resolved_value.as_ref().unwrap_or(&raw[2])),
            time: None,
            made,
        };
        self.add_to(&id, vec![add]);
    }

    /// `store::retract_triple`.
    pub fn retract_triple(&mut self, attrs: &AttrsStore, raw: &[Value]) {
        let Some((id, resolved_value)) = self.resolve(raw) else { return };
        if raw.len() < 3 {
            return;
        }
        let Some(attr) = raw[1].as_str().and_then(|a| attrs.get_attr(a)) else {
            return;
        };
        let v = resolved_value.as_ref().unwrap_or(&raw[2]);
        let gone = self.attr_sym(&attr.id).map(|sym| (sym, SVal::from_value(v)));
        if !gone.is_some_and(|gone| self.take_from(&id, vec![gone])) {
            // Nothing to retract as the store stands: with an earlier
            // pending write taken off there might be.
            self.note_read();
        }
    }

    /// `store::merge_triple`: deep-merge a value into the one an entity
    /// holds for a data attribute. An entity with no value there is left
    /// alone.
    pub fn merge_triple(&mut self, attrs: &AttrsStore, raw: &[Value]) {
        let Some((id, resolved_value)) = self.resolve(raw) else { return };
        if raw.len() < 3 {
            return;
        }
        let Some(attr) = raw[1].as_str().and_then(|a| attrs.get_attr(a)) else {
            return;
        };
        if !attr.is_blob() {
            return;
        }
        let current = self.attr_sym(&attr.id).and_then(|sym| Self::values_of(self.entity(&id)?, sym).first().cloned());
        let Some(current) = current else {
            // Nothing to merge into as the store stands: with an earlier
            // pending write taken off there might be.
            self.note_read();
            return;
        };
        let update = resolved_value.as_ref().unwrap_or(&raw[2]);
        let merged = Add {
            a: current.a,
            only: true,
            v: SVal::from_value(&immutable_deep_merge(&current.v.to_value(), update)),
            time: Some((current.t, current.flags)),
            made: None,
        };
        self.add_to(&id, vec![merged]);
    }

    /// `store::delete_entity`: `[id]` or `[id, etype]`, with cascades.
    ///
    /// Each goes before the ones that go with it, so none of those has a
    /// link to take off it, and two that own each other go once each.
    pub fn delete_entity(&mut self, attrs: &AttrsStore, args: &[Value]) {
        let Some(lookup) = args.first() else { return };
        let mut going = vec![(lookup.clone(), args.get(1).and_then(Value::as_str).map(str::to_string))];
        while let Some((lookup, etype)) = going.pop() {
            if let Some((id, _)) = self.resolve(std::slice::from_ref(&lookup)) {
                self.delete_one(attrs, &id, etype.as_deref(), &mut going);
            }
        }
    }

    /// Delete one entity: all it is, or what it is as an `etype`. The ones
    /// that go with it are named in `with_it`.
    fn delete_one(&mut self, attrs: &AttrsStore, id: &Eid, etype: Option<&str>, with_it: &mut Vec<(Value, Option<String>)>) {
        let pass = self.pass;

        // Its own triples: all of them, or those of the named type.
        if let Some(held) = self.entity(id).cloned() {
            count_triples_read(held.len());
            let mut next: Vec<Datom> = Vec::new();
            for of_attr in held.chunk_by(|x, y| x.a == y.a) {
                let Some(attr) = attrs.get_attr(self.attr_id(of_attr[0].a)) else { continue };
                if let (Some("cascade"), Some(owned), false) =
                    (attr.on_delete_reverse.as_deref(), attr.rev_etype(), self.apart)
                {
                    with_it.extend(of_attr.iter().map(|d| (d.v.to_value(), Some(owned.to_string()))));
                }
                if etype.is_some_and(|etype| attr.fwd_etype() != etype) {
                    next.extend_from_slice(of_attr);
                }
            }
            self.set_entity(id, Some(Arc::from(next)), pass);
        }

        // The links that point at it: taken all at once, so that no holder
        // has to be looked for among the others.
        let Some(holders) = self.links.remove(id) else { return };
        let mut stay = Holders::default();
        for (sym, source) in holders.list {
            let attr = attrs.get_attr(self.attr_id(sym));
            let of_this_type = match (etype, attr) {
                (None, _) | (_, None) => true,
                (Some(etype), Some(attr)) => attr.rev_etype().map_or(true, |to| to == etype),
            };
            if let Some(attr) = attr.filter(|attr| attr.on_delete.as_deref() == Some("cascade")) {
                if attr.rev_etype().is_some_and(|to| Some(to) == etype) {
                    with_it.push((source.to_value(), Some(attr.fwd_etype().to_string())));
                }
            }
            if of_this_type {
                self.take_from(&source, vec![(sym, id.to_sval())]);
            } else {
                stay.put((sym, source));
            }
        }
        if !stay.list.is_empty() {
            self.links.insert(id.clone(), stay);
        }
    }

    /// Rebuild from the triples held, under the catalog as it is now: after
    /// an attribute was deleted or changed kind.
    fn rebuild(&mut self, attrs: &AttrsStore, keep: impl Fn(&str) -> bool) {
        let triples: Vec<Vec<Value>> = self
            .all_triples()
            .into_iter()
            .filter(|t| t[1].as_str().is_some_and(&keep))
            .collect();
        // The layers' records are of the store before the rebuild: keep the
        // confirmed base whole instead, and the writes' names.
        let base_snapshot = match self.base_snapshot.take() {
            Some(base) => Some(base),
            None if self.has_pending() => {
                let mut base = self.clone();
                base.drop_pending();
                Some(Box::new(base))
            }
            None => None,
        };
        let names: Vec<Layer> = self
            .layers
            .iter()
            .map(|layer| Layer {
                key: layer.key,
                entities: HashMap::new(),
                reads_the_store: true,
            })
            .collect();
        let mut fresh = CompactStore::new();
        fresh.apart = self.apart;
        fresh.cardinality_inference = self.cardinality_inference;
        fresh.use_date_objects = self.use_date_objects;
        fresh.apply_result(attrs, &triples);
        fresh.pass = self.pass;
        fresh.layers = names;
        fresh.beneath = std::mem::take(&mut self.beneath);
        fresh.base_snapshot = base_snapshot;
        // Every entity was built again, and attributes renumbered.
        fresh.changes = self.changes.take().map(|_| Changes::lost());
        *self = fresh;
    }

    /// `store::apply_tx_step`.
    pub fn apply_tx_step<S: Step + ?Sized>(&mut self, attrs: &mut AttrsStore, step: &S) {
        let (step, made) = (step.parts(), step.made_at());
        let Some(action) = step.first().and_then(Value::as_str) else { return };
        let args = &step[1..];
        match action {
            "add-triple" => self.add_one(attrs, args, made),
            "deep-merge-triple" => self.merge_triple(attrs, args),
            "retract-triple" => self.retract_triple(attrs, args),
            "delete-entity" => self.delete_entity(attrs, args),
            "add-attr" => apply_catalog_step(attrs, step),
            "delete-attr" => {
                if let Some(attr_id) = args.first().and_then(Value::as_str) {
                    if attrs.get_attr(attr_id).is_none() {
                        return;
                    }
                    attrs.delete_attr(attr_id);
                    self.rebuild(attrs, |a| a != attr_id);
                }
            }
            "update-attr" => {
                if let Some(partial) = args.first().and_then(attr_from_value) {
                    if attrs.get_attr(&partial.id).is_none() {
                        return;
                    }
                    attrs.update_attr(partial);
                    self.rebuild(attrs, |_| true);
                }
            }
            _ => {}
        }
    }

    /// `store::transact_in_place`: apply a list of steps. A step in `create`
    /// or `update` mode is kept or dropped by whether its entity exists
    /// before any step of the list is applied.
    ///
    /// Consecutive plain `add-triple` steps of one entity (a row written
    /// with many fields) replace the entity once, not once per field.
    pub fn transact_in_place<S: Step>(&mut self, attrs: &mut AttrsStore, steps: &[S]) {
        if steps.iter().any(|step| step_reads_the_store(step.parts())) {
            self.note_read();
        }
        let kept: Vec<&S> = steps
            .iter()
            .filter(|step| self.passes_mode(attrs, step.parts()))
            .collect();
        let mut at = 0;
        while at < kept.len() {
            let run = plain_adds_of_one_entity(&kept[at..]);
            if run > 1 {
                self.add_triples(attrs, &kept[at..at + run]);
                at += run;
            } else {
                self.apply_tx_step(attrs, kept[at]);
                at += 1;
            }
        }
    }

    /// A run of plain `add-triple` steps of one entity, applied together:
    /// what [`Self::add_triple`] would leave after each in turn.
    fn add_triples<S: Step>(&mut self, attrs: &AttrsStore, steps: &[&S]) {
        let known = steps.iter().filter_map(|step| {
            let parts = step.parts();
            Some((attrs.get_attr(parts[2].as_str()?)?, &parts[3], step.made_at()))
        });
        let adds = known
            .map(|(attr, v, made)| Add {
                a: self.intern_attr(&attr.id, attr.is_ref()),
                only: attr.has_ea(),
                v: SVal::from_value(v),
                time: None,
                made,
            })
            .collect();
        self.add_to(&Eid::from_value(&steps[0].parts()[1]), adds);
    }

    fn passes_mode(&self, attrs: &mut AttrsStore, step: &[Value]) -> bool {
        if step.len() < 5 {
            return true;
        }
        if !matches!(step[0].as_str(), Some("add-triple" | "deep-merge-triple")) {
            return true;
        }
        let mode = step[4].get("mode").and_then(Value::as_str);
        if !matches!(mode, Some("create" | "update")) {
            return true;
        }
        let eid = &step[1];
        let fwd_etype = step[2]
            .as_str()
            .and_then(|a| attrs.get_attr(a))
            .map(|attr| attr.fwd_etype().to_string());
        let pk = fwd_etype.and_then(|et| attrs.get_primary_key_attr(&et).map(|pk| pk.id.clone()));
        let exists = pk.is_some_and(|pk| self.has_triple(eid, &Value::String(pk), eid));
        match mode {
            Some("create") => !exists,
            Some("update") => exists,
            _ => true,
        }
    }
}

/// Entities on their way into a store from a copy of a confirmed base kept
/// elsewhere, one entity at a time:
///
/// ```text
///   loader.attr(id)                 the store's number for an attribute, once
///   loader.triple(a, value, time)   each triple of the entity
///   loader.entity(id)               the entity those triples are
/// ```
///
/// Values arrive built ([`SVal`]); nothing is parsed, and an entity costs the
/// one allocation of its slice of triples. Made by
/// [`CompactStore::load_entities`].
pub struct EntityLoader<'a> {
    store: &'a mut CompactStore,
    attrs: &'a AttrsStore,
    /// The triples given since the last entity.
    open: Vec<Datom>,
}

impl EntityLoader<'_> {
    /// Make room for `entities` more entities.
    pub fn reserve(&mut self, entities: usize) {
        self.store.entities.reserve(entities);
    }

    /// The store's number for the attribute `id`. `None` when the catalog
    /// does not know the attribute: its triples are left out, as they are
    /// from a server result.
    pub fn attr(&mut self, id: &str) -> Option<AttrSym> {
        let attr = self.attrs.get_attr(id)?;
        Some(self.store.stated_attr(id, attr.is_ref()))
    }

    /// One triple of the entity being read.
    pub fn triple(&mut self, a: AttrSym, v: SVal, time: SVal) {
        let (t, flags) = match time {
            SVal::Int(t) => (t, 0),
            other => self.store.encode_time(RawT::Value(&other.to_value())),
        };
        self.open.push(Datom { v, t, a, flags });
    }

    /// Forget the triples given since the last entity.
    pub fn discard(&mut self) {
        self.open.clear();
    }

    /// The entity the triples given since the last one belong to. Returns
    /// `false`, holding nothing for it, when no triple was given.
    pub fn entity(&mut self, id: Eid) -> bool {
        if self.open.is_empty() {
            return false;
        }
        put_in_order(&mut self.open);
        // Moved into the shared slice; `open` keeps its room for the next.
        let datoms: Datoms = self.open.drain(..).collect();
        let pass = self.store.pass;
        self.store.set_entity(&id, Some(datoms), pass);
        true
    }
}

/// Whether a step reads the store to decide what to do, beyond the entity it
/// writes: it names an entity or a value by lookup, deletes an entity (with
/// whatever that cascades to), or applies only if its entity exists.
fn step_reads_the_store(step: &[Value]) -> bool {
    match step.first().and_then(Value::as_str) {
        Some("delete-entity") => true,
        Some("add-triple" | "retract-triple" | "deep-merge-triple") => {
            step.get(1).is_some_and(Value::is_array)
                || step.get(3).and_then(Value::as_array).is_some_and(|v| v.len() == 2)
                || step.get(4).and_then(|opts| opts.get("mode")).is_some()
        }
        _ => false,
    }
}

/// How many steps from the start of `steps` are plain `add-triple`s of one
/// entity: its id a string, no lookup, no mode.
fn plain_adds_of_one_entity<S: Step>(steps: &[&S]) -> usize {
    fn plain(step: &[Value]) -> bool {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[1].is_string()
            && !step[3].as_array().is_some_and(|v| v.len() == 2)
    }
    let mut steps = steps.iter().map(|step| step.parts());
    let Some(first) = steps.next().filter(|step| plain(step)) else {
        return 0;
    };
    1 + steps.take_while(|step| plain(step) && step[1] == first[1]).count()
}

/// The entity a link's value points at.
fn link_target(v: &SVal) -> Eid {
    v.to_eid()
}

/// Put an entity's triples in order. Of two with the same attribute and an
/// equal value the later one stays.
fn put_in_order(datoms: &mut Vec<Datom>) {
    datoms.sort_by(order);
    datoms.dedup_by(|later, earlier| {
        let same = order(later, earlier).is_eq();
        if same {
            std::mem::swap(later, earlier);
        }
        same
    });
}

/// The held triple an arriving value restates, exactly ([`RawV::is`]).
fn find_as_held<'h>(held: &'h [Datom], a: AttrSym, v: RawV<'_>, scratch: &mut String) -> Option<&'h Datom> {
    let of_attr = CompactStore::values_of(held, a);
    if of_attr.len() <= FEW {
        count_triples_read(of_attr.len());
        return of_attr.iter().find(|d| v.is(&d.v));
    }
    let built = v.build(scratch);
    let at = of_attr.binary_search_by(|d| {
        count_triples_read(1);
        d.v.cmp(&built)
    });
    at.ok().map(|at| &of_attr[at]).filter(|d| v.is(&d.v))
}

/// Whether an entity put together anew is the one that was held, times and
/// all.
fn is_as_held(datoms: &[Datom], held: &[Datom]) -> bool {
    datoms.len() == held.len()
        && datoms.iter().zip(held).all(|(new, old)| {
            (new.a, new.t, new.flags) == (old.a, old.t, old.flags) && new.v.is_same(&old.v)
        })
}

/// The catalog's part of a transaction step: `add-attr`, `delete-attr` or
/// `update-attr` applied to `attrs` alone, any other step ignored. For a
/// caller that keeps a catalog beside a store whose own triples already
/// reflect the step.
///
/// Adding an attribute whose id the catalog already holds changes nothing,
/// so a catalog shared with others is not copied for it.
pub fn apply_catalog_step(attrs: &mut AttrsStore, step: &[Value]) {
    let Some(arg) = step.get(1) else { return };
    match step.first().and_then(Value::as_str) {
        Some("add-attr") => {
            // An attribute's id is made for one definition, so an id the
            // catalog holds is not read again: a pending write that declared
            // two hundred fields costs two hundred lookups here, not two
            // hundred definitions parsed, each time the query is computed.
            if arg.get("id").and_then(Value::as_str).is_some_and(|id| attrs.get_attr(id).is_some()) {
                return;
            }
            if let Some(attr) = attr_from_value(arg) {
                if !attrs.get_attr(&attr.id).is_some_and(|held| same_definition(held, &attr)) {
                    attrs.add_attr(attr);
                }
            }
        }
        Some("delete-attr") => {
            if let Some(id) = arg.as_str().filter(|id| attrs.get_attr(id).is_some()) {
                attrs.delete_attr(id);
            }
        }
        Some("update-attr") => {
            if let Some(partial) = attr_from_value(arg).filter(|p| attrs.get_attr(&p.id).is_some()) {
                attrs.update_attr(partial);
            }
        }
        _ => {}
    }
}

/// Whether two attributes are defined alike. Whether the server has been
/// told of one yet (`isUnsynced`) is not part of what it is.
fn same_definition(a: &InstantDBAttr, b: &InstantDBAttr) -> bool {
    a.id == b.id
        && a.value_type == b.value_type
        && a.cardinality == b.cardinality
        && a.forward_identity == b.forward_identity
        && a.reverse_identity == b.reverse_identity
        && a.unique == b.unique
        && a.index == b.index
        && a.required == b.required
        && a.primary == b.primary
        && a.inferred_types == b.inferred_types
        && a.catalog == b.catalog
        && a.on_delete == b.on_delete
        && a.on_delete_reverse == b.on_delete_reverse
        && a.checked_data_type == b.checked_data_type
        && a.indexing == b.indexing
        && a.setting_unique == b.setting_unique
}

fn attr_from_value(v: &Value) -> Option<InstantDBAttr> {
    serde_json::from_value::<InstantDBAttr>(serde_json::Value::from(v.clone())).ok()
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
