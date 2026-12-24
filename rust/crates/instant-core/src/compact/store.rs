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

use std::sync::Arc;

use hashbrown::HashMap;

use crate::attrs::{AttrsStore, InstantDBAttr};
use crate::delta::TriplesDelta;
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

/// An entity's triples, sorted by attribute and then by value.
pub type Datoms = Arc<[Datom]>;

#[derive(Clone)]
struct Slot {
    datoms: Datoms,
    /// The last [`CompactStore::apply_result`] that saw this entity.
    seen: u32,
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
    /// Entities that are new or changed, each with all its triples.
    pub upserted: Vec<(Eid, Datoms)>,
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

    /// The id of the attribute a triple is of.
    #[inline]
    pub fn attr_id(&self, datom: &Datom) -> &str {
        &self.attr_ids[datom.a as usize]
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
    /// Who links to an entity: value -> (attribute, entity), link attributes only.
    links: HashMap<Eid, Vec<(AttrSym, Eid)>>,
    /// Shared with every [`CompactDiff`] made from this store; copied only if
    /// a new attribute arrives while one of those is still held.
    attr_ids: Arc<Vec<Arc<str>>>,
    attr_syms: HashMap<Arc<str>, AttrSym>,
    /// Whether the attribute was a link when this store first met it.
    attr_is_ref: Vec<bool>,
    odd_times: Vec<Value>,
    pass: u32,
    datoms: usize,
    /// The pending writes on top of the confirmed base, oldest first.
    layers: Vec<Layer>,
    /// How many pending writes hold a record of each entity.
    touched: HashMap<Eid, u32>,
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
            odd_times: self.odd_times.clone(),
            pass: self.pass,
            datoms: self.datoms,
            layers: self.layers.clone(),
            touched: self.touched.clone(),
            base_snapshot: self.base_snapshot.clone(),
            recording: None,
            // A copy is not the store a kept answer follows.
            changes: None,
            partly: HashMap::new(),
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

impl CompactStore {
    pub fn new() -> Self {
        CompactStore {
            entities: HashMap::new(),
            links: HashMap::new(),
            attr_ids: Arc::new(Vec::new()),
            attr_syms: HashMap::new(),
            attr_is_ref: Vec::new(),
            odd_times: Vec::new(),
            pass: 0,
            datoms: 0,
            layers: Vec::new(),
            touched: HashMap::new(),
            base_snapshot: None,
            recording: None,
            changes: None,
            partly: HashMap::new(),
            cardinality_inference: None,
            use_date_objects: None,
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
            + self.links.capacity() * (size_of::<Eid>() + size_of::<Vec<(AttrSym, Eid)>>() + 1)
            + self.links.values().map(|l| l.capacity() * size_of::<(AttrSym, Eid)>()).sum::<usize>()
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

    /// The entities that link to `target`: (attribute, entity).
    pub fn links_to(&self, target: &Eid) -> &[(AttrSym, Eid)] {
        self.links.get(target).map(Vec::as_slice).unwrap_or(&[])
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
        self.attr_syms.insert(id, sym);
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
        crate::probe::count_row_set();
        let old = self.put_entity(id, new, seen);
        if let Some(layer) = self.layers.last_mut() {
            if !layer.entities.contains_key(id) {
                layer.entities.insert(id.clone(), old.clone());
                *self.touched.entry(id.clone()).or_insert(0) += 1;
            }
        }
        old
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

    /// Bring the reverse-link index in step with an entity's change.
    ///
    /// Both rows are sorted by attribute and then by value (the rule of
    /// [`Datoms`]), so their links are walked side by side, once: a link only
    /// in the old row is taken off the index, a link only in the new row is
    /// put on, a link in both is left alone. That is one comparison a link.
    /// Looking each link up in the whole other row was links times triples:
    /// 360,000 comparisons for a change that moved no link of 600.
    ///
    /// The index is left exactly as the lookups left it, order within a list
    /// included: links are taken off in the old row's order as the walk
    /// meets them, and the new ones are put on after it, in the new row's
    /// order.
    ///
    /// A pair the walk fails to match (the order calls two values equal that
    /// `==` does not, or a row that is not sorted) is taken off and put on
    /// again, which leaves the same entry in the list.
    fn relink(&mut self, id: &Eid, old: &[Datom], new: &[Datom]) {
        use std::cmp::Ordering;

        // The same row put back: nothing went and nothing came.
        if std::ptr::eq(old, new) {
            return;
        }
        let is_ref = &self.attr_is_ref;
        let mut was = old.iter().filter(|d| is_ref[d.a as usize]).peekable();
        let mut now = new.iter().filter(|d| is_ref[d.a as usize]).peekable();
        let mut came: Vec<&Datom> = Vec::new();
        loop {
            let (order, kept) = match (was.peek(), now.peek()) {
                (None, None) => break,
                (Some(_), None) => (Ordering::Less, false),
                (None, Some(_)) => (Ordering::Greater, false),
                (Some(gone), Some(come)) => {
                    crate::probe::count_link_compare();
                    let order = gone.a.cmp(&come.a).then_with(|| gone.v.cmp(&come.v));
                    (order, order == Ordering::Equal && gone.v == come.v)
                }
            };
            // The old row's link is next in order, or is the new row's.
            if order != Ordering::Greater {
                if let Some(gone) = was.next() {
                    if !kept {
                        unlink(&mut self.links, id, gone);
                    }
                }
            }
            // The new row's link is next in order, or is the old row's.
            if order != Ordering::Less {
                if let Some(come) = now.next() {
                    if !kept {
                        came.push(come);
                    }
                }
            }
        }
        for come in came {
            self.links.entry(link_target(&come.v)).or_default().push((come.a, id.clone()));
        }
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
                    }
                    if *slot != Some(true) {
                        return;
                    }
                    sym
                }
                None => {
                    let Some(attr) = attrs.get_attr(triple.a) else { return };
                    let sym = self.intern_attr(triple.a, attr.is_ref());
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
        for (id, before) in touched {
            match (before, self.entity(&id)) {
                (Some(_), None) => diff.removed.push(id),
                (None, None) => {}
                (Some(before), Some(now)) if Arc::ptr_eq(&before, now) => {}
                (_, Some(now)) => {
                    let now = now.clone();
                    diff.upserted.push((id, now));
                }
            }
        }
        diff
    }

    fn diff_of_nothing(&self) -> CompactDiff {
        CompactDiff {
            removed: Vec::new(),
            upserted: Vec::new(),
            attr_ids: self.attr_ids.clone(),
            // Empty unless a triple arrived with a time that is no integer.
            odd_times: self.odd_times.clone(),
        }
    }

    /// The whole confirmed base as a diff from nothing: every entity, new.
    /// What a copy kept elsewhere is first written from, or written again
    /// from when it can no longer be trusted to be equal.
    ///
    /// The pending layer must be off ([`Self::drop_pending`]): a local write
    /// is not part of the base.
    pub fn whole(&self) -> CompactDiff {
        debug_assert!(!self.has_pending(), "drop the pending layer before reading the confirmed base");
        let mut diff = self.diff_of_nothing();
        diff.upserted = self.entities().map(|(id, datoms)| (id.clone(), datoms.clone())).collect();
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
            let nothing = pass.nothing.clone();
            return self.build_from(e, nothing.clone(), nothing, run, pass);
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
        // The entity differs from what is held. What it is before this run:
        let reuse = slot.datoms.clone();
        let start: Datoms = match pass.partly.remove(id) {
            // the held triples that had arrived, and no others;
            Some(marked) => {
                pass.stats.entities_changed += 1;
                reuse
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| marked & (1 << i) != 0)
                    .map(|(_, d)| d.clone())
                    .collect::<Vec<Datom>>()
                    .into()
            }
            // nothing, when this is its first run;
            None if first => {
                pass.stats.entities_changed += 1;
                pass.nothing.clone()
            }
            // or what earlier runs of this result made it.
            None => reuse.clone(),
        };
        self.build_from(e, start, reuse, run, pass);
    }

    /// Replace an entity with `start` plus a run's triples. A value found in
    /// `reuse` (what the entity held) is shared, not built.
    fn build_from(&mut self, e: RawE<'_>, start: Datoms, reuse: Datoms, run: &mut Vec<Arriving<'_>>, pass: &mut Pass) {
        // A settled entity that this run adds nothing to stays as it is.
        if !start.is_empty()
            && Arc::ptr_eq(&start, &reuse)
            && run.iter().all(|arriving| {
                start
                    .iter()
                    .any(|d| d.a == arriving.a && arriving.v.is(&d.v) && self.time_is(d, arriving.t))
            })
        {
            run.clear();
            return;
        }
        // Put in order in the pass's working room, then moved into the
        // entity's slice: the one allocation an entity costs.
        let mut next = std::mem::take(&mut pass.building);
        next.clear();
        next.extend(start.iter().cloned());
        next.reserve(run.len());
        for arriving in run.drain(..) {
            let same = reuse.iter().find(|d| d.a == arriving.a && arriving.v.is(&d.v));
            let v = match same {
                Some(d) => d.v.clone(),
                None => {
                    pass.stats.values_built += 1;
                    arriving.v.build(&mut pass.scratch)
                }
            };
            let (t, flags) = match (arriving.t, same) {
                (RawT::None, Some(d)) => (d.t, d.flags),
                (t, Some(d)) if self.time_is(d, t) => (d.t, d.flags),
                (t, _) => self.encode_time(t),
            };
            upsert(
                &mut next,
                Datom {
                    v,
                    t,
                    a: arriving.a,
                    flags,
                },
            );
        }
        let id = match e {
            RawE::Str(text) => Eid::of(text),
            RawE::Value(value) => Eid::from_value(value),
        };
        next.sort_by(|x, y| x.a.cmp(&y.a).then_with(|| x.v.cmp(&y.v)));
        let datoms: Datoms = next.drain(..).collect();
        pass.building = next;
        self.set_entity(&id, Some(datoms), pass.number);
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
        if held.len() > 64 {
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
        let mut touched: Vec<(Eid, bool)> = Vec::new();
        let mut note = |store: &CompactStore, id: &Eid| {
            if !touched.iter().any(|(t, _)| t == id) {
                touched.push((id.clone(), store.has_entity(id)));
            }
        };

        for id in &delta.removed_entities {
            let id = Eid::from_value(id);
            note(self, &id);
            self.set_entity(&id, None, pass);
        }
        for triple in &delta.removed {
            if triple.len() < 3 {
                continue;
            }
            let Some(sym) = triple[1].as_str().and_then(|a| attrs.get_attr(a)).and_then(|a| self.attr_sym(&a.id)) else {
                continue;
            };
            let id = Eid::from_value(&triple[0]);
            let Some(held) = self.entity(&id).cloned() else { continue };
            if !Self::values_of(&held, sym).iter().any(|d| d.v.eq_value(&triple[2])) {
                continue;
            }
            note(self, &id);
            let next: Vec<Datom> = held
                .iter()
                .filter(|d| !(d.a == sym && d.v.eq_value(&triple[2])))
                .cloned()
                .collect();
            self.set_entity(&id, Some(Arc::from(next)), pass);
        }

        // Added triples of one entity usually arrive together: they are
        // gathered and the entity is replaced once.
        let mut open: Option<(Eid, Vec<Datom>)> = None;
        for triple in &delta.added {
            if triple.len() < 3 {
                continue;
            }
            let Some(attr) = triple[1].as_str().and_then(|a| attrs.get_attr(a)) else {
                continue;
            };
            let sym = self.intern_attr(&attr.id, attr.is_ref());
            stats.triples += 1;
            let id = Eid::from_value(&triple[0]);
            if !open.as_ref().is_some_and(|(open_id, _)| *open_id == id) {
                if let Some((open_id, datoms)) = open.take() {
                    self.set_entity(&open_id, Some(sorted(datoms)), pass);
                }
                note(self, &id);
                let held = self.entity(&id).map(|d| d.to_vec()).unwrap_or_default();
                open = Some((id, held));
            }
            let Some((_, datoms)) = open.as_mut() else { continue };
            let v = SVal::from_value(&triple[2]);
            stats.values_built += 1;
            let (t, flags) = match triple.get(3) {
                Some(Value::Int(t)) => (*t, 0),
                Some(other) => self.encode_time(RawT::Value(other)),
                None => match datoms.iter().find(|d| d.a == sym && d.v == v) {
                    Some(d) => (d.t, d.flags),
                    None => (next_created_at(), 0),
                },
            };
            if attr.has_ea() {
                datoms.retain(|d| d.a != sym);
            }
            upsert(datoms, Datom { v, t, a: sym, flags });
        }
        if let Some((open_id, datoms)) = open.take() {
            self.set_entity(&open_id, Some(sorted(datoms)), pass);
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
        let Some((id, resolved_value)) = self.resolve(raw) else { return };
        if raw.len() < 3 {
            return;
        }
        let Some(attr) = raw[1].as_str().and_then(|a| attrs.get_attr(a)) else {
            return;
        };
        let sym = self.intern_attr(&attr.id, attr.is_ref());
        let v = SVal::from_value(resolved_value.as_ref().unwrap_or(&raw[2]));
        let held = self.entity(&id).cloned();
        let held_slice: &[Datom] = held.as_deref().unwrap_or(&[]);
        // A triple already held keeps its time.
        let (t, flags) = match Self::values_of(held_slice, sym).iter().find(|d| d.v == v) {
            Some(d) => (d.t, d.flags),
            None => (next_created_at(), 0),
        };
        let mut next: Vec<Datom> = if attr.has_ea() {
            held_slice.iter().filter(|d| d.a != sym).cloned().collect()
        } else {
            held_slice.to_vec()
        };
        upsert(&mut next, Datom { v, t, a: sym, flags });
        let pass = self.pass;
        self.set_entity(&id, Some(sorted(next)), pass);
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
        let held = self.attr_sym(&attr.id).and_then(|sym| {
            let held = self.entity(&id)?;
            Self::values_of(held, sym)
                .iter()
                .any(|d| d.v.eq_value(v))
                .then(|| (sym, held.clone()))
        });
        let Some((sym, held)) = held else {
            // Nothing to retract as the store stands: with an earlier
            // pending write taken off there might be.
            self.note_read();
            return;
        };
        let next: Vec<Datom> = held
            .iter()
            .filter(|d| !(d.a == sym && d.v.eq_value(v)))
            .cloned()
            .collect();
        let pass = self.pass;
        self.set_entity(&id, Some(Arc::from(next)), pass);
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
        let held = self.attr_sym(&attr.id).and_then(|sym| {
            let held = self.entity(&id)?;
            let current = Self::values_of(held, sym).first()?.clone();
            Some((sym, held.clone(), current))
        });
        let Some((sym, held, current)) = held else {
            // Nothing to merge into as the store stands: with an earlier
            // pending write taken off there might be.
            self.note_read();
            return;
        };
        let update = resolved_value.as_ref().unwrap_or(&raw[2]);
        let merged = immutable_deep_merge(&current.v.to_value(), update);
        let datom = Datom {
            v: SVal::from_value(&merged),
            t: current.t,
            a: sym,
            flags: current.flags,
        };
        let mut next: Vec<Datom> = held.iter().filter(|d| d.a != sym).cloned().collect();
        next.push(datom);
        let pass = self.pass;
        self.set_entity(&id, Some(sorted(next)), pass);
    }

    /// `store::delete_entity`: `[id]` or `[id, etype]`, with cascades.
    pub fn delete_entity(&mut self, attrs: &AttrsStore, args: &[Value]) {
        let Some(lookup) = args.first() else { return };
        let etype = args.get(1).and_then(Value::as_str);
        let Some((id, _)) = self.resolve(std::slice::from_ref(lookup)) else { return };
        let pass = self.pass;

        // The entities this one owns: deleted with it, before it.
        let mut owned: Vec<(Value, String)> = Vec::new();
        if let Some(held) = self.entity(&id) {
            for d in held.iter() {
                let Some(attr) = attrs.get_attr(self.attr_id(d.a)) else { continue };
                if attr.on_delete_reverse.as_deref() == Some("cascade") {
                    if let Some(rev_etype) = attr.rev_etype() {
                        owned.push((d.v.to_value(), rev_etype.to_string()));
                    }
                }
            }
        }
        for (target, target_etype) in owned {
            self.delete_entity(attrs, &[target, Value::String(target_etype)]);
        }

        // Its own triples: all of them, or those of the named type.
        if let Some(held) = self.entity(&id).cloned() {
            let next: Vec<Datom> = held
                .iter()
                .filter(|d| match (etype, attrs.get_attr(self.attr_id(d.a))) {
                    (None, _) | (_, None) => false,
                    (Some(et), Some(attr)) => attr.fwd_etype() != et,
                })
                .cloned()
                .collect();
            self.set_entity(&id, Some(Arc::from(next)), pass);
        }

        // The links that point at it.
        let pointing: Vec<(AttrSym, Eid)> = self.links_to(&id).to_vec();
        let mut owners: Vec<(Value, String)> = Vec::new();
        let target = id.to_sval();
        for (sym, source) in pointing {
            let attr = attrs.get_attr(self.attr_id(sym));
            let delete = match (etype, attr) {
                (None, _) | (_, None) => true,
                (Some(et), Some(attr)) => attr.rev_etype().map_or(true, |re| re == et),
            };
            if delete {
                if let Some(held) = self.entity(&source).cloned() {
                    let next: Vec<Datom> = held
                        .iter()
                        .filter(|d| !(d.a == sym && d.v == target))
                        .cloned()
                        .collect();
                    self.set_entity(&source, Some(Arc::from(next)), pass);
                }
            }
            if let Some(attr) = attr {
                if attr.on_delete.as_deref() == Some("cascade") && attr.rev_etype().is_some_and(|re| Some(re) == etype)
                {
                    owners.push((source.to_value(), attr.fwd_etype().to_string()));
                }
            }
        }
        for (source, source_etype) in owners {
            self.delete_entity(attrs, &[source, Value::String(source_etype)]);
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
        let mut fresh = CompactStore::from_triples(attrs, &triples, self.cardinality_inference, self.use_date_objects);
        fresh.pass = self.pass;
        fresh.layers = names;
        fresh.base_snapshot = base_snapshot;
        // Every entity was built again, and attributes renumbered.
        fresh.changes = self.changes.take().map(|_| Changes::lost());
        *self = fresh;
    }

    /// `store::apply_tx_step`.
    pub fn apply_tx_step(&mut self, attrs: &mut AttrsStore, step: &[Value]) {
        let Some(action) = step.first().and_then(Value::as_str) else { return };
        let args = &step[1..];
        match action {
            "add-triple" => self.add_triple(attrs, args),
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
    pub fn transact_in_place(&mut self, attrs: &mut AttrsStore, steps: &[Vec<Value>]) {
        if steps.iter().any(|step| step_reads_the_store(step)) {
            self.note_read();
        }
        let kept: Vec<&Vec<Value>> = steps
            .iter()
            .filter(|step| self.passes_mode(attrs, step))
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
    fn add_triples(&mut self, attrs: &AttrsStore, steps: &[&Vec<Value>]) {
        let id = Eid::from_value(&steps[0][1]);
        let mut next: Vec<Datom> = self.entity(&id).map(|held| held.to_vec()).unwrap_or_default();
        for step in steps {
            let Some(attr) = step[2].as_str().and_then(|a| attrs.get_attr(a)) else {
                continue;
            };
            let sym = self.intern_attr(&attr.id, attr.is_ref());
            let v = SVal::from_value(&step[3]);
            // A triple already held keeps its time.
            let (t, flags) = match next.iter().find(|d| d.a == sym && d.v == v) {
                Some(d) => (d.t, d.flags),
                None => (next_created_at(), 0),
            };
            if attr.has_ea() {
                next.retain(|d| d.a != sym);
            }
            upsert(&mut next, Datom { v, t, a: sym, flags });
        }
        let pass = self.pass;
        self.set_entity(&id, Some(sorted(next)), pass);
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
        Some(self.store.intern_attr(id, attr.is_ref()))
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
        self.open.sort_by(|x, y| x.a.cmp(&y.a).then_with(|| x.v.cmp(&y.v)));
        // Two triples with the same attribute and value are one triple.
        self.open.dedup_by(|later, earlier| later.a == earlier.a && later.v == earlier.v);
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

/// Whether a step changes the entity it names by its id and nothing else,
/// and reads nothing else to do it: it adds, retracts or merges a triple of
/// that entity, with no lookup and no mode. A write made only of such steps
/// leaves every entity it does not name as it was, whatever the store holds
/// of them, so what it does to one entity can be kept while the others
/// change ([`step_reads_the_store`] says what the other kinds read).
pub fn step_writes_one_entity(step: &[Value]) -> bool {
    matches!(
        step.first().and_then(Value::as_str),
        Some("add-triple" | "retract-triple" | "deep-merge-triple")
    ) && step.get(1).is_some_and(Value::is_string)
        && !step_reads_the_store(step)
}

/// How many steps from the start of `steps` are plain `add-triple`s of one
/// entity: its id a string, no lookup, no mode.
fn plain_adds_of_one_entity(steps: &[&Vec<Value>]) -> usize {
    fn plain(step: &[Value]) -> bool {
        step.len() >= 4
            && step[0].as_str() == Some("add-triple")
            && step[1].is_string()
            && !step[3].as_array().is_some_and(|v| v.len() == 2)
    }
    let Some(first) = steps.first().filter(|step| plain(step)) else {
        return 0;
    };
    steps
        .iter()
        .take_while(|step| plain(step) && step[1] == first[1])
        .count()
}

/// The entity a link's value points at.
fn link_target(v: &SVal) -> Eid {
    v.to_eid()
}

/// Take one link of `id`'s off the index of who points at whom.
fn unlink(links: &mut HashMap<Eid, Vec<(AttrSym, Eid)>>, id: &Eid, gone: &Datom) {
    let target = link_target(&gone.v);
    if let Some(list) = links.get_mut(&target) {
        if let Some(at) = list.iter().position(|(a, e)| *a == gone.a && e == id) {
            list.swap_remove(at);
        }
        if list.is_empty() {
            links.remove(&target);
        }
    }
}

/// Put a triple among an entity's: one with the same attribute and an equal
/// value is replaced (the later one wins), any other is added.
fn upsert(datoms: &mut Vec<Datom>, datom: Datom) {
    match datoms.iter_mut().find(|d| d.a == datom.a && d.v == datom.v) {
        Some(held) => *held = datom,
        None => datoms.push(datom),
    }
}

fn sorted(mut datoms: Vec<Datom>) -> Datoms {
    datoms.sort_by(|x, y| x.a.cmp(&y.a).then_with(|| x.v.cmp(&y.v)));
    Arc::from(datoms)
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
