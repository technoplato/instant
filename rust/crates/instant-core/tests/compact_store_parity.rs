//! The compact store held against the reference store (`instant_core::store`)
//! on the same triples, the same transaction steps and the same queries.
//!
//! - `instaql_test.rs` and `store_test.rs` already hold every query they run
//!   equal between the two engines (their query helpers call
//!   `common::assert_compact_answers_the_same`).
//! - This file adds what those do not reach: a few thousand random
//!   transaction steps applied to both stores, a server result restated and
//!   changed, the pending layer put on and taken off, and the places where
//!   the compact store answers as the TypeScript client does and the
//!   reference store (an older port) does not.

mod common;

use std::collections::{BTreeSet, HashMap};

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore};
use instant_core::instaql::{self, QueryCtx};
use instant_core::store::{self, Store};
use instant_core::val;
use instant_core::value::Value;

// ---------------------------------------------------------------------------
// A small world: users, posts, comments
// ---------------------------------------------------------------------------

fn attr(id: &str, etype: &str, label: &str, value_type: &str, cardinality: &str) -> InstantDBAttr {
    InstantDBAttr {
        id: id.into(),
        value_type: value_type.into(),
        cardinality: cardinality.into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: None,
        unique: label == "id" || label == "handle",
        index: label == "id",
        required: false,
        primary: false,
        inferred_types: None,
        catalog: None,
        on_delete: None,
        on_delete_reverse: None,
        checked_data_type: None,
        indexing: None,
        setting_unique: None,
        is_unsynced: None,
    }
}

fn link(id: &str, etype: &str, label: &str, to: &str, back: &str, cardinality: &str) -> InstantDBAttr {
    let mut a = attr(id, etype, label, "ref", cardinality);
    a.reverse_identity = Some((format!("r-{id}"), to.into(), back.into()));
    a
}

fn world() -> AttrsStore {
    // Deleting a post deletes its comments. The link holds many values here
    // so that the random steps never move a comment from one post to
    // another by replacing a single value: the reference store would then
    // delete it with its old post (`a_moved_comment_outlives_its_old_post`).
    let mut comment_post = link("a-comment-post", "comments", "post", "posts", "comments", "many");
    comment_post.on_delete = Some("cascade".into());
    let mut number = attr("a-post-n", "posts", "n", "blob", "one");
    number.checked_data_type = Some("number".into());
    // Deleting a user deletes the albums it holds: the cascade that goes the
    // way the link does.
    let mut albums = link("a-user-albums", "users", "albums", "albums", "owner", "many");
    albums.on_delete_reverse = Some("cascade".into());
    let attrs = vec![
        attr("a-user-id", "users", "id", "blob", "one"),
        attr("a-user-handle", "users", "handle", "blob", "one"),
        attr("a-user-tags", "users", "tags", "blob", "many"),
        attr("a-user-bio", "users", "bio", "blob", "one"),
        attr("a-post-id", "posts", "id", "blob", "one"),
        attr("a-post-title", "posts", "title", "blob", "one"),
        number,
        link("a-post-author", "posts", "author", "users", "posts", "many"),
        link("a-post-editor", "posts", "editor", "users", "edited", "one"),
        attr("a-comment-id", "comments", "id", "blob", "one"),
        attr("a-comment-text", "comments", "text", "blob", "one"),
        comment_post,
        attr("a-album-id", "albums", "id", "blob", "one"),
        albums,
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

const USERS: [&str; 4] = ["0f8c6f34-3b12-4c12-bd50-b43e13350f01", "user-2", "user-3", "a user id of more than twenty-two bytes"];
const POSTS: [&str; 4] = ["9b9f87d9-71cf-4756-9f48-5b865b4615c1", "post-2", "post-3", "post-4"];
const COMMENTS: [&str; 3] = ["comment-1", "comment-2", "comment-3"];
const ALBUMS: [&str; 3] = ["album-1", "album-2", "3c0dd1a5-0a52-4b1f-8b4c-2f7f1c1f0a11"];

/// xorshift64: the same steps on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

fn some_value(rng: &mut Rng) -> Value {
    match rng.below(9) {
        0 => val!("alice"),
        1 => val!("bob"),
        2 => val!("a title of more than twenty-two bytes, with \"quotes\""),
        3 => Value::Int(rng.below(5) as i64),
        4 => Value::from(1.5_f64),
        5 => Value::Bool(rng.below(2) == 0),
        6 => Value::Null,
        7 => val!({"score": 1_i64, "nested": {"a": true}}),
        _ => val!(["x", "y"]),
    }
}

/// A handle for a user. Only the first user is ever "alice": a write by
/// lookup names "the user whose handle is alice", and which of two such
/// users a store finds first is its own affair (a handle is unique on a
/// real server, which is what makes a lookup by it mean one thing).
fn some_handle(rng: &mut Rng, user: &str) -> Value {
    match (user == USERS[0], rng.below(3)) {
        (true, 0) => val!("al"),
        (true, _) => val!("alice"),
        (false, 0) => val!("bob"),
        (false, 1) => val!("a handle of more than twenty-two bytes"),
        (false, _) => Value::Int(rng.below(5) as i64),
    }
}

/// One random step. An id that was deleted is never written again: the
/// reference store keeps a deleted entity's outgoing links in its reverse
/// index, so a later delete of their target would reach back into an entity
/// made anew under the old id (see `a_deleted_entitys_links_are_forgotten`).
fn some_step(rng: &mut Rng, dead: &BTreeSet<&'static str>) -> Option<Vec<Value>> {
    let alive = |id: &'static str| (!dead.contains(id)).then_some(id);
    let user = alive(rng.pick(&USERS));
    let post = alive(rng.pick(&POSTS));
    let comment = alive(rng.pick(&COMMENTS));
    let album = alive(rng.pick(&ALBUMS));
    Some(match rng.below(18) {
        0 => vec![val!("add-triple"), val!(user?), val!("a-user-id"), val!(user?)],
        1 => vec![val!("add-triple"), val!(user?), val!("a-user-handle"), some_handle(rng, user?)],
        2 => vec![val!("add-triple"), val!(user?), val!("a-user-tags"), some_value(rng)],
        3 => vec![val!("add-triple"), val!(user?), val!("a-user-bio"), val!({"score": 2_i64, "city": "x"})],
        4 => vec![val!("deep-merge-triple"), val!(user?), val!("a-user-bio"), val!({"score": null, "nested": {"b": 1_i64}})],
        5 => vec![val!("add-triple"), val!(post?), val!("a-post-id"), val!(post?)],
        6 => vec![val!("add-triple"), val!(post?), val!("a-post-title"), some_value(rng)],
        7 => vec![val!("add-triple"), val!(post?), val!("a-post-n"), Value::Int(rng.below(4) as i64)],
        8 => vec![val!("add-triple"), val!(post?), val!("a-post-author"), val!(user?)],
        9 => vec![val!("add-triple"), val!(post?), val!("a-post-editor"), val!(user?)],
        10 => vec![val!("add-triple"), val!(comment?), val!("a-comment-id"), val!(comment?)],
        11 => vec![val!("add-triple"), val!(comment?), val!("a-comment-post"), val!(post?)],
        12 => vec![val!("retract-triple"), val!(user?), val!("a-user-tags"), some_value(rng)],
        13 => vec![val!("retract-triple"), val!(post?), val!("a-post-author"), val!(user?)],
        // A write by lookup: "the user whose handle is alice".
        14 => vec![
            val!("add-triple"),
            val!(["a-user-handle", "alice"]),
            val!("a-user-tags"),
            val!("found by handle"),
        ],
        15 => vec![val!("add-triple"), val!(album?), val!("a-album-id"), val!(album?)],
        16 => vec![val!("add-triple"), val!(user?), val!("a-user-albums"), val!(album?)],
        // Only when the entity exists, or only when it does not.
        _ => vec![
            val!("add-triple"),
            val!(post?),
            val!("a-post-title"),
            val!("by mode"),
            val!({"mode": (if rng.below(2) == 0 { "create" } else { "update" })}),
        ],
    })
}

/// Every triple as text, without its time (the two stores make their own
/// times for a triple written locally), sorted.
fn facts(triples: Vec<Vec<Value>>) -> Vec<String> {
    let mut out: Vec<String> = triples
        .iter()
        .map(|t| format!("{} {} {}", t[0], t[1], t[2]))
        .collect();
    out.sort();
    out
}

/// An answer without its `tags`. A row shows one value of an attribute that
/// holds several, and which one the reference store shows follows its hash
/// map's order, so it differs from run to run. (The compact store always
/// shows the greatest.) The facts themselves are compared in full above.
fn without_tags(v: Value) -> Value {
    match v {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(k, _)| k != "tags")
                .map(|(k, v)| (k, without_tags(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(without_tags).collect()),
        other => other,
    }
}

fn reference_answer(store: &Store, attrs: &AttrsStore, q: &Value) -> Value {
    let mut ctx = QueryCtx {
        store: store.working_copy(),
        attrs_store: attrs.clone(),
        page_info: None,
    };
    without_tags(instaql::query(&mut ctx, q).data)
}

fn compact_answer(store: &CompactStore, attrs: &AttrsStore, q: &Value) -> Value {
    without_tags(compact::query(store, &mut attrs.clone(), None, q).to_value())
}

fn queries() -> Vec<Value> {
    vec![
        val!({"users": {}}),
        val!({"posts": {"author": {}, "comments": {}}}),
        val!({"users": {"posts": {"comments": {}}, "edited": {}}}),
        val!({"posts": {"$": {"where": {"author.handle": "alice"}}}}),
        val!({"posts": {"$": {"order": {"n": "desc"}}}}),
        val!({"posts": {"$": {"where": {"n": {"$gt": 1_i64}}, "limit": 2_i64}}}),
        val!({"users": {"$": {"where": {"or": [{"handle": "alice"}, {"tags": "alice"}]}}}}),
        val!({"users": {"$": {"where": {"handle": {"$in": ["alice", "bob"]}}, "fields": ["handle"]}}}),
        val!({"comments": {"post": {"author": {}}}}),
        val!({"albums": {"owner": {}}}),
    ]
}

/// One deletion, by type half the time, and what goes with it: none of those
/// ids is written again.
fn some_deletion(rng: &mut Rng, reference: &Store, dead: &mut BTreeSet<&'static str>) -> Vec<Value> {
    let (id, etype) = match rng.below(4) {
        0 => (rng.pick(&USERS), "users"),
        1 => (rng.pick(&POSTS), "posts"),
        2 => (rng.pick(&ALBUMS), "albums"),
        _ => (rng.pick(&COMMENTS), "comments"),
    };
    dead.insert(id);
    // A post takes its comments with it, a user the albums it holds.
    if etype == "posts" {
        dead.extend(COMMENTS.iter().filter(|c| store::has_triple(reference, &val!(**c), &val!("a-comment-post"), &val!(id))));
    }
    if etype == "users" {
        dead.extend(ALBUMS.iter().filter(|a| store::has_triple(reference, &val!(id), &val!("a-user-albums"), &val!(**a))));
    }
    if rng.below(2) == 0 {
        vec![val!("delete-entity"), val!(id), val!(etype)]
    } else {
        vec![val!("delete-entity"), val!(id)]
    }
}

/// The reverse index holds each link that is held, and no other.
fn assert_links_in_step(store: &CompactStore, at: &str) {
    let mut held: Vec<String> = Vec::new();
    let mut indexed: Vec<String> = Vec::new();
    let mut targets: BTreeSet<String> = BTreeSet::new();
    for (id, datoms) in store.entities() {
        for d in datoms.iter().filter(|d| store.attr_is_link(d.a)) {
            held.push(format!("{} {} {}", d.v.to_value(), d.a, id.to_value()));
            if targets.insert(d.v.to_value().to_string()) {
                let holders = store.links_to(&d.v.to_eid()).iter();
                indexed.extend(holders.map(|(a, holder)| format!("{} {a} {}", d.v.to_value(), holder.to_value())));
            }
        }
        assert!(datoms.windows(2).all(|two| (two[0].a, &two[0].v) < (two[1].a, &two[1].v)), "{at}: in order");
    }
    held.sort();
    indexed.sort();
    assert_eq!(held, indexed, "{at}");
    for id in USERS.iter().chain(&POSTS).chain(&ALBUMS).filter(|id| !targets.contains(&val!(**id).to_string())) {
        assert!(store.links_to(&compact::Eid::of(id)).is_empty(), "{at}: {id} is linked to by nobody");
    }
}

/// Two lists of triples are the same, numbers of a kind, times and all.
fn assert_same_triples(mut held: Vec<Vec<Value>>, mut expected: Vec<Vec<Value>>, at: &str) {
    held.sort();
    expected.sort();
    assert_eq!(held.len(), expected.len(), "{at}");
    for (a, b) in held.iter().zip(&expected) {
        assert!(a.iter().zip(b).all(|(x, y)| compact::raw::strict_eq(x, y)), "{at}: {a:?} is not {b:?}");
    }
}

#[test]
fn random_steps_leave_both_stores_with_the_same_facts_and_answers() {
    for seed in 1..=12u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut reference_attrs = world();
        let mut compact_attrs = world();
        let mut reference = store::create_store(&reference_attrs, &[], None, None);
        let mut compact = CompactStore::new();
        let mut dead: BTreeSet<&'static str> = BTreeSet::new();

        for step_no in 0..300 {
            let step = if rng.below(25) == 0 {
                some_deletion(&mut rng, &reference, &mut dead)
            } else {
                match some_step(&mut rng, &dead) {
                    Some(step) => step,
                    None => continue,
                }
            };
            let steps = vec![step.clone()];
            store::transact_in_place(&mut reference, &mut reference_attrs, &steps);
            compact.transact_in_place(&mut compact_attrs, &steps);

            assert_eq!(
                facts(compact.all_triples()),
                facts(store::get_all_triples(&reference)),
                "seed {seed}, step {step_no}: {step:?}"
            );
            assert_eq!(compact.len(), store::get_all_triples(&reference).len());
            if step_no % 10 == 0 {
                for q in queries() {
                    assert_eq!(
                        compact_answer(&compact, &compact_attrs, &q),
                        reference_answer(&reference, &reference_attrs, &q),
                        "seed {seed}, step {step_no}, query {q}"
                    );
                }
            }
        }
    }
}

/// Whole writes, most of them many steps of one entity: what the compact
/// store does in one go is what the reference store does step by step.
#[test]
fn random_writes_of_many_steps_leave_both_stores_with_the_same_facts() {
    for seed in 1..=16u64 {
        let mut rng = Rng(seed.wrapping_mul(0xA076_1D64_78BD_642F));
        let mut reference_attrs = world();
        let mut compact_attrs = world();
        let mut reference = store::create_store(&reference_attrs, &[], None, None);
        let mut compact = CompactStore::new();
        let mut dead: BTreeSet<&'static str> = BTreeSet::new();

        for write_no in 0..120 {
            let user = rng.pick(&USERS);
            let steps: Vec<Vec<Value>> = if rng.below(12) == 0 {
                vec![some_deletion(&mut rng, &reference, &mut dead)]
            } else if rng.below(3) == 0 || dead.contains(user) {
                (0..1 + rng.below(6)).filter_map(|_| some_step(&mut rng, &dead)).collect()
            } else {
                // A run of one user's: more tags than are looked through one
                // by one, now and then a field with one value in between.
                (0..1 + rng.below(90))
                    .map(|_| match rng.below(12) {
                        0 => vec![val!("add-triple"), val!(user), val!("a-user-handle"), some_handle(&mut rng, user)],
                        1 => vec![val!("add-triple"), val!(user), val!("a-user-bio"), some_value(&mut rng)],
                        2 => vec![val!("add-triple"), val!(user), val!("a-user-tags"), some_value(&mut rng)],
                        3 => vec![val!("add-triple"), val!(user), val!("a-no-such-attr"), some_value(&mut rng)],
                        _ => vec![val!("add-triple"), val!(user), val!("a-user-tags"), Value::Int(rng.below(400) as i64)],
                    })
                    .collect()
            };
            store::transact_in_place(&mut reference, &mut reference_attrs, &steps);
            compact.transact_in_place(&mut compact_attrs, &steps);
            let at = format!("seed {seed}, write {write_no}");
            assert_eq!(facts(compact.all_triples()), facts(store::get_all_triples(&reference)), "{at}: {steps:?}");
            assert_links_in_step(&compact, &at);
        }
    }
}

/// Two that hold each other go together, once each.
#[test]
fn entities_that_own_each_other_go_together() {
    let mut attrs = world();
    let mut user_of = link("a-album-user", "albums", "user", "users", "in", "one");
    user_of.on_delete_reverse = Some("cascade".into());
    attrs.add_attr(user_of);
    let mut compact = CompactStore::new();
    let add = |e: &str, a: &str, v: &str| vec![val!("add-triple"), val!(e), val!(a), val!(v)];
    compact.transact_in_place(
        &mut attrs,
        &[
            add("user-2", "a-user-id", "user-2"),
            add("user-2", "a-user-albums", "album-1"),
            add("album-1", "a-album-id", "album-1"),
            add("album-1", "a-album-user", "user-2"),
            add("user-3", "a-user-id", "user-3"),
            // One that owns itself.
            add("user-3", "a-user-albums", "user-3"),
        ],
    );
    compact.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!("user-2"), val!("users")]]);
    assert_eq!(compact.entity_count(), 1);
    compact.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!("user-3"), val!("users")]]);
    assert!(compact.is_empty());
}

/// A chain of entities, each owned by the one before it, goes whole however
/// long it is.
#[test]
fn a_long_chain_goes_with_its_first() {
    let mut attrs = world();
    let mut next = link("a-user-next", "users", "next", "users", "before", "one");
    next.on_delete_reverse = Some("cascade".into());
    attrs.add_attr(next);
    let id = |n: usize| format!("user-{n}");
    let triples: Vec<Vec<Value>> = (0..100_000)
        .map(|n| vec![val!(id(n)), val!("a-user-next"), val!(id(n + 1)), Value::Int(1)])
        .collect();
    let mut compact = CompactStore::from_triples(&attrs, &triples, None, None);
    compact.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!(id(0)), val!("users")]]);
    assert!(compact.is_empty());
}

#[test]
fn get_triples_finds_the_same_triples() {
    let attrs = common::load_zeneca_attrs();
    let reference = common::load_zeneca_store(&attrs);
    let compact = common::compact_of(&reference, &attrs);
    let aid = common::zeneca_attr_to_id(&attrs);
    let handle = val!(aid["users/handle"].as_str());
    let some_user = store::get_triples(&reference, &[val!("?e"), handle.clone(), val!("joe")])[0][0].clone();
    let patterns: Vec<Vec<Value>> = vec![
        vec![],
        vec![some_user.clone()],
        vec![some_user.clone(), val!("?a"), val!("?v")],
        vec![some_user.clone(), handle.clone()],
        vec![some_user.clone(), handle.clone(), val!("joe")],
        vec![some_user.clone(), handle.clone(), val!("nobody")],
        vec![some_user.clone(), Value::Null, val!("joe")],
        vec![val!("?e"), handle.clone(), val!("?v")],
        vec![val!("?e"), handle.clone(), val!("joe")],
        vec![Value::Null, Value::Null, val!("joe")],
        vec![val!("?e"), handle.clone(), val!({"$in": ["joe", "alex"]})],
        vec![val!("?e"), handle.clone(), val!({"$not": "joe"})],
        vec![val!("?e"), handle.clone(), val!({"$comparator": true, "$op_type": "like", "$val": "%o%"})],
        vec![val!("?e"), handle.clone(), val!({"$comparator": true, "$op_type": "ilike", "$val": "J%", "$case_sensitive": false})],
        vec![val!("?e"), handle.clone(), val!({"$comparator": true, "$op_type": "gt", "$val": "joe"})],
        vec![val!("?e"), val!("no-such-attr"), val!("?v")],
        vec![val!("no-such-entity"), val!("?a"), val!("?v")],
    ];
    for pattern in patterns {
        let sorted = |mut triples: Vec<Vec<Value>>| {
            triples.sort();
            triples
        };
        assert_eq!(
            sorted(compact.get_triples(&pattern)),
            sorted(store::get_triples(&reference, &pattern)),
            "{pattern:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// A server result, restated and changed
// ---------------------------------------------------------------------------

fn line(id: &str, position: i64, text: &str) -> Vec<Vec<Value>> {
    let t = Value::Int(1_700_000_000_000 + position);
    vec![
        vec![val!(id), val!("a-post-id"), val!(id), t.clone()],
        vec![val!(id), val!("a-post-n"), Value::Int(position), t.clone()],
        vec![val!(id), val!("a-post-title"), val!(text), t],
    ]
}

fn lines(n: i64) -> Vec<Vec<Value>> {
    (0..n)
        .flat_map(|i| line(&format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}"), i, &format!("line {i} with a text of more than twenty-two bytes")))
        .collect()
}

#[test]
fn a_result_restated_unchanged_builds_nothing() {
    let attrs = world();
    let triples = lines(200);
    let mut compact = CompactStore::from_triples(&attrs, &triples, None, None);
    let before = compact::query(&compact, &mut attrs.clone(), None, &val!({"posts": {}}));

    let stats = compact.apply_result(&attrs, &triples);
    assert_eq!(stats.triples, 600);
    assert_eq!(stats.entities_unchanged, 200);
    assert_eq!(stats.values_built, 0, "a held value is never built again");
    assert!(!stats.changed());

    // Every row of the answer is the very same shared triples as before.
    let after = compact::query(&compact, &mut attrs.clone(), None, &val!({"posts": {}}));
    let (before, after) = (before.rows("posts").unwrap(), after.rows("posts").unwrap());
    assert_eq!(before.len(), 200);
    for (a, b) in before.rows.iter().zip(&after.rows) {
        assert!(std::sync::Arc::ptr_eq(&a.datoms, &b.datoms));
    }
}

#[test]
fn a_result_with_one_new_line_builds_only_that_line() {
    let attrs = world();
    let mut compact = CompactStore::from_triples(&attrs, &lines(200), None, None);
    let stats = compact.apply_result(&attrs, &lines(201));
    assert_eq!(stats.entities_unchanged, 200);
    assert_eq!(stats.entities_added, 1);
    assert_eq!(stats.entities_changed + stats.entities_removed, 0);
    assert_eq!(stats.values_built, 3);
    assert_eq!(compact.entity_count(), 201);
}

#[test]
fn any_change_to_a_result_ends_at_the_store_a_rebuild_would_make() {
    let attrs = world();
    let base = lines(40);
    // Changed text, changed time, a line gone, a line added, a number that
    // becomes a float, lines in another order, a line stated twice.
    let mut changed = lines(41);
    changed[5][2] = val!("a new text for line 1, well over twenty-two bytes");
    changed[8][3] = Value::Int(5);
    changed[10][2] = Value::from(3.0_f64);
    changed.drain(30..33);
    changed.reverse();
    let again = changed[0].clone();
    changed.push(again);

    for next in [changed, lines(3), vec![], lines(40)] {
        let mut compact = CompactStore::from_triples(&attrs, &base, None, None);
        compact.apply_result(&attrs, &next);
        let rebuilt = store::create_store(&attrs, &next, None, None);
        let mut held = compact.all_triples();
        let mut expected = store::get_all_triples(&rebuilt);
        held.sort();
        expected.sort();
        assert_eq!(held.len(), expected.len());
        for (a, b) in held.iter().zip(&expected) {
            assert!(
                a.iter().zip(b).all(|(x, y)| compact::raw::strict_eq(x, y)),
                "{a:?} is not {b:?}"
            );
        }
        for q in [val!({"posts": {}}), val!({"posts": {"$": {"order": {"n": "desc"}}}})] {
            assert_eq!(compact_answer(&compact, &attrs, &q), reference_answer(&rebuilt, &attrs, &q));
        }
    }
}

/// The server's facts at one moment: a few users, posts and albums, one user
/// with up to a hundred and fifty tags and albums.
fn some_state(rng: &mut Rng) -> Vec<Vec<Value>> {
    let mut state = Vec::new();
    let mut put = |rng: &mut Rng, e: &str, a: &str, v: Value| {
        state.push(vec![val!(e), val!(a), v, Value::Int(rng.below(3) as i64)]);
    };
    for user in USERS.into_iter().filter(|_| rng.below(5) > 0).collect::<Vec<_>>() {
        put(rng, user, "a-user-id", val!(user));
        let (handle, bio) = (some_handle(rng, user), some_value(rng));
        put(rng, user, "a-user-handle", handle);
        if rng.below(2) == 0 {
            put(rng, user, "a-user-bio", bio);
        }
        let many = if user == USERS[0] { [0, 60, 64, 65, 150][rng.below(5)] } else { rng.below(4) };
        for n in 0..many {
            // Some of them move, most stay from one state to the next.
            match (rng.below(40), n % 3) {
                (0, _) => {}
                (1, _) => put(rng, user, "a-user-tags", Value::from(n as f64)),
                (_, 0) => put(rng, user, "a-user-albums", val!(format!("3c0dd1a5-0a52-4b1f-8b4c-{n:012}"))),
                (_, _) => put(rng, user, "a-user-tags", Value::Int(n as i64)),
            }
        }
    }
    for post in POSTS.into_iter().filter(|_| rng.below(4) > 0).collect::<Vec<_>>() {
        put(rng, post, "a-post-id", val!(post));
        let author = rng.pick(&USERS);
        put(rng, post, "a-post-author", val!(author));
        put(rng, post, "a-post-title", val!("a title of more than twenty-two bytes"));
    }
    state
}

/// The same facts as an answer may bring them: entities in several runs, in
/// any order, some facts said twice.
fn in_pieces(rng: &mut Rng, state: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let mut answer = state.to_vec();
    match rng.below(4) {
        0 => {}
        1 => answer.reverse(),
        // Shuffled in part, or whole.
        way => {
            let moves = if way == 2 { answer.len() / 10 } else { answer.len() };
            for _ in 0..moves {
                let (a, b) = (rng.below(answer.len()), rng.below(answer.len()));
                answer.swap(a, b);
            }
        }
    }
    for _ in 0..rng.below(8).min(answer.len()) {
        let again = answer[rng.below(answer.len())].clone();
        answer.insert(rng.below(answer.len() + 1), again);
    }
    answer
}

/// However an answer brings its facts, the store then holds exactly those,
/// and names as changed exactly the entities that did.
#[test]
fn an_answer_in_pieces_leaves_what_it_says_and_names_what_changed() {
    let by_entity = |triples: Vec<Vec<Value>>| {
        let mut entities: HashMap<String, Vec<String>> = HashMap::new();
        for t in triples {
            entities.entry(t[0].to_string()).or_default().push(format!("{} {:?} {}", t[1], t[2], t[3]));
        }
        entities.values_mut().for_each(|facts| facts.sort());
        entities
    };
    for seed in 1..=30u64 {
        let mut rng = Rng(seed.wrapping_mul(0xE703_7ED1_A0B4_28DB));
        let attrs = world();
        let mut compact = CompactStore::new();
        let mut state = some_state(&mut rng);
        for round in 0..25 {
            // Now and then the server says the same again.
            if rng.below(3) > 0 {
                state = some_state(&mut rng);
            }
            let answer = in_pieces(&mut rng, &state);
            let before = by_entity(compact.all_triples());
            let (stats, diff) = compact.apply_result_with_diff(&attrs, &answer);

            let at = format!("seed {seed}, round {round}");
            let rebuilt = store::create_store(&attrs, &answer, None, None);
            assert_same_triples(compact.all_triples(), store::get_all_triples(&rebuilt), &at);
            assert_links_in_step(&compact, &at);
            let after = by_entity(compact.all_triples());
            let mut changed: Vec<&String> = after.keys().filter(|id| before.get(*id) != after.get(*id)).collect();
            let mut told: Vec<String> = diff.upserted.iter().map(|(id, _)| id.to_value().to_string()).collect();
            changed.sort();
            told.sort();
            assert_eq!(told.iter().collect::<Vec<_>>(), changed, "{at}: changed or new");
            assert_eq!(diff.removed.len(), before.keys().filter(|id| !after.contains_key(*id)).count(), "{at}: gone");
            assert_eq!(stats.entities_added, after.keys().filter(|id| !before.contains_key(*id)).count(), "{at}: added");
            assert_eq!(stats.entities_added + stats.entities_changed + stats.entities_unchanged, after.len(), "{at}: {stats:?}");
        }
    }
}

/// A delta leaves what the reference store's does, times and all.
#[test]
fn random_deltas_leave_both_stores_with_the_same_triples() {
    for seed in 1..=30u64 {
        let mut rng = Rng(seed.wrapping_mul(0x8EBC_6AF0_9C88_C6E3));
        let attrs = world();
        let first = some_state(&mut rng);
        let mut compact = CompactStore::from_triples(&attrs, &first, None, None);
        let mut reference = store::create_store(&attrs, &first, None, None);
        for round in 0..25 {
            let held = store::get_all_triples(&reference);
            let next = some_state(&mut rng);
            let some_of = |rng: &mut Rng, of: &[Vec<Value>]| -> Vec<Vec<Value>> {
                let most = 1 + rng.below(4);
                of.iter().filter(|_| rng.below(4) < most).cloned().collect()
            };
            let delta = compact::TriplesDelta {
                base_version: 1,
                removed_entities: USERS.iter().chain(&POSTS).filter(|_| rng.below(12) == 0).map(|id| val!(*id)).collect(),
                removed: { let gone = some_of(&mut rng, &held); in_pieces(&mut rng, &gone) },
                added: { let come = some_of(&mut rng, &next); in_pieces(&mut rng, &come) },
                ..Default::default()
            };
            compact.apply_delta(&attrs, &delta);
            instant_core::delta::apply_triples_delta(&mut reference, &attrs, &delta);
            let at = format!("seed {seed}, round {round}");
            assert_same_triples(compact.all_triples(), store::get_all_triples(&reference), &at);
            assert_links_in_step(&compact, &at);
        }
    }
}

#[test]
fn a_result_read_from_text_is_the_result_read_from_values() {
    let attrs = world();
    let text = r#"[{"data":{"datalog-result":{"join-rows":[
        [["post-1","a-post-id","post-1",10],["post-1","a-post-title","a \"quoted\" title, over twenty-two bytes",10],["post-1","a-post-n",1,10]],
        [["post-2","a-post-id","post-2",20],["post-2","a-post-title","short",20],["post-2","a-post-n",2.5,20],["post-2","a-unknown","skipped",20]]
    ]}},"child-nodes":[{"data":{"datalog-result":{"join-rows":[
        [["0f8c6f34-3b12-4c12-bd50-b43e13350f01","a-user-id","0f8c6f34-3b12-4c12-bd50-b43e13350f01",5],
         ["0f8c6f34-3b12-4c12-bd50-b43e13350f01","a-user-bio",{"score":1,"tags":["a",null]},5],
         ["post-1","a-post-author","0f8c6f34-3b12-4c12-bd50-b43e13350f01",6]]
    ]}}}]}]"#;
    let read = compact::wire::read_result(text).expect("a result");
    let mut from_text = CompactStore::new();
    let stats = from_text.apply_result(&attrs, &read.view(text));
    assert_eq!(stats.triples, 9, "the triple of an unknown attribute is skipped");

    let tree: serde_json::Value = serde_json::from_str(text).unwrap();
    let mut triples: Vec<Vec<Value>> = Vec::new();
    fn walk(nodes: &serde_json::Value, out: &mut Vec<Vec<Value>>) {
        for node in nodes.as_array().into_iter().flatten() {
            for row in node["data"]["datalog-result"]["join-rows"].as_array().into_iter().flatten() {
                for triple in row.as_array().into_iter().flatten() {
                    out.push(triple.as_array().unwrap().iter().cloned().map(compact::raw::from_json).collect());
                }
            }
            walk(&node["child-nodes"], out);
        }
    }
    walk(&tree, &mut triples);
    let reference = store::create_store(&attrs, &triples, None, None);
    assert_eq!(facts(from_text.all_triples()), facts(store::get_all_triples(&reference)));
    for q in queries() {
        assert_eq!(compact_answer(&from_text, &attrs, &q), reference_answer(&reference, &attrs, &q), "{q}");
    }

    // Read again from the same text: every entity is held as it is.
    let stats = from_text.apply_result(&attrs, &read.view(text));
    assert_eq!(stats.values_built, 0);
    assert_eq!(stats.entities_unchanged, 3);
}

// ---------------------------------------------------------------------------
// The two layers: the server's result, and pending writes on top
// ---------------------------------------------------------------------------

#[test]
fn pending_writes_come_off_and_leave_the_servers_result() {
    let mut attrs = world();
    let server = lines(50);
    let mut compact = CompactStore::from_triples(&attrs, &server, None, None);
    let confirmed = facts(compact.all_triples());
    let first_row = compact.entity_by_text("9b9f87d9-71cf-4756-9f48-5b8600000000").unwrap().clone();

    compact.begin_pending();
    compact.transact_in_place(
        &mut attrs,
        &[
            vec![val!("add-triple"), val!("post-new"), val!("a-post-id"), val!("post-new")],
            vec![val!("add-triple"), val!("post-new"), val!("a-post-title"), val!("written locally")],
            vec![val!("add-triple"), val!("9b9f87d9-71cf-4756-9f48-5b8600000000"), val!("a-post-title"), val!("edited locally")],
            vec![val!("delete-entity"), val!("9b9f87d9-71cf-4756-9f48-5b8600000001"), val!("posts")],
            vec![val!("add-triple"), val!("post-new"), val!("a-post-author"), val!("user-2")],
        ],
    );
    assert!(compact.has_pending());
    assert_eq!(compact.pending_entities(), 3, "a write costs what it touches, not what is held");
    assert_eq!(compact.entity_count(), 50);
    assert_eq!(compact.links_to(&compact::Eid::of("user-2")).len(), 1);

    compact.drop_pending();
    assert!(!compact.has_pending());
    assert_eq!(facts(compact.all_triples()), confirmed);
    assert_eq!(compact.len(), 150);
    assert!(compact.links_to(&compact::Eid::of("user-2")).is_empty());
    // The row a write changed is the server's shared triples again, not a copy.
    assert!(std::sync::Arc::ptr_eq(
        &first_row,
        compact.entity_by_text("9b9f87d9-71cf-4756-9f48-5b8600000000").unwrap()
    ));
}

#[test]
fn a_pending_change_of_the_catalog_comes_off_too() {
    let mut attrs = world();
    let mut compact = CompactStore::from_triples(&attrs, &lines(10), None, None);
    let confirmed = facts(compact.all_triples());

    compact.begin_pending();
    let mut pending_attrs = attrs.clone();
    compact.transact_in_place(
        &mut pending_attrs,
        &[
            vec![val!("add-triple"), val!("post-new"), val!("a-post-id"), val!("post-new")],
            vec![val!("delete-attr"), val!("a-post-title")],
        ],
    );
    assert_eq!(compact.len(), 21, "ten ids, ten numbers and the new id: every title is gone");
    compact.drop_pending();
    assert_eq!(facts(compact.all_triples()), confirmed);

    // And the store still takes a server result after it.
    let stats = compact.apply_result(&attrs, &lines(10));
    assert_eq!(stats.entities_unchanged, 10);
    let _ = &mut attrs;
}

/// A pending write taken off by name leaves the store as if it had never
/// been put on: the base with the other writes, in their order. Held against
/// doing exactly that from nothing, for every write of a few hundred random
/// stacks, some of whose writes touch the same rows or read the store.
#[test]
fn any_pending_write_comes_off_alone_and_leaves_the_others() {
    for seed in 1..=40u64 {
        let mut rng = Rng(seed.wrapping_mul(0xD6E8_FEB8_6659_FD93));
        let attrs = world();
        let server = {
            let mut triples = Vec::new();
            for user in USERS {
                let handle = if user == USERS[0] { "alice" } else { "bob" };
                triples.push(vec![val!(user), val!("a-user-id"), val!(user), Value::Int(1)]);
                triples.push(vec![val!(user), val!("a-user-handle"), val!(handle), Value::Int(1)]);
            }
            for post in POSTS {
                triples.push(vec![val!(post), val!("a-post-id"), val!(post), Value::Int(2)]);
            }
            triples
        };
        // Six writes of one to four steps each.
        let nobody = BTreeSet::new();
        let writes: Vec<Vec<Vec<Value>>> = (0..6)
            .map(|_| {
                (0..1 + rng.below(4))
                    .filter_map(|_| {
                        if rng.below(12) == 0 {
                            Some(vec![val!("delete-entity"), val!(rng.pick(&POSTS)), val!("posts")])
                        } else {
                            some_step(&mut rng, &nobody)
                        }
                    })
                    .collect()
            })
            .collect();
        let put_on = |store: &mut CompactStore, names: &[u64]| {
            for name in names {
                store.begin_write(*name);
                store.transact_in_place(&mut attrs.clone(), &writes[*name as usize]);
            }
        };

        let mut stacked = CompactStore::from_triples(&attrs, &server, None, None);
        put_on(&mut stacked, &[0, 1, 2, 3, 4, 5]);
        let mut on: Vec<u64> = vec![0, 1, 2, 3, 4, 5];
        while !on.is_empty() {
            let gone = on.remove(rng.below(on.len()));
            let again = stacked.remove_write(gone);
            // The caller puts back what had to come off with it.
            put_on(&mut stacked, &again);
            assert_eq!(stacked.pending_writes().collect::<Vec<_>>(), on, "seed {seed}, without write {gone}");

            let mut fresh = CompactStore::from_triples(&attrs, &server, None, None);
            put_on(&mut fresh, &on);
            assert_eq!(
                facts(stacked.all_triples()),
                facts(fresh.all_triples()),
                "seed {seed}: write {gone} taken off, {on:?} left; {again:?} were put on again"
            );
            assert_eq!(stacked.len(), fresh.len());
            assert_eq!(stacked.pending_entities(), fresh.pending_entities());
        }
        assert!(!stacked.has_pending() || stacked.pending_entities() == 0);
        stacked.drop_pending();
        assert_eq!(facts(stacked.all_triples()), facts(CompactStore::from_triples(&attrs, &server, None, None).all_triples()));
    }
}

/// A write that stands alone (its own rows, nothing read) comes off without
/// any other write being touched, however many are pending.
#[test]
fn a_write_of_its_own_rows_comes_off_without_touching_the_rest() {
    let mut attrs = world();
    let mut store = CompactStore::from_triples(&attrs, &lines(20), None, None);
    for write in 0..500u64 {
        store.begin_write(write);
        let id = format!("post-new-{write}");
        store.transact_in_place(
            &mut attrs,
            &[
                vec![val!("add-triple"), val!(id.as_str()), val!("a-post-id"), val!(id.as_str())],
                vec![val!("add-triple"), val!(id.as_str()), val!("a-post-title"), val!("pending")],
                vec![val!("add-triple"), val!(id.as_str()), val!("a-post-n"), Value::Int(write as i64)],
            ],
        );
    }
    assert_eq!(store.entity_count(), 520);
    assert_eq!(store.pending_entities(), 500);
    // From the oldest, the newest and the middle: none needs another put on again.
    for gone in [0u64, 499, 250, 1, 498] {
        assert!(store.remove_write(gone).is_empty(), "write {gone} stood alone");
    }
    assert_eq!(store.entity_count(), 515);
    assert_eq!(store.pending_writes().count(), 495);
    store.drop_pending();
    assert_eq!(store.entity_count(), 20);
    assert_eq!(store.len(), 60);
}

/// A row written with many fields in one write is the same row as the
/// fields written one at a time, single-valued fields replaced and all.
#[test]
fn a_run_of_fields_of_one_row_is_the_fields_one_at_a_time() {
    let attrs = world();
    let steps = vec![
        vec![val!("add-triple"), val!("user-2"), val!("a-user-id"), val!("user-2")],
        vec![val!("add-triple"), val!("user-2"), val!("a-user-handle"), val!("first")],
        vec![val!("add-triple"), val!("user-2"), val!("a-user-tags"), val!("x")],
        vec![val!("add-triple"), val!("user-2"), val!("a-user-tags"), val!("y")],
        vec![val!("add-triple"), val!("user-2"), val!("a-user-handle"), val!("second")],
        vec![val!("add-triple"), val!("user-2"), val!("a-no-such-attr"), val!("skipped")],
        vec![val!("add-triple"), val!("user-3"), val!("a-user-id"), val!("user-3")],
    ];
    let mut together = CompactStore::new();
    together.transact_in_place(&mut attrs.clone(), &steps);
    let mut one_at_a_time = CompactStore::new();
    for step in &steps {
        one_at_a_time.transact_in_place(&mut attrs.clone(), std::slice::from_ref(step));
    }
    assert_eq!(facts(together.all_triples()), facts(one_at_a_time.all_triples()));
    assert_eq!(together.len(), 5, "an id, the second handle, two tags; and user-3's id");
}

// ---------------------------------------------------------------------------
// A server delta: the same patch a restated result comes down to
// ---------------------------------------------------------------------------

#[test]
fn a_delta_ends_where_the_restated_result_would() {
    let attrs = world();
    let mut by_delta = CompactStore::from_triples(&attrs, &lines(30), None, None);
    let mut by_result = CompactStore::from_triples(&attrs, &lines(30), None, None);

    // Line 30 is added, line 3's title changes, line 4 is gone.
    let added = {
        let mut added = line("9b9f87d9-71cf-4756-9f48-5b860000001e", 30, "line 30 with a text of more than twenty-two bytes");
        added.push(vec![
            val!("9b9f87d9-71cf-4756-9f48-5b8600000003"),
            val!("a-post-title"),
            val!("line 3, said again"),
            Value::Int(1_700_000_000_003),
        ]);
        added
    };
    let removed = vec![vec![
        val!("9b9f87d9-71cf-4756-9f48-5b8600000003"),
        val!("a-post-title"),
        val!("line 3 with a text of more than twenty-two bytes"),
    ]];
    let removed_entities = vec![val!("9b9f87d9-71cf-4756-9f48-5b8600000004")];
    let stats = by_delta.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 1,
            added,
            removed,
            removed_entities,
            ..Default::default()
        },
    );
    assert_eq!(stats.entities_added, 1);
    assert_eq!(stats.entities_changed, 1);
    assert_eq!(stats.entities_removed, 1);

    let mut restated = lines(31);
    restated[11][2] = val!("line 3, said again");
    restated.drain(12..15);
    by_result.apply_result(&attrs, &restated);

    let sorted = |mut t: Vec<Vec<Value>>| {
        t.sort();
        t
    };
    assert_eq!(sorted(by_delta.all_triples()), sorted(by_result.all_triples()));
}

// ---------------------------------------------------------------------------
// Where the compact store follows the TypeScript client, not the older port
// ---------------------------------------------------------------------------

/// TypeScript `deleteInMap` removes a map it empties, so an entity whose
/// last value of an attribute is retracted has no value there. The reference
/// store leaves the empty map behind and then answers `$isNull: true` as if
/// a value were still held.
#[test]
fn a_retracted_value_is_null() {
    let mut attrs = world();
    let triples = vec![
        vec![val!("user-2"), val!("a-user-id"), val!("user-2"), Value::Int(1)],
        vec![val!("user-2"), val!("a-user-handle"), val!("bob"), Value::Int(1)],
    ];
    let mut compact = CompactStore::from_triples(&attrs, &triples, None, None);
    compact.transact_in_place(
        &mut attrs,
        &[vec![val!("retract-triple"), val!("user-2"), val!("a-user-handle"), val!("bob")]],
    );
    let q = val!({"users": {"$": {"where": {"handle": {"$isNull": true}}}}});
    assert_eq!(compact_answer(&compact, &attrs, &q), val!({"users": [{"id": "user-2"}]}));
}

/// When a single-valued link is pointed somewhere else, or its entity is
/// deleted, the old target no longer has that entity among those linking to
/// it. (The TypeScript client fixed this for server triples; the reference
/// store keeps the stale entry.)
#[test]
fn a_deleted_entitys_links_are_forgotten() {
    let mut attrs = world();
    let mut compact = CompactStore::new();
    let user = compact::Eid::of("user-2");
    compact.transact_in_place(
        &mut attrs,
        &[
            vec![val!("add-triple"), val!("post-2"), val!("a-post-id"), val!("post-2")],
            vec![val!("add-triple"), val!("post-2"), val!("a-post-editor"), val!("user-2")],
        ],
    );
    assert_eq!(compact.links_to(&user).len(), 1);
    compact.transact_in_place(
        &mut attrs,
        &[vec![val!("add-triple"), val!("post-2"), val!("a-post-editor"), val!("user-3")]],
    );
    assert!(compact.links_to(&user).is_empty(), "the link moved to user-3");
    assert_eq!(compact.links_to(&compact::Eid::of("user-3")).len(), 1);
    compact.transact_in_place(&mut attrs, &[vec![val!("delete-entity"), val!("post-2"), val!("posts")]]);
    assert!(compact.links_to(&compact::Eid::of("user-3")).is_empty(), "the post is gone, and its link with it");
    assert!(compact.is_empty());
}

/// The same stale entry, where it costs a row: a comment moved from one post
/// to another must not be deleted with the post it left. Both the reference
/// store and the TypeScript client's local `addTriple` delete it; the server
/// does not, so they show a row gone until the next result puts it back.
#[test]
fn a_moved_comment_outlives_its_old_post() {
    let mut attrs = world();
    let mut single = attrs.get_attr("a-comment-post").unwrap().clone();
    single.cardinality = "one".into();
    attrs.add_attr(single);
    let steps = vec![
        vec![val!("add-triple"), val!("post-2"), val!("a-post-id"), val!("post-2")],
        vec![val!("add-triple"), val!("post-3"), val!("a-post-id"), val!("post-3")],
        vec![val!("add-triple"), val!("comment-1"), val!("a-comment-id"), val!("comment-1")],
        vec![val!("add-triple"), val!("comment-1"), val!("a-comment-post"), val!("post-2")],
        // Moved to post-3.
        vec![val!("add-triple"), val!("comment-1"), val!("a-comment-post"), val!("post-3")],
        vec![val!("delete-entity"), val!("post-2"), val!("posts")],
    ];
    let mut compact = CompactStore::new();
    compact.transact_in_place(&mut attrs, &steps);
    assert_eq!(
        compact_answer(&compact, &attrs, &val!({"comments": {"post": {}}})),
        val!({"comments": [{"id": "comment-1", "post": [{"id": "post-3"}]}]})
    );

    // The reference store, for the record of what it does.
    let mut reference_attrs = attrs.clone();
    let mut reference = store::create_store(&reference_attrs, &[], None, None);
    store::transact_in_place(&mut reference, &mut reference_attrs, &steps);
    assert_eq!(
        reference_answer(&reference, &reference_attrs, &val!({"comments": {}})),
        val!({"comments": []}),
        "the reference store no longer loses the moved comment: this note and the many-valued link in `world` can go"
    );
}

// ---------------------------------------------------------------------------
// An answer kept in step by what changed: held against the query run whole
// ---------------------------------------------------------------------------

/// Notes: an id, a text, a number, a moment, a flag, tags, and an owner.
fn notes_world() -> AttrsStore {
    let mut n = attr("a-note-n", "notes", "n", "blob", "one");
    n.checked_data_type = Some("number".into());
    let mut at = attr("a-note-at", "notes", "at", "blob", "one");
    at.checked_data_type = Some("date".into());
    let attrs = vec![
        attr("a-note-id", "notes", "id", "blob", "one"),
        attr("a-note-text", "notes", "text", "blob", "one"),
        n,
        at,
        attr("a-note-done", "notes", "done", "blob", "one"),
        attr("a-note-tags", "notes", "tags", "blob", "many"),
        link("a-note-owner", "notes", "owner", "users", "notes", "one"),
        attr("a-user-id", "users", "id", "blob", "one"),
        attr("a-user-handle", "users", "handle", "blob", "one"),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

/// The id of note `i`: a uuid, a short text or a long one, by turns.
fn note_id(i: usize) -> String {
    match i % 3 {
        0 => format!("7c1e2f6a-0b3d-4e5f-8a9b-{i:012x}"),
        1 => format!("note-{i}"),
        _ => format!("a note id of more than twenty-two bytes, number {i}"),
    }
}

const NOTES: usize = 24;

/// A value for one field of a note. Few distinct values, so rows tie, leave
/// a filter and come back; and every kind a field may hold.
fn note_field(rng: &mut Rng, field: usize) -> (&'static str, Value) {
    match field {
        0 => (
            "a-note-text",
            match rng.below(5) {
                0 => val!("alpha"),
                1 => val!("beta, a text of more than twenty-two bytes"),
                2 => val!("gamma"),
                3 => Value::Null,
                _ => val!("alphabet"),
            },
        ),
        1 => (
            "a-note-n",
            match rng.below(7) {
                0 => Value::Null,
                1 => Value::from(2.5_f64),
                2 => Value::from(3.0_f64),
                n => Value::Int(n as i64 - 1),
            },
        ),
        2 => (
            "a-note-at",
            match rng.below(7) {
                0 => val!("2026-03-01T10:00:00Z"),
                1 => val!("2026-03-01T10:00:00.250Z"),
                2 => Value::Int(1_772_359_200_000),
                3 => Value::Int(1_772_359_200_250 + rng.below(3) as i64),
                4 => val!("not a date"),
                5 => Value::Null,
                _ => val!("2025-12-31T23:59:59Z"),
            },
        ),
        3 => ("a-note-done", Value::Bool(rng.below(2) == 0)),
        _ => ("a-note-tags", val!(["x", "y", "z"][rng.below(3)])),
    }
}

/// The queries held: every shape a kept answer takes, and some it does not.
fn note_queries() -> Vec<(&'static str, Value, Option<Value>)> {
    let cursor = |id: usize, t: i64| serde_json::json!([note_id(id), "a-note-id", note_id(id), t]);
    let page = |start: serde_json::Value, end: serde_json::Value, next: bool| {
        Value::from_json(&serde_json::json!({"notes": {
            "start-cursor": start, "end-cursor": end, "has-next-page?": next, "has-previous-page?": true
        }}))
    };
    vec![
        ("every note", val!({"notes": {}}), None),
        ("newest first", val!({"notes": {"$": {"order": {"serverCreatedAt": "desc"}}}}), None),
        ("oldest first, ten", val!({"notes": {"$": {"order": {"serverCreatedAt": "asc"}, "limit": 10}}}), None),
        ("newest first, the first seven", val!({"notes": {"$": {"order": {"serverCreatedAt": "desc"}, "first": 7}}}), None),
        ("by a number", val!({"notes": {"$": {"order": {"n": "asc"}}}}), None),
        ("by a number, greatest first, the last five", val!({"notes": {"$": {"order": {"n": "desc"}, "last": 5}}}), None),
        ("by a moment", val!({"notes": {"$": {"order": {"at": "asc"}}}}), None),
        ("by a moment, latest first, three", val!({"notes": {"$": {"order": {"at": "desc"}, "limit": 3}}}), None),
        ("by a text", val!({"notes": {"$": {"order": {"text": "asc"}, "limit": 12}}}), None),
        ("the done ones", val!({"notes": {"$": {"where": {"done": true}}}}), None),
        ("a number over two", val!({"notes": {"$": {"where": {"n": {"$gt": 2}}}}}), None),
        ("a number under three", val!({"notes": {"$": {"where": {"n": {"$lt": 3}}}}}), None),
        ("from a moment on", val!({"notes": {"$": {"where": {"at": {"$gte": "2026-03-01T10:00:00.000Z"}}}}}), None),
        ("at a moment", val!({"notes": {"$": {"where": {"at": 1_772_359_200_000_i64}}}}), None),
        ("not at a moment", val!({"notes": {"$": {"where": {"at": {"$not": "2026-03-01T10:00:00.000Z"}}}}}), None),
        (
            "at one of two moments, latest first, four",
            val!({"notes": {"$": {
                "where": {"at": {"$in": ["2026-03-01T10:00:00.000Z", 1_772_359_200_250_i64]}},
                "order": {"at": "desc"}, "limit": 4
            }}}),
            None,
        ),
        ("a text like", val!({"notes": {"$": {"where": {"text": {"$like": "alpha%"}}}}}), None),
        ("a text among", val!({"notes": {"$": {"where": {"text": {"$in": ["alpha", "gamma"]}}}}}), None),
        ("a text that is not", val!({"notes": {"$": {"where": {"text": {"$not": "gamma"}}}}}), None),
        ("with no text", val!({"notes": {"$": {"where": {"text": {"$isNull": true}}}}}), None),
        ("with a number", val!({"notes": {"$": {"where": {"n": {"$isNull": false}}}}}), None),
        ("a tag", val!({"notes": {"$": {"where": {"tags": "x"}}}}), None),
        ("done or over three", val!({"notes": {"$": {"where": {"or": [{"done": true}, {"n": {"$gte": 3}}]}}}}), None),
        ("done and a text", val!({"notes": {"$": {"where": {"and": [{"done": true}, {"text": "alpha"}]}}}}), None),
        (
            "not done, by a number, five",
            val!({"notes": {"$": {"where": {"done": false}, "order": {"n": "desc"}, "limit": 5}}}),
            None,
        ),
        (
            "done, newest first, four",
            val!({"notes": {"$": {"where": {"done": true}, "order": {"serverCreatedAt": "desc"}, "limit": 4}}}),
            None,
        ),
        (
            "one note by its id",
            Value::from_json(&serde_json::json!({"notes": {"$": {"where": {"id": note_id(4)}}}})),
            None,
        ),
        ("two fields", val!({"notes": {"$": {"fields": ["text", "n"], "order": {"n": "asc"}}}}), None),
        ("two types", val!({"notes": {"$": {"where": {"done": true}}}, "users": {}}), None),
        // A page the server cut: shown by the cursors it gave.
        (
            "a page after a cursor",
            val!({"notes": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 6, "after": ["x", "a-note-id", "x", 0_i64]}}}),
            Some(page(cursor(3, 1_000_010), cursor(20, 1_000_030), true)),
        ),
        // A tail whose page info names its order by the start cursor.
        (
            "a tail with page info",
            val!({"notes": {"$": {"order": {"serverCreatedAt": "asc"}, "last": 8}}}),
            Some(page(cursor(1, 1_000_001), cursor(9, 1_000_009), false)),
        ),
        // 1-hop linked queries: kept in step via the 1-hop parent-child link index.
        ("with their owners", val!({"notes": {"owner": {}}}), None),
        (
            "users with their newest notes",
            val!({"users": {"$": {"order": {"handle": "asc"}}, "notes": {"$": {"order": {"n": "desc"}, "limit": 3}}}}),
            None,
        ),
        // Cross-entity `where` filters: run whole each time.
        ("by their owner's handle", val!({"notes": {"$": {"where": {"owner.handle": "alice"}}}}), None),
        ("users with a note that is done", val!({"users": {"$": {"where": {"notes.done": true}}}}), None),
    ]
}

/// One query with its own store and its kept answer.
struct Held {
    name: &'static str,
    q: Value,
    page_info: Option<Value>,
    store: CompactStore,
    kept: compact::IncrementalQuery,
    last: compact::Snapshot,
    /// How often the answer came from the changes alone, and how often it
    /// was said to be the answer already given.
    patched: usize,
    same: usize,
    whole: usize,
}

impl Held {
    /// Bring the kept answer in step and hold it against the query run whole.
    fn check(&mut self, attrs: &AttrsStore, what: &str) {
        let was_kept = self.kept.is_kept();
        let whole_before = self.kept.whole_runs();
        let answer = self.kept.refresh(&mut self.store, &mut attrs.clone(), self.page_info.as_ref(), &self.q);
        match (&answer, self.kept.whole_runs() == whole_before) {
            (None, _) => self.same += 1,
            (Some(_), true) => self.patched += 1,
            (Some(_), false) => self.whole += 1,
        }
        if answer.is_none() {
            assert!(was_kept, "{}: {what}: only a kept answer can be the answer already given", self.name);
            // The answer it stands by is the one it last gave.
            let again = self.kept.answer().expect("a kept answer");
            assert_same_answer(&again, &self.last, self.name, what, "the answer given again");
        }
        let got = answer.unwrap_or_else(|| self.last.clone());
        let want = compact::query(&self.store, &mut attrs.clone(), self.page_info.as_ref(), &self.q);
        assert_same_answer(&got, &want, self.name, what, "the query run whole");
        self.last = got;
    }
}

/// The two answers are one answer: the same keys, the same rows in the same
/// order, each row the very triples the store holds, the same JSON to the
/// byte, and the same page info.
fn assert_same_answer(got: &compact::Snapshot, want: &compact::Snapshot, name: &str, what: &str, against: &str) {
    assert_eq!(got.data.len(), want.data.len(), "{name}: {what}: keys, against {against}");
    for ((got_key, got_rows), (want_key, want_rows)) in got.data.iter().zip(&want.data) {
        assert_eq!(got_key, want_key, "{name}: {what}");
        let same_ids = got_rows.len() == want_rows.len()
            && got_rows.rows.iter().zip(&want_rows.rows).all(|(g, w)| g.id == w.id);
        if !same_ids {
            let ids = |rows: &compact::Rows| (0..rows.len()).map(|i| rows.id(i).unwrap_or_default()).collect::<Vec<_>>();
            panic!(
                "{name}: {what}: the rows of {got_key} and their order, against {against}:\n  got  {:?}\n  want {:?}",
                ids(got_rows),
                ids(want_rows)
            );
        }
        for (i, (g, w)) in got_rows.rows.iter().zip(&want_rows.rows).enumerate() {
            assert!(
                std::sync::Arc::ptr_eq(&g.datoms, &w.datoms),
                "{name}: {what}: row {i} of {got_key} is not the triples the store holds, against {against}"
            );
            assert_eq!(g.children.len(), w.children.len(), "{name}: {what}: row {i}");
        }
    }
    // To the byte: what a subscriber is handed.
    let (got_json, want_json) = (got.to_json().to_string(), want.to_json().to_string());
    assert!(got_json == want_json, "{name}: {what}: against {against}:\n  got  {got_json}\n  want {want_json}");
    assert_eq!(got.page_info, want.page_info, "{name}: {what}: page info, against {against}");
}

/// One change, made to every held store alike.
enum Change {
    Delta(compact::TriplesDelta),
    /// The server restates its whole result with these changes made to it.
    Restated(Vec<(usize, Option<Vec<(&'static str, Value)>>)>),
    /// A pending write goes on, under this name.
    Write(u64, Vec<Vec<Value>>),
    /// A pending write comes off.
    Unwrite(u64),
    /// Every pending write comes off.
    DropPending,
    /// Nothing: the answer is asked for again.
    Nothing,
    /// A new page info arrives for the queries that have one.
    PageMoves(i64),
}

fn note_triples(i: usize, fields: &[(&'static str, Value)], t: i64) -> Vec<Vec<Value>> {
    let id = note_id(i);
    let mut triples = vec![vec![val!(id.as_str()), val!("a-note-id"), val!(id.as_str()), Value::Int(t)]];
    for (a, v) in fields {
        triples.push(vec![val!(id.as_str()), val!(*a), v.clone(), Value::Int(t)]);
    }
    triples
}

fn some_fields(rng: &mut Rng) -> Vec<(&'static str, Value)> {
    (0..1 + rng.below(4))
        .map(|_| {
            let field = rng.below(5);
            note_field(rng, field)
        })
        .collect()
}

fn some_change(rng: &mut Rng, clock: &mut i64, next_write: &mut u64, on: &mut Vec<u64>) -> Change {
    *clock += 1 + rng.below(3) as i64;
    // A time that ties with another row's now and then.
    let t = 1_000_000 + *clock - rng.below(2) as i64 * rng.below(3) as i64;
    match rng.below(24) {
        // The server: a note written (new or changed), by delta.
        0..=6 => Change::Delta(compact::TriplesDelta {
            base_version: 1,
            added: note_triples(rng.below(NOTES), &some_fields(rng), t),
            ..Default::default()
        }),
        // A field changed without its id triple restated.
        7..=9 => {
            let id = note_id(rng.below(NOTES));
            let field = rng.below(5);
            let (a, v) = note_field(rng, field);
            Change::Delta(compact::TriplesDelta {
                base_version: 1,
                added: vec![vec![val!(id.as_str()), val!(a), v, Value::Int(t)]],
                ..Default::default()
            })
        }
        // A note gone; a value retracted.
        10 | 11 => Change::Delta(compact::TriplesDelta {
            base_version: 1,
            removed_entities: vec![val!(note_id(rng.below(NOTES)).as_str())],
            ..Default::default()
        }),
        12 => {
            let id = note_id(rng.below(NOTES));
            let field = rng.below(5);
            let (a, v) = note_field(rng, field);
            Change::Delta(compact::TriplesDelta {
                base_version: 1,
                removed: vec![vec![val!(id.as_str()), val!(a), v]],
                ..Default::default()
            })
        }
        // Several notes at once: sometimes more than a patch takes.
        13 => {
            let many = if rng.below(3) == 0 { 66 + rng.below(8) } else { 2 + rng.below(8) };
            let first = rng.below(NOTES);
            let mut added = Vec::new();
            for i in 0..many {
                // Each a different note, so a large burst is one of more
                // than sixty-four entities.
                added.extend(note_triples((first + i) % (NOTES * 4), &some_fields(rng), t));
            }
            let removed_entities = (0..rng.below(4)).map(|_| val!(note_id(rng.below(NOTES * 4)).as_str())).collect();
            Change::Delta(compact::TriplesDelta {
                base_version: 1,
                added,
                removed_entities,
                ..Default::default()
            })
        }
        // The whole result restated, with a few rows written or gone.
        14 | 15 => Change::Restated(
            (0..rng.below(4))
                .map(|_| (rng.below(NOTES), (rng.below(4) != 0).then(|| some_fields(rng))))
                .collect(),
        ),
        // A local write: a note written, a field retracted, a note deleted.
        16..=19 => {
            let id = note_id(rng.below(NOTES + 6));
            let mut steps: Vec<Vec<Value>> = Vec::new();
            match rng.below(6) {
                0 => steps.push(vec![val!("delete-entity"), val!(id.as_str()), val!("notes")]),
                1 => {
                    let field = rng.below(5);
            let (a, v) = note_field(rng, field);
                    steps.push(vec![val!("retract-triple"), val!(id.as_str()), val!(a), v]);
                }
                _ => {
                    steps.push(vec![val!("add-triple"), val!(id.as_str()), val!("a-note-id"), val!(id.as_str())]);
                    for (a, v) in some_fields(rng) {
                        steps.push(vec![val!("add-triple"), val!(id.as_str()), val!(a), v]);
                    }
                }
            }
            *next_write += 1;
            on.push(*next_write);
            Change::Write(*next_write, steps)
        }
        20 | 21 if !on.is_empty() => Change::Unwrite(on.remove(rng.below(on.len()))),
        22 if rng.below(3) == 0 => {
            on.clear();
            Change::DropPending
        }
        23 if rng.below(4) == 0 => Change::PageMoves(t),
        // Also mutate users & note->owner links to stress 1-hop forward & reverse link indexes.
        _ => match rng.below(3) {
            0 => {
                let user = if rng.below(2) == 0 { "user-1" } else { "user-2" };
                let handle = if rng.below(2) == 0 { "alice" } else { "bob" };
                Change::Delta(compact::TriplesDelta {
                    base_version: 1,
                    added: vec![vec![val!(user), val!("a-user-handle"), val!(handle), Value::Int(t)]],
                    ..Default::default()
                })
            }
            1 => {
                let id = note_id(rng.below(NOTES));
                let owner = if rng.below(2) == 0 { "user-1" } else { "user-2" };
                Change::Delta(compact::TriplesDelta {
                    base_version: 1,
                    added: vec![
                        vec![val!(id.as_str()), val!("a-note-id"), val!(id.as_str()), Value::Int(t)],
                        vec![val!(id.as_str()), val!("a-note-owner"), val!(owner), Value::Int(t)],
                    ],
                    ..Default::default()
                })
            }
            _ => Change::Nothing,
        },
    }
}

impl Held {
    fn apply(&mut self, attrs: &AttrsStore, change: &Change, writes: &HashMap<u64, Vec<Vec<Value>>>) {
        match change {
            Change::Delta(delta) => {
                // A server change lands on the confirmed base: the pending
                // writes come off and go back on, as the client does it.
                let on: Vec<u64> = self.store.pending_writes().collect();
                self.store.drop_pending();
                self.store.apply_delta(attrs, delta);
                self.put_on(attrs, &on, writes);
            }
            Change::Restated(changes) => {
                let on: Vec<u64> = self.store.pending_writes().collect();
                self.store.drop_pending();
                let mut triples = self.store.all_triples();
                for (i, fields) in changes {
                    let id = val!(note_id(*i).as_str());
                    match fields {
                        None => triples.retain(|t| t[0] != id),
                        Some(fields) => {
                            for (a, v) in fields {
                                triples.retain(|t| !(t[0] == id && t[1] == val!(*a) && *a != "a-note-tags"));
                                triples.push(vec![id.clone(), val!(*a), v.clone(), Value::Int(1_000_000)]);
                            }
                            if !triples.iter().any(|t| t[0] == id && t[1] == val!("a-note-id")) {
                                triples.push(vec![id.clone(), val!("a-note-id"), id.clone(), Value::Int(1_000_000 + *i as i64)]);
                            }
                        }
                    }
                }
                // A result names an entity's triples together.
                triples.sort_by(|a, b| a[0].cmp(&b[0]));
                self.store.apply_result(attrs, &triples);
                self.put_on(attrs, &on, writes);
            }
            Change::Write(name, _) => self.put_on(attrs, &[*name], writes),
            Change::Unwrite(name) => {
                let again = self.store.remove_write(*name);
                self.put_on(attrs, &again, writes);
            }
            Change::DropPending => self.store.drop_pending(),
            Change::Nothing => {}
            Change::PageMoves(t) => {
                if let Some(page_info) = &mut self.page_info {
                    // The end of the page moves, as it does when a row
                    // arrives at the end of a tail.
                    let end = Value::from_json(&serde_json::json!([note_id(9), "a-note-id", note_id(9), *t]));
                    if let Some(Value::Object(key)) = page_info.as_object_mut().and_then(|pi| pi.get_mut("notes")) {
                        key.insert("end-cursor".to_string(), end);
                    }
                }
            }
        }
    }

    fn put_on(&mut self, attrs: &AttrsStore, names: &[u64], writes: &HashMap<u64, Vec<Vec<Value>>>) {
        for name in names {
            self.store.begin_write(*name);
            self.store.transact_in_place(&mut attrs.clone(), &writes[name]);
        }
    }
}

/// Every answer kept in step by its changes is, after every change, the
/// answer of the query run whole: the same rows, the same order, the same
/// shared triples, the same bytes. Held over six hundred random changes
/// (server deltas, results restated, pending writes put on and taken off,
/// bursts too large to patch from, a page whose cursors move), for filtered,
/// ordered and limited queries, and for queries that are not kept at all.
#[test]
fn an_answer_kept_in_step_is_the_query_run_whole_after_every_change() {
    let attrs = notes_world();
    let mut steps = 0usize;
    let mut totals: HashMap<&'static str, (usize, usize, usize)> = HashMap::new();
    for seed in 1..=2u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        // The server's first result: twenty notes and two users.
        let mut first = Vec::new();
        for i in 0..20 {
            first.extend(note_triples(i, &some_fields(&mut rng), 1_000_000 + i as i64));
        }
        for (user, handle) in [("user-1", "alice"), ("user-2", "bob")] {
            first.push(vec![val!(user), val!("a-user-id"), val!(user), Value::Int(900_000)]);
            first.push(vec![val!(user), val!("a-user-handle"), val!(handle), Value::Int(900_000)]);
        }
        for i in (0..20).step_by(3) {
            let owner = if i % 2 == 0 { "user-1" } else { "user-2" };
            first.push(vec![val!(note_id(i).as_str()), val!("a-note-owner"), val!(owner), Value::Int(1_000_000)]);
        }
        first.sort_by(|a, b| a[0].cmp(&b[0]));

        let mut held: Vec<Held> = note_queries()
            .into_iter()
            .map(|(name, q, page_info)| Held {
                name,
                q,
                page_info,
                store: CompactStore::from_triples(&attrs, &first, None, None),
                kept: compact::IncrementalQuery::new(),
                last: compact::Snapshot::default(),
                patched: 0,
                same: 0,
                whole: 0,
            })
            .collect();
        for h in &mut held {
            h.check(&attrs, &format!("seed {seed}, the first result"));
        }

        let (mut clock, mut next_write, mut on) = (100i64, 0u64, Vec::new());
        let mut writes: HashMap<u64, Vec<Vec<Value>>> = HashMap::new();
        for step in 0..300 {
            let change = some_change(&mut rng, &mut clock, &mut next_write, &mut on);
            if let Change::Write(name, write) = &change {
                writes.insert(*name, write.clone());
            }
            let what = format!("seed {seed}, step {step}");
            for h in &mut held {
                h.apply(&attrs, &change, &writes);
                h.check(&attrs, &what);
            }
            steps += 1;
        }
        for h in &held {
            let total = totals.entry(h.name).or_default();
            *total = (total.0 + h.patched, total.1 + h.same, total.2 + h.whole);
        }
    }
    assert!(steps >= 600, "{steps} changes were held");

    // The kept ones really were kept: nearly every answer came from the
    // changes alone, or was known to be the answer already given.
    let mut from_changes = 0;
    for (name, _, _) in note_queries() {
        let (patched, same, whole) = totals[name];
        let kept = !matches!(
            name,
            "by their owner's handle" | "users with a note that is done"
        );
        if kept {
            assert!(
                patched + same > whole * 4,
                "{name}: {patched} patched, {same} the same, {whole} run whole"
            );
            from_changes += patched;
        } else {
            assert_eq!((patched, same), (0, 0), "{name} is not a query a row decides alone");
        }
    }
    assert!(from_changes > 1_500, "only {from_changes} answers came from the changes alone");
}

/// A delta of one row into a result of thousands moves that row: no other
/// entity is read. Held by the work the answer does not do: the whole query
/// is run once, for the first answer, and never again.
#[test]
fn a_delta_of_one_row_patches_the_answer_and_runs_no_query() {
    let attrs = world();
    let mut store = CompactStore::from_triples(&attrs, &lines(5_000), None, None);
    let q = val!({"posts": {"$": {"order": {"serverCreatedAt": "desc"}, "limit": 50}}});
    let mut kept = compact::IncrementalQuery::new();
    let first = kept.refresh(&mut store, &mut attrs.clone(), None, &q).expect("the first answer");
    assert!(kept.is_kept());
    assert_eq!(first.rows("posts").map(|rows| rows.len()), Some(50));
    assert_eq!(kept.whole_runs(), 1);

    for i in 5_000..5_200i64 {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        store.apply_delta(
            &attrs,
            &compact::TriplesDelta {
                base_version: 1,
                added: line(&id, i, "a new line with a text of more than twenty-two bytes"),
                ..Default::default()
            },
        );
        let answer = kept.refresh(&mut store, &mut attrs.clone(), None, &q).expect("a new first row");
        let rows = answer.rows("posts").expect("posts");
        assert_eq!(rows.len(), 50);
        assert_eq!(rows.id(0).as_deref(), Some(id.as_str()), "the new line is the newest");
    }
    assert_eq!(kept.whole_runs(), 1, "two hundred deltas, and the query was never run whole again");

    // Nothing changed: nothing is computed, and the answer stands.
    assert!(kept.refresh(&mut store, &mut attrs.clone(), None, &q).is_none());
    // A row outside the fifty shown changes: the answer is as it was.
    store.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 1,
            added: vec![vec![
                val!("9b9f87d9-71cf-4756-9f48-5b8600000007"),
                val!("a-post-title"),
                val!("changed, far below the fold"),
                Value::Int(1_700_000_000_007),
            ]],
            ..Default::default()
        },
    );
    assert!(kept.refresh(&mut store, &mut attrs.clone(), None, &q).is_none());
    assert_eq!(kept.whole_runs(), 1);
}

/// 1-hop forward & reverse link queries stay incremental across parent updates,
/// child updates, link reassignments, and deletions; and a burst of 100 or of
/// 300 changes over 10,000 rows is followed by its changes (`whole_runs == 1`),
/// while one of more changes than half the rows kept is found whole.
#[test]
fn one_hop_links_and_adaptive_bursts_patch_incrementally_with_exact_parity() {
    let attrs = notes_world();
    let mut initial = Vec::new();
    for (u, handle) in [("user-1", "alice"), ("user-2", "bob")] {
        initial.push(vec![val!(u), val!("a-user-id"), val!(u), Value::Int(900_000)]);
        initial.push(vec![val!(u), val!("a-user-handle"), val!(handle), Value::Int(900_000)]);
    }
    for i in 0..40 {
        let id = note_id(i);
        let owner = if i % 2 == 0 { "user-1" } else { "user-2" };
        initial.push(vec![val!(id.as_str()), val!("a-note-id"), val!(id.as_str()), Value::Int(1_000_000 + i as i64)]);
        initial.push(vec![val!(id.as_str()), val!("a-note-n"), Value::Int(i as i64), Value::Int(1_000_000 + i as i64)]);
        initial.push(vec![val!(id.as_str()), val!("a-note-text"), val!("initial"), Value::Int(1_000_000 + i as i64)]);
        initial.push(vec![val!(id.as_str()), val!("a-note-owner"), val!(owner), Value::Int(1_000_000 + i as i64)]);
    }
    initial.sort_by(|a, b| a[0].cmp(&b[0]));

    // 1. Forward 1-hop link (`notes -> owner`)
    let q_fwd = val!({"notes": {"$": {"order": {"n": "desc"}, "limit": 10}, "owner": {}}});
    let mut store_fwd = CompactStore::from_triples(&attrs, &initial, Some(true), None);
    let mut kept_fwd = compact::IncrementalQuery::new();
    let first = kept_fwd.refresh(&mut store_fwd, &mut attrs.clone(), None, &q_fwd).unwrap();
    assert!(kept_fwd.is_kept());
    assert_eq!(kept_fwd.whole_runs(), 1);
    assert_same_answer(&first, &compact::query(&store_fwd, &mut attrs.clone(), None, &q_fwd), "fwd", "initial", "whole");

    // Rename child (user-1 -> alice-2): patches all referencing visible parents without whole run!
    store_fwd.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 1,
            added: vec![vec![val!("user-1"), val!("a-user-handle"), val!("alice-2"), Value::Int(2_000_001)]],
            ..Default::default()
        },
    );
    let after_child = kept_fwd.refresh(&mut store_fwd, &mut attrs.clone(), None, &q_fwd).expect("child changed");
    assert_eq!(kept_fwd.whole_runs(), 1);
    assert_same_answer(&after_child, &compact::query(&store_fwd, &mut attrs.clone(), None, &q_fwd), "fwd", "child rename", "whole");

    // Reassign top note's owner from user-2 to user-1.
    let top_note = note_id(39);
    store_fwd.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 2,
            added: vec![vec![val!(top_note.as_str()), val!("a-note-owner"), val!("user-1"), Value::Int(2_000_002)]],
            ..Default::default()
        },
    );
    let after_relink = kept_fwd.refresh(&mut store_fwd, &mut attrs.clone(), None, &q_fwd).expect("relink changed");
    assert_eq!(kept_fwd.whole_runs(), 1);
    assert_same_answer(&after_relink, &compact::query(&store_fwd, &mut attrs.clone(), None, &q_fwd), "fwd", "relink", "whole");

    // 2. Reverse 1-hop link (`users -> top 3 notes`)
    let q_rev = val!({"users": {"$": {"order": {"handle": "asc"}}, "notes": {"$": {"order": {"n": "desc"}, "limit": 3}}}});
    let mut store_rev = CompactStore::from_triples(&attrs, &initial, Some(true), None);
    let mut kept_rev = compact::IncrementalQuery::new();
    let first_rev = kept_rev.refresh(&mut store_rev, &mut attrs.clone(), None, &q_rev).unwrap();
    assert!(kept_rev.is_kept());
    assert_eq!(kept_rev.whole_runs(), 1);
    assert_same_answer(&first_rev, &compact::query(&store_rev, &mut attrs.clone(), None, &q_rev), "rev", "initial", "whole");

    // Update a note far below the top 3 of user-1 -> answer does NOT change (`None`) and `whole_runs` stays 1!
    let low_note = note_id(0);
    store_rev.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 1,
            added: vec![vec![val!(low_note.as_str()), val!("a-note-text"), val!("below fold"), Value::Int(2_000_003)]],
            ..Default::default()
        },
    );
    assert!(kept_rev.refresh(&mut store_rev, &mut attrs.clone(), None, &q_rev).is_none());
    assert_eq!(kept_rev.whole_runs(), 1);

    // Promote that note above every other note -> enters top 3 of user-1 incrementally!
    store_rev.apply_delta(
        &attrs,
        &compact::TriplesDelta {
            base_version: 2,
            added: vec![vec![val!(low_note.as_str()), val!("a-note-n"), Value::Int(999), Value::Int(2_000_004)]],
            ..Default::default()
        },
    );
    let after_promote = kept_rev.refresh(&mut store_rev, &mut attrs.clone(), None, &q_rev).expect("promoted");
    assert_eq!(kept_rev.whole_runs(), 1);
    assert_same_answer(&after_promote, &compact::query(&store_rev, &mut attrs.clone(), None, &q_rev), "rev", "promote", "whole");

    // 3. Bursts over N=10,000: following a change costs about what finding
    //    one row whole does, so 100 and 300 changed entities are followed
    //    (`whole_runs == 1`), and 6,000, more than half the rows kept, are
    //    not (`whole_runs == 2`).
    let post_attrs = world();
    let mut big_store = CompactStore::from_triples(&post_attrs, &lines(10_000), None, None);
    let q_big = val!({"posts": {"$": {"order": {"serverCreatedAt": "desc"}, "limit": 50}}});
    let mut kept_big = compact::IncrementalQuery::new();
    let _ = kept_big.refresh(&mut big_store, &mut post_attrs.clone(), None, &q_big).unwrap();
    assert_eq!(kept_big.whole_runs(), 1);

    let mut burst_100 = Vec::new();
    for i in 10_000..10_100i64 {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        burst_100.extend(line(&id, i, "adaptive burst line over twenty-two bytes"));
    }
    big_store.apply_delta(
        &post_attrs,
        &compact::TriplesDelta {
            base_version: 1,
            added: burst_100,
            ..Default::default()
        },
    );
    let after_100 = kept_big.refresh(&mut big_store, &mut post_attrs.clone(), None, &q_big).expect("100 burst");
    assert_eq!(kept_big.whole_runs(), 1, "100 dirty entities on 10k store must stay incremental");
    assert_same_answer(&after_100, &compact::query(&big_store, &mut post_attrs.clone(), None, &q_big), "adaptive", "100 burst", "whole");

    let mut burst_300 = Vec::new();
    for i in 10_100..10_400i64 {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        burst_300.extend(line(&id, i, "large burst line over twenty-two bytes"));
    }
    big_store.apply_delta(
        &post_attrs,
        &compact::TriplesDelta {
            base_version: 2,
            added: burst_300,
            ..Default::default()
        },
    );
    let after_300 = kept_big.refresh(&mut big_store, &mut post_attrs.clone(), None, &q_big).expect("300 burst");
    assert_eq!(kept_big.whole_runs(), 1, "300 changed entities over 10,400 rows are followed by their changes");
    assert_same_answer(&after_300, &compact::query(&big_store, &mut post_attrs.clone(), None, &q_big), "adaptive", "300 burst", "whole");

    let mut burst_6000 = Vec::new();
    for i in 10_400..16_400i64 {
        let id = format!("9b9f87d9-71cf-4756-9f48-5b86{i:08x}");
        burst_6000.extend(line(&id, i, "a burst of more than half the rows kept"));
    }
    big_store.apply_delta(
        &post_attrs,
        &compact::TriplesDelta {
            base_version: 3,
            added: burst_6000,
            ..Default::default()
        },
    );
    let after_6000 = kept_big.refresh(&mut big_store, &mut post_attrs.clone(), None, &q_big).expect("6000 burst");
    assert_eq!(kept_big.whole_runs(), 2, "more changes than half the rows kept: the query is run whole");
    assert_same_answer(&after_6000, &compact::query(&big_store, &mut post_attrs.clone(), None, &q_big), "adaptive", "6000 burst", "whole");
}
