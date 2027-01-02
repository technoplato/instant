//! A linked query's answer kept in step by what changed, held against the
//! same query run whole after every one of thousands of random changes.
//!
//! `compact_store_parity.rs` holds flat queries this way, and two linked
//! ones over twenty notes and two users. Here the links are the subject: a
//! link to one and a link to many, read from either end, with a limit on the
//! parents, a limit, an order and a filter on the children, two links in one
//! query and two keys in one query; and the changes that move a row across a
//! link: a link set, moved, taken off or left dangling, a linked row
//! renamed, deleted and made again, a link that names a row of another kind,
//! bursts too large to patch from, results restated, and pending writes put
//! on and taken off.

use std::collections::HashMap;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore};
use instant_core::val;
use instant_core::value::Value;

fn attr(id: &str, etype: &str, label: &str, value_type: &str, cardinality: &str) -> InstantDBAttr {
    InstantDBAttr {
        id: id.into(),
        value_type: value_type.into(),
        cardinality: cardinality.into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: None,
        unique: label == "id",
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

/// Teams, their members, and the badges members hold. A member has one team
/// (a link to one) and any number of badges (a link to many).
fn world() -> AttrsStore {
    let mut rank = attr("a-member-rank", "members", "rank", "blob", "one");
    rank.checked_data_type = Some("number".into());
    let attrs = vec![
        attr("a-team-id", "teams", "id", "blob", "one"),
        attr("a-team-name", "teams", "name", "blob", "one"),
        attr("a-member-id", "members", "id", "blob", "one"),
        attr("a-member-name", "members", "name", "blob", "one"),
        rank,
        attr("a-member-active", "members", "active", "blob", "one"),
        link("a-member-team", "members", "team", "teams", "members", "one"),
        link("a-member-badges", "members", "badges", "badges", "holders", "many"),
        attr("a-badge-id", "badges", "id", "blob", "one"),
        attr("a-badge-name", "badges", "name", "blob", "one"),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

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
}

const MEMBERS: usize = 14;
/// One more team than the first result holds: a link may name a team that
/// is not there yet, and the team may come later.
const TEAMS: usize = 5;
const BADGES: usize = 4;

/// A uuid, a short text or a long one, by turns.
fn member(i: usize) -> String {
    match i % 3 {
        0 => format!("5d2e2f6a-0b3d-4e5f-8a9b-{i:012x}"),
        1 => format!("member-{i}"),
        _ => format!("a member id of more than twenty-two bytes, number {i}"),
    }
}

fn team(i: usize) -> String {
    match i % 2 {
        0 => format!("team-{i}"),
        _ => format!("9a1e2f6a-0b3d-4e5f-8a9b-{i:012x}"),
    }
}

fn badge(i: usize) -> String {
    format!("badge-{i}")
}

/// A value for one field of a member. Few distinct values, so rows tie,
/// leave a filter and come back.
fn member_field(rng: &mut Rng) -> (&'static str, Value) {
    match rng.below(3) {
        0 => (
            "a-member-name",
            match rng.below(4) {
                0 => val!("ada"),
                1 => val!("grace, a name of more than twenty-two bytes"),
                2 => Value::Null,
                _ => val!("linus"),
            },
        ),
        1 => (
            "a-member-rank",
            match rng.below(6) {
                0 => Value::Null,
                1 => Value::from(2.5_f64),
                n => Value::Int(n as i64),
            },
        ),
        _ => ("a-member-active", Value::Bool(rng.below(3) != 0)),
    }
}

fn some_name(rng: &mut Rng) -> Value {
    match rng.below(5) {
        0 => val!("red"),
        1 => val!("green"),
        2 => val!("blue, a name of more than twenty-two bytes"),
        3 => Value::Null,
        _ => val!("amber"),
    }
}

fn member_triples(rng: &mut Rng, i: usize, t: i64) -> Vec<Vec<Value>> {
    let id = member(i);
    let mut triples = vec![vec![val!(id.as_str()), val!("a-member-id"), val!(id.as_str()), Value::Int(t)]];
    for _ in 0..1 + rng.below(3) {
        let (a, v) = member_field(rng);
        triples.push(vec![val!(id.as_str()), val!(a), v, Value::Int(t)]);
    }
    triples
}

/// The queries held. The second part says whether the answer is one that
/// is kept in step (the rest are run whole each time, and held too).
fn queries() -> Vec<(&'static str, Value, bool)> {
    vec![
        ("members with their team", val!({"members": {"team": {}}}), true),
        (
            "the four highest members with their team",
            val!({"members": {"$": {"order": {"rank": "desc"}, "limit": 4}, "team": {}}}),
            true,
        ),
        ("teams with their members", val!({"teams": {"members": {}}}), true),
        (
            "the first two teams with their two lowest active members",
            val!({"teams": {
                "$": {"order": {"name": "asc"}, "limit": 2},
                "members": {"$": {"where": {"active": true}, "order": {"rank": "asc"}, "limit": 2}}
            }}),
            true,
        ),
        (
            "active members with their last two badges",
            val!({"members": {
                "$": {"where": {"active": true}},
                "badges": {"$": {"order": {"name": "desc"}, "limit": 2}}
            }}),
            true,
        ),
        (
            "badges with their three highest holders",
            val!({"badges": {"holders": {"$": {"order": {"rank": "desc"}, "limit": 3}}}}),
            true,
        ),
        (
            "five members with their team and badges",
            val!({"members": {"$": {"limit": 5}, "team": {}, "badges": {}}}),
            true,
        ),
        (
            "teams with members, and badges with holders",
            val!({"teams": {"members": {}}, "badges": {"holders": {}}}),
            true,
        ),
        (
            "teams with their members of no name",
            val!({"teams": {"members": {"$": {"where": {"name": {"$isNull": true}}}}}}),
            true,
        ),
        (
            "the lowest member with its team if that is red",
            val!({"members": {"$": {"order": {"rank": "asc"}, "limit": 1}, "team": {"$": {"where": {"name": "red"}}}}}),
            true,
        ),
        // Two links deep: run whole each time.
        ("teams with members with badges", val!({"teams": {"members": {"badges": {}}}}), false),
        // A filter across a link: run whole each time.
        ("members of the red team", val!({"members": {"$": {"where": {"team.name": "red"}}, "team": {}}}), false),
    ]
}

/// One query with its own store and its kept answer.
struct Held {
    name: &'static str,
    q: Value,
    store: CompactStore,
    kept: compact::IncrementalQuery,
    last: compact::Snapshot,
    patched: usize,
    same: usize,
    whole: usize,
}

impl Held {
    /// Bring the kept answer in step and hold it against the query run whole.
    fn check(&mut self, attrs: &AttrsStore, what: &str) {
        let was_kept = self.kept.is_kept();
        let whole_before = self.kept.whole_runs();
        let answer = self.kept.refresh(&mut self.store, &mut attrs.clone(), None, &self.q);
        match (&answer, self.kept.whole_runs() == whole_before) {
            (None, _) => self.same += 1,
            (Some(_), true) => self.patched += 1,
            (Some(_), false) => self.whole += 1,
        }
        if answer.is_none() {
            assert!(was_kept, "{}: {what}: only a kept answer can be the answer already given", self.name);
            let again = self.kept.answer().expect("a kept answer");
            assert_same_answer(&again, &self.last, self.name, what, "the answer given again");
        }
        let got = answer.unwrap_or_else(|| self.last.clone());
        let want = compact::query(&self.store, &mut attrs.clone(), None, &self.q);
        assert_same_answer(&got, &want, self.name, what, "the query run whole");
        self.last = got;
    }

    fn put_on(&mut self, attrs: &AttrsStore, names: &[u64], writes: &HashMap<u64, Vec<Vec<Value>>>) {
        for name in names {
            self.store.begin_write(*name);
            self.store.transact_in_place(&mut attrs.clone(), &writes[name]);
        }
    }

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
            Change::Restated { gone, set } => {
                let on: Vec<u64> = self.store.pending_writes().collect();
                self.store.drop_pending();
                let mut triples = self.store.all_triples();
                for id in gone {
                    let id = val!(id.as_str());
                    triples.retain(|t| t[0] != id);
                }
                for (id, a, v) in set {
                    let id = val!(id.as_str());
                    // Only where the entity is in the result: a triple of an
                    // entity with no id triple is no row of anything.
                    if triples.iter().any(|t| t[0] == id) {
                        triples.retain(|t| !(t[0] == id && t[1] == val!(*a)));
                        triples.push(vec![id, val!(*a), v.clone(), Value::Int(1_000_000)]);
                    }
                }
                // A result names an entity's triples together.
                triples.sort_by(|a, b| a[0].cmp(&b[0]));
                self.store.apply_result(attrs, &triples);
                self.put_on(attrs, &on, writes);
            }
            Change::Write(name) => self.put_on(attrs, &[*name], writes),
            Change::Unwrite(name) => {
                let again = self.store.remove_write(*name);
                self.put_on(attrs, &again, writes);
            }
            Change::DropPending => self.store.drop_pending(),
            Change::Nothing => {}
        }
    }
}

/// The two answers are one answer: the same keys, the same rows in the same
/// order at both levels, each row the very triples the store holds, the same
/// JSON to the byte.
fn assert_same_answer(got: &compact::Snapshot, want: &compact::Snapshot, name: &str, what: &str, against: &str) {
    assert_eq!(got.data.len(), want.data.len(), "{name}: {what}: keys, against {against}");
    for ((got_key, got_rows), (want_key, want_rows)) in got.data.iter().zip(&want.data) {
        assert_eq!(got_key, want_key, "{name}: {what}");
        let ids = |rows: &compact::Rows| (0..rows.len()).map(|i| rows.id(i).unwrap_or_default()).collect::<Vec<_>>();
        assert_eq!(
            ids(got_rows),
            ids(want_rows),
            "{name}: {what}: the rows of {got_key} and their order, against {against}"
        );
        for (i, (g, w)) in got_rows.rows.iter().zip(want_rows.rows.iter()).enumerate() {
            assert!(
                std::sync::Arc::ptr_eq(&g.datoms, &w.datoms),
                "{name}: {what}: row {i} of {got_key} is not the triples the store holds, against {against}"
            );
            assert_eq!(g.children.len(), w.children.len(), "{name}: {what}: row {i}: links");
            for (gc, wc) in g.children.iter().zip(&w.children) {
                assert_eq!(gc.label, wc.label, "{name}: {what}: row {i}");
                assert_eq!(gc.singular, wc.singular, "{name}: {what}: row {i}: {}", gc.label);
                assert_eq!(gc.holds_one, wc.holds_one, "{name}: {what}: row {i}: {}", gc.label);
                assert_eq!(
                    ids(&gc.rows),
                    ids(&wc.rows),
                    "{name}: {what}: row {i} of {got_key}: its {} and their order, against {against}",
                    gc.label
                );
                for (gr, wr) in gc.rows.rows.iter().zip(wc.rows.rows.iter()) {
                    assert!(
                        std::sync::Arc::ptr_eq(&gr.datoms, &wr.datoms),
                        "{name}: {what}: row {i} of {got_key}: one of its {} is not the triples the store holds, against {against}",
                        gc.label
                    );
                }
            }
        }
    }
    // To the byte: what a subscriber is handed.
    let (got_json, want_json) = (got.to_json().to_string(), want.to_json().to_string());
    assert!(got_json == want_json, "{name}: {what}: against {against}:\n  got  {got_json}\n  want {want_json}");
}

/// One change, made to every held store alike.
enum Change {
    Delta(compact::TriplesDelta),
    /// The server restates its whole result, with these entities gone and
    /// these triples set.
    Restated {
        gone: Vec<String>,
        set: Vec<(String, &'static str, Value)>,
    },
    /// A pending write goes on, under this name.
    Write(u64),
    /// A pending write comes off.
    Unwrite(u64),
    /// Every pending write comes off.
    DropPending,
    /// Nothing: the answer is asked for again.
    Nothing,
}

fn delta(added: Vec<Vec<Value>>, removed: Vec<Vec<Value>>, removed_entities: Vec<Value>) -> Change {
    Change::Delta(compact::TriplesDelta {
        base_version: 1,
        added,
        removed,
        removed_entities,
        ..Default::default()
    })
}

/// A row of any kind: a member mostly, a team or a badge now and then.
fn any_id(rng: &mut Rng) -> String {
    match rng.below(6) {
        0 => team(rng.below(TEAMS)),
        1 => badge(rng.below(BADGES)),
        _ => member(rng.below(MEMBERS)),
    }
}

fn some_change(
    rng: &mut Rng,
    clock: &mut i64,
    next_write: &mut u64,
    on: &mut Vec<u64>,
    writes: &mut HashMap<u64, Vec<Vec<Value>>>,
) -> Change {
    *clock += 1 + rng.below(3) as i64;
    // A time that ties with another row's now and then.
    let t = 1_000_000 + *clock - rng.below(2) as i64 * rng.below(3) as i64;
    let time = Value::Int(t);
    match rng.below(32) {
        // A member written (new or changed).
        0..=4 => {
            let i = rng.below(MEMBERS + 3);
            delta(member_triples(rng, i, t), vec![], vec![])
        }
        // A field changed without the id triple restated.
        5 | 6 => {
            let id = member(rng.below(MEMBERS));
            let (a, v) = member_field(rng);
            delta(vec![vec![val!(id.as_str()), val!(a), v, time]], vec![], vec![])
        }
        // A member gone.
        7 => delta(vec![], vec![], vec![val!(member(rng.below(MEMBERS)).as_str())]),
        // A value retracted.
        8 => {
            let id = member(rng.below(MEMBERS));
            let (a, v) = member_field(rng);
            delta(vec![], vec![vec![val!(id.as_str()), val!(a), v]], vec![])
        }
        // A member joins a team: one that is there, or one that is not yet.
        9..=12 => {
            let id = member(rng.below(MEMBERS));
            let to = team(rng.below(TEAMS));
            let mut removed = vec![];
            if rng.below(2) == 0 {
                // The server says which team it left.
                removed.push(vec![val!(id.as_str()), val!("a-member-team"), val!(team(rng.below(TEAMS)).as_str())]);
            }
            delta(vec![vec![val!(id.as_str()), val!("a-member-team"), val!(to.as_str()), time]], removed, vec![])
        }
        // A member leaves a team.
        13 => {
            let id = member(rng.below(MEMBERS));
            delta(vec![], vec![vec![val!(id.as_str()), val!("a-member-team"), val!(team(rng.below(TEAMS)).as_str())]], vec![])
        }
        // A badge given, and one taken.
        14..=16 => {
            let id = member(rng.below(MEMBERS));
            delta(
                vec![vec![val!(id.as_str()), val!("a-member-badges"), val!(badge(rng.below(BADGES)).as_str()), time]],
                vec![],
                vec![],
            )
        }
        17 => {
            let id = member(rng.below(MEMBERS));
            delta(vec![], vec![vec![val!(id.as_str()), val!("a-member-badges"), val!(badge(rng.below(BADGES)).as_str())]], vec![])
        }
        // A team made or renamed; a team gone (its members still name it).
        18 | 19 => {
            let id = team(rng.below(TEAMS));
            let mut added = vec![vec![val!(id.as_str()), val!("a-team-name"), some_name(rng), time.clone()]];
            if rng.below(2) == 0 {
                added.insert(0, vec![val!(id.as_str()), val!("a-team-id"), val!(id.as_str()), time]);
            }
            delta(added, vec![], vec![])
        }
        20 => delta(vec![], vec![], vec![val!(team(rng.below(TEAMS)).as_str())]),
        // A badge made or renamed; a badge gone.
        21 => {
            let id = badge(rng.below(BADGES));
            delta(
                vec![
                    vec![val!(id.as_str()), val!("a-badge-id"), val!(id.as_str()), time.clone()],
                    vec![val!(id.as_str()), val!("a-badge-name"), some_name(rng), time],
                ],
                vec![],
                vec![],
            )
        }
        22 => delta(vec![], vec![], vec![val!(badge(rng.below(BADGES)).as_str())]),
        // A link that names a row of another kind, or its own row.
        23 => {
            let id = member(rng.below(MEMBERS));
            let to = match rng.below(3) {
                0 => badge(rng.below(BADGES)),
                1 => member(rng.below(MEMBERS)),
                _ => id.clone(),
            };
            let a = if rng.below(2) == 0 { "a-member-team" } else { "a-member-badges" };
            delta(vec![vec![val!(id.as_str()), val!(a), val!(to.as_str()), time]], vec![], vec![])
        }
        // Several members at once, each with a team: sometimes more than a
        // patch takes.
        24 => {
            let many = if rng.below(3) == 0 { 66 + rng.below(8) } else { 2 + rng.below(8) };
            let first = rng.below(MEMBERS);
            let mut added = Vec::new();
            for i in 0..many {
                let i = (first + i) % (MEMBERS * 6);
                added.extend(member_triples(rng, i, t));
                if rng.below(3) != 0 {
                    let id = member(i);
                    added.push(vec![val!(id.as_str()), val!("a-member-team"), val!(team(rng.below(TEAMS)).as_str()), time.clone()]);
                }
            }
            let removed_entities = (0..rng.below(4)).map(|_| val!(member(rng.below(MEMBERS * 6)).as_str())).collect();
            delta(added, vec![], removed_entities)
        }
        // The whole result restated, with a few rows gone or changed.
        25 | 26 => {
            let gone = (0..rng.below(3)).map(|_| any_id(rng)).collect();
            let set = (0..rng.below(4))
                .map(|_| match rng.below(4) {
                    0 => (team(rng.below(TEAMS)), "a-team-name", some_name(rng)),
                    1 => (member(rng.below(MEMBERS)), "a-member-team", val!(team(rng.below(TEAMS)).as_str())),
                    _ => {
                        let (a, v) = member_field(rng);
                        (member(rng.below(MEMBERS)), a, v)
                    }
                })
                .collect();
            Change::Restated { gone, set }
        }
        // A local write: fields, links set and taken off, rows deleted.
        27..=29 => {
            let mut steps: Vec<Vec<Value>> = Vec::new();
            for _ in 0..1 + rng.below(3) {
                let id = member(rng.below(MEMBERS + 2));
                match rng.below(9) {
                    0 => steps.push(vec![val!("delete-entity"), val!(id.as_str()), val!("members")]),
                    1 => steps.push(vec![val!("delete-entity"), val!(team(rng.below(TEAMS)).as_str()), val!("teams")]),
                    2 => {
                        let (a, v) = member_field(rng);
                        steps.push(vec![val!("retract-triple"), val!(id.as_str()), val!(a), v]);
                    }
                    3 => steps.push(vec![
                        val!("retract-triple"),
                        val!(id.as_str()),
                        val!("a-member-team"),
                        val!(team(rng.below(TEAMS)).as_str()),
                    ]),
                    4 | 5 => steps.push(vec![
                        val!("add-triple"),
                        val!(id.as_str()),
                        val!("a-member-team"),
                        val!(team(rng.below(TEAMS)).as_str()),
                    ]),
                    6 => steps.push(vec![
                        val!("add-triple"),
                        val!(id.as_str()),
                        val!("a-member-badges"),
                        val!(badge(rng.below(BADGES)).as_str()),
                    ]),
                    7 => {
                        let team = team(rng.below(TEAMS));
                        steps.push(vec![val!("add-triple"), val!(team.as_str()), val!("a-team-id"), val!(team.as_str())]);
                        steps.push(vec![val!("add-triple"), val!(team.as_str()), val!("a-team-name"), some_name(rng)]);
                    }
                    _ => {
                        steps.push(vec![val!("add-triple"), val!(id.as_str()), val!("a-member-id"), val!(id.as_str())]);
                        let (a, v) = member_field(rng);
                        steps.push(vec![val!("add-triple"), val!(id.as_str()), val!(a), v]);
                    }
                }
            }
            *next_write += 1;
            on.push(*next_write);
            writes.insert(*next_write, steps);
            Change::Write(*next_write)
        }
        30 if !on.is_empty() => Change::Unwrite(on.remove(rng.below(on.len()))),
        31 if rng.below(3) == 0 => {
            on.clear();
            Change::DropPending
        }
        _ => Change::Nothing,
    }
}

/// The server's first result: the members, all teams but the last, the
/// badges, and links between them.
fn first_result(rng: &mut Rng) -> Vec<Vec<Value>> {
    let mut first = Vec::new();
    for i in 0..MEMBERS {
        first.extend(member_triples(rng, i, 1_000_000 + i as i64));
        let id = member(i);
        if i % 4 != 3 {
            first.push(vec![
                val!(id.as_str()),
                val!("a-member-team"),
                val!(team(rng.below(TEAMS)).as_str()),
                Value::Int(1_000_000),
            ]);
        }
        for b in 0..BADGES {
            if rng.below(3) == 0 {
                first.push(vec![val!(id.as_str()), val!("a-member-badges"), val!(badge(b).as_str()), Value::Int(1_000_000)]);
            }
        }
    }
    for i in 0..TEAMS - 1 {
        let id = team(i);
        first.push(vec![val!(id.as_str()), val!("a-team-id"), val!(id.as_str()), Value::Int(900_000 + i as i64 % 2)]);
        first.push(vec![val!(id.as_str()), val!("a-team-name"), some_name(rng), Value::Int(900_000)]);
    }
    for i in 0..BADGES {
        let id = badge(i);
        first.push(vec![val!(id.as_str()), val!("a-badge-id"), val!(id.as_str()), Value::Int(800_000)]);
        first.push(vec![val!(id.as_str()), val!("a-badge-name"), some_name(rng), Value::Int(800_000)]);
    }
    first.sort_by(|a, b| a[0].cmp(&b[0]));
    first
}

/// Every linked answer kept in step by its changes is, after every change,
/// the answer of the query run whole: the same rows in the same order at
/// both levels, the same shared triples, the same bytes. Held over eight
/// seeds of four hundred random changes each, with and without the store
/// reading a link to one as one row.
#[test]
fn a_linked_answer_kept_in_step_is_the_query_run_whole_after_every_change() {
    let attrs = world();
    let mut steps = 0usize;
    let mut totals: HashMap<&'static str, (usize, usize, usize)> = HashMap::new();
    for seed in 1..=8u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let first = first_result(&mut rng);
        // By turns: a link to one is shown as a list, and as one row.
        let cardinality_inference = (seed % 2 == 0).then_some(true);
        let mut held: Vec<Held> = queries()
            .into_iter()
            .map(|(name, q, _)| Held {
                name,
                q,
                store: CompactStore::from_triples(&attrs, &first, cardinality_inference, None),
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
        for step in 0..400 {
            let change = some_change(&mut rng, &mut clock, &mut next_write, &mut on, &mut writes);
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
    assert!(steps >= 3_200, "{steps} changes were held");

    // The kept ones really were kept: most answers came from the changes
    // alone, or were known to be the answer already given.
    let mut from_changes = 0;
    for (name, _, kept) in queries() {
        let (patched, same, whole) = totals[name];
        if kept {
            assert!(
                patched + same > whole * 2,
                "{name}: {patched} patched, {same} the same, {whole} run whole"
            );
            from_changes += patched;
        } else {
            assert_eq!((patched, same), (0, 0), "{name} is not a query its rows decide alone");
        }
    }
    assert!(from_changes > 5_000, "only {from_changes} answers came from the changes alone");
}
