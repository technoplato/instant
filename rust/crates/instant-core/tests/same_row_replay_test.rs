//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  ONE ROW, WRITTEN BY EVERYONE                                               │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Several devices can agree on a row without asking each other: each derives │
//! │  the row's id and every value from the same input, and writes it. Then no   │
//! │  lock is needed, and a write replayed days later does no harm.              │
//! │                                                                             │
//! │  These tests hold the store to that: the same write again changes nothing,  │
//! │  and two devices' writes leave one row in whatever order the steps land.    │
//! │  The last test shows the limit: a value the writers disagree on goes to     │
//! │  whoever comes last, so such a value cannot be part of the row.             │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-core/tests/same_row_replay_test.rs                        │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod common;

use instant_core::attrs::AttrsStore;
use instant_core::instaml::{self, TransformCtx};
use instant_core::instaql::{self, QueryCtx};
use instant_core::instatx::tx;
use instant_core::store::{
    all_map_values, create_store, get_all_triples, transact_in_place, Store,
};
use instant_core::val;
use instant_core::value::Value;
use std::collections::BTreeSet;

const ROW: &str = "7b1f3c52-6d0e-5a44-9a3b-0c9d1e2f3a4b";
const OWNER: &str = "0f6a2d18-3c47-5be9-8d21-6e5f4a3b2c1d";
const NEIGHBOR: &str = "c4e8a1b7-92d3-5f60-b1c2-d3e4f5a6b7c8";

type Step = Vec<Value>;

/// The steps that write [`ROW`] with `desc` and link it to its owner, each once.
fn write_row(attrs: &AttrsStore, desc: &str) -> Vec<Step> {
    let row = tx("bookshelves", ROW)
        .update(val!({"name": "one shelf", "desc": desc, "order": 7}))
        .link(val!({"users": OWNER}));
    let ctx = TransformCtx {
        attrs_store: attrs,
        schema: None,
        stores: None,
    };
    let steps: BTreeSet<Step> = instaml::transform(&ctx, &[row]).into_iter().collect();
    steps.into_iter().collect()
}

/// A store that already holds the row's owner and a neighbor nothing here may touch.
fn small_store() -> (Store, AttrsStore) {
    let mut attrs = common::load_zeneca_attrs();
    let mut store = create_store(&attrs, &[], None, None);
    let ctx = TransformCtx {
        attrs_store: &attrs,
        schema: None,
        stores: None,
    };
    let rows = [
        tx("users", OWNER).update(val!({"handle": "owner"})),
        tx("bookshelves", NEIGHBOR).update(val!({"name": "neighbor", "order": 1})),
    ];
    let steps = instaml::transform(&ctx, &rows);
    transact_in_place(&mut store, &mut attrs, &steps);
    (store, attrs)
}

/// Every fact in the store, without the local time each was first seen.
fn facts(store: &Store) -> BTreeSet<Step> {
    let facts = |triples: Vec<Step>| -> BTreeSet<Step> {
        triples.into_iter().map(|t| t[..3].to_vec()).collect()
    };
    let by_row = facts(get_all_triples(store));
    let by_attr = facts(all_map_values(&store.aev, 3));
    assert_eq!(by_row, by_attr, "both indexes hold the same facts");
    by_row
}

/// Each step in a transaction of its own, as writes from several devices arrive.
fn land<'a>(base: &Store, attrs: &AttrsStore, steps: impl IntoIterator<Item = &'a Step>) -> Store {
    let (mut store, mut attrs) = (base.working_copy(), attrs.clone());
    for step in steps {
        transact_in_place(&mut store, &mut attrs, std::slice::from_ref(step));
    }
    store
}

/// Every order `items` can come in.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.is_empty() {
        return vec![vec![]];
    }
    let mut all = vec![];
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

/// Every way two devices' steps can mix while each device's own order holds.
fn mixes<'a, T>(a: &'a [T], b: &'a [T]) -> Vec<Vec<&'a T>> {
    let (Some((first_a, rest_a)), Some((first_b, rest_b))) = (a.split_first(), b.split_first())
    else {
        return vec![a.iter().chain(b).collect()];
    };
    let from_a = mixes(rest_a, b).into_iter().map(|rest| (first_a, rest));
    let from_b = mixes(a, rest_b).into_iter().map(|rest| (first_b, rest));
    let put_first = |(first, rest): (&'a T, Vec<&'a T>)| [vec![first], rest].concat();
    from_a.chain(from_b).map(put_first).collect()
}

#[test]
fn writing_the_same_row_again_changes_nothing() {
    let (base, attrs) = small_store();
    let write = write_row(&attrs, "from the shared input");
    let once = land(&base, &attrs, &write);
    let again = land(&once, &attrs, write.iter().chain(&write));

    // With the times: a replay does not make the row look newer either.
    let all = |store: &Store| -> BTreeSet<Step> { get_all_triples(store).into_iter().collect() };
    assert_eq!(all(&again), all(&once));
    assert_eq!(facts(&once).len(), facts(&base).len() + write.len());

    let mut ctx = QueryCtx {
        store: again,
        attrs_store: attrs,
        page_info: None,
    };
    let query = val!({"bookshelves": {"$": {"where": {"id": ROW}}, "users": {}}});
    let read = instaql::query(&mut ctx, &query).data;
    let list = |of: &Value, key: &str| of.get(key).and_then(|v| v.as_array().cloned());
    let rows = list(&read, "bookshelves").expect("the shelves");
    assert_eq!(rows.len(), 1, "one row: {read:?}");
    assert_eq!(rows[0].get("name"), Some(&val!("one shelf")));
    let owners = list(&rows[0], "users").expect("the linked owner");
    assert_eq!(
        owners.len(),
        1,
        "one link, not one for each write: {read:?}"
    );
}

#[test]
fn two_devices_leave_one_row_in_whatever_order_their_steps_land() {
    let (base, attrs) = small_store();
    let write = write_row(&attrs, "from the shared input");
    assert_eq!(write.len(), 5, "id, three values and a link");
    let expected = facts(&land(&base, &attrs, &write));

    let mut tried = 0;
    for other in orders(&write) {
        for steps in mixes(&write, &other) {
            let got = facts(&land(&base, &attrs, steps.iter().copied()));
            assert_eq!(got, expected, "after {steps:?}");
            tried += 1;
        }
    }
    // 120 orders of one device's five steps, each mixed 252 ways with the other's.
    assert_eq!(tried, 120 * 252);
}

#[test]
fn a_value_the_writers_disagree_on_goes_to_the_last_one() {
    let (base, attrs) = small_store();
    let mine = write_row(&attrs, "mine");
    let yours = write_row(&attrs, "yours");
    let mine_last = facts(&land(&base, &attrs, yours.iter().chain(&mine)));
    let yours_last = facts(&land(&base, &attrs, mine.iter().chain(&yours)));

    assert_eq!(mine_last, facts(&land(&base, &attrs, &mine)));
    assert_eq!(yours_last, facts(&land(&base, &attrs, &yours)));
    assert_ne!(mine_last, yours_last);
    assert_eq!(
        mine_last.len(),
        yours_last.len(),
        "still one row, with one desc"
    );
}
