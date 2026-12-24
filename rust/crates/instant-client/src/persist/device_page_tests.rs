//! A read that carries a page hands over the page, and not its namespace.
//!
//! Every read here is asked as a host asks it, in text: a store that does
//! not know pages reads the same text and hands over the namespace.

use serde_json::json;

use super::*;
use crate::persist::Store;

fn item(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn note(n: u32) -> String {
    format!("00000000-0000-4000-9000-{n:012}")
}

fn fact(attr: &str, value: serde_json::Value) -> Fact {
    Fact {
        attr: Arc::from(attr),
        value: SVal::from_value(&Value::from_json(&value)),
        time: 7,
    }
}

/// What item `n` holds: a number that orders it, a kind, and a file unless
/// its number ends in 3.
fn item_facts(n: u32, at: serde_json::Value) -> (Eid, Vec<Fact>) {
    let id = item(n);
    let mut facts = vec![
        fact("items/id", json!(id)),
        fact("items/at", at),
        fact(
            "items/kind",
            json!(if n % 3 == 0 { "image" } else { "audio" }),
        ),
    ];
    if n % 10 != 3 {
        facts.push(fact("items/file", json!(format!("file-{n}"))));
    }
    (eid(&id), facts)
}

/// Forty items, item `n` at `1000 + n`. Items 3, 13, 23 and 33 hold no file.
fn seeded() -> Store {
    let mut store = Store::open_in_memory().expect("open");
    store
        .write(|tx| tx.device_import((0..40).map(|n| item_facts(n, json!(1000 + n))).collect()))
        .expect("import");
    store
}

fn items(numbers: &[u32]) -> Vec<String> {
    let mut ids: Vec<String> = numbers.iter().map(|n| item(*n)).collect();
    ids.sort();
    ids
}

fn ids(rows: &Rows) -> Vec<String> {
    let mut ids: Vec<String> = rows
        .entities
        .iter()
        .filter_map(|(id, _)| id.to_text())
        .collect();
    ids.sort();
    ids
}

fn scope(json: serde_json::Value) -> Scope {
    Scope::from_json(&json).expect("a scope")
}

/// The ids a host's read of `json` is handed.
fn read(store: &mut Store, json: serde_json::Value) -> Vec<String> {
    ids(&store.device_read(&scope(json)).expect("read"))
}

fn paged(page: serde_json::Value) -> serde_json::Value {
    json!({"ns": "items", "page": page})
}

fn catalog() -> AttrsStore {
    let attrs: Vec<instant_core::attrs::InstantDBAttr> = serde_json::from_value(json!([
        {"id": "a-item-id", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f1", "items", "id"]},
        {"id": "a-item-at", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f2", "items", "at"]},
        {"id": "a-item-kind", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f3", "items", "kind"]},
        {"id": "a-item-file", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f4", "items", "file"]},
    ]))
    .unwrap();
    AttrsStore::new(
        attrs
            .into_iter()
            .map(|attr| (attr.id.clone(), attr))
            .collect(),
        None,
    )
}

/// One write of one step for each of `steps`.
fn writes(steps: &[serde_json::Value]) -> Vec<Vec<Vec<Value>>> {
    let steps = steps
        .iter()
        .map(|step| {
            step.as_array()
                .expect("a step")
                .iter()
                .map(Value::from_json)
                .collect()
        })
        .collect();
    vec![steps]
}

#[test]
fn a_page_hands_over_the_first_so_many_in_its_order_and_not_the_namespace() {
    let mut store = seeded();
    let oldest = read(
        &mut store,
        paged(json!({"order": {"attr": "items/at", "one": true}, "keep": 3})),
    );
    assert_eq!(oldest, items(&[0, 1, 2]));
    let newest = read(
        &mut store,
        paged(json!({"order": {"attr": "items/at", "desc": true, "one": true}, "keep": 3})),
    );
    assert_eq!(newest, items(&[37, 38, 39]));
    // With no page, the namespace as before.
    assert_eq!(read(&mut store, json!({"ns": "items"})).len(), 40);
}

#[test]
fn a_page_keeps_only_what_its_filter_passes() {
    let mut store = seeded();
    let mut only = |pred: serde_json::Value| read(&mut store, paged(json!({"pred": pred})));
    assert_eq!(
        only(json!({"null": "items/file", "one": true})),
        items(&[3, 13, 23, 33])
    );
    assert_eq!(only(json!({"held": "items/file", "one": true})).len(), 36);
    assert_eq!(
        only(json!({"eq": "items/kind", "v": "image", "one": true})).len(),
        14
    );
    assert_eq!(
        only(json!({"ne": "items/kind", "v": "image", "one": true})).len(),
        26
    );
    assert_eq!(
        only(json!({"eq": "items/at", "v": 1005, "one": true})),
        items(&[5])
    );
    assert_eq!(
        only(json!({"eq": "items/id", "v": item(9), "one": true})),
        items(&[9])
    );
    assert_eq!(
        only(json!({"in": "items/at", "vs": [1005, 1007, 9999], "one": true})),
        items(&[5, 7])
    );
    assert_eq!(
        only(json!({"lt": "items/at", "v": 1002, "one": true})),
        items(&[0, 1])
    );
    assert_eq!(
        only(json!({"le": "items/at", "v": 1002, "one": true})),
        items(&[0, 1, 2])
    );
    assert_eq!(
        only(json!({"gt": "items/at", "v": 1037.5, "one": true})),
        items(&[38, 39])
    );
    assert_eq!(
        only(json!({"ge": "items/at", "v": 1038, "one": true})),
        items(&[38, 39])
    );
    assert_eq!(
        only(json!({"and": [
            {"null": "items/file", "one": true},
            {"eq": "items/kind", "v": "image", "one": true},
        ]})),
        items(&[3, 33])
    );
    assert_eq!(
        only(json!({"or": [
            {"eq": "items/at", "v": 1005, "one": true},
            {"and": [{"null": "items/file", "one": true}, {"gt": "items/at", "v": 1030, "one": true}]},
        ]})),
        items(&[5, 33])
    );
    // A missing value is not the value, and is no number.
    assert_eq!(
        only(json!({"ne": "items/file", "v": "file-0", "one": true})).len(),
        39
    );
    assert_eq!(only(json!({"or": []})), items(&[]));
}

#[test]
fn the_bound_counts_only_what_the_filter_passes() {
    let mut store = seeded();
    let page = json!({
        "pred": {"null": "items/file", "one": true},
        "order": {"attr": "items/at", "desc": true, "one": true},
        "keep": 2,
    });
    assert_eq!(read(&mut store, paged(page)), items(&[23, 33]));
    // A filter that finds no entity by itself: the order is walked.
    let page = json!({
        "pred": {"ne": "items/kind", "v": "image", "one": true},
        "order": {"attr": "items/at", "one": true},
        "keep": 3,
    });
    assert_eq!(read(&mut store, paged(page)), items(&[1, 2, 4]));
    // The scope's own value still holds, beside the page.
    let of_one = json!({
        "ns": "items",
        "where": ["items/id", item(7)],
        "page": {"order": {"attr": "items/at", "one": true}, "keep": 3},
    });
    assert_eq!(read(&mut store, of_one), items(&[7]));
}

#[test]
fn what_ties_with_the_last_one_kept_is_kept_for_the_host_to_break() {
    let mut store = Store::open_in_memory().expect("open");
    // Twelve items in fours: 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2.
    store
        .write(|tx| tx.device_import((0..12).map(|n| item_facts(n, json!(n / 4))).collect()))
        .expect("import");
    let mut kept = |keep: u32, desc: bool| {
        read(
            &mut store,
            paged(json!({"order": {"attr": "items/at", "desc": desc, "one": true}, "keep": keep})),
        )
    };
    assert_eq!(kept(2, false), items(&[0, 1, 2, 3]));
    assert_eq!(kept(4, false), items(&[0, 1, 2, 3]));
    assert_eq!(kept(5, false), items(&[0, 1, 2, 3, 4, 5, 6, 7]));
    assert_eq!(kept(1, true), items(&[8, 9, 10, 11]));
    assert_eq!(kept(0, false), items(&[]));
}

#[test]
fn what_only_the_host_can_place_or_decide_is_kept_and_not_counted() {
    let mut store = seeded();
    // Two items ordered by a text, one by a list, one by nothing at all.
    store
        .write(|tx| {
            tx.device_import(vec![
                item_facts(50, json!("soon")),
                item_facts(51, json!("later")),
                item_facts(52, json!([1, 2])),
                (
                    eid(&item(54)),
                    vec![
                        fact("items/id", json!(item(54))),
                        fact("items/kind", json!("audio")),
                    ],
                ),
            ])
        })
        .expect("import");
    // Nothing is first in an order, so the item with no value is placed.
    let oldest = read(
        &mut store,
        paged(json!({"order": {"attr": "items/at", "one": true}, "keep": 3})),
    );
    assert_eq!(oldest, items(&[54, 0, 1, 50, 51, 52]));
    let newest = read(
        &mut store,
        paged(json!({"order": {"attr": "items/at", "desc": true, "one": true}, "keep": 2})),
    );
    assert_eq!(newest, items(&[38, 39, 50, 51, 52]));

    // A part of a filter the store does not know may hold of any entity:
    // what passes the rest is kept, however many.
    let unknown = json!({
        "pred": {"and": [{"like": "items/kind", "v": "%age"}, {"null": "items/file", "one": true}]},
        "order": {"attr": "items/at", "one": true},
        "keep": 1,
    });
    assert_eq!(
        read(&mut store, paged(unknown)),
        items(&[3, 13, 23, 33, 54])
    );
    // And a page nothing of which reads is no page: the namespace.
    assert_eq!(read(&mut store, paged(json!("the first three"))).len(), 44);
}

#[test]
fn an_unanswered_write_is_read_as_it_leaves_the_row() {
    let mut store = seeded();
    let mut attrs = catalog();
    let page = scope(paged(json!({
        "pred": {"null": "items/file", "one": true},
        "order": {"attr": "items/at", "one": true},
        "keep": 2,
    })));
    assert_eq!(
        ids(&store.device_read(&page).expect("read")),
        items(&[3, 13])
    );

    // Unanswered: item 3 is given a file, item 20 loses its own and is made
    // the newest, and item 60 is made with none.
    let waiting = writes(&[
        json!(["add-triple", item(3), "a-item-file", "file-3"]),
        json!(["retract-triple", item(20), "a-item-file", "file-20"]),
        json!(["add-triple", item(20), "a-item-at", 5000]),
        json!(["add-triple", item(60), "a-item-id", item(60)]),
        json!(["add-triple", item(60), "a-item-at", 6000]),
    ]);
    let rows = store
        .read(|tx| {
            let over = tx.lay_over(&mut attrs, &waiting, &[])?;
            tx.device_read(&page, &over)
        })
        .expect("read");
    // The two first of the rows, and each written entity that passes.
    assert_eq!(ids(&rows), items(&[13, 23, 20, 60]));
    let at = |id: &str| {
        rows.entities
            .iter()
            .filter(|(held, _)| held.to_text().as_deref() == Some(id))
            .flat_map(|(_, facts)| facts.iter())
            .filter(|fact| &*fact.attr == "items/at")
            .map(|fact| fact.value.to_json())
            .collect::<Vec<_>>()
    };
    assert_eq!(at(&item(20)), [json!(5000)], "as the write leaves it");

    // Nothing was written: with no write the rows read as before.
    assert_eq!(
        ids(&store.device_read(&page).expect("read")),
        items(&[3, 13])
    );
}

#[test]
fn a_page_follows_the_rows_as_they_change() {
    let mut store = seeded();
    let mut attrs = catalog();
    let oldest = paged(json!({"order": {"attr": "items/at", "one": true}, "keep": 3}));
    let no_file = paged(json!({"pred": {"null": "items/file", "one": true}}));
    assert_eq!(read(&mut store, oldest.clone()), items(&[0, 1, 2]));
    assert_eq!(read(&mut store, no_file.clone()), items(&[3, 13, 23, 33]));

    // A row arrives that is older than every other, with no file.
    store
        .write(|tx| tx.device_import(vec![item_facts(73, json!(5))]))
        .expect("import");
    assert_eq!(read(&mut store, oldest.clone()), items(&[73, 0, 1]));
    assert_eq!(
        read(&mut store, no_file.clone()),
        items(&[3, 13, 23, 33, 73])
    );

    // The server takes writes: item 0 is the newest now, item 3 has a file,
    // item 5 has none, and item 1 is deleted.
    let taken = writes(&[
        json!(["add-triple", item(0), "a-item-at", 9000]),
        json!(["add-triple", item(3), "a-item-file", "file-3"]),
        json!(["retract-triple", item(5), "a-item-file", "file-5"]),
        json!(["delete-entity", item(1), "items"]),
    ]);
    store
        .write(|tx| tx.device_apply(&mut attrs, &taken))
        .expect("apply");
    assert_eq!(read(&mut store, oldest.clone()), items(&[73, 2, 3]));
    assert_eq!(
        read(&mut store, no_file.clone()),
        items(&[5, 13, 23, 33, 73])
    );
    let newest =
        paged(json!({"order": {"attr": "items/at", "desc": true, "one": true}, "keep": 1}));
    assert_eq!(read(&mut store, newest), items(&[0]));
}

#[test]
fn a_link_carries_a_page_kept_for_each_entity_above() {
    let mut store = seeded();
    // Five notes on item 0 and five on item 1, note `n` at `n`.
    store
        .write(|tx| {
            tx.device_import(
                (0..10)
                    .map(|n| {
                        let id = note(n);
                        let facts = vec![
                            fact("notes/id", json!(id)),
                            fact("notes/at", json!(n)),
                            fact("notes/item", json!(item(n % 2))),
                        ];
                        (eid(&id), facts)
                    })
                    .collect(),
            )
        })
        .expect("import");
    let newest_two_of_each = json!({
        "ns": "items",
        "page": {"order": {"attr": "items/at", "one": true}, "keep": 2},
        "follow": [{
            "attr": "notes/item",
            "reverse": true,
            "page": {"order": {"attr": "notes/at", "desc": true, "one": true}, "keep": 2},
        }],
    });
    let mut expected = vec![item(0), item(1), note(6), note(8), note(7), note(9)];
    expected.sort();
    assert_eq!(read(&mut store, newest_two_of_each), expected);

    // A link with no page is read whole, under a page above it.
    let every_note = json!({
        "ns": "items",
        "page": {"order": {"attr": "items/at", "one": true}, "keep": 1},
        "follow": [{"attr": "notes/item", "reverse": true}],
    });
    let mut expected = vec![item(0), note(0), note(2), note(4), note(6), note(8)];
    expected.sort();
    assert_eq!(read(&mut store, every_note), expected);

    // From the notes up: the page is of the items each note links to.
    let up = json!({
        "ns": "notes",
        "page": {"pred": {"ge": "notes/at", "v": 8, "one": true}},
        "follow": [{
            "attr": "notes/item",
            "page": {"pred": {"eq": "items/at", "v": 1001, "one": true}},
        }],
    });
    let mut expected = vec![note(8), note(9), item(1)];
    expected.sort();
    assert_eq!(read(&mut store, up), expected);
}

#[test]
fn a_read_may_ask_for_the_ids_alone() {
    let mut store = seeded();
    // A host that holds the rows asks which are in the page now, and reads
    // by id only those it does not hold.
    let first = json!({
        "ns": "items",
        "only": "ids",
        "page": {"order": {"attr": "items/at", "one": true}, "keep": 3},
    });
    let rows = store.device_read(&scope(first)).expect("read");
    assert_eq!(ids(&rows), items(&[0, 1, 2]));
    assert!(
        rows.entities.iter().all(|(_, facts)| facts.is_empty()),
        "no fact is handed over"
    );
    let whole = store
        .device_read(&scope(json!({"ns": "items", "only": "ids"})))
        .expect("read");
    assert_eq!(whole.entities.len(), 40);
    assert!(whole.entities.iter().all(|(_, facts)| facts.is_empty()));
    // Anything else under the key asks for the rows.
    let rows = store
        .device_read(&scope(json!({"ns": "items", "only": "rows"})))
        .expect("read");
    assert!(rows.entities.iter().all(|(_, facts)| !facts.is_empty()));
}

#[test]
fn a_text_past_ascii_is_the_hosts_to_compare() {
    let mut store = Store::open_in_memory().expect("open");
    let kind = |n: u32, kind: &str| {
        (
            eid(&item(n)),
            vec![
                fact("items/id", json!(item(n))),
                fact("items/kind", json!(kind)),
            ],
        )
    };
    // A host compares texts by their characters. Items 1 and 2 are one
    // text to it, composed and not; item 4 is the kelvin sign, which is
    // the letter K to it.
    store
        .write(|tx| {
            tx.device_import(vec![
                kind(1, "na\u{ef}ve"),
                kind(2, "nai\u{308}ve"),
                kind(3, "plain"),
                kind(4, "\u{212a}"),
                kind(5, "K"),
            ])
        })
        .expect("import");
    let mut only = |pred: serde_json::Value| read(&mut store, paged(json!({"pred": pred})));
    // Two texts of ASCII alone are the same text or they are not. One
    // past ASCII may be any text of other bytes: it is kept.
    assert_eq!(
        only(json!({"eq": "items/kind", "v": "K", "one": true})),
        items(&[1, 2, 4, 5])
    );
    assert_eq!(
        only(json!({"in": "items/kind", "vs": ["plain", "none"], "one": true})),
        items(&[1, 2, 3, 4])
    );
    assert_eq!(
        only(json!({"ne": "items/kind", "v": "plain", "one": true})),
        items(&[1, 2, 4, 5])
    );
    assert_eq!(
        only(json!({"ne": "items/kind", "v": "na\u{ef}ve", "one": true})),
        items(&[2, 3, 4, 5])
    );
    // Asked for a text past ASCII, every other text may be it.
    assert_eq!(
        only(json!({"eq": "items/kind", "v": "na\u{ef}ve", "one": true})),
        items(&[1, 2, 3, 4, 5])
    );
    // What only the host can say is not counted against a bound: item 5,
    // which is surely the text, is counted and cut.
    let bounded = json!({
        "pred": {"eq": "items/kind", "v": "K", "one": true},
        "order": {"attr": "items/at", "one": true},
        "keep": 0,
    });
    assert_eq!(read(&mut store, paged(bounded)), items(&[1, 2, 4]));
}

#[test]
fn column_projection_filters_facts_while_preserving_predicates_order_and_links() {
    let mut store = Store::open_in_memory().expect("open");
    let big_json = json!({"nested": [1, 2.5, true, false, null, "long string value", {"k": "v"}]});
    let mut entities = Vec::new();
    for n in 0..20u32 {
        let id = item(n);
        let nid = note(n);
        entities.push((
            eid(&id),
            vec![
                fact("items/id", json!(id)),
                fact("items/at", json!(1000 + n)),
                fact("items/kind", json!(if n % 2 == 0 { "audio" } else { "image" })),
                fact("items/blob", big_json.clone()),
                fact("items/extra", json!(format!("extra-{n}"))),
                fact("items/note", json!(nid)),
            ],
        ));
        entities.push((
            eid(&nid),
            vec![
                fact("notes/id", json!(nid)),
                fact("notes/title", json!(format!("Note {n}"))),
                fact("notes/heavy", big_json.clone()),
            ],
        ));
    }
    store.write(|tx| tx.device_import(entities)).expect("import");

    // Project root to ONLY id + kind (omitting items/at used by order, items/note used by follow,
    // and items/blob + items/extra), and project child notes to ONLY id + title.
    let s = scope(json!({
        "ns": "items",
        "fields": ["items/id", "items/kind"],
        "page": {
            "pred": {"eq": "items/kind", "v": "audio", "one": true},
            "order": {"attr": "items/at", "desc": true, "one": true},
            "keep": 3
        },
        "follow": [{
            "attr": "items/note",
            "reverse": false,
            "follow": [],
            "fields": ["notes/id", "notes/title"]
        }]
    }));
    let rows = store.device_read(&s).expect("projected read");
    assert_eq!(rows.entities.len(), 6, "3 audio items + their 3 linked notes");
    let mut got_ids = ids(&rows);
    let mut want_ids = vec![item(18), item(16), item(14), note(18), note(16), note(14)];
    want_ids.sort();
    got_ids.sort();
    assert_eq!(got_ids, want_ids);
    for (id, facts) in &rows.entities {
        let text = id.to_text().unwrap();
        let attrs: Vec<&str> = facts.iter().map(|f| &*f.attr).collect();
        if text.starts_with("00000000-0000-4000-8000-") {
            assert!(attrs.iter().all(|a| *a == "items/id" || *a == "items/kind"), "unexpected root attrs: {attrs:?}");
        } else {
            assert!(attrs.iter().all(|a| *a == "notes/id" || *a == "notes/title"), "unexpected child attrs: {attrs:?}");
        }
    }

    // Projected `device_entities_projected` returns only requested attributes.
    let by_ids = store
        .read(|tx| {
            tx.device_entities_projected(
                &[eid(&item(0)), eid(&note(0))],
                Some(&["items/id".to_string(), "notes/title".to_string()]),
                &Over::nothing(),
            )
        })
        .expect("device_entities_projected");
    assert_eq!(by_ids.entities.len(), 2);
    assert_eq!(by_ids.entities[0].1.len(), 1);
    assert_eq!(&*by_ids.entities[0].1[0].attr, "items/id");
    assert_eq!(by_ids.entities[1].1.len(), 1);
    assert_eq!(&*by_ids.entities[1].1[0].attr, "notes/title");
}
