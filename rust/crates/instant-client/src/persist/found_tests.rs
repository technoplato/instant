//! The run and the tables, read as one: nothing that finds an entity is ever
//! missing from both, whatever is written, settled, undone or lost.

use std::path::PathBuf;
use std::sync::Arc;

use instant_core::value::Value;
use serde_json::{json, Value as Json};

use super::*;
use crate::persist::device::{eid, key_of, Fact, Scope};
use crate::persist::{Error, OpenOptions};

/// Every row that finds an entity the store holds is in the tables or in the
/// run, and no row there finds anything else.
pub(in crate::persist) fn in_step(store: &mut Store, when: &str) {
    let (want, have) = store
        .read(|tx| {
            let mut want = BTreeSet::new();
            for id in tx.ids("SELECT e FROM device_entities", ())? {
                let key = key_of(&id);
                let entity = tx.device_entity(&key)?.expect("a row this build can read");
                want.extend(tx.finds(&id, &entity)?.into_iter().map(|place| (place, key.clone())));
            }
            let mut have = BTreeSet::new();
            for (table, sql) in [
                (Table::Scope, "SELECT ns, x'', e FROM found_scopes"),
                (Table::Value, "SELECT attr, v, e FROM found_values"),
                (Table::Index, "SELECT attr, k, e FROM found_index"),
            ] {
                let mut read = tx.tx.prepare(sql)?;
                let rows = read.query_map((), |r| Ok(((table, r.get(0)?, r.get(1)?), r.get::<_, Vec<u8>>(2)?)))?;
                for row in rows {
                    have.insert(row?);
                }
            }
            Ok((want, have))
        })
        .expect("read what finds the entities");
    let missing: Vec<_> = want.difference(&have).take(4).collect();
    let left: Vec<_> = have.difference(&want).take(4).collect();
    assert!(missing.is_empty() && left.is_empty(), "{when}: missing {missing:?}, left behind {left:?}");
}

fn count(store: &mut Store, table: &str) -> i64 {
    store
        .read(|tx| tx.row(&format!("SELECT COUNT(*) FROM {table}"), (), |r| r.get(0)))
        .expect("count")
        .expect("a row")
}

fn id(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

/// Note `n`: of one of three lists, at a place in it.
fn note(n: u32) -> (Eid, Vec<Fact>) {
    let fact = |attr: &str, value: Json| Fact {
        attr: Arc::from(attr),
        value: SVal::from_value(&Value::from_json(&value)),
        time: 7,
    };
    (
        eid(&id(n)),
        vec![
            fact("notes/id", json!(id(n))),
            fact("notes/at", json!(n)),
            fact("notes/list", json!(id(1_000 + n % 3))),
        ],
    )
}

fn notes(of: std::ops::Range<u32>) -> Vec<(Eid, Vec<Fact>)> {
    of.map(note).collect()
}

/// A store with an index by place.
fn store() -> Store {
    let mut store = Store::open_in_memory().expect("open");
    store.write(|tx| tx.device_index(&["notes/at".to_string()])).expect("make an index");
    store
}

fn of_a_list(store: &mut Store, list: u32) -> usize {
    let scope = Scope::of("notes").with("notes/list", json!(id(list)));
    store.device_read(&scope).expect("read a list").entities.len()
}

#[test]
fn what_finds_a_brought_entity_waits_in_the_run_and_is_read_from_there() {
    let mut store = store();
    let (written, gathered) = store.write(|tx| tx.older_rows_take(notes(0..30))).expect("a turn");
    assert_eq!((written, gathered), (30, 90), "a namespace, a list and a place for each");
    for table in ["device_scopes", "device_values", "device_index"] {
        assert_eq!(count(&mut store, table), 0, "{table}: nothing is written a row at a time");
    }
    in_step(&mut store, "in the run");
    assert_eq!(of_a_list(&mut store, 1_001), 10);

    // A few rows a job, in the order of their keys, until none is left.
    let mut jobs = 0;
    loop {
        let settled = store.write(|tx| tx.settle_run(8)).expect("settle");
        in_step(&mut store, "between two jobs");
        assert_eq!(of_a_list(&mut store, 1_001), 10);
        if settled == 0 {
            break;
        }
        assert!(settled <= 8, "{settled} rows in one job");
        jobs += 1;
    }
    assert_eq!(jobs, 12, "thirty rows of each of three tables, eight at a time");
    assert_eq!(store.read(|tx| tx.run_rows()).expect("count"), 0);
    for table in ["device_scopes", "device_values", "device_index"] {
        assert_eq!(count(&mut store, table), 30, "{table}");
    }
}

#[test]
fn an_entity_that_changes_or_goes_while_its_rows_are_in_the_run_leaves_nothing_there() {
    let mut store = store();
    store.write(|tx| tx.older_rows_take(notes(0..9))).expect("a turn");
    store
        .write(|tx| {
            let mut rows = Rows::default();
            for n in [2, 5] {
                let (id, _) = note(n);
                let key = key_of(&id);
                let old = tx.device_entity(&key)?;
                tx.exec("DELETE FROM device_entities WHERE e = ?1", params![key])?;
                let was = tx.finds(&id, &old.expect("held"))?;
                rows.moved(&key, was, BTreeSet::new());
            }
            tx.write_rows(&mut rows)
        })
        .expect("two go");
    in_step(&mut store, "two went");
    assert_eq!(store.read(|tx| tx.run_rows()).expect("count"), 21, "three rows of each are out of the run");
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    in_step(&mut store, "settled");
    assert_eq!(of_a_list(&mut store, 1_002), 1);
}

#[test]
fn a_change_that_is_undone_undoes_its_part_of_the_run() {
    let mut store = store();
    store.write(|tx| tx.older_rows_take(notes(0..4))).expect("a turn");
    let undone = store.write(|tx| {
        tx.older_rows_take(notes(4..9))?;
        assert_eq!(tx.run_rows()?, 27);
        Err::<(), _>(Error::Invariant("undone".into()))
    });
    assert!(undone.is_err());
    assert_eq!(store.read(|tx| tx.run_rows()).expect("count"), 12);
    in_step(&mut store, "a transaction undone");

    // The same for one step of several that share a transaction.
    store
        .write(|tx| {
            let step = tx.nested(|tx| {
                tx.older_rows_take(notes(4..9))?;
                Err::<(), _>(Error::Invariant("undone".into()))
            });
            assert!(step.is_err());
            assert_eq!(tx.run_rows()?, 12);
            tx.older_rows_take(notes(9..11))
        })
        .expect("the rest stands");
    in_step(&mut store, "a step undone");
    assert_eq!(store.read(|tx| tx.run_rows()).expect("count"), 18);
}

#[test]
fn a_run_lost_with_its_process_is_worked_out_again_from_the_entities() {
    let dir = std::env::temp_dir().join(format!("instant-client-run-lost-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let path: PathBuf = dir.join("store.sqlite");
    {
        let mut store = Store::open(&path, OpenOptions::default()).expect("open");
        store.write(|tx| tx.older_rows_take(notes(0..12))).expect("a turn");
        in_step(&mut store, "before the process ends");
    }
    let mut store = Store::open(&path, OpenOptions::default()).expect("open again");
    assert_eq!(count(&mut store, "device_entities"), 12, "the entities were written");
    // The copy did not get to say it was past them, so it comes again.
    let (written, gathered) = store.write(|tx| tx.older_rows_take(notes(0..12))).expect("the turn again");
    assert_eq!((written, gathered), (0, 24), "no entity is written twice");
    in_step(&mut store, "after the turn was taken again");
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    in_step(&mut store, "settled");
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_emptied_run_gives_its_memory_back_and_can_be_filled_again() {
    let mut store = store();
    let pages = |store: &mut Store| -> i64 {
        store.conn.query_row("PRAGMA temp.page_count", [], |r| r.get(0)).expect("pages of memory")
    };
    let empty = pages(&mut store);
    store.write(|tx| tx.older_rows_take(notes(0..4_000))).expect("a turn");
    assert!(pages(&mut store) > empty + 20, "the run is in memory");
    store.let_go_of_the_run().expect("ask too early");
    in_step(&mut store, "a run with rows in it is kept");
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    store.let_go_of_the_run().expect("let go");
    assert!(pages(&mut store) <= empty, "{} pages are still held", pages(&mut store));
    in_step(&mut store, "let go");
    store.write(|tx| tx.older_rows_take(notes(4_000..4_010))).expect("another turn");
    in_step(&mut store, "filled again");
    assert_eq!(of_a_list(&mut store, 1_001), 1_337);
}

/// What the readers ask of the tables and the run, each statement a search
/// of both by their keys: no table is read whole, and nothing is sorted.
#[test]
fn a_read_of_the_tables_and_the_run_searches_both_by_their_keys() {
    let store = store();
    let readers = [include_str!("page.rs"), include_str!("device.rs")];
    let mut asked = 0;
    for text in readers.iter().flat_map(|source| source.split('"').skip(1).step_by(2)) {
        if !text.starts_with("SELECT") || !text.contains("FROM found_") {
            continue;
        }
        asked += 1;
        let mut plan = store.conn.prepare(&format!("EXPLAIN QUERY PLAN {text}")).expect(text);
        let nothing = vec![rusqlite::types::Null; plan.parameter_count()];
        let steps: Vec<String> = plan
            .query_map(rusqlite::params_from_iter(nothing), |r| r.get(3))
            .expect(text)
            .collect::<rusqlite::Result<_>>()
            .expect(text);
        let searched = |table: &str| steps.iter().any(|step| step.contains("SEARCH") && step.contains(table));
        assert!(searched("device_") && searched("run_"), "{text}\n{steps:#?}");
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")
                || (step.contains("SCAN") && !step.contains("subquery"))),
            "{text}\n{steps:#?}"
        );
        // A walk goes on from where it stopped, and does not read again what it read.
        if text.contains("(k, e)") {
            assert!(steps.iter().all(|step| !step.contains("SEARCH") || step.contains("(k,e)")), "{text}\n{steps:#?}");
        }
    }
    assert!(asked >= 15, "{asked} statements were found in the readers' source");
}
