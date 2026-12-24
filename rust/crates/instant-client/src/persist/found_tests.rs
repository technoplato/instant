//! The run and the tables, read as one: nothing that finds an entity is ever
//! missing from both, whatever is written, settled, undone or lost.

use std::path::PathBuf;
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::value::Value;
use rusqlite::Connection;
use serde_json::{json, Value as Json};

use super::*;
use crate::durable::{Durable, DurableOptions};
use crate::persist::device::{eid, key_of, Fact, Held, Scope};
use crate::persist::laid::Waiting;
use crate::persist::{Error, NewWrite, OpenOptions};

/// Every row that finds an entity the store holds is in the tables or in the
/// run, and no row there finds anything else.
pub(in crate::persist) fn in_step(store: &mut Store, when: &str) {
    let (want, have) = store
        .read(|tx| {
            let mut want = BTreeSet::new();
            for n in tx.numbers("SELECT n FROM device_entities", ())? {
                let (id, entity) = tx.device_row(n, None, |_| true)?.expect("a row this build can read");
                let entity = entity.expect("it was wanted");
                want.extend(tx.finds(&id, &entity)?.into_iter().map(|place| (place, n)));
            }
            let mut have = BTreeSet::new();
            for (table, sql) in [
                (Table::Id, "SELECT 0, e, n FROM found_ids"),
                (Table::Scope, "SELECT ns, x'', n FROM found_scopes"),
                (Table::Value, "SELECT attr, v, n FROM found_values"),
                (Table::Index, "SELECT attr, k, n FROM found_index"),
            ] {
                let mut read = tx.tx.prepare(sql)?;
                let rows = read.query_map((), |r| Ok(((table, r.get(0)?, r.get(1)?), r.get::<_, i64>(2)?)))?;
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

/// The store as the next process finds it: with nothing in the run, and
/// nothing known of it.
pub(in crate::persist) fn opened_again(store: &mut Store) {
    store.seen = None;
    store.read(|_| Ok(())).expect("find again what the run found");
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

/// The tables that find an entity.
const FINDING: [&str; 4] = ["device_ids", "device_scopes", "device_values", "device_index"];

/// `steps` as a write of this device's the server took.
fn take(tx: &mut Tx<'_>, steps: Vec<Json>) -> crate::persist::Result<()> {
    let attribute = |name: &str, kind: &str| {
        json!({"id": format!("a-{name}"), "value-type": kind, "cardinality": "one",
               "forward-identity": [format!("f-{name}"), "notes", name]})
    };
    let attrs: Vec<InstantDBAttr> =
        serde_json::from_value(json!([attribute("id", "blob"), attribute("at", "blob"), attribute("list", "blob")]))
            .expect("a catalog");
    let attrs = AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None);
    let steps = steps.iter().map(|step| step.as_array().expect("a step").iter().map(Value::from_json).collect());
    tx.device_apply(&Waiting::of(&attrs, &[steps.collect()]), 0).map(|_| ())
}

fn taken(store: &mut Store, steps: Vec<Json>) {
    store.write(|tx| take(tx, steps)).expect("take a write");
}

/// What makes these notes: a device's own entities, and not an older store's.
fn making(of: std::ops::Range<u32>) -> Vec<Json> {
    of.flat_map(|n| {
        let set = |name: &str, value: Json| json!(["add-triple", id(n), format!("a-{name}"), value]);
        [set("id", json!(id(n))), set("at", json!(n)), set("list", json!(id(1_000 + n % 3)))]
    })
    .collect()
}

fn made(store: &mut Store, of: std::ops::Range<u32>) {
    taken(store, making(of));
}

/// The number of note `n`'s row.
fn number(store: &mut Store, n: u32) -> i64 {
    let key = key_of(&eid(&id(n)));
    store.read(|tx| tx.device_held(&key)).expect("read").expect("held").n
}

fn in_the_run(store: &mut Store) -> u64 {
    store.read(|tx| tx.run_rows()).expect("count the run")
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
    for table in &FINDING[1..] {
        assert_eq!(count(&mut store, table), 0, "{table}: nothing is written a row at a time");
    }
    assert_eq!(count(&mut store, "device_ids"), 30, "without it an entity is not known to have come");
    in_step(&mut store, "in the run");
    assert_eq!(of_a_list(&mut store, 1_001), 10);

    // A few rows a job, in the order of their keys, until none is left.
    let mut left = 90;
    while left > 0 {
        let more = store.write(|tx| tx.settle_run(8)).expect("settle");
        left = u64::saturating_sub(left, 8);
        assert_eq!((more, in_the_run(&mut store)), (left > 0, left));
        in_step(&mut store, "between two jobs");
        assert_eq!(of_a_list(&mut store, 1_001), 10);
    }
    for table in FINDING {
        assert_eq!(count(&mut store, table), 30, "{table}");
    }
}

#[test]
fn an_entity_of_this_devices_own_is_written_in_its_commit_and_what_finds_it_later() {
    let mut store = store();
    made(&mut store, 0..30);
    assert_eq!(count(&mut store, "device_entities"), 30, "the entities are in the file");
    for table in FINDING {
        assert_eq!(count(&mut store, table), 0, "{table}: nothing is written a row at a time");
    }
    assert_eq!(in_the_run(&mut store), 120, "an id, a namespace, a list and a place for each");
    in_step(&mut store, "in the run");
    assert_eq!(of_a_list(&mut store, 1_001), 10);
    assert_eq!(number(&mut store, 0), OWN, "after every number an older store's entities can have");
    assert_eq!(number(&mut store, 29), OWN + 29);

    store.write(|tx| tx.settle_whole_run()).expect("settle");
    in_step(&mut store, "settled");
    for table in FINDING {
        assert_eq!(count(&mut store, table), 30, "{table}");
    }
    assert_eq!(of_a_list(&mut store, 1_001), 10);
}

#[test]
fn a_change_of_an_entity_the_tables_find_is_written_to_them_at_once() {
    let mut store = store();
    made(&mut store, 0..6);
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    // An open looks for nothing up to here, so nothing of these may wait.
    taken(&mut store, vec![json!(["add-triple", id(1), "a-list", id(1_000)])]);
    assert_eq!(in_the_run(&mut store), 0);
    in_step(&mut store, "one moved to another list");
    taken(&mut store, vec![json!(["delete-entity", id(2), "notes"])]);
    in_step(&mut store, "one went");
    assert_eq!(count(&mut store, "device_ids"), 5);

    // One that is still found by the run alone changes there.
    made(&mut store, 6..8);
    taken(&mut store, vec![json!(["add-triple", id(7), "a-list", id(1_000)]), json!(["add-triple", id(3), "a-at", 70])]);
    assert_eq!(in_the_run(&mut store), 8);
    in_step(&mut store, "one of each changed");
    assert_eq!(of_a_list(&mut store, 1_000), 5, "0, 3 and 6, and the two that were moved");
    opened_again(&mut store);
    in_step(&mut store, "opened again");
    assert_eq!(in_the_run(&mut store), 8, "only what the tables did not find was worked out again");
    assert_eq!(of_a_list(&mut store, 1_000), 5);
}

#[test]
fn a_number_is_not_given_twice() {
    let mut store = store();
    made(&mut store, 0..3);
    taken(&mut store, vec![json!(["delete-entity", id(2), "notes"])]);
    made(&mut store, 3..4);
    assert_eq!(number(&mut store, 3), OWN + 3);
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    taken(&mut store, vec![json!(["delete-entity", id(3), "notes"])]);
    opened_again(&mut store);
    made(&mut store, 4..5);
    assert_eq!(number(&mut store, 4), OWN + 4, "the tables were whole up to the last one");
    in_step(&mut store, "given again");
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
                let Held { n, entity, .. } = tx.device_held(&key_of(&id))?.expect("held");
                tx.exec("DELETE FROM device_entities WHERE n = ?1", params![n])?;
                let was = tx.finds(&id, &entity.expect("a row this build can read"))?;
                rows.moved(n, was, BTreeSet::new());
            }
            tx.write_rows(&mut rows)
        })
        .expect("two go");
    in_step(&mut store, "two went");
    assert_eq!(in_the_run(&mut store), 21, "three rows of each are out of the run");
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
    assert_eq!(in_the_run(&mut store), 12);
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
    assert_eq!(in_the_run(&mut store), 18);

    // And for entities of the device's own: a number goes back with them.
    made(&mut store, 20..22);
    let undone = store.write(|tx| {
        let n = tx.next_own()?;
        tx.exec("INSERT INTO device_entities (n, e, local, data) VALUES (?1, x'01', 0, x'0100')", params![n])?;
        tx.put_in_run(n, &BTreeSet::from([(Table::Id, 0, vec![1])]))?;
        Err::<(), _>(Error::Invariant("undone".into()))
    });
    assert!(undone.is_err());
    made(&mut store, 22..23);
    assert_eq!(number(&mut store, 22), OWN + 2);
    assert_eq!(in_the_run(&mut store), 30);
    in_step(&mut store, "one of its own undone");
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
fn a_run_of_this_devices_own_is_found_again_by_the_next_open_which_writes_nothing() {
    let dir = std::env::temp_dir().join(format!("instant-client-own-run-lost-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let path: PathBuf = dir.join("store.sqlite");
    let open = || Store::open(&path, OpenOptions::default()).expect("open");
    {
        let mut store = open();
        store.write(|tx| tx.device_index(&["notes/at".to_string()])).expect("make an index");
        // Some an older store held, some of its own, and of those some the
        // tables find and some they do not yet.
        store.write(|tx| tx.device_import(notes(0..5))).expect("an older store's");
        made(&mut store, 5..12);
        store.write(|tx| tx.settle_whole_run()).expect("settle");
        made(&mut store, 12..700);
        taken(&mut store, vec![json!(["delete-entity", id(13), "notes"]), json!(["add-triple", id(6), "a-at", 900])]);
        in_step(&mut store, "before the process ends");
        assert_eq!(in_the_run(&mut store), 687 * 4);
    }
    for time in ["the first time", "the second"] {
        let pages = |store: &Store| -> i64 {
            store.conn.query_row("PRAGMA data_version", [], |r| r.get(0)).expect("a number that moves with a write")
        };
        let watch = open();
        let before = pages(&watch);
        let mut store = open();
        assert_eq!(pages(&watch), before, "{time}: an open wrote");
        in_step(&mut store, time);
        assert_eq!(in_the_run(&mut store), 687 * 4, "{time}");
        assert_eq!(of_a_list(&mut store, 1_001), 232, "{time}");
    }
    // Once the tables find them all, there is nothing to work out.
    let mut store = open();
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    drop(store);
    let mut store = open();
    assert_eq!(in_the_run(&mut store), 0);
    in_step(&mut store, "all of them settled");
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The store's own thread does it, a part a commit, and only while nobody
/// asks it anything: a job that waits goes before any part.
#[tokio::test]
async fn a_long_run_is_put_into_the_tables_by_itself_and_never_before_a_job_that_waits() {
    let dir = std::env::temp_dir().join(format!("instant-client-long-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let path: PathBuf = dir.join("store.sqlite");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open");
    let opened = durable.metrics();

    let notes = LONG as u32 / 3 + 1;
    let run = u64::from(notes) * 3;
    let handle = durable.clone();
    let waited = durable
        .run(move |tx| {
            take(tx, making(0..notes))?;
            // Sent by the job that makes the run long, so it waits before
            // the thread can look at the run.
            Ok(handle.begin_read(|tx| tx.run_rows()))
        })
        .await
        .expect("make a long run");
    assert_eq!(waited.await.expect("the job that waited"), run, "a part of the run went before it");

    // Nothing more is asked of the store. Another reader of the file sees
    // the run come.
    let file = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).expect("read the file");
    let number = |sql: &str| -> i64 { file.query_row(sql, [], |r| r.get(0)).expect(sql) };
    let since = std::time::Instant::now();
    while number("SELECT value FROM counters WHERE name = 'device_settled'") < OWN + i64::from(notes) - 1 {
        assert!(since.elapsed().as_secs() < 30, "the run is still in memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    for table in &FINDING[..3] {
        assert_eq!(number(&format!("SELECT COUNT(*) FROM {table}")), i64::from(notes), "{table}");
    }
    // The file shows a commit before the thread that made it has counted it:
    // once the thread answers, it has.
    assert_eq!(durable.read(|tx| tx.run_rows()).await.expect("count the run"), 0);
    assert_eq!(durable.metrics().since(&opened).commits, 1 + run.div_ceil(A_PART as u64), "a part a commit");
    drop((durable, file));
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

/// What finds a waiting write is in memory beside the run.
#[test]
fn a_write_made_after_the_runs_memory_was_given_back_is_held_and_found() {
    let mut store = store();
    let make = |store: &mut Store, event: &str| {
        store.write(|tx| tx.enqueue(&NewWrite { event_id: event, steps: "[]", slots: &[] })).expect(event);
    };
    make(&mut store, "done");
    make(&mut store, "waits");
    store.let_go_of_the_run().expect("let go");
    make(&mut store, "after");
    assert_eq!(store.write(|tx| tx.remove_writes(&["done"])).expect("done with"), 1);
    make(&mut store, "last");
    let line = store.read(|tx| tx.load_outbox()).expect("the line");
    assert_eq!(line.iter().map(|row| row.event_id.as_str()).collect::<Vec<_>>(), ["waits", "after", "last"]);
}

// ---------------------------------------------------------------------------
// Two clients of one file
// ---------------------------------------------------------------------------

/// Where a store of a test lies, in a folder of its own.
fn file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    dir.join("store.sqlite")
}

fn open(path: &std::path::Path) -> Store {
    Store::open(path, OpenOptions::default()).expect("open")
}

/// Each has a run, names and numbers of its own in memory, and each reads and
/// writes the file as the other left it.
#[test]
fn two_clients_of_one_file_find_what_the_other_wrote() {
    let path = file("two-clients");
    let (mut one, mut two) = (open(&path), open(&path));
    let both = |one: &mut Store, two: &mut Store, when: &str| {
        in_step(one, &format!("the first, {when}"));
        in_step(two, &format!("the second, {when}"));
    };
    made(&mut one, 0..3);
    // An index the second does not know of when it was opened.
    one.write(|tx| tx.device_index(&["notes/at".to_string()])).expect("make an index");
    for round in 0..6 {
        let first = 10 + round * 10;
        made(&mut one, first..first + 5);
        made(&mut two, first + 5..first + 10);
        both(&mut one, &mut two, "each made some");
        // Each changes and deletes what the other made.
        taken(&mut two, vec![json!(["add-triple", id(first), "a-at", 1_000 + first])]);
        taken(&mut one, vec![json!(["add-triple", id(first + 5), "a-at", 2_000 + first])]);
        taken(&mut two, vec![json!(["delete-entity", id(first + 1), "notes"])]);
        taken(&mut one, vec![json!(["delete-entity", id(first + 6), "notes"])]);
        both(&mut one, &mut two, "each changed the other's");
        let settling = if round % 2 == 0 { &mut one } else { &mut two };
        settling.write(|tx| tx.settle_run(7)).expect("a part");
        both(&mut one, &mut two, "one of them put a part of its run into the tables");
        let settling = if round % 2 == 0 { &mut one } else { &mut two };
        settling.write(|tx| tx.settle_whole_run()).expect("the rest");
        both(&mut one, &mut two, "and the rest");
    }
    for store in [&mut one, &mut two] {
        assert_eq!(count(store, "device_entities"), 3 + 6 * 8);
        let lists: usize = (1_000..1_003).map(|list| of_a_list(store, list)).sum();
        assert_eq!(lists, 3 + 6 * 8, "each is in its list, once");
    }
    drop((one, two));
    in_step(&mut open(&path), "for the next process");
}

/// Whatever it does, a client that is alone with its file works nothing out
/// a second time.
#[test]
fn a_client_alone_with_its_file_works_nothing_out_again() {
    let path = file("alone");
    let mut store = open(&path);
    let seen = store.seen;
    assert!(seen.is_some(), "the open worked it out");
    store.write(|tx| tx.device_index(&["notes/at".to_string()])).expect("make an index");
    made(&mut store, 0..400);
    let undone = store.write(|tx| {
        take(tx, making(400..500))?;
        Err::<(), _>(Error::Invariant("undone".into()))
    });
    assert!(undone.is_err());
    store.write(|tx| tx.settle_whole_run()).expect("settle");
    taken(&mut store, vec![json!(["delete-entity", id(13), "notes"])]);
    store.conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())).expect("empty the log");
    store.vacuum().expect("write the file again");
    made(&mut store, 400..401);
    in_step(&mut store, "after all of that");
    assert_eq!(store.seen, seen);
    // And one that reads beside it is told of each change.
    let mut other = open(&path);
    let before = other.seen;
    made(&mut store, 401..402);
    in_step(&mut other, "the other");
    assert_ne!(other.seen, before);
    assert_eq!(store.seen, seen, "a client that only reads changed nothing");
}

/// A name one of them gave a number is one the other reads, so that a change
/// keeps what it did not name.
#[test]
fn a_client_reads_the_names_another_one_brought() {
    let path = file("two-clients-names");
    let (mut one, mut two) = (open(&path), open(&path));
    let field = |n: u32, name: &str| {
        vec![(
            eid(&id(n)),
            vec![Fact { attr: Arc::from(name), value: SVal::from_value(&Value::from_json(&json!("said"))), time: 7 }],
        )]
    };
    made(&mut two, 1..2);
    one.write(|tx| tx.device_import(field(2, "notes/new-to-both"))).expect("import");
    two.write(|tx| tx.device_import(field(3, "notes/new-too"))).expect("import");
    taken(&mut two, vec![json!(["add-triple", id(2), "a-at", 9])]);
    for store in [&mut one, &mut two] {
        let held = store.read(|tx| tx.device_entity(&eid(&id(2)))).expect("read").expect("held");
        let names: Vec<&str> = held.facts.iter().map(|fact| &*fact.attr).collect();
        assert_eq!(names, ["notes/at", "notes/new-to-both"]);
        in_step(store, "each brought a name");
    }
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
        // What went since the copy of an older store is read whole.
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")
                || (step.contains("SCAN") && !step.contains("subquery") && !step.contains("device_gone"))),
            "{text}\n{steps:#?}"
        );
        // A walk goes on from where it stopped, and does not read again what it read.
        if text.contains("(k, n)") {
            assert!(steps.iter().all(|step| !step.contains("SEARCH") || step.contains("(k,n)")), "{text}\n{steps:#?}");
        }
    }
    assert!(asked >= 15, "{asked} statements were found in the readers' source");
}
