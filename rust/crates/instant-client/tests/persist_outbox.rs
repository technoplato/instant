//! The outbox and the refused writes, as a client meets them in production:
//! a process that dies, a write the server refuses, a pile of refusals that
//! must stay cheap to read, and a later write that makes an old refusal moot.

use instant_client::persist::{
    Error, Made, NewWrite, OpenOptions, PageLimit, Refusal, RefusalKind, Retention, Slot, Store,
    WhenFull, WriteAnswer, WriteState,
};
use rusqlite::Connection;
use said::Said;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

#[path = "support/said.rs"]
#[allow(dead_code)]
mod said;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-persist-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn slot(entity: &str, facet: &str) -> Slot {
    Slot::new(entity, facet)
}

fn write<'a>(event_id: &'a str, steps: &'a str, slots: &'a [Slot]) -> NewWrite<'a> {
    NewWrite {
        event_id,
        steps,
        slots,
    }
}

fn permission_denied() -> Refusal<'static> {
    Refusal {
        kind: RefusalKind::PermissionDenied,
        status: Some(400),
        server_type: Some("permission-denied"),
        message: "Permission denied: not perms-pass?",
    }
}

fn page(n: u16) -> PageLimit {
    PageLimit::new(n).expect("a page of 1 to 500")
}

/// Enqueue `event` setting the given slots, in its own transaction.
fn enqueue(store: &mut Store, event: &str, slots: &[Slot]) -> i64 {
    store
        .write(|tx| tx.enqueue(&write(event, "[]", slots)))
        .unwrap()
}

#[test]
fn a_write_is_on_disk_before_enqueue_returns_and_survives_a_process_that_dies() {
    let dir = temp_dir("crash");
    let path = dir.join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    store
        .write(|tx| {
            tx.enqueue(&write(
                "event-1",
                r#"[["add-triple","e1","a-title","hello"]]"#,
                &[slot("e1", "a-title")],
            ))
        })
        .unwrap();

    // What a power cut leaves: the files as they are right now, with the first
    // connection never closed and no checkpoint run.
    let crashed = dir.join("crashed");
    std::fs::create_dir_all(&crashed).unwrap();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(entry.path(), crashed.join(entry.file_name())).unwrap();
        }
    }
    std::mem::forget(store);

    let mut reopened = Store::open(crashed.join("store.sqlite"), OpenOptions::default()).unwrap();
    let rows = reopened.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event_id, "event-1");
    assert_eq!(rows[0].steps, r#"[["add-triple","e1","a-title","hello"]]"#);
    assert_eq!(rows[0].state, WriteState::Pending);
}

#[test]
fn a_batch_that_fails_leaves_nothing_behind() {
    let mut store = Store::open_in_memory().unwrap();
    let result: Result<(), Error> = store.write(|tx| {
        tx.enqueue(&write("event-1", "[]", &[slot("e1", "a")]))?;
        Err(Error::Invariant("the caller gave up".into()))
    });
    assert!(result.is_err());
    assert!(store.read(|tx| tx.load_outbox()).unwrap().is_empty());
}

#[test]
fn one_job_of_a_batch_can_fail_without_undoing_the_others() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .write(|tx| {
            tx.nested(|tx| tx.enqueue(&write("kept-1", "[]", &[])))?;
            let failed: Result<i64, Error> = tx.nested(|tx| {
                tx.enqueue(&write("dropped", "[]", &[]))?;
                Err(Error::Invariant("this job failed".into()))
            });
            assert!(failed.is_err());
            tx.nested(|tx| tx.enqueue(&write("kept-2", "[]", &[])))?;
            Ok(())
        })
        .unwrap();
    let ids: Vec<String> = store
        .read(|tx| tx.load_outbox())
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(ids, vec!["kept-1", "kept-2"]);
}

#[test]
fn enqueueing_the_same_event_twice_keeps_one_write() {
    let mut store = Store::open_in_memory().unwrap();
    let first = enqueue(&mut store, "event-1", &[slot("e1", "a")]);
    let second = enqueue(&mut store, "event-1", &[slot("e1", "a")]);
    assert_eq!(first, second, "the second call names the write already held");
    assert_eq!(store.read(|tx| tx.load_outbox()).unwrap().len(), 1);
}

#[test]
fn pending_writes_come_back_in_the_order_they_were_made() {
    let mut store = Store::open_in_memory().unwrap();
    for n in 0..5 {
        enqueue(&mut store, &format!("event-{n}"), &[]);
    }
    let ids: Vec<String> = store
        .read(|tx| tx.load_outbox())
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(ids, ["event-0", "event-1", "event-2", "event-3", "event-4"]);
}

#[test]
fn a_confirmed_write_keeps_its_tx_id_until_it_is_removed() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "event-1", &[slot("e1", "a")]);
    store
        .write(|tx| tx.mark_confirmed("event-1", Some(41)))
        .unwrap();

    let rows = store.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(rows[0].state, WriteState::Confirmed);
    assert_eq!(rows[0].tx_id, Some(41));

    store.write(|tx| tx.remove_writes(&["event-1"])).unwrap();
    assert!(store.read(|tx| tx.load_outbox()).unwrap().is_empty());
}

/// Whoever asks of a write hears what the server answered to it for as long
/// as the store holds it, and in the next process as well.
#[test]
fn a_held_write_says_what_the_server_answered_to_it() {
    let path = temp_dir("answered").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    for event in ["waits", "taken", "covered", "refused"] {
        made(&mut store, event, event, Some(1_000));
    }
    store.write(|tx| tx.mark_confirmed("taken", Some(41))).unwrap();
    store.write(|tx| tx.mark_confirmed("covered", None)).unwrap();
    store.write(|tx| tx.refuse("refused", &permission_denied())).unwrap();
    let held = |store: &mut Store, event: &str| {
        let held = store.read(|tx| tx.held_write(event)).unwrap()?;
        assert_eq!((held.host_body.as_deref(), held.created_at_ms), (Some(event), 1_000));
        Some(held.answer)
    };
    for _ in 0..2 {
        assert_eq!(held(&mut store, "waits"), Some(None));
        assert_eq!(held(&mut store, "taken"), Some(Some(WriteAnswer::Accepted { tx_id: Some(41) })));
        assert_eq!(held(&mut store, "covered"), Some(Some(WriteAnswer::Accepted { tx_id: None })));
        assert_eq!(held(&mut store, "refused"), Some(Some(WriteAnswer::Refused)));
        drop(store);
        store = Store::open(&path, OpenOptions::default()).unwrap();
    }
    store.write(|tx| tx.remove_writes(&["taken"])).unwrap();
    assert_eq!(held(&mut store, "taken"), None, "every query's result has passed it");
}

#[test]
fn confirming_a_write_the_store_does_not_hold_is_not_an_error() {
    // A second transact-ok for a write already removed: nothing to do.
    let mut store = Store::open_in_memory().unwrap();
    let confirmed = store
        .write(|tx| tx.mark_confirmed("never-enqueued", Some(7)))
        .unwrap();
    assert!(confirmed.is_none());
}

#[test]
fn a_refused_write_leaves_the_line_and_the_writes_behind_it_go_on() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    enqueue(&mut store, "behind-it", &[slot("e2", "a-title")]);

    let id = store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap()
        .expect("the write was held");

    let outbox = store.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(outbox.len(), 1, "the refused write is not sent again");
    assert_eq!(outbox[0].event_id, "behind-it");

    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 0));

    let listed = store.read(|tx| tx.refused_page(None, page(50))).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    assert_eq!(listed[0].event_id, "refused");
    assert_eq!(listed[0].kind, RefusalKind::PermissionDenied);
    assert_eq!(listed[0].status, Some(400));
    assert_eq!(listed[0].message, "Permission denied: not perms-pass?");
    assert_eq!(listed[0].slot_count, 1);
    assert!(!listed[0].superseded);
}

#[test]
fn refusing_a_write_the_store_does_not_hold_changes_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let id = store
        .write(|tx| tx.refuse("never-enqueued", &permission_denied()))
        .unwrap();
    assert!(id.is_none());
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
}

#[test]
fn a_page_of_refusals_cannot_be_unbounded() {
    assert!(PageLimit::new(0).is_none());
    assert!(PageLimit::new(1).is_some());
    assert!(PageLimit::new(PageLimit::MAX).is_some());
    assert!(PageLimit::new(PageLimit::MAX + 1).is_none());
}

#[test]
fn refusal_reads_never_open_a_write_body() {
    // Each body here is text nothing can decode. Counting, listing and
    // supersession all still answer: they read the summary and the slots.
    let mut store = Store::open_in_memory().unwrap();
    for n in 0..20 {
        let event = format!("event-{n}");
        store
            .write(|tx| {
                tx.enqueue(&write(&event, "{{ not json", &[slot("e1", "a-title")]))?;
                tx.refuse(&event, &permission_denied())
            })
            .unwrap();
    }
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    store.write(|tx| tx.mark_confirmed("later", Some(9))).unwrap();

    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (20, 20));
    let first = store.read(|tx| tx.refused_page(None, page(7))).unwrap();
    assert_eq!(first.len(), 7);
    assert!(first.iter().all(|r| r.superseded));

    // The body is there for the one caller that asks for it by id.
    let body = store.read(|tx| tx.refused_body(first[0].id)).unwrap();
    assert_eq!(body.as_deref(), Some("{{ not json"));
}

#[test]
fn pages_of_refusals_walk_newest_first_without_repeating_a_row() {
    let mut store = Store::open_in_memory().unwrap();
    for n in 0..12 {
        let event = format!("event-{n:02}");
        store
            .write(|tx| {
                tx.enqueue(&write(&event, "[]", &[]))?;
                tx.refuse(&event, &permission_denied())
            })
            .unwrap();
    }
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let rows = store.read(|tx| tx.refused_page(cursor, page(5))).unwrap();
        if rows.is_empty() {
            break;
        }
        cursor = rows.last().map(|r| r.id);
        seen.extend(rows.into_iter().map(|r| r.event_id));
    }
    let expected: Vec<String> = (0..12).rev().map(|n| format!("event-{n:02}")).collect();
    assert_eq!(seen, expected);
}

#[test]
fn pages_of_refusals_walk_oldest_first_too_and_the_two_orders_agree() {
    let mut store = Store::open_in_memory().unwrap();
    for n in 0..12 {
        let event = format!("event-{n:02}");
        store
            .write(|tx| {
                tx.enqueue(&write(&event, "[]", &[]))?;
                tx.refuse(&event, &permission_denied())
            })
            .unwrap();
    }
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let rows = store
            .read(|tx| tx.refused_page_oldest(cursor, page(5)))
            .unwrap();
        if rows.is_empty() {
            break;
        }
        cursor = rows.last().map(|r| r.id);
        seen.extend(rows.into_iter().map(|r| r.event_id));
    }
    let expected: Vec<String> = (0..12).map(|n| format!("event-{n:02}")).collect();
    assert_eq!(seen, expected, "the order they were refused in");

    // One discarded from the middle is in neither walk, and the two walks
    // are each other backwards.
    let gone = store
        .read(|tx| tx.refused_id("event-05"))
        .unwrap()
        .expect("the refusal of event-05");
    assert!(store.write(|tx| tx.discard_refused(gone)).unwrap());
    let oldest: Vec<String> = store
        .read(|tx| tx.refused_page_oldest(None, page(50)))
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    let mut newest: Vec<String> = store
        .read(|tx| tx.refused_page(None, page(50)))
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    newest.reverse();
    assert_eq!(oldest, newest);
    assert_eq!(oldest.len(), 11);
    assert!(!oldest.iter().any(|event| event == "event-05"));
}

#[test]
fn a_later_accepted_write_supersedes_a_refusal_slot_by_slot_and_the_proof_outlives_it() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(
        &mut store,
        "refused",
        &[slot("e1", "a-title"), slot("e1", "a-status")],
    );
    let id = store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap()
        .unwrap();

    // A later write covers one of the two slots: not superseded yet.
    enqueue(&mut store, "later-title", &[slot("e1", "a-title")]);
    let newly = store
        .write(|tx| tx.mark_confirmed("later-title", Some(11)))
        .unwrap()
        .unwrap();
    assert!(newly.newly_superseded.is_empty());
    let row = &store.read(|tx| tx.refused_page(None, page(10))).unwrap()[0];
    assert_eq!((row.slot_count, row.open_slots, row.superseded), (2, 1, false));

    // The accepted write leaves the outbox, as it does once every query has
    // passed it. What it covered stays recorded.
    store.write(|tx| tx.remove_writes(&["later-title"])).unwrap();

    enqueue(&mut store, "later-status", &[slot("e1", "a-status")]);
    let newly = store
        .write(|tx| tx.mark_confirmed("later-status", Some(12)))
        .unwrap()
        .unwrap();
    assert_eq!(newly.newly_superseded, vec![id]);
    store.write(|tx| tx.remove_writes(&["later-status"])).unwrap();

    let row = &store.read(|tx| tx.refused_page(None, page(10))).unwrap()[0];
    assert_eq!((row.open_slots, row.superseded), (0, true));
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 1));
}

#[test]
fn a_write_made_before_the_refused_one_does_not_supersede_it() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "earlier", &[slot("e1", "a-title")]);
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap();
    // The earlier write is accepted after the refusal arrived. It was made
    // first, so the refused write's value was meant to replace it.
    store
        .write(|tx| tx.mark_confirmed("earlier", Some(5)))
        .unwrap();
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().superseded, 0);
}

#[test]
fn a_later_write_already_accepted_when_the_refusal_arrives_counts() {
    // Answers can arrive out of order: the later write's ok first.
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    store.write(|tx| tx.mark_confirmed("later", Some(8))).unwrap();
    store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap();
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().superseded, 1);
}

#[test]
fn deleting_the_entity_later_covers_every_slot_of_it() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(
        &mut store,
        "refused",
        &[slot("e1", "a-title"), slot("e1", "a-status"), slot("e2", "a-title")],
    );
    store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap();
    enqueue(&mut store, "delete-e1", &[Slot::whole_entity("e1")]);
    store
        .write(|tx| tx.mark_confirmed("delete-e1", Some(3)))
        .unwrap();
    let row = &store.read(|tx| tx.refused_page(None, page(10))).unwrap()[0];
    assert_eq!((row.slot_count, row.open_slots), (3, 1), "e2's slot is still open");
}

#[test]
fn a_refusal_that_sets_nothing_is_never_called_superseded() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "attrs-only", &[]);
    store
        .write(|tx| tx.refuse("attrs-only", &permission_denied()))
        .unwrap();
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 0));
}

#[test]
fn retention_retires_superseded_refusals_first_and_never_an_open_one() {
    let options = OpenOptions {
        refused: Retention::KeepNewest {
            rows: 2,
            when_full: WhenFull::RetireSuperseded,
        },
        ..OpenOptions::default()
    };
    let mut store = Store::open_in_memory_with(options).unwrap();
    for event in ["open-1", "covered", "open-2"] {
        enqueue(&mut store, event, &[slot(event, "a-title")]);
        store
            .write(|tx| tx.refuse(event, &permission_denied()))
            .unwrap();
        if event == "covered" {
            enqueue(&mut store, "covers", &[slot("covered", "a-title")]);
            store.write(|tx| tx.mark_confirmed("covers", Some(1))).unwrap();
        }
    }
    let kept: Vec<String> = store
        .read(|tx| tx.refused_page(None, page(10)))
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(kept, ["open-2", "open-1"], "the covered one went; both open ones stayed");

    // A third open refusal goes over the limit. Nothing a later write covers
    // is left to retire, so all three stay: an uncovered write is never
    // dropped by a size rule.
    enqueue(&mut store, "open-3", &[slot("open-3", "a-title")]);
    store
        .write(|tx| tx.refuse("open-3", &permission_denied()))
        .unwrap();
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 3);
}

#[test]
fn a_store_opened_under_a_size_rule_applies_it_to_what_the_file_already_holds() {
    let path = temp_dir("retention-at-open").join("store.sqlite");
    {
        // Under no rule a covered refusal stays, beside one nothing covers.
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        for event in ["covered", "open"] {
            enqueue(&mut store, event, &[slot(event, "a-title")]);
            store
                .write(|tx| tx.refuse(event, &permission_denied()))
                .unwrap();
        }
        enqueue(&mut store, "covers", &[slot("covered", "a-title")]);
        store
            .write(|tx| tx.mark_confirmed("covers", Some(1)))
            .unwrap();
        let counts = store.read(|tx| tx.refused_counts()).unwrap();
        assert_eq!((counts.total, counts.superseded), (2, 1));
    }

    // Keep none that a later write covers: the one already covered goes as
    // the store opens, and the one nothing covers stays.
    let options = OpenOptions {
        refused: Retention::KeepNewest {
            rows: 0,
            when_full: WhenFull::RetireSuperseded,
        },
        ..OpenOptions::default()
    };
    let mut store = Store::open(&path, options).unwrap();
    let kept: Vec<String> = store
        .read(|tx| tx.refused_page(None, page(10)))
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(kept, ["open"]);
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 0));

    // And from then on each goes in the transaction that covers it.
    enqueue(&mut store, "covers-open", &[slot("open", "a-title")]);
    store
        .write(|tx| tx.mark_confirmed("covers-open", Some(2)))
        .unwrap();
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
}

/// A refusal that is let go of leaves no trace but a line in the log, which
/// is not said of one that is still there after all.
#[test]
fn a_refusal_let_go_of_is_said_once_it_is_off_the_disk() {
    let said = Said::default();
    let let_go = || said.named("outbox.mutation.retired");
    let options = OpenOptions {
        refused: Retention::KeepNewest {
            rows: 0,
            when_full: WhenFull::RetireSuperseded,
        },
        ..OpenOptions::default()
    };
    let refused: Vec<String> = (0..14).map(|n| format!("refused-{n:02}")).collect();
    let covers = |tx: &mut instant_client::persist::Tx<'_>| tx.mark_confirmed("covers", Some(1)).map(|_| ());
    let gives_up = |_: ()| Err::<(), Error>(Error::Invariant("the caller gave up".into()));
    said.hears(|| {
        let mut store = Store::open_in_memory_with(options).unwrap();
        for event in &refused {
            enqueue(&mut store, event, &[slot(event, "a-title"), slot(event, "a-status")]);
            store.write(|tx| tx.refuse(event, &permission_denied())).unwrap();
        }
        let all: Vec<Slot> = refused.iter().map(|event| Slot::whole_entity(event)).collect();
        enqueue(&mut store, "covers", &all);

        // A transaction that is undone, and a step of one that goes on.
        assert!(store.write(|tx| covers(tx).and_then(gives_up)).is_err());
        store
            .write(|tx| {
                assert!(tx.nested(|tx| covers(tx).and_then(gives_up)).is_err());
                Ok(())
            })
            .unwrap();
        assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 14);
        assert!(let_go().is_empty(), "they are all there: {:?}", let_go());

        store
            .write(|tx| {
                covers(tx)?;
                assert!(let_go().is_empty(), "the disk has nothing of it yet");
                Ok(())
            })
            .unwrap();
        assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
    });

    let lines = let_go();
    assert_eq!(lines.len(), 1, "one line a transaction, however many went: {lines:?}");
    let fields = &lines[0].fields;
    assert_eq!((fields["count"].as_str(), fields["slots"].as_str()), ("14", "28"));
    assert_eq!(fields["mutation_ids"], refused[..12].join(","), "enough to find the rest by");
    assert_eq!((lines[0].level, fields["notice"].as_str()), (tracing::Level::INFO, "true"));
}

#[test]
fn send_again_puts_a_refused_write_at_the_end_of_the_line() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    let id = store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap()
        .unwrap();
    enqueue(&mut store, "made-meanwhile", &[]);

    store.write(|tx| tx.send_again(id)).unwrap();

    let ids: Vec<String> = store
        .read(|tx| tx.load_outbox())
        .unwrap()
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(ids, ["made-meanwhile", "refused"]);
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
}

#[test]
fn discarding_a_refusal_removes_its_row_body_and_slots() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    let id = store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap()
        .unwrap();
    assert!(store.write(|tx| tx.discard_refused(id)).unwrap());
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
    assert_eq!(store.read(|tx| tx.refused_body(id)).unwrap(), None);
    assert!(!store.write(|tx| tx.discard_refused(id)).unwrap());
}

#[test]
fn a_store_belongs_to_one_app_on_one_server() {
    let dir = temp_dir("bind");
    let path = dir.join("store.sqlite");
    {
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        store.bind("app-1", "https://sync.example").unwrap();
        // The same owner again is fine.
        store.bind("app-1", "https://sync.example").unwrap();
    }
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    assert!(matches!(
        store.bind("app-1", "https://other.example"),
        Err(Error::WrongOwner { .. })
    ));
    assert!(matches!(
        store.bind("app-2", "https://sync.example"),
        Err(Error::WrongOwner { .. })
    ));
}

#[test]
fn the_counts_match_the_rows_after_any_sequence_of_steps() {
    // A fixed pseudo-random walk over every step that touches a refusal.
    let mut store = Store::open_in_memory().unwrap();
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = |bound: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % bound
    };
    let mut events: Vec<String> = Vec::new();
    let mut refused: Vec<i64> = Vec::new();
    for step in 0..400 {
        match next(5) {
            0 | 1 => {
                let event = format!("event-{step}");
                let entity = format!("e{}", next(6));
                let facet = format!("a{}", next(3));
                enqueue(&mut store, &event, &[slot(&entity, &facet)]);
                events.push(event);
            }
            2 if !events.is_empty() => {
                let event = events.remove(next(events.len() as u64) as usize);
                if let Some(id) = store
                    .write(|tx| tx.refuse(&event, &permission_denied()))
                    .unwrap()
                {
                    refused.push(id);
                }
            }
            3 if !events.is_empty() => {
                let event = events.remove(next(events.len() as u64) as usize);
                store
                    .write(|tx| {
                        tx.mark_confirmed(&event, Some(step))?;
                        tx.remove_writes(&[event.as_str()])
                    })
                    .unwrap();
            }
            4 if !refused.is_empty() => {
                let id = refused.remove(next(refused.len() as u64) as usize);
                store.write(|tx| tx.discard_refused(id)).unwrap();
            }
            _ => {}
        }
        let counts = store.read(|tx| tx.refused_counts()).unwrap();
        let audited = store.read(|tx| tx.audit_refused_counts()).unwrap();
        assert_eq!(counts, audited, "after step {step}");
    }
    assert!(store.read(|tx| tx.refused_counts()).unwrap().total > 0);
}

// ---------------------------------------------------------------------------
// What the common path costs, and what the store keeps in mind to make it so
// ---------------------------------------------------------------------------
//
// The store keeps two numbers in memory: how many refusals it holds and how
// many of them a later write could still cover. While they are 0, a new write
// looks for no refusal and an accepted write marks none. These tests hold
// that shortcut to the rows: wherever the numbers change, the next step must
// behave as if it had read them from the tables.

#[test]
fn the_outbox_counts_what_it_wrote() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "w1", &[slot("e1", "a")]);
    enqueue(&mut store, "w2", &[slot("e1", "b")]);
    // The same event again is not a second write.
    enqueue(&mut store, "w1", &[slot("e1", "a")]);
    store.write(|tx| tx.mark_confirmed("w1", Some(41))).unwrap();
    // Neither is an answer for a write the store does not hold.
    store.write(|tx| tx.mark_confirmed("unknown", Some(42))).unwrap();
    store.write(|tx| tx.remove_writes(&["w1", "never-held"])).unwrap();

    let written = store.metrics();
    assert_eq!(
        (written.outbox_enqueues, written.outbox_confirms, written.outbox_removals),
        (2, 1, 1)
    );
    assert_eq!(written.commits, 4, "one for each transaction that changed something");
}

#[test]
fn a_store_reopened_with_an_open_refusal_still_marks_what_a_later_write_covers() {
    let dir = temp_dir("open-refusal");
    let path = dir.join("store.sqlite");
    let id = {
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
        store
            .write(|tx| tx.refuse("refused", &permission_denied()))
            .unwrap()
            .unwrap()
    };

    // The next process has not seen the refusal happen. It reads that one is
    // open when it opens the file.
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    let confirmed = store
        .write(|tx| tx.mark_confirmed("later", Some(11)))
        .unwrap()
        .unwrap();
    assert_eq!(confirmed.newly_superseded, vec![id]);
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 1));
    assert_eq!(counts, store.read(|tx| tx.audit_refused_counts()).unwrap());
}

#[test]
fn accepting_a_write_marks_a_refusal_made_after_an_earlier_one_was_discarded() {
    let mut store = Store::open_in_memory().unwrap();

    // A refusal comes and goes: none is open again.
    enqueue(&mut store, "first-refused", &[slot("e1", "a-title")]);
    let first = store
        .write(|tx| tx.refuse("first-refused", &permission_denied()))
        .unwrap()
        .unwrap();
    assert!(store.write(|tx| tx.discard_refused(first)).unwrap());
    enqueue(&mut store, "nothing-to-cover", &[slot("e1", "a-title")]);
    let confirmed = store
        .write(|tx| tx.mark_confirmed("nothing-to-cover", Some(10)))
        .unwrap()
        .unwrap();
    assert!(confirmed.newly_superseded.is_empty());

    // A new refusal is open at once, with no reopening of the store.
    enqueue(&mut store, "second-refused", &[slot("e2", "a-title")]);
    let second = store
        .write(|tx| tx.refuse("second-refused", &permission_denied()))
        .unwrap()
        .unwrap();
    enqueue(&mut store, "covers-it", &[slot("e2", "a-title")]);
    let confirmed = store
        .write(|tx| tx.mark_confirmed("covers-it", Some(11)))
        .unwrap()
        .unwrap();
    assert_eq!(confirmed.newly_superseded, vec![second]);

    // Superseded, it is no longer open: a third write of the slot marks
    // nothing, and the counts are still the rows'.
    enqueue(&mut store, "after-it", &[slot("e2", "a-title")]);
    let confirmed = store
        .write(|tx| tx.mark_confirmed("after-it", Some(12)))
        .unwrap()
        .unwrap();
    assert!(confirmed.newly_superseded.is_empty());
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 1));
    assert_eq!(counts, store.read(|tx| tx.audit_refused_counts()).unwrap());
}

#[test]
fn a_refusal_sent_again_is_no_longer_open_and_its_event_is_a_write_again() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    let id = store
        .write(|tx| tx.refuse("refused", &permission_denied()))
        .unwrap()
        .unwrap();

    // While it is a refusal, its event cannot be enqueued as a new write.
    let again = store.write(|tx| tx.enqueue(&write("refused", "[]", &[])));
    assert!(matches!(again, Err(Error::Invariant(_))));

    let resent = store.write(|tx| tx.send_again(id)).unwrap().unwrap();
    assert_eq!(resent.event_id, "refused");
    // It is in the line: enqueueing it names the write already held.
    let seq = store
        .write(|tx| tx.enqueue(&write("refused", "[]", &[])))
        .unwrap();
    assert_eq!(seq, resent.seq);

    // No refusal is open: a later write of the slot marks nothing.
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    let confirmed = store
        .write(|tx| tx.mark_confirmed("later", Some(11)))
        .unwrap()
        .unwrap();
    assert!(confirmed.newly_superseded.is_empty());
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
}

#[test]
fn a_refusal_that_was_undone_is_not_kept_in_mind() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "kept-in-line", &[slot("e1", "a-title")]);

    // The transaction that refuses it fails: the refusal never happened.
    let undone: Result<(), Error> = store.write(|tx| {
        tx.refuse("kept-in-line", &permission_denied())?;
        Err(Error::Invariant("the caller gave up".into()))
    });
    assert!(undone.is_err());
    assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 0);
    // Its event is still a held write, not a refused one.
    let seq = store
        .write(|tx| tx.enqueue(&write("kept-in-line", "[]", &[])))
        .unwrap();
    assert_eq!(seq, 1);

    // The same inside one step of a transaction that goes on. What the step
    // did is undone, and the rest of the transaction sees it undone: the
    // accepted write that follows finds nothing to cover.
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    let confirmed = store
        .write(|tx| {
            let failed: Result<(), Error> = tx.nested(|tx| {
                tx.refuse("kept-in-line", &permission_denied())?;
                Err(Error::Invariant("this step failed".into()))
            });
            assert!(failed.is_err());
            tx.mark_confirmed("later", Some(11))
        })
        .unwrap()
        .unwrap();
    assert!(confirmed.newly_superseded.is_empty());
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (0, 0));
    assert_eq!(store.read(|tx| tx.load_outbox()).unwrap().len(), 2);
}

#[test]
fn a_refusal_and_the_write_that_covers_it_in_one_transaction_are_both_seen() {
    let mut store = Store::open_in_memory().unwrap();
    enqueue(&mut store, "refused", &[slot("e1", "a-title")]);
    enqueue(&mut store, "later", &[slot("e1", "a-title")]);
    // One batch of the client's jobs: the refusal, then the acceptance.
    let (id, confirmed) = store
        .write(|tx| {
            let id = tx.nested(|tx| tx.refuse("refused", &permission_denied()))?;
            let confirmed = tx.nested(|tx| tx.mark_confirmed("later", Some(11)))?;
            Ok((id.unwrap(), confirmed.unwrap()))
        })
        .unwrap();
    assert_eq!(confirmed.newly_superseded, vec![id]);
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 1));
}

#[test]
fn a_frame_of_accepted_writes_is_marked_in_one_commit_as_each_would_be_alone() {
    let dir = temp_dir("confirm-batch");
    let mut store = Store::open(dir.join("store.sqlite"), OpenOptions::default()).unwrap();

    // A refusal, then 64 writes made after it. One of them sets what the
    // refused write set.
    enqueue(&mut store, "refused", &[slot("e7", "a-title")]);
    store.write(|tx| tx.refuse("refused", &permission_denied())).unwrap();
    let ids: Vec<String> = (0..64).map(|n| format!("event-{n}")).collect();
    for (n, id) in ids.iter().enumerate() {
        enqueue(&mut store, id, &[slot(&format!("e{n}"), "a-title")]);
    }

    // The server takes all 64 in one frame: one transaction there, one id.
    let before = store.metrics();
    let mut asked: Vec<&str> = ids.iter().map(String::as_str).collect();
    asked.push("never-held");
    let confirmed = store.write(|tx| tx.mark_confirmed_batch(&asked, Some(41))).unwrap();
    let cost = store.metrics().since(&before);
    assert_eq!((cost.commits, cost.outbox_confirms), (1, 64), "one commit for the frame");

    // Each is marked as it would be alone, and a write the store does not
    // hold is passed over.
    assert_eq!(confirmed.len(), 64);
    let rows = store.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(rows.len(), 64);
    assert!(rows.iter().all(|row| row.state == WriteState::Confirmed && row.tx_id == Some(41)));
    // The one that set the refused write's slot covers the refusal.
    let covering: Vec<&str> = confirmed
        .iter()
        .zip(&ids)
        .filter(|(done, _)| !done.newly_superseded.is_empty())
        .map(|(_, id)| id.as_str())
        .collect();
    assert_eq!(covering, vec!["event-7"]);
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (1, 1));
    assert_eq!(store.read(|tx| tx.audit_refused_counts()).unwrap(), counts);

    // A frame of nothing is nothing.
    assert!(store.write(|tx| tx.mark_confirmed_batch(&[], Some(42))).unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// One row a waiting write
// ---------------------------------------------------------------------------

/// The places in the outbox's table, by a second connection: each with the
/// write it holds, or nobody's.
fn places(path: &Path) -> Vec<(i64, Option<String>)> {
    let db = Connection::open(path).unwrap();
    let mut read = db
        .prepare("SELECT place, CASE WHEN state IS NOT NULL THEN event_id END FROM outbox ORDER BY place")
        .unwrap();
    let rows = read.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    rows.map(Result::unwrap).collect()
}

fn waiting(store: &mut Store) -> Vec<String> {
    store.read(|tx| tx.load_outbox()).unwrap().into_iter().map(|row| row.event_id).collect()
}

/// A write as a host makes it: the text it was made from, and when.
fn made(store: &mut Store, event: &str, host_body: &str, at_ms: Option<i64>) {
    store
        .write(|tx| {
            let what = Made { host_body: Some(host_body), at_ms, offered: false };
            tx.enqueue_made(&write(event, "[]", &[slot("e1", "todos/title")]), what)
        })
        .unwrap();
}

fn host_body(store: &mut Store, event: &str) -> Option<String> {
    store.read(|tx| tx.held_write(event)).unwrap().and_then(|held| held.host_body)
}

#[test]
fn a_place_is_used_again_and_a_long_line_leaves_only_the_first_ones() {
    let path = temp_dir("places").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    for n in 0..40 {
        let event = format!("one-{n}");
        enqueue(&mut store, &event, &[slot("e1", "todos/title")]);
        store.write(|tx| tx.mark_confirmed(&event, Some(n))).unwrap();
        assert_eq!(store.write(|tx| tx.remove_writes(&[&event])).unwrap(), 1);
    }
    assert_eq!(places(&path), [(1, None)], "one write at a time takes one place");

    let line: Vec<String> = (0..40).map(|n| format!("line-{n:02}")).collect();
    for event in &line {
        enqueue(&mut store, event, &[]);
    }
    assert_eq!(waiting(&mut store), line, "in the order they were made, whatever place each has");
    assert_eq!(places(&path).len(), 40);
    let gone: Vec<&str> = line.iter().map(String::as_str).collect();
    assert_eq!(store.write(|tx| tx.remove_writes(&gone)).unwrap(), 40);
    let left = places(&path);
    assert!(left.len() <= 16 && left.iter().all(|(_, held)| held.is_none()), "{left:?}");

    // The next process finds the places too.
    drop(store);
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    enqueue(&mut store, "next", &[]);
    assert_eq!(places(&path)[0], (1, Some("next".to_string())));
    assert_eq!(places(&path).len(), left.len());
    assert_eq!(waiting(&mut store), ["next"]);
}

#[test]
fn a_write_put_where_another_was_says_nothing_of_it() {
    let path = temp_dir("nothing-of-it").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    made(&mut store, "first", "what the first was made from", Some(1_000));
    store.write(|tx| tx.mark_confirmed("first", Some(7))).unwrap();
    store.write(|tx| tx.remove_writes(&["first"])).unwrap();
    assert_eq!(store.read(|tx| tx.held_write("first")).unwrap(), None);

    enqueue(&mut store, "second", &[]);
    drop(store);
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let rows = store.read(|tx| tx.load_outbox()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].event_id.as_str(), rows[0].state), ("second", WriteState::Pending));
    assert_eq!((rows[0].tx_id, rows[0].confirmed_at_ms, rows[0].offered), (None, None, false));
    assert_eq!(host_body(&mut store, "second"), None);
}

#[test]
fn a_long_body_does_not_stay_behind_its_write() {
    let path = temp_dir("long-body").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    // Text that packs into nothing shorter.
    let mut n = 7u64;
    let long: String = (0..200_000)
        .map(|_| {
            n = n.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            char::from(b'!' + ((n >> 40) % 90) as u8)
        })
        .collect();
    made(&mut store, "long", &long, None);
    assert_eq!(host_body(&mut store, "long").as_deref(), Some(long.as_str()));
    store.write(|tx| tx.remove_writes(&["long"])).unwrap();
    let kept: Option<i64> =
        Connection::open(&path).unwrap().query_row("SELECT length(body) FROM outbox", [], |r| r.get(0)).unwrap();
    assert_eq!(kept, None);
}

#[test]
fn a_job_that_fails_leaves_the_line_and_its_places_as_they_were() {
    let path = temp_dir("undone").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    for event in ["done", "stays"] {
        enqueue(&mut store, event, &[slot("e1", "todos/title")]);
    }
    store.write(|tx| tx.remove_writes(&["done"])).unwrap();
    let before = places(&path);
    let failed: Result<(), Error> = store.write(|tx| {
        tx.enqueue(&write("undone-1", "[]", &[]))?;
        tx.enqueue(&write("undone-2", "[]", &[]))?;
        tx.enqueue_over("undone-2", &write("undone-3", "[]", &[]), Made::default())?;
        tx.mark_confirmed("stays", Some(1))?;
        tx.remove_writes(&["stays"])?;
        Err(Error::Invariant("the caller gave up".into()))
    });
    assert!(failed.is_err());
    assert_eq!(places(&path), before);
    assert_eq!(waiting(&mut store), ["stays"]);
    // And what finds them in memory was undone with them.
    enqueue(&mut store, "undone-1", &[]);
    assert_eq!(waiting(&mut store), ["stays", "undone-1"]);
    assert_eq!(places(&path).len(), before.len());
}

#[test]
fn the_line_is_in_the_order_the_writes_say_they_were_made() {
    let clock = Arc::new(AtomicI64::new(10_000));
    let now = clock.clone();
    let path = temp_dir("order").join("store.sqlite");
    let options = || {
        let now = now.clone();
        OpenOptions { clock: Some(Arc::new(move || now.load(Ordering::Relaxed))), ..OpenOptions::default() }
    };
    let mut store = Store::open(&path, options()).unwrap();
    made(&mut store, "at-3000", "", Some(3_000));
    made(&mut store, "at-1000", "", Some(1_000));
    enqueue(&mut store, "now", &[]);
    // A clock set back moves no write to the front.
    clock.store(2_000, Ordering::Relaxed);
    enqueue(&mut store, "later", &[]);
    made(&mut store, "at-2000", "", Some(2_000));
    let line = ["at-1000", "at-2000", "at-3000", "now", "later"];
    assert_eq!(waiting(&mut store), line);

    drop(store);
    let mut store = Store::open(&path, options()).unwrap();
    assert_eq!(waiting(&mut store), line, "and for the next process");
    enqueue(&mut store, "last", &[]);
    assert_eq!(waiting(&mut store).last().map(String::as_str), Some("last"));
}

#[test]
fn a_write_in_the_place_of_another_is_the_one_that_is_held() {
    let path = temp_dir("in-place").join("store.sqlite");
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    let over = |store: &mut Store, replaced: &str, event: &str| {
        store
            .write(|tx| {
                let made = Made { host_body: Some(event), ..Made::default() };
                tx.enqueue_over(replaced, &write(event, "[]", &[slot("e1", "todos/title")]), made)
            })
            .unwrap()
    };
    enqueue(&mut store, "before", &[]);
    made(&mut store, "typed-0", "typed-0", None);
    let mut numbers = Vec::new();
    for n in 1..=100 {
        numbers.push(over(&mut store, &format!("typed-{}", n - 1), &format!("typed-{n}")));
    }
    assert!(numbers.windows(2).all(|two| two[0] < two[1]), "each is a later write");
    assert_eq!(waiting(&mut store), ["before", "typed-100"]);
    assert_eq!(places(&path).len(), 2);
    assert_eq!(store.read(|tx| tx.held_write("typed-99")).unwrap(), None);
    assert_eq!(host_body(&mut store, "typed-100").as_deref(), Some("typed-100"));

    // One the server took is not replaced, nor is one that is gone.
    store.write(|tx| tx.mark_confirmed("typed-100", Some(1))).unwrap();
    over(&mut store, "typed-100", "after");
    assert_eq!(waiting(&mut store), ["before", "typed-100", "after"]);
    store.write(|tx| tx.remove_writes(&["typed-100", "after"])).unwrap();
    over(&mut store, "after", "alone");
    assert_eq!(waiting(&mut store), ["before", "alone"]);
    drop(store);
    let mut store = Store::open(&path, OpenOptions::default()).unwrap();
    assert_eq!(waiting(&mut store), ["before", "alone"]);
}

// ---------------------------------------------------------------------------
// Two clients of one file
// ---------------------------------------------------------------------------

/// Each client keeps in memory which places are free, where each write is and
/// which number comes next. Two processes of one app may both have its store
/// open, and neither puts a write where the other just put one.
#[test]
fn two_clients_of_one_file_hold_one_line() {
    let path = temp_dir("two-clients").join("store.sqlite");
    let open = || Store::open(&path, OpenOptions::default()).unwrap();
    let mut one = open();
    for event in ["done-0", "done-1", "done-2"] {
        enqueue(&mut one, event, &[]);
    }
    assert_eq!(one.write(|tx| tx.remove_writes(&["done-0", "done-1", "done-2"])).unwrap(), 3);
    let mut two = open();

    let mut line: Vec<String> = (0..20).map(|n| format!("write-{n:02}")).collect();
    for (n, event) in line.iter().enumerate() {
        enqueue(if n % 2 == 0 { &mut one } else { &mut two }, event, &[slot("e1", "todos/title")]);
    }
    for (who, store) in [("the first", &mut one), ("the second", &mut two), ("the next", &mut open())] {
        assert_eq!(waiting(store), line, "{who}");
    }

    // What one of them made, the other can say of what became of it.
    two.write(|tx| tx.mark_confirmed("write-00", Some(1))).unwrap().expect("the first's is held");
    one.write(|tx| tx.refuse("write-01", &permission_denied())).unwrap().expect("the second's is held");
    assert_eq!(one.write(|tx| tx.remove_writes(&["write-00"])).unwrap(), 1);
    enqueue(&mut two, "write-20", &[]);
    enqueue(&mut one, "write-21", &[]);
    line = (2..22).map(|n| format!("write-{n:02}")).collect();
    for (who, store) in [("the first", &mut one), ("the second", &mut two), ("the next", &mut open())] {
        assert_eq!(waiting(store), line, "{who}");
        assert_eq!(store.read(|tx| tx.refused_counts()).unwrap().total, 1, "{who}");
    }
}

#[test]
fn clients_that_open_a_new_file_at_the_same_time_all_open_it() {
    for round in 0..12 {
        let path = temp_dir(&format!("at-once-{round}")).join("store.sqlite");
        let start = Arc::new(std::sync::Barrier::new(4));
        let clients: Vec<_> = (0..4)
            .map(|n| {
                let (path, start) = (path.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    let mut store = Store::open(&path, OpenOptions::default())?;
                    store.write(|tx| tx.enqueue(&write(&format!("from-{n}"), "[]", &[])))
                })
            })
            .collect();
        for client in clients {
            client.join().unwrap().unwrap_or_else(|why| panic!("round {round}: {why}"));
        }
        let mut line = waiting(&mut Store::open(&path, OpenOptions::default()).unwrap());
        line.sort();
        assert_eq!(line, ["from-0", "from-1", "from-2", "from-3"], "round {round}");
    }
}
