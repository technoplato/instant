//! The store's thread, as the client drives it: jobs in the order they were
//! sent, one commit for every job that waited together, no savepoint for a
//! job that is alone, and a failure that undoes one job and no other.

use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::{Error, NewWrite, Tx};
use instant_client::ClientError;
use said::Said;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

#[path = "support/said.rs"]
#[allow(dead_code)]
mod said;

fn store() -> Durable {
    Durable::in_memory(DurableOptions::default()).expect("a store in memory")
}

/// Put a write with this id in the outbox.
fn put(event: String) -> impl FnOnce(&mut Tx<'_>) -> instant_client::persist::Result<()> + Send + 'static {
    move |tx| {
        tx.enqueue(&NewWrite {
            event_id: &event,
            steps: "[]",
            slots: &[],
        })
        .map(|_| ())
    }
}

/// Put a write in the outbox, then fail.
fn put_then_fail(event: String) -> impl FnOnce(&mut Tx<'_>) -> instant_client::persist::Result<()> + Send + 'static {
    move |tx| {
        put(event)(tx)?;
        Err(Error::Invariant("this job gave up".into()))
    }
}

async fn outbox(durable: &Durable) -> Vec<String> {
    durable
        .run(|tx| tx.load_outbox())
        .await
        .expect("read the outbox")
        .into_iter()
        .map(|row| row.event_id)
        .collect()
}

/// Hold the store's thread inside a job until the returned sender is used or
/// dropped. Returns once the thread is in that job, so that everything sent
/// after this waits together.
fn hold_the_thread(durable: &Durable) -> mpsc::Sender<()> {
    let (release, gate) = mpsc::channel::<()>();
    let (entered, is_in) = mpsc::channel::<()>();
    durable.submit("hold the thread for a test", move |_tx| {
        let _ = entered.send(());
        let _ = gate.recv_timeout(Duration::from_secs(10));
        Ok(())
    });
    is_in
        .recv_timeout(Duration::from_secs(10))
        .expect("the store's thread took the job");
    release
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_alone_is_its_own_transaction_and_one_that_fails_leaves_nothing() {
    let durable = store();
    durable.run(put("a".into())).await.expect("the first write");
    let after_one = durable.metrics();
    assert_eq!((after_one.commits, after_one.outbox_enqueues), (1, 1));

    // A job that fails by itself: its own error comes back, nothing it did
    // is kept, and nothing was committed.
    let failed = durable.run(put_then_fail("b".into())).await;
    match failed {
        Err(ClientError::Persistence(why)) => assert!(why.contains("this job gave up"), "{why}"),
        other => panic!("the job's own error is the answer, not {other:?}"),
    }
    assert_eq!(durable.metrics(), after_one, "a job that was undone wrote nothing");

    // The store goes on.
    durable.run(put("c".into())).await.expect("the next write");
    assert_eq!(outbox(&durable).await, vec!["a", "c"]);
    assert_eq!(durable.metrics().outbox_enqueues, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_that_wait_together_share_a_commit_and_a_failure_among_them_undoes_only_itself() {
    let durable = store();
    let release = hold_the_thread(&durable);
    let before = durable.metrics();

    // Forty jobs arrive while the thread is busy. The twentieth fails.
    let told = Arc::new(AtomicBool::new(false));
    for n in 0..40 {
        if n == 20 {
            let told = told.clone();
            durable.submit_or(
                "fail in the middle of a batch",
                put_then_fail("failed".into()),
                move || told.store(true, Ordering::SeqCst),
            );
        } else {
            durable.submit("keep a write", put(format!("w{n:02}")));
        }
    }
    drop(release);
    durable.flush().await.expect("flush");
    let cost = durable.metrics().since(&before);

    let held = outbox(&durable).await;
    let expected: Vec<String> = (0..40).filter(|n| *n != 20).map(|n| format!("w{n:02}")).collect();
    assert_eq!(held, expected, "every other job stands, in the order it was sent");
    assert!(told.load(Ordering::SeqCst), "whoever sent the failed job was told");

    // The held job, the forty together, and at most one more for the flush
    // if it arrived after the batch was taken: not forty commits.
    assert!(
        (2..=3).contains(&cost.commits),
        "40 jobs that waited together cost {} commits",
        cost.commits
    );
    assert_eq!(cost.outbox_enqueues, 39, "the failed job's write is not counted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_is_told_when_its_job_did_not_land_and_only_then() {
    let durable = store();
    let (lost, landed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    {
        let lost = lost.clone();
        durable.submit_or("fail alone", put_then_fail("x".into()), move || lost.store(true, Ordering::SeqCst));
    }
    durable.flush().await.expect("flush");
    {
        let landed = landed.clone();
        durable.submit_or("land", put("y".into()), move || landed.store(true, Ordering::SeqCst));
    }
    durable.flush().await.expect("flush");
    assert!(lost.load(Ordering::SeqCst), "the job failed: its sender must stop believing it landed");
    assert!(!landed.load(Ordering::SeqCst), "the job landed: nothing to take back");
    assert_eq!(outbox(&durable).await, vec!["y"]);
}

/// Nobody waits for such a job, so that it failed is an error in the log of
/// whoever heard what was said where the store was opened: its thread is
/// nobody else's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_store_could_not_do_with_nobody_waiting_is_said_as_an_error() {
    let said = Said::default();
    let durable = said.hears(store);
    durable.submit("keep the write", put_then_fail("a".into()));
    durable.submit("keep another", put("b".into()));
    durable.flush().await.expect("flush");
    let lines = said.lines();
    assert_eq!(lines.len(), 1, "one of the two failed: {lines:?}");
    let line = &lines[0];
    assert_eq!((line.level, line.name), (tracing::Level::ERROR, "store.work-failed"));
    assert_eq!(line.fields["work"], "keep the write");
    assert!(line.fields["error"].contains("this job gave up"), "{line:?}");
    assert_eq!(line.thread.as_deref(), Some("instant-store"));

    // What is sent to a store that is closed is no fault of the store's.
    durable.close().await;
    said.hears(|| durable.submit("keep one more", put("c".into())));
    assert_eq!(said.lines().len(), 1, "{:?}", said.lines());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_handle_reads_the_same_counts() {
    let durable = store();
    let other = durable.clone();
    durable.run(put("a".into())).await.expect("a write");
    assert_eq!(durable.metrics(), other.metrics());
    assert_eq!(other.metrics().outbox_enqueues, 1);
}

/// A store told to close has its file closed, whoever still holds a handle:
/// the next to open it can be the only one there. What was sent before is on
/// disk, and what is sent after is refused.
#[tokio::test]
async fn a_store_told_to_close_lets_go_of_its_file_whoever_holds_a_handle() {
    let dir = std::env::temp_dir().join(format!("instant-client-durable-close-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let path = dir.join("store.sqlite");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    let another = durable.clone();
    // SQLite takes a file out of its log mode only for the one connection
    // that has it open.
    let is_mine_alone = || {
        let db = rusqlite::Connection::open(&path).unwrap();
        db.busy_timeout(Duration::ZERO).unwrap();
        db.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get::<_, String>(0)).is_ok_and(|mode| mode == "delete")
    };
    durable.submit("put a write", put("before".into()));
    assert!(!is_mine_alone(), "the store has it open");

    durable.close().await;

    assert!(is_mine_alone());
    assert!(another.run(|_| Ok(())).await.is_err(), "nothing runs after it");
    assert!(another.read(|_| Ok(())).await.is_err());
    another.close().await;
    let again = Durable::open(&path, DurableOptions::default()).expect("open it again");
    assert_eq!(outbox(&again).await, ["before"]);
}
