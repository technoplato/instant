//! A store on a disk in trouble.
//!
//! ```text
//!   no room ─────┬─ a write is refused in SQLite's own words and is not
//!                │  shown; what was kept is there, and can be read
//!                ├─ what waits is sent all the same
//!                └─ what the server says is shown, and is on the disk once
//!                   there is room and it says more
//!   sealed ──────── every job says why it did not run, and is not half done
//! ```
//!
//! The words matter: a host tells from them whether trying again can help.
//! The trouble is made in SQLite's own file layer (`support/disk_writes.rs`).

#[path = "support/disk_writes.rs"]
#[allow(dead_code)]
mod disk;
#[path = "support/line.rs"]
#[allow(dead_code)]
mod line;
mod support;

use disk::{alone, in_trouble, Trouble};
use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::device::Scope;
use instant_client::persist::{NewWrite, Tx};
use instant_client::{ClientError, Reactor};
use line::*;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use support::*;

/// What whoever asked was told.
fn reason<T>(told: Result<T, ClientError>) -> String {
    told.err().expect("the disk could not do it").to_string()
}

/// The todos this device holds, whatever any server says now.
async fn held(reactor: &Reactor) -> Vec<String> {
    let rows = reactor.device_read(Scope::of("todos")).await.expect("what is there can be read");
    let mut ids: Vec<String> = rows.entities.iter().filter_map(|(id, _)| id.to_text()).collect();
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_a_full_disk_has_no_room_for_says_so_and_is_not_shown() {
    let _alone = alone();
    let home = Home::used("full").await;
    let (reactor, durable) = home.opened().await;
    let mut rows = todos(&reactor).await;
    let before = write(&reactor, "t1", "before").await;
    shows(&mut rows, &[("t1", "before")]).await;
    {
        let _full = in_trouble(Trouble::Full);
        let why = reason(reactor.enqueue_write(titled("t2", "no room")).await);
        assert!(why.contains("database or disk is full"), "{why}");
        // One that would have taken the first one's place leaves it there.
        let why = reason(reactor.enqueue_write(titled("t1", "nor for this")).await);
        assert!(why.contains("database or disk is full"), "{why}");
        shows(&mut rows, &[("t1", "before")]).await;
        assert_eq!(waiting(&reactor).await, texts(&[&before]));
        assert_eq!(held(&reactor).await, ["t1"]);
    }
    let after = write(&reactor, "t2", "after").await;
    shows(&mut rows, &[("t1", "before"), ("t2", "after")]).await;
    reactor.stop().await;
    drop((reactor, durable, rows));
    home.closed().await;

    let mock = home.serve(Opts::default()).await;
    let (reactor, _durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    shows(&mut rows, &[("t1", "before"), ("t2", "after")]).await;
    eventually("both were sent", async || sent(&mock) == texts(&[&before, &after])).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_waits_is_sent_though_the_disk_is_full() {
    let _alone = alone();
    let home = Home::used("full-sends").await;
    let (reactor, durable) = home.opened().await;
    let mut rows = todos(&reactor).await;
    let waits = write(&reactor, "t1", "waits").await;
    let _full = in_trouble(Trouble::Full);
    let mock = home.serve(Opts::default()).await;
    reactor.start().await.expect("start");
    eventually("it was sent", async || sent(&mock) == texts(&[&waits])).await;
    eventually("the server took it", async || waiting(&reactor).await.is_empty()).await;
    shows(&mut rows, &[("t1", "waits")]).await;
    // The device's rows were to take it, and could not: what a host reads of
    // them still has it.
    let _ = durable.flush().await;
    assert_eq!(held(&reactor).await, ["t1"]);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_the_server_says_while_the_disk_is_full_is_kept_once_there_is_room() {
    let _alone = alone();
    let home = Home::new("full-server").await;
    let mock = home.serve(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "stays"}));
    mock.put("todos", "t2", json!({"title": "goes"}));
    let (reactor, durable) = home.started().await;
    let mut rows = todos(&reactor).await;
    shows(&mut rows, &[("t1", "stays"), ("t2", "goes")]).await;
    durable.flush().await.expect("both are kept");
    let tell = || mock.send(Ctl::Refresh { only: vec![] });
    {
        let _full = in_trouble(Trouble::Full);
        mock.put("todos", "t3", json!({"title": "came"}));
        tell();
        shows(&mut rows, &[("t1", "stays"), ("t2", "goes"), ("t3", "came")]).await;
        mock.delete("todos", "t2");
        tell();
        shows(&mut rows, &[("t1", "stays"), ("t3", "came")]).await;
        // Both were tried while there was no room. What a flush says of that
        // depends on whether it shared a transaction with one of them.
        let _ = durable.flush().await;
    }
    mock.put("todos", "t4", json!({"title": "later"}));
    tell();
    let now = [("t1", "stays"), ("t3", "came"), ("t4", "later")];
    shows(&mut rows, &now).await;
    durable.flush().await.expect("there is room");
    reactor.stop().await;
    drop((reactor, durable, rows));
    home.closed().await;
    mock.stop_listening().await;

    // The next launch, with no server to ask.
    let (reactor, _durable) = home.opened().await;
    let mut rows = todos(&reactor).await;
    shows(&mut rows, &now).await;
    assert_eq!(held(&reactor).await, ["t1", "t3", "t4"], "the one that went is gone from every list");
}

/// Put a write with this id in the outbox.
fn put(event: &'static str) -> impl FnOnce(&mut Tx<'_>) -> instant_client::persist::Result<()> + Send + 'static {
    move |tx| tx.enqueue(&NewWrite { event_id: event, steps: "[]", slots: &[] }).map(|_| ())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_of_a_store_whose_file_is_sealed_says_why_it_did_not_run() {
    let _alone = alone();
    let dir = std::env::temp_dir().join(format!("instant-client-sealed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a folder");
    let path = dir.join("store.sqlite");
    let durable = Durable::open(&path, DurableOptions::default()).expect("open the store");
    durable.run(put("before")).await.expect("kept");
    {
        // The store's thread is busy, so that what is sent next waits together.
        let (release, gate) = mpsc::channel::<()>();
        let (entered, is_in) = mpsc::channel::<()>();
        durable.submit("hold the thread for a test", move |_tx| {
            let _ = entered.send(());
            let _ = gate.recv();
            Ok(())
        });
        is_in.recv().expect("the store's thread took the job");
        let _sealed = in_trouble(Trouble::Sealed);
        let (one, another) = (durable.begin(put("one")), durable.begin(put("another")));
        let told = Arc::new(AtomicBool::new(false));
        let tell = told.clone();
        durable.submit_or("put a write nobody waits for", put("alone"), move || tell.store(true, Ordering::SeqCst));
        drop(release);
        for why in [reason(one.await), reason(another.await)] {
            assert!(why.contains("disk I/O error"), "of several together: {why}");
        }
        let why = reason(durable.run(put("by itself")).await);
        assert!(why.contains("disk I/O error"), "of one by itself: {why}");
        assert!(told.load(Ordering::SeqCst), "whoever sent it is told that it did not land");
        let why = reason(durable.read(|tx| tx.load_outbox()).await);
        assert!(why.contains("disk I/O error"), "of a read: {why}");
        let why = reason(Durable::open(&path, DurableOptions::default()));
        assert!(why.contains("unable to open database file"), "of an open: {why}");
    }
    durable.run(put("after")).await.expect("kept");
    let waiting = durable.read(|tx| tx.load_outbox()).await.expect("read");
    assert_eq!(waiting.into_iter().map(|write| write.event_id).collect::<Vec<_>>(), ["before", "after"]);
    drop(durable);
    let _ = std::fs::remove_dir_all(&dir);
}
