//! A host takes back writes it made by mistake, while they wait.
//!
//! ```text
//!   never given to a server ─▶ gone: off the disk, off the screen, never sent
//!   given to one, unanswered ─▶ kept: the server may hold it already
//! ```
//!
//! Whether a write was ever given to a server is kept on disk before the
//! first frame that carries it goes out, so a process that ends with the
//! frame on the wire leaves the next one knowing.

#[path = "support/line.rs"]
mod line;
mod support;

use instant_client::Waiting;
use line::*;
use serde_json::json;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_no_server_was_given_are_taken_back_whole_and_the_others_stand() {
    let path = temp_store("never-given");
    // A first process shows a row of the server's, and keeps it.
    {
        let mock = Mock::start(Opts::default()).await;
        mock.put("todos", "t1", json!({"id": "t1", "title": "the server's"}));
        let (reactor, durable) = started(&path, &mock.url()).await;
        let mut rows = todos(&reactor).await;
        shows(&mut rows, &[("t1", "the server's")]).await;
        durable.flush().await.expect("flush");
        reactor.stop().await;
    }

    // The next has no server, and writes over that row and beside it.
    let addr = Mock::free_addr().await;
    let (reactor, durable) = started(&path, &url_of(addr)).await;
    let mut rows = todos(&reactor).await;
    let mistake = write(&reactor, "t1", "a mistake").await;
    let other = write(&reactor, "t2", "meant").await;
    let later = write(&reactor, "t1", "a later mistake").await;
    shows(&mut rows, &[("t1", "a later mistake"), ("t2", "meant")]).await;

    // Those that name the row, by what a discard would do with each.
    let of_the_row: Vec<Waiting> = reactor.waiting(&["t1".to_string()]).await;
    let listed: Vec<(&String, bool)> = of_the_row.iter().map(|write| (&write.event_id, write.offered)).collect();
    assert_eq!(listed, [(&mistake, false), (&later, false)]);

    let taken = reactor.discard_waiting(&texts(&[&mistake, &later])).await.expect("discard");
    assert_eq!(taken.discarded, texts(&[&mistake, &later]));
    assert!(taken.kept.is_empty());
    shows(&mut rows, &[("t1", "the server's"), ("t2", "meant")]).await;
    assert_eq!(waiting(&reactor).await, texts(&[&other]));
    assert_eq!(reactor.liveness().await.pending_writes, 1);

    // Again: there is nothing to take back, and nothing is written.
    let before = durable.metrics();
    let again = reactor.discard_waiting(&texts(&[&mistake, &later])).await.expect("discard again");
    assert_eq!((again.discarded, again.kept), (vec![], vec![]));
    assert_eq!(durable.metrics().since(&before).commits, 0);

    // A server comes: it is given the write that was meant, and no other.
    let mock = Mock::start_at(addr, Opts::default()).await;
    wait_until(5_000, || sent(&mock) == [other.clone()]).await.expect("the other write is sent");
    reactor.stop().await;
    assert_eq!(sent(&mock), [other]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_the_wire_is_kept_and_one_behind_it_is_not() {
    let path = temp_store("on-the-wire");
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let (reactor, _durable) = started(&path, &mock.url()).await;
    let on_the_wire = write(&reactor, "t1", "sent").await;
    wait_until(5_000, || !sent(&mock).is_empty()).await.expect("the write is sent");
    let behind = write(&reactor, "t1", "behind it").await;

    let taken = reactor.discard_waiting(&texts(&[&on_the_wire, &behind])).await.expect("discard");
    assert_eq!(taken.kept, texts(&[&on_the_wire]));
    assert_eq!(taken.discarded, texts(&[&behind]));

    mock.send(Ctl::ReplyTransact { idx: 0, ok: true });
    let mut unanswered = reactor.subscribe_unanswered_writes().await;
    tokio::time::timeout(SOON, unanswered.wait_for(|left| *left == 0))
        .await
        .expect("answered in time")
        .expect("the client lives");
    assert_eq!(sent(&mock), texts(&[&on_the_wire]), "what was taken back is never sent");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_a_server_was_given_is_known_as_given_by_the_next_process() {
    let addr = Mock::free_addr().await;
    let path = temp_store("given-then-ended");
    // Made with no server: nobody was given it.
    let (reactor, _durable) = started(&path, &url_of(addr)).await;
    let given = write(&reactor, "t1", "given").await;
    assert!(!reactor.waiting(&[]).await[0].offered);

    // A server is given it and does not answer. The process ends at that
    // moment: what the next one finds is the store as it is now.
    let mock = Mock::start_at(addr, Opts { hold_transacts: true, ..Opts::default() }).await;
    wait_until(5_000, || sent(&mock) == [given.clone()]).await.expect("the write is sent");
    let next = temp_store("given-then-ended-next");
    copy_store(&path, &next);
    reactor.stop().await;
    mock.stop_listening().await;

    let (reactor, _durable) = offline(&next).await;
    let never_given = write(&reactor, "t1", "never given").await;
    let listed = reactor.waiting(&[]).await;
    let listed: Vec<(&String, bool)> = listed.iter().map(|write| (&write.event_id, write.offered)).collect();
    assert_eq!(listed, [(&given, true), (&never_given, false)]);
    let taken = reactor.discard_waiting(&texts(&[&given, &never_given])).await.expect("discard");
    assert_eq!((taken.kept, taken.discarded), (texts(&[&given]), texts(&[&never_given])));
    assert_eq!(waiting(&reactor).await, texts(&[&given]));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_waiting_write_is_listed_and_those_that_name_an_entity() {
    let path = temp_store("listed");
    let (reactor, _durable) = offline(&path).await;
    let mut made = Vec::new();
    for n in 0..25 {
        made.push(write(&reactor, &format!("t{}", n % 5), &format!("write {n}")).await);
    }
    let listed = reactor.waiting(&[]).await;
    assert_eq!(listed.iter().map(|write| &write.event_id).collect::<Vec<_>>(), made.iter().collect::<Vec<_>>());
    assert!(listed.iter().all(|write| write.created_at_ms > 1_600_000_000_000));

    // By what they write to, and by what they say.
    let of_two = reactor.waiting(&["t1".to_string(), "t3".to_string()]).await;
    let expected: Vec<&String> = (0..25).filter(|n| n % 5 == 1 || n % 5 == 3).map(|n| &made[n]).collect();
    assert_eq!(of_two.iter().map(|write| &write.event_id).collect::<Vec<_>>(), expected);
    let saying = reactor.waiting(&["write 7".to_string()]).await;
    assert_eq!(saying.iter().map(|write| &write.event_id).collect::<Vec<_>>(), [&made[7]]);
    reactor.stop().await;
}
