//! A list that its host keeps, over a real socket. What the server says next
//! waits until the host is done with what it said before, and nothing else
//! does.

#[path = "support/by_hand.rs"]
#[allow(dead_code)]
mod by_hand;
mod support;

use std::sync::Arc;
use std::time::Duration;

use by_hand::{answer, asking, eventually, open, request, rows_of, sees, todo, waiting_for_the_test, Rows};
use instant_client::durable::Durable;
use instant_client::{query_hash, ClientOptions, ListWord, ListsTold, QueryState, Reactor};
use serde_json::{json, Value};
use support::*;
use tokio::sync::mpsc::UnboundedReceiver;

fn todos() -> Value {
    json!({"todos": {}})
}

/// A client whose host was told that the server answered its list whole, and
/// is at that still.
struct AtWork {
    mock: Mock,
    reactor: Reactor,
    _durable: Durable,
    told: UnboundedReceiver<ListsTold>,
    /// What to say when it is done.
    number: u64,
    shown: Rows,
}

impl AtWork {
    async fn new(name: &str, options: ClientOptions) -> AtWork {
        let mock = Mock::start(waiting_for_the_test()).await;
        mock.put("todos", "t1", json!({"title": "one"}));
        let (reactor, _durable) = open(name, &mock, options).await;
        let mut told = reactor.listen_for_lists(Arc::new(|| 0)).await.expect("there is no other host");
        let opened = next(&mut told).await;
        assert!(matches!(opened.words[..], [ListWord::Opened { session: 1, .. }]), "{opened:?}");
        reactor.lists_heard(opened.number);
        let shown = reactor.follow(todos(), "title", false).await;
        answer(&mock, &asking(&mock, "todos", 0).await, 7);
        let ListsTold { number, words } = next(&mut told).await;
        let is_the_list = |whole: &[String]| whole == [query_hash(&todos())];
        assert!(matches!(&words[..], [ListWord::Answers { whole, .. }] if is_the_list(whole)), "{words:?}");
        AtWork { mock, reactor, _durable, told, number, shown }
    }

    /// Another screen opens, and the server answers it.
    async fn opens_notes(&self) -> Rows {
        let notes = self.reactor.subscribe(json!({"notes": {}})).await;
        answer(&self.mock, &asking(&self.mock, "notes", 0).await, 8);
        notes
    }
}

async fn next(told: &mut UnboundedReceiver<ListsTold>) -> ListsTold {
    let word = tokio::time::timeout(Duration::from_secs(5), told.recv()).await;
    word.expect("the host is told in time").expect("the client is there")
}

async fn holds(rows: &mut Rows, todos: &[&str]) {
    let is_all = |state: &QueryState| {
        let mut held = rows_of(state, "todos");
        held.sort();
        held == todos
    };
    sees(rows, &format!("{todos:?}"), is_all).await;
}

async fn are_answered(notes: &mut Rows) {
    sees(notes, "the notes are answered", |state| state.query_data().is_some()).await;
}

/// The host joins rows to a list as of what it was told. So nothing newer is
/// taken in until it is done. What is written here shows meanwhile, and goes
/// to the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_answer_waits_for_the_host_and_a_save_does_not() {
    let mut at_work = AtWork::new("followed-in-order", ClientOptions::default()).await;
    let mut notes = at_work.opens_notes().await;
    holds(&mut at_work.shown, &["t1"]).await;
    at_work.reactor.enqueue_write(todo("t2", "two")).await.expect("a write that waits");
    holds(&mut at_work.shown, &["t1", "t2"]).await;
    request(&at_work.mock, "transact", 0).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(notes.borrow().query_data().is_none(), "the host is not done with the answer before");
    let progress = at_work.reactor.progress();
    assert!(progress.handled < progress.arrived, "it is at work on a message: {progress:?}");

    at_work.reactor.lists_heard(at_work.number);
    are_answered(&mut notes).await;
    let is_done = || at_work.reactor.progress().handled == at_work.reactor.progress().arrived;
    eventually("every message is dealt with", is_done).await;
    at_work.reactor.stop().await;
}

/// While the host is at something nobody listens to the server. That is not
/// the server's silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_may_take_longer_than_a_server_may_be_silent() {
    let ms = Duration::from_millis;
    let options = ClientOptions::default().with_liveness(ms(200), ms(1_500));
    let at_work = AtWork::new("followed-for-long", options).await;
    tokio::time::sleep(ms(2_500)).await;
    at_work.reactor.lists_heard(at_work.number);
    are_answered(&mut at_work.opens_notes().await).await;
    assert_eq!(at_work.mock.conns().len(), 1, "it is the same connection");
    at_work.reactor.stop().await;
}

/// A host that leaves in the middle holds nothing up, and its list is asked
/// for whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_client_goes_on_without_a_host_that_left() {
    let AtWork { mock, reactor, _durable, told, mut shown, .. } =
        AtWork::new("followed-by-nobody", ClientOptions::default()).await;
    reactor.stand_by(&query_hash(&todos())).await;
    request(&mock, "remove-query", 0).await;
    mock.put("todos", "t2", json!({"title": "two"}));
    drop(told);
    answer(&mock, &asking(&mock, "todos", 1).await, 9);
    holds(&mut shown, &["t1", "t2"]).await;
    reactor.stop().await;
}
