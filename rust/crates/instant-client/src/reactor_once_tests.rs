//! A question asked once: who hears the server's answer, what the server is
//! asked for it, and that nothing of it stays here.

use std::future::{pending, poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use serde_json::{json, Value};

use super::by_hand::{answer, numbers, question_in, says, Device};
use super::tests::note;
use super::*;
use crate::failing::Failure;
use crate::protocol::{ClientMessage, ServerMessage};
use crate::reactor::tests::{deliver, deliver_over, session_of};
use crate::reactor::{new_event_id, query_hash, Answered, ConnectionStatus, Request, ServerAnswer};

/// Every note, and all it says.
fn every() -> Value {
    json!({"notes": {}})
}

/// The first two notes by their place.
fn page() -> Value {
    json!({"notes": {"$": {"order": {"at": "asc"}, "first": 2}}})
}

fn is(n: u32, text: &str) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(n)), ("notes/text", json!(text))])
}

fn are(notes: &[(u32, &str)]) -> Value {
    answer(notes.iter().map(|(n, text)| is(*n, text)).collect(), None)
}

/// A page of these notes, and more after them.
fn a_page_of(notes: &[(u32, &str)]) -> Value {
    let place = |(n, _): &(u32, &str)| json!([note(*n), "notes/at", n, 1]);
    let info = json!({
        "start-cursor": notes.first().map(place), "end-cursor": notes.last().map(place),
        "has-next-page?": true, "has-previous-page?": false,
    });
    answer(notes.iter().map(|(n, text)| is(*n, text)).collect(), Some(info))
}

fn text_is(n: u32, text: &str) -> Value {
    json!([["add-triple", note(n), "notes/text", text]])
}

/// The notes an answer names, each with its text.
fn said(answer: &ServerAnswer) -> Vec<(u32, String)> {
    let mut notes: Vec<(u32, String)> = answer
        .entities()
        .iter()
        .map(|(id, facts)| {
            let text = facts.iter().find(|fact| &*fact.attr == "notes/text").expect("each says its text");
            (numbers([id].into_iter())[0], text.value.to_json().as_str().expect("a text").to_string())
        })
        .collect();
    notes.sort();
    notes
}

fn of(notes: &[(u32, &str)]) -> Vec<(u32, String)> {
    notes.iter().map(|(n, text)| (*n, text.to_string())).collect()
}

/// A read that waits for its answer.
type Read = Pin<Box<dyn Future<Output = Option<Answered>>>>;

/// What it has heard by now.
async fn heard(read: &mut Read) -> Option<Option<Answered>> {
    poll_fn(|cx| {
        Poll::Ready(match read.as_mut().poll(cx) {
            Poll::Ready(answered) => Some(answered),
            Poll::Pending => None,
        })
    })
    .await
}

async fn hears(read: impl Future<Output = Option<Answered>>) -> Answered {
    let answered = tokio::time::timeout(Duration::from_secs(20), read).await;
    answered.expect("the read is told in time").expect("nobody gave it up")
}

/// What went to the server about a question, whatever its text, and under
/// which id.
#[derive(Debug, Clone, PartialEq)]
enum Sent {
    Asked(Value, String),
    Ended(Value),
}

impl Sent {
    fn is(&self, asked: bool, question: &Value) -> bool {
        match self {
            Sent::Asked(q, _) => asked && q == question,
            Sent::Ended(q) => !asked && q == question,
        }
    }
}

impl Device {
    /// Over a session, as far as the client can tell.
    async fn live() -> Device {
        let device = Device::new().await;
        device.is(ConnectionStatus::Authenticated);
        device
    }

    fn is(&self, status: ConnectionStatus) {
        let _ = self.reactor.status_tx.send(status);
    }

    /// Someone asks this once. The question is on its way when this returns,
    /// or was before.
    async fn reads(&self, question: &Value) -> Read {
        self.reads_until(question, pending()).await
    }

    async fn reads_until(&self, question: &Value, given_up: impl Future<Output = ()> + 'static) -> Read {
        let hash = query_hash(question);
        let before = self.reactor.state.read().await.readers(&hash);
        let (reactor, asked) = (self.reactor.clone(), question.clone());
        let mut read: Read = Box::pin(async move { reactor.answer_once(&asked, given_up).await });
        for _ in 0..5_000 {
            assert!(heard(&mut read).await.is_none(), "nobody has answered it");
            // Not waited for: the read may be the next in line for the
            // state, and it goes on only while it is polled.
            if self.reactor.state.try_read().is_ok_and(|s| s.readers(&hash) > before) {
                return read;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("it was never asked");
    }

    /// What the server was asked since this was last looked at, and told to
    /// go on with no longer.
    async fn sent(&self) -> Vec<Sent> {
        let mut queue = self.reactor.outgoing_rx.lock().await;
        let queue = queue.as_mut().expect("no connection takes from it");
        std::iter::from_fn(|| queue.try_recv().ok())
            .filter_map(|out| match out.msg {
                ClientMessage::AddQuery { q, .. } => Some(Sent::Asked(question_in(q), out.id)),
                ClientMessage::RemoveQuery { q } => Some(Sent::Ended(question_in(q))),
                _ => None,
            })
            .collect()
    }

    async fn asked_only(&self, question: &Value, when: &str) {
        let sent = self.sent().await;
        assert!(sent.len() == 1 && sent[0].is(true, question), "{when}: {sent:?}");
    }

    async fn ended_only(&self, question: &Value, when: &str) {
        let sent = self.sent().await;
        assert!(sent.len() == 1 && sent[0].is(false, question), "{when}: {sent:?}");
    }

    async fn sent_nothing(&self, when: &str) {
        let sent = self.sent().await;
        assert!(sent.is_empty(), "{when}: {sent:?}");
    }

    /// No row, no kept answer, and the host is told of nothing.
    async fn holds_nothing_of(&self, question: &Value, notes: &[u32]) {
        for n in notes {
            assert!(self.row(&note(*n)).await.is_empty(), "note {n} is here");
        }
        assert_eq!(self.told().await, Some(vec![]), "the host is told of nothing");
        assert!(self.reactor.kept_page_info(question, "notes").await.is_none(), "no answer of it is kept");
    }

    /// One that may pass is to be asked again in ten minutes, not before.
    async fn refuses(&self, question: &Value, status: i64, kind: &str, message: &str) {
        let error = ServerMessage::Error {
            message: Some(message.into()),
            hint: Some(json!({"retry-after": 600})),
            original_event: Some(json!({"op": "add-query", "q": self.text(question).await})),
            status: Some(status),
            kind: Some(kind.into()),
            trace_id: None,
        };
        deliver(&self.reactor, error).await;
    }
}

// ---------------------------------------------------------------------------
// Nothing of it stays
// ---------------------------------------------------------------------------

/// The reader has the server's rows with their marks. The device has what it
/// had: no row joins its own, no answer is kept, and the server need not go
/// on with the question.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_read_once_leaves_nothing_here() {
    let device = Device::live().await;
    let read = device.reads(&page()).await;
    device.asked_only(&page(), "the server is asked").await;
    device.answers(&page(), a_page_of(&[(1, "one"), (2, "two")]), 5).await;

    let answer = hears(read).await.expect("the server answered");
    assert_eq!(said(&answer), of(&[(1, "one"), (2, "two")]));
    let info = answer.page_info("notes").expect("where the page ends");
    assert!(info.has_next_page && !info.has_previous_page);
    let end = info.end_cursor.expect("its last row");
    assert_eq!((end.entity_id(), end.attr_id()), (&*note(2), "notes/at"));
    assert_eq!(answer.processed_tx_id(), Some(5));
    assert!(answer.page_info("boards").is_none(), "nothing was asked of the boards");

    device.ended_only(&page(), "and need not go on with it").await;
    device.holds_nothing_of(&page(), &[1, 2]).await;
}

/// The answer is the server's. What this device wrote and the server has not
/// answered is not in it: not over a question asked for the read, nor over
/// one that is open and shows those writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_waits_here_is_not_in_the_answer() {
    let device = Device::live().await;
    device.answered(&every(), are(&[(1, "one"), (2, "two")]), 5).await;
    device.writes(text_is(1, "mine")).await;
    device.writes(json!([["delete-entity", note(2), "notes"]])).await;
    let mut a_new_one = vec![json!(["add-triple", note(3), "notes/id", note(3)])];
    a_new_one.push(json!(["add-triple", note(3), "notes/text", "a new one"]));
    device.writes(json!(a_new_one)).await;
    assert_eq!(device.row(&note(1)).await["text"], [json!("mine")], "the device shows its own");

    let of_an_open_one = hears(device.reactor.answer_once(&every(), pending())).await.expect("it is answered");
    assert_eq!(said(&of_an_open_one), of(&[(1, "one"), (2, "two")]));

    let read = device.reads(&page()).await;
    device.answers(&page(), a_page_of(&[(1, "one"), (2, "two")]), 6).await;
    let of_one_of_its_own = hears(read).await.expect("it is answered");
    assert_eq!(said(&of_one_of_its_own), of(&[(1, "one"), (2, "two")]));
}

/// A read that is given up ends its question, once nobody else waits for it.
/// The answer that was on its way is nobody's: it joins nothing here, and is
/// no answer to whoever asks the same after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_is_given_up_ends_its_question() {
    let device = Device::live().await;
    let (first_goes, first_is_gone) = tokio::sync::oneshot::channel::<()>();
    let (second_goes, second_is_gone) = tokio::sync::oneshot::channel::<()>();
    let first = device.reads_until(&page(), async move { drop(first_is_gone.await) }).await;
    let second = device.reads_until(&page(), async move { drop(second_is_gone.await) }).await;
    let asked = device.sent().await;
    let [Sent::Asked(_, late)] = &asked[..] else { panic!("they share one question: {asked:?}") };

    first_goes.send(()).expect("it waits");
    assert!(first.await.is_none());
    device.sent_nothing("the other waits on").await;
    second_goes.send(()).expect("it waits");
    assert!(second.await.is_none());
    device.ended_only(&page(), "nobody waits any more").await;

    let answer_of = |text: &str, upto| ServerMessage::AddQueryOk {
        q: page(),
        result: a_page_of(&[(1, text)]),
        processed_tx_id: Some(upto),
        version: None,
        processed_isn: None,
    };
    let session = session_of(&device.reactor).await;
    deliver_over(&session, Some(late.as_str()), answer_of("late", 5)).await;
    device.holds_nothing_of(&page(), &[1]).await;

    // Asked again, the question is another one.
    let mut again = device.reads(&page()).await;
    let asked = device.sent().await;
    let [Sent::Asked(_, id)] = &asked[..] else { panic!("asked again: {asked:?}") };
    deliver_over(&session, Some(late.as_str()), answer_of("late", 5)).await;
    assert!(heard(&mut again).await.is_none(), "that was the answer to the first");
    deliver_over(&session, Some(id.as_str()), answer_of("now", 6)).await;
    assert_eq!(said(&hears(again).await.expect("it is answered")), of(&[(1, "now")]));
}

// ---------------------------------------------------------------------------
// Beside whoever has the question open
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_beside_a_question_that_waits_shares_it() {
    let device = Device::live().await;
    device.reactor.subscribe(page()).await;
    device.asked_only(&page(), "it is open").await;
    let read = device.reads(&page()).await;
    device.sent_nothing("and on its way").await;

    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    device.sent_nothing("it stays open").await;
    assert_eq!(device.row(&note(1)).await["text"], [json!("one")], "what an open question shows is kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_is_opened_while_a_read_waits_gets_the_same_answer() {
    let device = Device::live().await;
    let read = device.reads(&page()).await;
    device.asked_only(&page(), "for the read").await;
    let shown = device.reactor.subscribe(page()).await;
    device.sent_nothing("the question is on its way").await;

    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    assert!(shown.borrow().query_data().is_some_and(|data| data.from_server()));
    device.sent_nothing("it stays open").await;
    assert_eq!(device.row(&note(1)).await["text"], [json!("one")], "and is kept");
    assert!(device.reactor.kept_page_info(&page(), "notes").await.is_some());
}

/// What an open question shows the server keeps current: there is nothing to
/// ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_a_question_that_is_answered_asks_nothing() {
    let device = Device::live().await;
    device.answered(&page(), a_page_of(&[(1, "one"), (2, "two")]), 5).await;
    device.goes_on(vec![(&page(), a_page_of(&[(1, "one"), (2, "another")]))], 7).await;
    device.sent().await;
    let answer = hears(device.reactor.answer_once(&page(), pending())).await.expect("it is answered");
    assert_eq!(said(&answer), of(&[(1, "one"), (2, "another")]));
    assert_eq!(answer.processed_tx_id(), Some(7));
    device.sent_nothing("the server keeps it current").await;
}

/// The one who had it open leaves. The read still gets the answer that is on
/// its way, and now nothing of it is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_outlives_the_question_it_waited_beside() {
    let device = Device::live().await;
    device.reactor.subscribe(page()).await;
    let read = device.reads(&page()).await;
    device.closes(&page()).await;
    device.asked_only(&page(), "it is not asked again").await;

    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    device.ended_only(&page(), "nobody waits any more").await;
    device.holds_nothing_of(&page(), &[1]).await;
}

/// A long answer is computed with the reactor free to go on. A read that
/// comes in between gets it when it is done. One whose question is closed
/// in between asks for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_waits_while_the_rows_are_being_computed() {
    let device = Device::live().await;
    device.answered(&every(), are(&[(1, "one")]), 5).await;
    let hash = query_hash(&every());
    let state = &device.reactor.state;
    let lent = Reactor::lend_queries(&mut *state.write().await, std::slice::from_ref(&hash));
    let read = device.reads(&every()).await;
    Reactor::finish_lent(state, lent).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));

    let lent = Reactor::lend_queries(&mut *state.write().await, std::slice::from_ref(&hash));
    let read = device.reads(&every()).await;
    device.sent().await;
    device.closes(&every()).await;
    let sent = device.sent().await;
    assert!(sent.len() == 2 && sent[0].is(false, &every()) && sent[1].is(true, &every()), "{sent:?}");
    Reactor::finish_lent(state, lent).await;
    device.answers(&every(), are(&[(1, "one"), (2, "two")]), 6).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one"), (2, "two")]));
}

// ---------------------------------------------------------------------------
// Several, one after the other, and none
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_at_once_share_one_question_and_the_next_asks_again() {
    let device = Device::live().await;
    let first = device.reads(&page()).await;
    let second = device.reads(&page()).await;
    device.asked_only(&page(), "one question").await;
    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    for read in [first, second] {
        assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    }
    device.ended_only(&page(), "one end").await;

    // The answer went by: whoever comes now wants what is so now.
    let third = device.reads(&page()).await;
    device.asked_only(&page(), "asked again").await;
    device.answers(&page(), a_page_of(&[(1, "changed")]), 6).await;
    assert_eq!(said(&hears(third).await.expect("it is answered")), of(&[(1, "changed")]));
}

/// The reader is told what the server's word means, and decides itself
/// whether to ask again. A question that failed is not held against the
/// next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_the_server_refuses_is_told_why() {
    let device = Device::live().await;
    for (status, kind, means) in
        [(403, "permission-denied", Failure::PermissionDenied), (503, "server-error", Failure::Transient)]
    {
        let read = device.reads(&page()).await;
        device.asked_only(&page(), kind).await;
        device.refuses(&page(), status, kind, "not now").await;
        let why = hears(read).await.expect_err("it was refused");
        assert_eq!((why.means, &*why.message), (means, "not now"));
    }
    device.holds_nothing_of(&page(), &[]).await;
}

/// A question that is open and failed for now is due again after a while. A
/// read does not wait for that, and what it asks is answered to both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_asks_again_what_the_server_failed_to_an_open_question() {
    let device = Device::live().await;
    let shown = device.reactor.subscribe(page()).await;
    device.sent().await;
    device.refuses(&page(), 503, "server-error", "not now").await;
    let read = device.reads(&page()).await;
    device.asked_only(&page(), "at once").await;

    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    assert!(shown.borrow().query_data().is_some_and(|data| data.failure().is_none()));
}

/// The server says it holds the question already, and nothing more: no
/// answer is on its way. The question is ended there and asked anew, for a
/// read and for a screen alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_the_server_holds_already_is_asked_anew() {
    let device = Device::live().await;
    let session = session_of(&device.reactor).await;
    let read = device.reads(&page()).await;
    let shown = device.reactor.subscribe(every()).await;
    let asked = device.sent().await;
    assert_eq!(asked.len(), 2, "{asked:?}");
    for sent in asked {
        let Sent::Asked(question, id) = sent else { panic!("asked: {sent:?}") };
        deliver_over(&session, Some(id.as_str()), ServerMessage::AddQueryExists { client_event_id: Some(id.clone()) })
            .await;
        let sent = device.sent().await;
        assert!(sent.len() == 2 && sent[0].is(false, &question) && sent[1].is(true, &question), "{sent:?}");
    }
    device.answers(&page(), a_page_of(&[(1, "one")]), 5).await;
    assert_eq!(said(&hears(read).await.expect("it is answered")), of(&[(1, "one")]));
    device.ended_only(&page(), "nobody waits any more").await;
    device.answers(&every(), are(&[(1, "one")]), 5).await;
    assert!(shown.borrow().query_data().is_some_and(|data| data.from_server()));

    // One that is answered has nothing to wait for.
    let id = new_event_id();
    device.reactor.state.write().await.requests.insert(id.clone(), Request::AddQuery(query_hash(&every())));
    deliver_over(&session, Some(id.as_str()), ServerMessage::AddQueryExists { client_event_id: Some(id.clone()) })
        .await;
    device.sent_nothing("it is answered").await;
}

/// The connection is lost. What the last session said of an open question is
/// no answer to a read that comes now, whatever this device does meanwhile:
/// it waits for the next session's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_between_two_sessions_waits_for_the_next() {
    let device = Device::live().await;
    device.answered(&every(), are(&[(1, "one")]), 5).await;
    device.is(ConnectionStatus::Connecting);
    let mut read = device.reads(&every()).await;
    device.writes(text_is(1, "mine")).await;
    assert!(heard(&mut read).await.is_none(), "that session is over");

    device.is(ConnectionStatus::Authenticated);
    device.answers(&every(), are(&[(1, "changed meanwhile")]), 9).await;
    let answer = hears(read).await.expect("it is answered");
    assert_eq!((said(&answer), answer.processed_tx_id()), (of(&[(1, "changed meanwhile")]), Some(9)));
}
