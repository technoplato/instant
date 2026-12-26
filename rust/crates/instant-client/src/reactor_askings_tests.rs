//! A question that is ended and asked again over one connection, and what is
//! asked for when the server gave up on a refresh.
//!
//! The server here follows a connection's questions by their texts, as the
//! real one does. It knows them by nothing else.

use std::future::pending;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::by_hand::{answer, number_of, says, Device};
use super::tests::note;
use crate::connection::ClientOptions;
use crate::protocol::{ClientMessage, ServerMessage};
use crate::reactor::tests::{deliver_over, session_of};
use crate::reactor::{Answered, Clock, ConnectionStatus, Outgoing, QueryState, SessionCtx};

/// Every note.
pub(super) fn list() -> Value {
    json!({"notes": {}})
}

pub(super) fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}}}})
}

/// The first two notes by their place.
fn page() -> Value {
    json!({"notes": {"$": {"order": {"at": "asc"}, "first": 2}}})
}

fn boards() -> Value {
    json!({"boards": {}})
}

fn row(n: u32) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(n)), ("notes/owner", json!("me"))])
}

fn are(notes: &[u32]) -> Value {
    answer(notes.iter().map(|n| row(*n)).collect(), None)
}

/// The notes a screen shows.
fn notes(shown: &watch::Receiver<QueryState>) -> Vec<u32> {
    let state = shown.borrow();
    let rows = state.data().and_then(|data| data.get("notes")?.as_array().cloned()).unwrap_or_default();
    let mut notes: Vec<u32> = rows.iter().map(|row| number_of(row["id"].as_str().expect("an id"))).collect();
    notes.sort();
    notes
}

pub(super) type Read = JoinHandle<Option<Answered>>;

/// The notes a read was told of.
pub(super) async fn heard(read: Read) -> Vec<u32> {
    let answered = tokio::time::timeout(Duration::from_secs(20), read).await.expect("it is told in time");
    let answered = answered.expect("the read").expect("nobody gave it up").expect("it is answered");
    let of = |id: &instant_core::compact::Eid| number_of(&id.to_text().expect("an id made here"));
    let mut notes: Vec<u32> = answered.entities().iter().map(|(id, _)| of(id)).collect();
    notes.sort();
    notes
}

/// Whether a text asks this question. What stands among the rule parameters
/// is for the app's permission rules, and no part of the question.
fn asks(text: &Value, question: &Value) -> bool {
    let bare = |text: &Value| {
        let mut bare = text.clone();
        bare.as_object_mut().expect("a question").remove("$$ruleParams");
        bare
    };
    bare(text) == bare(question)
}

/// A question as it went to the server: its text, and the id it came with.
pub(super) type Asking = (Value, String);

/// The server of one device.
pub(super) struct Server {
    pub device: Device,
    /// What the device goes by when it is to try again.
    pub options: ClientOptions,
    /// The texts it follows.
    pub follows: Vec<Value>,
    /// Every frame about a question, and whether it was asked with it.
    frames: Vec<(bool, Asking)>,
    pub upto: i64,
    /// It says with each answer up to which transaction that holds.
    pub says_its_number: bool,
}

impl Server {
    /// The device waits for longer than any test before it tries again,
    /// unless the test says otherwise.
    pub async fn new() -> Server {
        Server::of(Device::new().await)
    }

    pub fn of(device: Device) -> Server {
        let _ = device.reactor.status_tx.send(ConnectionStatus::Authenticated);
        let an_hour = Duration::from_secs(3_600);
        let options = ClientOptions::default().with_retry(an_hour, an_hour);
        Server { device, options, follows: Vec::new(), frames: Vec::new(), upto: 1, says_its_number: true }
    }

    /// The device shows the list, and has its first answer: note 1.
    async fn with_a_list() -> (Server, watch::Receiver<QueryState>) {
        let mut server = Server::new().await;
        let shown = server.opens(&list(), are(&[1])).await;
        (server, shown)
    }

    /// The server gave up on two refreshes in a row, so the list waits.
    async fn with_a_list_that_waits() -> (Server, watch::Receiver<QueryState>) {
        let (mut server, shown) = Server::with_a_list().await;
        server.gives_up(&[&list()]).await;
        server.answers(&list(), are(&[1])).await;
        server.gives_up(&[&list()]).await;
        assert_eq!(server.sent(&list()), ["asked", "ended", "asked"], "once at once, and then it waits");
        (server, shown)
    }

    // What the device sends

    fn hear(&mut self, out: Outgoing) {
        let (is_asked, text) = match out.msg {
            ClientMessage::AddQuery { q, .. } => (true, q),
            ClientMessage::RemoveQuery { q } => (false, q),
            _ => return,
        };
        self.follows.retain(|held| *held != text);
        if is_asked {
            self.follows.push(text.clone());
        }
        self.frames.push((is_asked, (text, out.id)));
    }

    /// Takes in what has come, and confirms each end.
    pub async fn hears(&mut self) {
        let mut come = Vec::new();
        {
            let mut queue = self.device.reactor.outgoing_rx.lock().await;
            let queue = queue.as_mut().expect("no connection takes from it");
            while let Ok(out) = queue.try_recv() {
                come.push(out);
            }
        }
        let heard = self.frames.len();
        come.into_iter().for_each(|out| self.hear(out));
        let ended = self.frames[heard..].iter().filter(|(is_asked, _)| !is_asked);
        for q in ended.map(|(_, (text, _))| Some(text.clone())) {
            self.says(None, ServerMessage::RemoveQueryOk { q }).await;
        }
    }

    /// Waits until it is asked something more.
    pub async fn is_asked(&mut self) {
        let asked = async {
            let mut queue = self.device.reactor.outgoing_rx.lock().await;
            let queue = queue.as_mut().expect("no connection takes from it");
            let mut come = Vec::new();
            loop {
                come.push(queue.recv().await.expect("the client is there"));
                if come.last().is_some_and(|out| matches!(out.msg, ClientMessage::AddQuery { .. })) {
                    return come;
                }
            }
        };
        let come = tokio::time::timeout(Duration::from_secs(20), asked).await.expect("it is asked in time");
        come.into_iter().for_each(|out| self.hear(out));
    }

    /// The frames about a question, whatever its text.
    pub fn sent(&self, question: &Value) -> Vec<&'static str> {
        let about = self.frames.iter().filter(|(_, (text, _))| asks(text, question));
        about.map(|(is_asked, _)| if *is_asked { "asked" } else { "ended" }).collect()
    }

    /// The last asking of a question.
    pub fn asking(&self, question: &Value) -> Asking {
        let mut askings = self.frames.iter().rev().filter(|(is_asked, _)| *is_asked).map(|(_, asking)| asking);
        askings.find(|(text, _)| asks(text, question)).expect("it was asked").clone()
    }

    /// The texts it follows a question by.
    fn texts(&self, question: &Value) -> Vec<Value> {
        self.follows.iter().filter(|text| asks(text, question)).cloned().collect()
    }

    // What the server says

    /// It comes to its next transaction. The number of it, as it says that.
    fn goes_on(&mut self) -> Option<i64> {
        self.upto += 1;
        self.says_its_number.then_some(self.upto)
    }

    pub async fn says(&self, to: Option<&str>, message: ServerMessage) {
        let session = SessionCtx { options: &self.options, ..session_of(&self.device.reactor).await };
        deliver_over(&session, to, message).await;
    }

    /// It answers a question as it was asked last.
    pub async fn answers(&mut self, question: &Value, result: Value) {
        self.hears().await;
        let asking = self.asking(question);
        self.answers_asking(&asking, result).await;
    }

    /// Each answer is the first version of what its asking brings.
    pub async fn answers_asking(&mut self, (text, id): &Asking, result: Value) {
        let (q, processed_tx_id) = (text.clone(), self.goes_on());
        let message = ServerMessage::AddQueryOk { q, result, processed_tx_id, version: Some(1), processed_isn: None };
        self.says(Some(id), message).await;
    }

    /// The device opens a screen that asks this, and it is answered.
    pub async fn opens(&mut self, question: &Value, result: Value) -> watch::Receiver<QueryState> {
        let shown = self.device.reactor.subscribe(question.clone()).await;
        self.answers(question, result).await;
        shown
    }

    pub async fn closes(&mut self, question: &Value) {
        self.device.closes(question).await;
        self.hears().await;
    }

    pub async fn refreshes(&mut self, computations: Vec<Value>) {
        let message = ServerMessage::RefreshOk {
            computations: Some(Value::Array(computations)),
            attrs: None,
            attrs_hash: None,
            processed_tx_id: self.goes_on(),
            processed_isn: None,
        };
        self.says(None, message).await;
        self.hears().await;
    }

    /// A question has other rows now. The server restates it under each text
    /// it follows it by. Says whether there was one.
    pub async fn restates(&mut self, question: &Value, result: &Value) -> bool {
        self.hears().await;
        let texts = self.texts(question);
        let restated = texts.iter().map(|text| json!({"instaql-query": text, "instaql-result": result, "version": 2}));
        self.refreshes(restated.collect()).await;
        !texts.is_empty()
    }

    /// It gave up on a refresh of these questions, and says so.
    pub async fn gives_up(&mut self, questions: &[&Value]) {
        self.hears().await;
        let text = |question: &&Value| self.texts(question).pop().unwrap_or_else(|| (*question).clone());
        let named: Vec<Value> = questions.iter().map(text).collect();
        let error = ServerMessage::Error {
            message: Some("Operation timed out: handle-receive".into()),
            hint: Some(json!({"timeout-ms": 5_000})),
            original_event: Some(json!({
                "op": "refresh", "tx-id": self.upto, "processed-tx-id": self.upto, "instaql-queries": named,
            })),
            status: Some(500),
            kind: Some("operation-timed-out".into()),
            trace_id: Some("a-trace".into()),
        };
        self.says(None, error).await;
        self.hears().await;
    }

    /// The end of these came in while a refresh of them was worked out, which
    /// puts them back.
    fn takes_up_again(&mut self, texts: &[Value]) {
        self.follows.extend(texts.iter().cloned());
    }

    /// A run of each of these texts gets to its end only now. It goes by the
    /// text it was started for, and takes what stands under it along.
    fn ends_late(&mut self, texts: &[Value]) {
        self.follows.retain(|text| !texts.contains(text));
    }

    /// Someone on the device reads a question once.
    pub fn reads(&self, question: &Value) -> Read {
        let (reactor, question) = (self.device.reactor.clone(), question.clone());
        tokio::spawn(async move { reactor.answer_once(&question, pending()).await })
    }
}

const FOLLOWS_NO_MORE: &str = "the server follows the list no more, and nothing here knows";

// ---------------------------------------------------------------------------
// A run of the server that ends late
// ---------------------------------------------------------------------------

/// A list is closed and opened again while the server works out a refresh of
/// it. That run ends after the list was answered anew. The list goes on
/// hearing of what changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_was_opened_again_outlives_a_run_of_the_one_before() {
    let (mut server, _) = Server::with_a_list().await;
    let before = server.texts(&list());
    server.closes(&list()).await;
    let shown = server.opens(&list(), are(&[1])).await;
    server.ends_late(&before);

    assert!(server.restates(&list(), &are(&[1, 2])).await, "{FOLLOWS_NO_MORE}");
    assert_eq!(notes(&shown), [1, 2]);
}

/// The server says that it gives a run up before the run has ended. The list
/// is asked for again and answered long before it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_was_asked_for_again_outlives_the_run_that_was_given_up() {
    let (mut server, shown) = Server::with_a_list().await;
    let before = server.texts(&list());
    server.gives_up(&[&list()]).await;
    server.answers(&list(), are(&[1])).await;
    server.ends_late(&before);

    assert!(server.restates(&list(), &are(&[1, 2])).await, "{FOLLOWS_NO_MORE}");
    assert_eq!(notes(&shown), [1, 2]);
}

/// A list is closed while the server works out a refresh of it. The server
/// marks what it has worked out, and puts it back where it is gone. It would
/// answer the list at every change until the connection ends, for nobody. The
/// first such answer ends it once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_is_answered_after_its_end_is_ended_once_more() {
    let (mut server, _) = Server::with_a_list().await;
    let ended = server.texts(&list());
    server.closes(&list()).await;
    server.takes_up_again(&ended);

    server.restates(&list(), &are(&[1, 2])).await;
    assert_eq!(server.sent(&list()), ["asked", "ended", "ended"]);
    assert!(!server.restates(&list(), &are(&[1, 2, 3])).await, "nobody waits for this");
}

/// A list is closed while answers to it are on their way. The server has not
/// heard of the end when it writes them, so they call for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_was_on_its_way_ends_nothing_once_more() {
    let (mut server, _) = Server::with_a_list().await;
    let text = server.texts(&list()).remove(0);
    server.device.closes(&list()).await;
    let restated = |notes: &[u32]| json!({"instaql-query": text, "instaql-result": are(notes)});
    server.refreshes(vec![restated(&[1, 2]), restated(&[1, 2, 3])]).await;
    assert_eq!(server.sent(&list()), ["asked", "ended"]);
}

/// The list was opened again by then. What stands under the text before is
/// ended, and the list goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_was_opened_again_ends_what_is_answered_of_the_one_before() {
    let (mut server, _) = Server::with_a_list().await;
    let ended = server.texts(&list());
    server.closes(&list()).await;
    let shown = server.opens(&list(), are(&[1])).await;
    server.takes_up_again(&ended);

    server.restates(&list(), &are(&[1, 2])).await;
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended"]);
    assert_eq!(notes(&shown), [1, 2]);
    assert_eq!(server.texts(&list()).len(), 1, "the last asking goes on");
    server.restates(&list(), &are(&[1, 2, 3])).await;
    assert_eq!(notes(&shown), [1, 2, 3]);
}

/// Whatever a question is asked again for, it is not under a text that was
/// ended. The server reads the same question in each, and what the app says
/// to its own rules stands in all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_text_is_used_again_once_it_was_ended() {
    let mut server = Server::new().await;
    let asked = json!({"notes": {}, "$$ruleParams": {"as": "me"}});
    // It is closed, and opened again.
    server.opens(&asked, are(&[1])).await;
    server.closes(&asked).await;
    let shown = server.opens(&asked, are(&[1])).await;
    // A refresh says that it has changed, and not how.
    let (text, _) = server.asking(&asked);
    server.refreshes(vec![json!({"instaql-query": text, "instaql-result": null})]).await;
    // The server holds it already, and says no more.
    let (_, id) = server.asking(&asked);
    server.says(Some(&id), ServerMessage::AddQueryExists { client_event_id: Some(id.clone()) }).await;
    // It gives up on a refresh.
    server.gives_up(&[&asked]).await;

    let texts = |are_asked: bool| -> Vec<&Value> {
        server.frames.iter().filter(|(is_asked, _)| *is_asked == are_asked).map(|(_, (text, _))| text).collect()
    };
    let (askings, ends) = (texts(true), texts(false));
    assert_eq!((askings.len(), ends.len()), (5, 4), "{:?}", server.sent(&asked));
    assert_eq!(askings[..4], ends[..], "each is ended by its own text");
    assert_eq!(askings[0], &asked, "the first is the question as it is");
    for (n, text) in askings.iter().enumerate() {
        assert!(asks(text, &asked) && text["$$ruleParams"]["as"] == "me", "asking {n} is of another question: {text}");
        assert!(!askings[..n].contains(text), "asking {n} has the text of one before it: {text}");
    }
    server.answers(&asked, are(&[1, 2])).await;
    assert!(server.restates(&asked, &are(&[1, 2, 3])).await, "{FOLLOWS_NO_MORE}");
    assert_eq!(notes(&shown), [1, 2, 3]);
}

// ---------------------------------------------------------------------------
// A word on an asking that is over
// ---------------------------------------------------------------------------

/// A list is closed and opened again before its first answer came. That
/// answer shows its rows, for the next may be long in coming. After the next,
/// what was worked out for the asking before says nothing any more: it may be
/// older.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_to_the_asking_before_is_shown_until_the_present_one_is_answered() {
    let mut server = Server::new().await;
    server.device.reactor.subscribe(list()).await;
    server.hears().await;
    let before = server.asking(&list());
    server.closes(&list()).await;
    let shown = server.device.reactor.subscribe(list()).await;
    let read = server.reads(&list());
    server.answers_asking(&before, are(&[1])).await;
    assert_eq!(notes(&shown), [1]);

    server.answers(&list(), are(&[1, 2])).await;
    assert_eq!(notes(&shown), [1, 2]);
    assert_eq!(heard(read).await, [1, 2], "a read waits for the answer to what is asked now");
    server.refreshes(vec![json!({"instaql-query": before.0, "instaql-result": are(&[1])})]).await;
    server.answers_asking(&before, are(&[1])).await;
    assert_eq!(notes(&shown), [1, 2]);
}

/// The versions of an asking begin at one, so the one before had the version
/// that the present one has. What changed in it is no change of this one, and
/// no reason to ask again. The one before is ended once more, and this goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_of_the_asking_before_is_not_put_on_the_present_answer() {
    let (mut server, _) = Server::with_a_list().await;
    let (before, _) = server.asking(&list());
    server.closes(&list()).await;
    let shown = server.opens(&list(), are(&[1, 2])).await;
    let (now, _) = server.asking(&list());
    let change_of = |text: Value| {
        let change = json!({"base-version": 1, "added": row(3), "removed": [], "removed-entities": [note(1)]});
        vec![json!({"instaql-query": text, "instaql-delta": change, "version": 2})]
    };
    server.refreshes(change_of(before)).await;
    assert_eq!(notes(&shown), [1, 2]);
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended"]);
    assert_eq!(server.texts(&list()), [now.clone()]);
    server.refreshes(change_of(now)).await;
    assert_eq!(notes(&shown), [2, 3], "one of its own is put on");
}

/// Nor is a change of the present asking put on rows from before it, which
/// had the same version. It came ahead of the answer, so that may be from
/// before it too: the list is asked for once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_ahead_of_the_answer_is_not_put_on_older_rows() {
    let (mut server, shown) = Server::with_a_list().await;
    let (text, _) = server.asking(&list());
    server.refreshes(vec![json!({"instaql-query": text, "instaql-result": null})]).await;
    let second = server.asking(&list());
    let change = json!({"base-version": 1, "added": row(3), "removed": [], "removed-entities": [note(1)]});
    server.refreshes(vec![json!({"instaql-query": second.0, "instaql-delta": change, "version": 2})]).await;
    assert_eq!(notes(&shown), [1]);
    server.answers_asking(&second, are(&[1, 2])).await;
    assert_eq!(notes(&shown), [1, 2]);
    server.answers(&list(), are(&[2, 3])).await;
    assert_eq!(notes(&shown), [2, 3]);
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended", "asked"]);
}

/// The server works out a first answer and a refresh side by side, and the
/// refresh can come first. The answer that comes after it is older, as its
/// version says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_answer_that_a_refresh_overtook_takes_nothing_back() {
    let mut server = Server::new().await;
    let shown = server.device.reactor.subscribe(list()).await;
    assert!(server.restates(&list(), &are(&[1, 2])).await, "{FOLLOWS_NO_MORE}");
    server.answers(&list(), are(&[1])).await;
    assert_eq!(notes(&shown), [1, 2]);

    // The next change is one of what is held.
    let (text, _) = server.asking(&list());
    let change = json!({"base-version": 2, "added": row(3), "removed": [], "removed-entities": []});
    server.refreshes(vec![json!({"instaql-query": text, "instaql-delta": change, "version": 3})]).await;
    assert_eq!(notes(&shown), [1, 2, 3]);
    assert_eq!(server.sent(&list()), ["asked"]);
}

/// The server failed an asking that is over. Nothing is wrong with the
/// present one, whose answer is on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_of_the_asking_before_is_nobodys() {
    let mut server = Server::new().await;
    server.device.reactor.subscribe(list()).await;
    server.hears().await;
    let (text, id) = server.asking(&list());
    server.closes(&list()).await;
    let shown = server.device.reactor.subscribe(list()).await;
    let error = ServerMessage::Error {
        message: Some("Operation timed out: handle-receive".into()),
        hint: None,
        original_event: Some(json!({"op": "add-query", "q": text, "client-event-id": id})),
        status: Some(500),
        kind: Some("operation-timed-out".into()),
        trace_id: None,
    };
    server.says(Some(&id), error).await;
    assert!(!matches!(&*shown.borrow(), QueryState::Error(_)), "{:?}", shown.borrow());

    server.answers(&list(), are(&[1])).await;
    assert_eq!(notes(&shown), [1]);
}

// ---------------------------------------------------------------------------
// A refresh the server gave up on
// ---------------------------------------------------------------------------

/// The server works out all that changed for a connection within a few
/// seconds, and sends all of it or nothing. What it did not send is asked for
/// again over the same connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_given_up_refresh_was_to_bring_is_asked_for_again() {
    let (mut server, shown) = Server::with_a_list().await;
    server.gives_up(&[&list()]).await;
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked"]);
    server.answers(&list(), are(&[1, 2])).await;
    assert_eq!(notes(&shown), [1, 2]);
}

/// The error names every question that had changed. One that was closed, one
/// that was read once and one that nobody here asked stay as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_what_is_open_is_asked_for_again() {
    let (mut server, _) = Server::with_a_list().await;
    server.opens(&mine(), are(&[1])).await;
    server.opens(&boards(), answer(vec![], None)).await;
    server.closes(&boards()).await;
    let read = server.reads(&page());
    server.is_asked().await;
    server.answers(&page(), are(&[1])).await;
    assert_eq!(heard(read).await, [1]);
    let strange = json!({"strangers": {}});

    server.gives_up(&[&boards(), &page(), &strange, &list(), &mine()]).await;
    for open in [list(), mine()] {
        assert_eq!(server.sent(&open), ["asked", "ended", "asked"], "{open}");
    }
    for over in [boards(), page()] {
        assert_eq!(server.sent(&over), ["asked", "ended"], "{over}");
    }
    assert!(server.sent(&strange).is_empty());
}

/// An asking brings the whole answer. A question that is too slow for every
/// refresh is asked for after a pause when it fails again, and what fails
/// while that lasts adds nothing: the one asking at its end brings it all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_in_a_row_are_met_by_one_asking_after_a_pause() {
    let (mut server, _) = Server::with_a_list_that_waits().await;
    for _ in 0..3 {
        server.gives_up(&[&list()]).await;
    }
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked"], "one pause, whatever fails while it lasts");

    let (mut server, shown) = Server::with_a_list().await;
    server.options = ClientOptions::default().with_retry(Duration::from_millis(5), Duration::from_millis(5));
    for failures in 1..=4 {
        server.gives_up(&[&list()]).await;
        if failures > 1 {
            server.is_asked().await;
        }
        server.answers(&list(), are(&[1, failures + 1])).await;
        assert_eq!(notes(&shown), [1, failures + 1]);
    }
    assert_eq!(server.sent(&list()).len(), 9, "each was met by ending it and asking anew");
}

/// A refresh that goes through ends the run of failures, and so does a minute
/// without one: the next is met at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_that_follows_no_other_is_met_at_once() {
    let (mut server, _) = Server::with_a_list().await;
    server.gives_up(&[&list()]).await;
    server.answers(&list(), are(&[1])).await;
    assert!(server.restates(&list(), &are(&[1, 2])).await, "{FOLLOWS_NO_MORE}");
    server.gives_up(&[&list()]).await;
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended", "asked"], "after one that went through");

    server.answers(&list(), are(&[1, 2])).await;
    let later = Instant::now() + Duration::from_secs(61);
    server.device.reactor.state.write().await.clock = Clock::new(move || later);
    server.gives_up(&[&list()]).await;
    assert_eq!(server.sent(&list()).len(), 7, "after a minute without one");
}

/// A refresh restates the list while it waits. Nothing is behind any more, so
/// nothing is asked for, and a read has the rows at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refresh_that_restates_what_waits_leaves_nothing_to_ask_for() {
    let (mut server, shown) = Server::with_a_list_that_waits().await;
    assert!(server.restates(&list(), &are(&[1, 2])).await, "{FOLLOWS_NO_MORE}");
    assert_eq!(notes(&shown), [1, 2]);
    let read = server.reads(&list());
    assert_eq!(heard(read).await, [1, 2]);
    server.hears().await;
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked"]);
}

/// Whoever wants what waits does not wait with it: a read, another screen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn whoever_asks_for_what_waits_is_answered_at_once() {
    let (mut server, shown) = Server::with_a_list_that_waits().await;
    let read = server.reads(&list());
    server.is_asked().await;
    server.answers(&list(), are(&[1, 2])).await;
    assert_eq!((heard(read).await, notes(&shown)), (vec![1, 2], vec![1, 2]));
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended", "asked"]);

    let (mut server, shown) = Server::with_a_list_that_waits().await;
    let another = server.device.reactor.subscribe(list()).await;
    server.answers(&list(), are(&[1, 2])).await;
    assert_eq!((notes(&another), notes(&shown)), (vec![1, 2], vec![1, 2]));
    assert_eq!(server.sent(&list()), ["asked", "ended", "asked", "ended", "asked"]);
}

/// The list is closed while it waits: nobody wants its rows any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_is_closed_while_it_waits_is_not_asked_for() {
    let (mut server, _) = Server::with_a_list().await;
    server.options = ClientOptions::default().with_retry(Duration::from_millis(40), Duration::from_millis(40));
    server.gives_up(&[&list()]).await;
    server.answers(&list(), are(&[1])).await;
    server.gives_up(&[&list()]).await;
    server.closes(&list()).await;
    let closed = server.sent(&list());
    assert_eq!(closed.last(), Some(&"ended"));

    // Another list waits twice, which takes longer than that wait had left.
    server.opens(&mine(), are(&[1])).await;
    server.gives_up(&[&mine()]).await;
    for _ in 0..2 {
        server.answers(&mine(), are(&[1])).await;
        server.gives_up(&[&mine()]).await;
        server.is_asked().await;
    }
    assert_eq!(server.sent(&list()), closed);
}
