//! A list that its host keeps by small questions. The test is the host here,
//! and the server too, which follows questions by their texts.
//!
//! That nothing newer is taken in while the host is at something is the
//! session loop's, and is tested over a socket (`tests/followed.rs`).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use serde_json::{json, Value};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tokio::sync::watch;

use super::askings_tests::{heard, list, mine, Server};
use super::by_hand::{answer, board, catalog, number_of, numbers, says, Device};
use super::tests::{alone_keeping, hello, note, temp_dir};
use super::unsaid_tests::{boards_with, by_their_place, list_of_now, listing, mine as my_notes, mine_say_now};
use super::unsaid_tests::{notes_and_boards, now, say, under_boards, News, ME, THEM};
use crate::connection::{ClientOptions, NativeTransport, ServerFrame};
use crate::persist::device::Scope;
use crate::persist::page::Pred;
use crate::persist::KeptResults;
use crate::protocol::ServerMessage;
use crate::reactor::followed::{self, Join, Joined, ListChange, ListWord, ListsTold, SavedRow};
use crate::reactor::tests::{deliver, session_of};
use crate::reactor::{query_hash, send, QueryState, Reactor, ServerAnswer};

/// What the list of every note is kept under.
fn notes() -> String {
    query_hash(&list())
}

/// The notes that changed after a time.
pub(super) fn since(at: i64) -> Value {
    json!({"notes": {"$": {"where": {"at": {"$gt": at}}}}})
}

pub(super) fn one(n: u32) -> Value {
    json!({"notes": {"$": {"where": {"id": note(n)}}}})
}

/// Notes, and when each last changed.
fn are(notes: &[(u32, i64)]) -> Value {
    let row = |(n, at): &(u32, i64)| {
        says(&note(*n), vec![("notes/at", json!(at)), ("notes/text", json!(format!("{n} at {at}")))])
    };
    answer(notes.iter().map(row).collect(), None)
}

/// Every note, with its board.
fn with_boards() -> Value {
    json!({"notes": {"board": {}}})
}

fn board_1() -> Value {
    json!({"boards": {"$": {"where": {"id": board(1)}}}})
}

/// Note `n`, when it last changed, and which board it is on.
fn on(n: u32, at: i64, its_board: u32) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(at)), ("notes/board", json!(board(its_board)))])
}

fn named(n: u32, name: &str) -> Vec<Value> {
    says(&board(n), vec![("boards/name", json!(name))])
}

/// The notes a screen shows, each with the name of its board.
fn names_of_boards(shown: &watch::Receiver<QueryState>) -> Vec<(u32, Option<Value>)> {
    let state = shown.borrow();
    let rows = state.data().and_then(|data| data["notes"].as_array().cloned()).unwrap_or_default();
    let name = |row: &Value| row["board"].pointer("/0/name").or(row["board"].get("name")).cloned();
    let mut names: Vec<(u32, Option<Value>)> =
        rows.iter().map(|row| (number_of(row["id"].as_str().expect("an id")), name(row))).collect();
    names.sort_by_key(|(n, _)| *n);
    names
}

/// The texts a screen shows.
pub(super) fn texts(shown: &watch::Receiver<QueryState>) -> Vec<String> {
    let state = shown.borrow();
    let rows = state.data().and_then(|data| data.get("notes")?.as_array().cloned()).unwrap_or_default();
    let mut texts: Vec<String> = rows.iter().map(|row| row["text"].as_str().unwrap_or("none").to_owned()).collect();
    texts.sort();
    texts
}

/// What an answer says: each field of each row, and its value.
fn facts(said: &ServerAnswer) -> Vec<String> {
    let mut all = Vec::new();
    for (id, facts) in said.entities() {
        let n = number_of(&id.to_text().expect("an id made here"));
        all.extend(facts.iter().map(|fact| format!("{n}: {} {}", fact.attr, fact.value.to_json())));
    }
    all.sort();
    all
}

/// A word to the host in brief: a row by its number, an answer by the names
/// it was asked under and the notes it speaks of.
fn brief(word: &ListWord) -> String {
    match word {
        ListWord::Opened { session, .. } => format!("session {session}"),
        ListWord::Answers { whole, said, .. } => {
            let whole = whole.iter().map(|list| if *list == notes() { "the list".to_owned() } else { list.clone() });
            let said = said.iter().map(|(names, said)| {
                let entities = said.entities();
                format!("{}: {:?}", names.join(" and "), numbers(entities.iter().map(|(id, _)| id)))
            });
            whole.chain(said).collect::<Vec<String>>().join(", ")
        }
        ListWord::Saved { rows, .. } => {
            let row = |SavedRow { id, stamp, .. }: &SavedRow| match stamp {
                Some(stamp) => format!("{} at {stamp}", number_of(id)),
                None => number_of(id).to_string(),
            };
            format!("saved {}", rows.iter().map(row).collect::<Vec<String>>().join(", "))
        }
        ListWord::Overruled { list, rows } => {
            let mut rows: Vec<u32> = rows.keys().map(|id| number_of(id)).collect();
            rows.sort();
            format!("{} has {rows:?} otherwise", if *list == notes() { "the list" } else { "another" })
        }
        ListWord::Failed { asked_as, is_asked_again, .. } => {
            let then = if *is_asked_again { "asked again" } else { "let go of" };
            format!("{} failed, {then}", asked_as.join(" and "))
        }
    }
}

impl Server {
    /// A connection opens, as the client's own loop has it. Its server has
    /// heard of no question, and what waited to be sent is dropped.
    pub(super) async fn opens_a_session(&mut self) {
        let reactor = self.device.reactor.clone();
        {
            let mut queue = reactor.outgoing_rx.lock().await;
            let queue = queue.as_mut().expect("no connection takes from it");
            while queue.try_recv().is_ok() {}
        }
        self.follows.clear();
        deliver(&reactor, hello(catalog())).await;
        let session = session_of(&reactor).await;
        {
            let mut s = reactor.state.write().await;
            let frames = s.asks_all();
            send(&reactor.outgoing_tx, frames);
            followed::session_opened(&session, &mut s);
        }
        followed::lists_go_on(&session).await;
        self.hears().await;
    }

    /// It fails the last asking of a question.
    async fn fails(&mut self, question: &Value, kind: &str, status: i64) {
        self.hears().await;
        let (text, id) = self.asking(question);
        let error = ServerMessage::Error {
            message: Some(format!("it is {kind}")),
            hint: None,
            original_event: Some(json!({"op": "add-query", "q": text, "client-event-id": id})),
            status: Some(status),
            kind: Some(kind.to_owned()),
            trace_id: None,
        };
        self.says(Some(&id), error).await;
    }
}

/// A device whose host keeps the list of every note, and the server of both.
pub(super) struct Kept {
    pub server: Server,
    pub reactor: Arc<Reactor>,
    /// What the host is told.
    told: UnboundedReceiver<ListsTold>,
    /// Its clock.
    clock: Arc<AtomicI64>,
    /// The number of what it looked at last.
    number: u64,
    pub shown: watch::Receiver<QueryState>,
}

impl Kept {
    /// A host comes, and opens the list of every note.
    pub async fn opens(server: Server, stands_by: bool) -> Kept {
        Kept::opens_list(server, list(), stands_by).await
    }

    pub async fn opens_list(server: Server, list: Value, stands_by: bool) -> Kept {
        let reactor = server.device.reactor.clone();
        let clock = Arc::new(AtomicI64::new(0));
        let read = clock.clone();
        let told = reactor.listen_for_lists(Arc::new(move || read.load(Ordering::SeqCst))).await;
        let told = told.expect("there is no other host");
        let shown = reactor.follow(list, "at", stands_by).await;
        Kept { server, reactor, told, clock, number: 0, shown }
    }

    /// The list was answered whole: notes 1 and 2, as of time 1. Since then
    /// it stands by, beside the question of what changed.
    async fn on(device: Device) -> Kept {
        let mut server = Server::of(device);
        server.opens_a_session().await;
        let mut kept = Kept::opens(server, false).await;
        kept.server.answers(&list(), are(&[(1, 1), (2, 1)])).await;
        kept.asks("changes", &since(1)).await;
        kept.server.answers(&since(1), are(&[])).await;
        assert_eq!(kept.hears(), ["session 1", "the list", "changes: []"]);
        kept.is_current(1).await;
        kept.is_done().await;
        kept
    }

    async fn new() -> Kept {
        Kept::on(Device::new().await).await
    }

    // The host

    /// Looks at all it was told since the last time.
    pub fn looks(&mut self) -> Vec<ListWord> {
        let mut words = Vec::new();
        while let Ok(told) = self.told.try_recv() {
            self.number = told.number;
            words.extend(told.words);
        }
        words
    }

    /// The same, in brief.
    fn hears(&mut self) -> Vec<String> {
        self.looks().iter().map(brief).collect()
    }

    /// The first answer that it was told last.
    pub fn said(&mut self) -> ServerAnswer {
        let answers = self.looks().into_iter().rev().find_map(|word| match word {
            ListWord::Answers { said, .. } => said.into_iter().next(),
            _ => None,
        });
        answers.expect("an answer").1
    }

    /// It is done with everything it was told, and the client goes on.
    pub async fn is_done(&mut self) {
        self.looks();
        self.reactor.lists_heard(self.number);
        followed::lists_go_on(&session_of(&self.reactor).await).await;
    }

    pub async fn asks(&self, name: &str, question: &Value) {
        self.reactor.ask_beside(&notes(), name, question.clone()).await;
    }

    pub async fn is_current(&self, session: u64) {
        self.reactor.stand_by(&notes()).await;
        self.reactor.is_current(&notes(), session).await;
    }

    pub async fn joins(&self, said: &ServerAnswer, rows: &[u32], leaving: &[u32]) -> Joined {
        self.joins_and_notes(said, rows, leaving, &[]).await
    }

    /// The host keeps texts of its own, by name, with the rows.
    async fn joins_and_notes(
        &self,
        said: &ServerAnswer,
        rows: &[u32],
        leaving: &[u32],
        kept: &[(&str, &str)],
    ) -> Joined {
        let ids = |notes: &[u32]| notes.iter().map(|n| note(*n)).collect::<Vec<String>>();
        let kept = kept.iter().map(|(name, text)| ((*name).to_owned(), (*text).to_owned())).collect();
        self.joins_to(&notes(), said, &ids(rows), &ids(leaving), kept).await
    }

    /// The same for any list and any rows. All of them join.
    pub async fn joins_to(
        &self,
        list: &str,
        said: &ServerAnswer,
        rows: &[String],
        leaving: &[String],
        kept: Vec<(String, String)>,
    ) -> Joined {
        let change = ListChange { rows: rows.to_vec(), leaving: leaving.to_vec(), ..ListChange::default() };
        self.changes_to(list, said, change, kept).await
    }

    /// The host changes a list so, and notes that. All its rows join.
    pub async fn changes_to(
        &self,
        list: &str,
        said: &ServerAnswer,
        change: ListChange,
        kept: Vec<(String, String)>,
    ) -> Joined {
        let Join { joined, left_out } = self.reactor.join(list, said, &change, kept).await;
        assert!(left_out.is_empty(), "{left_out:?}");
        joined
    }

    /// The host joins these rows, of which some were asked for since they
    /// stayed out.
    async fn takes(&self, said: &ServerAnswer, rows: &[u32], decided: &HashMap<String, i64>) -> Join {
        let rows = rows.iter().map(|n| note(*n)).collect();
        let change = ListChange { rows, decided: decided.clone(), ..ListChange::default() };
        self.reactor.join(&notes(), said, &change, vec![]).await
    }

    /// What other screens show of a note.
    async fn text_elsewhere(&self, n: u32) -> Option<Value> {
        self.server.device.row(&note(n)).await.remove("text")?.pop()
    }

    /// The rows it is told that the device holds, each with its stamp.
    async fn holds(&self) -> Vec<(u32, Option<Value>)> {
        let held = self.reactor.held_rows(&notes(), "at", "notes").await.expect("an answer of the list");
        let number = |id: &instant_core::compact::Eid| number_of(&id.to_text().expect("an id made here"));
        let mut held: Vec<(u32, Option<Value>)> =
            held.iter().map(|(id, stamp)| (number(id), stamp.as_ref().map(|stamp| stamp.to_json()))).collect();
        held.sort_by_key(|(n, _)| *n);
        held
    }

    // The server

    /// What changed since is these notes, as of these times. This is its
    /// answer, as the host was told it.
    async fn changes(&mut self, notes: &[(u32, i64)]) -> ServerAnswer {
        assert!(self.server.restates(&since(1), &are(notes)).await, "the server follows the question");
        self.said()
    }

    /// Its list, which was answered whole, is asked for no more. What changed
    /// since is asked beside it, and says of nothing up to this transaction.
    async fn stands_by_as_of(&mut self, list: &str, upto: i64) {
        self.reactor.ask_beside(list, "changes", since(1)).await;
        self.server.answers(&since(1), answer(vec![], None)).await;
        self.reactor.stand_by(list).await;
        self.reactor.is_current(list, 1).await;
        self.is_done().await;
        self.goes_on(upto).await;
    }

    /// The server goes on to this transaction, and every answer stands.
    pub async fn goes_on(&mut self, upto: i64) {
        self.server.upto = upto - 1;
        self.server.refreshes(vec![]).await;
    }

    pub async fn sent(&mut self, question: &Value) -> Vec<&'static str> {
        self.server.hears().await;
        self.server.sent(question)
    }

    /// A session opens. When the last answers came before it, as the host is
    /// told.
    async fn last_heard(&mut self) -> Option<i64> {
        self.server.opens_a_session().await;
        let words = self.looks();
        let [ListWord::Opened { heard_at_ms, .. }] = words[..] else { panic!("{words:?}") };
        heard_at_ms
    }

    // The client

    /// The transaction the list has come to.
    pub async fn upto(&self) -> Option<i64> {
        self.upto_of(&notes()).await
    }

    /// The same of any list, by what it is kept under.
    async fn upto_of(&self, list: &str) -> Option<i64> {
        self.reactor.state.read().await.queries[list].processed_tx_id
    }

    /// The writes that are still laid over the lists that need them.
    async fn waiting(&self) -> usize {
        self.reactor.state.read().await.pending_mutations.len()
    }

    /// Note 1 is changed here at time 7.
    async fn saves(&self) {
        let steps = json!([["add-triple", note(1), "notes/at", 7], ["add-triple", note(1), "notes/text", "mine"]]);
        self.server.device.writes(steps).await;
    }
}

// ---------------------------------------------------------------------------
// A list that stands by
// ---------------------------------------------------------------------------

/// The server is asked for a list once. After that its host brings it what
/// changed: rows in the place of what it held of them, new ones, and those
/// that left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_stands_by_shows_what_is_joined_to_it() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5), (3, 6)]).await;
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1"], "what a question brings is its host's to join");
    assert_eq!(kept.joins(&said, &[1, 3], &[2]).await, Joined::Here);
    assert_eq!(texts(&kept.shown), ["1 at 5", "3 at 6"]);
    kept.is_done().await;
    assert_eq!(kept.upto().await, Some(kept.server.upto), "it holds what its question was answered up to");
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "the server is not asked for all of it again");
}

/// A row is the device's for as long as an answer holds it, whoever brought
/// it. One that is held as it is said is news to nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joined_row_is_the_devices_row() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5)]).await;
    kept.joins(&said, &[1], &[2]).await;
    let of_the_first = kept.server.device.row(&note(1)).await;
    assert_eq!(of_the_first["text"], [json!("1 at 5")]);
    assert!(kept.server.device.row(&note(2)).await.is_empty(), "no answer holds it any more");

    kept.server.device.told().await;
    kept.shown.mark_unchanged();
    assert_eq!(kept.joins(&said, &[1], &[2]).await, Joined::NothingNew);
    assert_eq!(kept.server.device.told().await, Some(vec![]));
    assert!(!kept.shown.has_changed().expect("the list is open"));
}

/// A list shows the board of each note. The boards lie in its answer beside
/// the notes, and its host tells the two apart: it counts the notes, and asks
/// for each board by its id. One that is renamed, or a new one that a note
/// moved to, joins the list as a note does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_holds_what_its_rows_link_to_beside_them() {
    let mut kept = Kept::new().await;
    let list = query_hash(&with_boards());
    let shown = kept.reactor.follow(with_boards(), "at", false).await;
    kept.server.answers(&with_boards(), answer(vec![on(1, 1, 1), on(2, 1, 1), named(1, "old")], None)).await;
    assert_eq!(names_of_boards(&shown), [(1, Some(json!("old"))), (2, Some(json!("old")))]);
    let held = kept.reactor.held_rows(&list, "at", "notes").await.expect("an answer of the list");
    assert_eq!(numbers(held.iter().map(|(id, _)| id)), [1, 2], "the board is no note");
    assert!(held.iter().all(|(_, at)| at.is_some()), "{held:?}");
    let held = kept.reactor.held_rows(&list, "id", "boards").await.expect("an answer of the list");
    assert_eq!(numbers(held.iter().map(|(id, _)| id)), [1]);

    kept.reactor.ask_beside(&list, "the boards", board_1()).await;
    kept.reactor.ask_beside(&list, "changes", since(1)).await;
    kept.reactor.stand_by(&list).await;
    kept.is_done().await;
    let ids = |ids: &[String]| ids.to_vec();
    kept.server.answers(&board_1(), answer(vec![named(1, "renamed")], None)).await;
    let said = kept.said();
    assert_eq!(kept.joins_to(&list, &said, &ids(&[board(1)]), &[], vec![]).await, Joined::Here);
    assert_eq!(names_of_boards(&shown), [(1, Some(json!("renamed"))), (2, Some(json!("renamed")))]);

    kept.server.restates(&since(1), &answer(vec![on(2, 5, 2), named(2, "new")], None)).await;
    let said = kept.said();
    assert_eq!(kept.joins_to(&list, &said, &ids(&[note(2), board(2)]), &[], vec![]).await, Joined::Here);
    assert_eq!(names_of_boards(&shown), [(1, Some(json!("renamed"))), (2, Some(json!("new")))]);

    kept.server.restates(&board_1(), &answer(vec![], None)).await;
    let said = kept.said();
    assert_eq!(kept.joins_to(&list, &said, &[], &ids(&[board(1)]), vec![]).await, Joined::Here);
    assert_eq!(names_of_boards(&shown), [(1, None), (2, Some(json!("new")))]);
}

/// The host keeps that list, which stands by, and asks for its one board by
/// its id. Notes 1 and 2 are on it.
async fn of_notes_on_a_board() -> Kept {
    let mut server = Server::new().await;
    server.opens_a_session().await;
    let mut kept = Kept::opens_list(server, with_boards(), false).await;
    let list = query_hash(&with_boards());
    kept.server.answers(&with_boards(), answer(vec![on(1, 1, 1), on(2, 1, 1), named(1, "a board")], None)).await;
    kept.reactor.ask_beside(&list, "the boards", board_1()).await;
    kept.server.answers(&board_1(), answer(vec![named(1, "a board")], None)).await;
    kept.reactor.stand_by(&list).await;
    kept.reactor.is_current(&list, 1).await;
    kept.is_done().await;
    kept
}

/// The board is deleted elsewhere. A write of this device reaches it only as
/// the other end of a link, and says nothing of it: one that deletes a note
/// which is on it, or one that takes a note off it, which the server refuses.
/// The board goes, and no note goes on showing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_board_that_is_gone_goes_though_a_write_reaches_it() {
    let deletes = json!([["delete-entity", note(2), "notes"]]);
    let takes_off = json!([["retract-triple", note(2), "notes/board", board(1)]]);
    for (steps, taken, is_refused) in [(&deletes, None, false), (&deletes, Some(10), false), (&takes_off, None, true)] {
        let mut kept = of_notes_on_a_board().await;
        let write = kept.server.device.writes(steps.clone()).await;
        if taken.is_some() {
            kept.server.device.takes(taken).await;
        }
        kept.server.restates(&board_1(), &answer(vec![], None)).await;
        let said = kept.said();
        assert_eq!(kept.joins_to(&query_hash(&with_boards()), &said, &[], &[board(1)], vec![]).await, Joined::Here);
        if is_refused {
            kept.server.device.is_refused(&write).await;
        }
        let shows = names_of_boards(&kept.shown);
        assert_eq!(shows.len(), if is_refused { 2 } else { 1 }, "{steps}: {shows:?}");
        assert!(shows.iter().all(|(_, name)| name.is_none()), "{steps}, taken as {taken:?}: {shows:?}");
        assert_eq!(kept.server.device.row(&board(1)).await, BTreeMap::new(), "{steps}, taken as {taken:?}");
    }
}

/// This device moves a note to another board, and somebody takes it off at
/// once. The first answer that knows of the one knows of the other, so none
/// ever held the link. It speaks of that note alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_made_here_and_undone_elsewhere_goes_with_the_next_word_on_its_row() {
    let mut kept = of_notes_on_a_board().await;
    let list = query_hash(&with_boards());
    let moved = json!([["add-triple", note(2), "notes/at", 7], ["add-triple", note(2), "notes/board", board(2)]]);
    kept.server.device.writes(moved).await;
    kept.server.device.takes(Some(10)).await;
    let note_2 = json!({"notes": {"$": {"where": {"id": note(2)}}, "board": {}}});
    kept.reactor.ask_beside(&list, "what was saved", note_2.clone()).await;
    kept.is_done().await;
    assert_eq!(kept.server.device.row(&note(2)).await["board"], [json!(board(2))]);

    kept.server.upto = 20;
    kept.server.answers(&note_2, answer(vec![says(&note(2), vec![("notes/at", json!(8))])], None)).await;
    let said = kept.said();
    assert_eq!(kept.joins_to(&list, &said, &[note(2)], &[], vec![]).await, Joined::Here);
    kept.is_done().await;
    assert_eq!(names_of_boards(&kept.shown), [(1, Some(json!("a board"))), (2, None)]);
    let row = kept.server.device.row(&note(2)).await;
    assert_eq!((row["at"].clone(), row.get("board")), (vec![json!(8)], None));
}

/// A row that leaves was deleted, or meets the list's conditions no more. It
/// goes whole, with what this device wrote of it and no answer ever said.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_leaves_goes_with_what_was_written_here() {
    let mut kept = Kept::new().await;
    let steps = json!([["add-triple", note(1), "notes/at", 7], ["add-triple", note(1), "notes/board", board(1)]]);
    kept.server.device.writes(steps).await;
    kept.server.device.takes(Some(10)).await;
    kept.is_done().await;
    kept.goes_on(20).await;
    assert_eq!(kept.waiting().await, 0, "the list has gone past the save");
    let said = kept.changes(&[(2, 8)]).await;
    assert_eq!(kept.joins(&said, &[2], &[1]).await, Joined::Here);
    assert_eq!(texts(&kept.shown), ["2 at 8"]);
    assert_eq!(kept.server.device.row(&note(1)).await, BTreeMap::new());
}

/// This device changed something of the row that its last list does not show.
/// That is no word of the list's, and no reason to stay once the server has
/// said since that the row is not there: other screens would go on showing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_leaves_goes_though_this_device_changed_it_beside_the_list() {
    let mut kept = Kept::new().await;
    let times = json!({"notes": {"$": {"fields": ["at"]}}});
    kept.reactor.follow(times.clone(), "at", false).await;
    let at = says(&note(1), vec![("notes/at", json!(1))]);
    kept.server.answers(&times, answer(vec![at], None)).await;
    let said = kept.changes(&[(2, 8)]).await;
    kept.joins(&said, &[], &[1]).await;

    kept.server.device.writes(json!([["add-triple", note(1), "notes/text", "mine"]])).await;
    kept.server.device.takes(Some(10)).await;
    kept.is_done().await;
    kept.goes_on(20).await;
    assert_eq!(kept.waiting().await, 0, "both lists have gone past the save");
    assert_eq!(kept.server.device.row(&note(1)).await["text"], [json!("mine")]);
    let said = kept.changes(&[(2, 9)]).await;
    kept.joins_to(&query_hash(&times), &said, &[], &[note(1)], vec![]).await;
    assert_eq!(kept.server.device.row(&note(1)).await, BTreeMap::new());
}

/// This device makes two notes, and another deletes them before any answer had
/// them. The list has nothing to let go of. Its host asks for each by its id,
/// and is told that there is none: it goes from the device as well, also when
/// that is all there is to write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_the_list_never_held_goes_by_its_word() {
    let mut kept = Kept::new().await;
    let made = json!([
        ["add-triple", note(5), "notes/id", note(5)],
        ["add-triple", note(5), "notes/at", 7],
        ["add-triple", note(6), "notes/id", note(6)],
        ["add-triple", note(6), "notes/at", 7],
    ]);
    kept.server.device.writes(made).await;
    kept.server.device.takes(Some(10)).await;
    assert_eq!(kept.hears(), ["saved 5 at 7, 6 at 7"]);
    kept.asks("the first", &one(5)).await;
    kept.asks("the second", &one(6)).await;
    kept.is_done().await;
    kept.goes_on(20).await;

    for n in [5, 6] {
        assert_eq!(kept.server.device.row(&note(n)).await["at"], [json!(7)]);
        kept.server.answers(&one(n), are(&[])).await;
        let said = kept.said();
        kept.server.device.told().await;
        assert_eq!(kept.joins(&said, &[n], &[]).await, Joined::NothingNew);
        assert_eq!(kept.server.device.told().await, Some(vec![n]), "whoever shows it is told");
        assert_eq!(kept.server.device.row(&note(n)).await, BTreeMap::new());
        kept.is_done().await;
    }
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1"]);
}

/// Another device deletes note 1, which this one has changed. The note leaves
/// its list by a word as of 20, and which of the two the server took first says
/// whether it is there. So it does when the host joins that word only after the
/// list has gone past the save.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_saved_after_the_word_that_lets_a_row_go_stays() {
    for (taken, is_past) in [(19, false), (19, true), (21, false), (21, true)] {
        let mut kept = Kept::new().await;
        kept.server.upto = 19;
        let said = kept.changes(&[(2, 9)]).await;
        assert_eq!(said.processed_tx_id(), Some(20));
        kept.server.device.writes(json!([["add-triple", note(1), "notes/text", "mine"]])).await;
        kept.server.device.takes(Some(taken)).await;
        if is_past {
            kept.is_done().await;
            kept.goes_on(30).await;
            assert_eq!(kept.waiting().await, 0, "the list has gone past the save");
        }
        assert_eq!(kept.joins(&said, &[2], &[1]).await, Joined::Here);
        let stays = (taken > 20).then(|| json!("mine"));
        assert_eq!(kept.text_elsewhere(1).await, stays, "taken as {taken}, and the list is past it: {is_past}");
    }
}

/// One frame can answer several questions, each as of the same transaction.
/// One brings a note, and by another the note is not in the list any more.
/// The word it leaves by is no older than the one it came with, and it goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_goes_by_a_word_as_old_as_the_one_it_came_with() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5)]).await;
    assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::Here);
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 5")));
    assert_eq!(kept.joins(&said, &[], &[1]).await, Joined::Here);
    assert_eq!(kept.server.device.row(&note(1)).await, BTreeMap::new());
}

/// A server need not say up to which transaction its answers hold. Nothing is
/// known to be newer than such an answer: a note that leaves a list by it is
/// gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_goes_by_a_word_that_does_not_say_its_number() {
    let mut kept = Kept::new().await;
    kept.server.says_its_number = false;
    kept.asks("note 2", &one(2)).await;
    kept.server.answers(&one(2), are(&[(2, 8)])).await;
    let said = kept.said();
    assert_eq!(said.processed_tx_id(), None);
    assert_eq!(kept.joins(&said, &[2], &[1]).await, Joined::Here);
    assert_eq!(kept.server.device.row(&note(1)).await, BTreeMap::new());
}

/// Nor is anything known to be newer than the answer of a list, when the
/// server never said how far that goes: a note that it lacks goes, though
/// another question that brought it did say.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_an_answer_without_a_number_lacks_goes() {
    let mut server = Server::of(Device::new().await);
    let _note = server.opens(&one(1), are(&[(1, 1)])).await;
    server.says_its_number = false;
    let _list = server.opens(&list(), are(&[(1, 1), (2, 1)])).await;
    assert!(server.restates(&one(1), &are(&[])).await);
    assert_eq!(server.device.row(&note(1)).await["at"], [json!(1)], "the list has it still");

    assert!(server.restates(&list(), &are(&[(2, 1)])).await);
    assert_eq!(server.device.row(&note(1)).await, BTreeMap::new());
    assert_eq!(server.device.row(&note(2)).await["at"], [json!(1)]);
}

/// Note 1 leaves its list while a write of this device about it waits. The
/// device keeps it as it is, whole, and hands it over with the list: whoever
/// has it open goes on showing it until the server answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_leaves_while_a_write_of_it_waits_stays_whole() {
    let every_note = listing(&list(), Scope::of("notes"), None);
    let mut kept = Kept::new().await;
    kept.server.device.lists(&every_note, &list(), &[1, 2], "at first").await;
    kept.server.device.writes(json!([["add-triple", note(1), "notes/text", "mine"]])).await;
    let said = kept.changes(&[(2, 8)]).await;
    assert_eq!(kept.joins(&said, &[2], &[1]).await, Joined::Here);
    let row = kept.server.device.row(&note(1)).await;
    assert_eq!((row["at"].clone(), row["text"].clone()), (vec![json!(1)], vec![json!("mine")]));
    kept.server.device.lists(&every_note, &list(), &[1, 2], "while the write waits").await;
}

/// The disk refuses a list that note 2 has left, which this device had
/// changed. The device has the note still, and what was said of it goes with
/// the next write: that it was deleted. When it was changed once more since,
/// it stays, for the refused word is the older one. It takes the next word
/// about the note, which counts before the refused one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_the_disk_kept_goes_with_the_next_write() {
    let changed = json!([["add-triple", note(2), "notes/text", "mine"]]);
    for (is_changed_since, leaves_again) in [(false, false), (true, false), (true, true)] {
        let mut kept = Kept::new().await;
        kept.server.device.writes(changed.clone()).await;
        kept.server.device.takes(Some(10)).await;
        kept.is_done().await;
        kept.goes_on(20).await;
        let said = kept.changes(&[]).await;
        kept.server.device.disk_refuses(&notes()).await;
        assert_eq!(kept.joins(&said, &[], &[2]).await, Joined::Here);
        assert_eq!(kept.text_elsewhere(2).await, Some(json!("mine")), "the disk refused it");
        kept.server.device.disk_takes_all_again().await;
        kept.is_done().await;

        if is_changed_since {
            kept.server.device.writes(changed.clone()).await;
            kept.server.device.takes(Some(30)).await;
            kept.is_done().await;
            kept.goes_on(40).await;
        }
        let said = kept.changes(&[(1, 5)]).await;
        let leaving: &[u32] = if leaves_again { &[2] } else { &[] };
        assert_eq!(kept.joins(&said, &[1], leaving).await, Joined::Here);
        let stays = (is_changed_since && !leaves_again).then(|| json!("mine"));
        assert_eq!(kept.text_elsewhere(2).await, stays, "changed: {is_changed_since}, leaves again: {leaves_again}");
    }
}

/// Two changes of a list are on their way to the disk, and it refuses both.
/// What left with either goes with the next write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_left_goes_though_the_disk_refused_two_changes_in_a_row() {
    let mut kept = Kept::new().await;
    let changed = |n: u32| json!(["add-triple", note(n), "notes/text", "mine"]);
    kept.server.device.writes(json!([changed(1), changed(2)])).await;
    kept.server.device.takes(Some(10)).await;
    kept.is_done().await;
    kept.goes_on(20).await;
    let said = kept.changes(&[(3, 8)]).await;
    kept.server.device.disk_refuses(&notes()).await;
    // The store is at something else while both are sent.
    let (is_free, waits) = std::sync::mpsc::channel::<()>();
    kept.server.device.durable.submit("wait", move |_| {
        let _ = waits.recv();
        Ok(())
    });
    for n in [1, 2] {
        assert_eq!(kept.joins(&said, &[], &[n]).await, Joined::Here);
    }
    is_free.send(()).expect("the store waits");
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("mine")), "the disk refused it");
    assert_eq!(kept.text_elsewhere(2).await, Some(json!("mine")), "the disk refused it");

    kept.server.device.disk_takes_all_again().await;
    assert_eq!(kept.joins(&said, &[3], &[]).await, Joined::Here);
    assert_eq!((kept.text_elsewhere(1).await, kept.text_elsewhere(2).await), (None, None));
    assert_eq!(texts(&kept.shown), ["3 at 8"]);
}

/// A row stays whole while another list holds it, with what only the first
/// one showed of it. It goes with the last of them, whichever that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_goes_with_the_last_list_that_holds_it() {
    let times = json!({"notes": {"$": {"fields": ["at"]}}});
    let at = |n: u32| says(&note(n), vec![("notes/at", json!(1))]);
    for [first, last] in [[list(), times.clone()], [times.clone(), list()]] {
        let mut kept = Kept::new().await;
        kept.reactor.follow(times.clone(), "at", false).await;
        kept.server.answers(&times, answer(vec![at(1), at(2)], None)).await;
        let said = kept.changes(&[(2, 8)]).await;
        let whole = kept.server.device.row(&note(1)).await;
        assert_eq!(whole["text"], [json!("1 at 1")]);
        kept.joins_to(&query_hash(&first), &said, &[], &[note(1)], vec![]).await;
        assert_eq!(kept.server.device.row(&note(1)).await, whole, "{last} holds it");
        kept.joins_to(&query_hash(&last), &said, &[], &[note(1)], vec![]).await;
        assert_eq!(kept.server.device.row(&note(1)).await, BTreeMap::new(), "{last} let go of it");
    }
}

/// When too many answers are kept, those that nobody has open go. That of a
/// list that stands by stays, though the server is not asked for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_answer_of_a_list_that_stands_by_is_kept() {
    let (reactor, durable) = alone_keeping(KeptResults { results: 1, ..KeptResults::default() }).await;
    let device = Device { reactor: Arc::new(reactor), durable: durable.clone() };
    deliver(&device.reactor, hello(catalog())).await;
    let kept = Kept::on(device).await;
    for n in [1, 2] {
        kept.server.device.answered(&one(n), are(&[(n, 1)]), 10).await;
        kept.server.device.closes(&one(n)).await;
    }
    let is_kept = |question: Value| {
        let key = query_hash(&question);
        durable.read(move |tx| Ok(tx.load_query(&key)?.is_some()))
    };
    assert!(!is_kept(one(1)).await.expect("read"), "there were too many");
    assert!(is_kept(list()).await.expect("read"));
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1"]);
}

/// What a host notes of a list goes to disk with the rows it speaks of, and
/// costs no commit. Rows that are held already are not written, and it waits
/// for the next ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_goes_to_disk_with_the_rows() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5)]).await;
    let durable = kept.server.device.durable.clone();
    durable.read(|_| Ok(())).await.expect("what came before is written");
    let before = durable.metrics().commits;
    assert_eq!(kept.joins_and_notes(&said, &[1], &[], &[("list", "at 5"), ("day", "one")]).await, Joined::Here);
    let of_the_list = || async { kept.reactor.host_note("list").await.expect("the store is open") };
    assert_eq!(of_the_list().await.as_deref(), Some("at 5"));
    assert_eq!(durable.metrics().commits - before, 1, "the rows and the notes");
    assert_eq!(kept.joins_and_notes(&said, &[1], &[], &[("list", "at 6")]).await, Joined::NothingNew);
    assert_eq!(of_the_list().await.as_deref(), Some("at 5"));
}

/// At a launch without a network a list is what was joined to it before. The
/// server that comes is asked the questions, and not the list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_joined_is_there_at_the_next_launch() {
    let dir = temp_dir("followed-at-a-launch");
    let path = dir.join("store.sqlite");
    let mut kept = Kept::on(Device::online(&path).await).await;
    let said = kept.changes(&[(1, 5), (3, 6)]).await;
    kept.joins(&said, &[1, 3], &[2]).await;
    kept.server.device.durable.close().await;

    let mut server = Server::of(Device::offline(&path).await);
    server.upto = 10;
    let mut kept = Kept::opens(server, true).await;
    assert_eq!(texts(&kept.shown), ["1 at 5", "3 at 6"]);
    assert_eq!(kept.holds().await, [(1, Some(json!(5))), (3, Some(json!(6)))]);
    kept.asks("changes", &since(6)).await;
    assert!(kept.hears().is_empty(), "there is no session");
    kept.server.opens_a_session().await;
    assert_eq!(kept.hears(), ["session 1"]);
    kept.server.answers(&since(6), are(&[(3, 9)])).await;
    let said = kept.said();
    kept.joins(&said, &[3], &[]).await;
    assert_eq!(texts(&kept.shown), ["1 at 5", "3 at 9"]);
    assert_eq!((kept.sent(&list()).await.len(), kept.sent(&since(6)).await), (0, vec!["asked"]));
    kept.server.device.durable.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What its count ruled out of a list is not in it at the next launch. The
/// count goes to disk with the next rows that are joined. Those that are
/// joined before there is one leave the last as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_is_on_disk_as_of_its_last_count() {
    let dir = temp_dir("followed-as-of-its-count");
    let path = dir.join("store.sqlite");
    let (list, hash) = (list_of_now(), query_hash(&now()));
    let mut server = Server::of(Device::online(&path).await);
    server.opens_a_session().await;
    server.opens(&mine(), say(&[(1, ME, "now"), (2, ME, "later")])).await;
    let mut kept = Kept::opens_list(server, now(), false).await;
    kept.server.answers(&now(), mine_say_now(&[1])).await;
    kept.is_done().await;
    // A screen is told that note 2 says "now". The host of the list does not
    // join it: another device has given it away since.
    kept.server.restates(&mine(), &say(&[(1, ME, "now"), (2, ME, "now")])).await;
    kept.server.closes(&mine()).await;
    kept.reactor.ask_beside(&hash, "changes", since(1)).await;
    kept.server.answers(&since(1), mine_say_now(&[4])).await;
    let said = kept.said();
    kept.reactor.stand_by(&hash).await;
    kept.reactor.is_current(&hash, 1).await;
    kept.reactor.is_counted(&hash, said.processed_tx_id().expect("a number")).await;
    kept.is_done().await;
    kept.server.device.lists(&list, &now(), &[1], "its count has passed note 2").await;
    kept.joins_to(&hash, &said, &[note(4)], &[], vec![]).await;
    kept.server.device.durable.close().await;

    let server = Server::of(Device::offline(&path).await);
    server.device.lists(&list, &now(), &[1, 4], "at the next launch").await;
    let mut kept = Kept::opens_list(server, now(), true).await;
    kept.server.upto = 20;
    kept.server.opens_a_session().await;
    kept.reactor.ask_beside(&hash, "changes", since(1)).await;
    kept.server.answers(&since(1), mine_say_now(&[4, 5])).await;
    let said = kept.said();
    kept.joins_to(&hash, &said, &[note(5)], &[], vec![]).await;
    kept.server.device.durable.close().await;

    let device = Device::offline(&path).await;
    device.lists(&list, &now(), &[1, 4, 5], "at the one after, with no count between").await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A list can be asked for whole again and stand by again. One answer that
/// is on its way serves whoever wants it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_is_asked_for_whole_and_stands_by_again() {
    let mut kept = Kept::new().await;
    for _ in 0..2 {
        kept.reactor.ask_whole(&notes()).await;
    }
    assert_eq!(kept.sent(&list()).await, ["asked", "ended", "asked"]);
    kept.server.answers(&list(), are(&[(1, 5)])).await;
    assert_eq!(kept.hears(), ["the list"]);
    assert_eq!(kept.holds().await, [(1, Some(json!(5)))]);

    kept.reactor.ask_whole(&notes()).await;
    assert_eq!(kept.sent(&list()).await[3..], ["ended", "asked"], "it was open, and is answered whole again");
    kept.server.answers(&list(), are(&[(1, 5), (2, 6)])).await;
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 6"]);
    kept.is_current(1).await;
    assert_eq!(kept.sent(&list()).await[5..], ["ended"]);
}

/// A list is asked for whole once more while an answer is on its way that can
/// be from before what the host knows. That one is not the answer it waits
/// for, and it is told of the next one alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_answer_that_can_be_too_old_is_not_told() {
    let mut kept = Kept::new().await;
    kept.reactor.ask_whole(&notes()).await;
    kept.server.hears().await;
    let first = kept.server.asking(&list());
    kept.changes(&[(1, 5)]).await;
    kept.reactor.ask_whole(&notes()).await;
    assert_eq!(kept.sent(&list()).await, ["asked", "ended", "asked", "ended", "asked"]);

    kept.server.answers_asking(&first, are(&[(1, 1), (2, 1)])).await;
    assert!(kept.hears().is_empty(), "it can be from before the change of note 1");
    kept.server.answers(&list(), are(&[(1, 5), (2, 1)])).await;
    assert_eq!(kept.hears(), ["the list"]);
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 1"]);
}

/// Another screen shows the list too, and the host stops keeping it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_nobody_keeps_any_more_is_asked_for_whole() {
    let mut kept = Kept::new().await;
    let another = kept.reactor.subscribe(list()).await;
    assert_eq!(texts(&another), ["1 at 1", "2 at 1"]);
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "what is held is shown");
    kept.reactor.unfollow(&notes()).await;
    assert_eq!(kept.sent(&list()).await, ["asked", "ended", "asked"]);
    assert_eq!(kept.sent(&since(1)).await, ["asked", "ended"]);
    kept.server.answers(&list(), are(&[(1, 5)])).await;
    assert_eq!(texts(&another), ["1 at 5"]);
}

/// The host goes without a word. So does everything that waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_whose_host_has_gone_is_a_query_like_any_other() {
    let mut kept = Kept::new().await;
    kept.changes(&[(1, 5)]).await;
    kept.told = unbounded_channel().1;
    kept.server.refreshes(vec![]).await;
    assert_eq!(kept.sent(&since(1)).await, ["asked", "ended"]);
    assert_eq!(kept.sent(&list()).await, ["asked", "ended", "asked"]);
    kept.server.answers(&list(), are(&[(1, 5)])).await;
    assert!(kept.server.restates(&list(), &are(&[(1, 5), (2, 6)])).await);
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 6"]);

    // With nobody to hear of it, a list does not stand by.
    let of_mine = json!({"notes": {"$": {"where": {"owner": "me"}}}});
    kept.reactor.follow(of_mine.clone(), "at", true).await;
    assert_eq!(kept.sent(&of_mine).await, ["asked"]);
    assert!(kept.reactor.listen_for_lists(Arc::new(|| 0)).await.is_some(), "another host can come");
}

/// Of a query that reads two tables, no one stamp says what changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_of_two_tables_does_not_stand_by() {
    let mut kept = Kept::new().await;
    let both = json!({"notes": {}, "boards": {}});
    kept.reactor.follow(both.clone(), "at", true).await;
    assert_eq!(kept.sent(&both).await, ["asked"]);
    kept.reactor.ask_beside(&query_hash(&both), "of both", one(1)).await;
    assert!(kept.sent(&one(1)).await.is_empty(), "it is not followed, and nothing is asked beside it");
}

/// Its last screen closes: nobody wants an answer to its questions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_questions_of_a_list_end_with_it() {
    let mut kept = Kept::new().await;
    kept.server.closes(&list()).await;
    assert_eq!(kept.sent(&since(1)).await, ["asked", "ended"]);
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "it was not asked for when it closed");
    let shown = kept.server.opens(&list(), are(&[(1, 5)])).await;
    assert_eq!(texts(&shown), ["1 at 5"]);
}

// ---------------------------------------------------------------------------
// Questions beside a list
// ---------------------------------------------------------------------------

/// All that one frame holds is one state of the server, and the host hears
/// it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_one_frame_answers_is_told_as_one_word() {
    let mut kept = Kept::new().await;
    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 1)])).await;
    assert_eq!(kept.hears(), ["note 1: [1]"]);
    let restated = |text: Value| json!({"instaql-query": text, "instaql-result": are(&[(1, 5)]), "version": 2});
    let both = [&since(1), &one(1)].map(|question| restated(kept.server.asking(question).0));
    kept.server.refreshes(both.into()).await;
    kept.server.refreshes(vec![]).await;
    assert_eq!(kept.hears(), ["changes: [1], note 1: [1]"]);
}

/// A question that two ask is one to the server. Whoever asks it later hears
/// all there is to it, and it ends with the last of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_several_ask_is_asked_until_all_let_go() {
    let mut kept = Kept::new().await;
    kept.asks("a", &one(1)).await;
    kept.asks("b", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 1)])).await;
    assert_eq!(kept.hears(), ["a and b: [1]"]);
    kept.asks("c", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 1)])).await;
    assert_eq!(kept.hears(), ["a and b and c: [1]"]);
    kept.reactor.let_go("a").await;
    kept.reactor.let_go("b").await;
    assert_eq!(kept.sent(&one(1)).await, ["asked", "ended", "asked"], "somebody asks it still");
    kept.reactor.let_go("c").await;
    assert_eq!(kept.sent(&one(1)).await, ["asked", "ended", "asked", "ended"]);
}

/// The question is open on a screen, too. Each has its own, and one asking
/// serves both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_a_screen_shows_too_goes_on_for_either() {
    let mut kept = Kept::new().await;
    let shown = kept.server.opens(&one(1), are(&[(1, 1)])).await;
    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 5)])).await;
    assert_eq!((kept.hears(), texts(&shown)), (vec!["note 1: [1]".to_owned()], vec!["1 at 5".to_owned()]));
    kept.reactor.let_go("note 1").await;
    assert!(kept.server.restates(&one(1), &are(&[(1, 6)])).await);
    assert_eq!((kept.hears().len(), texts(&shown)), (0, vec!["1 at 6".to_owned()]));
    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 6)])).await;
    kept.server.closes(&one(1)).await;
    assert!(kept.server.restates(&one(1), &are(&[(1, 7)])).await, "the host asks it still");
    assert_eq!(kept.hears(), ["note 1: [1]", "note 1: [1]"]);
}

/// A refresh can come before the first answer, which is the older then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_a_refresh_overtook_is_not_told() {
    let mut kept = Kept::new().await;
    kept.asks("note 1", &one(1)).await;
    assert!(kept.server.restates(&one(1), &are(&[(1, 5)])).await);
    assert_eq!(kept.hears(), ["note 1: [1]"]);
    kept.server.answers(&one(1), are(&[(1, 1)])).await;
    assert!(kept.hears().is_empty());
}

/// Whoever asks the question by then is told all there is to it all the same:
/// that answer is still on its way, and is none any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_joins_one_which_a_refresh_answered_is_asked_anew() {
    let mut kept = Kept::new().await;
    kept.asks("a", &one(1)).await;
    kept.server.hears().await;
    let first = kept.server.asking(&one(1));
    assert!(kept.server.restates(&one(1), &are(&[(1, 5)])).await);
    assert_eq!(kept.hears(), ["a: [1]"]);
    kept.asks("b", &one(1)).await;
    assert_eq!(kept.sent(&one(1)).await, ["asked", "ended", "asked"]);
    kept.server.answers_asking(&first, are(&[(1, 1)])).await;
    kept.server.answers(&one(1), are(&[(1, 5)])).await;
    assert_eq!(kept.hears().last().map(String::as_str), Some("a and b: [1]"));
}

/// The server reads how far it is before it works an answer out. So one that
/// was asked for before the host heard of something newer can be older than
/// that, and is none to a question that the host asks after: the server is
/// asked once more. Whoever asked before takes that one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_waits_for_an_answer_on_its_way_unless_that_can_be_too_old() {
    for is_older in [false, true] {
        let mut kept = Kept::new().await;
        kept.asks("a", &one(1)).await;
        kept.server.hears().await;
        let (first, before) = (kept.server.asking(&one(1)), kept.server.upto);
        if is_older {
            kept.changes(&[(1, 5)]).await;
        }
        kept.asks("b", &one(1)).await;
        let sent: &[&str] = if is_older { &["asked", "ended", "asked"] } else { &["asked"] };
        assert_eq!(kept.sent(&one(1)).await, sent, "older: {is_older}");

        let now = std::mem::replace(&mut kept.server.upto, before - 1);
        kept.server.answers_asking(&first, are(&[(1, 1)])).await;
        kept.server.upto = now;
        assert_eq!(kept.hears(), [if is_older { "a: [1]" } else { "a and b: [1]" }]);
        kept.is_done().await;
        if is_older {
            // That every answer stands is not said of the one to come.
            kept.goes_on(now).await;
            kept.is_done().await;
            assert_eq!(kept.upto().await, Some(before), "the list goes on once its questions are answered");
            kept.server.answers(&one(1), are(&[(1, 5)])).await;
            assert_eq!(kept.hears(), ["a and b: [1]"]);
            kept.is_done().await;
        }
        assert_eq!(kept.upto().await, Some(now));
    }
}

/// A screen asks a question, and a refresh answers it before the first
/// answer comes. That one is the older of the two, and is told to nobody. So
/// a host that asks the same by then does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_a_refresh_answered_on_a_screen_is_asked_anew_for_the_host() {
    let mut kept = Kept::new().await;
    let _shown = kept.reactor.subscribe(one(1)).await;
    assert!(kept.server.restates(&one(1), &are(&[(1, 5)])).await);
    assert!(kept.hears().is_empty(), "the host does not ask it");
    kept.asks("note 1", &one(1)).await;
    assert_eq!(kept.sent(&one(1)).await, ["asked", "ended", "asked"]);
    kept.server.answers(&one(1), are(&[(1, 5)])).await;
    assert_eq!(kept.hears(), ["note 1: [1]"]);
}

/// Over a new connection each question goes out once, whoever asked it and
/// however often before, and the server's numbers are its own. So its first
/// answer there is told to all who asked it by then, and what the host was
/// told over the last connection does not say how old that answer can be.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_connection_counts_its_askings_and_its_answers_anew() {
    let mut kept = Kept::new().await;
    kept.asks("a", &one(1)).await;
    kept.changes(&[(1, 5)]).await;
    kept.asks("b", &one(1)).await;
    assert_eq!(kept.sent(&one(1)).await, ["asked", "ended", "asked"]);

    kept.server.opens_a_session().await;
    kept.server.upto = 0;
    let first = kept.server.asking(&one(1));
    kept.server.answers(&since(1), are(&[(1, 6)])).await;
    kept.hears();
    kept.asks("c", &one(1)).await;
    assert_eq!(kept.sent(&one(1)).await[3..], ["asked", "ended", "asked"], "the first answer can be from before that");
    kept.server.answers_asking(&first, are(&[(1, 5)])).await;
    assert_eq!(kept.hears(), ["a and b: [1]"]);
    kept.server.answers(&one(1), are(&[(1, 6)])).await;
    assert_eq!(kept.hears(), ["a and b and c: [1]"]);
}

/// A question that may yet be answered is asked again by itself. One that
/// the server will not answer is asked no more, over no session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_is_told_what_the_server_does_not_answer() {
    let mut kept = Kept::new().await;
    kept.server.options = ClientOptions::default().with_retry(Duration::from_millis(5), Duration::from_millis(5));
    kept.asks("note 1", &one(1)).await;
    kept.server.fails(&one(1), "operation-timed-out", 500).await;
    assert_eq!(kept.hears(), ["note 1 failed, asked again"]);
    kept.server.is_asked().await;
    kept.server.answers(&one(1), are(&[(1, 1)])).await;
    assert_eq!(kept.hears(), ["note 1: [1]"]);

    kept.asks("note 2", &one(2)).await;
    kept.server.fails(&one(2), "validation-failed", 400).await;
    assert_eq!(kept.hears(), ["note 2 failed, let go of"]);
    kept.server.opens_a_session().await;
    assert_eq!(kept.sent(&one(2)).await, ["asked"]);
    assert_eq!(kept.sent(&one(1)).await.last(), Some(&"asked"));
}

/// The server gave up on a refresh of a question. What that was to bring is
/// asked for again, and until it comes the list holds no more than it did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_does_not_go_on_past_what_the_server_gave_up_on() {
    let mut kept = Kept::new().await;
    let before = kept.upto().await;
    kept.server.gives_up(&[&since(1), &list()]).await;
    assert_eq!(kept.sent(&since(1)).await, ["asked", "ended", "asked"]);
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "nobody waits for an answer to the list");
    kept.goes_on(20).await;
    assert_eq!(kept.upto().await, before);
    kept.server.answers(&since(1), are(&[])).await;
    assert_eq!(kept.hears(), ["changes: []"]);
    kept.is_done().await;
    assert_eq!(kept.upto().await, Some(21));
}

// ---------------------------------------------------------------------------
// Two words about one row
// ---------------------------------------------------------------------------

/// The rows that stayed out, by their numbers.
fn left_out(join: &Join) -> Vec<u32> {
    let mut rows: Vec<u32> = join.left_out.keys().map(|id| number_of(id)).collect();
    rows.sort();
    rows
}

/// Note 1 is changed at time 6, and a screen of my notes hears of it first.
/// What the list is told of it next was worked out before that. Its number
/// does not say so: it is what an answer holds at least. The note would go
/// back to what it was, until the server's next word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_word_that_another_answer_contradicts_stays_out() {
    let mut kept = Kept::new().await;
    kept.server.opens(&mine(), are(&[(1, 6), (4, 6)])).await;
    let said = kept.changes(&[(1, 5), (3, 5), (4, 5)]).await;
    let join = kept.takes(&said, &[1, 3], &HashMap::new()).await;
    assert_eq!((join.joined, left_out(&join)), (Joined::Here, vec![1]), "the others join, and note 4 is not asked of");
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1", "3 at 5"]);
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 6")));
}

/// Every change of a row moves its stamp, so the later stamp is the newer
/// word. Of two with one stamp nothing says which, unless they say the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_words_the_one_with_the_later_stamp_is_newer() {
    let text = |at: i64, text: &str| says(&note(1), vec![("notes/at", json!(at)), ("notes/text", json!(text))]);
    for (elsewhere, stays_out) in [((4, "another"), false), ((5, "1 at 5"), false), ((5, "another"), true)] {
        let mut kept = Kept::new().await;
        kept.server.opens(&mine(), answer(vec![text(elsewhere.0, elsewhere.1)], None)).await;
        let said = kept.changes(&[(1, 5)]).await;
        let join = kept.takes(&said, &[1], &HashMap::new()).await;
        assert_eq!(!join.left_out.is_empty(), stays_out, "beside {elsewhere:?}");
    }
}

/// A device whose clock is behind changes a row, and gives it an earlier
/// stamp than it had. A list's answers come in their order, so what it held
/// of the row is older than its next word, whoever says the same as it did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_list_held_is_not_held_against_its_next_word() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 9)]).await;
    kept.joins(&said, &[1], &[]).await;
    kept.server.opens(&mine(), are(&[(1, 9)])).await;
    let said = kept.changes(&[(1, 5)]).await;
    assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::Here);
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 1"]);
}

/// An answer that has gone further than the word is newer by its number. The
/// device shows the row as it says. The list takes its word all the same: it
/// is still told of what came after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_word_is_not_held_against_an_answer_that_has_gone_further() {
    let mut kept = Kept::new().await;
    kept.asks("more", &since(3)).await;
    kept.server.upto = 8;
    kept.server.opens(&mine(), are(&[(1, 6)])).await;
    kept.server.upto = 4;
    kept.server.answers(&since(3), are(&[(1, 5)])).await;
    let said = kept.said();
    assert_eq!(said.processed_tx_id(), Some(5));
    assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::Here);
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 1"]);
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 6")));
}

/// A row that stayed out is asked for by its id. That was worked out after
/// the other answer had come, so it joins as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_was_asked_for_since_joins() {
    let mut kept = Kept::new().await;
    kept.server.opens(&mine(), are(&[(1, 6)])).await;
    let said = kept.changes(&[(1, 5)]).await;
    let Join { left_out: decided, .. } = kept.takes(&said, &[1], &HashMap::new()).await;
    assert_eq!(decided.keys().collect::<Vec<_>>(), [&note(1)]);

    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), are(&[(1, 5)])).await;
    let said = kept.said();
    let join = kept.takes(&said, &[1], &decided).await;
    assert_eq!((join.joined, left_out(&join)), (Joined::Here, vec![]));
    assert_eq!(texts(&kept.shown), ["1 at 5", "2 at 1"]);
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 5")));
}

/// Something else was said of it while it was asked for. It is not known
/// which of the two is newer, so it is asked for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_was_asked_for_stays_out_when_another_answer_changed_since() {
    let mut kept = Kept::new().await;
    kept.server.opens(&mine(), are(&[(1, 6)])).await;
    let said = kept.changes(&[(1, 5)]).await;
    let Join { left_out: decided, .. } = kept.takes(&said, &[1], &HashMap::new()).await;

    kept.asks("note 1", &one(1)).await;
    kept.server.restates(&mine(), &are(&[(1, 8)])).await;
    kept.server.answers(&one(1), are(&[(1, 5)])).await;
    let said = kept.said();
    let join = kept.takes(&said, &[1], &decided).await;
    assert_eq!((join.joined, left_out(&join)), (Joined::NothingNew, vec![1]));
    assert_ne!(join.left_out, decided, "it goes by what is said now");
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1"]);
    let join = kept.takes(&said, &[1], &join.left_out).await;
    assert_eq!((join.joined, left_out(&join)), (Joined::Here, vec![]));
}

/// A field that holds many values has no newer or older one: a value is
/// there or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fields_of_many_values_do_not_contradict() {
    let mut kept = Kept::new().await;
    let boards = json!({"boards": {"pins": {}}});
    let pins = |pinned: &[u32]| {
        let pinned = pinned.iter().map(|n| ("boards/pins", json!(note(*n))));
        let board = says(&board(1), [("boards/name", json!("a"))].into_iter().chain(pinned).collect());
        answer(vec![board], None)
    };
    kept.reactor.follow(boards.clone(), "name", false).await;
    kept.server.answers(&boards, pins(&[1])).await;
    let shown_too = json!({"boards": {"$": {"where": {"name": "a"}}, "pins": {}}});
    kept.server.opens(&shown_too, pins(&[2])).await;
    let changes = json!({"boards": {"$": {"where": {"name": {"$gte": "a"}}}, "pins": {}}});
    let list = query_hash(&boards);
    kept.reactor.ask_beside(&list, "changes", changes.clone()).await;
    kept.server.answers(&changes, pins(&[3])).await;
    let said = kept.said();
    assert_eq!(kept.joins_to(&list, &said, &[board(1)], &[], vec![]).await, Joined::Here);
}

/// A long answer is computed with the reactor free to go on, and nobody can
/// say meanwhile what it holds. A join waits for the list's own, and for any
/// other that may say something else of a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_waits_for_the_answers_that_are_being_computed() {
    for computed in [list(), mine()] {
        let mut kept = Kept::new().await;
        kept.server.opens(&mine(), are(&[(1, 6)])).await;
        let said = kept.changes(&[(1, 5), (3, 5)]).await;
        let state = &kept.reactor.state;
        let lent = Reactor::lend_queries(&mut *state.write().await, &[query_hash(&computed)]);
        assert_eq!(lent.len(), 1, "{computed} is out");
        let decided = HashMap::new();
        let (join, ()) = tokio::join!(kept.takes(&said, &[1, 3], &decided), Reactor::finish_lent(state, lent));
        assert_eq!((join.joined, left_out(&join)), (Joined::Here, vec![1]), "while {computed} was out");
    }
}

/// Note 1 as another device left it that was slow to send: it is told as it is
/// now, under an earlier stamp than it had.
fn as_a_slow_device_left_it() -> Value {
    are(&[(1, 3)])
}

/// A device that was slow to send changes note 1. The list hears of that
/// first, by an answer that knows more than its number says. A screen is told
/// of the note as it was before, and then that the note is not in its list any
/// more. What it was told last stays here, and the server has nothing more to
/// say to the list. So the list's host hears of the note, and asks for it.
///
/// It is so whether that screen is told whole answers, or its list is kept as
/// this one is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_hears_of_a_row_that_another_query_left_behind_otherwise() {
    for is_kept_too in [false, true] {
        let mut kept = Kept::new().await;
        let of_mine = query_hash(&mine());
        if is_kept_too {
            kept.reactor.follow(mine(), "at", false).await;
            kept.server.answers(&mine(), are(&[(1, 1)])).await;
            kept.reactor.ask_beside(&of_mine, "changes of mine", since(2)).await;
            kept.server.answers(&since(2), are(&[])).await;
            kept.reactor.stand_by(&of_mine).await;
            kept.reactor.is_current(&of_mine, 1).await;
            kept.is_done().await;
        }
        kept.server.upto = 9;
        assert!(kept.server.restates(&since(1), &as_a_slow_device_left_it()).await);
        let said = kept.said();
        kept.joins(&said, &[1], &[]).await;
        kept.is_done().await;
        assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 3")));

        kept.server.upto = 9;
        if is_kept_too {
            assert!(kept.server.restates(&since(2), &are(&[(1, 4)])).await);
            let said = kept.said();
            assert_eq!(kept.joins_to(&of_mine, &said, &[note(1)], &[], vec![]).await, Joined::Here);
            kept.is_done().await;
            assert!(kept.server.restates(&since(2), &are(&[])).await);
            let said = kept.said();
            assert_eq!(kept.joins_to(&of_mine, &said, &[], &[note(1)], vec![]).await, Joined::Here);
            kept.is_done().await;
        } else {
            kept.server.opens(&mine(), are(&[(1, 4)])).await;
            assert_eq!(kept.hears(), Vec::<String>::new(), "it may have to say more");
            assert!(kept.server.restates(&mine(), &are(&[])).await);
        }
        let stands = Some(json!("1 at 4"));
        assert_eq!(kept.text_elsewhere(1).await, stands, "nobody else says how it is, kept too: {is_kept_too}");
        let words = kept.looks();
        assert_eq!(words.iter().map(brief).collect::<Vec<_>>(), ["the list has [1] otherwise"], "{is_kept_too}");
        let Some(ListWord::Overruled { rows: decided, .. }) = words.into_iter().next() else { unreachable!() };

        kept.asks("note 1", &one(1)).await;
        kept.server.answers(&one(1), as_a_slow_device_left_it()).await;
        let said = kept.said();
        let join = kept.takes(&said, &[1], &decided).await;
        assert_eq!((join.joined, left_out(&join)), (Joined::NothingNew, vec![]));
        assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 3")), "kept too: {is_kept_too}");
        kept.is_done().await;
        assert_eq!(kept.hears(), Vec::<String>::new(), "it is said once");
    }
}

/// Two lists are kept so, and each has a note otherwise than the query that
/// lets go of it. The host asks for the note once, and what the server says
/// goes over all of them: the word that the first list heard says what the
/// second has of it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_was_left_behind_is_asked_for_once_though_two_lists_have_it() {
    let mut kept = Kept::new().await;
    let of_mine = query_hash(&mine());
    kept.reactor.follow(mine(), "at", false).await;
    kept.server.answers(&mine(), are(&[(1, 1)])).await;
    kept.reactor.ask_beside(&of_mine, "changes of mine", since(2)).await;
    kept.server.answers(&since(2), are(&[])).await;
    kept.reactor.stand_by(&of_mine).await;
    kept.reactor.is_current(&of_mine, 1).await;
    kept.is_done().await;

    kept.server.upto = 9;
    assert!(kept.server.restates(&since(1), &as_a_slow_device_left_it()).await);
    let said = kept.said();
    kept.joins(&said, &[1], &[]).await;
    kept.is_done().await;
    kept.server.upto = 9;
    assert!(kept.server.restates(&since(2), &are(&[(1, 5)])).await);
    let said = kept.said();
    assert_eq!(kept.joins_to(&of_mine, &said, &[note(1)], &[], vec![]).await, Joined::Here);
    kept.is_done().await;
    kept.server.upto = 9;
    kept.server.opens(&since(3), are(&[(1, 4)])).await;
    assert!(kept.server.restates(&since(3), &are(&[])).await);

    let decided: HashMap<String, HashMap<String, i64>> = kept
        .looks()
        .into_iter()
        .map(|word| match word {
            ListWord::Overruled { list, rows } => (list, rows),
            other => unreachable!("{}", brief(&other)),
        })
        .collect();
    assert_eq!(decided.len(), 2, "each of them has it otherwise");
    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), as_a_slow_device_left_it()).await;
    let said = kept.said();
    let join = kept.takes(&said, &[1], &decided[&notes()]).await;
    assert_eq!((join.joined, left_out(&join)), (Joined::NothingNew, vec![]));
    let change = ListChange { rows: vec![note(1)], decided: decided[&of_mine].clone(), ..ListChange::default() };
    assert_eq!(kept.changes_to(&of_mine, &said, change, vec![]).await, Joined::Here);
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 3")));
    kept.is_done().await;
    assert_eq!(kept.hears(), Vec::<String>::new());
}

/// The host hears nothing of a row that a query lets go of when there is
/// nothing to ask: both were told the same of it, the list was told of it as
/// late as the query let it go, another open answer says how it is, or it is
/// no row of the list's table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_hears_nothing_of_a_row_whose_word_is_settled() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Because {
        BothSayTheSame,
        TheListWasToldAsLate,
        AnotherAnswerSaysIt,
    }
    use Because::*;
    for because in [BothSayTheSame, TheListWasToldAsLate, AnotherAnswerSaysIt] {
        let mut kept = Kept::new().await;
        kept.server.upto = if because == TheListWasToldAsLate { 10 } else { 9 };
        let its = if because == BothSayTheSame { are(&[(1, 4)]) } else { as_a_slow_device_left_it() };
        assert!(kept.server.restates(&since(1), &its).await);
        let said = kept.said();
        kept.joins(&said, &[1], &[]).await;
        kept.is_done().await;
        kept.server.upto = 9;
        kept.server.opens(&mine(), are(&[(1, 4)])).await;
        if because == AnotherAnswerSaysIt {
            kept.server.upto = 9;
            kept.server.opens(&one(1), are(&[(1, 4)])).await;
        }
        kept.server.upto = 10;
        assert!(kept.server.restates(&mine(), &are(&[])).await);
        assert_eq!(kept.hears(), Vec::<String>::new(), "{because:?}");
    }

    // Board 1 goes from a screen that shows it with another name than the
    // list's note does.
    let mut server = Server::new().await;
    server.opens_a_session().await;
    let mut kept = Kept::opens_list(server, with_boards(), false).await;
    let with_a_board = |name: &str| answer(vec![on(1, 1, 1), named(1, name)], None);
    kept.server.answers(&with_boards(), with_a_board("one")).await;
    let list = query_hash(&with_boards());
    kept.reactor.ask_beside(&list, "changes", since(1)).await;
    kept.server.answers(&since(1), are(&[])).await;
    kept.reactor.stand_by(&list).await;
    kept.reactor.is_current(&list, 1).await;
    kept.is_done().await;
    kept.server.opens(&board_1(), answer(vec![named(1, "another")], None)).await;
    assert!(kept.server.restates(&board_1(), &are(&[])).await);
    assert_eq!(kept.hears(), Vec::<String>::new(), "a board has no stamp");
}

/// Another device deletes note 1 and makes it again, the same in every word.
/// The list's host asks for the note and joins it. All that is new is when the
/// server took it, and a list that names no order has it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_is_joined_as_it_was_stands_where_the_server_took_it() {
    let mut kept = Kept::new().await;
    assert_eq!(kept.server.device.as_they_were_taken().await, [1, 2]);
    let mut anew = says(&note(1), vec![("notes/at", json!(1)), ("notes/text", json!("1 at 1"))]);
    for fact in &mut anew {
        fact[3] = json!(9);
    }
    kept.asks("note 1", &one(1)).await;
    kept.server.answers(&one(1), answer(vec![anew], None)).await;
    let said = kept.said();
    assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::Here);
    assert_eq!(kept.server.device.as_they_were_taken().await, [2, 1]);
}

// ---------------------------------------------------------------------------
// How old a list's word about a row is
// ---------------------------------------------------------------------------

/// Another text of note 1, under the stamp that it had.
fn reworded() -> Value {
    answer(vec![says(&note(1), vec![("notes/at", json!(1)), ("notes/text", json!("reworded"))])], None)
}

/// A list goes on with every frame, by the answers to its host's questions.
/// Those tell nothing of a change that left the stamp alone, and the list has
/// of the note what it had. That is as old as the answer it came with. It is
/// not said over what a screen was told since, however late that came, nor
/// when the screen lets go of the note or closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_list_has_of_a_row_is_as_old_as_the_answer_it_came_with() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Screen {
        Closes,
        LetsGoOfTheNote,
        IsToldLate,
        IsToldLateWhileTheListIsAskedFor,
    }
    use Screen::*;
    let mut went_back = Vec::new();
    for screen in [Closes, LetsGoOfTheNote, IsToldLate, IsToldLateWhileTheListIsAskedFor] {
        let mut kept = Kept::new().await;
        if matches!(screen, IsToldLate | IsToldLateWhileTheListIsAskedFor) {
            kept.goes_on(20).await;
            kept.server.upto = 14;
        }
        if screen == IsToldLateWhileTheListIsAskedFor {
            kept.reactor.ask_whole(&notes()).await;
        }
        kept.server.opens(&mine(), reworded()).await;
        match screen {
            Closes => kept.server.closes(&mine()).await,
            LetsGoOfTheNote => assert!(kept.server.restates(&mine(), &are(&[])).await),
            IsToldLate | IsToldLateWhileTheListIsAskedFor => {}
        }
        for upto in [30, 40, 50] {
            let text = kept.text_elsewhere(1).await;
            if text != Some(json!("reworded")) {
                went_back.push((screen, upto, text));
            }
            kept.goes_on(upto).await;
        }
    }
    assert!(went_back.is_empty(), "{went_back:?}");
}

/// What comes late is older than what the list was joined since. It is older
/// than what the list was answered before its host kept it, too: the server
/// told it each change until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_is_not_said_over_what_a_list_has_since() {
    let mut kept = Kept::new().await;
    kept.server.upto = 17;
    let said = kept.changes(&[(1, 9)]).await;
    kept.joins(&said, &[1], &[]).await;
    kept.server.upto = 14;
    kept.server.opens(&mine(), are(&[(1, 5)])).await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 9")), "it was joined as of 18");

    let mut server = Server::new().await;
    server.opens_a_session().await;
    let mut kept = Kept::opens(server, false).await;
    kept.server.answers(&list(), are(&[(1, 1), (2, 1)])).await;
    kept.is_done().await;
    kept.goes_on(12).await;
    kept.asks("changes", &since(1)).await;
    kept.is_current(1).await;
    kept.server.upto = 7;
    kept.server.opens(&mine(), are(&[(1, 0)])).await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 1")), "it stood until 12");
}

/// Note 1 was reworded, and is again as it was. Its host asks for it by its
/// id, and is told what the list has. That is newer than what others show of
/// it, so it is said to them, and it is newer than what comes late. So it goes
/// the second time too, when the disk has the list just as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_joins_as_the_list_has_it_is_said_to_the_others() {
    let mut kept = Kept::new().await;
    for (reworded_at, by_this_device) in [(10, false), (30, false), (50, true), (70, true)] {
        if by_this_device {
            kept.server.device.writes(json!([["add-triple", note(1), "notes/text", "reworded"]])).await;
            kept.server.device.takes(Some(reworded_at)).await;
            assert_eq!(kept.hears(), ["saved 1"]);
        } else {
            kept.server.upto = reworded_at - 1;
            kept.server.opens(&mine(), reworded()).await;
            kept.server.closes(&mine()).await;
        }
        kept.asks("note 1", &one(1)).await;
        kept.is_done().await;
        kept.goes_on(reworded_at + 10).await;
        let when = |then: &str| format!("reworded as {reworded_at}, by this device: {by_this_device}, {then}");
        assert_eq!(kept.text_elsewhere(1).await, Some(json!("reworded")), "{}", when("before it is answered"));

        kept.server.answers(&one(1), are(&[(1, 1)])).await;
        let said = kept.said();
        kept.server.device.told().await;
        assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::NothingNew);
        assert_eq!(kept.server.device.told().await, Some(vec![1]), "{}", when("who shows it reads it again"));
        assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 1")), "{}", when("it joined"));
        kept.is_done().await;
        kept.server.upto = reworded_at + 4;
        kept.server.opens(&mine(), reworded()).await;
        assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 1")), "{}", when("an answer came late"));
        kept.server.closes(&mine()).await;
        kept.reactor.let_go("note 1").await;
    }
}

/// Two lists hold note 1, and each is joined what changed for itself. What
/// one of them has still is older than what the other was joined, and it is
/// no newer answer than the next word for that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_one_list_has_is_not_said_over_what_another_was_joined() {
    let mut kept = Kept::new().await;
    let of_mine = query_hash(&mine());
    kept.reactor.follow(mine(), "at", false).await;
    kept.server.answers(&mine(), are(&[(1, 1)])).await;
    kept.reactor.ask_beside(&of_mine, "changes of mine", since(2)).await;
    kept.server.answers(&since(2), are(&[])).await;
    kept.reactor.stand_by(&of_mine).await;
    kept.reactor.is_current(&of_mine, 1).await;
    kept.is_done().await;

    let said = kept.changes(&[(1, 5)]).await;
    kept.joins(&said, &[1], &[]).await;
    kept.is_done().await;
    kept.server.opens(&one(1), are(&[(1, 5)])).await;
    kept.server.closes(&one(1)).await;
    kept.goes_on(20).await;
    let text = kept.text_elsewhere(1).await;

    // Now the other is joined a change, as of 21. What the first is told next
    // holds everything up to 25, and was worked out before that change.
    assert!(kept.server.restates(&since(2), &are(&[(1, 8)])).await);
    let said = kept.said();
    kept.joins_to(&of_mine, &said, &[note(1)], &[], vec![]).await;
    kept.is_done().await;
    kept.asks("more", &since(3)).await;
    kept.goes_on(30).await;
    kept.server.upto = 24;
    kept.server.answers(&since(3), are(&[(1, 5)])).await;
    let said = kept.said();
    let join = kept.takes(&said, &[1], &HashMap::new()).await;
    assert_eq!((text, left_out(&join)), (Some(json!("1 at 5")), vec![1]));
}

/// The server answers a list whole, and tells it each change from then on.
/// What it has is as new as the last frame again. When it stands by once more
/// it has what the last whole answer brought, which is as old as that says:
/// it can have come late, too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_is_answered_whole_goes_on_with_every_frame_again() {
    let mut kept = Kept::new().await;
    kept.server.opens(&mine(), reworded()).await;
    kept.server.closes(&mine()).await;
    kept.reactor.ask_whole(&notes()).await;
    kept.server.answers(&list(), are(&[(1, 1), (2, 1)])).await;
    kept.is_done().await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 1")), "as the whole answer says");
    kept.goes_on(40).await;
    kept.server.upto = 34;
    kept.server.opens(&mine(), reworded()).await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("1 at 1")), "it stands until 40");

    let mut kept = Kept::new().await;
    kept.goes_on(20).await;
    kept.reactor.ask_whole(&notes()).await;
    kept.server.upto = 17;
    kept.server.answers(&list(), are(&[(1, 1), (2, 1)])).await;
    kept.is_current(1).await;
    kept.is_done().await;
    kept.server.opens(&mine(), reworded()).await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("reworded")), "this is as of 19, and that as of 18");

    let mut kept = Kept::new().await;
    kept.goes_on(20).await;
    kept.server.opens(&mine(), reworded()).await;
    kept.reactor.ask_whole(&notes()).await;
    kept.server.upto = 17;
    kept.server.answers(&list(), are(&[(1, 1), (2, 1)])).await;
    kept.is_current(1).await;
    kept.is_done().await;
    kept.server.upto = 21;
    kept.server.opens(&one(1), reworded()).await;
    kept.server.closes(&one(1)).await;
    kept.goes_on(30).await;
    assert_eq!(kept.text_elsewhere(1).await, Some(json!("reworded")), "no frame said more of what is as of 18");
}

/// On disk a list is as of its last count. That says which rows are in it,
/// and nothing of what is in them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_list_has_at_a_launch_is_no_newer_than_its_last_whole_answer() {
    let dir = temp_dir("followed-how-old-at-a-launch");
    let path = dir.join("store.sqlite");
    let mut kept = Kept::on(Device::online(&path).await).await;
    kept.goes_on(20).await;
    kept.reactor.is_counted(&notes(), 20).await;
    let said = kept.changes(&[(3, 6)]).await;
    kept.joins(&said, &[3], &[]).await;
    kept.server.device.durable.close().await;

    let mut server = Server::of(Device::offline(&path).await);
    server.upto = 14;
    let mut kept = Kept::opens(server, true).await;
    assert_eq!(kept.upto().await, Some(20), "as of its count");
    kept.server.opens_a_session().await;
    kept.asks("changes", &since(6)).await;
    kept.server.opens(&mine(), reworded()).await;
    let at_first = kept.text_elsewhere(1).await;
    kept.server.closes(&mine()).await;
    kept.server.answers(&since(6), are(&[])).await;
    kept.is_current(1).await;
    kept.is_done().await;
    kept.goes_on(30).await;
    let after_a_frame = kept.text_elsewhere(1).await;
    assert_eq!([at_first, after_a_frame], [Some(json!("reworded")), Some(json!("reworded"))]);
    kept.server.device.durable.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// This device renames the board of a note. The list is of notes, so its host
/// is told of no save, and the list goes on past it. That the list has the
/// name from before is no word of somebody who wrote later: nobody else who
/// has the board is made to say it again either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_saved_of_a_row_beside_a_list_is_not_undone_by_what_the_list_has() {
    let mut kept = Kept::new().await;
    let list = query_hash(&with_boards());
    kept.reactor.follow(with_boards(), "at", false).await;
    kept.server.answers(&with_boards(), answer(vec![on(1, 1, 1), named(1, "old")], None)).await;
    kept.reactor.ask_beside(&list, "changes", since(2)).await;
    kept.server.answers(&since(2), are(&[])).await;
    kept.reactor.stand_by(&list).await;
    kept.reactor.is_current(&list, 1).await;
    kept.is_done().await;

    let which = json!({"boards": {"$": {"fields": ["id"]}}});
    kept.server.opens(&which, answer(vec![says(&board(1), vec![])], None)).await;

    kept.server.device.writes(json!([["add-triple", board(1), "boards/name", "mine"]])).await;
    kept.server.device.takes(Some(10)).await;
    assert!(kept.hears().is_empty(), "no list of boards is followed");
    kept.server.device.settles().await;
    assert!(!kept.server.device.sends(vec![], 20).await, "the store has nothing to do");
    assert_eq!(kept.upto_of(&list).await, Some(20));
    assert_eq!(kept.server.device.row(&board(1)).await["name"], [json!("mine")]);
}

// ---------------------------------------------------------------------------
// What is saved here
// ---------------------------------------------------------------------------

/// What this device saves is shown until the list has the row from the
/// server. The questions do not all speak of it: none did here, and the list
/// had gone past the save by their word before the server said it took it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_stays_on_the_screen_until_its_row_is_joined() {
    let mut kept = Kept::new().await;
    kept.saves().await;
    kept.goes_on(20).await;
    assert_eq!(kept.upto().await, Some(20));
    kept.server.device.takes(Some(10)).await;
    assert_eq!(kept.hears(), ["saved 1 at 7"]);
    kept.asks("what was saved", &one(1)).await;
    kept.is_done().await;
    kept.goes_on(30).await;
    assert_eq!(texts(&kept.shown), ["2 at 1", "mine"]);
    assert_eq!((kept.upto().await, kept.waiting().await), (Some(9), 1), "the list has to be looked at first");

    // Another device changed the row since.
    kept.server.answers(&one(1), are(&[(1, 8)])).await;
    let said = kept.said();
    kept.joins(&said, &[1], &[]).await;
    assert_eq!(texts(&kept.shown), ["2 at 1", "mine"], "the list has not gone on yet");
    kept.is_done().await;
    assert_eq!(texts(&kept.shown), ["1 at 8", "2 at 1"]);
    assert_eq!((kept.upto().await, kept.waiting().await), (Some(30), 0));
}

/// What a save leaves the fields of its rows with is told with it, for the
/// host to join when the server names a row as the save left it. A save says so
/// itself of a field that it gave its one value. It does not say what is in a
/// field that holds many, or that it merged an object into, or took a value
/// from; nor whom a link leads to that it gave by a value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_is_told_what_a_save_left_its_rows_with() {
    let mut kept = Kept::new().await;
    kept.reactor.follow(json!({"boards": {}}), "name", true).await;
    let steps = json!([
        ["add-triple", note(1), "notes/at", 6],
        ["add-triple", note(1), "notes/at", 7],
        ["add-triple", note(1), "notes/board", board(1)],
        ["add-triple", note(2), "notes/text", "taken back"],
        ["retract-triple", note(2), "notes/text", "taken back"],
        ["deep-merge-triple", note(2), "notes/at", 8],
        ["add-triple", note(3), "notes/owner", {"a": 1}],
        ["add-triple", note(3), "notes/text", {"a": 1}],
        ["deep-merge-triple", note(3), "notes/text", {"b": 2}],
        ["add-triple", note(4), "notes/at", 9],
        ["delete-entity", note(4), "notes"],
        ["add-triple", note(4), "notes/text", "made again"],
        ["add-triple", note(5), "notes/board", ["boards/name", "a board"]],
        ["add-triple", board(6), "boards/name", "a board"],
        ["add-triple", board(6), "boards/pins", note(1)],
    ]);
    kept.server.device.writes(steps).await;
    kept.server.device.takes(Some(10)).await;
    let words = kept.looks();
    let [ListWord::Saved { rows, taken: Some(10), said }] = &words[..] else { panic!("{words:?}") };
    assert_eq!((rows.len(), said.processed_tx_id()), (6, Some(10)));
    let its_board = format!("1: notes/board {}", json!(board(1)));
    let left = [
        "1: notes/at 7",
        &its_board,
        "2: notes/at 8",
        "3: notes/owner {\"a\":1}",
        "4: notes/text \"made again\"",
        "6: boards/name \"a board\"",
    ];
    assert_eq!(facts(said), left);
}

/// Where a note stands and which of two words is the newer can go by when it
/// was written. What a save says is as old as the save, not as its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_save_says_is_as_old_as_the_save() {
    let mut kept = Kept::new().await;
    let steps = json!([["add-triple", note(1), "notes/text", "mine"]]);
    let made = kept.reactor.enqueue_named_as("a save".into(), steps, None, Some(5_000)).await;
    made.expect("a write that waits");
    kept.server.device.takes(Some(10)).await;
    let words = kept.looks();
    let [ListWord::Saved { said, .. }] = &words[..] else { panic!("{words:?}") };
    let times = said.entities().iter().flat_map(|(_, facts)| facts.iter().map(|fact| fact.time)).collect::<Vec<i64>>();
    assert_eq!(times, [5_000]);
}

/// A save can find a row by a value. It is not known here which that is, so
/// it may be any: nothing is said of what the save left in a field.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_that_finds_a_row_by_a_value_says_nothing_of_any() {
    let mut kept = Kept::new().await;
    let by_its_owner = json!([
        ["add-triple", note(1), "notes/at", 7],
        ["add-triple", ["notes/owner", "me"], "notes/at", 8],
    ]);
    kept.server.device.writes(by_its_owner).await;
    kept.server.device.takes(Some(10)).await;
    let words = kept.looks();
    let [ListWord::Saved { rows, said, .. }] = &words[..] else { panic!("{words:?}") };
    assert_eq!((rows.len(), facts(said)), (1, vec![]));
}

/// The rows of a save that lists may show, each with the stamp the save gave
/// it last, written or merged. A row that was deleted has none, nor has one
/// whose stamp was taken away or left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_is_told_which_rows_were_saved() {
    let mut kept = Kept::new().await;
    let steps = json!([
        ["add-triple", note(1), "notes/at", 6],
        ["add-triple", note(1), "notes/at", 7],
        ["add-triple", note(2), "notes/text", "without its stamp"],
        ["delete-entity", note(3), "notes"],
        ["add-triple", note(4), "notes/at", 8],
        ["delete-entity", note(4), "notes"],
        ["delete-entity", note(5), "notes"],
        ["add-triple", note(5), "notes/at", 9],
        ["add-triple", board(6), "boards/name", "no list of boards is followed"],
        ["add-triple", note(7), "notes/at", 6],
        ["deep-merge-triple", note(7), "notes/at", 10],
        ["retract-triple", note(8), "notes/at", 3],
    ]);
    kept.server.device.writes(steps).await;
    assert!(kept.hears().is_empty(), "the server has yet to take it");
    kept.server.device.takes(Some(10)).await;
    assert_eq!(kept.hears(), ["saved 1 at 7, 2, 3, 4, 5 at 9, 7 at 10, 8"]);
}

// ---------------------------------------------------------------------------
// What is shown beside a list
// ---------------------------------------------------------------------------

/// The host keeps my notes that say "now". Its list was answered whole, with
/// note 1, and a screen of my notes showed that note 2 says "later".
async fn of_my_notes_now() -> Kept {
    let mut server = Server::new().await;
    server.opens_a_session().await;
    server.opens(&mine(), say(&[(1, ME, "now"), (2, ME, "later")])).await;
    let mut kept = Kept::opens_list(server, now(), false).await;
    kept.server.answers(&now(), mine_say_now(&[1])).await;
    kept.is_done().await;
    kept
}

/// The same, and the list stands by as of 20. Another device had note 2 say
/// "now" meanwhile. A screen was told, which has closed, and the list was not.
/// Nobody has counted it since.
async fn with_a_note_beside_them() -> Kept {
    let (mut kept, hash) = (of_my_notes_now().await, query_hash(&now()));
    kept.server.restates(&mine(), &say(&[(1, ME, "now"), (2, ME, "now")])).await;
    kept.server.closes(&mine()).await;
    kept.stands_by_as_of(&hash, 20).await;
    kept
}

/// Note 2 comes to say "now", and the screen is told. The list's own question
/// would never be, nor one of the host's when the note kept its stamp. So a
/// frame that brings nothing for the list is no word on it, however far the
/// server had got. The host's count is one: it says which rows the server's
/// list has. What it did not join by then is none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_beside_a_list_goes_when_the_lists_count_has_passed_it() {
    for (is_joined, shown) in [(true, &[1, 2][..]), (false, &[1][..])] {
        let mut kept = of_my_notes_now().await;
        let (list, hash) = (list_of_now(), query_hash(&now()));
        kept.server.device.lists(&list, &now(), &[1], "at first").await;
        kept.server.restates(&mine(), &say(&[(1, ME, "now"), (2, ME, "now")])).await;
        kept.server.closes(&mine()).await;
        kept.reactor.ask_beside(&hash, "changes", since(1)).await;
        // By now another device may have given it away.
        let owner = if is_joined { ME } else { THEM };
        kept.server.answers(&since(1), say(&[(2, owner, "now")])).await;
        let said = kept.said();
        kept.server.refreshes(vec![]).await;
        kept.server.device.lists(&list, &now(), &[1, 2], "it is asked for whole").await;

        kept.reactor.stand_by(&hash).await;
        kept.server.device.lists(&list, &now(), &[1, 2], "it stands by").await;
        if is_joined {
            kept.joins_to(&hash, &said, &[note(2)], &[], vec![]).await;
        }
        kept.reactor.is_current(&hash, 1).await;
        kept.is_done().await;
        kept.goes_on(20).await;
        assert_eq!(kept.upto_of(&hash).await, Some(20), "it holds what its question was answered up to");
        kept.server.device.lists(&list, &now(), &[1, 2], "nobody has counted it since").await;
        kept.server.device.told().await;
        kept.reactor.is_counted(&hash, said.processed_tx_id().expect("a number")).await;
        let told: &[u32] = if is_joined { &[] } else { &[2] };
        assert_eq!(kept.server.device.told().await.as_deref(), Some(told), "joined: {is_joined}");
        kept.server.device.lists(&list, &now(), shown, "its count has passed it").await;
    }
}

/// The list had come to 20. The next session's server is behind that, and
/// answers it whole as of 12. From then on its numbers count: note 2, whose
/// text is gone as of 14, is shown until the list's questions stand as of 15.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_goes_on_by_the_numbers_of_the_server_that_answered_it() {
    let without_a_text = |n: u32| says(&note(n), vec![("notes/owner", json!(ME)), ("notes/at", json!(n))]);
    let question = by_their_place(json!({"and": [{"owner": ME}, {"text": {"$isNull": true}}]}));
    let (hash, no_text) = (query_hash(&question), Pred::Null { attr: "notes/text".to_string(), one: true });
    let list = listing(&question, my_notes(), Some(no_text));
    let mut server = Server::new().await;
    server.opens_a_session().await;
    server.opens(&mine(), say(&[(2, ME, "a text")])).await;
    server.closes(&mine()).await;
    let mut kept = Kept::opens_list(server, question.clone(), false).await;
    kept.server.answers(&question, answer(vec![without_a_text(1)], None)).await;
    kept.is_done().await;
    kept.stands_by_as_of(&hash, 20).await;
    assert_eq!(kept.upto_of(&hash).await, Some(20));

    kept.server.upto = 10;
    kept.last_heard().await;
    kept.server.answers(&since(1), answer(vec![], None)).await;
    kept.reactor.ask_whole(&hash).await;
    kept.server.answers(&question, answer(vec![without_a_text(1)], None)).await;
    kept.is_done().await;
    kept.reactor.stand_by(&hash).await;
    kept.reactor.is_current(&hash, 2).await;
    kept.is_done().await;
    kept.server.upto = 13;
    kept.server.opens(&one(2), answer(vec![without_a_text(2)], None)).await;
    kept.server.closes(&one(2)).await;
    kept.server.device.lists(&list, &question, &[1, 2], "nobody said more of it").await;

    kept.goes_on(15).await;
    kept.server.device.lists(&list, &question, &[1], "the server had it to tell, and did not").await;
}

/// The host counts its list, and there is more to come that it knew nothing of
/// then: it was told something and is at that still, a word waits to be told,
/// or the server has one of its questions to answer. A save of this device's
/// can lie in any of them. The count rules nothing out before that is over, and
/// does then, without being told again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_waits_for_all_that_is_still_to_come() {
    let changed_nothing = || answer(vec![], None);
    for still_to in ["look", "be told", "be answered"] {
        let mut kept = with_a_note_beside_them().await;
        let (list, hash) = (list_of_now(), query_hash(&now()));
        match still_to {
            "look" => assert!(kept.server.restates(&since(1), &changed_nothing()).await),
            "be told" => {
                let (text, _) = kept.server.asking(&since(1));
                let restated = json!([{"instaql-query": text, "instaql-result": changed_nothing(), "version": 2}]);
                let message = ServerMessage::RefreshOk {
                    computations: Some(restated),
                    attrs: None,
                    attrs_hash: None,
                    processed_tx_id: Some(21),
                    processed_isn: None,
                };
                let (session, socket) = (session_of(&kept.reactor).await, NativeTransport::never_connected());
                let frame = ServerFrame { client_event_id: None, message, came: SystemTime::now() };
                Reactor::handle_server_message(&session, &socket, true, frame).await;
            }
            _ => kept.reactor.ask_beside(&hash, "one more", one(5)).await,
        }
        kept.reactor.is_counted(&hash, 20).await;
        kept.server.device.lists(&list, &now(), &[1, 2], &format!("there is something to {still_to}")).await;
        if still_to == "be answered" {
            kept.server.answers(&one(5), changed_nothing()).await;
        }
        // It is told what waited, and then looks.
        kept.is_done().await;
        kept.is_done().await;
        kept.server.device.lists(&list, &now(), &[1], &format!("there was something to {still_to}")).await;
    }
}

/// A screen shows the list when a count that waited comes in force, and is
/// told. The host was at something that says nothing of the list: a save of
/// this device's, by which no list goes on, or an answer for another list,
/// which goes on by it. Meanwhile a second screen opened the list, and that
/// changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_screen_is_told_when_a_count_that_waited_comes_in_force() {
    for another_goes_on in [false, true] {
        let mut kept = with_a_note_beside_them().await;
        let (list, hash) = (list_of_now(), query_hash(&now()));
        if another_goes_on {
            let boards = json!({"boards": {}});
            let renamed = json!({"boards": {"$": {"where": {"name": {"$gt": "a"}}}}});
            kept.reactor.follow(boards.clone(), "name", false).await;
            kept.server.answers(&boards, answer(vec![], None)).await;
            kept.reactor.ask_beside(&query_hash(&boards), "boards", renamed.clone()).await;
            kept.reactor.stand_by(&query_hash(&boards)).await;
            kept.reactor.is_current(&query_hash(&boards), 1).await;
            kept.is_done().await;
            kept.server.answers(&renamed, answer(vec![], None)).await;
        } else {
            kept.server.device.writes(json!([["add-triple", note(1), "notes/text", "now"]])).await;
            kept.server.device.takes(Some(21)).await;
        }
        kept.reactor.is_counted(&hash, 20).await;
        kept.reactor.follow(now(), "at", true).await;
        kept.server.device.lists(&list, &now(), &[1, 2], "its host has something to look at").await;
        kept.server.device.told().await;
        kept.is_done().await;
        assert_eq!(kept.server.device.told().await, Some(vec![2]), "another list goes on: {another_goes_on}");
        kept.server.device.lists(&list, &now(), &[1], "its host has looked").await;
    }
}

/// My notes whose board has no name. That of note 2 lost its name, as a screen
/// was told as of 21, and has another by 22. The host has the list's names as
/// of 22 and counts it by them, while what changed is answered up to 20 alone.
/// Nothing says since when a row lacks a field: that goes by the count too,
/// when it is the later number.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_goes_when_the_count_has_passed_what_its_board_lacks() {
    let has_none = json!({"$isNull": true});
    let question = by_their_place(json!({"and": [{"owner": ME}, {"board.name": has_none}]}));
    let (list, hash) = (listing(&question, my_notes(), None), query_hash(&question));
    let at_first = vec![
        says(&note(2), vec![("notes/owner", json!(ME)), ("notes/at", json!(2)), ("notes/board", json!(board(8)))]),
        says(&board(8), vec![("boards/name", json!("first"))]),
    ];
    let mut server = Server::new().await;
    server.opens_a_session().await;
    server.opens(&with_boards(), answer(at_first, None)).await;
    server.closes(&with_boards()).await;
    let mut kept = Kept::opens_list(server, question.clone(), false).await;
    kept.server.answers(&question, answer(vec![], None)).await;
    kept.stands_by_as_of(&hash, 20).await;
    kept.server.device.lists(&list, &question, &[], "its board has a name").await;
    let boards = json!({"boards": {}});
    kept.server.opens(&boards, answer(vec![says(&board(8), vec![])], None)).await;
    kept.server.closes(&boards).await;
    kept.server.device.lists(&list, &question, &[2], "its board has none").await;

    let names = json!({"notes": {"$": {"where": {"board.name": has_none}, "fields": ["at"]}}});
    kept.reactor.ask_beside(&hash, "names", names.clone()).await;
    kept.server.answers(&names, answer(vec![], None)).await;
    kept.is_done().await;
    assert_eq!((kept.upto_of(&hash).await, kept.server.upto), (Some(20), 22));
    kept.server.device.lists(&list, &question, &[2], "nobody has counted the list").await;
    kept.server.device.told().await;
    kept.reactor.is_counted(&hash, 22).await;
    assert_eq!(kept.server.device.told().await, Some(vec![2]));
    kept.server.device.lists(&list, &question, &[], "its count has passed the board").await;
}

/// The host joins note 2, which the device knows of, and the disk refuses the
/// list that has it. The disk's copy of the list is an older one then, and
/// hides no row by the list's count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_that_the_disk_refused_hides_nothing_by_the_lists_count() {
    let mut kept = with_a_note_beside_them().await;
    let (list, hash) = (list_of_now(), query_hash(&now()));
    kept.server.device.disk_refuses(&hash).await;
    assert!(kept.server.restates(&since(1), &say(&[(2, ME, "now")])).await);
    let said = kept.said();
    assert_eq!(kept.joins_to(&hash, &said, &[note(2)], &[], vec![]).await, Joined::Here);
    kept.is_done().await;
    kept.goes_on(30).await;
    kept.reactor.is_counted(&hash, 30).await;
    kept.server.device.lists(&list, &now(), &[1, 2], "the disk has an older one").await;
}

/// A list is asked for whole again, and the server that answers is behind the
/// one it was counted by. It is as that answer says from then on, and what a
/// screen is told next is newer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_counted_before_a_whole_answer_counts_no_more() {
    let mut kept = of_my_notes_now().await;
    let (list, hash) = (list_of_now(), query_hash(&now()));
    kept.reactor.ask_beside(&hash, "changes", since(1)).await;
    kept.server.answers(&since(1), answer(vec![], None)).await;
    kept.reactor.stand_by(&hash).await;
    kept.reactor.is_current(&hash, 1).await;
    kept.goes_on(20).await;
    kept.reactor.is_counted(&hash, 20).await;
    kept.is_done().await;

    kept.server.opens_a_session().await;
    kept.server.upto = 5;
    kept.reactor.ask_whole(&hash).await;
    kept.server.answers(&now(), mine_say_now(&[1])).await;
    kept.server.answers(&since(1), answer(vec![], None)).await;
    kept.reactor.stand_by(&hash).await;
    kept.reactor.is_current(&hash, 2).await;
    kept.is_done().await;
    kept.server.answers(&mine(), say(&[(1, ME, "now"), (2, ME, "now")])).await;
    kept.server.closes(&mine()).await;
    kept.goes_on(15).await;
    kept.server.device.lists(&list, &now(), &[1, 2], "nobody has counted it since").await;
    kept.reactor.is_counted(&hash, 15).await;
    kept.server.device.lists(&list, &now(), &[1], "its count has passed it").await;
}

/// This device has note 2 say "now". The list was counted past the save
/// before the server said that it took it, and its host has not looked. The
/// note is shown until it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_is_shown_in_a_list_until_its_count_has_passed_it() {
    let mut kept = of_my_notes_now().await;
    let (list, hash) = (list_of_now(), query_hash(&now()));
    kept.server.closes(&mine()).await;
    kept.reactor.ask_beside(&hash, "changes", since(1)).await;
    kept.reactor.stand_by(&hash).await;
    kept.server.answers(&since(1), answer(vec![], None)).await;
    kept.reactor.is_current(&hash, 1).await;
    kept.is_done().await;
    kept.server.device.lists(&list, &now(), &[1], "at first").await;

    kept.server.device.writes(json!([["add-triple", note(2), "notes/text", "now"]])).await;
    kept.server.device.lists(&list, &now(), &[1, 2], "written").await;
    kept.goes_on(20).await;
    kept.reactor.is_counted(&hash, 20).await;
    kept.server.device.takes(Some(10)).await;
    assert_eq!(kept.hears(), ["saved 2"]);
    kept.server.device.lists(&list, &now(), &[1, 2], "taken").await;
    kept.reactor.ask_beside(&hash, "what was saved", one(2)).await;
    kept.is_done().await;
    kept.goes_on(30).await;
    kept.server.device.lists(&list, &now(), &[1, 2], "it is asked for").await;

    // Another device gave it away since. Its host does not join it.
    kept.server.answers(&one(2), say(&[(2, THEM, "now")])).await;
    kept.server.device.lists(&list, &now(), &[1, 2], "its host was told").await;
    kept.is_done().await;
    kept.server.device.lists(&list, &now(), &[1], "its host has looked").await;
}

/// A board of a list comes to have another note under it, and the board is as
/// it was. Its host asks by the boards' stamps and counts the boards: it is
/// told nothing of the note, and no count of its says that there is none. Nor
/// does another board that joins. So the note is shown there until the list is
/// answered whole, at the next launch too, and no frame has the store look at
/// it. One that the last whole answer left out stays out meanwhile.
///
/// ```text
///   5 on the second board                2 is there no more, and says it is
///   3 pinned to it
///   5 pinned to it, what is asked there  so is 2, and that is not
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_comes_under_a_row_of_a_list_is_shown_until_the_list_is_answered_whole() {
    let on_nine = News::Says(note(5), "notes/board", json!(board(9)));
    let pinned_to_nine = News::Says(board(9), "boards/pins", json!(note(3)));
    let says_now = News::Says(note(5), "notes/text", json!("now"));
    let those_that_say_now = json!({"where": {"text": "now"}});
    type Story = (&'static str, Value, &'static [(u32, u32)], News, u32);
    let stories: [Story; 3] = [
        ("notes", json!({}), &[(1, 8), (3, 9)], on_nine, 5),
        ("pins", json!({}), &[(1, 8), (2, 9), (5, 9)], pinned_to_nine, 3),
        ("pins", those_that_say_now, &[(1, 8)], says_now, 5),
    ];
    let dir = temp_dir("followed-under-its-rows");
    for (at, (label, asked, at_first, news, comes)) in stories.into_iter().enumerate() {
        let path = dir.join(format!("{at}.sqlite"));
        let (question, list) = boards_with(label, &asked);
        let hash = query_hash(&question);
        let mut server = Server::of(Device::online(&path).await);
        server.opens_a_session().await;
        for (asked, result) in notes_and_boards(&[]) {
            server.opens(&asked, result).await;
            server.closes(&asked).await;
        }
        let mut kept = Kept::opens_list(server, question.clone(), false).await;
        kept.server.answers(&question, under_boards(label, at_first)).await;
        let renamed = json!({"boards": {"$": {"where": {"name": {"$gt": "a"}}}}});
        kept.reactor.ask_beside(&hash, "changes", renamed.clone()).await;
        kept.server.answers(&renamed, answer(vec![], None)).await;
        kept.reactor.stand_by(&hash).await;
        kept.reactor.is_current(&hash, 1).await;
        kept.is_done().await;
        let before: Vec<u32> = at_first.iter().map(|(n, _)| *n).collect();
        kept.server.device.lists_under(&list, &question, &before, "at first").await;

        for (asked, result) in notes_and_boards(&[news]) {
            kept.server.opens(&asked, result).await;
            kept.server.closes(&asked).await;
        }
        let mut shown = [&[comes], &before[..]].concat();
        shown.sort_unstable();
        kept.server.device.settles().await;
        for upto in [20, 30] {
            assert!(!kept.server.device.sends(vec![], upto).await, "{question}: no frame says anything of it");
            kept.server.upto = upto;
            kept.server.device.lists_under(&list, &question, &shown, &format!("up to {upto}")).await;
            kept.reactor.is_counted(&hash, upto).await;
            kept.server.device.lists_under(&list, &question, &shown, &format!("counted at {upto}")).await;
        }
        let another = answer(vec![says(&board(7), vec![("boards/name", json!("other"))])], None);
        kept.server.restates(&renamed, &another).await;
        let said = kept.said();
        assert_eq!(kept.joins_to(&hash, &said, &[board(7)], &[], vec![]).await, Joined::Here);
        kept.is_done().await;
        kept.server.device.lists_under(&list, &question, &shown, "another board joined").await;
        kept.server.device.durable.close().await;

        let mut server = Server::of(Device::offline(&path).await);
        server.upto = 40;
        server.device.lists_under(&list, &question, &shown, "before the list opens again").await;
        let mut kept = Kept::opens_list(server, question.clone(), true).await;
        kept.server.device.lists_under(&list, &question, &shown, "at the next launch").await;
        kept.server.opens_a_session().await;
        kept.reactor.ask_beside(&hash, "changes", renamed.clone()).await;
        kept.server.answers(&renamed, answer(vec![], None)).await;
        kept.reactor.is_current(&hash, 1).await;
        kept.reactor.is_counted(&hash, 40).await;
        kept.is_done().await;
        kept.server.device.lists_under(&list, &question, &shown, "counted there").await;
        kept.server.device.told().await;
        kept.reactor.ask_whole(&hash).await;
        kept.server.answers(&question, under_boards(label, at_first)).await;
        let told = kept.server.device.told().await;
        assert!(told.is_none_or(|told| told.contains(&comes)), "{question}: the host reads it again");
        kept.server.device.lists_under(&list, &question, &before, "answered whole").await;
        kept.server.device.durable.close().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Sessions and users
// ---------------------------------------------------------------------------

/// The server of a new session can be behind the last one. What it answers is
/// as old as it says, though the device has heard of later transactions: a
/// note that was there and said "now" by its transaction 6 does not by the
/// 7th.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_server_that_is_behind_says_is_as_old_as_it_says() {
    let list = list_of_now();
    let mut server = Server::new().await;
    server.opens_a_session().await;
    server.upto = 8;
    server.opens(&mine(), say(&[(1, ME, "now")])).await;
    server.opens(&now(), mine_say_now(&[1])).await;
    server.device.lists(&list, &now(), &[1], "up to 10").await;

    server.opens_a_session().await;
    server.upto = 5;
    server.answers(&mine(), say(&[(1, ME, "now"), (2, ME, "now")])).await;
    server.closes(&mine()).await;
    server.answers(&now(), mine_say_now(&[1])).await;
    server.device.lists(&list, &now(), &[1], "up to 7").await;
}

/// A new session is asked the questions again, and the host hears of it
/// before it hears their answers. The list is as it was, and nobody knows
/// that it is current until its host says so of this session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_waits_until_the_list_is_current_again() {
    let mut kept = Kept::new().await;
    assert_eq!(heard(kept.server.reads(&list())).await, [1, 2], "it is as the server has it");
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "it stands by");

    kept.server.opens_a_session().await;
    let read = kept.server.reads(&list());
    let is_there = async {
        while kept.reactor.state.read().await.readers(&notes()) == 0 {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), is_there).await.expect("the read comes in time");
    kept.server.answers(&since(1), are(&[(3, 5)])).await;
    assert_eq!(kept.hears(), ["session 2", "changes: [3]"]);
    // Late word on the session before.
    kept.reactor.is_current(&notes(), 1).await;
    assert!(!kept.reactor.state.read().await.queries[&notes()].served);
    assert!(kept.server.restates(&since(1), &are(&[(3, 6)])).await);
    let said = kept.said();
    kept.joins(&said, &[3], &[]).await;
    assert!(!read.is_finished(), "it is not known whether that is all");
    kept.reactor.is_current(&notes(), 2).await;
    assert_eq!(heard(read).await, [1, 2, 3]);
    assert_eq!(kept.sent(&list()).await, ["asked", "ended"], "nobody asked the server for the list");
}

/// Nothing was missed until the server's last answers came, whatever they
/// were to. By the host's clock, that is when they were read: they can have
/// waited in line for minutes before the client took them up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_is_told_when_the_last_answers_came() {
    let mut kept = Kept::new().await;
    let minutes = |n: i64| n * 60_000;
    let was_at = |heard: Option<i64>, time: i64| {
        let ago = time - heard.expect("answers came");
        assert!((0..minutes(1)).contains(&ago), "{ago} ms before");
    };
    kept.clock.store(minutes(100), Ordering::SeqCst);
    kept.goes_on(20).await;
    kept.clock.store(minutes(200), Ordering::SeqCst);
    was_at(kept.last_heard().await, minutes(100));

    let (computations, attrs, processed_tx_id, processed_isn) = (None, None, Some(30), None);
    let message = ServerMessage::RefreshOk { computations, attrs, attrs_hash: None, processed_tx_id, processed_isn };
    let came = SystemTime::now() - Duration::from_secs(300);
    let (session, socket) = (session_of(&kept.reactor).await, NativeTransport::never_connected());
    Reactor::handle_server_message(&session, &socket, true, ServerFrame { client_event_id: None, message, came }).await;
    drop(session);
    was_at(kept.last_heard().await, minutes(195));
}

/// The user changes. What was said to the last one is not the next one's to
/// see.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_said_to_one_user_is_not_joined_for_the_next() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5)]).await;
    kept.reactor.change_current_user(Some("the next".to_owned())).await;
    assert_eq!(kept.joins(&said, &[1], &[]).await, Joined::ToAnotherUser);
    assert_eq!(texts(&kept.shown), ["1 at 1", "2 at 1"]);
}

/// Rows can be joined to an answer, and this device holds none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_joined_to_a_list_that_is_not_held() {
    let mut kept = Kept::new().await;
    let said = kept.changes(&[(1, 5)]).await;
    let of_mine = json!({"notes": {"$": {"where": {"owner": "me"}}}});
    let shown = kept.reactor.follow(of_mine.clone(), "at", true).await;
    let list = query_hash(&of_mine);
    assert_eq!(kept.reactor.held_rows(&list, "at", "notes").await.map(|rows| rows.len()), None);
    assert_eq!(kept.joins_to(&list, &said, &[note(1)], &[], vec![]).await, Joined::NothingHeld);
    assert!(texts(&shown).is_empty());
    assert!(kept.sent(&of_mine).await.is_empty(), "it is its host's to have it asked for whole");
}
