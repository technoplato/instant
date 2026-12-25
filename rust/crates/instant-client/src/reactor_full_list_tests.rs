//! A list that its host keeps and that holds so many rows and no more: the
//! two newest notes. Beside it the host asks for the names of those two, when
//! each changed last, and asks for a row whole when it does not know it. So
//! what changes in the list is made of several answers: a row of the one that
//! told it, the rows that made room as of the names that lack them, and the
//! end of the page as the last names have it.

use std::collections::HashMap;

use instant_core::compact::Eid;
use serde_json::{json, Value};

use super::askings_tests::Server;
use super::by_hand::{answer, by_place, number_of, says, Device};
use super::followed_tests::{one, texts, Kept};
use super::tests::{fact, note};
use crate::persist::device::{Fact, Facts, Scope};
use crate::persist::page::Page;
use crate::reactor::followed::{Joined, ListChange, ListWord};
use crate::reactor::{query_hash, ServerAnswer};

/// A note, and when it changed last.
type At = (u32, i64);

/// The two newest notes: all there is of them, or their names.
fn newest(says_all: bool) -> Value {
    let mut options = json!({"order": {"at": "desc"}, "limit": 2});
    if !says_all {
        options["fields"] = json!(["at"]);
    }
    json!({"notes": {"$": options}})
}

/// What the list is kept under.
fn key() -> String {
    query_hash(&newest(true))
}

fn name((n, at): At) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(at))])
}

fn row((n, at): At) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(at)), ("notes/text", json!(format!("{n} at {at}")))])
}

/// These are the page, and more follow it.
fn page([first, last]: [At; 2]) -> Value {
    let end = |(n, at): At| json!([note(n), "notes/at", at, 1]);
    json!({
        "start-cursor": end(first), "end-cursor": end(last),
        "has-next-page?": true, "has-previous-page?": false,
    })
}

/// How a host reads the device for the list.
fn reads() -> Scope {
    let page = Page { order: Some(by_place(true)), keep: Some(2), ..Page::default() };
    Scope::of("notes").paged(page).for_question(&key(), Some(by_place(true)))
}

fn ids(notes: &[u32]) -> Vec<String> {
    notes.iter().map(|n| note(*n)).collect()
}

/// Each note as of its transaction.
fn as_of(notes: &[At]) -> HashMap<String, i64> {
    notes.iter().map(|(n, upto)| (note(*n), *upto)).collect()
}

/// Each fact of an answer: of which note, its attribute, its value and when
/// it was made.
fn facts(said: &ServerAnswer) -> Vec<String> {
    let mut all = Vec::new();
    for (id, facts) in said.entities() {
        let n = number_of(&id.to_text().expect("an id made here"));
        all.extend(facts.iter().map(|fact| format!("{n}: {} {} {}", fact.attr, fact.value.to_json(), fact.time)));
    }
    all.sort();
    all
}

impl Kept {
    /// The list was answered whole, as of 2: note 3 at 30, note 2 at 20, and
    /// more. Its names say the same. Since then it stands by.
    async fn of_the_newest_two() -> Kept {
        let mut server = Server::of(Device::new().await);
        server.opens_a_session().await;
        let mut kept = Kept::opens_list(server, newest(true), false).await;
        let two = [(3, 30), (2, 20)];
        kept.server.answers(&newest(true), answer(two.map(row).to_vec(), Some(page(two)))).await;
        kept.reactor.ask_beside(&key(), "names", newest(false)).await;
        kept.server.answers(&newest(false), answer(two.map(name).to_vec(), Some(page(two)))).await;
        kept.reactor.stand_by(&key()).await;
        kept.reactor.is_current(&key(), 1).await;
        kept.is_done().await;
        assert_eq!(kept.shows().await, [2, 3]);
        kept
    }

    /// The names of the list are these now, as of the server's next
    /// transaction.
    async fn names(&mut self, two: [At; 2]) -> ServerAnswer {
        let names = answer(two.map(name).to_vec(), Some(page(two)));
        assert!(self.server.restates(&newest(false), &names).await, "the server follows the question");
        self.said()
    }

    /// The host asks for a row by its id. This is the answer, as of the
    /// server's next transaction.
    async fn row_of(&mut self, at: At) -> ServerAnswer {
        self.reactor.ask_beside(&key(), "a row", one(at.0)).await;
        self.server.answers(&one(at.0), answer(vec![row(at)], None)).await;
        self.said()
    }

    /// The host changes the list so.
    async fn is_changed(&self, said: &ServerAnswer, change: ListChange) -> Joined {
        self.changes_to(&key(), said, change, Vec::new()).await
    }

    /// The notes that a screen reads from the device for the list.
    async fn shows(&self) -> Vec<u32> {
        self.server.device.read(reads()).await
    }

    /// Of these notes, those that the device holds for whatever reason.
    async fn has(&self, notes: &[u32]) -> Vec<u32> {
        self.server.device.by_id(notes, None).await
    }

    /// This device writes, and the server takes it as this transaction.
    async fn has_saved(&mut self, steps: Value, tx: i64) {
        self.server.device.writes(steps).await;
        self.server.device.takes(Some(tx)).await;
        self.server.upto = tx;
    }

    /// The note at which the list ends, as the store has it.
    async fn ends_at(&self) -> Option<u32> {
        self.server.device.settles().await;
        let page = self.reactor.kept_page_info(&newest(true), "notes").await?;
        Some(number_of(page.end_cursor?.entity_id()))
    }
}

/// A note is made here, and is the newest. The host hears what was saved. The
/// names of the list come with the note in them and without note 2. By the
/// two the host has the whole row, and asks the server for nothing more. The
/// list holds it in the place of note 2, of which the device has nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_made_here_takes_the_place_of_the_last_one() {
    let mut kept = Kept::of_the_newest_two().await;
    let made = json!([
        ["add-triple", note(4), "notes/id", note(4)],
        ["add-triple", note(4), "notes/at", 40],
        ["add-triple", note(4), "notes/text", "mine"],
    ]);
    kept.has_saved(made, 10).await;
    let words = kept.looks();
    let [ListWord::Saved { said: saved, taken, .. }] = &words[..] else { panic!("{words:?}") };
    assert_eq!(*taken, Some(10));
    let names = kept.names([(4, 40), (3, 30)]).await;
    let of_it = |(id, facts): (Eid, Facts)| (id, facts.to_vec());
    let said = names.saying(saved.entities().into_iter().map(of_it).collect()).expect("the names have it");

    let change = ListChange { rows: ids(&[4]), passed: as_of(&[(2, 11)]), ends_as_said: true, ..Default::default() };
    assert_eq!(kept.is_changed(&said, change.clone()).await, Joined::Here);
    assert_eq!(texts(&kept.shown), ["3 at 30", "mine"]);
    assert_eq!((kept.shows().await, kept.has(&[2, 3, 4]).await), (vec![3, 4], vec![3, 4]));
    assert_eq!(kept.ends_at().await, Some(3));
    assert_eq!(kept.is_changed(&said, change).await, Joined::NothingNew);
    kept.is_done().await;
    assert_eq!(texts(&kept.shown), ["3 at 30", "mine"]);
    assert_eq!(kept.sent(&newest(true)).await, ["asked", "ended"], "the list is not asked for again");
}

/// Another device makes a note, and note 2 makes room for it. It was not
/// deleted. The device has it still, when this one wrote something to it that
/// the list does not say. A note that the host says is gone goes whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_makes_room_stays_on_the_device_when_there_is_more_of_it() {
    for is_gone in [false, true] {
        let mut kept = Kept::of_the_newest_two().await;
        kept.has_saved(json!([["add-triple", note(2), "notes/owner", "me"]]), 10).await;
        kept.names([(4, 40), (3, 30)]).await;
        let said = kept.row_of((4, 40)).await;
        let change = match is_gone {
            true => ListChange { rows: ids(&[4]), leaving: ids(&[2]), ..Default::default() },
            false => ListChange { rows: ids(&[4]), passed: as_of(&[(2, 11)]), ..Default::default() },
        };
        assert_eq!(kept.is_changed(&said, change).await, Joined::Here);
        assert_eq!(texts(&kept.shown), ["3 at 30", "4 at 40"]);
        assert_eq!(kept.shows().await, [3, 4]);
        assert_eq!(kept.has(&[2]).await, if is_gone { vec![] } else { vec![2] }, "gone: {is_gone}");
    }
}

/// The names of the list lack note 2 as of 11. This device moves it to the
/// top then, which the server takes as 12. Only now the row that took its
/// place is here, as of 14. The host lets go of note 2 as of the names: the
/// move is newer, and the note is shown until the next names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_saved_of_a_row_since_it_made_room_is_news_to_the_list() {
    for as_of_the_names in [true, false] {
        let mut kept = Kept::of_the_newest_two().await;
        kept.server.upto = 10;
        kept.names([(4, 40), (3, 30)]).await;
        kept.has_saved(json!([["add-triple", note(2), "notes/at", 50]]), 12).await;
        kept.server.upto = 13;
        let said = kept.row_of((4, 40)).await;
        let upto = if as_of_the_names { 11 } else { 14 };
        let change = ListChange { rows: ids(&[4]), passed: as_of(&[(2, upto)]), ..Default::default() };
        assert_eq!(kept.is_changed(&said, change).await, Joined::Here);
        assert_eq!(kept.shows().await, if as_of_the_names { [2, 4] } else { [3, 4] }, "as of {upto}");
        assert_eq!(kept.has(&[2]).await, [2]);
    }
}

/// So it is whatever was saved of the row. The names lack notes 2 and 3 as of
/// 11, and one of the two rows that took their places is here, so there is
/// room for one. This device wrote to note 3 since the names were given, and
/// it stays: until the names have come as far, by whichever word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_was_written_to_since_it_made_room_stays_while_there_is_room() {
    for as_of_the_names in [true, false] {
        let mut kept = Kept::of_the_newest_two().await;
        kept.server.upto = 10;
        kept.names([(4, 50), (5, 40)]).await;
        kept.has_saved(json!([["add-triple", note(3), "notes/owner", "me"]]), 12).await;
        kept.server.upto = 13;
        let said = kept.row_of((4, 50)).await;
        let upto = if as_of_the_names { 11 } else { 14 };
        let change = ListChange { rows: ids(&[4]), passed: as_of(&[(2, upto), (3, upto)]), ..Default::default() };
        assert_eq!(kept.is_changed(&said, change).await, Joined::Here);
        assert_eq!(kept.shows().await, if as_of_the_names { vec![3, 4] } else { vec![4] }, "as of {upto}");
        assert_eq!(kept.has(&[2, 3]).await, [3], "nothing was saved of note 2");

        kept.is_done().await;
        kept.goes_on(20).await;
        kept.server.device.told().await;
        kept.reactor.is_counted(&key(), 20).await;
        let told: &[u32] = if as_of_the_names { &[3] } else { &[] };
        assert_eq!(kept.server.device.told().await.as_deref(), Some(told), "as of {upto}");
        assert_eq!(kept.shows().await, [4], "it was counted since");
    }
}

/// The page ends where the names say, and the store has that with the rows.
/// The answer says nothing of what lies past its end: when the newest note is
/// deleted here, the one that made room for it is shown again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_ends_where_its_names_do() {
    for ends_as_said in [true, false] {
        let mut kept = Kept::of_the_newest_two().await;
        // The device has note 2 by another question, that nobody asks now.
        kept.server.opens(&one(2), answer(vec![row((2, 20))], None)).await;
        kept.server.closes(&one(2)).await;
        kept.server.upto = 10;
        let names = kept.names([(4, 40), (3, 30)]).await;
        let said = kept.row_of((4, 40)).await;
        let in_its_place = ListChange { rows: ids(&[4]), passed: as_of(&[(2, 11)]), ..Default::default() };
        let change = ListChange { ends_as_said: true, ..in_its_place };
        assert_eq!(kept.is_changed(&said, change).await, Joined::Here);
        assert_eq!(kept.ends_at().await, Some(2), "an answer about a row says nothing of a page");
        let as_they_say = ListChange { ends_as_said, ..Default::default() };
        let news = if ends_as_said { Joined::Here } else { Joined::NothingNew };
        assert_eq!(kept.is_changed(&names, as_they_say.clone()).await, news);
        assert_eq!(kept.is_changed(&names, as_they_say).await, Joined::NothingNew);
        assert_eq!(kept.ends_at().await, Some(if ends_as_said { 3 } else { 2 }));
        assert_eq!(texts(&kept.shown), ["3 at 30", "4 at 40"]);

        kept.server.device.writes(json!([["delete-entity", note(4), "notes"]])).await;
        assert_eq!(kept.shows().await, if ends_as_said { vec![2, 3] } else { vec![3] });
    }
}

/// The names say of a row what the list is ordered by. A host that knows the
/// rest has the whole row by both: what the answer says stands, and what it
/// leaves out is as the host has it. It is an answer about these rows alone,
/// with its number and its page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_is_told_what_it_leaves_out_of_a_row() {
    let mut kept = Kept::of_the_newest_two().await;
    let names = kept.names([(4, 40), (3, 30)]).await;
    let says = |n: u32, facts: Vec<Fact>| vec![(Eid::of(&note(n)), facts)];
    let known = vec![fact("notes/at", json!(99)), fact("notes/text", json!("known")), fact("notes/owner", json!("me"))];
    let said = names.saying(says(4, known)).expect("the names have it");
    let id = format!("4: notes/id \"{}\" 1", note(4));
    assert_eq!(facts(&said), ["4: notes/at 40 1", &*id, "4: notes/owner \"me\" 7", "4: notes/text \"known\" 7"]);
    assert_eq!(said.processed_tx_id(), names.processed_tx_id());
    assert!(said.page_info("notes").is_some_and(|page| page.end_cursor.is_some()));
    assert_eq!(said.page_info("notes"), names.page_info("notes"));
    assert_eq!(facts(&names.saying(Vec::new()).expect("nothing is left out")), Vec::<String>::new());
    for (n, attr) in [(2, "notes/text"), (4, "notes/nobody knows"), (4, "text")] {
        assert!(names.saying(says(n, vec![fact(attr, json!("x"))])).is_err(), "{attr} of note {n}");
    }
}

/// A host that says two things of a row in one change gets the last of them:
/// it left, whatever the answer says of it, and it made room rather than that
/// it is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_is_named_twice_is_out_of_the_list() {
    for (leaving, passed, has) in [
        (ids(&[3]), HashMap::new(), vec![]),
        (Vec::new(), as_of(&[(3, 11)]), vec![3]),
        (ids(&[3]), as_of(&[(3, 11)]), vec![3]),
    ] {
        let mut kept = Kept::of_the_newest_two().await;
        kept.has_saved(json!([["add-triple", note(3), "notes/owner", "me"]]), 10).await;
        let said = kept.row_of((3, 30)).await;
        let change = ListChange { rows: ids(&[3]), leaving, passed, ..Default::default() };
        assert_eq!(kept.is_changed(&said, change.clone()).await, Joined::Here, "{change:?}");
        assert_eq!(texts(&kept.shown), ["2 at 20"], "{change:?}");
        assert_eq!(kept.has(&[3]).await, has, "{change:?}");
    }
}
