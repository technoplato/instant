//! What another open question tells of a list's rows.
//!
//! The server tells a list nothing of a row that comes to meet its later
//! conditions (the `unsaid` tests). But it tells a question of each change of
//! a row that its answer holds. So another open question that asks for all
//! that decides about the list says of each of its rows whether it is one of
//! the list's:
//!
//! ```text
//!   my notes that say "now"     told that note 2 says something else      1  3
//!     another device has note 2 say "now" again                 told to nobody
//!   every note                  asked for, and answered now             1  2  3
//! ```
//!
//! No fact of note 2 is news by that: the device had them all along, and
//! nobody had told it otherwise. The list has the note again all the same,
//! for the other question is its witness. What a witness told stands, also
//! when it closes, until the server's next word about the list.

use std::collections::BTreeSet;

use serde_json::{json, Value};
use tokio::sync::watch;

use super::askings_tests::Server;
use super::by_hand::{answer, board, catalog, numbers, says, Device};
use super::followed_tests::{one, since, Kept};
use super::tests::{hello, note, temp_dir};
use super::unsaid_tests::{by_their_place, every, list_of_now, listing, mine, mine_say_now, now, say, ME, THEM};
use crate::persist::page::Pred;
use crate::reactor::followed::Joined;
use crate::reactor::tests::deliver;
use crate::reactor::{query_hash, QueryState, ServerAnswer};

/// A host that shows my notes that say "now". It reads again what it is told
/// of, by the ids, and nothing else.
struct Reader {
    shown: BTreeSet<u32>,
    /// Nobody else reads for the question. What it is not told of it misses.
    is_alone: bool,
}

impl Reader {
    async fn opens(device: &Device, is_alone: bool) -> Reader {
        let mut reader = Reader { shown: BTreeSet::new(), is_alone };
        reader.reads_all(device).await;
        device.told().await;
        reader
    }

    async fn reads_all(&mut self, device: &Device) {
        self.shown = device.read(list_of_now()).await.into_iter().collect();
    }

    async fn hears(&mut self, device: &Device) {
        let Some(told) = device.told().await else { return self.reads_all(device).await };
        if told.is_empty() {
            return;
        }
        let ids = told.iter().map(|n| note(*n)).collect();
        let rows = device.reads_by_id(ids, vec![query_hash(&now())]).await;
        let [Some(left_out)] = &rows.left_out[..] else { return self.reads_all(device).await };
        self.shown.retain(|n| !told.contains(n));
        for n in told {
            let at = rows.entities.iter().position(|(id, _)| id.to_text() == Some(note(n)));
            let Some(at) = at.filter(|at| !left_out.contains(at)) else { continue };
            let is_said = |attr: &str, value: &str| {
                rows.entities[at].1.iter().any(|fact| &*fact.attr == attr && fact.value.to_json() == json!(value))
            };
            if is_said("notes/owner", ME) && is_said("notes/text", "now") {
                self.shown.insert(n);
            }
        }
    }

    /// It hears of what changed, and shows these notes then. So does what is
    /// worked out from the list once.
    async fn shows(&mut self, device: &Device, notes: &[u32], when: &str) {
        self.hears(device).await;
        let shown: Vec<u32> = self.shown.iter().copied().collect();
        assert_eq!(shown, notes, "{when}, on the screen of one that is told, alone: {}", self.is_alone);
        if !self.is_alone {
            assert_eq!(device.read(list_of_now().once()).await, notes, "{when}, read once");
            device.lists(&list_of_now(), &now(), notes, when).await;
        }
    }
}

/// Notes 1, 2 and 3 are mine and said "now" when every note was asked for.
/// Then the list was told that it lacks note 2.
async fn without_note_2(device: &Device) {
    device.answered(&every(), mine_say_now(&[1, 2, 3]), 1).await;
    device.closes(&every()).await;
    device.answered(&now(), mine_say_now(&[1, 2, 3]), 1).await;
    device.goes_on(vec![(&now(), mine_say_now(&[1, 3]))], 5).await;
}

/// Another connection opens. Nothing is answered over it yet.
async fn connects_again(device: &Device) {
    deliver(&device.reactor, hello(catalog())).await;
}

/// A page that no more rows follow.
fn all_of_a_page(rows: Vec<Vec<Value>>) -> Value {
    answer(rows, Some(json!({"has-next-page?": false, "has-previous-page?": false})))
}

// ---------------------------------------------------------------------------
// An answer that knows more
// ---------------------------------------------------------------------------

/// Note 2 says "now" again, and the list is told nothing of it. Another
/// screen asks for every note. The list has the note by that, whether another
/// note changed with it or the answer is the last one word for word, and
/// though its number may be lower than the list's: the server reads the
/// number before it works the answer out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_of_an_open_answer_is_in_each_list_that_it_meets_the_conditions_of() {
    for (upto, is_alone) in [(6, true), (6, false), (5, true), (5, false), (4, true), (4, false)] {
        for others in [&[1, 2, 3][..], &[1, 2, 3, 14][..]] {
            let device = Device::new().await;
            without_note_2(&device).await;
            let mut list = Reader::opens(&device, is_alone).await;
            list.shows(&device, &[1, 3], "at first").await;

            let with_others = |more: &[u32]| {
                let more = more.iter().map(|n| (*n, ME, "now"));
                let all = others.iter().map(|n| (*n, if *n > 9 { THEM } else { ME }, "now"));
                say(&all.chain(more).collect::<Vec<_>>())
            };
            device.answered(&every(), with_others(&[]), upto).await;
            list.shows(&device, &[1, 2, 3], &format!("{others:?} answered at {upto}")).await;

            // The list's own word lacks it still. It can have been worked out
            // before the other's, which is asked again.
            device.goes_on(vec![(&now(), mine_say_now(&[1, 3, 6])), (&every(), with_others(&[6]))], 7).await;
            list.shows(&device, &[1, 2, 3, 6], "both have a word").await;
            device.closes(&every()).await;
            list.shows(&device, &[1, 2, 3, 6], "nobody asks for every note").await;
            device.goes_on(vec![(&now(), mine_say_now(&[1, 3, 7]))], 8).await;
            list.shows(&device, &[1, 3, 7], "the list has a word, and no witness").await;
        }
    }
}

/// The server works out the answers of one frame one after another. A change
/// between two of them is in the second alone, and both have one number.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_answers_in_one_frame_the_one_that_knows_more_is_believed() {
    let every_note = |second: &str| say(&[(1, ME, "now"), (2, ME, second), (3, ME, "now")]);
    for (is_alone, comes_first) in [(true, true), (true, false), (false, true), (false, false)] {
        let device = Device::new().await;
        device.answered(&every(), every_note("later"), 1).await;
        device.answered(&now(), mine_say_now(&[1, 3, 4]), 1).await;
        let mut list = Reader::opens(&device, is_alone).await;
        list.shows(&device, &[1, 3, 4], "at first").await;

        let (own, all) = (now(), every());
        let mut frame = vec![(&own, mine_say_now(&[1, 3])), (&all, every_note("now"))];
        if comes_first {
            frame.reverse();
        }
        device.goes_on(frame, 6).await;
        list.shows(&device, &[1, 2, 3], &format!("the witness comes first: {comes_first}")).await;
    }
}

/// An answer comes after the list's last word, and was worked out before it.
/// It has a note that was given away since. No number tells it from one that
/// knows more than the list: so the list shows the note once more, which is
/// the smaller fault, until the server's next word about the answer. There is
/// one, for the answer holds the note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_brings_a_row_back_until_the_servers_next_word() {
    let dir = temp_dir("late-witness");
    for (end, is_alone) in [(0, true), (0, false), (1, true), (1, false), (2, true), (2, false)] {
        let path = dir.join(format!("{end}-{is_alone}.sqlite"));
        let device = Device::online(&path).await;
        device.answered(&now(), mine_say_now(&[1, 2, 3]), 21).await;
        device.reactor.subscribe(every()).await;
        device.goes_on(vec![(&now(), mine_say_now(&[1, 3]))], 22).await;
        let mut list = Reader::opens(&device, is_alone).await;
        list.shows(&device, &[1, 3], "note 2 was given away").await;
        device.answers(&every(), mine_say_now(&[1, 2, 3]), 21).await;
        list.shows(&device, &[1, 2, 3], "a late answer has it").await;

        let given_away = |more: &[u32]| {
            let more = more.iter().map(|n| (*n, THEM, "now"));
            let all = [(1, ME, "now"), (2, THEM, "now"), (3, ME, "now"), (4, ME, "now")];
            say(&all.into_iter().chain(more).collect::<Vec<_>>())
        };
        match end {
            0 => {
                // The list's own next word can have been worked out before
                // the answer as well. It takes nothing away.
                device.goes_on(vec![(&now(), mine_say_now(&[1, 3, 4]))], 23).await;
                list.shows(&device, &[1, 2, 3, 4], "the list has a word").await;
                device.goes_on(vec![(&every(), given_away(&[]))], 23).await;
                list.shows(&device, &[1, 3, 4], "the witness has a word").await;
                device.goes_on(vec![(&every(), given_away(&[15]))], 24).await;
                list.shows(&device, &[1, 3, 4], "and another").await;
            }
            1 => {
                device.closes(&every()).await;
                list.shows(&device, &[1, 2, 3], "the witness closes").await;
                device.goes_on(vec![(&now(), mine_say_now(&[1, 3, 4]))], 23).await;
                list.shows(&device, &[1, 3, 4], "the list has a word, and no witness").await;
            }
            _ => {
                connects_again(&device).await;
                list.shows(&device, &[1, 2, 3], "the connection broke").await;
                device.durable.close().await;
                // On disk the late answer is the older one.
                let next = Device::offline(&path).await;
                next.reactor.subscribe(every()).await;
                next.reactor.subscribe(now()).await;
                next.lists(&list_of_now(), &now(), &[1, 3], "at the next launch").await;
                next.durable.close().await;
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a connection an answer on disk is a witness too, when it is no
/// older than the list's, which holds everything up to 5. A screen may read the
/// device before it asks for its list, and another ask for every note before,
/// after or in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_on_disk_is_believed_unless_it_is_older() {
    let dir = temp_dir("stored-witness");
    let orders = ["reads, list, every", "reads, every, list", "list, reads, every", "list, every, reads",
                  "every, reads, list", "every, list, reads"];
    for (at, order) in orders.iter().enumerate() {
        for (upto, is_alone) in [(1, true), (1, false), (5, true), (5, false), (6, true), (6, false)] {
            let path = dir.join(format!("{at}-{upto}-{is_alone}.sqlite"));
            let device = Device::online(&path).await;
            without_note_2(&device).await;
            device.closes(&now()).await;
            if upto > 1 {
                device.answered(&every(), mine_say_now(&[1, 2, 3]), upto).await;
            }
            device.settles().await;
            device.durable.close().await;

            let next = Device::offline(&path).await;
            let (mut list, mut every_is_open) = (None, false);
            for step in order.split(", ") {
                match step {
                    "reads" => list = Some(Reader::opens(&next, is_alone).await),
                    "list" => _ = next.reactor.subscribe(now()).await,
                    _ => _ = next.reactor.subscribe(every()).await,
                }
                every_is_open |= step == "every";
                if let (Some(list), false) = (&mut list, every_is_open) {
                    list.shows(&next, &[1, 3], &format!("{order}: nobody asks for every note")).await;
                }
            }
            let shown: &[u32] = if upto < 5 { &[1, 3] } else { &[1, 2, 3] };
            let mut list = list.expect("a screen reads");
            list.shows(&next, shown, &format!("{order}: all are open, and every note is of {upto}")).await;
            next.durable.close().await;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The server follows a question from when it was asked, and a frame about it
/// can come before its first answer. This one says what the disk has, word for
/// word. What is news is that the server follows the question.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_that_comes_before_the_first_answer_tells_as_much() {
    for is_alone in [true, false] {
        let device = Device::new().await;
        without_note_2(&device).await;
        let mut list = Reader::opens(&device, is_alone).await;
        device.reactor.subscribe(every()).await;
        list.shows(&device, &[1, 3], "every note is asked for, and the disk's answer is older").await;
        device.goes_on(vec![(&every(), mine_say_now(&[1, 2, 3]))], 6).await;
        list.shows(&device, &[1, 2, 3], "a frame has it").await;
    }
}

// ---------------------------------------------------------------------------
// What a witness told
// ---------------------------------------------------------------------------

/// The first three notes hold note 2, and the list shows it for that. Two
/// others push it off that page. Of the note itself the server says nothing
/// by that: it stays in the list, also when the page closes and over the next
/// connection, until the list has a word of its own. One that comes with the
/// page's in one frame is such a word, whichever of them is first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_witness_told_stands_until_the_lists_next_word() {
    let page = json!({"notes": {"$": {"order": {"at": "asc"}, "limit": 3}}});
    let first = |notes: [(u32, &str, i32); 3]| {
        let row = |(n, owner, at): (u32, &str, i32)| {
            says(&note(n), vec![("notes/owner", json!(owner)), ("notes/at", json!(at)), ("notes/text", json!("now"))])
        };
        let at = |(n, _, at): (u32, &str, i32)| json!([note(n), "notes/at", at, 1]);
        let ends = json!({"start-cursor": at(notes[0]), "end-cursor": at(notes[2]),
                          "has-next-page?": true, "has-previous-page?": false});
        answer(notes.map(row).to_vec(), Some(ends))
    };
    let pushed_off = || first([(17, THEM, -2), (18, THEM, -1), (1, ME, 1)]);
    for is_alone in [true, false] {
        for word in [None, Some("the list's first"), Some("the page's first")] {
            let device = Device::new().await;
            without_note_2(&device).await;
            let mut list = Reader::opens(&device, is_alone).await;
            device.answered(&page, first([(1, ME, 1), (2, ME, 2), (3, ME, 3)]), 5).await;
            list.shows(&device, &[1, 2, 3], "the page has it").await;

            let own = now();
            if let Some(word) = word {
                let mut frame = vec![(&own, mine_say_now(&[1, 3, 4])), (&page, pushed_off())];
                if word == "the page's first" {
                    frame.reverse();
                }
                device.goes_on(frame, 6).await;
                list.shows(&device, &[1, 3, 4], word).await;
                continue;
            }
            device.goes_on(vec![(&page, pushed_off())], 6).await;
            list.shows(&device, &[1, 2, 3], "it is pushed off the page").await;
            device.closes(&page).await;
            list.shows(&device, &[1, 2, 3], "the page closes").await;
            connects_again(&device).await;
            list.shows(&device, &[1, 2, 3], "over the next connection").await;
            device.answers(&own, mine_say_now(&[1, 3]), 7).await;
            list.shows(&device, &[1, 3], "the list is answered").await;
        }
    }
}

/// A read goes by what was known as it was sent. The answer that has the note
/// comes while it is on its way. The host is told of the note, though the
/// read left it out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_on_its_way_misses_no_witness() {
    let device = Device::new().await;
    without_note_2(&device).await;
    device.reactor.subscribe(every()).await;
    device.told().await;

    // The store's thread is busy until the answer is there.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let busy = device.durable.begin_read(move |_| {
        let _ = gate.recv();
        Ok(())
    });
    let mut read = std::pin::pin!(device.reactor.device_read(list_of_now()));
    tokio::select! {
        biased;
        _ = &mut read => panic!("the store is busy"),
        () = std::future::ready(()) => {}
    }
    device.answers(&every(), mine_say_now(&[1, 2, 3]), 6).await;
    drop(open);
    busy.await.expect("it is done");
    let rows = read.await.expect("read");
    assert_eq!(numbers(rows.entities.iter().map(|(id, _)| id)), [1, 3], "it was sent before");
    let told = device.told().await;
    assert!(told.as_ref().is_none_or(|told| told.contains(&2)), "{told:?}");
    device.lists(&list_of_now(), &now(), &[1, 2, 3], "read again").await;
}

// ---------------------------------------------------------------------------
// Who is a witness
// ---------------------------------------------------------------------------

const ALL: &[&str] = &["notes/owner", "notes/at", "notes/text"];

/// What an answer says of note 2: these attributes of it.
fn note_2(attrs: &[&'static str]) -> Vec<Value> {
    let value = |attr: &str| match attr {
        "notes/owner" => json!(ME),
        "notes/at" => json!(2),
        "notes/text" => json!("now"),
        "notes/board" => json!(board(9)),
        other => panic!("{other} of a note"),
    };
    says(&note(2), attrs.iter().map(|attr| (*attr, value(attr))).collect())
}

fn board_9(facts: Vec<(&str, Value)>) -> Vec<Value> {
    says(&board(9), std::iter::once(("boards/name", json!("a board"))).chain(facts).collect())
}

/// A witness asks for all that decides about the list, and for that of each
/// of the notes it holds. The list is my first five notes: whose they are and
/// where they stand decides about it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_is_a_witness_when_it_tells_all_that_decides() {
    let with = |options: Value| json!({"notes": {"$": options}});
    let first_five = json!({"where": {"owner": ME}, "order": {"at": "asc"}, "limit": 5, "fields": ["at"]});
    let on_board_9 = [ALL, &["notes/board"]].concat();
    let across = vec![note_2(&on_board_9), board_9(vec![])];
    let others: Vec<(&str, Value, Vec<Vec<Value>>, bool)> = vec![
        ("every note", every(), vec![note_2(ALL)], true),
        ("what decides", with(json!({"fields": ["owner", "at"]})), vec![note_2(&["notes/owner", "notes/at"])], true),
        ("not whose it is", with(json!({"fields": ["at"]})), vec![note_2(&["notes/at"])], false),
        ("not where it stands", with(json!({"fields": ["owner"]})), vec![note_2(&["notes/owner"])], false),
        ("a page", with(json!({"order": {"at": "asc"}, "limit": 5})), vec![note_2(ALL)], true),
        ("with its board", json!({"notes": {"board": {}}}), across.clone(), true),
        (
            "pinned to a board",
            json!({"boards": {"pins": {}}}),
            vec![board_9(vec![("boards/pins", json!(note(2)))]), note_2(ALL)],
            true,
        ),
        ("by what its board is called", with(json!({"where": {"board.name": "a board"}})), across.clone(), true),
        // The answer says of some notes only what the filter read of them.
        ("by other notes", with(json!({"where": {"board.notes.text": "now"}})), across.clone(), false),
        (
            "with other notes under it",
            json!({"notes": {"board": {"notes": {"$": {"fields": ["text"]}}}}}),
            across,
            false,
        ),
        ("another table", json!({"boards": {}}), vec![board_9(vec![])], false),
    ];
    let question = with(first_five);
    let list = listing(&question, mine(), None);
    let row = |n: u32| says(&note(n), vec![("notes/owner", json!(ME)), ("notes/at", json!(n))]);
    for (name, other, rows, is_witness) in others {
        for comes_first in [true, false] {
            let device = Device::new().await;
            device.answered(&every(), mine_say_now(&[1, 2, 3]), 1).await;
            device.closes(&every()).await;
            if comes_first {
                device.answered(&other, answer(rows.clone(), None), 5).await;
            }
            device.answered(&question, all_of_a_page(vec![row(1), row(3)]), 5).await;
            if !comes_first {
                device.lists(&list, &question, &[1, 3], &format!("{name} is still to come")).await;
                device.told().await;
                device.answered(&other, answer(rows.clone(), None), 5).await;
                let told = device.told().await;
                let is_told = told.as_ref().is_none_or(|told| told.contains(&2));
                assert!(is_told || !is_witness, "{name}: {told:?}");
            }
            let shown: &[u32] = if is_witness { &[1, 2, 3] } else { &[1, 3] };
            device.lists(&list, &question, shown, &format!("{name}, which comes first: {comes_first}")).await;
        }
    }
}

/// Of a note that lacks what the list asks for not to be there, only an
/// answer that asks for just that says so: a link it does not ask for is told
/// to nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_says_nothing_of_what_it_was_not_asked_for() {
    let some = |fields: &[&str]| json!({"notes": {"$": {"fields": fields}}});
    let row = |n: u32, text: bool| {
        let text = text.then(|| ("notes/text", json!("now")));
        says(&note(n), [("notes/owner", json!(ME)), ("notes/at", json!(n))].into_iter().chain(text).collect())
    };
    let lists = [("text", &["owner", "at"][..], false), ("board", &["owner", "at", "text"][..], true)];
    for (lacking, fields, has_a_text) in lists {
        let question = by_their_place(json!({"and": [{"owner": ME}, {lacking: {"$isNull": true}}]}));
        let lacks = Pred::Null { attr: format!("notes/{lacking}"), one: true };
        let list = listing(&question, mine(), Some(lacks));
        for (other, is_witness) in [(some(fields), false), (every(), true)] {
            let are = |notes: &[u32]| answer(notes.iter().map(|n| row(*n, has_a_text)).collect(), None);
            let device = Device::new().await;
            device.answered(&every(), are(&[1, 2, 3]), 1).await;
            device.closes(&every()).await;
            device.answered(&question, are(&[1, 3]), 5).await;
            device.lists(&list, &question, &[1, 3], "at first").await;
            device.answered(&other, are(&[1, 2, 3]), 5).await;
            let shown: &[u32] = if is_witness { &[1, 2, 3] } else { &[1, 3] };
            device.lists(&list, &question, shown, &format!("{other} for one that asks for no {lacking}")).await;
        }
    }
}

/// No answer says of a note how the board is that it is on. And of a field
/// that nobody here has heard of nobody can tell whether one says it. So a list
/// by either has no witness.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_by_what_no_answer_says_of_a_row_has_no_witness() {
    for second in [json!({"board.name": "a board"}), json!({"colour": "red"})] {
        has_no_witness(second).await;
    }
}

/// A list of my notes that meet this `second` condition.
async fn has_no_witness(second: Value) {
    let question = by_their_place(json!({"and": [{"owner": ME}, second]}));
    let list = listing(&question, mine(), None);
    let with_boards = json!({"notes": {"board": {}}});
    let on_it = |n: u32| {
        let facts = vec![("notes/owner", json!(ME)), ("notes/at", json!(n)), ("notes/board", json!(board(9)))];
        says(&note(n), facts)
    };
    let all = || answer(vec![on_it(1), on_it(2), board_9(vec![])], None);
    let device = Device::new().await;
    device.answered(&with_boards, all(), 1).await;
    device.closes(&with_boards).await;
    device.answered(&question, answer(vec![on_it(1), board_9(vec![])], None), 5).await;
    device.lists(&list, &question, &[1], &format!("{question} at first")).await;
    device.answered(&with_boards, all(), 5).await;
    device.lists(&list, &question, &[1], &format!("{question}, and every note with its board is asked for")).await;
}

// ---------------------------------------------------------------------------
// Lists that their host keeps
// ---------------------------------------------------------------------------

/// A host that keeps every note, notes 1, 2 and 3 of mine that say "now", and
/// has it counted as of 4. What changed is told it by a question of its own.
async fn of_every_note() -> Kept {
    let mut server = Server::new().await;
    server.opens_a_session().await;
    let mut kept = Kept::opens(server, false).await;
    kept.server.upto = 1;
    kept.server.answers(&every(), mine_say_now(&[1, 2, 3])).await;
    kept.asks("changes", &since(1)).await;
    kept.server.answers(&since(1), answer(vec![], None)).await;
    kept.is_current(1).await;
    kept.is_done().await;
    is_counted(&mut kept, &every(), 4).await;
    assert_eq!(kept.upto().await, Some(4));
    kept
}

/// The server goes on to this transaction, by a frame that brings nothing.
async fn is_said_to_stand(kept: &mut Kept, upto: i64) {
    kept.goes_on(upto).await;
    kept.is_done().await;
}

/// The same, and the host has compared the rows of one of its lists with the
/// server's, as of then.
async fn is_counted(kept: &mut Kept, list: &Value, upto: i64) {
    is_said_to_stand(kept, upto).await;
    kept.reactor.is_counted(&query_hash(list), upto).await;
}

/// The host counts one of its lists as of this transaction: while the client
/// waits for it to be done with a frame that answers the question `beside`
/// that list, or when it has long been done.
async fn is_counted_while(is_waited_for: bool, kept: &mut Kept, (list, beside): (&Value, &Value), upto: i64) {
    if !is_waited_for {
        return is_counted(kept, list, upto).await;
    }
    kept.server.upto = upto - 1;
    assert!(kept.server.restates(beside, &answer(vec![], None)).await, "the server follows the question");
    kept.reactor.is_counted(&query_hash(list), upto).await;
    kept.is_done().await;
}

/// Whether a list is read by itself, and whether the client waits for the host
/// when that counts.
const WAYS: [(bool, bool); 4] = [(true, true), (true, false), (false, true), (false, false)];

/// The host keeps my notes that say "now" too, which are these as of the
/// server's next transaction. It asks for what changed of them, and is not
/// answered: so that list is not counted, and hears of single rows alone.
async fn keeps_now_too(kept: &mut Kept, notes: &[u32]) -> watch::Receiver<QueryState> {
    let hash = query_hash(&now());
    let shown = kept.reactor.follow(now(), "at", false).await;
    kept.server.answers(&now(), mine_say_now(notes)).await;
    kept.reactor.ask_beside(&hash, "changes", since(3)).await;
    for n in [2, 3] {
        kept.reactor.ask_beside(&hash, &format!("note {n}"), one(n)).await;
    }
    kept.server.hears().await;
    kept.reactor.stand_by(&hash).await;
    kept.looks();
    shown
}

/// The first answer to one of the host's questions, as of this transaction.
async fn is_answered(kept: &mut Kept, question: &Value, result: Value, upto: i64) -> ServerAnswer {
    kept.server.upto = upto - 1;
    kept.server.answers(question, result).await;
    kept.said()
}

/// Note 2 is among the notes that changed, as of this transaction. It says
/// what it did all along.
async fn note_2_comes_as_it_was(kept: &mut Kept, upto: i64) -> ServerAnswer {
    kept.server.upto = upto - 1;
    assert!(kept.server.restates(&since(1), &mine_say_now(&[2])).await, "the server follows the question");
    kept.said()
}

/// Nobody but the host keeps the answer of a list that is counted. It says
/// how its rows are as of its last count, and how one is that was joined
/// since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_counted_list_is_a_witness_as_far_as_it_is_counted() {
    for (is_alone, is_waited_for) in WAYS {
        let mut kept = of_every_note().await;
        let _shown = keeps_now_too(&mut kept, &[1]).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        list.shows(&kept.server.device, &[1], "counted before").await;

        let said = note_2_comes_as_it_was(&mut kept, 6).await;
        assert_eq!(kept.joins(&said, &[2], &[]).await, Joined::NothingNew);
        list.shows(&kept.server.device, &[1, 2], "a row is joined").await;
        is_said_to_stand(&mut kept, 6).await;
        assert_eq!(kept.upto().await, Some(6));
        list.shows(&kept.server.device, &[1, 2], "a frame that brings nothing says nothing of the others").await;
        is_counted_while(is_waited_for, &mut kept, (&every(), &since(1)), 6).await;
        list.shows(&kept.server.device, &[1, 2, 3], "counted since").await;

        // The list's own word about a note is newer, until a later count.
        let said = is_answered(&mut kept, &one(3), say(&[(3, ME, "later")]), 7).await;
        assert_eq!(kept.joins_to(&query_hash(&now()), &said, &[], &[note(3)], vec![]).await, Joined::NothingNew);
        list.shows(&kept.server.device, &[1, 2], "the list is told that it lacks note 3").await;
        is_counted_while(is_waited_for, &mut kept, (&every(), &since(1)), 7).await;
        list.shows(&kept.server.device, &[1, 2], "counted by the same number").await;
        is_said_to_stand(&mut kept, 8).await;
        list.shows(&kept.server.device, &[1, 2], "a later frame, and no count").await;
        is_counted_while(is_waited_for, &mut kept, (&every(), &since(1)), 8).await;
        list.shows(&kept.server.device, &[1, 2, 3], "counted by a later one").await;
        let words = kept.server.device.durable.read(|tx| Ok(tx.beside.words_of_one())).await;
        assert_eq!(words.expect("read"), 0, "the count says more than the word about note 2");
    }
}

/// Note 2 is given away just when the server works out the answers of one
/// frame. The list's own lacks it. The list of every note was worked out
/// before, is counted by the same number, and has yet to hear of it: the note
/// stays away, also when the connection breaks right there. The next count is
/// of a later frame, which knows all that this one did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_does_not_bring_back_a_row_that_just_left() {
    for is_alone in [true, false] {
        for (is_of_the_row, goes_on) in [(true, true), (true, false), (false, true), (false, false)] {
            let when = |what: &str| format!("{what}, told of the row alone: {is_of_the_row}");
            let mut kept = of_every_note().await;
            let hash = query_hash(&now());
            let _shown = match is_of_the_row {
                true => keeps_now_too(&mut kept, &[1, 2, 3]).await,
                false => kept.server.opens(&now(), mine_say_now(&[1, 2, 3])).await,
            };
            let mut list = Reader::opens(&kept.server.device, is_alone).await;
            list.shows(&kept.server.device, &[1, 2, 3], &when("at first")).await;
            if is_of_the_row {
                let said = is_answered(&mut kept, &one(2), say(&[(2, THEM, "now")]), 6).await;
                assert_eq!(kept.joins_to(&hash, &said, &[], &[note(2)], vec![]).await, Joined::Here);
                kept.goes_on(6).await;
            } else {
                kept.server.upto = 5;
                assert!(kept.server.restates(&now(), &mine_say_now(&[1, 3])).await);
            }
            list.shows(&kept.server.device, &[1, 3], &when("it left")).await;
            kept.is_done().await;
            assert_eq!(kept.upto().await, Some(6));
            kept.reactor.is_counted(&query_hash(&every()), 6).await;
            list.shows(&kept.server.device, &[1, 3], &when("counted by the same number")).await;
            if goes_on {
                is_counted(&mut kept, &every(), 7).await;
                list.shows(&kept.server.device, &[1, 2, 3], &when("counted by a later one")).await;
            } else {
                kept.server.opens_a_session().await;
                list.shows(&kept.server.device, &[1, 3], &when("the connection broke")).await;
            }
        }
    }
}

/// Two lists were told of note 2 by words of one number: that it is in the
/// one, as it was, and that it left the other. It is shown, whichever word
/// comes first, and whether the first list is counted since or not. Of note 3
/// that one tells as far as it is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_words_about_a_row_the_one_that_has_it_is_believed() {
    let hash = query_hash(&now());
    for (is_alone, comes_first, counted) in [
        (true, true, true),
        (true, true, false),
        (true, false, true),
        (true, false, false),
        (false, true, true),
        (false, true, false),
        (false, false, true),
        (false, false, false),
    ] {
        let mut kept = of_every_note().await;
        let _shown = keeps_now_too(&mut kept, &[1, 2]).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        list.shows(&kept.server.device, &[1, 2], "at first").await;
        let has_it = note_2_comes_as_it_was(&mut kept, 6).await;
        let lacks_it = is_answered(&mut kept, &one(2), say(&[(2, ME, "later")]), 6).await;
        for is_the_witness in [comes_first, !comes_first] {
            if !is_the_witness {
                assert_eq!(kept.joins_to(&hash, &lacks_it, &[], &[note(2)], vec![]).await, Joined::Here);
                continue;
            }
            assert_eq!(kept.joins(&has_it, &[2], &[]).await, Joined::NothingNew);
            if counted {
                kept.is_done().await;
                assert_eq!(kept.upto().await, Some(6));
                kept.reactor.is_counted(&query_hash(&every()), 6).await;
            }
        }
        let when = format!("the one that has it comes first: {comes_first}, and is counted: {counted}");
        let shown: &[u32] = if counted { &[1, 2, 3] } else { &[1, 2] };
        list.shows(&kept.server.device, shown, &when).await;
    }
}

/// A list can speak for one row alone: it was counted before the other's last
/// word, and note 2 was joined to it since. What it told of that note stands
/// when it closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_list_told_of_one_row_stands_when_it_closes() {
    for is_alone in [true, false] {
        let mut kept = of_every_note().await;
        let _shown = kept.server.opens(&now(), mine_say_now(&[1])).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        let said = note_2_comes_as_it_was(&mut kept, 6).await;
        assert_eq!(kept.joins(&said, &[2], &[]).await, Joined::NothingNew);
        list.shows(&kept.server.device, &[1, 2], "it is joined").await;
        kept.server.closes(&every()).await;
        list.shows(&kept.server.device, &[1, 2], "the list of every note closes").await;
        assert!(kept.server.restates(&now(), &mine_say_now(&[1, 4])).await);
        list.shows(&kept.server.device, &[1, 4], "the other has a word of its own").await;
    }
}

/// The host of a list has looked at all that changed until the list is counted.
/// So a later count ends what a witness told as well, once that has closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_count_ends_what_a_witness_told() {
    let all_but = json!({"notes": {"$": {"where": {"text": {"$not": "never"}}}}});
    for (is_alone, is_waited_for) in WAYS {
        let mut kept = of_every_note().await;
        let _shown = keeps_now_too(&mut kept, &[1]).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        let witness = kept.server.opens(&all_but, mine_say_now(&[1, 2, 3])).await;
        list.shows(&kept.server.device, &[1, 2, 3], "a screen has them all").await;
        kept.server.closes(&all_but).await;
        kept.server.closes(&every()).await;
        drop(witness);
        for (upto, question) in [(8, since(3)), (9, one(2)), (10, one(3))] {
            is_answered(&mut kept, &question, answer(vec![], None), upto).await;
            list.shows(&kept.server.device, &[1, 2, 3], &format!("{question} is answered")).await;
        }
        kept.reactor.is_current(&query_hash(&now()), 1).await;
        is_said_to_stand(&mut kept, 11).await;
        list.shows(&kept.server.device, &[1, 2, 3], "the server goes on, and nobody has counted the list").await;
        is_counted_while(is_waited_for, &mut kept, (&now(), &since(3)), 12).await;
        list.shows(&kept.server.device, &[1], "the list is counted").await;
    }
}

/// The word about one row ends what a witness told of that row before it
/// closed, and nothing of the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lists_own_word_about_a_row_ends_what_a_witness_told_of_it() {
    for is_alone in [true, false] {
        let mut kept = of_every_note().await;
        let _shown = keeps_now_too(&mut kept, &[1]).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        let all_but = json!({"notes": {"$": {"where": {"text": {"$not": "never"}}}}});
        let witness = kept.server.opens(&all_but, mine_say_now(&[1, 2, 3])).await;
        list.shows(&kept.server.device, &[1, 2, 3], "a screen has them all").await;
        kept.server.closes(&all_but).await;
        drop(witness);
        list.shows(&kept.server.device, &[1, 2, 3], "it closes").await;
        let said = is_answered(&mut kept, &one(2), say(&[(2, ME, "later")]), 8).await;
        assert_eq!(kept.joins_to(&query_hash(&now()), &said, &[], &[note(2)], vec![]).await, Joined::NothingNew);
        list.shows(&kept.server.device, &[1, 3], "the list is told that it lacks note 2").await;
    }
}

/// A list has a note for what another screen was told of it after the list was
/// answered. The server's next word to the list is about that note alone, and
/// newer still: it is none of the list's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lists_own_word_about_a_row_is_held_against_what_was_told_before() {
    let third = json!({"notes": {"$": {"where": {"id": note(3)}, "fields": ["owner", "at", "text"]}}});
    for is_alone in [true, false] {
        let mut kept = of_every_note().await;
        let _shown = keeps_now_too(&mut kept, &[1]).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        let screen = kept.server.opens(&third, say(&[(3, ME, "later")])).await;
        assert!(kept.server.restates(&third, &say(&[(3, ME, "now")])).await);
        list.shows(&kept.server.device, &[1, 3], "a screen is told that note 3 says so again").await;
        kept.server.closes(&third).await;
        drop(screen);
        list.shows(&kept.server.device, &[1, 3], "it closes").await;
        let next = kept.server.upto + 1;
        let said = is_answered(&mut kept, &one(3), say(&[(3, ME, "later")]), next).await;
        assert_eq!(kept.joins_to(&query_hash(&now()), &said, &[], &[note(3)], vec![]).await, Joined::NothingNew);
        list.shows(&kept.server.device, &[1], "the list is told that it lacks note 3").await;
    }
}

/// The server of a new session can be behind the last one. A list that it
/// answers is as old as it says, and one that was counted since then knows
/// more. What the last server said as of a later number was the word of a
/// connection that is over. The first word of this one can be a frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_is_behind_a_count_goes_by_it() {
    for (by_a_frame, is_alone) in [(false, true), (false, false), (true, true), (true, false)] {
        let mut kept = of_every_note().await;
        is_counted(&mut kept, &every(), 105).await;
        kept.server.upto = 107;
        let _shown = kept.server.opens(&now(), mine_say_now(&[1, 2, 3])).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        list.shows(&kept.server.device, &[1, 2, 3], "up to 108").await;
        kept.server.upto = 109;
        assert!(kept.server.restates(&now(), &mine_say_now(&[1, 3])).await);
        list.shows(&kept.server.device, &[1, 3], "up to 110").await;
        kept.server.opens_a_session().await;
        list.shows(&kept.server.device, &[1, 3], "over the next connection").await;
        kept.server.upto = 103;
        match by_a_frame {
            true => assert!(kept.server.restates(&now(), &mine_say_now(&[1, 3])).await),
            false => kept.server.answers(&now(), mine_say_now(&[1, 3])).await,
        }
        list.shows(&kept.server.device, &[1, 2, 3], &format!("up to 104, by a frame: {by_a_frame}")).await;
    }
}

/// The numbers of two connections are not of one count. As of 110 note 2 left
/// the list, which was that server's word. The next one is behind it. The
/// list's answer lacks the note as of 107, and every note is counted up to 108
/// there: that is the later word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_last_connection_said_has_other_numbers() {
    for is_alone in [true, false] {
        let mut kept = of_every_note().await;
        is_counted(&mut kept, &every(), 105).await;
        kept.server.upto = 107;
        let _shown = kept.server.opens(&now(), mine_say_now(&[1, 2, 3])).await;
        let mut list = Reader::opens(&kept.server.device, is_alone).await;
        note_2_comes_as_it_was(&mut kept, 109).await;
        assert!(kept.server.restates(&now(), &mine_say_now(&[1, 3])).await);
        list.shows(&kept.server.device, &[1, 3], "up to 110").await;
        assert_eq!(kept.upto().await, Some(105), "the host of every note is at something");

        kept.server.opens_a_session().await;
        kept.server.upto = 106;
        kept.server.answers(&now(), mine_say_now(&[1, 3])).await;
        list.shows(&kept.server.device, &[1, 3], "up to 107").await;
        is_answered(&mut kept, &since(1), answer(vec![], None), 108).await;
        kept.is_current(2).await;
        kept.is_done().await;
        assert_eq!(kept.upto().await, Some(108));
        list.shows(&kept.server.device, &[1, 3], "its questions are answered up to 108").await;
        kept.reactor.is_counted(&query_hash(&every()), 108).await;
        list.shows(&kept.server.device, &[1, 2, 3], "every note is counted up to 108").await;
    }
}

// ---------------------------------------------------------------------------
// What is remembered
// ---------------------------------------------------------------------------

impl Device {
    /// Whether a list leaves out a row that a word about `other` may tell of,
    /// for all that is known without a look. If so each one costs a look.
    async fn is_looked_to(&self, other: &Value) -> bool {
        self.settles().await;
        let s = self.reactor.state.read().await;
        let says = s.queries[&query_hash(other)].coverage(s.catalogs.server().expect("a catalog"));
        let known = super::lock(&s.device.asked.known);
        known.contested.hears(&says)
    }
}

/// A list is looked at for the rows that it leaves out, and for no longer than
/// that: until it has the row again, or the row does not look like one of its
/// own any more, or is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_list_lacks_no_more_is_forgotten() {
    let (own, all) = (now(), every());
    let device = Device::new().await;
    without_note_2(&device).await;
    let mut list = Reader::opens(&device, true).await;
    device.answered(&all, mine_say_now(&[1, 2, 3]), 6).await;
    list.shows(&device, &[1, 2, 3], "every note is asked for").await;
    assert!(device.is_looked_to(&all).await, "the list's own answer lacks note 2");

    // It has the note again.
    device.goes_on(vec![(&own, mine_say_now(&[1, 2, 3]))], 7).await;
    list.shows(&device, &[1, 2, 3], "the list's own answer has it").await;
    assert!(!device.is_looked_to(&all).await, "the list has all that is its own");
    let and_theirs = say(&[(1, ME, "now"), (2, ME, "now"), (3, ME, "now"), (15, THEM, "now")]);
    device.goes_on(vec![(&all, and_theirs)], 8).await;
    assert_eq!(device.told().await, Some(vec![15]), "nothing is news of note 2");

    // The note is given away.
    let given_away = say(&[(1, ME, "now"), (2, THEM, "now"), (3, ME, "now")]);
    device.goes_on(vec![(&own, mine_say_now(&[1, 3])), (&all, given_away)], 9).await;
    list.shows(&device, &[1, 3], "it is given away").await;
    assert!(!device.is_looked_to(&all).await, "it does not look like one of the list's");

    // Note 3 is no more, and a host that reads the list whole asks for no
    // note by its id.
    device.goes_on(vec![(&own, mine_say_now(&[1])), (&all, mine_say_now(&[1]))], 10).await;
    assert_eq!(device.read(list_of_now()).await, [1]);
    assert!(device.is_looked_to(&all).await, "nobody has looked");
    device.goes_on(vec![(&own, mine_say_now(&[1, 4])), (&all, mine_say_now(&[1, 4]))], 11).await;
    assert_eq!(device.read(list_of_now()).await, [1, 4]);
    assert!(!device.is_looked_to(&all).await, "nothing is left of it here");
}
