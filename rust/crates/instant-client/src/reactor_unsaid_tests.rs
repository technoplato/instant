//! What a list shows of the rows that its answer does not hold and that the
//! server tells it nothing of.
//!
//! The server goes on with a question by what its last answer looked at. It
//! tells it each change of a row that the answer holds. Of the rows that it
//! does not hold it watches one of the question's conditions alone, for the
//! others were looked at in the rows that met that one:
//!
//! ```text
//!   my notes that say "now"             the answer holds note 1
//!     another device makes note 3, which is mine and says "now"      told
//!     it has note 2, which was mine before, say "now"                told to nobody
//!   the first ten of my notes
//!     it moves note 12 to the front                                  told to nobody
//! ```
//!
//! So a frame that does not name a question says that what its answer holds
//! is as it was, and nothing of what it lacks. Of that the question's own
//! last word speaks alone. A row that came to be one of its rows by
//! something the device was told since, by another question or as the server
//! took a write of its own, is shown until the question's next word.
//!
//! What a question asks for may lie in another row than its own. That row
//! changes then, and the question's says what it said. A host reads again
//! what it is told of: so it is told of both.
//!
//! Of the rows that a question shows under others it is told each link that
//! those come to have or to lose. What is asked for there comes behind the
//! link, and is one of the things that nobody tells it.

use std::sync::Mutex;

use instant_core::compact::Eid;
use serde_json::{json, Value};

use super::by_hand::{answer, board, by_place, is_board, number_of, says, Device};
use super::tests::{fact, note, temp_dir};
use crate::persist::device::{Follow, Scope};
use crate::persist::page::{Page, Pred, Scalar};
use crate::reactor::query_hash;

pub(super) const ME: &str = "me";
pub(super) const THEM: &str = "them";

/// Every note, and all it says.
pub(super) fn every() -> Value {
    json!({"notes": {}})
}

/// The notes that meet `conditions` by their place, and nothing else of them.
pub(super) fn by_their_place(conditions: Value) -> Value {
    json!({"notes": {"$": {"where": conditions, "order": {"at": "asc"}, "fields": ["at"]}}})
}

/// My notes that say "now".
pub(super) fn now() -> Value {
    by_their_place(json!({"and": [{"owner": ME}, {"text": "now"}]}))
}

fn text(of: fn(String, Scalar) -> Pred, value: &str) -> Pred {
    of("notes/text".to_string(), Scalar::Text(value.to_string()))
}

fn is(attr: String, value: Scalar) -> Pred {
    Pred::Eq { attr, value, one: true }
}

fn is_not(attr: String, value: Scalar) -> Pred {
    Pred::Ne { attr, value, one: true }
}

/// How a host reads the device for `question`, which has the store say which
/// notes of `scope` meet `pred`.
pub(super) fn listing(question: &Value, scope: Scope, pred: Option<Pred>) -> Scope {
    let page = Page { pred, order: Some(by_place(false)), ..Page::default() };
    scope.paged(page).for_question(&query_hash(question), Some(by_place(false)))
}

pub(super) fn mine() -> Scope {
    Scope::of("notes").with("notes/owner", json!(ME))
}

pub(super) fn list_of_now() -> Scope {
    listing(&now(), mine(), Some(text(is, "now")))
}

/// All there is of these notes: each at the place of its number, whose it is
/// and what it says.
pub(super) fn say(notes: &[(u32, &str, &str)]) -> Value {
    let all = |(n, owner, text): &(u32, &str, &str)| {
        says(&note(*n), vec![("notes/owner", json!(owner)), ("notes/at", json!(n)), ("notes/text", json!(text))])
    };
    answer(notes.iter().map(all).collect(), None)
}

/// Notes of mine that say "now".
pub(super) fn mine_say_now(notes: &[u32]) -> Value {
    say(&notes.iter().map(|n| (*n, ME, "now")).collect::<Vec<_>>())
}

impl Device {
    /// `list`, which is for `question`, shows these of the notes 1 to 9,
    /// whichever way it is read.
    pub(super) async fn lists(&self, list: &Scope, question: &Value, notes: &[u32], when: &str) {
        assert_eq!(self.read(list.clone()).await, notes, "{when}, read by its scope");
        let all: Vec<u32> = (1..10).collect();
        assert_eq!(self.by_id(&all, Some(question)).await, notes, "{when}, read by their ids");
    }
}

/// Note 2 comes to say "now". By that it meets the later of two conditions,
/// or one of two that are as good. The question about every note is told, and
/// the list is not. The list shows the note until it has a word of its own,
/// and that has it or, another device having given the note away since, not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_comes_by_a_later_condition_is_shown_until_the_lists_next_word() {
    let is_mine = is("notes/owner".to_string(), Scalar::Text(ME.to_string()));
    let of_either = Pred::Or(vec![is_mine, text(is, "now")]);
    for (conditions, scope, pred, owner) in [
        (json!({"and": [{"owner": ME}, {"text": "now"}]}), mine(), text(is, "now"), ME),
        (json!({"owner": ME, "text": {"$not": "later"}}), mine(), text(is_not, "later"), ME),
        (json!({"or": [{"owner": ME}, {"text": "now"}]}), Scope::of("notes"), of_either, THEM),
    ] {
        let question = by_their_place(conditions);
        let list = listing(&question, scope, Some(pred));
        for is_in_it in [true, false] {
            let device = Device::new().await;
            let every_note = |second| say(&[(1, ME, "now"), (2, owner, second), (3, THEM, "later")]);
            device.answered(&every(), every_note("later"), 5).await;
            device.answered(&question, mine_say_now(&[1]), 5).await;
            device.lists(&list, &question, &[1], "at first").await;
            device.told().await;

            device.goes_on(vec![(&every(), every_note("now"))], 8).await;
            assert_eq!(device.told().await, Some(vec![2]), "{question}");
            for upto in [9, 12] {
                device.lists(&list, &question, &[1, 2], &format!("{question} up to {upto}")).await;
                device.goes_on(vec![], upto).await;
                assert_eq!(device.told().await, Some(vec![]), "{question}, up to {upto}");
            }
            device.lists(&list, &question, &[1, 2], "still").await;

            // Nobody asks for every note any more. Note 4 is another one that
            // is mine and says "now": of that the list is told.
            device.closes(&every()).await;
            let next: &[(u32, &str, &str)] = match is_in_it {
                true => &[(1, ME, "now"), (2, owner, "now"), (4, ME, "now")],
                false => &[(1, ME, "now"), (4, ME, "now")],
            };
            device.goes_on(vec![(&question, say(next))], 14).await;
            assert_eq!(device.told().await, Some(vec![2, 4]), "{question}");
            let shown: &[u32] = if is_in_it { &[1, 2, 4] } else { &[1, 4] };
            device.lists(&list, &question, shown, "by its own word").await;
        }
    }
}

/// This device itself has a note of mine say "now". The server takes the
/// write, and goes on, and tells the list nothing of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_a_write_brings_in_by_a_later_condition_stays_when_it_is_taken() {
    let (list, question) = (list_of_now(), now());
    // It may not say as which transaction.
    for taken_as in [Some(8), None] {
        let device = Device::new().await;
        device.answered(&every(), say(&[(1, ME, "now"), (2, ME, "later")]), 5).await;
        device.closes(&every()).await;
        device.answered(&question, mine_say_now(&[1]), 5).await;
        device.lists(&list, &question, &[1], "at first").await;
        device.told().await;

        device.writes(json!([["add-triple", note(2), "notes/text", "now"]])).await;
        assert_eq!(device.told().await, Some(vec![2]));
        device.lists(&list, &question, &[1, 2], "written").await;
        device.takes(taken_as).await;
        device.told().await;
        device.lists(&list, &question, &[1, 2], "taken").await;
        for upto in [6, 7, 8, 9] {
            device.goes_on(vec![], upto).await;
            assert_eq!(device.told().await, Some(vec![]), "up to {upto}");
            device.lists(&list, &question, &[1, 2], &format!("taken as {taken_as:?}, up to {upto}")).await;
        }
    }
}

/// Another device gave note 2 away. The answer that let go of it says no
/// more of that than that the note is not there, and the device's row says
/// still that it is mine. A new place of the note is no news of whose it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_question_does_not_ask_for_brings_no_row_back() {
    let one = json!({"notes": {"$": {"where": {"id": note(2)}, "fields": ["at"]}}});
    let stands_at = |at: u32| answer(vec![says(&note(2), vec![("notes/at", json!(at))])], None);
    let my_notes = by_their_place(json!({"owner": ME}));
    let list_of_mine = listing(&my_notes, mine(), None);
    for (question, list) in [(my_notes, list_of_mine), (now(), list_of_now())] {
        for is_asked_before in [true, false] {
            let device = Device::new().await;
            device.answered(&every(), mine_say_now(&[1, 2, 3]), 5).await;
            device.closes(&every()).await;
            if is_asked_before {
                device.answered(&one, stands_at(2), 5).await;
            }
            device.answered(&question, mine_say_now(&[1, 2, 3]), 5).await;
            device.lists(&list, &question, &[1, 2, 3], "at first").await;
            device.told().await;
            device.goes_on(vec![(&question, mine_say_now(&[1, 3]))], 6).await;
            assert_eq!(device.told().await, Some(vec![2]));

            match is_asked_before {
                true => device.goes_on(vec![(&one, stands_at(20))], 8).await,
                false => device.answered(&one, stands_at(20), 8).await,
            }
            assert_eq!(device.told().await, Some(vec![2]));
            assert_eq!(device.row(&note(2)).await["at"], [json!(20)]);
            device.lists(&list, &question, &[1, 3], &format!("{question} once it is moved")).await;
        }
    }
}

/// Which rows a page holds is decided by what it is ordered by too. Of a row
/// that is moved to before its end the server tells it nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_is_moved_into_a_page_is_shown_until_its_next_word() {
    let mut question = by_their_place(json!({"owner": ME}));
    question["notes"]["$"]["limit"] = json!(2);
    let list = listing(&question, mine(), None);
    let standing = |n: u32, place: u32| {
        says(&note(n), vec![("notes/owner", json!(ME)), ("notes/at", json!(place)), ("notes/text", json!("a text"))])
    };
    // Notes 1 and 5 are the page, and more follow.
    let page = |second: u32| {
        let at = |n: u32| json!([note(n), "notes/at", n, 1]);
        let ends = json!({"start-cursor": at(1), "end-cursor": at(second),
                          "has-next-page?": true, "has-previous-page?": false});
        answer(vec![standing(1, 1), standing(second, second)], Some(ends))
    };
    let every_note = |ninth: u32| answer(vec![standing(1, 1), standing(5, 5), standing(9, ninth)], None);
    let device = Device::new().await;
    device.answered(&every(), every_note(9), 5).await;
    device.answered(&question, page(5), 5).await;
    device.lists(&list, &question, &[1, 5, 9], "9 lies past the end").await;
    device.told().await;

    device.goes_on(vec![(&every(), every_note(3))], 8).await;
    assert_eq!(device.told().await, Some(vec![9]));
    device.goes_on(vec![], 9).await;
    assert_eq!(device.told().await, Some(vec![]));
    device.lists(&list, &question, &[1, 5, 9], "9 lies before the end").await;

    // Another device takes it away again, and makes note 4: the page's next
    // word lets go of it.
    device.closes(&every()).await;
    device.goes_on(vec![(&question, page(4))], 10).await;
    device.told().await;
    device.lists(&list, &question, &[1, 4, 5], "5 lies past the end").await;
}

/// A row that says nothing of what a condition asks for is as new as
/// anything of it. For the server tells a question that asks for what is not
/// there of each row that comes to meet it: a frame that names no such row
/// says that there is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_lost_what_a_condition_asks_for_goes_when_the_answer_has_passed_it() {
    let question = by_their_place(json!({"and": [{"owner": ME}, {"text": {"$isNull": true}}]}));
    let list = listing(&question, mine(), Some(Pred::Null { attr: "notes/text".to_string(), one: true }));
    let one = json!({"notes": {"$": {"where": {"id": note(2)}}}});
    let without_a_text = |n: u32| says(&note(n), vec![("notes/owner", json!(ME)), ("notes/at", json!(n))]);
    let device = Device::new().await;
    device.answered(&every(), mine_say_now(&[1, 2]), 4).await;
    device.closes(&every()).await;
    device.answered(&question, answer(vec![], None), 5).await;
    device.lists(&list, &question, &[], "at first").await;
    device.told().await;

    device.answered(&one, answer(vec![without_a_text(2)], None), 8).await;
    assert_eq!(device.told().await, Some(vec![2]));
    device.closes(&one).await;
    device.lists(&list, &question, &[2], "its text is gone").await;
    device.goes_on(vec![], 7).await;
    assert_eq!(device.told().await, Some(vec![]));
    device.goes_on(vec![], 8).await;
    assert_eq!(device.told().await, Some(vec![2]));
    device.lists(&list, &question, &[], "the server had it to tell, and did not").await;
}

/// Note 2 was pinned to board 1, whose row said so. Nothing that is left
/// here says since when it is pinned to none. An open list of such notes is
/// told of it by the server. One that was closed meanwhile shows the note
/// until the server says something.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_lost_its_only_link_is_shown_until_the_server_speaks() {
    let boards = json!({"boards": {}});
    let pinning = |notes: &[u32]| {
        let pins = notes.iter().map(|n| ("boards/pins", json!(note(*n))));
        let named = std::iter::once(("boards/name", json!("a board")));
        answer(vec![says(&board(1), named.chain(pins).collect())], None)
    };
    let question = by_their_place(json!({"pinnedTo": {"$isNull": true}}));
    // The store says who may be shown, and the host who is pinned.
    let list = listing(&question, Scope::of("notes"), None);
    let speaks = [(None, &[1, 2][..]), (Some(&[1, 2][..]), &[1, 2][..]), (Some(&[1][..]), &[1][..])];
    for (its_answer, shown) in speaks {
        let device = Device::new().await;
        device.answered(&every(), mine_say_now(&[1, 2]), 5).await;
        device.closes(&every()).await;
        device.answered(&boards, pinning(&[2]), 5).await;
        device.answered(&question, mine_say_now(&[1]), 5).await;
        device.lists(&list, &question, &[1], "note 2 is pinned").await;
        device.closes(&question).await;

        device.goes_on(vec![(&boards, pinning(&[]))], 8).await;
        device.lists(&list, &question, &[1, 2], "nobody asks for it").await;
        device.reactor.subscribe(question.clone()).await;
        device.lists(&list, &question, &[1, 2], "it is asked for again").await;
        if let Some(notes) = its_answer {
            device.answers(&question, mine_say_now(notes), 9).await;
        }
        device.lists(&list, &question, shown, &format!("answered with {its_answer:?}")).await;
    }
}

/// Note 2 is pinned to nothing, and another question is told of it. Its own
/// row says as of when that is so. The list, which hears each frame, shows it
/// until one is as new: the server had it to tell by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_nobody_links_to_is_shown_until_a_frame_is_as_new() {
    let question = by_their_place(json!({"pinnedTo": {"$isNull": true}}));
    let list = listing(&question, Scope::of("notes"), None);
    let device = Device::new().await;
    device.answered(&question, mine_say_now(&[1]), 5).await;
    device.goes_on(vec![], 6).await;
    device.lists(&list, &question, &[1], "at first").await;
    device.told().await;

    device.answered(&every(), mine_say_now(&[1, 2]), 8).await;
    device.closes(&every()).await;
    assert_eq!(device.told().await, Some(vec![2]));
    device.lists(&list, &question, &[1, 2], "it is newer than the last frame").await;
    device.goes_on(vec![], 7).await;
    device.lists(&list, &question, &[1, 2], "it is newer than this one, too").await;
    device.goes_on(vec![], 8).await;
    device.lists(&list, &question, &[1], "the server had it to tell, and did not").await;
}

/// What a device does to a note or a board.
#[derive(Clone, Debug)]
pub(super) enum News {
    Says(String, &'static str, Value),
    /// It says a value of an attribute no more.
    Drops(String, &'static str, Value),
    Goes(String),
}

impl News {
    fn of(&self) -> &str {
        match self {
            News::Says(id, ..) | News::Drops(id, ..) | News::Goes(id) => id,
        }
    }

    /// As a write of this device's.
    fn steps(&self) -> Value {
        match self {
            News::Says(id, attr, value) => json!([["add-triple", id, attr, value]]),
            News::Drops(id, attr, value) => json!([["retract-triple", id, attr, value]]),
            News::Goes(id) => json!([["delete-entity", id, if is_board(id) { "boards" } else { "notes" }]]),
        }
    }

    /// As it is told of `rows`.
    fn over(&self, rows: &mut Vec<(String, Vec<(&'static str, Value)>)>) {
        for (id, facts) in rows.iter_mut() {
            match self {
                News::Says(of, attr, value) if of == id => {
                    facts.retain(|(held, _)| held != attr || *attr == "boards/pins");
                    facts.push((*attr, value.clone()));
                }
                News::Drops(of, attr, value) if of == id => facts.retain(|fact| *fact != (*attr, value.clone())),
                News::Goes(of) => facts.retain(|(_, value)| value != of),
                _ => {}
            }
        }
        rows.retain(|(id, _)| !matches!(self, News::Goes(of) if of == id));
    }
}

/// The question about all notes and the one about all boards, with their
/// answers once `news` came. Notes 1 and 2 are mine. Note 1 is on board 8 and
/// pinned to it, which is called "first". Notes 2 and 3 are on board 9, the
/// "second", and 2 and 5 are pinned to that. On board 7 there is nothing.
/// All notes but 1 say "later".
pub(super) fn notes_and_boards(news: &[News]) -> [(Value, Value); 2] {
    let a_note = |n: u32, owner, text, on: Option<u32>| {
        let mut facts = vec![("notes/owner", json!(owner)), ("notes/at", json!(n)), ("notes/text", json!(text))];
        facts.extend(on.map(|on| ("notes/board", json!(board(on)))));
        (note(n), facts)
    };
    let a_board = |n, name, pins: &[u32]| {
        let pins = pins.iter().map(|n| ("boards/pins", json!(note(*n))));
        (board(n), std::iter::once(("boards/name", json!(name))).chain(pins).collect())
    };
    let mut rows = vec![
        a_note(1, ME, "now", Some(8)),
        a_note(2, ME, "later", Some(9)),
        a_note(3, THEM, "later", Some(9)),
        a_note(5, THEM, "later", None),
        a_board(7, "third", &[]),
        a_board(8, "first", &[1]),
        a_board(9, "second", &[2, 5]),
    ];
    news.iter().for_each(|news| news.over(&mut rows));
    let of = |boards| rows.iter().filter(move |(id, _)| is_board(id) == boards).map(|(id, facts)| says(id, facts.clone()));
    [(every(), answer(of(false).collect(), None)), (json!({"boards": {"pins": {}}}), answer(of(true).collect(), None))]
}

/// Note 2 is mine. It comes to meet the other condition by what a board is
/// called or who is pinned to that, or by what another note says that a board
/// leads to; and it comes to meet it no more. So it does by the word of
/// another device, that the questions about all notes and boards are told and
/// the list is not, and by this device's own. Whoever is told of the change
/// is told of note 2 with it, and of the others that lie as it does. By that
/// a host shows it, or finds by what the rows say that it is not one of them
/// any more. A change that nobody asks for is told alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_comes_or_goes_by_what_another_one_says_is_named_with_it() {
    type Story = (Value, Vec<(News, &'static [u32], Option<&'static [u32]>)>);
    let called = |n, name: &str| News::Says(board(n), "boards/name", json!(name));
    let says_now = |n| News::Says(note(n), "notes/text", json!("now"));
    let pins = |on, n| News::Says(board(on), "boards/pins", json!(note(n)));
    let unpins = |on, n| News::Drops(board(on), "boards/pins", json!(note(n)));
    let is_on = |n, on| News::Says(note(n), "notes/board", json!(board(on)));
    let is_first = || called(9, "first");
    const COMES: Option<&[u32]> = Some(&[1, 2]);
    const STAYS_AWAY: Option<&[u32]> = Some(&[1]);
    // The rows say it, and the store does not have to.
    const GOES: Option<&[u32]> = None;
    // What is asked beside "mine". Of each change: who is told of, and what
    // the store lets the list show from then on.
    let stories: Vec<Story> = vec![
        (json!({"board.name": "first"}), vec![(is_first(), &[2, 3, 9], COMES), (called(9, "last"), &[2, 3, 9], GOES)]),
        (json!({"board.name": "first"}), vec![(is_first(), &[2, 3, 9], COMES), (News::Goes(board(9)), &[2, 3, 9], GOES)]),
        (json!({"pinnedTo.name": "first"}), vec![(is_first(), &[2, 5, 9], COMES), (unpins(9, 2), &[2, 5, 9], GOES)]),
        (json!({"pinnedTo.name": "first"}), vec![(is_first(), &[2, 5, 9], COMES), (News::Goes(board(9)), &[2, 3, 5, 9], GOES)]),
        (json!({"pinnedTo.name": "first"}), vec![(pins(7, 2), &[2, 7], GOES), (called(7, "first"), &[2, 7], COMES)]),
        (json!({"board.pins.text": "now"}), vec![(says_now(5), &[2, 3, 5], COMES), (unpins(9, 5), &[2, 3, 9], GOES)]),
        (json!({"pinnedTo.notes.text": "now"}), vec![(says_now(3), &[2, 3, 5], COMES), (News::Goes(note(3)), &[2, 3, 5], GOES)]),
        (
            json!({"pinnedTo.notes.text": "now"}),
            vec![(is_on(5, 9), &[2, 5], GOES), (says_now(5), &[2, 5], COMES), (News::Goes(note(5)), &[2, 5, 9], GOES)],
        ),
        (json!({"board.notes.text": "now"}), vec![(is_on(1, 9), &[1, 2, 3], COMES), (is_on(1, 7), &[1, 2, 3], GOES)]),
        (json!({"board.name": "first"}), vec![(News::Says(note(5), "notes/at", json!(20)), &[5], STAYS_AWAY)]),
        (json!({"pinnedTo.notes.text": "now"}), vec![(is_first(), &[9], STAYS_AWAY)]),
    ];
    let differs: Mutex<Vec<String>> = Mutex::default();
    let is_right = |is: String, is_meant: String, when: String| {
        if is != is_meant {
            differs.lock().unwrap().push(format!("{when}: {is}, not {is_meant}"));
        }
    };
    for (asked, story) in stories {
        let question = by_their_place(json!({"and": [{"owner": ME}, asked]}));
        // The store says who may be shown, and the host who is on what.
        let list = listing(&question, mine(), None);
        let begins = || async {
            let device = Device::new().await;
            for (asked, result) in notes_and_boards(&[]) {
                device.answered(&asked, result, 5).await;
            }
            device.answered(&question, mine_say_now(&[1]), 5).await;
            device.lists(&list, &question, &[1], "at first").await;
            device.told().await;
            device
        };
        let is_so = |device: Device, told: &'static [u32], shown: Option<&'static [u32]>, when: String| {
            let (list, question, is_right) = (list.clone(), question.clone(), &is_right);
            async move {
                let when = format!("{question}, {when}");
                let is_told = device.told().await.expect("each by itself");
                is_right(format!("{is_told:?}"), format!("{told:?}"), format!("{when}, told"));
                if let Some(shown) = shown {
                    let (by_scope, by_id) = (device.read(list).await, device.by_id(&[1, 2], Some(&question)).await);
                    is_right(format!("{by_scope:?}"), format!("{shown:?}"), format!("{when}, by its scope"));
                    is_right(format!("{by_id:?}"), format!("{shown:?}"), format!("{when}, by their ids"));
                }
                device
            }
        };
        // As of each change: what the answers are that it makes others.
        let news: Vec<News> = story.iter().map(|(news, ..)| news.clone()).collect();
        let made_others: Vec<Vec<(Value, Value)>> = (0..story.len())
            .map(|at| {
                let (before, after) = (notes_and_boards(&news[..at]), notes_and_boards(&news[..=at]));
                after.into_iter().zip(before).filter(|(after, before)| after != before).map(|(after, _)| after).collect()
            })
            .collect();
        let others = |at: usize| made_others[at].iter().map(|(asked, result)| (asked, result.clone())).collect();

        let mut device = begins().await;
        for (at, (what, told, shown)) in story.iter().enumerate() {
            let upto = 8 + 2 * at as i64;
            device.goes_on(others(at), upto).await;
            device = is_so(device, *told, *shown, format!("{what:?} by another question's word")).await;
            device.goes_on(vec![], upto + 1).await;
            let told = device.told().await.expect("each by itself");
            is_right(format!("{told:?}"), "[]".into(), format!("{question}, after {what:?} by another question's word"));
        }

        let mut device = begins().await;
        for (at, (what, told, shown)) in story.iter().enumerate() {
            let upto = 8 + 2 * at as i64;
            device.writes(what.steps()).await;
            device = is_so(device, *told, *shown, format!("{what:?} written")).await;
            device.takes(Some(upto)).await;
            device = is_so(device, *told, *shown, format!("{what:?} taken")).await;
            // That read found the write gone from the line, and says so once.
            device.told().await;
            device.goes_on(others(at), upto + 1).await;
            // The server says when it was made, which is the row's alone.
            let mut told = device.told().await.expect("each by itself");
            told.retain(|n| *n != number_of(what.of()));
            is_right(format!("{told:?}"), "[]".into(), format!("{question}, after {what:?} written here"));
        }

        // All of them wait. The last is taken back first.
        let mut device = begins().await;
        let mut waiting = Vec::new();
        for (what, told, shown) in &story {
            waiting.push(device.writes(what.steps()).await);
            device = is_so(device, *told, *shown, format!("{what:?} waiting")).await;
        }
        for at in (0..story.len()).rev() {
            let (what, told, _) = &story[at];
            let shown = if at == 0 { STAYS_AWAY } else { story[at - 1].2 };
            device.reactor.discard_waiting(&[waiting.remove(at)]).await.expect("taken back");
            device = is_so(device, *told, shown, format!("{what:?} taken back")).await;
        }
    }
    let differs = differs.into_inner().unwrap();
    assert!(differs.is_empty(), "{}", differs.join("\n"));
}

/// Every board, and under each the notes that `label` leads to and that are as
/// `asked` there. With how a host reads the device for it.
pub(super) fn boards_with(label: &str, asked: &Value) -> (Value, Scope) {
    let mut options = asked.clone();
    options["fields"] = json!(["at"]);
    let question = json!({"boards": {label: {"$": options}}});
    let link = if label == "pins" { Follow::forward("boards/pins") } else { Follow::reverse("notes/board") };
    let list = Scope::of("boards").following(link).for_question(&query_hash(&question), None);
    (question, list)
}

/// Its answer when these are the notes, each with the board it is under.
pub(super) fn under_boards(label: &str, notes: &[(u32, u32)]) -> Value {
    let a_note = |(n, on): &(u32, u32)| {
        let link = (label == "notes").then(|| ("notes/board", json!(board(*on))));
        says(&note(*n), std::iter::once(("notes/at", json!(n))).chain(link).collect())
    };
    let a_board = |(on, name): (u32, &str)| {
        let pins = notes.iter().filter(|(_, under)| label == "pins" && *under == on);
        let pins = pins.map(|(n, _)| ("boards/pins", json!(note(*n))));
        says(&board(on), std::iter::once(("boards/name", json!(name))).chain(pins).collect())
    };
    let boards = [(7, "third"), (8, "first"), (9, "second")].map(a_board);
    answer(boards.into_iter().chain(notes.iter().map(a_note)).collect(), None)
}

impl Device {
    /// `list`, which is for `question`, shows these of the notes 1 to 9 under
    /// its boards, whichever way it is read.
    pub(super) async fn lists_under(&self, list: &Scope, question: &Value, notes: &[u32], when: &str) {
        assert_eq!(self.across(list.clone()).await, notes, "{question}, {when}, read by its scope");
        let all: Vec<u32> = (1..10).collect();
        assert_eq!(self.by_id(&all, Some(question)).await, notes, "{question}, {when}, read by their ids");
    }
}

/// A note lies under a board all along, and comes to be what is asked for
/// there: by what it says, by its place, or by what another note says. The
/// question about all notes is told, or this device did it, and the question
/// that it comes to is told nothing. It shows the note until it has a word of
/// its own, and that has the note or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_under_another_that_comes_by_what_is_asked_there_is_shown_until_the_next_word() {
    let says_now = |n| News::Says(note(n), "notes/text", json!("now"));
    let is_first = |n| News::Says(note(n), "notes/at", json!(0));
    type Under = &'static [(u32, u32)];
    // What is asked there, the notes there are at first, the news, who is told
    // of, and the notes that come.
    let stories: [(&str, Value, Under, News, &[u32], Under); 4] = [
        ("pins", json!({"where": {"text": "now"}}), &[(1, 8)], says_now(5), &[5], &[(5, 9)]),
        ("notes", json!({"where": {"text": "now"}}), &[(1, 8)], says_now(3), &[3], &[(3, 9)]),
        ("pins", json!({"order": {"at": "asc"}, "limit": 1}), &[(1, 8), (2, 9)], is_first(5), &[5], &[(5, 9)]),
        (
            "pins",
            json!({"where": {"pinnedTo.notes.text": "now"}}),
            &[(1, 8)],
            says_now(3),
            &[2, 3, 5],
            &[(2, 9), (5, 9)],
        ),
    ];
    for (label, asked, at_first, news, told, come) in stories {
        let (question, list) = boards_with(label, &asked);
        let numbers = |notes: &[(u32, u32)]| {
            let mut numbers: Vec<u32> = notes.iter().map(|(n, _)| *n).collect();
            numbers.sort_unstable();
            numbers
        };
        let both = [at_first, come].concat();
        for (by_its_own_hand, is_in_it) in [(false, true), (false, false), (true, true), (true, false)] {
            let device = Device::new().await;
            for (asked, result) in notes_and_boards(&[]) {
                device.answered(&asked, result, 5).await;
            }
            device.answered(&question, under_boards(label, at_first), 5).await;
            device.lists_under(&list, &question, &numbers(at_first), "at first").await;
            device.told().await;

            let [all_notes, _] = notes_and_boards(std::slice::from_ref(&news));
            let others = vec![(&all_notes.0, all_notes.1.clone())];
            if by_its_own_hand {
                device.writes(news.steps()).await;
                assert_eq!(device.told().await.as_deref(), Some(told), "{question}, written");
                // By its id the one written is handed over in any case, and
                // the host sees whether something leads to it.
                assert_eq!(device.across(list.clone()).await, numbers(&both), "{question}, written");
                assert_eq!(device.by_id(&numbers(come), Some(&question)).await, numbers(come), "{question}, written");
                device.takes(Some(8)).await;
                device.lists_under(&list, &question, &numbers(&both), "taken").await;
                device.goes_on(others, 9).await;
            } else {
                device.goes_on(others, 8).await;
                assert_eq!(device.told().await.as_deref(), Some(told), "{question}, by another question's word");
            }
            for upto in [10, 12] {
                device.lists_under(&list, &question, &numbers(&both), &format!("before {upto}")).await;
                device.told().await;
                device.goes_on(vec![], upto).await;
                assert_eq!(device.told().await, Some(vec![]), "{question}, up to {upto}");
            }
            device.lists_under(&list, &question, &numbers(&both), "still").await;

            let last = [if is_in_it { &both[..] } else { at_first }, &[(6, 7)]].concat();
            device.goes_on(vec![(&question, under_boards(label, &last))], 14).await;
            let named = device.told().await.expect("each by itself");
            assert!(numbers(come).iter().all(|n| named.contains(n)), "{question}: {named:?}");
            device.lists_under(&list, &question, &numbers(&last), "by its own word").await;
            if !is_in_it {
                // The next server can be behind that one, and leaves out less.
                for (asked, _) in notes_and_boards(&[]) {
                    device.closes(&asked).await;
                }
                device.answered_anew(&question, under_boards(label, &last), 7).await;
                assert_eq!(device.told().await, None, "{question}: nobody remembers who was left out");
                let all = numbers(&[&both[..], &[(6, 7)]].concat());
                device.lists_under(&list, &question, &all, "by a word from before").await;
            }
        }
    }
}

/// Another device took note 2 from under its board, or it is not what is asked
/// for there any more. The answer that let go of it says no more of that than
/// that the note is not there, and the device's rows say what they said. A new
/// place of the note, or a new name of the board, is no news of either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_not_asked_for_brings_no_row_back_under_another() {
    let of_the_note = json!({"notes": {"$": {"where": {"id": note(2)}, "fields": ["at"]}}});
    let of_the_board = json!({"boards": {"$": {"where": {"id": board(9)}, "fields": ["name"]}}});
    let moved = answer(vec![says(&note(2), vec![("notes/at", json!(20))])], None);
    let renamed = answer(vec![says(&board(9), vec![("boards/name", json!("last"))])], None);
    for (label, asked) in [("notes", json!({})), ("pins", json!({"where": {"text": "later"}}))] {
        let (question, list) = boards_with(label, &asked);
        for (other, result, named) in [(&of_the_note, &moved, 2), (&of_the_board, &renamed, 9)] {
            let device = Device::new().await;
            for (asked, result) in notes_and_boards(&[]) {
                device.answered(&asked, result, 5).await;
                device.closes(&asked).await;
            }
            let all: &[(u32, u32)] = if label == "notes" { &[(1, 8), (2, 9), (3, 9)] } else { &[(2, 9), (5, 9)] };
            let is_left = |under: &&(u32, u32)| under.0 != 2;
            let left: Vec<(u32, u32)> = all.iter().filter(is_left).copied().collect();
            let of = |under: &[(u32, u32)]| under.iter().map(|(n, _)| *n).collect::<Vec<u32>>();
            device.answered(&question, under_boards(label, all), 5).await;
            device.lists_under(&list, &question, &of(all), "at first").await;
            device.told().await;
            device.goes_on(vec![(&question, under_boards(label, &left))], 6).await;
            assert_eq!(device.told().await, Some(vec![2]));
            device.lists_under(&list, &question, &of(&left), "it is gone").await;

            device.answered(other, result.clone(), 8).await;
            assert_eq!(device.told().await, Some(vec![named]));
            device.lists_under(&list, &question, &of(&left), &format!("told by {other}")).await;
            device.goes_on(vec![], 8).await;
            assert_eq!(device.told().await, Some(vec![]));
            device.lists_under(&list, &question, &of(&left), "the server has nothing to tell").await;
        }
    }
}

/// A note comes under a board, and another question is told of it before the
/// one that shows it. The link is held to the last frame: once that is as far,
/// the server had it to tell, and did not.
///
/// ```text
///   5 on the second board   and it is gone from there by then
///   5 the same              which this device did not have before
///   3 pinned to it          and gone: the board says its pins again
///   1 pinned to it          and it is not what is asked for there
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_a_new_link_brings_in_under_another_goes_when_the_answer_has_passed_the_link() {
    let on_nine = |n| News::Says(note(n), "notes/board", json!(board(9)));
    let pinned_to_nine = |n| News::Says(board(9), "boards/pins", json!(note(n)));
    let later = json!({"where": {"text": "later"}});
    // What is asked there, the notes there are, what lacks at first, the one
    // that comes, whether the one who tells of it is closed then, and who is
    // told of at the end.
    type Story = (&'static str, Value, &'static [u32], Vec<News>, News, u32, bool, &'static [u32]);
    let stories: [Story; 4] = [
        ("notes", json!({}), &[1, 2, 3], vec![], on_nine(5), 5, true, &[5]),
        ("notes", json!({}), &[1, 2, 3], vec![News::Goes(note(5))], on_nine(5), 5, true, &[5]),
        ("pins", json!({}), &[1, 2, 5], vec![], pinned_to_nine(3), 3, true, &[3, 9]),
        ("pins", later, &[2, 5], vec![], pinned_to_nine(1), 1, false, &[1]),
    ];
    for (label, asked, all, lacks, news, comes, closes, named) in stories {
        let (question, list) = boards_with(label, &asked);
        let device = Device::new().await;
        for (asked, result) in notes_and_boards(&lacks) {
            device.answered(&asked, result, 4).await;
            device.closes(&asked).await;
        }
        let under: Vec<(u32, u32)> = all.iter().map(|n| (*n, if *n == 1 { 8 } else { 9 })).collect();
        device.answered(&question, under_boards(label, &under), 5).await;
        device.lists_under(&list, &question, all, "at first").await;
        device.told().await;

        for (asked, result) in notes_and_boards(&[news]) {
            device.answered(&asked, result, 8).await;
            if closes {
                device.closes(&asked).await;
            }
        }
        let mut shown = [&[comes], all].concat();
        shown.sort_unstable();
        assert!(device.told().await.expect("each by itself").contains(&comes), "{question}");
        for upto in [6, 7] {
            device.lists_under(&list, &question, &shown, &format!("before {upto}")).await;
            device.goes_on(vec![], upto).await;
            assert_eq!(device.told().await, Some(vec![]), "{question}, up to {upto}");
        }
        device.lists_under(&list, &question, &shown, "up to 7").await;
        device.goes_on(vec![], 8).await;
        assert_eq!(device.told().await.as_deref(), Some(named), "{question}");
        device.lists_under(&list, &question, all, "up to 8").await;
        // The next server can be behind that one, and leaves out less.
        if named == [comes] {
            device.answered_anew(&question, under_boards(label, &under), 7).await;
            assert_eq!(device.told().await, None, "{question}: nobody remembers who");
            device.lists_under(&list, &question, &shown, "by a word from before").await;
        }
    }
}

/// A first answer can hold more than its number says. What it links to, and
/// the last one of that number did not, comes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_linked_to_under_the_same_number_is_named_too() {
    let question = by_their_place(json!({"and": [{"owner": ME}, {"pinnedTo.name": "first"}]}));
    let list = listing(&question, mine(), None);
    let device = Device::new().await;
    for (asked, result) in notes_and_boards(&[]) {
        device.answered(&asked, result, 5).await;
    }
    device.answered(&question, mine_say_now(&[1]), 5).await;
    device.lists(&list, &question, &[1], "at first").await;
    device.told().await;

    let pins = |n| News::Says(board(8), "boards/pins", json!(note(n)));
    let first_pinned: [(&[News], &[u32], &[u32]); 2] =
        [(&[pins(5)], &[1, 5, 8], &[1]), (&[pins(5), pins(2)], &[1, 2, 5, 8], &[1, 2])];
    for (news, told, shown) in first_pinned {
        let [_, (boards, result)] = notes_and_boards(news);
        device.answered(&boards, result, 8).await;
        assert_eq!(device.told().await.as_deref(), Some(told), "{news:?}");
        assert_eq!(device.read(list.clone()).await, shown, "{news:?}, by its scope");
        assert_eq!(device.by_id(&[1, 2], Some(&question)).await, shown, "{news:?}, by their ids");
    }
}

/// What boards are called decides about a list, and a host has the name of
/// one by itself, out of a file. That is older than every answer: the list is
/// as it was, and nobody is named for the board's sake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_host_has_by_itself_decides_about_nobody() {
    let question = by_their_place(json!({"and": [{"owner": ME}, {"board.name": "first"}]}));
    let list = listing(&question, mine(), None);
    let device = Device::new().await;
    let [(all, result), _] = notes_and_boards(&[]);
    device.answered(&all, result, 5).await;
    device.answered(&question, mine_say_now(&[1]), 5).await;
    device.lists(&list, &question, &[1], "at first").await;
    device.told().await;

    let nine = (Eid::of(&board(9)), vec![fact("boards/name", json!("first"))]);
    assert_eq!(device.reactor.take_rows(vec![nine]).await.expect("taken").len(), 1);
    assert_eq!(device.told().await, Some(vec![9]), "notes 2 and 3 are on it");
    // Nor with what comes next.
    let [(_, result), _] = notes_and_boards(&[News::Says(note(5), "notes/at", json!(20))]);
    device.goes_on(vec![(&all, result)], 8).await;
    assert_eq!(device.told().await, Some(vec![5]), "what the server says is of note 5");
    device.lists(&list, &question, &[1], "with the board").await;
}

/// This device gives a board its name, and just then the store cannot be
/// read. Whoever is on the board is named with the next read that can.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn whom_a_write_decides_about_is_named_once_the_store_can_be_read() {
    let question = by_their_place(json!({"and": [{"owner": ME}, {"board.name": "first"}]}));
    let list = listing(&question, mine(), None);
    let device = Device::new().await;
    for (asked, result) in notes_and_boards(&[]) {
        device.answered(&asked, result, 5).await;
    }
    device.answered(&question, mine_say_now(&[1]), 5).await;
    device.lists(&list, &question, &[1], "at first").await;
    device.told().await;

    let runs = |sql: &'static str| device.durable.run(move |tx| tx.exec(sql, ()));
    let view = "SELECT sql FROM temp.sqlite_schema WHERE name = 'found_values'";
    let view = device.durable.read(move |tx| tx.row(view, (), |r| r.get::<_, String>(0))).await;
    let view = view.expect("read").expect("what finds a row by what it links to");
    runs("DROP VIEW temp.found_values").await.expect("it is gone");
    device.writes(json!([["add-triple", board(9), "boards/name", "first"]])).await;
    assert_eq!(device.told().await, Some(vec![9]), "nobody knows who is on it");
    let view = view.replacen("CREATE VIEW", "CREATE TEMP VIEW", 1);
    device.durable.run(move |tx| tx.exec(&view, ())).await.expect("it is back");
    device.reads_by_id(vec![board(9)], vec![query_hash(&question)]).await;
    assert_eq!(device.told().await, Some(vec![2, 3]), "note 3 is not mine, which is the host's to see");
    assert_eq!(device.read(list).await, [1, 2]);
}

/// With no server to ask, a list shows what it showed: its last word and
/// since when the device has each fact are on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_list_was_not_told_of_is_known_at_the_next_launch() {
    let dir = temp_dir("not-told");
    let path = dir.join("store.sqlite");
    let (list, question) = (list_of_now(), now());
    {
        let device = Device::online(&path).await;
        device.answered(&every(), say(&[(1, ME, "now"), (2, ME, "now"), (3, ME, "later")]), 5).await;
        device.answered(&question, mine_say_now(&[1, 2]), 5).await;
        device.closes(&every()).await;
        // Note 2 is given away, and then note 3 says "now".
        device.goes_on(vec![(&question, mine_say_now(&[1]))], 6).await;
        let third = json!({"notes": {"$": {"where": {"id": note(3)}}}});
        device.answered(&third, mine_say_now(&[3]), 8).await;
        device.goes_on(vec![], 9).await;
        device.lists(&list, &question, &[1, 3], "with a server").await;
        device.settles().await;
        device.reactor.stop().await;
    }
    let device = Device::offline(&path).await;
    device.lists(&list, &question, &[1, 3], "with none").await;
    device.reactor.subscribe(question.clone()).await;
    device.lists(&list, &question, &[1, 3], "with none, and asked").await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A new connection may lead to a server that is behind the one before. What
/// it answers is of an earlier moment, and rules out less: a row that the
/// device was told of since may be one of the list's when it has caught up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_of_an_earlier_moment_leaves_out_less() {
    let dir = temp_dir("of-an-earlier-moment");
    let (list, question) = (list_of_now(), now());
    for is_shown in [true, false] {
        let path = dir.join(format!("store-{is_shown}.sqlite"));
        {
            let device = Device::online(&path).await;
            let every_note = |second| say(&[(1, ME, "now"), (2, ME, second)]);
            device.answered(&every(), every_note("later"), 5).await;
            device.answered(&question, mine_say_now(&[1]), 5).await;
            device.goes_on(vec![(&every(), every_note("now"))], 8).await;
            device.closes(&every()).await;
            device.goes_on(vec![(&question, mine_say_now(&[1, 4]))], 9).await;
            device.lists(&list, &question, &[1, 4], "by the word up to 9").await;
            device.settles().await;
            device.reactor.stop().await;
        }
        let device = Device::online(&path).await;
        if is_shown {
            device.lists(&list, &question, &[1, 4], "by that word at the next launch").await;
        }
        device.told().await;
        device.answered(&question, mine_say_now(&[1, 4]), 6).await;
        if is_shown {
            assert_eq!(device.told().await, None, "nobody remembers what was left out");
        }
        device.lists(&list, &question, &[1, 2, 4], "by the word up to 6").await;
        device.goes_on(vec![(&question, mine_say_now(&[1]))], 10).await;
        device.told().await;
        device.lists(&list, &question, &[1], "by the word up to 10").await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
