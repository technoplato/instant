//! What a host reads of the device's rows for a question, held to the
//! server's last answer to that question.
//!
//! First one story for each reason a row is in a list, or is not. Then any
//! story at all: a server that other devices change too, questions opened
//! and closed, writes that wait, and frames that come late. A host that
//! follows only what it is told must hold what a fresh read finds, and once
//! the server has said everything, what the server's answer holds.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use super::by_hand::{
    answer, board, by_place, catalog, is_board, number_of, numbers, of_mine, says, shown, whole, Device,
};
use super::tests::{fact, hello, note, temp_dir};
use super::*;
use crate::persist::answered::Stands;
use crate::persist::device::{namespace_of, Facts, Follow};
use crate::persist::page::{Order, Page, Pred, Scalar};
use crate::protocol::ServerMessage;
use crate::reactor::query_hash;
use crate::reactor::tests::deliver;

impl Device {
    /// The device holds these notes of mine, and no screen shows them now.
    async fn knows(&self, notes: &[u32], upto: i64) {
        self.knows_all(notes.iter().map(|n| whole(*n)).collect(), upto).await;
    }

    /// The same, with all there is of each.
    async fn knows_all(&self, notes: Vec<Vec<Value>>, upto: i64) {
        let every = json!({"notes": {}});
        self.answered(&every, answer(notes, None), upto).await;
        self.reactor.unsubscribe(&every).await;
        self.told().await;
    }

    /// The server says more ([`Device::goes_on`]). Returns whether the store
    /// is sent anything to do for it: it is kept from doing it meanwhile, so
    /// that what it was sent is still there to be seen.
    pub(super) async fn sends(&self, others: Vec<(&Value, Value)>, upto: i64) -> bool {
        let (let_go, busy) = std::sync::mpsc::channel::<()>();
        let at_something_else = self.durable.begin_read(move |_| {
            let _ = busy.recv();
            Ok(())
        });
        self.goes_on(others, upto).await;
        let sent = Arc::strong_count(&self.reactor.state.read().await.device.to_note) > 1;
        let_go.send(()).expect("the store waits for it");
        at_something_else.await.expect("the store goes on");
        sent
    }
}

// ---------------------------------------------------------------------------
// One story for each reason
// ---------------------------------------------------------------------------

/// My notes by their place. It asks for few of their fields, so the device
/// knows more of a note than this answer says, and keeps the note when the
/// answer lets go of it.
fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}, "fields": ["at"]}}})
}

fn my_list() -> Scope {
    Scope::of("notes").with("notes/owner", json!("me")).for_question(&query_hash(&mine()), Some(by_place(false)))
}

fn mine_are(notes: &[u32]) -> Value {
    answer(notes.iter().map(|n| of_mine(*n)).collect(), None)
}

/// My first `n` notes: a list of its own for each number.
fn my_first(n: u32) -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}, "fields": ["at"], "limit": n}}})
}

/// Thirty lists were opened and closed. With no network, each of them still
/// knows where it ends, and shows no row the server left out of it: the one
/// opened first as well as the last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_list_is_known_however_many_were_opened_since() {
    const LISTS: u32 = 30;
    let dir = temp_dir("many-lists");
    let path = dir.join("store.sqlite");
    {
        let device = Device::online(&path).await;
        // The server never had this one in a list of mine, and what the
        // device holds of it does not say so.
        device.knows(&[0], 4).await;
        for n in 1..=LISTS {
            let ends = |n: u32| json!([note(n), "notes/at", n, 1]);
            let page = json!({"start-cursor": ends(1), "end-cursor": ends(n),
                              "has-next-page?": true, "has-previous-page?": false});
            device.answered(&my_first(n), answer((1..=n).map(of_mine).collect(), Some(page)), 5).await;
            device.closes(&my_first(n)).await;
        }
        device.settles().await;
        device.reactor.stop().await;
    }
    let device = Device::offline(&path).await;
    for n in 1..=LISTS {
        let list = my_first(n);
        let page = device.reactor.kept_page_info(&list, "notes").await;
        assert!(page.is_some_and(|page| page.has_next_page), "where the list of {n} ends");
        let page = Page { order: Some(by_place(false)), keep: Some(n as usize), ..Page::default() };
        let scope = Scope::of("notes").with("notes/owner", json!("me")).paged(page);
        let scope = scope.for_question(&query_hash(&list), Some(by_place(false)));
        assert_eq!(device.read(scope).await, (1..=n).collect::<Vec<_>>(), "the list of {n}");
    }
}

/// When a list was last opened decides which one goes first. A list opened
/// each day without a change is no old one, and to say so takes one write a
/// day.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_is_opened_again_is_not_the_first_to_go() {
    let dir = temp_dir("opened-again");
    let path = dir.join("store.sqlite");
    {
        let device = Device::online(&path).await;
        device.answered(&mine(), mine_are(&[1, 2]), 5).await;
        device.settles().await;
        device.reactor.stop().await;
    }
    // Two days go by.
    let two_days = 2 * 24 * 60 * 60 * 1_000;
    let file = rusqlite::Connection::open(&path).expect("the file");
    let used = || -> i64 { file.query_row("SELECT used_at_ms FROM queries", [], |r| r.get(0)).expect("one list") };
    let then = used() - two_days;
    file.execute("UPDATE queries SET used_at_ms = ?1", [then]).expect("earlier");

    let device = Device::offline(&path).await;
    device.reactor.subscribe(mine()).await;
    device.settles().await;
    let noted = used();
    assert!(noted >= then + two_days, "it was opened today, and the store says {} ms ago", then + two_days - noted);
    let before = device.durable.metrics().commits;
    device.closes(&mine()).await;
    device.settles().await;
    device.reactor.subscribe(mine()).await;
    device.settles().await;
    assert_eq!(device.durable.metrics().commits, before, "opened twice in a day, it is written down once");
}

/// A host has notes 1 and 2 from the server by a way of its own: out of a
/// file, which is older than all the device was told. Note 1 is held
/// already. Note 2 is here from now on for an edit to find, and in every
/// list but one that the server has answered without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_a_host_has_by_itself_is_older_than_every_answer() {
    let device = Device::new().await;
    device.answered(&mine(), mine_are(&[1]), 5).await;
    device.told().await;
    let old = |n: u32| {
        let says = [("notes/owner", json!("me")), ("notes/at", json!(n)), ("notes/text", json!("old"))];
        (Eid::of(&note(n)), says.map(|(attr, value)| fact(attr, value)).to_vec())
    };
    let taken = device.reactor.take_rows(vec![old(1), old(2)]).await.expect("taken");
    assert_eq!(numbers(taken.iter()), [2]);
    assert_eq!(device.told().await, Some(vec![2]));
    assert_eq!(device.row(&note(1)).await.get("text"), None, "the answer said nothing of its text");
    assert_eq!(device.row(&note(2)).await["text"], [json!("old")]);
    assert_eq!(device.read(Scope::of("notes")).await, [1, 2], "a list nobody asked the server for");
    assert_eq!(device.read(my_list()).await, [1]);

    device.writes(json!([["add-triple", note(2), "notes/text", "new"]])).await;
    assert_eq!(device.read(my_list()).await, [1, 2]);
    assert_eq!(device.row(&note(2)).await["text"], [json!("new")]);
    // The same again changes nothing.
    device.told().await;
    assert!(device.reactor.take_rows(vec![old(1), old(2)]).await.expect("read").is_empty());
    assert_eq!(device.told().await, Some(vec![]));
}

/// Another device gave note 2 away. The answer to my list says no more of
/// that than that the note is not in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_the_answer_let_go_of_is_in_its_list_no_more() {
    let dir = temp_dir("let-go");
    let path = dir.join("store.sqlite");
    let device = Device::online(&path).await;
    device.knows(&[1, 2, 3], 5).await;
    device.answered(&mine(), mine_are(&[1, 2, 3]), 5).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 3]);
    device.told().await;

    device.goes_on(vec![(&mine(), mine_are(&[1, 3]))], 6).await;
    assert_eq!(device.told().await, Some(vec![2]));
    assert_eq!(device.read(my_list()).await, [1, 3]);
    assert_eq!(device.by_id(&[1, 2, 3], Some(&mine())).await, [1, 3]);
    // The device still has the note, for whoever asks for it by its id.
    assert_eq!(device.by_id(&[1, 2, 3], None).await, [1, 2, 3]);
    drop(device);

    // And so at the next launch, with no server to ask.
    let device = Device::offline(&path).await;
    assert_eq!(device.read(my_list()).await, [1, 3]);
    assert_eq!(device.by_id(&[1, 2, 3], Some(&mine())).await, [1, 3]);
    assert_eq!(device.by_id(&[1, 2, 3], None).await, [1, 2, 3]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Another question was asked later, and brought notes that the answer to
/// my list is too old to hold. A frame that does not name my list says no
/// more of them, however far the server is by then: they are shown until the
/// list has a word of its own, and nobody tells of them any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_newer_than_the_answer_is_shown_until_the_answer_has_passed_it() {
    let (every, mine) = (json!({"notes": {}}), mine());
    // My list is as it was, or has one of them.
    for (next, left) in [(mine_are(&[1]), vec![1]), (mine_are(&[1, 2]), vec![1, 2])] {
        let device = Device::new().await;
        device.answered(&mine, mine_are(&[1]), 5).await;
        assert_eq!(device.read(my_list()).await, [1]);
        device.told().await;

        device.answered(&every, answer(vec![whole(1), whole(2), whole(3)], None), 9).await;
        assert_eq!(device.told().await, Some(vec![1, 2, 3]));
        assert_eq!(device.by_id(&[1, 2, 3], Some(&mine)).await, [1, 2, 3]);
        assert_eq!(device.read(my_list()).await, [1, 2, 3]);

        for upto in [8, 9, 12] {
            device.goes_on(vec![], upto).await;
            assert_eq!(device.told().await, Some(vec![]));
            assert_eq!(device.read(my_list()).await, [1, 2, 3]);
        }

        device.closes(&every).await;
        device.goes_on(vec![(&mine, next)], 13).await;
        assert_eq!(device.told().await, Some(vec![2, 3]));
        assert_eq!(device.by_id(&[1, 2, 3], Some(&mine)).await, left);
        assert_eq!(device.read(my_list()).await, left);
    }
}

/// A note this device just made is in its list at once. It stays there when
/// the server has taken it, and until the answer says whether it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_of_this_devices_is_in_its_list_until_the_answer_has_passed_it() {
    let mine = mine();
    // What the server said it was, and the frame that has passed it. It may
    // not say, and is then taken for one that no answer so far holds.
    for (taken_as, passed) in [(Some(8), 8), (None, 6)] {
        for in_the_answer in [true, false] {
            let device = Device::new().await;
            device.answered(&mine, mine_are(&[1]), 5).await;
            device.read(my_list()).await;
            device.told().await;

            let made = |n: u32| json!([
                ["add-triple", note(n), "notes/id", note(n)],
                ["add-triple", note(n), "notes/owner", "me"],
                ["add-triple", note(n), "notes/at", n],
            ]);
            device.writes(made(2)).await;
            assert_eq!(device.told().await, Some(vec![2]));
            assert_eq!(device.by_id(&[2], Some(&mine)).await, [2]);
            assert_eq!(device.read(my_list()).await, [1, 2]);

            device.takes(taken_as).await;
            device.told().await;
            assert_eq!(device.by_id(&[2], Some(&mine)).await, [2]);
            assert_eq!(device.read(my_list()).await, [1, 2]);
            device.goes_on(vec![], passed - 1).await;
            assert_eq!(device.told().await, Some(vec![]));

            if in_the_answer {
                device.goes_on(vec![(&mine, mine_are(&[1, 2]))], passed).await;
                device.told().await;
                assert_eq!(device.read(my_list()).await, [1, 2]);
                // Another device deletes it.
                device.goes_on(vec![(&mine, mine_are(&[1]))], passed + 1).await;
            } else {
                // The frame does not name the list: it may lack the note for
                // a reason that nobody told it of.
                device.goes_on(vec![], passed).await;
                assert_eq!(device.told().await, Some(vec![]));
                assert_eq!(device.read(my_list()).await, [1, 2]);
                device.goes_on(vec![(&mine, mine_are(&[1]))], passed + 1).await;
            }
            assert_eq!(device.told().await, Some(vec![2]));
            assert!(device.by_id(&[2], Some(&mine)).await.is_empty());
            assert_eq!(device.read(my_list()).await, [1]);
        }
    }
}

/// The answer has let go of note 2, and it is shown here all the same once this
/// device writes to it, though what it writes brings the note into no list. It
/// stays when the server has taken the write, however far the frames about
/// others have come: with each write it would come, and go as that is taken.
/// It goes by a word of the question's own that is as new as the last write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_is_written_to_here_is_in_its_list_until_the_question_has_heard_of_it() {
    let (device, mine) = (Device::new().await, mine());
    device.knows(&[1, 2], 4).await;
    device.answered(&mine, mine_are(&[1, 2]), 5).await;
    device.goes_on(vec![(&mine, mine_are(&[1]))], 6).await;
    device.lists(&my_list(), &mine, &[1], "at first").await;
    device.told().await;

    for (text, taken_as) in [(7, 8), (8, 10)] {
        device.writes(json!([["add-triple", note(2), "notes/text", text]])).await;
        assert_eq!(device.told().await, Some(vec![2]));
        device.lists(&my_list(), &mine, &[1, 2], "while it waits").await;
        device.takes(Some(taken_as)).await;
        device.told().await;
        device.lists(&my_list(), &mine, &[1, 2], "once the server has it").await;
    }
    for (others, upto) in [(vec![], 9), (vec![(&mine, mine_are(&[1]))], 9), (vec![], 12)] {
        device.goes_on(others, upto).await;
        assert_eq!(device.told().await, Some(vec![]), "up to {upto}");
        device.lists(&my_list(), &mine, &[1, 2], "until the question has heard of it").await;
    }
    device.goes_on(vec![(&mine, mine_are(&[1]))], 13).await;
    assert_eq!(device.told().await, Some(vec![2]));
    device.lists(&my_list(), &mine, &[1], "once it has").await;
}

/// A question nobody asked before shows what the device has for it, and the
/// server's first answer has the last word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_never_answered_shows_what_the_device_has_until_it_is() {
    let device = Device::new().await;
    device.knows(&[1, 2, 3], 5).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 3]);
    assert_eq!(device.by_id(&[1, 2, 3], Some(&mine())).await, [1, 2, 3]);

    device.answered(&mine(), mine_are(&[1, 2]), 6).await;
    assert_eq!(device.told().await, Some(vec![3]));
    assert_eq!(device.by_id(&[1, 2, 3], Some(&mine())).await, [1, 2]);
    assert_eq!(device.read(my_list()).await, [1, 2]);
}

/// An answer that is one page says nothing of what comes after it, and all
/// there is to say of what stands before its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_lies_past_the_end_of_a_page_is_shown_and_what_lies_before_it_is_not() {
    for descending in [false, true] {
        let order = if descending { "desc" } else { "asc" };
        let two = json!({"notes": {"$": {
            "where": {"owner": "me"}, "order": {"at": order}, "limit": 2, "fields": ["at"],
        }}});
        // Notes 1 to 5, and the page holds 2 and 4: they end it either way.
        let (first, last) = if descending { (4, 2) } else { (2, 4) };
        let ends = |n: u32| json!([note(n), "notes/at", n, 1]);
        let page_info = |more: bool| {
            json!({"start-cursor": ends(first), "end-cursor": ends(last),
                   "has-next-page?": more, "has-previous-page?": false})
        };
        let list = |keep: usize| {
            Scope::of("notes")
                .with("notes/owner", json!("me"))
                .paged(Page { order: Some(by_place(descending)), keep: Some(keep), ..Page::default() })
                .for_question(&query_hash(&two), Some(by_place(descending)))
        };
        let rows = || vec![of_mine(first), of_mine(last)];

        let device = Device::new().await;
        device.knows(&[1, 2, 3, 4, 5], 5).await;
        device.answered(&two, answer(rows(), Some(page_info(true))), 5).await;
        let past = if descending { 1 } else { 5 };
        let mut all = vec![2, 4, past];
        all.sort();
        assert_eq!(device.read(list(3)).await, all);
        assert_eq!(device.by_id(&[1, 2, 3, 4, 5], Some(&two)).await, all);
        // A host that keeps more of it than the server's page was long.
        assert_eq!(device.read(list(9)).await, all);
        device.told().await;

        // The same two are now all there is.
        device.goes_on(vec![(&two, answer(rows(), Some(page_info(false))))], 8).await;
        assert_eq!(device.told().await, Some(vec![past]));
        assert_eq!(device.by_id(&[1, 2, 3, 4, 5], Some(&two)).await, [2, 4]);
        assert_eq!(device.read(list(3)).await, [2, 4]);
    }
}

/// A page of my notes, down or up, in the order the question states.
struct End {
    asks: Value,
    /// As the host states it. `None`: the server's order of making, which a
    /// host does not state.
    order: Option<Order>,
    /// The page: its notes as the server has them, and that more follow.
    page: Value,
}

impl End {
    /// `notes` are the page, each with where it stands: at that place, or
    /// made at that time.
    fn of(order: Option<Value>, notes: &[(u32, i64)]) -> End {
        let by_place = order.as_ref().and_then(|order| order.get("at")).map(|way| super::by_hand::by_place(way == "desc"));
        let mut options = json!({"where": {"owner": "me"}, "limit": notes.len(), "fields": ["at"]});
        options.as_object_mut().expect("options").extend(order.map(|order| ("order".to_string(), order)));
        let by = if by_place.is_some() { "notes/at" } else { "notes/id" };
        let ends = |(n, stands): (u32, i64)| match by_place {
            Some(_) => json!([note(n), by, stands, 1]),
            None => json!([note(n), by, note(n), stands]),
        };
        let page_info = json!({
            "start-cursor": ends(notes[0]), "end-cursor": ends(notes[notes.len() - 1]),
            "has-next-page?": true, "has-previous-page?": false,
        });
        let rows = notes.iter().map(|note| a_note_at(*note)).collect();
        End { asks: json!({"notes": {"$": options}}), order: by_place, page: answer(rows, Some(page_info)) }
    }

    fn list(&self) -> Scope {
        let mine = Scope::of("notes").with("notes/owner", json!("me"));
        mine.for_question(&query_hash(&self.asks), self.order.clone())
    }
}

/// A note of mine that stands at this place, and was made at this time.
fn a_note_at((n, stands): (u32, i64)) -> Vec<Value> {
    let mut says = says(&note(n), vec![("notes/owner", json!("me")), ("notes/at", json!(stands))]);
    says[0][3] = json!(stands);
    says
}

/// Of two at one place the server puts the one of the lesser id first, and
/// last in an order that goes down. So one that stands where a page ends
/// lies past it or does not, and nobody has to guess.
///
/// ```text
///   note    1    2    3    4    5       the device holds all five. The
///   at     10   30   30   30   50       answer is a page, 3 its last row
///
///   up      1  [2]  3 │ 4    5          2 was given away: it is before the end
///   down    5  [4]  3 │ 2    1          so is 4 in an order that goes down
/// ```
///
/// The server's own order of making is no other: by when it made a row, and
/// of two made at one moment by their ids. It is the order of a question
/// that states none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_stands_where_a_page_ends_is_before_the_end_or_past_it_by_its_id() {
    let notes = [(1, 10), (2, 30), (3, 30), (4, 30), (5, 50)];
    let (up, down) = ([notes[0], notes[2]], [notes[4], notes[2]]);
    let (up_to_3, down_to_3) = ([1, 3, 4, 5], [1, 2, 3, 5]);
    let one = [notes[2]];
    for (order, page, shown) in [
        (Some(json!({"at": "asc"})), &up[..], &up_to_3[..]),
        (Some(json!({"at": "desc"})), &down, &down_to_3),
        (None, &up, &up_to_3),
        (Some(json!({"serverCreatedAt": "asc"})), &up, &up_to_3),
        (Some(json!({"serverCreatedAt": "desc"})), &down, &down_to_3),
        // One row alone does not tell which way its page goes.
        (Some(json!({"at": "desc"})), &one, &[1, 2, 3]),
        (None, &one, &[3, 4, 5]),
        (Some(json!({"serverCreatedAt": "desc"})), &one, &[1, 2, 3]),
    ] {
        let all = [1, 2, 3, 4, 5];
        let end = End::of(order, page);
        let gone: Vec<u32> = all.into_iter().filter(|n| !shown.contains(n)).collect();

        // Read once the server has answered, whichever way.
        let device = Device::new().await;
        device.knows_all(notes.iter().copied().map(a_note_at).collect(), 5).await;
        device.answered(&end.asks, end.page.clone(), 6).await;
        assert_eq!(device.read(end.list()).await, shown, "{}", end.asks);
        assert_eq!(device.by_id(&all, Some(&end.asks)).await, shown, "{}, by ids", end.asks);

        // Read before it has, and told of those that go.
        let device = Device::new().await;
        device.knows_all(notes.iter().copied().map(a_note_at).collect(), 5).await;
        assert_eq!(device.read(end.list()).await, all, "{}, not answered", end.asks);
        device.answered(&end.asks, end.page.clone(), 6).await;
        assert_eq!(device.told().await, Some(gone), "{}, told", end.asks);
        assert_eq!(device.read(end.list()).await, shown, "{}, told", end.asks);
    }
}

/// What stands beside the end of a page came after the answer was made, and
/// is shown until the page has a word of its own. Then it goes, for it is
/// not in the page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_made_beside_the_end_of_a_page_goes_when_the_answer_has_passed_it() {
    let end = End::of(Some(json!({"at": "desc"})), &[(5, 50), (3, 30)]);
    let device = Device::new().await;
    device.answered(&end.asks, end.page.clone(), 5).await;
    let beside = |n: u32| {
        json!([
            ["add-triple", note(n), "notes/id", note(n)],
            ["add-triple", note(n), "notes/owner", "me"],
            ["add-triple", note(n), "notes/at", 30],
        ])
    };
    for (n, number) in [(2, 6), (4, 7)] {
        device.writes(beside(n)).await;
        device.takes(Some(number)).await;
    }
    assert_eq!(device.read(end.list()).await, [2, 3, 4, 5]);
    device.told().await;
    device.goes_on(vec![], 7).await;
    assert_eq!(device.told().await, Some(vec![]), "the frame does not name the page");
    device.goes_on(vec![(&end.asks, end.page.clone())], 8).await;
    assert_eq!(device.told().await, Some(vec![4]), "it stands before 3, and 2 after it");
    assert_eq!(device.read(end.list()).await, [2, 3, 5]);
}

/// All this device knows of note 4 is that it gave the note to me. Nobody
/// told it when the server made the note, so nobody here can say where it
/// stands in a list by that. It is shown while it is newer than the answer,
/// and no longer: wherever it lies, it is not in the page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_nobody_knows_the_making_of_is_in_no_page_by_that() {
    let newest_first = json!({"serverCreatedAt": "desc"});
    for (order, page) in [(None, [(3, 30), (5, 50)]), (Some(newest_first), [(5, 50), (3, 30)])] {
        let end = End::of(order, &page);
        let device = Device::new().await;
        device.answered(&end.asks, end.page.clone(), 5).await;
        device.writes(json!([["add-triple", note(4), "notes/owner", "me"]])).await;
        assert_eq!(device.read(end.list()).await, [3, 4, 5], "while it waits");
        device.takes(Some(6)).await;
        assert_eq!(device.read(end.list()).await, [3, 4, 5], "once the server has it");
        device.told().await;
        device.goes_on(vec![(&end.asks, end.page.clone())], 7).await;
        assert_eq!(device.told().await, Some(vec![4]), "{}", end.asks);
        assert_eq!(device.read(end.list()).await, [3, 5], "{}", end.asks);
    }
}

/// Boards with the notes that say they are on them.
fn boards() -> Value {
    json!({"boards": {"notes": {"$": {"fields": ["at"]}}}})
}

/// Boards with the notes pinned to them.
fn pinned() -> Value {
    json!({"boards": {"pins": {"$": {"fields": ["at"]}}}})
}

/// A note that says which board it is on.
fn placed(n: u32, on: u32) -> Vec<Value> {
    says(&note(n), vec![("notes/at", json!(n)), ("notes/board", json!(board(on)))])
}

/// A board, and the notes pinned to it.
fn a_board(n: u32, pins: &[u32]) -> Vec<Value> {
    let mut facts = vec![("boards/name", json!(n))];
    facts.extend(pins.iter().map(|pin| ("boards/pins", json!(note(*pin)))));
    says(&board(n), facts)
}

/// The same board, called something else.
fn called(name: u32, mut board: Vec<Value>) -> Vec<Value> {
    let of_it = board.iter_mut().find(|fact| fact[1] == "boards/name").expect("it is called something");
    of_it[2] = json!(name);
    board
}

impl Device {
    /// The notes `scope` reaches across its link.
    pub(super) async fn across(&self, scope: Scope) -> Vec<u32> {
        let rows = self.reads_scope(scope).await;
        let ids = rows.entities.iter().map(|(id, _)| id);
        numbers(ids.filter(|id| !is_board(&id.to_text().expect("an id made here"))))
    }
}

/// The answer has the last word on which notes are on a board it holds. Of
/// a board it does not hold it says nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_across_a_link_is_shown_only_as_the_answer_has_it() {
    let (question, every) = (boards(), json!({"boards": {}}));
    let across = |follow: Follow| Scope::of("boards").following(follow).for_question(&query_hash(&question), None);
    let on_it = || Follow::reverse("notes/board");
    let device = Device::new().await;
    // Notes 1 and 2 on board 1, and note 3 on board 2.
    let all = answer(vec![a_board(1, &[]), a_board(2, &[]), placed(1, 1), placed(2, 1), placed(3, 2)], None);
    device.answered(&question, all, 5).await;
    assert_eq!(device.across(across(on_it())).await, [1, 2, 3]);
    device.told().await;

    // Note 2 is taken off its board. Board 2 goes with its note, but for
    // what another screen was told of both, which is closed.
    device.answered(&every, answer(vec![a_board(1, &[]), a_board(2, &[])], None), 5).await;
    device.closes(&every).await;
    let on_board = |n: u32, on: u32| {
        let mut all = whole(n);
        all.push(json!([note(n), "notes/board", board(on), 1]));
        all
    };
    device.knows_all(vec![on_board(1, 1), on_board(2, 1), on_board(3, 2)], 5).await;
    device.goes_on(vec![(&question, answer(vec![a_board(1, &[]), placed(1, 1)], None))], 6).await;
    device.told().await;
    assert_eq!(device.across(across(on_it())).await, [1]);
    assert_eq!(device.by_id(&[1, 2, 3], Some(&question)).await, [1]);

    // The other screen opens, and brings board 2 again at a later time.
    device.answered(&every, answer(vec![a_board(1, &[]), a_board(3, &[])], None), 7).await;
    device.reactor.unsubscribe(&question).await;
    device.goes_on(vec![(&every, answer(vec![a_board(1, &[]), a_board(2, &[]), a_board(3, &[])], None))], 8).await;
    assert_eq!(device.across(across(on_it())).await, [1, 3], "what is on a board the answer does not hold");

    // A link that is read only to filter by brings every note there is
    // across it: the answer does not say which ones let the board in.
    assert_eq!(device.across(across(on_it().to_filter())).await, [1, 2, 3]);
}

/// A board's own row says which notes are pinned to it. What this device
/// pinned is shown though the note itself is an old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_linked_to_since_the_answer_is_shown_until_the_answer_has_passed_the_link() {
    let question = pinned();
    let scope = || {
        let across = Scope::of("boards").following(Follow::forward("boards/pins"));
        across.for_question(&query_hash(&question), None)
    };
    let of_note = |n: u32| says(&note(n), vec![("notes/at", json!(n))]);
    let pins = |pins: &[u32]| {
        let mut rows = vec![a_board(1, pins)];
        rows.extend(pins.iter().map(|pin| of_note(*pin)));
        rows
    };
    for in_the_answer in [true, false] {
        let device = Device::new().await;
        device.knows(&[1, 2], 5).await;
        device.answered(&question, answer(pins(&[1]), None), 5).await;
        assert_eq!(device.across(scope()).await, [1]);
        device.told().await;

        device.writes(json!([["add-triple", board(1), "boards/pins", note(2)]])).await;
        assert_eq!(device.across(scope()).await, [1, 2], "while it waits");
        device.takes(Some(8)).await;
        assert_eq!(device.across(scope()).await, [1, 2], "once the server has it");
        device.told().await;

        // The next answer has it, or another device took it off since, which
        // changes nothing in what the server last said of board 1.
        let (mut rows, upto) = if in_the_answer { (pins(&[1, 2]), 8) } else { (pins(&[1]), 9) };
        rows.push(a_board(2, &[]));
        device.goes_on(vec![(&question, answer(rows, None))], upto).await;
        assert!(device.told().await.expect("so few are named").contains(&2));
        assert_eq!(device.across(scope()).await, if in_the_answer { vec![1, 2] } else { vec![1] });
    }
}

/// What is pinned here to a board is shown on a screen that is open, and
/// reads the two by their ids, as on one that opens now: though the note is
/// an old one, and the answer says it is not among the pins it is about.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_linked_here_is_shown_on_a_screen_that_is_open() {
    let (device, question) = (Device::new().await, Question::MyPins);
    let asks = question.asks();
    device.knows(&[1], 5).await;
    device.answered(&asks, answer(vec![a_board(9, &[])], None), 5).await;
    assert_eq!(device.read(question.scope()).await, [9]);
    device.told().await;

    let pins = json!([["add-triple", board(9), "boards/pins", note(1)]]);
    let write = device.writes(pins.clone()).await;
    assert_eq!(device.told().await, Some(vec![1, 9]));
    assert_eq!(device.by_id(&[1], Some(&asks)).await, [1], "while it waits");
    assert_eq!(device.read(question.scope()).await, [1, 9]);

    device.reactor.discard_waiting(&[write]).await.expect("taken back");
    assert!(device.told().await.expect("so few are named").contains(&1));
    assert_eq!(device.by_id(&[1], Some(&asks)).await, Vec::<u32>::new(), "taken back");

    device.writes(pins).await;
    device.told().await;
    device.takes(Some(8)).await;
    device.told().await;
    assert_eq!(device.by_id(&[1], Some(&asks)).await, [1], "once the server has it");

    // Another device took it off since. The board is there by its name, and
    // what it says of its pins is what it said before.
    device.goes_on(vec![(&asks, answer(vec![a_board(9, &[]), a_board(8, &[])], None))], 9).await;
    assert!(device.told().await.expect("so few are named").contains(&1));
    assert_eq!(device.by_id(&[1], Some(&asks)).await, Vec::<u32>::new(), "once the answer has passed it");
    assert_eq!(device.read(question.scope()).await, [8, 9]);
}

/// Note 2 is another's by now, and all this device has to go by is that the
/// answer about my pins leaves it out. A change made here to the board it is
/// pinned to does not bring it back, while it waits or once the server has it.
/// Pinning it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_board_that_changes_brings_back_no_note_that_its_answer_left_out() {
    let (device, question) = (Device::new().await, Question::MyPins);
    device.knows(&[1, 2], 5).await;
    let both = answer(vec![a_board(9, &[1, 2]), of_mine(1), of_mine(2)], None);
    device.answered(&pinned(), both, 5).await;
    device.closes(&pinned()).await;
    device.answered(&question.asks(), answer(vec![a_board(9, &[1]), of_mine(1)], None), 7).await;
    assert_eq!(device.read(question.scope()).await, [1, 9]);

    device.writes(json!([["add-triple", board(9), "boards/name", 3]])).await;
    assert_eq!(device.read(question.scope()).await, [1, 9], "the board has another name");
    device.takes(Some(9)).await;
    assert_eq!(device.read(question.scope()).await, [1, 9], "and the server has it");
    device.writes(json!([["add-triple", board(9), "boards/pins", note(2)]])).await;
    assert_eq!(device.read(question.scope()).await, [1, 2, 9], "the note is pinned to it here");
}

/// The first answer to a question says what is pinned to a board that lay
/// here with its notes, and nothing said yet that these are linked. The rows
/// of the notes change in nothing: the host is told of them all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_first_answer_links_to_is_named_though_its_row_is_as_it_was() {
    let question = pinned();
    let scope = || {
        let across = Scope::of("boards").following(Follow::forward("boards/pins"));
        across.for_question(&query_hash(&question), None)
    };
    let of_note = |n: u32| says(&note(n), vec![("notes/at", json!(n))]);
    let device = Device::new().await;
    device.answered(&json!({"boards": {}}), answer(vec![a_board(1, &[])], None), 5).await;
    device.answered(&json!({"notes": {}}), answer(vec![of_note(1), of_note(2)], None), 5).await;
    assert_eq!(device.across(scope()).await, Vec::<u32>::new());
    device.told().await;

    device.answered(&question, answer(vec![a_board(1, &[1, 2]), of_note(1), of_note(2)], None), 5).await;
    assert_eq!(device.told().await, Some(vec![1, 2]));
    assert_eq!(device.by_id(&[1, 2], Some(&question)).await, [1, 2]);
    assert_eq!(device.across(scope()).await, [1, 2]);
}

/// While a device records, the server says something at every line. A frame
/// after which nothing on the screen has to go costs the store nothing, and
/// a host is told of a row that goes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_that_leaves_every_row_shown_asks_the_store_nothing() {
    let (every, mine) = (json!({"notes": {}}), mine());
    let device = Device::new().await;
    device.answered(&mine, mine_are(&[1, 2]), 5).await;
    device.read(my_list()).await;
    device.answered(&every, answer(vec![whole(1), whole(2), whole(3)], None), 9).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 3]);
    device.told().await;
    for upto in [7, 9, 10] {
        assert!(!device.sends(vec![], upto).await, "note 3 is shown until the list has a word of its own");
    }

    // Row 2 left the answer, then row 1 changes: each is told as it does.
    assert!(device.sends(vec![(&mine, mine_are(&[1]))], 11).await);
    assert_eq!(device.told().await, Some(vec![2, 3]));
    let moved = says(&note(1), vec![("notes/owner", json!("me")), ("notes/at", json!(7))]);
    assert!(device.sends(vec![(&mine, answer(vec![moved], None))], 12).await);
    assert_eq!(device.told().await, Some(vec![1]));
}

/// Notes that nobody has. That a note has no owner is said by nothing on the
/// device, which knows since when the row is as it is and no more. The server
/// tells such a list of whatever comes to lack one: once it is as far, a note
/// the list does not hold, and that no other question is told of, has an owner
/// that nobody told this device of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_row_lacks_is_held_to_the_last_frame_and_not_to_the_last_word() {
    let (every, nobodys) = (json!({"notes": {}}), json!({"notes": {"$": {"where": {"owner": {"$isNull": true}}}}}));
    let at = |n: u32| says(&note(n), vec![("notes/at", json!(n))]);
    let device = Device::new().await;
    device.answered(&nobodys, answer(vec![at(1)], None), 5).await;
    let page = Page { pred: Some(Pred::Null { attr: "notes/owner".into(), one: true }), ..Page::default() };
    let list = || Scope::of("notes").paged(page.clone()).for_question(&query_hash(&nobodys), None);
    assert_eq!(device.read(list()).await, [1]);
    device.answered(&every, answer(vec![at(1), at(2)], None), 9).await;
    device.closes(&every).await;
    assert_eq!(device.read(list()).await, [1, 2]);
    device.told().await;

    assert!(!device.sends(vec![], 8).await, "note 2 may be shown until 9");
    assert_eq!(device.read(list()).await, [1, 2]);
    assert!(device.sends(vec![], 9).await);
    assert_eq!(device.told().await, Some(vec![2]));
    assert_eq!(device.read(list()).await, [1]);
    assert!(!device.sends(vec![], 10).await, "nothing is shown beside the answer now");
}

/// Something is worked out from my list once, and then nobody looks at it.
/// It is shown note 3, which is newer than the answer, and the word that
/// takes the note out of the list takes it back from nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_made_once_is_followed_by_nobody() {
    let (every, mine) = (json!({"notes": {}}), mine());
    let device = Device::new().await;
    device.answered(&mine, mine_are(&[1, 2]), 5).await;
    device.answered(&every, answer(vec![whole(1), whole(2), whole(3)], None), 9).await;
    assert_eq!(device.read(my_list().once()).await, [1, 2, 3]);
    device.closes(&every).await;
    device.told().await;
    device.goes_on(vec![(&mine, mine_are(&[1, 2]))], 10).await;
    assert_eq!(device.told().await, Some(vec![]), "nobody holds note 3 for the list");
    // It is left out of what is worked out next.
    assert_eq!(device.read(my_list().once()).await, [1, 2]);
}

/// A screen is open on the boards of one name, and the server has not
/// answered yet. A board is given that name here: the board is named, and
/// what was pinned to it all along is the server's to bring. Then something
/// is worked out from the same question once, and is handed the note as
/// well. The screen was not: the first answer names the note for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_read_once_is_not_taken_for_what_a_screen_holds() {
    let device = Device::new().await;
    device.answered(&pinned(), pins_are(&[1]), 5).await;
    device.closes(&pinned()).await;
    let question = json!({"boards": {"$": {"where": {"name": 3}}, "pins": {"$": {"fields": ["at"]}}}});
    let called = Scope::of("boards").with("boards/name", json!(3)).following(Follow::forward("boards/pins"));
    let scope = called.for_question(&query_hash(&question), None);
    assert_eq!(device.read(scope.clone()).await, Vec::<u32>::new());
    device.told().await;

    device.writes(json!([["add-triple", board(9), "boards/name", 3]])).await;
    device.takes(Some(6)).await;
    assert_eq!(device.told().await, Some(vec![9]));
    assert_eq!(device.read(scope.once()).await, [1, 9]);

    let its_board = says(&board(9), vec![("boards/name", json!(3)), ("boards/pins", json!(note(1)))]);
    let its_pin = says(&note(1), vec![("notes/at", json!(1))]);
    device.answered(&question, answer(vec![its_board, its_pin], None), 7).await;
    assert!(device.told().await.expect("so few are named").contains(&1));
}

/// The disk may refuse an answer. The device's copy of it is then an older
/// one, and is not taken for as new as what the server said since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_the_disk_refused_hides_nothing_newer_than_the_one_it_holds() {
    let (every, mine) = (json!({"notes": {}}), mine());
    let device = Device::new().await;
    device.answered(&mine, mine_are(&[1, 2]), 5).await;
    device.answered(&every, answer(vec![whole(1), whole(2)], None), 5).await;
    assert_eq!(device.read(my_list()).await, [1, 2]);

    device.disk_refuses(&query_hash(&mine)).await;
    let all = || answer(vec![whole(1), whole(2), whole(3)], None);
    device.goes_on(vec![(&every, all()), (&mine, mine_are(&[1, 2, 3]))], 6).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 3]);
    device.goes_on(vec![], 7).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 3]);
    device.told().await;

    // It takes the next one, whole.
    device.closes(&every).await;
    device.disk_takes_all_again().await;
    device.goes_on(vec![(&mine, mine_are(&[1, 3]))], 8).await;
    assert_ne!(device.told().await, Some(vec![]));
    assert_eq!(device.read(my_list()).await, [1, 3]);
}

/// Board 3 is shown beside the answer, and note 2 for its sake. The next
/// answer takes both back. Once that is worked out the disk refuses it: they
/// are shown still, and nobody knows any more what was. Then the note changes,
/// and is read by its id for what it is shown for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_answer_the_disk_refused_would_have_taken_back_is_shown_still() {
    let device = Device::new().await;
    device.answered(&pinned(), pins_are(&[1]), 5).await;
    let note_2 = |text: u32| says(&note(2), vec![("notes/at", json!(2)), ("notes/text", json!(text))]);
    let three = json!({"boards": {"$": {"where": {"id": board(3)}}, "pins": {}}});
    device.answered(&three, answer(vec![a_board(3, &[2]), note_2(0)], None), 7).await;
    assert_eq!(device.read(boards_and_pins()).await, [1, 2, 3, 9]);

    let key = query_hash(&pinned());
    let refused = device.durable.run(move |tx| {
        tx.exec("UPDATE queries SET processed_tx_id = 8 WHERE hash = ?1", [&key])?;
        tx.answered(&key, &Answered::Anew, Word::Next, Stands::default(), &Waiting::none())?;
        tx.exec("INSERT INTO nowhere DEFAULT VALUES", ())
    });
    refused.await.expect_err("there is no such table");
    device.answered(&Question::One(2).asks(), answer(vec![note_2(1)], None), 9).await;
    assert_eq!(device.by_id(&[2], Some(&pinned())).await, [2]);
}

// ---------------------------------------------------------------------------
// What a link leads to
// ---------------------------------------------------------------------------

/// How a host reads the boards and what is pinned to them.
fn boards_and_pins() -> Scope {
    Scope::of("boards").following(Follow::forward("boards/pins")).for_question(&query_hash(&pinned()), None)
}

/// Board 9, with these notes pinned to it.
fn pins_are(pins: &[u32]) -> Value {
    let notes = pins.iter().map(|n| says(&note(*n), vec![("notes/at", json!(n))]));
    answer(std::iter::once(a_board(9, pins)).chain(notes).collect(), None)
}

/// A note is taken off its board here, a screen opens, and it is pinned there
/// again. The server's answer is what it was all along, and names nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_write_links_to_is_named_with_it() {
    let device = Device::new().await;
    device.answered(&pinned(), pins_are(&[1, 2]), 5).await;
    device.writes(json!([["retract-triple", board(9), "boards/pins", note(2)]])).await;
    assert_eq!(device.read(boards_and_pins()).await, [1, 9]);
    device.told().await;
    device.writes(json!([["add-triple", board(9), "boards/pins", note(2)]])).await;
    assert_eq!(device.told().await, Some(vec![2, 9]));
}

/// A screen opened while a write waited, and has not read what that write
/// hid: the board a note was on until another took its place, or the board of
/// a note that was deleted. The write is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_write_taken_back_had_hidden_is_named() {
    let question = json!({"notes": {"board": {}}});
    let across = Scope::of("notes").following(Follow::forward("notes/board"));
    let scope = across.for_question(&query_hash(&question), None);
    let device = Device::new().await;
    let rows = vec![placed(1, 8), placed(2, 9), a_board(8, &[]), a_board(9, &[])];
    device.answered(&question, answer(rows, None), 5).await;
    for (steps, left) in [
        (json!([["add-triple", note(1), "notes/board", board(9)]]), vec![1, 2, 9]),
        (json!([["delete-entity", note(1), "notes"]]), vec![2, 9]),
    ] {
        let write = device.writes(steps).await;
        assert_eq!(device.read(scope.clone()).await, left);
        device.told().await;
        device.reactor.discard_waiting(&[write]).await.expect("taken back");
        let told = device.told().await.expect("so few are named");
        assert!(told.contains(&1) && told.contains(&8), "{told:?}");
    }
}

/// Another question's answer brings a note that this question's is too old to
/// hold, on a board the device has known all along. A host that reads both by
/// their ids is handed the board with the note, whichever it names first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_new_row_leads_to_comes_with_it_whichever_is_named_first() {
    let question = json!({"notes": {"board": {}}});
    let across = Scope::of("notes").following(Follow::forward("notes/board"));
    for named in [[note(2), board(9)], [board(9), note(2)]] {
        let device = Device::new().await;
        device.answered(&boards(), answer(vec![a_board(8, &[]), a_board(9, &[])], None), 4).await;
        device.answered(&question, answer(vec![placed(1, 8), a_board(8, &[])], None), 5).await;
        assert_eq!(device.read(across.clone().for_question(&query_hash(&question), None)).await, [1, 8]);
        let newer = json!({"notes": {"$": {"where": {"id": note(2)}}}});
        device.answered(&newer, answer(vec![placed(2, 9)], None), 7).await;
        let asked = vec![query_hash(&question)];
        let rows = device.reactor.device_entities(named.to_vec(), asked).await.expect("read by ids");
        assert_eq!(rows.left_out, [Some(Vec::new())], "{named:?}");
    }
}

/// The boards of one name, what is pinned to them, and the boards that those
/// notes are on. The server says that there is no board of that name any more,
/// and the device knows one from before. A note is put on it here that is
/// pinned nowhere: the question never comes to the note, and the note leads it
/// to no board.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_that_the_question_never_comes_to_leads_it_nowhere() {
    let question = Question::Round(1);
    let device = Device::new().await;
    device.answered(&boards(), answer(vec![a_board(1, &[])], None), 4).await;
    device.closes(&boards()).await;
    device.answered(&question.asks(), answer(Vec::new(), None), 5).await;
    assert_eq!(device.read(question.scope()).await, Vec::<u32>::new());
    device.writes(json!([["add-triple", note(7), "notes/board", board(1)]])).await;
    let rows = device.reads_by_id(vec![board(1)], vec![question.key()]).await;
    assert_eq!(shown(&rows), Vec::<u32>::new());
    assert_eq!(device.read(question.scope()).await, Vec::<u32>::new());
    // Not even for a host that asks what the note leads to.
    let its_board = what_these_lead_to("notes", &[note(7)], &[Follow::forward("notes/board")], &question.asks());
    assert_eq!(device.read(its_board).await, Vec::<u32>::new());
}

/// The boards that are called 1, the notes on them, and the boards that those
/// are pinned to. Board 8 was called 1 before the answer. Note 2 is pinned to
/// it, and newer than the answer. It is on no board, so the question does not
/// come to it, and board 8 does not come back for its sake. Then the note is
/// put on board 9, which is called 1, and leads to board 8 from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_note_that_nothing_leads_to_leads_nowhere() {
    let question = Question::Elsewhere(1);
    let device = Device::new().await;
    let note_2 = |more: Vec<(&str, Value)>| says(&note(2), [vec![("notes/at", json!(2))], more].concat());
    let pinned_to_8 = |name: u32| answer(vec![called(name, a_board(8, &[2])), note_2(Vec::new())], None);
    let nine = || called(1, a_board(9, &[]));
    device.answered(&pinned(), pinned_to_8(1), 4).await;
    device.closes(&pinned()).await;
    device.answered(&question.asks(), answer(vec![nine()], None), 5).await;
    let mut screen = Screen::opens(question, &device).await;
    assert_eq!(screen.shows(), ["board 9"]);
    screen.is_told(&device).await;

    let says_new = note_2(vec![("notes/text", json!(1))]);
    device.answered(&Question::One(2).asks(), answer(vec![says_new], None), 7).await;
    screen.is_told(&device).await;
    assert_eq!(screen.shows(), ["board 9"], "note 2 says something else");
    let by_its_id = device.reads_by_id(vec![note(2)], vec![question.key()]).await;
    assert_eq!(shown(&by_its_id), Vec::<u32>::new(), "nothing that is shown leads to it");

    device.answered(&pinned(), pinned_to_8(8), 8).await;
    let is_on_9 = vec![note_2(vec![("notes/board", json!(board(9)))]), nine()];
    device.answered(&Question::On(1).asks(), answer(is_on_9, None), 9).await;
    screen.is_told(&device).await;
    let with_the_note = ["board 9", "board 9: note 2 at 2", "board 9: note 2 is pinned to board 8"];
    assert_eq!(screen.shows(), with_the_note);
}

/// A note is made here, on a board that the device knows from before, and is
/// pinned to the one the question is about. The other board is shown for the
/// note's sake, and goes when the write is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_write_led_to_goes_with_the_write() {
    let question = Question::Round(1);
    let device = Device::new().await;
    device.answered(&boards(), answer(vec![a_board(1, &[]), a_board(9, &[])], None), 4).await;
    device.answered(&question.asks(), answer(vec![a_board(1, &[])], None), 5).await;
    assert_eq!(device.read(question.scope()).await, [1]);
    let write = device.writes(json!([
        ["add-triple", note(7), "notes/id", note(7)],
        ["add-triple", note(7), "notes/board", board(9)],
        ["add-triple", board(1), "boards/pins", note(7)],
    ]));
    let write = write.await;
    let named = || device.reads_by_id(vec![board(9), note(7), board(1)], vec![question.key()]);
    assert_eq!(shown(&named().await), [1, 7, 9]);
    device.reactor.discard_waiting(&[write]).await.expect("taken back");
    assert_eq!(shown(&named().await), [1]);
}

/// Another question's answer is newer, and says of a note that it is pinned
/// to the board the question is about. The note is shown until the answer has
/// come as far, and so is the board it is on, which the device knows from
/// before. The answer then says that the note is not pinned there: both go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_row_led_to_goes_with_the_row() {
    let question = Question::Round(1);
    let device = Device::new().await;
    device.answered(&boards(), answer(vec![a_board(1, &[]), a_board(9, &[])], None), 4).await;
    device.answered(&question.asks(), answer(vec![a_board(1, &[])], None), 5).await;
    let pinned_since = answer(vec![a_board(1, &[7]), placed(7, 9)], None);
    let by_its_id = json!({"boards": {"$": {"where": {"id": board(1)}}, "pins": {}}});
    device.answered(&by_its_id, pinned_since, 7).await;
    assert_eq!(device.read(question.scope()).await, [1, 7, 9]);
    device.told().await;
    let named = says(&board(1), vec![("boards/name", json!(1)), ("boards/pins", json!(note(8)))]);
    let its_pin = says(&note(8), vec![("notes/at", json!(8))]);
    device.goes_on(vec![(&question.asks(), answer(vec![named, its_pin], None))], 8).await;
    let told = device.told().await.expect("so few are named");
    assert!(told.contains(&7) && told.contains(&9), "{told:?}");
    let rows = device.reads_by_id(vec![board(9), note(7), board(1), note(8)], vec![question.key()]).await;
    assert_eq!(shown(&rows), [1, 8]);
}

/// As above, until the note is shown with the board it is on. Then it is
/// unpinned here: the board's row says that pin still, and the write that
/// waits says otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_that_is_taken_away_here_leads_nowhere() {
    let question = Question::Round(1);
    let device = Device::new().await;
    device.answered(&boards(), answer(vec![a_board(1, &[]), a_board(9, &[])], None), 4).await;
    device.answered(&question.asks(), answer(vec![a_board(1, &[])], None), 5).await;
    let by_its_id = json!({"boards": {"$": {"where": {"id": board(1)}}, "pins": {}}});
    device.answered(&by_its_id, answer(vec![a_board(1, &[7]), placed(7, 9)], None), 7).await;
    assert_eq!(device.read(question.scope()).await, [1, 7, 9]);
    device.writes(json!([["retract-triple", board(1), "boards/pins", note(7)]])).await;
    for named in [[board(9), note(7), board(1)], [board(1), note(7), board(9)]] {
        let rows = device.reads_by_id(named.to_vec(), vec![question.key()]).await;
        assert_eq!(shown(&rows), [1], "{named:?}");
    }
    assert_eq!(device.read(question.scope()).await, [1]);
}

/// A write that says something of the note shows it, and the board it is on
/// with it. So does one that pins it there again. When either is taken back,
/// the note leads there no more, also for a host that reads the other board
/// alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_the_answer_left_out_leads_on_while_a_write_shows_it() {
    let (device, question, scope) = with_a_note_left_out().await;
    let reads = |ids: Vec<String>| device.reads_by_id(ids, vec![query_hash(&question)]);
    for steps in [
        json!([["add-triple", note(5), "notes/text", 1]]),
        json!([["add-triple", board(1), "boards/pins", note(5)]]),
    ] {
        let write = device.writes(steps.clone()).await;
        assert_eq!(device.read(scope.clone()).await, [1, 3, 5], "{steps}");
        assert_eq!(shown(&reads(vec![board(3), note(5), board(1)]).await), [1, 3, 5], "{steps}");
        device.reactor.discard_waiting(&[write]).await.expect("taken back");
        assert_eq!(shown(&reads(vec![board(3)]).await), Vec::<u32>::new(), "{steps}");
        assert_eq!(device.read(scope.clone()).await, [1], "{steps}");
    }
}

/// The server takes the write. It tells each link of a row that it answered
/// with, so the first frame that is as new as the write is a word on the note
/// too. Until then the note is shown, and the board it is on with it, also to
/// a host that reads that board alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_is_written_to_here_is_shown_under_a_row_until_a_frame_is_as_new() {
    let (device, question, scope) = with_a_note_left_out().await;
    let reads = |ids: Vec<String>| device.reads_by_id(ids, vec![query_hash(&question)]);
    device.writes(json!([["add-triple", note(5), "notes/text", 1]])).await;
    assert_eq!(device.read(scope.clone()).await, [1, 3, 5], "while it waits");
    device.takes(Some(8)).await;
    device.settles().await;
    assert_eq!(shown(&reads(vec![board(3)]).await), [3], "though nobody has read the note again");
    device.told().await;
    for upto in [7, 8] {
        assert_eq!(device.read(scope.clone()).await, [1, 3, 5], "before a frame up to {upto}");
        assert_eq!(shown(&reads(vec![board(3), note(5), board(1)]).await), [1, 3, 5]);
        device.goes_on(vec![], upto).await;
        assert_eq!(device.told().await, Some(if upto == 8 { vec![3, 5] } else { vec![] }));
    }
    assert_eq!(shown(&reads(vec![board(3), note(5), board(1)]).await), [1]);
    assert_eq!(device.read(scope).await, [1], "the frame is as new as the write");
}

/// A question for the boards that are called 1, my notes pinned to them, and
/// the boards those are on, and how a host reads it. Note 5, on board 3, is
/// pinned to board 1 by what the device knows from before, and the answer has
/// left it out.
async fn with_a_note_left_out() -> (Device, Value, Scope) {
    let question = json!({"boards": {
        "$": {"where": {"name": 1}},
        "pins": {"$": {"where": {"owner": "me"}}, "board": {}},
    }});
    let called_1 = Scope::of("boards").with("boards/name", json!(1));
    let their_boards = Follow::forward("boards/pins").then(Follow::forward("notes/board"));
    let scope = called_1.following(their_boards).for_question(&query_hash(&question), None);
    let mut note_5 = of_mine(5);
    note_5.push(json!([note(5), "notes/board", board(3), 1]));
    let device = Device::new().await;
    let every = json!({"boards": {"pins": {}}});
    device.answered(&every, answer(vec![a_board(1, &[5]), a_board(3, &[]), note_5], None), 4).await;
    device.closes(&every).await;
    device.answered(&question, answer(vec![a_board(1, &[])], None), 5).await;
    assert_eq!(device.read(scope.clone()).await, [1]);
    device.told().await;
    (device, question, scope)
}

/// Note 4 is on board 1 by what the device knows from before, and the answer
/// has left it out. Then another device takes the board away, and it is shown
/// still for what this one writes to it. The answer says nothing of what lies
/// under a board that it lacks. So a screen that opens now shows the note
/// there again, for as long as the write waits. One that was open holds what
/// the answer said when it had the board.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_lies_under_a_board_that_a_write_alone_keeps_goes_with_the_write() {
    let (question, one) = (Question::OnBoards, Question::One(4).asks());
    let device = Device::new().await;
    device.answered(&one, answer(vec![placed(4, 1)], None), 4).await;
    device.closes(&one).await;
    device.answered(&question.asks(), answer(vec![a_board(1, &[])], None), 5).await;
    let mut open = Screen::opens(question, &device).await;
    let write = device.writes(json!([["add-triple", board(1), "boards/name", 7]])).await;
    open.is_told(&device).await;
    assert_eq!(open.shows(), ["board 1"]);

    device.goes_on(vec![(&question.asks(), answer(vec![a_board(2, &[])], None))], 6).await;
    open.is_told(&device).await;
    assert_eq!(open.shows(), ["board 1", "board 2"]);
    let mut opened_now = Screen::opens(question, &device).await;
    assert_eq!(opened_now.shows(), ["board 1", "board 1: note 4 at 4", "board 2"]);

    device.reactor.discard_waiting(&[write]).await.expect("taken back");
    let changed = device.reactor.settled_device_changes().await.expect("told");
    for screen in [&mut open, &mut opened_now] {
        screen.hears(&changed, &device).await;
        assert_eq!(screen.shows(), ["board 2"]);
    }
    assert_eq!(device.read(question.scope()).await, [2]);
}

/// A question that nobody had open is asked again, and its answer is what is
/// kept of it. Another answer had taken a note off the board meanwhile, and a
/// screen that opened then has read the board without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_same_answer_links_to_again_is_named() {
    let device = Device::new().await;
    device.answered(&pinned(), pins_are(&[1, 2]), 5).await;
    device.closes(&pinned()).await;
    let texts = json!({"boards": {"pins": {"$": {"fields": ["text"]}}}});
    device.answered(&texts, answer(vec![a_board(9, &[1]), says(&note(1), Vec::new())], None), 7).await;
    device.closes(&texts).await;

    device.reactor.subscribe(pinned()).await;
    assert_eq!(device.read(boards_and_pins()).await, [1, 9]);
    device.told().await;
    // Somebody has pinned it there again.
    device.answered(&pinned(), pins_are(&[1, 2]), 9).await;
    assert_eq!(device.told().await, Some(vec![2, 9]));
}

/// A board, the notes pinned to it, and the board each of those is on. Note 5
/// is pinned to the board it is on: each leads to the other. The server's
/// next answer holds neither. A write that pins note 2 to the board keeps the
/// board, and note 5 with it, until it is taken back. The host is told of
/// what the write touched, reads that again, and finds nothing there for the
/// other's sake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_that_lead_to_each_other_do_not_keep_each_other() {
    let question = Question::Round(1);
    let both = || answer(vec![a_board(1, &[5]), placed(5, 1)], None);
    let device = Device::new().await;
    device.answered(&boards(), both(), 4).await;
    device.closes(&boards()).await;
    device.answered(&question.asks(), both(), 5).await;
    assert_eq!(device.read(question.scope()).await, [1, 5]);
    let write = device.writes(json!([["add-triple", board(1), "boards/pins", note(2)]])).await;
    device.answered(&question.asks(), answer(Vec::new(), None), 7).await;
    let reads = |ids| device.reads_by_id(ids, vec![question.key()]);
    assert_eq!(shown(&reads(vec![board(1), note(5)]).await), [1, 5]);
    device.reactor.discard_waiting(&[write]).await.expect("taken back");
    assert_eq!(shown(&reads(vec![board(1), note(2)]).await), Vec::<u32>::new());
    assert_eq!(shown(&reads(vec![note(5)]).await), Vec::<u32>::new());
    assert_eq!(device.read(question.scope()).await, Vec::<u32>::new());
}

/// Note 5 is shown for the sake of the board it was pinned to, and the board
/// it is on for the note's. Then another device takes the pin off: the board
/// it was pinned to is shown still, and leads to neither any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_is_led_to_no_longer_leads_nowhere() {
    let question = Question::Round(1);
    let called_the_same = says(&board(3), vec![("boards/name", json!(1))]);
    let all = || answer(vec![a_board(1, &[5]), placed(5, 3), called_the_same.clone()], None);
    let device = Device::new().await;
    device.answered(&boards(), all(), 4).await;
    device.closes(&boards()).await;
    device.answered(&question.asks(), all(), 5).await;
    assert_eq!(device.read(question.scope()).await, [1, 3, 5]);
    device.writes(json!([["add-triple", board(1), "boards/pins", note(2)]])).await;
    device.answered(&question.asks(), answer(Vec::new(), None), 7).await;
    let reads = |ids| device.reads_by_id(ids, vec![question.key()]);
    assert_eq!(shown(&reads(vec![board(1), board(3), note(5)]).await), [1, 3, 5]);
    // What the board is called is not asked for.
    let its_pins = json!({"boards": {"$": {"where": {"id": board(1)}, "fields": ["id"]}, "pins": {}}});
    device.answered(&its_pins, answer(vec![says(&board(1), Vec::new())], None), 8).await;
    assert_eq!(shown(&reads(vec![board(3)]).await), Vec::<u32>::new());
    assert_eq!(shown(&reads(vec![board(1), board(3), note(5)]).await), [1]);
}

/// Note 2 is shown for the sake of board 8, which it was pinned to since the
/// answer. Then it is taken off. A host is told of the board, and reads the
/// note with it. That is pinned to board 9 all along, and the answer has
/// passed it: a read that goes on from board 9 does not find it for what it
/// was shown for before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_row_was_shown_for_is_forgotten_with_that() {
    let question = Question::MyPins;
    let note_2 = || says(&note(2), vec![("notes/at", json!(2))]);
    let device = Device::new().await;
    let known = vec![a_board(8, &[]), a_board(9, &[2]), note_2()];
    device.answered(&pinned(), answer(known, None), 4).await;
    device.closes(&pinned()).await;
    device.answered(&question.asks(), answer(vec![a_board(8, &[]), a_board(9, &[])], None), 5).await;
    assert_eq!(device.read(question.scope()).await, [8, 9]);

    // Two answers with one number, of which the second was worked out later.
    let eight = |pins: Value| json!({"boards": {"$": {"where": {"id": board(8)}}, "pins": pins}});
    device.answered(&eight(json!({})), answer(vec![a_board(8, &[2]), note_2()], None), 7).await;
    assert_eq!(device.read(question.scope()).await, [2, 8, 9]);
    device.told().await;
    let without = answer(vec![a_board(8, &[])], None);
    device.answered(&eight(json!({"$": {"fields": ["at"]}})), without, 7).await;
    assert_eq!(device.told().await, Some(vec![8]));
    let both = device.reads_by_id(vec![note(2), board(8)], vec![question.key()]).await;
    assert_eq!(shown(&both), [8]);
    let its_pins = [Follow::forward("boards/pins")];
    let from_nine = what_these_lead_to("boards", &[board(9)], &its_pins, &question.asks());
    assert_eq!(device.read(from_nine).await, [9]);
}

// ---------------------------------------------------------------------------
// Beyond the row a link leads to
// ---------------------------------------------------------------------------

/// Links as a host says them.
fn said(follow: &[Follow]) -> Value {
    let link = |link: &Follow| {
        json!({"attr": link.attr, "reverse": link.reverse, "filter": link.for_filter, "follow": said(&link.follow)})
    };
    follow.iter().map(link).collect()
}

/// What the rows `ids` of `space` lead to by `follow`, for a host that shows
/// those rows for the question already.
fn what_these_lead_to(space: &str, ids: &[String], follow: &[Follow], question: &Value) -> Scope {
    let these = json!({"in": format!("{space}/id"), "vs": ids, "one": true});
    let asked = json!({"key": query_hash(question), "shown": true});
    let scope = json!({"ns": space, "follow": said(follow), "page": {"pred": these}, "asked": asked});
    Scope::from_json(&scope).expect("a scope")
}

/// My notes, the board of each, and what is pinned to that. A note of mine is
/// put on a board that has lain here all along with its pins. The write names
/// the note and the board. Nobody names the pins, of which nothing changed:
/// the host reads them for the board it is handed, and for no board that the
/// question does not come to. What it knew of the question it knows still.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_lies_beyond_a_new_link_is_read_for_the_row_it_leads_to() {
    let question = json!({"notes": {"$": {"where": {"owner": "me"}}, "board": {"pins": {"$": {"fields": ["at"]}}}}});
    let its_pins = [Follow::forward("boards/pins")];
    let to_its_pins = Follow::forward("notes/board").then(its_pins[0].clone());
    let mine = Scope::of("notes").with("notes/owner", json!("me")).following(to_its_pins);
    let device = Device::new().await;
    device.answered(&pinned(), pins_are(&[7]), 4).await;
    device.answered(&question, answer(vec![of_mine(1)], None), 5).await;
    assert_eq!(device.read(mine.for_question(&query_hash(&question), None)).await, [1]);
    let pins = || device.read(what_these_lead_to("boards", &[board(9)], &its_pins, &question));
    assert_eq!(pins().await, Vec::<u32>::new());
    device.told().await;

    let write = device.writes(json!([["add-triple", note(1), "notes/board", board(9)]])).await;
    assert_eq!(device.told().await, Some(vec![1, 9]));
    let reads = |ids: Vec<String>| device.reads_by_id(ids, vec![query_hash(&question)]);
    assert_eq!(shown(&reads(vec![note(1), board(9)]).await), [1, 9]);
    assert_eq!(pins().await, [7, 9]);
    let all = || reads(vec![note(7), board(9), note(1)]);
    assert_eq!(shown(&all().await), [1, 7, 9]);
    device.reactor.discard_waiting(&[write]).await.expect("taken back");
    assert_eq!(shown(&all().await), [1]);
}

/// A host reads by its id what a note of mine leads to. That does not say
/// which notes the question asks for: a note of another's, put on a board
/// here, brings no board into a list of mine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_what_a_row_leads_to_does_not_say_what_is_asked_for() {
    let question = json!({"notes": {"$": {"where": {"owner": "me"}}, "board": {}}});
    let its_board = [Follow::forward("notes/board")];
    let mine = Scope::of("notes").with("notes/owner", json!("me")).following(its_board[0].clone());
    let on = |n: u32, owner: &str, on: Option<u32>| {
        let mut facts = vec![("notes/owner", json!(owner))];
        facts.extend(on.map(|on| ("notes/board", json!(board(on)))));
        says(&note(n), facts)
    };
    let device = Device::new().await;
    device.knows_all(vec![on(5, "them", None)], 3).await;
    device.answered(&boards(), answer(vec![a_board(8, &[]), a_board(9, &[])], None), 4).await;
    device.answered(&question, answer(vec![on(1, "me", Some(8)), a_board(8, &[])], None), 5).await;
    assert_eq!(device.read(mine.for_question(&query_hash(&question), None)).await, [1, 8]);
    assert_eq!(device.read(what_these_lead_to("notes", &[note(1)], &its_board, &question)).await, [1, 8]);
    device.writes(json!([["add-triple", note(5), "notes/board", board(9)]])).await;
    let rows = device.reads_by_id(vec![board(9)], vec![query_hash(&question)]).await;
    assert_eq!(shown(&rows), Vec::<u32>::new());
}

/// My notes, each with its board, and the server has not answered yet: all
/// that the device has of them is shown. A host reads two boards by their
/// ids. No note of mine is on board 9, so the question does not come to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_nothing_leads_to_is_not_shown_before_the_first_answer() {
    let question = json!({"notes": {"$": {"where": {"owner": "me"}}, "board": {}}});
    let mine = Scope::of("notes").with("notes/owner", json!("me")).following(Follow::forward("notes/board"));
    let mut note_1 = of_mine(1);
    note_1.push(json!([note(1), "notes/board", board(8), 1]));
    let device = Device::new().await;
    device.knows_all(vec![note_1], 3).await;
    device.answered(&boards(), answer(vec![a_board(8, &[]), a_board(9, &[])], None), 4).await;
    device.reactor.subscribe(question.clone()).await;
    assert_eq!(device.read(mine.for_question(&query_hash(&question), None)).await, [1, 8]);
    let rows = device.reads_by_id(vec![board(9), board(8), note(1)], vec![query_hash(&question)]).await;
    assert_eq!(shown(&rows), [1, 8]);
}

/// My notes and hers, each with its board. A host reads them by whose they
/// are, mine first. The question asks for both, and a board comes with a note
/// made here, whosever that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_that_is_read_by_several_values_asks_for_the_rows_of_each() {
    let question = json!({"notes": {"$": {"where": {"owner": {"$in": ["me", "her"]}}}, "board": {}}});
    let whose = |owner: &str| {
        let notes = Scope::of("notes").with("notes/owner", json!(owner)).following(Follow::forward("notes/board"));
        notes.for_question(&query_hash(&question), None)
    };
    for owner in ["me", "her"] {
        let device = Device::new().await;
        device.answered(&boards(), answer(vec![a_board(9, &[])], None), 4).await;
        device.answered(&question, answer(Vec::new(), None), 5).await;
        assert_eq!(device.read(whose("me")).await, Vec::<u32>::new());
        assert_eq!(device.read(whose("her")).await, Vec::<u32>::new());
        let made = json!([
            ["add-triple", note(1), "notes/id", note(1)],
            ["add-triple", note(1), "notes/owner", owner],
            ["add-triple", note(1), "notes/board", board(9)],
        ]);
        device.writes(made).await;
        let rows = device.reads_by_id(vec![note(1), board(9)], vec![query_hash(&question)]).await;
        assert_eq!(shown(&rows), [1, 9], "the note is for {owner}");
    }
}

/// My first note by its text, with its board. Where a text stands is for the
/// host to say, so a note of mine that the answer does not hold may lie past
/// the end of it, and is shown. Its board is shown with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_may_lie_past_the_end_leads_to_what_it_links_to() {
    let question = json!({"notes": {
        "$": {"where": {"owner": "me"}, "order": {"text": "asc"}, "limit": 1},
        "board": {},
    }});
    let by_its_text = Order { attr: "notes/text".to_string(), descending: false, one: true };
    let mine = Scope::of("notes").with("notes/owner", json!("me")).following(Follow::forward("notes/board"));
    let on = |n: u32, on: u32| {
        let text = json!(format!("note {n}"));
        says(&note(n), vec![("notes/owner", json!("me")), ("notes/text", text), ("notes/board", json!(board(on)))])
    };
    let device = Device::new().await;
    device.answered(&boards(), answer(vec![a_board(8, &[]), a_board(9, &[])], None), 3).await;
    device.knows_all(vec![on(1, 8), on(2, 9)], 4).await;
    let end = json!([note(1), "notes/text", "note 1", 1]);
    let page = json!({"start-cursor": end, "end-cursor": end, "has-next-page?": true, "has-previous-page?": false});
    device.answered(&question, answer(vec![on(1, 8), a_board(8, &[])], Some(page)), 5).await;
    assert_eq!(device.read(mine.for_question(&query_hash(&question), Some(by_its_text))).await, [1, 2, 8, 9]);
    let rows = device.reads_by_id(vec![board(9), note(2)], vec![query_hash(&question)]).await;
    assert_eq!(shown(&rows), [2, 9]);
}

// ---------------------------------------------------------------------------
// Any story at all
// ---------------------------------------------------------------------------

/// Numbers without a pattern, the same at every run.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn of<T: Clone>(&mut self, all: &[T]) -> Option<T> {
        (!all.is_empty()).then(|| all[self.below(all.len() as u64) as usize].clone())
    }
}

/// Notes and boards: all the server has, or what a host holds of them.
#[derive(Clone, Debug, Default)]
struct World {
    notes: BTreeMap<u32, Note>,
    /// Each with the notes pinned to it.
    boards: BTreeMap<u32, BTreeSet<u32>>,
    /// What each is called: a number, its own at first. None for one that
    /// this device linked something to and has not met.
    names: BTreeMap<u32, u32>,
    /// The server's clock. Two of its transactions are often of one moment,
    /// and none is of the moment 0, which stands for one that nobody knows.
    clock: i64,
}

#[derive(Clone, Debug, Default)]
struct Note {
    mine: bool,
    at: u32,
    text: u32,
    on: Option<u32>,
    made: i64,
}

impl World {
    /// What rows of the device's say.
    fn of<'a>(rows: impl Iterator<Item = (&'a String, &'a Facts)>) -> World {
        let mut world = World::default();
        for (id, facts) in rows {
            let said = |attr: &str| facts.iter().find(|fact| &*fact.attr == attr).map(|fact| fact.value.to_json());
            let number = |attr: &str| said(attr).and_then(|value| value.as_u64()).unwrap_or(0) as u32;
            let linked = |attr: &str| {
                let links = facts.iter().filter(|fact| &*fact.attr == attr);
                links.map(|fact| number_of(&fact.value.to_eid().to_text().expect("an id made here"))).collect()
            };
            if is_board(id) {
                world.boards.insert(number_of(id), linked("boards/pins"));
                if said("boards/name").is_some() {
                    world.names.insert(number_of(id), number("boards/name"));
                }
            } else {
                let on: BTreeSet<u32> = linked("notes/board");
                let own = facts.iter().find(|fact| &*fact.attr == "notes/id");
                let note = Note {
                    mine: said("notes/owner") == Some(json!("me")),
                    at: number("notes/at"),
                    text: number("notes/text"),
                    on: on.first().copied(),
                    made: own.map_or(0, |fact| fact.time),
                };
                world.notes.insert(number_of(id), note);
            }
        }
        world
    }

    /// The boards that are called `name`.
    fn called(&self, name: u32) -> impl Iterator<Item = u32> + '_ {
        self.boards.keys().copied().filter(move |board| self.names.get(board) == Some(&name))
    }
}

/// What one write does, of this device's or another's.
#[derive(Clone, Debug)]
enum Change {
    Make { n: u32, mine: bool, at: u32, on: Option<u32> },
    Give { n: u32, mine: bool },
    Move { n: u32, at: u32 },
    Say { n: u32, text: u32 },
    Put { n: u32, on: u32 },
    Delete { n: u32 },
    Hang { board: u32 },
    Name { board: u32, name: u32 },
    Clear { board: u32 },
    Pin { board: u32, n: u32 },
    Unpin { board: u32, n: u32 },
}

impl Change {
    /// Change the server's world. `false`: what it is about is not there,
    /// and the server refuses it.
    fn done(&self, world: &mut World) -> bool {
        if let Change::Make { n, mine, at, on } = *self {
            if on.is_some_and(|on| !world.boards.contains_key(&on)) {
                return false;
            }
            return world.notes.insert(n, Note { mine, at, text: 0, on, made: world.clock }).is_none();
        }
        match *self {
            Change::Make { .. } => true,
            Change::Hang { board } => {
                world.names.insert(board, board);
                world.boards.insert(board, BTreeSet::new()).is_none()
            }
            Change::Name { board, name } => world.names.get_mut(&board).map(|held| *held = name).is_some(),
            Change::Clear { board } => {
                world.names.remove(&board);
                for note in world.notes.values_mut().filter(|note| note.on == Some(board)) {
                    note.on = None;
                }
                world.boards.remove(&board).is_some()
            }
            Change::Delete { n } => {
                for pins in world.boards.values_mut() {
                    pins.remove(&n);
                }
                world.notes.remove(&n).is_some()
            }
            Change::Pin { board, n } | Change::Unpin { board, n } => {
                let there = world.notes.contains_key(&n);
                let Some(pins) = world.boards.get_mut(&board).filter(|_| there) else { return false };
                pins.remove(&n);
                if let Change::Pin { .. } = self {
                    pins.insert(n);
                }
                true
            }
            Change::Put { on, .. } if !world.boards.contains_key(&on) => false,
            Change::Give { n, .. } | Change::Move { n, .. } | Change::Say { n, .. } | Change::Put { n, .. } => {
                let Some(note) = world.notes.get_mut(&n) else { return false };
                match *self {
                    Change::Give { mine, .. } => note.mine = mine,
                    Change::Move { at, .. } => note.at = at,
                    Change::Say { text, .. } => note.text = text,
                    Change::Put { on, .. } => note.on = Some(on),
                    _ => unreachable!("matched above"),
                }
                true
            }
        }
    }

    /// The note it changes.
    fn of_note(&self) -> Option<u32> {
        match *self {
            Change::Hang { .. } | Change::Name { .. } | Change::Clear { .. } => None,
            Change::Make { n, .. }
            | Change::Give { n, .. }
            | Change::Move { n, .. }
            | Change::Say { n, .. }
            | Change::Put { n, .. }
            | Change::Delete { n }
            | Change::Pin { n, .. }
            | Change::Unpin { n, .. } => Some(n),
        }
    }

    fn steps(&self) -> Value {
        let whose = |mine: bool| if mine { "me" } else { "them" };
        match *self {
            Change::Make { n, mine, at, on } => {
                let id = note(n);
                let mut steps = vec![
                    json!(["add-triple", id, "notes/id", id]),
                    json!(["add-triple", id, "notes/owner", whose(mine)]),
                    json!(["add-triple", id, "notes/at", at]),
                    json!(["add-triple", id, "notes/text", 0]),
                ];
                steps.extend(on.map(|on| json!(["add-triple", id, "notes/board", board(on)])));
                json!(steps)
            }
            Change::Give { n, mine } => json!([["add-triple", note(n), "notes/owner", whose(mine)]]),
            Change::Move { n, at } => json!([["add-triple", note(n), "notes/at", at]]),
            Change::Say { n, text } => json!([["add-triple", note(n), "notes/text", text]]),
            Change::Put { n, on } => json!([["add-triple", note(n), "notes/board", board(on)]]),
            Change::Delete { n } => json!([["delete-entity", note(n), "notes"]]),
            Change::Hang { board: n } => {
                json!([["add-triple", board(n), "boards/id", board(n)], ["add-triple", board(n), "boards/name", n]])
            }
            Change::Name { board: n, name } => json!([["add-triple", board(n), "boards/name", name]]),
            Change::Clear { board: n } => json!([["delete-entity", board(n), "boards"]]),
            Change::Pin { board: on, n } => json!([["add-triple", board(on), "boards/pins", note(n)]]),
            Change::Unpin { board: on, n } => json!([["retract-triple", board(on), "boards/pins", note(n)]]),
        }
    }
}

/// What is said of each note and board: attributes, each with a value.
type Said = BTreeMap<String, BTreeSet<(String, String)>>;

/// What an answer says.
fn all_said(answer: &Value) -> Said {
    let mut said = Said::new();
    for triple in answer[0]["data"]["datalog-result"]["join-rows"][0].as_array().expect("its rows") {
        let text = |at: usize| triple[at].as_str().expect("a text").to_string();
        said.entry(text(0)).or_default().insert((text(1), triple[2].to_string()));
    }
    said
}

/// What a screen asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Question {
    /// My notes by their place, few of their fields.
    Mine,
    /// Those of them that say this, which is asked for behind whose they are.
    MySays(u32),
    /// The first so many of them, or the last.
    Page { most: usize, last: bool },
    /// The ones the server made first, or last.
    Made { most: usize, last: bool },
    /// Every note, and all it says.
    Every,
    One(u32),
    OnBoards,
    Pinned,
    /// The notes on a board, found by what the board is called.
    On(u32),
    /// Those of them that are mine, which is asked for first.
    MineOn(u32),
    /// The boards that a note of mine is pinned to.
    WithMine,
    /// Every board, and mine of the notes pinned to it.
    MyPins,
    /// A board, the notes pinned to it, and the board each of those is on.
    Round(u32),
    /// A board, the notes on it, and the boards each of those is pinned to.
    Elsewhere(u32),
}

impl Question {
    fn asks(&self) -> Value {
        match self {
            Question::Mine => mine(),
            Question::MySays(text) => json!({"notes": {"$": {
                "where": {"owner": "me", "text": text},
                "order": {"at": "asc"},
                "fields": ["at"],
            }}}),
            Question::Page { most, last } => json!({"notes": {"$": {
                "where": {"owner": "me"},
                "order": {"at": if *last { "desc" } else { "asc" }},
                "limit": most,
                "fields": ["at"],
            }}}),
            Question::Made { most, last } => {
                let mut options = json!({"where": {"owner": "me"}, "limit": most, "fields": ["at"]});
                if *last {
                    options["order"] = json!({"serverCreatedAt": "desc"});
                }
                json!({"notes": {"$": options}})
            }
            Question::Every => json!({"notes": {}}),
            Question::One(n) => json!({"notes": {"$": {"where": {"id": note(*n)}}}}),
            Question::OnBoards => boards(),
            Question::Pinned => pinned(),
            Question::On(n) => json!({"notes": {"$": {"where": {"board.name": n}}}}),
            Question::MineOn(n) => json!({"notes": {"$": {"where": {"and": [{"owner": "me"}, {"board.name": n}]}}}}),
            Question::WithMine => json!({"boards": {"$": {"where": {"pins.owner": "me"}}}}),
            Question::MyPins => json!({"boards": {"pins": {"$": {"where": {"owner": "me"}, "fields": ["at"]}}}}),
            Question::Round(n) => json!({"boards": {
                "$": {"where": {"name": n}},
                "pins": {"$": {"fields": ["at"]}, "board": {}},
            }}),
            Question::Elsewhere(n) => json!({"boards": {
                "$": {"where": {"name": n}},
                "notes": {"$": {"fields": ["at"]}, "pinnedTo": {}},
            }}),
        }
    }

    fn key(&self) -> String {
        query_hash(&self.asks())
    }

    /// How a host reads the device for it.
    fn scope(&self) -> Scope {
        let my_notes = || Scope::of("notes").with("notes/owner", json!("me"));
        let (its_board, its_pins) = (Follow::forward("notes/board"), Follow::forward("boards/pins"));
        let (scope, order) = match self {
            Question::Mine => (my_notes(), Some(by_place(false))),
            Question::MySays(text) => {
                let says = Pred::Eq { attr: "notes/text".into(), value: Scalar::Number(f64::from(*text)), one: true };
                (my_notes().paged(Page { pred: Some(says), ..Page::default() }), Some(by_place(false)))
            }
            Question::Page { most, last } => {
                let page = Page { order: Some(by_place(*last)), keep: Some(most + 1), ..Page::default() };
                (my_notes().paged(page), Some(by_place(*last)))
            }
            // A host states no order of making, and reads them all.
            Question::Made { .. } => (my_notes(), None),
            Question::Every => (Scope::of("notes"), None),
            Question::One(n) => (Scope::of("notes").with("notes/id", json!(note(*n))), None),
            Question::OnBoards => (Scope::of("boards").following(Follow::reverse("notes/board")), None),
            Question::Pinned | Question::MyPins => (Scope::of("boards").following(its_pins), None),
            Question::On(_) => (Scope::of("notes").following(its_board.to_filter()), None),
            Question::MineOn(_) => (my_notes().following(its_board.to_filter()), None),
            Question::WithMine => (Scope::of("boards").following(its_pins.to_filter()), None),
            Question::Round(n) => {
                let called = Scope::of("boards").with("boards/name", json!(n));
                (called.following(its_pins.then(its_board)), None)
            }
            Question::Elsewhere(n) => {
                let called = Scope::of("boards").with("boards/name", json!(n));
                (called.following(Follow::reverse("notes/board").then(Follow::reverse("boards/pins"))), None)
            }
        };
        scope.for_question(&self.key(), order)
    }

    /// Its answer is a page.
    fn is_bounded(&self) -> bool {
        matches!(self, Question::Page { .. } | Question::Made { .. })
    }

    /// Its host has the store say what is in the page.
    fn is_listed(&self) -> bool {
        matches!(self, Question::Page { .. })
    }

    /// The attributes of which its answer says all there is.
    fn says_all_of(&self) -> &'static [&'static str] {
        match self {
            Question::Mine | Question::MySays(_) | Question::Page { .. } | Question::Made { .. } => &["notes/at"],
            Question::Every | Question::One(_) | Question::On(_) | Question::MineOn(_) => {
                &["notes/owner", "notes/at", "notes/text", "notes/board"]
            }
            Question::Pinned => &["boards/name", "boards/pins", "notes/at"],
            Question::OnBoards | Question::MyPins => &["boards/name", "notes/at"],
            Question::WithMine => &["boards/name"],
            Question::Round(_) | Question::Elsewhere(_) => &["boards/name", "notes/at", "notes/board"],
        }
    }

    /// What brings a row in: attributes of the row, and by a link of its own
    /// those of the rows it leads to.
    fn decides(&self) -> (&'static [&'static str], Option<(&'static str, &'static [&'static str])>) {
        match self {
            Question::Mine => (&["notes/owner"], None),
            Question::MySays(_) => (&["notes/owner", "notes/text"], None),
            Question::Page { .. } => (&["notes/owner", "notes/at"], None),
            Question::Made { .. } => (&["notes/owner", "notes/id"], None),
            Question::Every | Question::One(_) => (&["notes/id"], None),
            Question::On(_) => (&["notes/board"], Some(("notes/board", &["boards/name"]))),
            Question::MineOn(_) => (&["notes/owner", "notes/board"], Some(("notes/board", &["boards/name"]))),
            Question::WithMine => (&["boards/pins"], Some(("boards/pins", &["notes/owner"]))),
            Question::OnBoards | Question::Pinned | Question::MyPins => (&["boards/id"], None),
            Question::Round(_) | Question::Elsewhere(_) => (&["boards/name"], None),
        }
    }

    /// What brings a note in under a board, beside the link to it.
    fn decides_there(&self) -> &'static [&'static str] {
        match self {
            Question::MyPins => &["notes/owner"],
            _ => &[],
        }
    }

    /// Whether its answer says of each row in it whether that is one of the
    /// `other`'s. What lies across a link no answer says of a row.
    fn tells_of(&self, other: &Question) -> bool {
        let (own, across) = other.decides();
        // The server names a row by its id whatever is asked for.
        let is_of_the_same = |said: &str, attr: &str| namespace_of(said) == namespace_of(attr);
        let says = |attr: &&str| {
            let is_an_id = attr.ends_with("/id");
            self.says_all_of().iter().any(|said| said == attr || (is_an_id && is_of_the_same(said, attr)))
        };
        self != other && across.is_none() && own.iter().all(says)
    }

    /// The rows that its answer holds.
    fn holds(&self, world: &World) -> BTreeSet<String> {
        all_said(&self.answer(world)).into_keys().collect()
    }

    /// Whether the server looks at the question again for this change, when
    /// its last answer is that of `then`. Of a note that the answer does not
    /// hold it watches the first thing that is asked for, and not the next,
    /// nor what a page is ordered by. Across a link the first thing is what
    /// is asked of the far end, and the link is watched from those far ends
    /// that the answer came by. Of the notes under a board the link is the
    /// first thing, and what is asked for there the next.
    fn is_looked_at_for(&self, change: &Change, then: &World) -> bool {
        let held = self.notes(then).0;
        match (self, change) {
            (Question::MySays(_), Change::Say { n, .. }) => held.contains(n),
            (Question::Page { .. }, Change::Move { n, .. }) => held.contains(n),
            (Question::MineOn(_), Change::Put { n, .. }) => held.contains(n),
            (Question::On(_), Change::Put { n, on } | Change::Make { n, on: Some(on), .. }) => {
                held.iter().any(|held| held == n || then.notes[held].on == Some(*on))
            }
            (Question::WithMine, Change::Pin { n, .. }) | (Question::MyPins, Change::Give { n, .. }) => {
                self.boards(then).iter().any(|board| self.across(then, *board).contains(n))
            }
            (Question::MineOn(_), Change::Name { board, .. }) => held.iter().any(|n| then.notes[n].on == Some(*board)),
            _ => true,
        }
    }

    /// The notes it is about, in its order, and whether more follow. Of two
    /// at one place the one of the lesser number comes first, whose id is
    /// the lesser one too.
    fn notes(&self, world: &World) -> (Vec<u32>, bool) {
        let mut mine: Vec<u32> = world.notes.iter().filter(|(_, note)| note.mine).map(|(n, _)| *n).collect();
        mine.sort_by_key(|n| match self {
            Question::Made { .. } => (world.notes[n].made, *n),
            _ => (i64::from(world.notes[n].at), *n),
        });
        match self {
            Question::Mine => (mine, false),
            Question::MySays(text) => (mine.into_iter().filter(|n| world.notes[n].text == *text).collect(), false),
            Question::Page { most, last } | Question::Made { most, last } => {
                if *last {
                    mine.reverse();
                }
                let more = mine.len() > *most;
                mine.truncate(*most);
                (mine, more)
            }
            Question::One(n) => (world.notes.contains_key(n).then_some(*n).into_iter().collect(), false),
            Question::Every => (world.notes.keys().copied().collect(), false),
            Question::On(name) | Question::MineOn(name) => {
                let boards: Vec<u32> = world.called(*name).collect();
                let is_there = |note: &Note| note.on.is_some_and(|on| boards.contains(&on));
                let is_meant = |note: &Note| is_there(note) && (note.mine || matches!(self, Question::On(_)));
                (world.notes.iter().filter(|(_, note)| is_meant(note)).map(|(n, _)| *n).collect(), false)
            }
            _ => (Vec::new(), false),
        }
    }

    /// The boards it is about.
    fn boards(&self, world: &World) -> Vec<u32> {
        let boards = world.boards.keys().copied();
        match self {
            Question::Round(name) | Question::Elsewhere(name) => world.called(*name).collect(),
            Question::WithMine => boards.filter(|board| !self.across(world, *board).is_empty()).collect(),
            _ => boards.collect(),
        }
    }

    /// The notes across a board's link.
    fn across(&self, world: &World, board: u32) -> Vec<u32> {
        match self {
            Question::OnBoards | Question::Elsewhere(_) => {
                world.notes.iter().filter(|(_, note)| note.on == Some(board)).map(|(n, _)| *n).collect()
            }
            _ => {
                let pins = world.boards[&board].iter().copied();
                let only_mine = matches!(self, Question::MyPins | Question::WithMine);
                pins.filter(|n| world.notes.get(n).is_some_and(|note| note.mine || !only_mine)).collect()
            }
        }
    }

    /// What its screen shows of a world, line by line.
    fn shows(&self, world: &World) -> Vec<String> {
        match self {
            Question::Mine | Question::MySays(_) | Question::Page { .. } | Question::Made { .. } => {
                self.notes(world).0.iter().map(|n| format!("note {n} at {}", world.notes[n].at)).collect()
            }
            Question::Every | Question::One(_) | Question::On(_) | Question::MineOn(_) => {
                let line = |n: &u32| {
                    let Note { mine, at, text, .. } = &world.notes[n];
                    format!("note {n} at {at} says {text}, mine: {mine}")
                };
                self.notes(world).0.iter().map(line).collect()
            }
            Question::OnBoards
            | Question::Pinned
            | Question::WithMine
            | Question::MyPins
            | Question::Round(_)
            | Question::Elsewhere(_) => {
                let mut lines = Vec::new();
                for board in self.boards(world) {
                    lines.push(format!("board {board}"));
                    for n in self.across(world, board).into_iter().filter(|_| *self != Question::WithMine) {
                        let Note { at, on, .. } = &world.notes[&n];
                        lines.push(format!("board {board}: note {n} at {at}"));
                        let on = on.filter(|on| matches!(self, Question::Round(_)) && world.boards.contains_key(on));
                        lines.extend(on.map(|on| format!("board {board}: note {n} is on board {on}")));
                        let pinned = world.boards.iter().filter(|(_, pins)| pins.contains(&n));
                        let pinned = pinned.filter(|_| matches!(self, Question::Elsewhere(_)));
                        lines.extend(pinned.map(|(to, _)| format!("board {board}: note {n} is pinned to board {to}")));
                    }
                }
                lines
            }
        }
    }

    /// Whether `line` may stand on its screen beside all that is `right`.
    ///
    /// An answer that reads a link through a filter says which linked rows
    /// pass, and nothing of the others. A link that another device took away
    /// is among those: the board's row keeps it, as an earlier answer or a
    /// write of this device's said it, until an answer says all of the
    /// board's links. The note across it is shown only where the answer holds
    /// that note for another board's sake. So it is when the link is read from
    /// the note's side: of the board's links the answer says those that lead
    /// to the notes it holds, and shown is a board that it holds.
    fn may_keep(&self, line: &str, right: &[String]) -> bool {
        let Some((board, there)) = line.split_once(": ") else { return false };
        match self {
            Question::MyPins => {
                let elsewhere = |right: &String| right.split_once(": ").is_some_and(|(_, other)| other == there);
                right.iter().any(|right| right == board) && right.iter().any(elsewhere)
            }
            Question::Elsewhere(_) => {
                let Some((note, to)) = there.split_once(" is pinned to ") else { return false };
                let is_on_it = |right: &String| right.starts_with(&format!("{board}: {note} at "));
                let is_held = |right: &String| right == to || right.ends_with(&format!(" is pinned to {to}"));
                right.iter().any(is_on_it) && right.iter().any(is_held)
            }
            _ => false,
        }
    }

    /// The server's answer to it.
    fn answer(&self, world: &World) -> Value {
        let whose = |n: &u32| ("notes/owner", json!(if world.notes[n].mine { "me" } else { "them" }));
        let at = |n: &u32| ("notes/at", json!(world.notes[n].at));
        // The fact that says which note it is was made with the note.
        let says = |n: &u32, facts: Vec<(&str, Value)>| {
            let mut all = says(&note(*n), facts);
            all[0][3] = json!(world.notes[n].made);
            all
        };
        let a_board = |on: u32, pins: &[u32]| called(world.names[&on], a_board(on, pins));
        match self {
            Question::Mine | Question::Page { .. } | Question::Made { .. } => {
                let (notes, more) = self.notes(world);
                let ends = |n: Option<&u32>| {
                    n.map(|n| match self {
                        Question::Made { .. } => json!([note(*n), "notes/id", note(*n), world.notes[n].made]),
                        _ => json!([note(*n), "notes/at", world.notes[n].at, 1]),
                    })
                };
                let info = json!({
                    "start-cursor": ends(notes.first()), "end-cursor": ends(notes.last()),
                    "has-next-page?": more, "has-previous-page?": false,
                });
                answer(notes.iter().map(|n| says(n, vec![whose(n), at(n)])).collect(), Some(info))
            }
            Question::MySays(text) => {
                let all = |n: &u32| says(n, vec![whose(n), at(n), ("notes/text", json!(text))]);
                answer(self.notes(world).0.iter().map(all).collect(), None)
            }
            Question::Every | Question::One(_) | Question::On(_) | Question::MineOn(_) => {
                let all = |n: &u32| {
                    let Note { text, on, .. } = &world.notes[n];
                    let mut facts = vec![whose(n), at(n), ("notes/text", json!(text))];
                    // What a row holds one of comes with it, a link too.
                    facts.extend(on.map(|on| ("notes/board", json!(board(on)))));
                    says(n, facts)
                };
                let notes = self.notes(world).0;
                let mut rows: Vec<Vec<Value>> = notes.iter().map(all).collect();
                if let Question::On(name) | Question::MineOn(name) = self {
                    // The filter looked at the boards, and at no more of them.
                    let boards: BTreeSet<u32> = notes.iter().filter_map(|n| world.notes[n].on).collect();
                    rows.extend(boards.into_iter().map(|on| vec![json!([board(on), "boards/name", name, 1])]));
                }
                answer(rows, None)
            }
            Question::OnBoards
            | Question::Pinned
            | Question::WithMine
            | Question::MyPins
            | Question::Round(_)
            | Question::Elsewhere(_) => {
                let mut rows = Vec::new();
                for on in self.boards(world) {
                    let there = self.across(world, on);
                    // Where the link is held at the board, it says those it
                    // was followed to, and no others.
                    let says_no_pins = matches!(self, Question::OnBoards | Question::Elsewhere(_));
                    rows.push(a_board(on, if says_no_pins { &[] } else { &there }));
                    for n in &there {
                        let (id, its_board) = (note(*n), world.notes[n].on);
                        match self {
                            Question::WithMine => rows.push(vec![json!([id, "notes/owner", "me", 1])]),
                            Question::MyPins => rows.push(says(n, vec![at(n), whose(n)])),
                            Question::Pinned => rows.push(says(n, vec![at(n)])),
                            _ => {
                                let mut facts = vec![at(n)];
                                facts.extend(its_board.map(|on| ("notes/board", json!(board(on)))));
                                rows.push(says(n, facts));
                            }
                        }
                        if let (Question::Round(_), Some(on)) = (self, its_board) {
                            rows.push(a_board(on, &[]));
                        }
                        if let Question::Elsewhere(_) = self {
                            let pinned = world.boards.iter().filter(|(_, pins)| pins.contains(n));
                            rows.extend(pinned.map(|(to, _)| a_board(*to, &[*n])));
                        }
                    }
                }
                answer(rows, None)
            }
        }
    }
}

/// A server as Instant's is: it looks at every open question again after
/// something changed, each at a state of its own, and says in one frame which
/// answers are others, and a state that none of them is older than.
///
/// Instant's does not look at each question for every change
/// ([`Question::is_looked_at_for`]). In half of the stories this one does.
struct Server {
    looks_for_all: bool,
    /// Its world after each transaction, the first an empty one.
    worlds: Vec<World>,
    /// What made each of them of the one before.
    changes: Vec<Change>,
    /// What each open question was last told.
    open: BTreeMap<Question, Answer>,
    /// The state every frame so far has reached.
    reached: usize,
    /// What it sent and the device has not had yet.
    wire: VecDeque<Frame>,
}

enum Frame {
    Answers(Answer, i64),
    GoesOn(Vec<Answer>, i64),
    Takes(i64),
}

#[derive(Clone)]
struct Answer {
    question: Question,
    /// What it was asked under. A question that was closed and is asked again
    /// has another text, and what is on its way still names the one before.
    text: Value,
    /// The state it is of.
    state: usize,
    result: Value,
}

/// The number of the transaction that left the server's world in a state.
fn number(state: usize) -> i64 {
    state as i64 + 1
}

impl Server {
    fn now(&self) -> usize {
        self.worlds.len() - 1
    }

    /// One transaction. `false`: refused, and nothing is changed.
    fn takes(&mut self, change: &Change) -> bool {
        let mut world = self.worlds[self.now()].clone();
        world.clock = number(self.now()) / 3 + 1;
        let taken = change.done(&mut world);
        if taken {
            self.worlds.push(world);
            self.changes.push(change.clone());
        }
        taken
    }

    fn some_state_since(&self, rng: &mut Rng, state: usize) -> usize {
        state + rng.below((self.now() - state + 1) as u64) as usize
    }

    /// The device asks something.
    fn is_asked(&mut self, rng: &mut Rng, question: Question, text: Value) {
        let state = self.some_state_since(rng, self.reached);
        let answer = Answer { question, text, state, result: question.answer(&self.worlds[state]) };
        self.wire.push_back(Frame::Answers(answer.clone(), number(self.reached)));
        self.open.insert(question, answer);
    }

    /// It looks at every open question again, at the `last` state or at some
    /// states since it last did.
    fn looks(&mut self, rng: &mut Rng, last: bool) {
        self.reached = if last { self.now() } else { self.some_state_since(rng, self.reached) };
        let mut others = Vec::new();
        for (question, told) in std::mem::take(&mut self.open) {
            let state = self.some_state_since(rng, told.state.max(self.reached));
            let then = &self.worlds[told.state];
            let mut since = self.changes[told.state..state].iter();
            if !self.looks_for_all && !since.any(|change| question.is_looked_at_for(change, then)) {
                self.open.insert(question, told);
                continue;
            }
            let answer = Answer { state, result: question.answer(&self.worlds[state]), ..told.clone() };
            if answer.result != told.result {
                others.push(answer.clone());
            }
            self.open.insert(question, answer);
        }
        self.wire.push_back(Frame::GoesOn(others, number(self.reached)));
    }
}

/// Where a question comes to rows of a namespace, and by which links it goes
/// on from there.
struct Place {
    space: String,
    follow: Vec<Follow>,
}

/// Every such place: that of the rows it asks for by themselves, and the far
/// end of each link.
fn places(scope: &Scope) -> Vec<Place> {
    fn across(follow: &[Follow], all: &mut Vec<Place>) {
        for link in follow {
            let space = match (&*link.attr, link.reverse) {
                ("notes/board", false) => "boards",
                ("boards/pins", false) => "notes",
                (attr, _) => namespace_of(attr),
            };
            all.push(Place { space: space.to_string(), follow: link.follow.clone() });
            across(&link.follow, all);
        }
    }
    let mut all = vec![Place { space: scope.ns.clone(), follow: scope.follow.clone() }];
    across(&scope.follow, &mut all);
    all
}

fn space_of(id: &str) -> &'static str {
    if is_board(id) {
        "boards"
    } else {
        "notes"
    }
}

/// A screen: it reads the device's rows for its question when it opens, and
/// from then on what it is told to read again. It holds what those reads
/// handed over, and draws from that.
///
/// A row that comes to a screen may link to rows that did not change, and it
/// alone is named then. So a host reads what a row leads to, once, when the
/// row comes: a row that the question asks for, or one across a link that
/// other links go on from. One that such a read does not hand over has not
/// come yet, though a write may name it: a board that this device pinned a
/// note to, before anybody told it what the board is called.
struct Screen {
    question: Question,
    held: BTreeMap<String, Facts>,
    /// The rows that were read with what they lead to, from the one place at
    /// which the question comes to such rows.
    followed: BTreeSet<String>,
}

fn by_text(rows: Rows) -> BTreeMap<String, Facts> {
    rows.entities.into_iter().map(|(id, facts)| (id.to_text().expect("an id made here"), facts)).collect()
}

impl Screen {
    async fn opens(question: Question, device: &Device) -> Screen {
        let rows = device.reads_scope(question.scope()).await;
        Screen::of(question, by_text(rows))
    }

    /// What a screen that opened now would hold, for a look at it: none does.
    async fn as_of_now(question: Question, device: &Device) -> Screen {
        let rows = device.reads_scope(question.scope().once()).await;
        Screen::of(question, by_text(rows))
    }

    fn of(question: Question, read: BTreeMap<String, Facts>) -> Screen {
        let mut screen = Screen { question, followed: BTreeSet::new(), held: BTreeMap::new() };
        screen.holds(read);
        screen
    }

    /// A read went on from each of these rows, from the place it came to it
    /// at. When the question comes to such rows at several, nobody can say
    /// from which it did: they are followed whenever they are named.
    fn holds(&mut self, read: BTreeMap<String, Facts>) {
        let places = places(&self.question.scope());
        let is_alone = |id: &&String| places.iter().filter(|place| place.space == space_of(id)).count() == 1;
        self.followed.extend(read.keys().filter(is_alone).cloned());
        self.held.extend(read);
    }

    /// It hears of all that has changed by now.
    async fn is_told(&mut self, device: &Device) {
        device.settles().await;
        let changed = device.reactor.take_device_changes().await;
        self.hears(&changed, device).await;
    }

    async fn hears(&mut self, changed: &DeviceChanged, device: &Device) {
        if changed.all {
            *self = Screen::opens(self.question, device).await;
            return;
        }
        let told: Vec<String> = changed.ids.iter().filter_map(Eid::to_text).collect();
        if told.is_empty() {
            return;
        }
        if self.question.is_listed() {
            // A page of rows is listed again: what is in it is for the store
            // to say. Rows are then read as they are.
            let listed = Scope { only_ids: true, ..self.question.scope() };
            let listed = by_text(device.reads_scope(listed).await);
            self.held.retain(|id, _| listed.contains_key(id));
            let read: Vec<String> =
                listed.into_keys().filter(|id| told.contains(id) || !self.held.contains_key(id)).collect();
            let rows = device.reads_by_id(read, Vec::new()).await;
            assert!(rows.gone.is_empty(), "what is listed is there");
            self.held.extend(by_text(rows));
        } else {
            let asked = vec![self.question.key()];
            self.takes(device.reads_by_id(told, asked).await, device).await;
        }
    }

    /// What a read by ids for its question handed over.
    async fn takes(&mut self, rows: Rows, device: &Device) {
        let [Some(left_out)] = &rows.left_out[..] else {
            // Only a read of the scope can tell.
            *self = Screen::opens(self.question, device).await;
            return;
        };
        let left_out = left_out.iter().map(|at| &rows.entities[*at].0);
        let gone: Vec<String> = rows.gone.iter().chain(left_out).filter_map(Eid::to_text).collect();
        let mut rows = by_text(rows);
        for id in &gone {
            rows.remove(id);
            self.held.remove(id);
            self.followed.remove(id);
        }
        let new: Vec<String> = rows.keys().filter(|id| !self.followed.contains(*id)).cloned().collect();
        self.held.extend(rows);
        for Place { space, follow } in places(&self.question.scope()) {
            let there: Vec<String> = new.iter().filter(|id| space_of(id) == space).cloned().collect();
            if !follow.is_empty() && !there.is_empty() {
                let led_to = what_these_lead_to(&space, &there, &follow, &self.question.asks());
                self.holds(by_text(device.reads_scope(led_to).await));
            }
        }
    }

    fn world(&self) -> World {
        World::of(self.held.iter())
    }

    /// Whether there is a place on it for a line that the server has: a page
    /// may be full.
    fn has_a_place_for(&self, line: &str, server: &World) -> bool {
        let (id, mut world) = (row_of(line), self.world());
        if let Some(note) = server.notes.get(&number_of(&id)).filter(|_| self.question.is_bounded()) {
            world.notes.insert(number_of(&id), note.clone());
            return self.question.shows(&world).iter().any(|shown| shown == line);
        }
        true
    }

    fn shows(&self) -> Vec<String> {
        self.question.shows(&self.world())
    }
}

/// Whether a line shows a row under another one.
fn is_across_a_link(line: &str) -> bool {
    line.starts_with("board") && line.contains(": ")
}

/// Whether a line shows a row under the one that `other` shows.
fn is_under(line: &str, other: &str) -> bool {
    let Some((board, there)) = line.split_once(": ").filter(|_| is_across_a_link(line)) else { return false };
    let its_note = there.split_once(" is ").map(|(note, _)| format!("{board}: {note} at "));
    board == other || its_note.is_some_and(|note| other.starts_with(&note))
}

/// The row that a line begins with.
fn row_of(line: &str) -> String {
    let number = line.split(' ').nth(1).and_then(|n| n.trim_end_matches(':').parse().ok()).expect("a row's number");
    if line.starts_with("board") {
        board(number)
    } else {
        note(number)
    }
}

struct Story {
    rng: Rng,
    path: PathBuf,
    device: Device,
    server: Server,
    screens: Vec<Screen>,
    /// The questions the device has open.
    asked: BTreeSet<Question>,
    /// The state each answer the device has had was of.
    had: BTreeMap<Question, usize>,
    /// The number of the last word on each question that the device has had.
    said: BTreeMap<Question, i64>,
    /// The open questions that the server has answered over this connection.
    heard: BTreeSet<Question>,
    /// For each open question the rows that another one's answer held at any
    /// time since the last word on it, and could tell it of.
    told: BTreeMap<Question, BTreeSet<String>>,
    /// This device's writes that it has heard nothing of, oldest first, each
    /// with whether the server took it.
    line: VecDeque<(String, Change, bool)>,
    /// The rows that this device's other writes named, with the number the
    /// server took the last of those as.
    saved: BTreeMap<String, i64>,
    /// Every note and board there ever was, by whoever made it.
    notes: Vec<u32>,
    boards: Vec<u32>,
    /// What this device ever deleted, or tried to.
    deleted: BTreeSet<String>,
    log: Vec<String>,
}

/// Whatever breaks in the middle of a story, the story is told.
impl Drop for Story {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.log.join("\n"));
        }
    }
}

impl Story {
    async fn begins(seed: u64, dir: &Path) -> Story {
        let path = dir.join(format!("story-{seed}.sqlite"));
        let device = Device::online(&path).await;
        let mut rng = Rng(seed);
        let server = Server {
            looks_for_all: rng.one_in(2),
            worlds: vec![World::default()],
            changes: Vec::new(),
            open: BTreeMap::new(),
            reached: 0,
            wire: VecDeque::new(),
        };
        let mut story = Story {
            rng,
            path,
            device,
            server,
            screens: Vec::new(),
            asked: BTreeSet::new(),
            had: BTreeMap::new(),
            said: BTreeMap::new(),
            heard: BTreeSet::new(),
            told: BTreeMap::new(),
            line: VecDeque::new(),
            saved: BTreeMap::new(),
            notes: Vec::new(),
            boards: Vec::new(),
            deleted: BTreeSet::new(),
            log: vec![format!("story {seed}")],
        };
        // Other devices were here before.
        for _ in 0..12 {
            story.another_device_changes_something();
        }
        story
    }

    /// Two notes in three share theirs with others. One has few, so that it
    /// is often moved back to where it was.
    fn a_place(&mut self, n: u32) -> u32 {
        self.rng.below(4) as u32 * 1_000 + if n % 3 == 0 { n } else { 0 }
    }

    fn a_change(&mut self) -> Change {
        let new = |all: &[u32]| all.len() as u32 + 1;
        let (n, board) = (self.rng.of(&self.notes), self.rng.of(&self.boards));
        let (chance, mine) = (self.rng.below(22), self.rng.one_in(2));
        match (chance, n, board) {
            (0..=2, Some(n), _) => Change::Give { n, mine },
            (3..=4, Some(n), _) => Change::Move { n, at: self.a_place(n) },
            (5..=6, Some(n), _) => Change::Say { n, text: self.rng.below(3) as u32 },
            (7..=8, Some(n), Some(on)) => Change::Put { n, on },
            (9..=10, Some(n), _) => Change::Delete { n },
            (11, _, Some(board)) if self.rng.one_in(2) => Change::Clear { board },
            (12..=13, Some(n), Some(board)) => Change::Pin { board, n },
            (14, Some(n), Some(board)) => Change::Unpin { board, n },
            // It is called what another is, or was.
            (20..=21, _, Some(board)) => Change::Name { board, name: self.rng.of(&self.boards).unwrap_or(board) },
            (15, _, _) => {
                let board = new(&self.boards);
                self.boards.push(board);
                Change::Hang { board }
            }
            _ => {
                let n = new(&self.notes);
                self.notes.push(n);
                Change::Make { n, mine: !self.rng.one_in(3), at: self.a_place(n), on: board.filter(|_| mine) }
            }
        }
    }

    fn another_device_changes_something(&mut self) {
        let change = self.a_change();
        // It cannot know of what this device made and the server has not.
        if self.server.takes(&change) {
            self.log.push(format!("another device, as {}: {change:?}", number(self.server.now())));
        }
        if !self.rng.one_in(4) {
            self.server.looks(&mut self.rng, false);
        }
    }

    async fn this_device_changes_something(&mut self) {
        let change = self.a_change();
        self.log.push(format!("this device: {change:?}"));
        match change {
            Change::Delete { n } => self.deleted.insert(note(n)),
            Change::Clear { board: n } => self.deleted.insert(board(n)),
            _ => false,
        };
        let id = self.device.writes(change.steps()).await;
        self.line.push_back((id, change, false));
    }

    /// The server comes to the oldest write of this device's.
    async fn the_server_answers_a_write(&mut self) {
        let Some(at) = self.line.iter().position(|(_, _, taken)| !taken) else { return };
        if !self.rng.one_in(8) && self.server.takes(&self.line[at].1) {
            self.line[at].2 = true;
            let tx = number(self.server.now());
            self.log.push(format!("the server takes {:?} as {tx}", self.line[at].1));
            self.server.wire.push_back(Frame::Takes(tx));
            if !self.rng.one_in(4) {
                self.server.looks(&mut self.rng, false);
            }
        } else {
            let (id, change, _) = self.line.remove(at).expect("it is there");
            self.log.push(format!("this device takes back {change:?}"));
            let back = self.device.reactor.discard_waiting(&[id]).await.expect("taken back");
            assert_eq!(back.discarded.len(), 1);
        }
    }

    /// The next thing the server sent arrives.
    async fn a_frame_arrives(&mut self) {
        // That it took a write, and what became of the open questions, it
        // says apart: either may come first, whichever happened first.
        let next = |write: bool| {
            let mut wire = self.server.wire.iter();
            wire.position(|frame| matches!(frame, Frame::Takes(_)) == write)
        };
        let at = match (next(true), next(false)) {
            (Some(write), Some(other)) if self.rng.one_in(3) => write.max(other),
            _ => 0,
        };
        let Some(frame) = self.server.wire.remove(at) else { return };
        match frame {
            Frame::Answers(Answer { question, text: q, state, result }, upto) => {
                self.log.push(format!("arrives: the answer to {question:?}, of {}, up to {upto}", number(state)));
                let processed_tx_id = Some(upto);
                let message =
                    ServerMessage::AddQueryOk { q, result, processed_tx_id, version: None, processed_isn: None };
                deliver(&self.device.reactor, message).await;
                if self.asked.contains(&question) {
                    self.has_a_word(question, state, upto);
                    self.heard.insert(question);
                }
            }
            Frame::GoesOn(others, upto) => {
                let named: Vec<String> =
                    others.iter().map(|other| format!("{:?} of {}", other.question, number(other.state))).collect();
                self.log.push(format!("arrives: up to {upto}, others are {named:?}"));
                for other in &others {
                    if self.asked.contains(&other.question) {
                        self.has_a_word(other.question, other.state, upto);
                    }
                }
                self.device.hears_of(others.into_iter().map(|other| (other.text, other.result)).collect(), upto).await;
            }
            Frame::Takes(tx) => {
                self.log.push(format!("arrives: {tx} is this device's"));
                self.device.takes(Some(tx)).await;
                let (_, change, is_taken) = self.line.pop_front().expect("a write the server took");
                assert!(is_taken);
                for step in change.steps().as_array().expect("its steps") {
                    self.saved.insert(step[1].as_str().expect("an id").to_string(), tx);
                }
            }
        }
        self.notes_what_is_told();
    }

    /// The device had a word on the question, as of this state and with this
    /// number.
    fn has_a_word(&mut self, question: Question, state: usize, upto: i64) {
        self.had.insert(question, state);
        self.said.insert(question, upto);
        self.told.remove(&question);
    }

    /// An open question tells the others of the rows that its answer holds.
    fn notes_what_is_told(&mut self) {
        let answered = self.asked.iter().filter_map(|question| Some((question, *self.had.get(question)?)));
        for (witness, state) in answered {
            let held = witness.holds(&self.server.worlds[state]);
            for question in self.asked.iter().filter(|question| witness.tells_of(question)) {
                self.told.entry(*question).or_default().extend(held.iter().cloned());
            }
        }
    }

    /// The rows that other open questions tell this one of now.
    fn told_now(&self, question: Question) -> BTreeSet<String> {
        let others = self.heard.iter().filter(|other| other.tells_of(&question));
        others.flat_map(|other| other.holds(&self.server.worlds[self.had[other]])).collect()
    }

    async fn is_asked(&mut self, question: Question) {
        self.device.reactor.subscribe(question.asks()).await;
        self.asked.insert(question);
        // Its answer on disk may tell the others something, or they it.
        self.notes_what_is_told();
        let text = self.device.text(&question.asks()).await;
        self.server.is_asked(&mut self.rng, question, text);
    }

    async fn a_screen_opens(&mut self) {
        let board = self.rng.of(&self.boards).unwrap_or(1);
        let question = match self.rng.below(20) {
            0..=1 => Question::Mine,
            2..=3 => Question::Page { most: self.rng.below(3) as usize + 1, last: self.rng.one_in(2) },
            4..=5 => Question::Made { most: self.rng.below(3) as usize + 1, last: self.rng.one_in(2) },
            6 | 18 => Question::Every,
            7 => Question::OnBoards,
            8 => Question::Pinned,
            9 => Question::On(board),
            10 => Question::WithMine,
            11 => Question::MyPins,
            12 => Question::Round(board),
            13 => Question::Elsewhere(board),
            14..=15 => Question::MySays(self.rng.below(2) as u32 + 1),
            16..=17 => Question::MineOn(board),
            _ => Question::One(self.rng.of(&self.notes).unwrap_or(1)),
        };
        if self.screens.iter().any(|screen| screen.question == question) {
            return;
        }
        self.log.push(format!("a screen opens: {question:?}"));
        // A host reads the device first and asks the server then, or asks
        // for more than it draws at once.
        let asks_first = self.rng.one_in(3);
        if asks_first && !self.asked.contains(&question) {
            self.is_asked(question).await;
        }
        let screen = Screen::opens(question, &self.device).await;
        self.log.push(format!("  {question:?}: {:?}", screen.shows()));
        self.screens.push(screen);
        if !self.asked.contains(&question) {
            self.is_asked(question).await;
        }
    }

    async fn a_screen_closes(&mut self) {
        if self.screens.is_empty() {
            return;
        }
        let at = self.rng.below(self.screens.len() as u64) as usize;
        let question = self.screens.swap_remove(at).question;
        self.log.push(format!("a screen closes: {question:?}"));
        self.device.reactor.unsubscribe(&question.asks()).await;
        self.asked.remove(&question);
        self.heard.remove(&question);
        self.told.remove(&question);
        self.server.open.remove(&question);
    }

    async fn the_screens_hear(&mut self) {
        let changed = self.device.reactor.settled_device_changes().await.expect("told");
        let ids: Vec<Option<String>> = changed.ids.iter().map(Eid::to_text).collect();
        self.log.push(format!("the screens hear of {}", if changed.all { "anything".into() } else { format!("{ids:?}") }));
        for screen in &mut self.screens {
            screen.hears(&changed, &self.device).await;
            self.log.push(format!("  {:?}: {:?}", screen.question, screen.shows()));
        }
    }

    /// The same once the store has written all it was sent: what the server
    /// took is told when it is written, and the client waits for nobody.
    async fn the_screens_hear_everything(&mut self) {
        self.device.durable.read(|_| Ok(())).await.expect("the store's thread");
        self.the_screens_hear().await;
    }

    /// The app is closed and opened again. What was on its way to it is lost,
    /// but for the writes that the server took.
    async fn is_launched_again(&mut self) {
        while self.server.wire.iter().any(|frame| matches!(frame, Frame::Takes(_))) {
            self.a_frame_arrives().await;
        }
        self.log.push("the app is launched again".to_string());
        self.server.wire.clear();
        self.server.open.clear();
        self.asked.clear();
        self.heard.clear();
        self.told.clear();
        self.saved.clear();
        self.device.durable.close().await;
        self.device = Device::offline(&self.path).await;
        let questions: Vec<Question> = std::mem::take(&mut self.screens).iter().map(|screen| screen.question).collect();
        for question in &questions {
            self.screens.push(Screen::opens(*question, &self.device).await);
        }
        self.the_screens_are_right().await;
        deliver(&self.device.reactor, hello(catalog())).await;
        for question in questions {
            self.is_asked(question).await;
        }
    }

    /// What must be so at any time.
    async fn the_screens_are_right(&self) {
        let every: Vec<String> =
            self.notes.iter().map(|n| note(*n)).chain(self.boards.iter().map(|n| board(*n))).collect();
        let held = self.device.reads_by_id(every, Vec::new()).await;
        let by_its_facts = World::of(by_text(held).iter());
        for screen in &self.screens {
            let (question, shown) = (screen.question, screen.shows());
            // What the server's last answer holds, and the device has facts
            // of that say so, is shown.
            if let Some(state) = self.had.get(&question).filter(|_| !question.is_bounded()) {
                let said = question.shows(&self.server.worlds[*state]);
                let here = question.shows(&by_its_facts);
                for line in said.iter().filter(|line| here.contains(line)) {
                    assert!(shown.contains(line), "{question:?} lacks {line:?}: {shown:#?}");
                }
            }
            // So is what another open question holds, and tells this one of.
            if self.heard.contains(&question) && !question.is_bounded() {
                let (here, told) = (question.shows(&by_its_facts), self.told_now(question));
                for line in here.iter().filter(|line| !is_across_a_link(line) && told.contains(&row_of(line))) {
                    assert!(shown.contains(line), "{question:?} is told of {line:?}: {shown:#?}");
                }
            }
            // So is what this device wrote to since the last word on it.
            if let Some(said) = self.said.get(&question).filter(|_| !question.is_bounded()) {
                let is_newer = |line: &str| self.saved.get(&row_of(line)).is_some_and(|taken| taken > said);
                for line in question.shows(&by_its_facts).iter().filter(|line| !is_across_a_link(line)) {
                    assert!(!is_newer(line) || shown.contains(line), "{question:?} lacks {line:?}: {shown:#?}");
                }
            }
            // So is what this device did and nobody has answered.
            for (at, (_, change, _)) in self.line.iter().enumerate() {
                let mut later = self.line.iter().skip(at + 1);
                if later.any(|(_, later, _)| later.of_note() == change.of_note()) {
                    continue;
                }
                let shows = |n: u32| shown.iter().any(|line| line.contains(&format!("note {n} ")));
                match *change {
                    Change::Make { n, mine: true, .. } if question == Question::Mine => {
                        assert!(shows(n), "{question:?} lacks my note {n}: {shown:#?}");
                    }
                    Change::Delete { n } => {
                        assert!(!shows(n), "{question:?} shows note {n}: {shown:#?}");
                    }
                    _ => {}
                }
            }
        }
    }

    /// Whether a line of the question's screen is right in any state of the
    /// server's since its last answer, with this device's writes over it.
    fn is_so(&self, question: Question, line: &str) -> bool {
        let Some(answer) = self.had.get(&question) else { return true };
        self.server.worlds[*answer..].iter().any(|world| {
            let mut world = world.clone();
            for (_, change, _) in &self.line {
                change.done(&mut world);
            }
            question.shows(&world).iter().any(|right| right == line)
        })
    }

    /// A screen that followed what it was told holds what one that opens now
    /// would read. But that one may show what the answer left out, though it is
    /// not so: by a pin of a board that has another one since the answer, for
    /// all the pins of a board are as new as the last; and under a board that
    /// is in the answer no more and is shown for a write that waits, say, of
    /// which the answer says nothing by now. One that is open was told which
    /// ones came.
    async fn the_screens_missed_nothing(&mut self) {
        for screen in &self.screens {
            let question = screen.question;
            let fresh = Screen::as_of_now(question, &self.device).await;
            let (now, held) = (fresh.shows(), screen.shows());
            let is_by_a_pin = |line: &str| match question {
                Question::OnBoards => false,
                Question::Elsewhere(_) => line.contains(" is pinned to "),
                _ => is_across_a_link(line),
            };
            let last = self.had.get(&question).map(|state| question.holds(&self.server.worlds[*state]));
            let is_under_one_it_lacks = |line: &str| {
                is_across_a_link(line) && last.as_ref().is_some_and(|last| !last.contains(&row_of(line)))
            };
            let named = |line: &&String| {
                !(is_by_a_pin(line) || is_under_one_it_lacks(line)) || self.is_so(question, line)
            };
            let lacks: Vec<&String> = now.iter().filter(|line| !held.contains(line)).filter(named).collect();
            let has: Vec<&String> = held.iter().filter(|line| !now.contains(line)).collect();
            assert!(
                lacks.is_empty() && has.is_empty(),
                "{question:?}: one that opens now shows {lacks:?} too, and not {has:?}"
            );
        }
        // Reading for several questions at once says of each what reading
        // for it alone does. A screen holds what was read for it.
        let ids: Vec<String> = self.notes.iter().map(|n| note(*n)).collect();
        let asking = |screen: &&mut Screen| !screen.question.is_listed();
        let keys: Vec<String> = self.screens.iter_mut().filter(asking).map(|screen| screen.question.key()).collect();
        let device = &self.device;
        let together = device.reads_by_id(ids.clone(), keys).await;
        let mut apart = Vec::new();
        for screen in self.screens.iter_mut().filter(asking) {
            let asked = vec![screen.question.key()];
            let rows = device.reads_by_id(ids.clone(), asked).await;
            assert_eq!((&rows.entities, &rows.gone), (&together.entities, &together.gone));
            apart.extend(rows.left_out.iter().cloned());
            screen.takes(rows, device).await;
        }
        assert_eq!(together.left_out, apart, "together, and apart");
    }

    /// Whether something that brings the row of a line in is newer on the
    /// device than the last word on the question, or this device wrote to the
    /// row since: it is shown until the next one, whether it is so or not.
    /// Under another row it comes by a link too, but each of those the server
    /// tells.
    async fn is_newer(&self, question: Question, line: &str) -> bool {
        if let Some((_, there)) = line.split_once(": ").filter(|_| is_across_a_link(line)) {
            let newest = self.newest(&row_of(there), question.decides_there()).await;
            return !there.contains(" is ") && newest > self.said[&question];
        }
        let (root, said) = (row_of(line), self.said[&question]);
        let saved = Eid::of(&root);
        let saved = self.device.durable.read(move |tx| Ok(tx.beside.saved_since(&saved, said))).await;
        if saved.expect("what was saved").is_some() {
            return true;
        }
        let (own, across) = question.decides();
        let mut newest = self.newest(&root, own).await;
        if let Some((link, there)) = across {
            let row = self.device.reads_by_id(vec![root], Vec::new()).await;
            for fact in row.entities.iter().flat_map(|(_, facts)| facts.iter()).filter(|fact| &*fact.attr == link) {
                newest = newest.max(self.newest(&fact.value.to_eid().to_text().expect("an id made here"), there).await);
            }
        }
        newest > said
    }

    /// The newest that told the device something of these attributes of a row.
    async fn newest(&self, id: &str, attrs: &'static [&'static str]) -> i64 {
        let id = Eid::of(id);
        let told = self.device.durable.read(move |tx| tx.device_told(&id, attrs)).await.expect("since when");
        told.1.into_iter().flatten().max().unwrap_or(i64::MIN)
    }

    /// Each screen shows what the server's own answer holds: nothing more (but
    /// for [`Question::may_keep`], and what is newer here than the last word on
    /// it or what another question told of since), nothing less, nothing older.
    ///
    /// Less it may show of what the server told nobody, when it does not look
    /// at each question for every change. But a row that the device knows
    /// better of, by another question or from its own hand, is shown. So is
    /// one that another open question tells of, wherever there is a place.
    async fn the_screens_show_what_is_so(&self) {
        let every: Vec<String> =
            self.notes.iter().map(|n| note(*n)).chain(self.boards.iter().map(|n| board(*n))).collect();
        let here = World::of(by_text(self.device.reads_by_id(every, Vec::new()).await).iter());
        for screen in &self.screens {
            let question = screen.question;
            let right = question.shows(&self.server.worlds[self.server.now()]);
            let mut shown = screen.shows();
            shown.retain(|line| right.contains(line) || !question.may_keep(line, &right));
            let (all, last) = (shown.clone(), question.shows(&self.server.worlds[self.had[&question]]));

            let is_told = |line: &String| self.server.looks_for_all || last.contains(line);
            let told_now = self.told_now(question);
            let mut too_many: Vec<String> = Vec::new();
            for line in shown.iter().filter(|line| !right.contains(line)) {
                // A page that a row went into unsaid holds the one before it.
                let is_held = question.is_listed() && !self.server.looks_for_all && last.contains(line);
                let told = self.told.get(&question).filter(|_| !is_across_a_link(line));
                let was_told_of = told.is_some_and(|told| told.contains(&row_of(line)));
                // Of what lies under one that it lacks the answer says nothing.
                let is_led_to = too_many.iter().any(|other| is_under(line, other));
                if is_held || was_told_of || is_led_to || self.is_newer(question, line).await {
                    too_many.push(line.clone());
                }
            }
            shown.retain(|line| !too_many.contains(line));

            let mut lacks: Vec<String> = Vec::new();
            for line in right.iter().filter(|line| !shown.contains(line)) {
                // In a page one that is too many takes the place of another.
                let has_no_place = question.is_bounded() && lacks.len() < too_many.len();
                let every_page = if question.is_bounded() { Question::Mine } else { question };
                let is_known = every_page.shows(&here).contains(line);
                let is_led_to = lacks.iter().any(|other| is_under(line, other));
                let is_newer = is_known && !is_led_to && self.is_newer(question, line).await;
                let is_unknown = !is_told(line) && !is_newer;
                let is_told_of = !is_across_a_link(line)
                    && told_now.contains(&row_of(line))
                    && screen.has_a_place_for(line, &self.server.worlds[self.server.now()]);
                if (has_no_place || is_unknown) && !is_told_of {
                    lacks.push(line.clone());
                }
            }
            let right: Vec<String> = right.into_iter().filter(|line| !lacks.contains(line)).collect();
            assert_eq!(shown, right, "{question:?}: what is shown, and what is so. All it shows: {all:?}");
        }
    }

    /// The server answers every write and says all it has to say.
    async fn everything_is_said(&mut self) {
        while self.line.iter().any(|(_, _, taken)| !taken) {
            self.the_server_answers_a_write().await;
        }
        self.server.looks(&mut self.rng, true);
        while !self.server.wire.is_empty() {
            self.a_frame_arrives().await;
        }
        self.the_screens_hear_everything().await;
        self.the_screens_show_what_is_so().await;
        self.the_rows_are_right().await;
    }

    /// The device's one row of a note or a board says what each open answer
    /// that holds it does: they say the same once the server has said all.
    /// Where it does not look at each question for every change, that is the
    /// last one it gave: a row that came to be in it since is told to nobody.
    /// And a row is here for as long as any answer that is kept holds it.
    async fn the_rows_are_right(&self) {
        let every: Vec<String> =
            self.notes.iter().map(|n| note(*n)).chain(self.boards.iter().map(|n| board(*n))).collect();
        let held = self.device.reads_by_id(every, Vec::new()).await;
        let fact = |fact: &crate::persist::device::Fact| (fact.attr.to_string(), fact.value.to_json().to_string());
        let held: Said = by_text(held).iter().map(|(id, facts)| (id.clone(), facts.iter().map(fact).collect())).collect();
        let nothing = BTreeSet::new();
        for question in &self.asked {
            let state = if self.server.looks_for_all { self.server.now() } else { self.had[question] };
            for (id, said) in all_said(&question.answer(&self.server.worlds[state])) {
                let row = held.get(&id).unwrap_or(&nothing);
                let wrong = |what: &str| format!("{question:?} says {said:?} of {id}, {what} {row:?}");
                assert!(said.is_subset(row), "{}", wrong("and its row"));
                for all_of in question.says_all_of() {
                    let of_it = |facts: &BTreeSet<(String, String)>| {
                        facts.iter().filter(|(attr, _)| attr == all_of).cloned().collect::<Vec<_>>()
                    };
                    assert_eq!(of_it(row), of_it(&said), "{}", wrong(&format!("and all there is of {all_of}, not")));
                }
            }
        }
        // So few answers are all kept.
        if self.had.len() > 10 {
            return;
        }
        for (question, state) in &self.had {
            for id in all_said(&question.answer(&self.server.worlds[*state])).into_keys() {
                let is_here = held.contains_key(&id) || self.deleted.contains(&id);
                assert!(is_here, "what is kept of {question:?} has {id}, and the device has not");
            }
        }
    }

    async fn goes_on(&mut self) {
        match self.rng.below(25) {
            0..=5 => self.another_device_changes_something(),
            6..=8 => self.this_device_changes_something().await,
            9..=10 => self.the_server_answers_a_write().await,
            11..=16 => self.a_frame_arrives().await,
            17..=18 => self.a_screen_opens().await,
            19 => self.a_screen_closes().await,
            20..=22 => {
                self.the_screens_hear().await;
                self.the_screens_are_right().await;
            }
            23 => {
                self.the_screens_hear_everything().await;
                self.the_screens_missed_nothing().await;
            }
            _ if self.rng.one_in(4) => self.is_launched_again().await,
            _ => self.everything_is_said().await,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_screen_shows_what_the_servers_answer_holds_whatever_happens() {
    let dir = temp_dir("any-story");
    let stories = std::env::var("ANSWERED_STORIES").ok().and_then(|n| n.parse().ok()).unwrap_or(60);
    let first = std::env::var("ANSWERED_FROM").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    for seed in first..first + stories {
        let mut story = Story::begins(seed, &dir).await;
        for _ in 0..story.rng.below(80) + 20 {
            story.goes_on().await;
        }
        if story.rng.one_in(2) {
            story.the_screens_hear_everything().await;
            story.the_screens_missed_nothing().await;
        }
        story.everything_is_said().await;
        story.device.durable.close().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
