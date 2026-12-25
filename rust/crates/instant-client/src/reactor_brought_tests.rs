//! The lists of an older client, the first time this one opens its store.
//!
//! That client kept the server's last answer to each question it had asked.
//! With no network a list shows here what it showed there. When the server
//! answers again, its answer is held against the last one: what came since
//! is shown, and what left goes.

use std::path::PathBuf;

use rusqlite::{params, Connection};
use serde_json::{json, Value};

use super::by_hand::{answer, board, by_place, catalog, of_mine, says, whole, Device};
use super::tests::{fact, hello, note, temp_dir};
use super::*;
use crate::persist::page::Page;
use crate::persist::{migrate_from_swift_sqlite_with, now_ms, SwiftMigrationOptions};
use crate::reactor::query_hash;
use crate::reactor::tests::deliver;
use crate::reactor::QueryState;

#[path = "../tests/support/swift_store.rs"]
#[allow(dead_code)]
mod swift_store;
use swift_store::{body, insert, SWIFT_SCHEMA};

/// How large the older store is. The rows of a small one are read at the
/// launch that opens it. Those of a large one come behind the client.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Size {
    Small,
    Large,
}

const SIZES: [Size; 2] = [Size::Small, Size::Large];

/// The store an older client left.
struct Older {
    dir: PathBuf,
    file: Connection,
    /// What the moments of its answers count from. An answer that nobody
    /// used for a year is let go of, so all came lately.
    yesterday: i64,
}

/// A value as that client codes it.
fn coded(attr: &str, value: &Value) -> String {
    let kind = match (attr, value) {
        ("notes/board" | "boards/pins", _) => "ref",
        (_, Value::Number(_)) => "number",
        _ => "string",
    };
    json!({kind: {"_0": value}}).to_string()
}

/// Each fact of these rows: the entity, the attribute, and the value as that
/// client codes it.
fn facts(rows: &[Vec<Value>]) -> impl Iterator<Item = (&str, &str, String)> {
    rows.iter().flatten().map(|fact| {
        let text = |at: usize| fact[at].as_str().expect("an id");
        (text(0), text(1), coded(text(1), &fact[2]))
    })
}

impl Older {
    fn new(name: &str) -> Older {
        let dir = temp_dir(name);
        let file = Connection::open(dir.join("swift.sqlite")).expect("make the older store");
        file.execute_batch(SWIFT_SCHEMA).expect("its tables");
        for attr in catalog() {
            let (space, name) = (&attr["forward-identity"][1], &attr["forward-identity"][2]);
            let kind = if attr["value-type"] == "ref" { "ref" } else { "any" };
            let json = json!({"cardinality": attr["cardinality"], "id": attr["id"], "name": name,
                              "namespace": space, "valueType": kind});
            file.execute("INSERT INTO instant_attributes VALUES (?1, ?2)", params![attr["id"].as_str(), json.to_string()])
                .expect("an attribute");
        }
        Older { dir, file, yesterday: now_ms() - 24 * 60 * 60 * 1_000 }
    }

    /// It held these rows, whoever brought them.
    fn holds(&self, rows: Vec<Vec<Value>>) {
        for (id, attr, value) in facts(&rows) {
            self.file
                .execute("INSERT OR IGNORE INTO instant_triples VALUES (?1, ?2, ?3, '12', 1)", params![id, attr, value])
                .expect("a fact");
        }
    }

    /// The server last answered `question` at the moment `at`, with this.
    fn kept(&self, question: &Value, at: i64, rows: Vec<Vec<Value>>, page: Option<Value>) {
        let at = self.yesterday + at;
        self.file
            .execute(
                "INSERT INTO instant_live_query_results (query_key, triple_count, updated_at_ms, json, page_info_json)
                 VALUES (?1, ?2, ?3, '{}', ?4)",
                params![question.to_string(), rows.concat().len() as i64, at, page.map(|page| page.to_string())],
            )
            .expect("an answer");
        let result = self.file.last_insert_rowid();
        for (id, attr, value) in facts(&rows) {
            self.file
                .execute("INSERT INTO instant_live_query_triples VALUES (?1, ?2, ?3, ?4)", params![result, id, attr, value])
                .expect("a fact of it");
        }
        self.holds(rows);
    }

    /// The server took a write of that client's that made this row, as its
    /// transaction `tx_id`. That client went before any answer had it.
    fn took(&self, row: Vec<Value>, tx_id: i64) {
        let rows = vec![row];
        let steps: Vec<String> = facts(&rows).map(|(id, attr, value)| insert(id, attr, &value)).collect();
        self.file
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, delivery_state, server_transaction_id)
                 VALUES ('taken', 'confirmed', 5, 'server_accepted', ?1)",
                params![tx_id.to_string()],
            )
            .expect("a write");
        self.file
            .execute(
                "INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES ('taken', ?1)",
                params![body("taken", 5, &steps, "")],
            )
            .expect("what it says");
        self.holds(rows);
    }

    /// This client opens the store, with no network. The rows of a large one
    /// are still to come.
    async fn opens(&self, size: Size) -> Device {
        let rust = self.dir.join("rust.sqlite");
        let options = SwiftMigrationOptions { rows_at_once: if size == Size::Small { 50_000 } else { 1 } };
        let receipt = migrate_from_swift_sqlite_with(self.dir.join("swift.sqlite"), &rust, None, options)
            .expect("bring the store across");
        assert_eq!(receipt.older_rows_waiting, size == Size::Large);
        Device::offline(&rust).await
    }

    /// The same, once all have come.
    async fn opened(&self, size: Size) -> Device {
        let device = self.opens(size).await;
        device.brings().await;
        device
    }
}

impl Device {
    /// What the older store still holds comes.
    async fn brings(&self) {
        self.reactor.bring_older_rows_once(2, 4).await.expect("the older rows");
    }

    async fn connects(&self) {
        deliver(&self.reactor, hello(catalog())).await;
        self.told().await;
    }
}

/// My notes by their place, with all there is of each.
fn mine() -> Value {
    json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}}}})
}

fn my_list() -> Scope {
    Scope::of("notes").with("notes/owner", json!("me")).for_question(&query_hash(&mine()), Some(by_place(false)))
}

fn mine_are(notes: &[u32]) -> Value {
    answer(notes.iter().map(|n| whole(*n)).collect(), None)
}

/// Note 3 says that it is mine, and left my list long ago: that client did
/// not show it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_shows_what_its_last_answer_held() {
    for size in SIZES {
        let older = Older::new(&format!("list-{size:?}"));
        older.holds(vec![whole(3)]);
        older.kept(&mine(), 100, vec![whole(1), whole(2)], None);
        let device = older.opened(size).await;

        assert_eq!(device.read(my_list()).await, [1, 2], "{size:?}");
        assert_eq!(device.by_id(&[1, 2, 3], Some(&mine())).await, [1, 2], "{size:?}");
        // It is here, for whoever asks for it by its id, or for all of mine.
        assert_eq!(device.by_id(&[1, 2, 3], None).await, [1, 2, 3], "{size:?}");
        let of_mine = Scope::of("notes").with("notes/owner", json!("me"));
        assert_eq!(device.read(of_mine).await, [1, 2, 3], "{size:?}");

        // A list that was empty is empty.
        let older = Older::new(&format!("empty-{size:?}"));
        older.holds(vec![whole(3)]);
        older.kept(&mine(), 100, vec![], None);
        let device = older.opened(size).await;
        assert!(device.read(my_list()).await.is_empty(), "{size:?}");
    }
}

/// Note 2 came with the answer to another question. When that is the later
/// of the two, my list is too old to have it, and shows it. When it is the
/// earlier, or as old, the note has left my list since. While a screen asks the
/// other question too, one that is as old tells of the note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_shows_what_a_later_answer_held_too() {
    let every = json!({"notes": {}});
    for (at, shows) in [(300, vec![1, 2]), (200, vec![1]), (100, vec![1])] {
        for size in SIZES {
            let older = Older::new(&format!("later-{at}-{size:?}"));
            older.kept(&mine(), 200, vec![whole(1)], None);
            older.kept(&every, at, vec![whole(1), whole(2)], None);
            let device = older.opened(size).await;
            assert_eq!(device.read(my_list()).await, shows, "the other at {at}, {size:?}");
            // Whether or not a list without an answer shows this device's own.
            device.reactor.state.write().await.local_answers = size == Size::Large;
            for question in [mine(), every.clone()] {
                device.reactor.subscribe(question).await;
            }
            let shows: &[u32] = if at < 200 { &[1] } else { &[1, 2] };
            assert_eq!(device.read(my_list()).await, shows, "the other at {at}, and open, {size:?}");
        }
    }
}

/// A host is told what came and what left, and reads nothing else again.
/// Note 3 has left, and goes from the device: nothing else that is kept has
/// it, and all it says is something my list asks for. Note 4 was in no
/// answer, and stays to be found by its id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_answer_is_held_against_the_last_one() {
    for size in SIZES {
        let older = Older::new(&format!("next-{size:?}"));
        older.holds(vec![whole(4)]);
        let mut on_a_board = whole(3);
        on_a_board.push(json!([note(3), "notes/board", board(1), 1]));
        older.kept(&mine(), 100, vec![whole(1), whole(2), on_a_board], None);
        let device = older.opened(size).await;
        assert_eq!(device.read(my_list()).await, [1, 2, 3], "{size:?}");

        device.connects().await;
        device.answered(&mine(), mine_are(&[1, 2, 5]), 50).await;
        assert_eq!(device.told().await, Some(vec![3, 5]), "{size:?}");
        assert_eq!(device.by_id(&[1, 2, 3, 5], Some(&mine())).await, [1, 2, 5], "{size:?}");
        assert_eq!(device.read(my_list()).await, [1, 2, 5], "{size:?}");
        assert_eq!(device.by_id(&[1, 2, 3, 4, 5], None).await, [1, 2, 4, 5], "{size:?}");
    }
}

/// A note leaves my list, and another list that client kept has it: there it
/// is shown as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_another_answer_still_holds_stays() {
    let third = json!({"notes": {"$": {"where": {"text": "note 3"}}}});
    let its_list = Scope::of("notes").with("notes/text", json!("note 3")).for_question(&query_hash(&third), None);
    for size in SIZES {
        let older = Older::new(&format!("other-{size:?}"));
        older.kept(&mine(), 200, vec![whole(1), whole(3)], None);
        older.kept(&third, 100, vec![whole(3)], None);
        let device = older.opened(size).await;

        device.connects().await;
        device.answered(&mine(), mine_are(&[1]), 50).await;
        assert_eq!(device.read(my_list()).await, [1], "{size:?}");
        assert_eq!(device.read(its_list.clone()).await, [3], "{size:?}");
    }
}

/// The server answers before the rows of a large store have come. What the
/// answer let go of does not come after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_left_before_it_came_does_not_come() {
    let older = Older::new("left-before");
    older.holds(vec![whole(4)]);
    older.kept(&mine(), 100, vec![whole(1), whole(2), whole(3)], None);
    let device = older.opens(Size::Large).await;
    device.connects().await;
    device.answered(&mine(), mine_are(&[1, 2]), 50).await;
    device.brings().await;
    assert_eq!(device.by_id(&[1, 2, 3, 4], None).await, [1, 2, 4]);
    assert_eq!(device.read(my_list()).await, [1, 2]);
}

/// Note 3 has left, and the device let go of it. A host that has it in a
/// file of its own brings it back, and the older store's copy of it does not
/// come over that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_left_is_back_when_a_host_has_it_by_itself() {
    for size in SIZES {
        let older = Older::new(&format!("back-{size:?}"));
        older.kept(&mine(), 100, vec![whole(1), whole(3)], None);
        let device = older.opens(size).await;
        device.connects().await;
        device.answered(&mine(), mine_are(&[1]), 50).await;
        assert_eq!(device.by_id(&[1, 3], None).await, [1], "{size:?}");

        let kept = vec![fact("notes/at", json!(3)), fact("notes/text", json!("as the host has it"))];
        device.reactor.take_rows(vec![(Eid::of(&note(3)), kept)]).await.expect("taken");
        device.brings().await;
        assert_eq!(device.by_id(&[1, 3], None).await, [1, 3], "{size:?}");
        assert_eq!(device.row(&note(3)).await["text"], [json!("as the host has it")], "{size:?}");
    }
}

/// The server says a note again before it has come. What it says is newer
/// than all that the older client kept: so a list that it has not answered
/// yet shows the note, also one that had let go of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_server_says_before_it_came_is_as_new_as_its_word() {
    let every = json!({"notes": {}});
    let older = Older::new("said-again");
    older.holds(vec![whole(4)]);
    older.kept(&mine(), 100, vec![whole(1)], None);
    older.kept(&every, 200, vec![whole(1), whole(2)], None);
    let device = older.opens(Size::Large).await;
    device.connects().await;
    device.answered(&every, mine_are(&[1, 2, 4]), 50).await;
    assert_eq!(device.read(my_list()).await, [1, 2, 4]);
    device.brings().await;
    assert_eq!(device.read(my_list()).await, [1, 2, 4]);
}

/// The server took a note of mine, and that client went before an answer
/// had it. My list shows it until an answer that has come as far does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_server_took_last_is_in_its_list() {
    for size in SIZES {
        let older = Older::new(&format!("taken-{size:?}"));
        older.holds(vec![whole(3), whole(4)]);
        older.kept(&mine(), 100, vec![whole(1)], None);
        older.took(whole(2), 8);
        let device = older.opened(size).await;
        assert_eq!(device.read(my_list()).await, [1, 2], "{size:?}");

        device.connects().await;
        device.answered(&mine(), mine_are(&[1]), 7).await;
        assert_eq!(device.read(my_list()).await, [1, 2], "{size:?}");
        device.told().await;
        device.goes_on(vec![], 9).await;
        assert_eq!(device.told().await, Some(vec![]), "{size:?}, and the frame does not name the list");
        device.goes_on(vec![(&mine(), mine_are(&[1]))], 9).await;
        assert_eq!(device.told().await, Some(vec![2]), "{size:?}");
        assert_eq!(device.read(my_list()).await, [1], "{size:?}");
    }
}

/// The page of my list that was kept holds notes 2 and 4, and ends there.
/// Notes 1 and 3 stand before its end and have left it. Note 5 stands past
/// it, and may be on the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_says_where_it_ends_and_shows_what_may_lie_past_it() {
    let two = json!({"notes": {"$": {"where": {"owner": "me"}, "order": {"at": "asc"}, "limit": 2}}});
    let ends = |n: u32| {
        json!({"entityID": note(n), "inclusive": false, "liveTuple": [note(n), "notes/at", n, 1],
               "sortValue": {"number": {"_0": n}}})
    };
    let page = json!({"startCursor": ends(2), "endCursor": ends(4), "hasNextPage": true, "hasPreviousPage": false});
    for size in SIZES {
        let older = Older::new(&format!("page-{size:?}"));
        older.holds((1..=5).map(whole).collect());
        older.kept(&two, 100, vec![whole(2), whole(4)], Some(page.clone()));
        let device = older.opened(size).await;

        let kept = device.reactor.kept_page_info(&two, "notes").await.expect("where the page ends");
        assert!(kept.has_next_page && !kept.has_previous_page, "{size:?}");
        let ends = [&kept.start_cursor, &kept.end_cursor].map(|end| end.as_ref().map(|end| end.to_json()));
        assert_eq!(ends, [2, 4].map(|n| Some(json!([note(n), "notes/at", n, 1]))), "{size:?}");
        let list = Scope::of("notes")
            .with("notes/owner", json!("me"))
            .paged(Page { order: Some(by_place(false)), keep: Some(9), ..Page::default() })
            .for_question(&query_hash(&two), Some(by_place(false)));
        assert_eq!(device.read(list).await, [2, 4, 5], "{size:?}");
    }
}

/// Of an answer that client kept it is known here what it held, and not what
/// it said. So nobody is shown it by itself, and the server is asked for all
/// of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_answer_is_shown_by_nothing_but_the_devices_rows() {
    let older = Older::new("alone");
    older.kept(&mine(), 100, vec![whole(1), whole(2)], None);
    let device = older.opened(Size::Small).await;
    let mut shown = device.reactor.subscribe(mine()).await;
    device.settles().await;
    assert_eq!(*shown.borrow_and_update(), QueryState::Loading);
    assert!(!shown.has_changed().expect("it lives"));

    device.connects().await;
    device.answers(&mine(), mine_are(&[1, 2]), 50).await;
    let is_the_servers = |state: &QueryState| matches!(state, QueryState::Data(data) if data.from_server());
    assert!(is_the_servers(&shown.borrow_and_update()));
    // The next launch shows it at once: this client kept all of it.
    device.settles().await;
    device.reactor.stop().await;
    let device = Device::offline(&older.dir.join("rust.sqlite")).await;
    let shown = device.reactor.subscribe(mine()).await;
    assert!(matches!(&*shown.borrow(), QueryState::Data(_)));
}

/// Note 2 is somebody else's, and no answer had it: its row is the last to
/// come. An edit gives it to me, and my list, which is open, has it at once
/// with all it says. That its row comes later changes nothing there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edit_brings_in_a_note_that_is_still_to_come() {
    let texts = |shown: &watch::Receiver<QueryState>| -> Vec<Value> {
        let notes = shown.borrow().query_data().and_then(|data| data.json().get("notes")?.as_array().cloned());
        notes.unwrap_or_default().iter().map(|note| note["text"].clone()).collect()
    };
    for size in SIZES {
        let older = Older::new(&format!("given-{size:?}"));
        let theirs = vec![("notes/owner", json!("you")), ("notes/at", json!(2)), ("notes/text", json!("note 2"))];
        older.holds(vec![says(&note(2), theirs)]);
        older.kept(&mine(), 100, vec![whole(1), whole(3)], None);
        let device = older.opens(size).await;
        device.connects().await;
        let shown = device.reactor.subscribe(mine()).await;
        device.answers(&mine(), mine_are(&[1, 3]), 50).await;
        assert_eq!(texts(&shown), ["note 1", "note 3"], "{size:?}");

        device.writes(json!([["add-triple", note(2), "notes/owner", "me"]])).await;
        assert_eq!(texts(&shown), ["note 1", "note 2", "note 3"], "{size:?}");
        device.brings().await;
        assert_eq!(texts(&shown), ["note 1", "note 2", "note 3"], "{size:?}, once it has come");
    }
}

/// The pins of a board that are mine are one question, and a board with all
/// its pins another. The first says a pin no more: it may have been taken
/// off the board, or be mine no longer. That client's answer to the second
/// may still say it, so the board keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_that_a_kept_answer_may_say_is_not_taken_off() {
    let my_pins = json!({"boards": {"pins": {"$": {"where": {"owner": "me"}}}}});
    let every_pin = json!({"boards": {"pins": {}}});
    let a_board = |pins: &[u32]| says(&board(1), pins.iter().map(|n| ("boards/pins", json!(note(*n)))).collect());
    let both = || vec![a_board(&[1, 2]), of_mine(1), of_mine(2)];
    for size in SIZES {
        let older = Older::new(&format!("pins-{size:?}"));
        older.kept(&every_pin, 100, both(), None);
        let device = older.opened(size).await;
        device.connects().await;
        device.answered(&my_pins, answer(both(), None), 50).await;
        device.goes_on(vec![(&my_pins, answer(vec![a_board(&[2]), of_mine(2)], None))], 60).await;
        assert_eq!(device.row(&board(1)).await["pins"], [json!(note(1)), json!(note(2))], "{size:?}");
    }
}
