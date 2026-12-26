//! Lists that are kept by small questions.
//!
//! The server restates a list whole when one row of it changes. For a list
//! of a few thousand rows that is megabytes a change. Such a list can be
//! *followed*. It stands by then: the server is not asked for it. Its host
//! asks small questions beside it, such as which rows changed since, and
//! joins to it the rows that their answers bring.
//!
//! ```text
//!   a list that stands by ◀── join ── its host ◀── words, in order ──┐
//!                                        │                           │
//!                                        └── ask_beside ──▶ the server's frames
//! ```
//!
//! What to ask, and what an answer means for the list, is the host's. Here
//! is kept what it relies on:
//!
//! - **Order.** The host is told what the server says a frame at a time, and
//!   the next frame is taken only when the host is done with the last
//!   ([`Reactor::lists_heard`]). So a row is never joined over a newer one.
//!   This device's own writes, and whatever else it sends, go on meanwhile.
//! - **Numbers.** When nothing is left to do about a frame, a list that
//!   stands by goes on to the lowest number of its questions: what they were
//!   told until then is in it. They need not be told of a change that left a
//!   row's stamp alone. So what the list has of a row is as old as the answer
//!   that the row came with ([`device_rt::ByRows`]).
//! - **Counts.** Of a row that the list lacks no such number says anything:
//!   none of the questions need have been told of it. Its host does, once it
//!   has compared the rows here with the server's ([`Reactor::is_counted`]).
//! - **This device's writes.** One that the server took stays over the list
//!   until the list has come to it. That is after the host heard of it
//!   ([`ListWord::Saved`]) and joined its rows.
//!
//! This is a part of the reactor, and a child of its module to reach the
//! state of a query.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use instant_core::attrs::InstantDBAttr;
use instant_core::compact::{CompactDiff, Datom, Datoms, Eid, SVal};
use instant_core::value::Value as CoreValue;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::Notify;

use super::device_rt::kind_of;
use super::once::Said;
use super::*;
use crate::persist::answered::{OfSome, Report};
use crate::persist::device::Removed;
use crate::persist::ClockFn;

/// What the host of the followed lists is told at once, in the order in
/// which it happened.
#[derive(Clone, Debug)]
pub struct ListsTold {
    /// What to say when the host is done with it ([`Reactor::lists_heard`]).
    pub number: u64,
    pub words: Vec<ListWord>,
}

/// Something the host of the followed lists has to know.
#[derive(Clone, Debug)]
pub enum ListWord {
    /// A session opened. Every question beside a list is asked again over
    /// it, and this comes before the first answer.
    Opened {
        session: u64,
        /// When the server's last answers came, whatever they were to, by
        /// the host's clock. Nothing that it said until then was missed.
        /// `None` when none came since the host began to listen.
        heard_at_ms: Option<i64>,
    },
    /// What one frame answered, all of it.
    Answers {
        /// The followed lists it answered whole, by what they are kept under
        /// ([`query_hash`]). Their rows are here by now.
        whole: Vec<String>,
        /// What it answered of the questions beside lists, each with the
        /// names it was asked under.
        said: Vec<(Vec<String>, ServerAnswer)>,
        /// The newest transaction the server knew.
        upto: Option<i64>,
    },
    /// The server took writes of this device's that change rows of tables
    /// with a followed list.
    Saved {
        rows: Vec<SavedRow>,
        /// As this transaction of its own.
        taken: Option<i64>,
        /// What the writes leave the rows' fields with. It holds no field that
        /// has many values, or that they changed a part of or took a value
        /// from: they do not say what is in it then. It is empty when one of
        /// them found its row by a value, for that can be any.
        said: ServerAnswer,
    },
    /// Another query let go of rows that a list has otherwise. What that one
    /// was told of them last stays on this device over what the list has, and
    /// the server has nothing more to tell the list. Either can be the newer
    /// word: the host asks for such a row by its id.
    Overruled {
        /// What the list is kept under.
        list: String,
        /// Each row by its id, with a number for what is said of it elsewhere,
        /// as one that stays out of a join has ([`Join::left_out`]).
        rows: HashMap<String, i64>,
    },
    /// The server failed a question beside lists.
    Failed {
        asked_as: Vec<String>,
        why: Arc<QueryFailure>,
        /// It is asked again by itself after a pause. Otherwise it is let go
        /// of.
        is_asked_again: bool,
    },
}

/// A row that a write of this device's changed, of a table with a followed
/// list.
#[derive(Clone, Debug, PartialEq)]
pub struct SavedRow {
    pub table: String,
    pub id: String,
    /// What was last said of its stamp. `None` when it was deleted, or its
    /// stamp was left as it was.
    pub stamp: Option<Value>,
}

/// What a host changes of a list that it keeps ([`Reactor::join`]). It names
/// the rows by their ids. One that it names twice is taken for the last of
/// `rows`, `leaving` and `passed` that has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListChange {
    /// The list holds these as the answer says them, each whole in the place
    /// of what it held of it. One that is not in the answer goes as those of
    /// `leaving` do.
    pub rows: Vec<String>,
    /// These were deleted, or meet the list's conditions no more.
    pub leaving: Vec<String>,
    /// These made room for others: they may be there still, and stay on the
    /// device when it holds more of them than the list asks for. Each as of
    /// this transaction of the server's. Whatever this device saved of one
    /// since is news to the list.
    pub passed: HashMap<String, i64>,
    /// Of `rows`, those that stayed out before ([`Join::left_out`]) and were
    /// asked for by their ids since.
    pub decided: HashMap<String, i64>,
    /// The list's page starts and ends where the answer's does.
    pub ends_as_said: bool,
}

/// What came of [`Reactor::join`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Join {
    pub joined: Joined,
    /// The rows that stayed out, by their ids: another open question was
    /// told something else of each, and nothing says that this is the newer
    /// word. Each has a number for what is said of it elsewhere.
    ///
    /// The server's answer to who asks for the row by its id is newer than
    /// both. It joins with that number among those `decided`, unless
    /// something else has been said since.
    pub left_out: HashMap<String, i64>,
}

/// What became of the rows that joined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Joined {
    /// The list holds the rows as they were said, and shows them.
    Here,
    /// It held them so already. The host's notes were not kept.
    NothingNew,
    /// This device holds no answer of the list. Nothing was joined, and it
    /// has to be asked for whole.
    NothingHeld,
    /// They were said to another user than the one there is now. Nothing
    /// was joined.
    ToAnotherUser,
}

/// An open query that its host keeps by small questions.
pub(super) struct List {
    /// The server is not asked for it.
    stands_by: bool,
    /// Its host counted it last as of this ([`Reactor::is_counted`]). `None`
    /// when it did not since the server was last asked for all of it.
    counted: Option<i64>,
    /// The table whose rows it lists.
    table: String,
    /// The field that every change of a row moves.
    stamp: String,
}

/// A question that is asked beside lists.
struct Beside {
    /// It is asked, answered and failed as an open query is. No rows stay in
    /// it, and nobody watches it.
    sub: QuerySub,
    asked_by: Vec<Asker>,
}

/// A list that asks a question.
struct Asker {
    list: String,
    /// What its host is told the answers under.
    name: String,
    /// The number of the asking that it waits for ([`askings`]). An answer to
    /// one before that is none to it.
    ///
    /// [`askings`]: super::askings
    number: usize,
}

/// What the client knows of its followed lists.
#[derive(Default)]
pub(super) struct Followed {
    /// The open lists that are followed, by their hash.
    lists: HashMap<String, List>,
    /// The questions beside them, by their hash.
    beside: HashMap<String, Beside>,
    /// The number of the session that is open.
    session: Option<u64>,
    /// How many have opened.
    sessions: u64,
    /// The newest transaction it has told the host of.
    told: Option<i64>,
    /// What the host is to be told when the frame is over ([`lists_go_on`]).
    words: Vec<ListWord>,
    /// Says that stores which were out being computed are back.
    given_back: Arc<Notify>,
}

// ---------------------------------------------------------------------------
// The host
// ---------------------------------------------------------------------------

/// The host of the followed lists, and how much of what it was told it is
/// done with.
pub(super) struct Ear {
    listener: Listener<ListsTold>,
    told: AtomicU64,
    heard: watch::Sender<u64>,
    last_answers: Mutex<LastAnswers>,
}

/// When the server's last answers came ([`ListWord::Opened`]).
#[derive(Default)]
struct LastAnswers {
    /// The host's.
    clock: Option<ClockFn>,
    came_at_ms: Option<i64>,
}

impl Default for Ear {
    fn default() -> Self {
        Ear {
            listener: Listener::default(),
            told: AtomicU64::new(0),
            heard: watch::channel(0).0,
            last_answers: Mutex::default(),
        }
    }
}

impl Ear {
    fn listen(&self, clock: ClockFn) -> Option<UnboundedReceiver<ListsTold>> {
        let told = self.listener.listen()?;
        // Nobody answers any more to what the last host was told.
        self.heard.send_replace(self.told.load(Ordering::SeqCst));
        *self.last_answers() = LastAnswers { clock: Some(clock), came_at_ms: None };
        Some(told)
    }

    /// Answers of the server's are taken up that came at this time. They can
    /// have waited in line for minutes.
    pub(super) fn answers_came(&self, came: SystemTime) {
        let mut last = self.last_answers();
        let Some(now) = last.clock.as_ref().map(|clock| clock()) else { return };
        last.came_at_ms = Some(now - came.elapsed().unwrap_or_default().as_millis() as i64);
    }

    fn last_answers(&self) -> MutexGuard<'_, LastAnswers> {
        self.last_answers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn tell(&self, words: Vec<ListWord>) {
        let number = self.told.fetch_add(1, Ordering::SeqCst) + 1;
        self.listener.tell(ListsTold { number, words });
    }

    fn hears(&self, number: u64) {
        self.heard.send_if_modified(|heard| {
            let is_more = number > *heard;
            *heard = number.max(*heard);
            is_more
        });
    }

    /// The host is still at something it was told. One that has gone is not.
    pub(super) fn is_owed(&self) -> bool {
        *self.heard.borrow() < self.told.load(Ordering::SeqCst) && self.listener.is_there()
    }

    /// Returns once the host is done with all it was told, or has gone.
    pub(super) async fn is_heard(&self) {
        let mut heard = self.heard.subscribe();
        let left = self.listener.left();
        tokio::pin!(left);
        while self.is_owed() {
            tokio::select! {
                _ = heard.changed() => {}
                () = &mut left => return,
            }
        }
    }
}

/// All of a frame is taken in, or the host is done with all it was told. It
/// is told what there is for its lists now; when that is nothing, they go on.
pub(super) async fn lists_go_on(cx: &SessionCtx<'_>) {
    if !cx.ear.listener.had_one() {
        return;
    }
    let mut s = cx.state.write().await;
    if !cx.ear.listener.is_there() {
        return send(cx.outgoing_tx, s.follows_no_list());
    }
    let words = std::mem::take(&mut s.followed.words);
    if !words.is_empty() {
        cx.ear.tell(words);
    } else if !cx.ear.is_owed() {
        go_on(cx, &mut s);
    }
}

/// Each list that stands by, and is as the server had it, now holds all that
/// the answers to its questions do. It goes on to the lowest of their
/// numbers, once each has one, and lets go of the writes that it passes. What
/// its host said of the rows that it lacks counts from here on.
fn go_on(cx: &SessionCtx<'_>, s: &mut ReactorState) {
    let ReactorState { followed, queries, .. } = &mut *s;
    let (mut moved, mut counted) = (Vec::new(), Vec::new());
    let (mut from, mut to) = (i64::MAX, i64::MIN);
    for (hash, list) in followed.lists.iter().filter(|(_, list)| list.stands_by) {
        let Some(number) = followed.all_answered_up_to(hash) else { continue };
        let Some(sub) = queries.get_mut(hash).filter(|sub| sub.served) else { continue };
        if sub.heard.goes_by(list.counted) {
            counted.push(hash.clone());
        }
        let held = sub.processed_tx_id.unwrap_or(0);
        if held < number || sub.heard.stands < Some(number) {
            sub.processed_tx_id = Some(held.max(number));
            sub.heard.stands = sub.heard.stands.max(Some(number));
            (from, to) = (from.min(held), to.max(number));
            moved.push(hash.clone());
        }
    }
    if !moved.is_empty() {
        device_rt::went_on(s, from, to, |hash| moved.iter().chain(&counted).any(|news| news == hash));
    } else if !counted.is_empty() {
        device_rt::stand(s, |hash| counted.iter().any(|counted| counted == hash));
    }
    device_rt::spoke(s, &counted, Report::OfAll);
    // A list may have become current, or shown what a write says.
    writes::twice::the_rows_came(cx, s);
    if moved.is_empty() {
        return;
    }
    moved.retain(|hash| s.holds_a_write_it_passed(hash));
    match Reactor::cleanup_confirmed_mutations(s) {
        Some(touched) => Reactor::recompute_queries_touched(s, &touched, &moved),
        None => Reactor::recompute_queries(s, &moved),
    }
}

// ---------------------------------------------------------------------------
// Who asks what
// ---------------------------------------------------------------------------

impl List {
    /// `None` for a query that lists no one table.
    fn of(query: &Value, stamp: &str, stands_by: bool) -> Option<List> {
        let mut tables = query.as_object()?.keys().filter(|key| !key.starts_with("$$"));
        let table = tables.next().filter(|_| tables.next().is_none())?.clone();
        Some(List { stands_by, counted: None, table, stamp: stamp.to_owned() })
    }
}

impl Beside {
    fn new(question: Value) -> Beside {
        let (nobody, _) = watch::channel(QueryState::Loading);
        Beside { sub: QuerySub::new(question, nobody), asked_by: Vec::new() }
    }

    fn names(&self) -> Vec<String> {
        self.asked_by.iter().map(|asker| asker.name.clone()).collect()
    }

    /// Of those, the names of whoever asked it by the asking of this number.
    fn names_by(&self, number: usize) -> Vec<String> {
        let by_then = self.asked_by.iter().filter(|asker| asker.number <= number);
        by_then.map(|asker| asker.name.clone()).collect()
    }
}

impl Followed {
    /// The list with this hash is open, and the server is not asked for it.
    pub(super) fn stands_by(&self, hash: &str) -> bool {
        self.lists.get(hash).is_some_and(|list| list.stands_by)
    }

    /// Those lists.
    pub(super) fn stand_by(&self) -> impl Iterator<Item = &String> {
        self.lists.iter().filter(|(_, list)| list.stands_by).map(|(hash, _)| hash)
    }

    fn is_followed(&self, hash: &str) -> bool {
        self.lists.contains_key(hash)
    }

    /// The questions beside lists.
    pub(super) fn hashes(&self) -> impl Iterator<Item = &String> {
        self.beside.keys()
    }

    /// The question with this hash, when it is asked beside a list.
    pub(super) fn question(&self, hash: &str) -> Option<&Value> {
        self.beside.get(hash).map(|beside| &beside.sub.query)
    }

    /// What every question beside this list is answered up to. `None` while
    /// one of them is not, and for a list with none.
    fn all_answered_up_to(&self, list: &str) -> Option<i64> {
        let its = self.beside.values().filter(|beside| beside.asked_by.iter().any(|asker| asker.list == list));
        // An answer without a number may be as old as any.
        its.map(|Beside { sub, .. }| sub.served.then_some(sub.processed_tx_id.unwrap_or(0))).min().flatten()
    }

    /// The server says of each question it answered, and did not restate,
    /// that its answer stands as of this transaction.
    pub(super) fn answers_stand(&mut self, upto: i64) {
        for Beside { sub, .. } in self.beside.values_mut().filter(|beside| beside.sub.served) {
            sub.processed_tx_id = sub.processed_tx_id.max(Some(upto));
        }
    }

    /// What a followed list is kept under, when its host is to hear that the
    /// server answered it whole.
    pub(super) fn whole(&self, hash: &str) -> Option<String> {
        (self.is_followed(hash) && !self.stands_by(hash)).then(|| hash.to_owned())
    }

    /// The host is to be told of what one frame answered.
    pub(super) fn is_answered(
        &mut self,
        whole: impl IntoIterator<Item = String>,
        said: impl IntoIterator<Item = (Vec<String>, ServerAnswer)>,
        upto: Option<i64>,
    ) {
        let (whole, said) = (Vec::from_iter(whole), Vec::from_iter(said));
        if !whole.is_empty() || !said.is_empty() {
            self.told = self.told.max(upto);
            self.words.push(ListWord::Answers { whole, said, upto });
        }
    }

    /// The newest transaction that the host was told of over this session, or
    /// is to be told of next.
    pub(super) fn told(&self) -> Option<i64> {
        self.told
    }

    pub(super) fn session_ended(&mut self) {
        self.session = None;
    }

    /// The server of a new session gave up on nothing, has numbers of its own
    /// and is asked everything for the first time.
    pub(super) fn begins_anew(&mut self) {
        self.told = None;
        for Beside { sub, asked_by } in self.beside.values_mut() {
            sub.given_up = None;
            asked_by.iter_mut().for_each(|asker| asker.number = 0);
        }
    }

    /// Stores that were out being computed are back.
    pub(super) fn are_given_back(&self) {
        self.given_back.notify_waiters();
    }

    /// The client has stopped, and has no query any more.
    pub(super) fn are_closed(&mut self) {
        let given_back = std::mem::take(&mut self.given_back);
        *self = Followed { given_back, sessions: self.sessions, ..Followed::default() };
        self.are_given_back();
    }
}

impl ReactorState {
    /// The rows of this question are shown here as the server says them.
    pub(super) fn is_shown(&self, hash: &str) -> bool {
        self.queries.contains_key(hash) && !self.followed.stands_by(hash)
    }

    /// The server is asked this question for more than one answer: to show
    /// its rows, or beside a list.
    pub(super) fn is_open(&self, hash: &str) -> bool {
        self.is_shown(hash) || self.followed.question(hash).is_some()
    }

    /// Whoever goes on with the answers to this question.
    pub(super) fn asked_for<'a>(&'a mut self, hash: &str) -> impl Iterator<Item = &'a mut QuerySub> {
        let shown = if self.followed.stands_by(hash) { None } else { self.queries.get_mut(hash) };
        shown.into_iter().chain(self.followed.beside.get_mut(hash).map(|beside| &mut beside.sub))
    }

    /// It is asked for: what is held of it beside lists is of the asking
    /// before.
    pub(super) fn goes_out_beside(&mut self, hash: &str) {
        if let Some(Beside { sub, .. }) = self.followed.beside.get_mut(hash) {
            // A question's number is its last answer's own, and that is of
            // the asking to come.
            sub.processed_tx_id = None;
        }
    }

    /// The server answered this question. When it is asked beside a list,
    /// what its host is to be told of that: the rows are kept nowhere here.
    ///
    /// An answer to an asking before the last says nothing of that one, which
    /// is still to be answered. It is told to whoever asked by then.
    pub(super) fn is_answered_beside(
        &mut self,
        Named { hash, number, is_last }: &Named,
        result: ResultSource<'_>,
        version: Option<i64>,
        processed_tx_id: Option<i64>,
    ) -> Option<(Vec<String>, ServerAnswer)> {
        let beside = self.followed.beside.get_mut(hash)?;
        let attrs = self.catalogs.server()?;
        let names = if *is_last { beside.names() } else { beside.names_by(*number) };
        if names.is_empty() {
            return None;
        }
        let mut earlier = (!is_last).then(|| Beside::new(beside.sub.query.clone()));
        let sub = &mut earlier.as_mut().unwrap_or(beside).sub;
        sub.set_server_result(attrs, result, version, processed_tx_id, false);
        let said = sub.said(attrs, self.users);
        sub.server_store = None;
        Some((names, said?))
    }

    /// The server failed this question.
    pub(super) fn has_failed_beside(&mut self, hash: &str, why: &Arc<QueryFailure>) {
        let Some(beside) = self.followed.beside.get(hash) else { return };
        let (asked_as, is_asked_again) = (beside.names(), why.means == Failure::Transient);
        if !is_asked_again {
            self.followed.beside.remove(hash);
        }
        self.followed.words.push(ListWord::Failed { asked_as, why: why.clone(), is_asked_again });
    }

    /// The server need not go on with this question when nobody here asks it
    /// any more.
    pub(super) fn ends_if_unwanted(&mut self, hash: &str, question: &Value) -> Option<Outgoing> {
        if self.is_open(hash) || self.once.contains_key(hash) {
            return None;
        }
        self.is_not_asked(hash);
        Some(self.askings.ends(hash, question))
    }

    /// Those of whom `is_over` is true ask their questions no more.
    fn lets_go(&mut self, is_over: impl Fn(&Asker) -> bool) -> Vec<Outgoing> {
        let mut over: Vec<(String, Value)> = Vec::new();
        self.followed.beside.retain(|hash, beside| {
            beside.asked_by.retain(|asked| !is_over(asked));
            let is_asked = !beside.asked_by.is_empty();
            if !is_asked {
                over.push((hash.clone(), beside.sub.query.clone()));
            }
            is_asked
        });
        over.into_iter().filter_map(|(hash, question)| self.ends_if_unwanted(&hash, &question)).collect()
    }

    /// A query that opens, or is open, is kept by its host from here on.
    pub(super) fn is_followed_as(&mut self, hash: &str, list: List) -> Vec<Outgoing> {
        let stands_by = list.stands_by;
        let is_open = self.queries.contains_key(hash);
        // The server is asked for one that is open, unless it stood by.
        let stood_by = if is_open { self.followed.stands_by(hash) } else { stands_by };
        let counted = self.followed.lists.get(hash).and_then(|list| list.counted);
        self.followed.lists.insert(hash.to_owned(), List { stands_by: stood_by, counted, ..list });
        match (stood_by, stands_by) {
            (false, true) => self.puts_by(hash).into_iter().collect(),
            (true, false) => self.asks_for_all_of(hash),
            _ => Vec::new(),
        }
    }

    /// The server is asked for this whole list.
    fn asks_for_all_of(&mut self, hash: &str) -> Vec<Outgoing> {
        let Some(list) = self.followed.lists.get_mut(hash) else { return Vec::new() };
        list.stands_by = false;
        // The server that answers can be behind the one it was counted by.
        list.counted = None;
        self.asks_whole(hash)
    }

    /// The server is asked for this list no more.
    fn puts_by(&mut self, hash: &str) -> Option<Outgoing> {
        let list = self.followed.lists.get_mut(hash).filter(|list| !list.stands_by)?;
        list.stands_by = true;
        let sub = self.queries.get_mut(hash)?;
        sub.goes_by_rows(sub.heard.stands);
        sub.goes_out();
        sub.given_up = None;
        let query = sub.query.clone();
        self.ends_if_unwanted(hash, &query)
    }

    /// Nobody keeps this list any more. Says whether it stood by, and what
    /// ends the questions that are left of it.
    pub(super) fn is_followed_no_more(&mut self, hash: &str) -> (bool, Vec<Outgoing>) {
        let Some(list) = self.followed.lists.remove(hash) else { return (false, Vec::new()) };
        (list.stands_by, self.lets_go(|asker| asker.list == hash))
    }

    /// Whoever kept the lists has gone. Each is a query like any other.
    fn follows_no_list(&mut self) -> Vec<Outgoing> {
        self.followed.words.clear();
        let mut out = self.lets_go(|_| true);
        for (hash, list) in std::mem::take(&mut self.followed.lists) {
            if list.stands_by {
                out.extend(self.asks_whole(&hash));
            }
        }
        out
    }

    /// Whether a write lies over this query that its answer holds by now.
    fn holds_a_write_it_passed(&self, hash: &str) -> bool {
        let Some(sub) = self.queries.get(hash) else { return false };
        let (Some(store), Some(upto)) = (&sub.server_store, sub.processed_tx_id) else { return false };
        let on: HashSet<u64> = store.pending_writes().collect();
        self.pending_mutations.iter().any(|m| m.tx_id.is_some_and(|tx| tx <= upto) && on.contains(&m.event_id))
    }
}

impl QuerySub {
    /// It is as the server has it, by the word of who keeps it. The server
    /// itself says nothing of it.
    fn is_current(&mut self) {
        self.goes_by_rows(None);
        self.served = true;
        self.failing = None;
        self.refreshes += 1;
    }
}

/// What writes leave the fields of rows with, as far as they say so
/// themselves: the last value that each field of one value was given.
#[derive(Default)]
struct Fields {
    /// By the row and the attribute, each as a triple of an answer.
    left: BTreeMap<(String, String), Vec<CoreValue>>,
    /// One of them found its row by a value.
    of_any: bool,
}

impl Fields {
    /// A `step` on a row that it names by its id, made at this time.
    fn takes(&mut self, id: &str, step: &[CoreValue], attr: &InstantDBAttr, made_at_ms: i64) {
        if !attr.has_ea() {
            return;
        }
        // A merged object changes a part of what is there. A link that is
        // given by a value leads to whoever has that.
        let is_left = |value: &&CoreValue| match kind_of(step) {
            "add-triple" => !(attr.is_ref() && value.is_array()),
            "deep-merge-triple" => !value.is_object(),
            _ => false,
        };
        let field = (id.to_owned(), attr.id.clone());
        match step.get(3).filter(is_left) {
            Some(value) => {
                let triple = vec![id.into(), attr.id.as_str().into(), value.clone(), made_at_ms.into()];
                self.left.insert(field, triple);
            }
            None => drop(self.left.remove(&field)),
        }
    }

    fn goes(&mut self, id: &str) {
        self.left.retain(|(row, _), _| row != id);
    }

    fn into_triples(self) -> Vec<Vec<CoreValue>> {
        if self.of_any { Vec::new() } else { self.left.into_values().collect() }
    }
}

// ---------------------------------------------------------------------------
// What happens
// ---------------------------------------------------------------------------

/// A session opened, and the server is asked everything over it.
pub(super) fn session_opened(cx: &SessionCtx<'_>, s: &mut ReactorState) {
    let followed = &mut s.followed;
    followed.sessions += 1;
    let session = followed.sessions;
    followed.session = Some(session);
    if cx.ear.listener.had_one() {
        followed.words.push(ListWord::Opened { session, heard_at_ms: cx.ear.last_answers().came_at_ms });
    }
}

/// The server took these writes, as its transaction `taken`. They are still
/// in the line, unanswered.
///
/// A list that stands by may have come to that transaction already, by the
/// numbers of its questions, and may lack what the writes changed all the
/// same: a question of what changed since finds no row by a stamp that was
/// left as it was. So the list goes back to before them until its host has
/// looked.
pub(super) fn saved(s: &mut ReactorState, members: &[String], taken: Option<i64>) {
    let ReactorState { followed, queries, pending_mutations, catalogs, users, .. } = s;
    let Followed { lists, words, .. } = followed;
    if lists.is_empty() {
        return;
    }
    let attrs = catalogs.all();
    let stamps: BTreeMap<&str, &str> = lists.values().map(|list| (&*list.table, &*list.stamp)).collect();
    let mut rows: BTreeMap<(&str, String), Option<Value>> = BTreeMap::new();
    let mut fields = Fields::default();
    for write in pending_mutations.iter().filter(|write| members.contains(&write.client_event_id)) {
        for step in write.steps_by(attrs).iter() {
            // One that finds its row by a value names none here.
            fields.of_any |= step.get(1).is_some_and(CoreValue::is_array);
            let Some(id) = step.get(1).and_then(CoreValue::as_str) else { continue };
            let named = step.get(2).and_then(CoreValue::as_str);
            let kind = kind_of(step);
            if kind == "delete-entity" {
                // One that does not say of which table may be of each.
                for table in stamps.keys().filter(|table| named.is_none_or(|named| named == **table)) {
                    rows.insert((*table, id.to_owned()), None);
                }
                fields.goes(id);
                continue;
            }
            let Some(attr) = named.and_then(|named| attrs.get_attr(named)) else { continue };
            let Some((table, stamp)) = stamps.get_key_value(attr.fwd_etype()) else { continue };
            let said = rows.entry((*table, id.to_owned())).or_default();
            if attr.fwd_label() == *stamp {
                *said = step.get(3).filter(|_| kind != "retract-triple").map(core_value_to_json);
            }
            fields.takes(id, step, attr, write.created_at_ms);
        }
    }
    if rows.is_empty() {
        return;
    }
    let is_changed = |list: &List| rows.keys().any(|(table, _)| *table == list.table);
    for (hash, _) in lists.iter().filter(|(_, list)| list.stands_by && is_changed(list)) {
        let (Some(sub), Some(taken)) = (queries.get_mut(hash), taken) else { continue };
        for number in [&mut sub.processed_tx_id, &mut sub.heard.said, &mut sub.heard.stands] {
            *number = number.map(|held| held.min(taken - 1));
        }
    }
    let row = |((table, id), stamp): ((&str, String), _)| SavedRow { table: table.to_owned(), id, stamp };
    let rows = rows.into_iter().map(row).collect();
    let said = Said::of(&fields.into_triples(), attrs, None, taken, *users);
    words.push(ListWord::Saved { rows, taken, said });
}

// ---------------------------------------------------------------------------
// Two words about one row
// ---------------------------------------------------------------------------

/// The rows whose word stays out of the list ([`Join::left_out`]), of an
/// answer that holds everything up to `upto`.
///
/// The server works out each answer by itself, and its number is what it
/// holds at least. So the later of two words can be the older one, and would
/// put the row back to what it was. What tells them apart is the row's stamp,
/// which every change of it moves. A word stays out when an open answer says
/// something else of the row, in a field of one value, under a stamp that is
/// as late. But for two:
///
/// - What an answer has of the row as of a higher number is newer. The device
///   shows the row as it says, whatever the list holds, and the list is still
///   told of the change.
/// - What the list held until now is older than its next word, whoever says
///   the same. A device whose clock is behind gives a row an earlier stamp
///   than it had.
///
/// What a query that was closed said last is on disk, and is not looked at.
fn contradicted(
    s: &ReactorState,
    list: &str,
    (said, upto): (&CompactDiff, i64),
    rows: &HashSet<Eid>,
    decided: &HashMap<String, i64>,
) -> HashMap<String, i64> {
    let mut left_out = HashMap::new();
    let ReactorState { catalogs, followed, queries, .. } = s;
    let (Some(attrs), Some(of)) = (catalogs.server(), followed.lists.get(list)) else { return left_out };
    let Some(stamp) = attrs.fwd_ident(&of.table, &of.stamp).map(|attr| &*attr.id) else { return left_out };
    let own = queries.get(list).and_then(|sub| sub.server_store.as_ref());
    let others = || queries.iter().filter(|(hash, _)| *hash != list).map(|(_, sub)| sub);
    for (id, facts) in said.upserted.iter().filter(|(id, _)| rows.contains(id)) {
        let word = word_of(said, facts, attrs);
        let Some((_, stamped)) = word.iter().find(|(attr, _)| *attr == stamp) else { continue };
        let contradicts = |sub: &QuerySub| {
            let Some(store) = &sub.server_store else { return false };
            sub.said_of(id).upto <= upto
                && says(store, id, stamp).is_some_and(|its| its >= stamped)
                && word.iter().any(|(attr, value)| {
                    says(store, id, attr)
                        .is_some_and(|its| its != *value && own.and_then(|own| says(own, id, attr)) != Some(its))
                })
        };
        if !others().any(contradicts) {
            continue;
        }
        let number = number_of_what(others(), id, word.iter().map(|(attr, _)| *attr));
        if let Some(id) = id.to_text().filter(|id| decided.get(id) != Some(&number)) {
            left_out.insert(id, number);
        }
    }
    left_out
}

/// The query `by` let go of rows, `left`, that it had as `diff` says. What it
/// was told of one last stays on the device, unless an open answer that has
/// come as far says the row again ([`device_rt::restate`]). None that a host
/// keeps by small questions ever comes further by itself, but what such a list
/// has of the row can be the newer word all the same: the number of an answer
/// is what it holds at least, and a device that is slow to send, or whose
/// clock is behind, gives a row an earlier stamp than it had. So where the two
/// say something else, the list's host hears of it.
///
/// ```text
///   as of            10                      10                      11
///   the list         note 1, closed, at 503
///   the query                                note 1, open, at 504    none
///   the device       closed, at 503          open, at 504            open, at 504
/// ```
pub(super) fn left_behind(s: &mut ReactorState, by: &str, diff: &CompactDiff, left: &[Removed]) {
    let ReactorState { catalogs, followed: Followed { lists, words, .. }, queries, .. } = s;
    let Some(attrs) = catalogs.server().filter(|_| !lists.is_empty()) else { return };
    let as_of: HashMap<&Eid, i64> = left.iter().map(|left| (&left.id, left.upto)).collect();
    let mut overruled: BTreeMap<&str, HashMap<String, i64>> = BTreeMap::new();
    for (id, had) in diff.left() {
        let (Some(upto), Some(name)) = (as_of.get(id), id.to_text()) else { continue };
        let has = |sub: &QuerySub| sub.server_store.as_ref().is_some_and(|store| store.confirmed(id).is_some());
        if queries.values().any(|sub| sub.is_told_on() && has(sub)) {
            continue;
        }
        let word = word_of(diff, had, attrs);
        for (hash, list) in lists.iter().filter(|(hash, _)| *hash != by) {
            let Some(sub) = queries.get(hash).filter(|sub| sub.said_of(id).upto < *upto) else { continue };
            let (Some(store), Some(stamp)) = (&sub.server_store, attrs.fwd_ident(&list.table, &list.stamp)) else {
                continue;
            };
            let is_otherwise = |(attr, value): &(&str, &SVal)| says(store, id, attr).is_some_and(|its| its != *value);
            if says(store, id, &stamp.id).is_some() && word.iter().any(is_otherwise) {
                let others = queries.iter().filter(|(other, _)| *other != hash).map(|(_, sub)| sub);
                let number = number_of_what(others, id, word.iter().map(|(attr, _)| *attr));
                overruled.entry(hash).or_default().insert(name.clone(), number);
            }
        }
    }
    words.extend(overruled.into_iter().map(|(list, rows)| ListWord::Overruled { list: list.to_owned(), rows }));
}

/// What an answer says in a row's fields of one value.
fn word_of<'a>(said: &'a CompactDiff, facts: &'a [Datom], attrs: &AttrsStore) -> Vec<(&'a str, &'a SVal)> {
    let has_one = |fact: &&Datom| attrs.get_attr(said.attr_id(fact)).is_some_and(|attr| attr.has_ea());
    facts.iter().filter(has_one).map(|fact| (said.attr_id(fact), &fact.v)).collect()
}

/// A number for all that these say of a row in those fields, in whichever
/// order they come.
fn number_of_what<'a>(
    subs: impl Iterator<Item = &'a QuerySub>,
    id: &Eid,
    fields: impl Iterator<Item = &'a str> + Clone,
) -> i64 {
    let of_fields = |store| fields.clone().filter_map(move |attr| Some((attr, says(store, id, attr)?)));
    let all = subs.filter_map(|sub| sub.server_store.as_ref()).flat_map(of_fields);
    let all: BTreeSet<(&str, String)> = all.map(|(attr, value)| (attr, value.to_json().to_string())).collect();
    let mut number = DefaultHasher::new();
    all.hash(&mut number);
    // It fits the integers of a 32-bit host.
    (number.finish() >> 33) as i64
}

/// The value an answer has for a field of a row, without this device's own
/// writes.
fn says<'a>(store: &'a CompactStore, id: &Eid, attr: &str) -> Option<&'a SVal> {
    let (store, facts) = store.confirmed(id)?;
    CompactStore::values_of(facts, store.attr_sym(attr)?).first().map(|fact| &fact.v)
}

// ---------------------------------------------------------------------------
// What the host does
// ---------------------------------------------------------------------------

/// Each of these names a list by what it is kept under ([`query_hash`]), and
/// does nothing for one that is not followed.
impl Reactor {
    /// Hear what the host of the followed lists has to know, from here on.
    /// `None` while another listens.
    ///
    /// Say [`Reactor::lists_heard`] when done with each thing that is told:
    /// until then nothing more is taken in of what the server says. When the
    /// receiver is dropped, every list is asked for whole.
    ///
    /// The host is told times by its own `clock`, which is read with each of
    /// the server's answers.
    pub async fn listen_for_lists(&self, clock: ClockFn) -> Option<UnboundedReceiver<ListsTold>> {
        let s = self.state.write().await;
        let told = self.ear.listen(clock)?;
        if let Some(session) = s.followed.session {
            self.ear.tell(vec![ListWord::Opened { session, heard_at_ms: None }]);
        }
        Some(told)
    }

    /// The host is done with all it was told up to this number.
    pub fn lists_heard(&self, number: u64) {
        self.ear.hears(number);
    }

    /// Open a list that its host keeps, or keep one that is open. The rows
    /// in it are shown as any query's are ([`Reactor::subscribe`]), and
    /// [`Reactor::unsubscribe`] closes it.
    ///
    /// `stamp` is the field that every change of a row moves. A list that
    /// `stands_by` from the start is not asked for: what the store held of
    /// it is shown, with this device's writes over it.
    ///
    /// With nobody to hear of it, or of more than one table, it is a query
    /// like any other.
    pub async fn follow(&self, query: Value, stamp: &str, stands_by: bool) -> watch::Receiver<QueryState> {
        let list = List::of(&query, stamp, stands_by).filter(|_| self.ear.listener.is_there());
        self.open_query(query, list).await
    }

    /// Nobody keeps this list any more. Whoever shows it all the same is
    /// shown the server's whole answers.
    pub async fn unfollow(&self, list: &str) {
        let mut s = self.state.write().await;
        let (stood_by, mut out) = s.is_followed_no_more(list);
        if stood_by {
            out.extend(s.asks_whole(list));
        }
        send(&self.outgoing_tx, out);
    }

    /// Ask a question beside a list, over this session and each one to come,
    /// until it is let go of. Its answers are told under `name`, which is no
    /// other question's. The first holds all there is to it.
    pub async fn ask_beside(&self, list: &str, name: &str, question: Value) {
        let mut s = self.state.write().await;
        if !s.followed.is_followed(list) {
            return;
        }
        let hash = query_hash(&question);
        s.followed.beside.entry(hash.clone()).or_insert_with(|| Beside::new(question));
        send(&self.outgoing_tx, s.asks_whole(&hash));
        let (list, name, number) = (list.to_owned(), name.to_owned(), s.askings.number(&hash));
        if let Some(beside) = s.followed.beside.get_mut(&hash) {
            beside.asked_by.push(Asker { list, name, number });
        }
    }

    /// The question of this name is asked no more.
    pub async fn let_go(&self, name: &str) {
        let mut s = self.state.write().await;
        send(&self.outgoing_tx, s.lets_go(|asker| asker.name == name));
    }

    /// The server is asked for this list no more.
    pub async fn stand_by(&self, list: &str) {
        let mut s = self.state.write().await;
        send(&self.outgoing_tx, s.puts_by(list));
    }

    /// The server is asked for the whole list, over this session and each
    /// one to come, until it stands by. One that is open already is answered
    /// whole again.
    pub async fn ask_whole(&self, list: &str) {
        let mut s = self.state.write().await;
        send(&self.outgoing_tx, s.asks_for_all_of(list));
    }

    /// This list, which stands by, is as the server has it over this
    /// session. Whoever reads it once is answered from here until the
    /// session ends.
    pub async fn is_current(&self, list: &str, session: u64) {
        let mut s = self.state.write().await;
        let ReactorState { followed, queries, catalogs, users, .. } = &mut *s;
        if followed.session != Some(session) || !followed.stands_by(list) {
            return;
        }
        let Some(sub) = queries.get_mut(list) else { return };
        sub.is_current();
        Self::publish_answer(sub, None);
        if let Some(attrs) = catalogs.server() {
            sub.tell_readers(attrs, *users);
        }
    }

    /// The rows that this device holds of a list which stands by are those that
    /// the server's list had at its transaction `upto`, and no others: its host
    /// has compared the two, by their number or by their names. Whatever else a
    /// question was told until then is no row of the list.
    ///
    /// How far the server had got says less. It tells a question nothing of a
    /// row that comes to meet one of its later conditions, and a host that asks
    /// by a stamp hears of no change that left it alone.
    ///
    /// It counts once the host is done with all that it was told, and the
    /// server with all that is asked beside the list. A save of this device's
    /// may be on its way there.
    pub async fn is_counted(&self, list: &str, upto: i64) {
        let mut s = self.state.write().await;
        let ReactorState { followed, queries, .. } = &mut *s;
        let Some(kept) = followed.lists.get_mut(list).filter(|list| list.stands_by) else { return };
        kept.counted = kept.counted.max(Some(upto));
        let counted = kept.counted;
        if self.ear.is_owed() || !followed.words.is_empty() || followed.all_answered_up_to(list).is_none() {
            return;
        }
        let Some(sub) = queries.get_mut(list).filter(|sub| sub.served) else { return };
        if sub.heard.goes_by(counted) {
            device_rt::stand(&s, |hash| hash == list);
            device_rt::spoke(&s, &[list.to_owned()], Report::OfAll);
        }
    }

    /// Have a list hold rows as `said` says them, and others no more
    /// ([`ListChange`]). Its other rows stay as they are, whatever is said of
    /// them.
    ///
    /// The answer has to say of a row all that the list shows of it
    /// ([`ServerAnswer::saying`]). What it says is said to every other screen
    /// too, also when the list held the row so already.
    ///
    /// `notes` are kept for the host ([`Reactor::keep_host_note`]) in the
    /// transaction that writes the rows, so they cost no commit, and one is
    /// never on disk without the rows it speaks of. They are kept only when
    /// the rows are [`Joined::Here`].
    pub async fn join(
        &self,
        list: &str,
        said: &ServerAnswer,
        change: &ListChange,
        notes: Vec<(String, String)>,
    ) -> Join {
        // Any query may say otherwise of a row.
        let mut s = self.with_the_stores_of(|_| true).await;
        let s = &mut *s;
        let pages = said.its_pages().filter(|_| change.ends_as_said);
        let (said, upto, users) = said.to_join();
        let nothing = |joined| Join { joined, left_out: HashMap::new() };
        if users != s.users {
            return nothing(Joined::ToAnotherUser);
        }
        let ids = |ids: &[String]| ids.iter().map(|id| Eid::of(id)).collect::<HashSet<Eid>>();
        let (mut rows, leaving) = (ids(&change.rows), ids(&change.leaving));
        let passed: HashMap<Eid, i64> = change.passed.iter().map(|(id, upto)| (Eid::of(id), *upto)).collect();
        let held = s.queries.get(list).and_then(|sub| sub.processed_tx_id);
        let left_out = contradicted(s, list, (said, upto.or(held).unwrap_or(0)), &rows, &change.decided);
        rows.retain(|id| id.to_text().is_none_or(|id| !left_out.contains_key(&id)));
        let Some(attrs) = s.catalogs.server() else { return nothing(Joined::NothingHeld) };
        let Some(sub) = s.queries.get_mut(list).filter(|sub| !sub.local_only) else {
            return nothing(Joined::NothingHeld);
        };
        let Some(store) = sub.server_store.as_mut() else { return nothing(Joined::NothingHeld) };
        store.drop_pending();
        let has = said.upserted.iter().map(|(id, _)| id).filter(|id| rows.contains(*id));
        let has: HashSet<Eid> =
            has.filter(|id| !leaving.contains(*id) && !passed.contains_key(*id)).cloned().collect();
        let left: Vec<Removed> = {
            let gone: HashSet<&Eid> =
                rows.difference(&has).chain(&leaving).filter(|id| !passed.contains_key(*id)).collect();
            // Nothing is known to be newer than an answer without a number.
            let gone_as_of = upto.unwrap_or(i64::MAX);
            let gone = gone.into_iter().map(|id| Removed { id: id.clone(), upto: gone_as_of, is_gone: true });
            gone.chain(passed.into_iter().map(|(id, upto)| Removed { id, upto, is_gone: false })).collect()
        };
        let diff = store.join(attrs, said, &has, &left.iter().map(|left| left.id.clone()).collect());
        let of_some = OfSome { upto, joined: has.into_iter().collect(), left };
        let upto = upto.or(sub.heard.said).unwrap_or(0);
        sub.has_joined(&of_some.joined, &of_some.left, upto);
        let ends_elsewhere = sub.ends_as(pages);
        let is_new = !diff.is_empty() || ends_elsewhere;
        if is_new {
            // The server gave no answer that is as this one is now.
            sub.version = None;
        }
        let (rows, left) = (of_some.joined.clone(), of_some.left.clone());
        let notes = if is_new { notes } else { Vec::new() };
        writes::base_joined(s, list, diff, writes::Join { upto, rows, left, notes });
        device_rt::restate(s);
        let list = [list.to_owned()];
        device_rt::spoke(s, &list, Report::OfSome(of_some));
        Self::recompute_queries(s, &list);
        Join { joined: if is_new { Joined::Here } else { Joined::NothingNew }, left_out }
    }

    /// The rows of one table that this device holds of a list, each with the
    /// value of one of its fields: the first one, and `None` for a row without
    /// any. The table is the list's own, or one that its rows link to. This
    /// device's own writes are not in it.
    ///
    /// `None` when it holds no answer of the list.
    pub async fn held_rows(&self, list: &str, field: &str, table: &str) -> Option<Vec<(Eid, Option<SVal>)>> {
        let s = self.with_the_stores_of(|hash| hash == list).await;
        if !s.followed.is_followed(list) {
            return None;
        }
        let sub = s.queries.get(list).filter(|sub| !sub.local_only)?;
        let rows = sub.server_store.as_ref()?.whole();
        let place = |field| {
            let attr = s.catalogs.server()?.fwd_ident(table, field)?;
            u32::try_from(rows.attr_ids().iter().position(|id| **id == *attr.id)?).ok()
        };
        // The server names every entity by its id, whatever is asked for.
        let (field, id) = (place(field), place("id"));
        let row = |(entity, facts): &(Eid, Datoms)| {
            let first = |place: Option<u32>| CompactStore::values_of(facts, place?).first();
            let value = first(field);
            value.or(first(id)).map(|_| (entity.clone(), value.map(|fact| fact.v.clone())))
        };
        Some(rows.upserted.iter().filter_map(row).collect())
    }

    /// The state, with the stores of these queries in it. While one is out
    /// being computed, it is waited for.
    async fn with_the_stores_of(&self, is_one: impl Fn(&str) -> bool) -> RwLockWriteGuard<'_, ReactorState> {
        loop {
            let s = self.state.write().await;
            if !s.queries.iter().any(|(hash, sub)| sub.lent.is_some() && is_one(hash)) {
                return s;
            }
            // Made while the lock is held, it misses none that come back.
            let given_back = s.followed.given_back.clone();
            let given_back = given_back.notified();
            drop(s);
            given_back.await;
        }
    }
}
