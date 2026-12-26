//! Lists that the host keeps by small questions, over the C ABI.
//!
//! The server restates a list whole when one row of it changes. A host that
//! follows a list asks small questions beside it instead, such as which rows
//! changed since, and joins to it the rows that their answers bring:
//!
//! ```text
//!   the host's keeper                               this crate
//!   ─────────────────                               ─────────────────────────
//!   keep_lists(keeper)              ─────────────▶  every followed list's words
//!   follow(query, stamp, stands_by) ─────────────▶  a subscription as any is:
//!                                                   its rows are pulled
//!   ask_beside(list, name, question) ────────────▶  the question, and no rows
//!                                                   of it are kept
//!   told(number, words)             ◀─────────────  all that one frame said
//!   answer.rows()                   ─────────────▶  its rows, as `IDR1`
//!   answer.saying(rows)             ─────────────▶  it, with what it left out
//!                                                   of them and the keeper knows
//!   join_list(list, answer, …)      ─────────────▶  rows of it in the list
//!   lists_heard(number)             ─────────────▶  the server's next frame
//!                                                   is taken in from here on
//! ```
//!
//! What to ask, and what an answer means for the list, is the keeper's. A
//! list is named by its subscription, a question by a name of the keeper's.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use instant_client::persist::device::{Fact, Rows};
use instant_client::persist::swift_operations_rows;
use instant_client::{Join, Joined, ListChange, ListWord, ListsTold, SavedRow, ServerAnswer};
use instant_core::compact::SVal;

use crate::{
    lock, no_subscription, read_query, wire, FfiError, FfiPageInfo, FfiQueryFailure, FfiStore, Opening, Shared,
};

/// Who keeps the followed lists of a store ([`FfiStore::keep_lists`]).
#[uniffi::export(foreign)]
pub trait FfiListKeeper: Send + Sync {
    /// Something happened: each word of it, in order. The call comes from one
    /// of the client's threads and must return at once; the keeper goes about
    /// it on a thread of its own.
    ///
    /// Once it is done with all of it, it says so ([`FfiStore::lists_heard`])
    /// by this `number`. Until then nothing more is taken in of what the
    /// server says.
    fn told(&self, number: u64, words: Vec<FfiListWord>);

    /// The time by the keeper's clock, in milliseconds since 1970. It is
    /// asked with each of the server's answers, on the client's thread that
    /// takes them in: read a clock, and do nothing else here.
    fn now_ms(&self) -> i64;
}

/// Something the keeper of the lists has to know.
#[derive(Debug, Clone, uniffi::Enum)]
pub enum FfiListWord {
    /// A session opened. Every question beside a list is asked again over it,
    /// and this comes before the first answer.
    Opened {
        session: u64,
        /// When the server's last answers came, whatever they were to, by
        /// the keeper's clock ([`FfiListKeeper::now_ms`]). Nothing that it
        /// said until then was missed. `None` when none came since the keeper
        /// began to listen.
        heard_at_ms: Option<i64>,
    },
    /// What one frame answered, all of it.
    Answers {
        /// The followed lists it answered whole. Their rows are here by now.
        whole: Vec<u64>,
        /// What it answered of the questions beside lists.
        said: Vec<FfiSaid>,
        /// The newest transaction the server knew.
        upto: Option<i64>,
    },
    /// The server took writes of this device's that change rows of tables
    /// with a followed list.
    Saved {
        rows: Vec<FfiSavedRow>,
        /// As this transaction of its own.
        taken: Option<i64>,
        /// What the writes leave the rows' fields with. It holds no field that
        /// has many values, or that they changed a part of or took a value
        /// from: they do not say what is in it then. It is empty when one of
        /// them found its row by a value, for that can be any.
        said: Arc<FfiServerAnswer>,
    },
    /// Another query let go of rows that a list has otherwise. What that one
    /// was told of them last stays on this device over what the list has, and
    /// the server has nothing more to tell the list. Either can be the newer
    /// word: the keeper asks for such a row by its id, as for one that stayed
    /// out of a join ([`FfiJoin::left_out`]).
    Overruled { lists: Vec<u64>, rows: HashMap<String, i64> },
    /// The server failed a question beside lists.
    Failed {
        asked_as: Vec<String>,
        why: FfiQueryFailure,
        /// It is asked again by itself after a pause. Otherwise it is let go
        /// of.
        is_asked_again: bool,
    },
}

/// What the server answered to one question.
#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiSaid {
    /// The names it was asked under: lists may ask the same.
    pub asked_as: Vec<String>,
    pub answer: Arc<FfiServerAnswer>,
}

/// A row that a write of this device's changed, of a table with a followed
/// list.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiSavedRow {
    pub table: String,
    pub id: String,
    /// What was last said of its stamp, as JSON text. `None` when it was
    /// deleted, or its stamp was left as it was.
    pub stamp: Option<String>,
}

/// An answer of the server's to a question beside a list. The client keeps
/// it for as long as the host holds this.
#[derive(Debug, uniffi::Object)]
pub struct FfiServerAnswer(ServerAnswer);

#[uniffi::export]
impl FfiServerAnswer {
    /// Every entity it names, with all it says of it, as `IDR1` ([`wire`]).
    pub fn rows(&self) -> Vec<u8> {
        encoded(Rows { entities: self.0.entities(), ..Rows::default() })
    }

    /// Where the page of `key`'s rows starts and ends. `None` for a question
    /// that is neither ordered nor paged.
    pub fn page_info(&self, key: String) -> Option<FfiPageInfo> {
        self.0.page_info(&key).map(Into::into)
    }

    /// The newest transaction it includes.
    pub fn processed_tx_id(&self) -> Option<i64> {
        self.0.processed_tx_id()
    }

    /// The same answer, had it named these of its rows alone, and said of each
    /// what it leaves out. What it does say of a field stands. So a keeper that
    /// knows the rest of a row has it whole, to join, from an answer that asked
    /// for a part.
    ///
    /// `operations_json` states the rows as [`FfiStore::take_rows`] is given
    /// them. Fails with `BadInput` when it states anything else, a row that the
    /// answer does not name, or an attribute that it is not read by.
    pub fn saying(&self, operations_json: String) -> Result<Arc<FfiServerAnswer>, FfiError> {
        let said = swift_operations_rows(&operations_json).and_then(|rows| self.0.saying(rows));
        said.map(|said| Arc::new(FfiServerAnswer(said))).map_err(|message| FfiError::BadInput { message })
    }
}

/// What the keeper changes of a list ([`FfiStore::join_list`]). It names the
/// rows by their ids.
#[derive(Debug, Clone, Default, PartialEq, Eq, uniffi::Record)]
pub struct FfiListChange {
    /// The list holds these as the answer says them, each whole in the place
    /// of what it held of it. One that is not in the answer goes as those of
    /// `leaving` do.
    pub rows: Vec<String>,
    /// These were deleted, or meet the list's conditions no more.
    pub leaving: Vec<String>,
    /// These made room for others: they may be there still. Each as of this
    /// transaction of the server's.
    pub passed: HashMap<String, i64>,
    /// Of `rows`, those that stayed out before ([`FfiJoin::left_out`]) and
    /// were asked for by their ids since.
    pub decided: HashMap<String, i64>,
    /// The list's page starts and ends where the answer's does.
    pub ends_as_said: bool,
}

impl From<FfiListChange> for ListChange {
    fn from(change: FfiListChange) -> ListChange {
        let FfiListChange { rows, leaving, passed, decided, ends_as_said } = change;
        ListChange { rows, leaving, passed, decided, ends_as_said }
    }
}

/// What came of [`FfiStore::join_list`].
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiJoin {
    pub joined: FfiJoined,
    /// The rows that stayed out, by their ids: another open question was told
    /// something else of each, and nothing says that this is the newer word.
    /// Each has a number for what is said of it elsewhere.
    ///
    /// The keeper asks for such a row by its id. That answer is newer than
    /// both, and joins with this number among those `decided`, unless
    /// something else has been said since.
    pub left_out: HashMap<String, i64>,
}

impl From<Join> for FfiJoin {
    fn from(Join { joined, left_out }: Join) -> FfiJoin {
        FfiJoin { joined: joined.into(), left_out }
    }
}

/// What became of the rows that joined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiJoined {
    /// The list holds the rows as they were said, and shows them.
    Here,
    /// It held them so already. The host's notes were not kept.
    NothingNew,
    /// This device holds no answer of the list. Nothing was joined, and it
    /// has to be asked for whole.
    NothingHeld,
    /// They were said to another user than the one there is now. Nothing was
    /// joined.
    ToAnotherUser,
}

impl From<Joined> for FfiJoined {
    fn from(joined: Joined) -> FfiJoined {
        match joined {
            Joined::Here => FfiJoined::Here,
            Joined::NothingNew => FfiJoined::NothingNew,
            Joined::NothingHeld => FfiJoined::NothingHeld,
            Joined::ToAnotherUser => FfiJoined::ToAnotherUser,
        }
    }
}

fn encoded(rows: Rows) -> Vec<u8> {
    let mut out = Vec::new();
    wire::encode_device_rows(&rows, &mut out);
    out
}

/// A followed list, as its subscription knows it.
struct Kept {
    /// What the client keeps it under.
    hash: String,
    opening: Opening,
}

impl Kept {
    /// What the client keeps it under, once it has opened it: it knows of no
    /// list before that.
    async fn opened(self) -> String {
        self.opening.is_over().await;
        self.hash
    }
}

impl FfiListWord {
    fn of(word: ListWord, shared: &Mutex<Shared>) -> FfiListWord {
        match word {
            ListWord::Opened { session, heard_at_ms } => FfiListWord::Opened { session, heard_at_ms },
            ListWord::Answers { whole, said, upto } => FfiListWord::Answers {
                whole: lists_kept_under(&whole, shared),
                said: said.into_iter().map(|(asked_as, answer)| FfiSaid::of(asked_as, answer)).collect(),
                upto,
            },
            ListWord::Saved { rows, taken, said } => FfiListWord::Saved {
                rows: rows.into_iter().map(Into::into).collect(),
                taken,
                said: Arc::new(FfiServerAnswer(said)),
            },
            ListWord::Overruled { list, rows } => {
                FfiListWord::Overruled { lists: lists_kept_under(&[list], shared), rows }
            }
            ListWord::Failed { asked_as, why, is_asked_again } => {
                FfiListWord::Failed { asked_as, why: (&*why).into(), is_asked_again }
            }
        }
    }
}

impl FfiSaid {
    fn of(asked_as: Vec<String>, answer: ServerAnswer) -> FfiSaid {
        FfiSaid { asked_as, answer: Arc::new(FfiServerAnswer(answer)) }
    }
}

impl From<SavedRow> for FfiSavedRow {
    fn from(row: SavedRow) -> FfiSavedRow {
        FfiSavedRow { table: row.table, id: row.id, stamp: row.stamp.map(|stamp| stamp.to_string()) }
    }
}

/// The subscriptions of these lists. One that has ended by now has none.
fn lists_kept_under(hashes: &[String], shared: &Mutex<Shared>) -> Vec<u64> {
    if hashes.is_empty() {
        return Vec::new();
    }
    let is_one = |hash: &String| hashes.contains(hash);
    let shared = lock(shared);
    let mut lists = Vec::from_iter(
        shared.subscriptions.iter().filter(|(_, held)| held.list.as_ref().is_some_and(is_one)).map(|(list, _)| *list),
    );
    lists.sort_unstable();
    lists
}

impl FfiStore {
    fn kept(&self, list: u64) -> Result<Kept, FfiError> {
        let shared = lock(&self.shared);
        let held = shared.subscriptions.get(&list).ok_or_else(|| no_subscription(list))?;
        let follows_none = || FfiError::BadInput { message: format!("the subscription {list} follows no list") };
        Ok(Kept { hash: held.list.clone().ok_or_else(follows_none)?, opening: held.opening.clone() })
    }
}

/// Every call that names a list is refused once its subscription has ended.
#[uniffi::export]
impl FfiStore {
    /// Have `keeper` keep the lists that are followed from here on
    /// ([`FfiStore::follow`]), until the store is closed. `false` when a
    /// keeper is there already.
    pub fn keep_lists(&self, keeper: Arc<dyn FfiListKeeper>) -> Result<bool, FfiError> {
        self.called();
        // The keeper is let go of when the store closes, and not when the
        // last of the client goes.
        let clock = Arc::downgrade(&keeper);
        let clock = Arc::new(move || clock.upgrade().map_or(0, |keeper| keeper.now_ms()));
        let Some(mut told) = self.block(self.reactor.listen_for_lists(clock))? else {
            return Ok(false);
        };
        let shared = self.shared.clone();
        self.spawn(async move {
            while let Some(ListsTold { number, words }) = told.recv().await {
                keeper.told(number, words.into_iter().map(|word| FfiListWord::of(word, &shared)).collect());
            }
        });
        Ok(true)
    }

    /// The keeper is done with all it was told up to this number.
    pub fn lists_heard(&self, number: u64) {
        self.called();
        self.reactor.lists_heard(number);
    }

    /// Subscribe to a list that the keeper keeps, as [`FfiStore::subscribe`]
    /// subscribes to a query: its rows are told of, pulled and ended the same
    /// way.
    ///
    /// `stamp` is the field that every change of a row moves. A list that
    /// `stands_by` from the start is not asked for: what the store held of it
    /// is shown, with this device's writes over it, and the keeper asks beside
    /// it what is new. Any other is asked for whole until it stands by.
    ///
    /// Without a keeper, and for a query of more than one table, it is a
    /// subscription like any other.
    pub fn follow(&self, query_json: String, stamp: String, stands_by: bool) -> Result<u64, FfiError> {
        self.called();
        self.show(
            &query_json,
            true,
            move |reactor, query| async move { reactor.follow(query, &stamp, stands_by).await },
        )
    }

    /// Nobody keeps this list any more. Its questions are asked no more, and
    /// its rows are the server's whole answers from here on.
    pub fn unfollow(&self, list: u64) -> Result<(), FfiError> {
        self.called();
        let kept = self.kept(list)?;
        self.block(async { self.reactor.unfollow(&kept.opened().await).await })
    }

    /// Ask a question beside a list, in InstaQL as JSON text, over this
    /// session and each one to come, until it is let go of. Its answers are
    /// told under `name`, which is no other question's. The first holds all
    /// there is to it, and each one after it too.
    pub fn ask_beside(&self, list: u64, name: String, question_json: String) -> Result<(), FfiError> {
        self.called();
        let (question, _) = read_query(&question_json)?;
        let kept = self.kept(list)?;
        self.block(async { self.reactor.ask_beside(&kept.opened().await, &name, question).await })
    }

    /// The question of this name is asked no more. An answer of it may be on
    /// its way to the keeper still.
    pub fn let_go_of(&self, name: String) -> Result<(), FfiError> {
        self.called();
        self.block(self.reactor.let_go(&name))
    }

    /// The server is asked for this list no more.
    pub fn stand_by(&self, list: u64) -> Result<(), FfiError> {
        self.called();
        let kept = self.kept(list)?;
        self.block(async { self.reactor.stand_by(&kept.opened().await).await })
    }

    /// The server is asked for the whole list, over this session and each one
    /// to come, until it stands by. One that is open already is answered whole
    /// again.
    pub fn ask_whole(&self, list: u64) -> Result<(), FfiError> {
        self.called();
        let kept = self.kept(list)?;
        self.block(async { self.reactor.ask_whole(&kept.opened().await).await })
    }

    /// This list, which stands by, is as the server has it over this session
    /// ([`FfiListWord::Opened`]). Whoever waits for its answer
    /// ([`FfiStore::when_answered`]) is told, and so is whoever comes before
    /// the session ends.
    pub fn list_is_current(&self, list: u64, session: u64) -> Result<(), FfiError> {
        self.called();
        let kept = self.kept(list)?;
        self.block(async { self.reactor.is_current(&kept.opened().await, session).await })
    }

    /// The rows that this device holds of a list which stands by are those
    /// that the server's list had at its transaction `upto`, and no others:
    /// the keeper has compared the two, by their number or by their names.
    ///
    /// Who reads the device for the list is shown a row beside those as long
    /// as something newer brings it in. No question beside a list need have
    /// been told of such a row, so nobody but the keeper can say that it is
    /// none of the list's.
    pub fn list_is_counted(&self, list: u64, upto: i64) -> Result<(), FfiError> {
        self.called();
        let kept = self.kept(list)?;
        self.block(async { self.reactor.is_counted(&kept.opened().await, upto).await })
    }

    /// Have a list hold rows as `said` says them, and others no more
    /// ([`FfiListChange`]). Its other rows stay as they are, whatever is said
    /// of them.
    ///
    /// The answer has to say of a row all that the list shows of it
    /// ([`FfiServerAnswer::saying`]).
    ///
    /// `notes` are kept for the host by their names
    /// ([`FfiStore::keep_host_note`]) in the transaction that writes the rows,
    /// so they cost no commit, and one is never on disk without the rows it
    /// speaks of. They are kept only when the rows are [`FfiJoined::Here`].
    pub fn join_list(
        &self,
        list: u64,
        said: Arc<FfiServerAnswer>,
        change: FfiListChange,
        notes: HashMap<String, String>,
    ) -> Result<FfiJoin, FfiError> {
        self.called();
        let kept = self.kept(list)?;
        let (change, notes) = (change.into(), Vec::from_iter(notes));
        let join = self.block(async { self.reactor.join(&kept.opened().await, &said.0, &change, notes).await })?;
        Ok(join.into())
    }

    /// The rows of one table that this device holds of a list, each with the
    /// value of one of its fields alone, as `IDR1` ([`wire`]): an entity
    /// without a fact is a row without a value. The table is the list's own,
    /// or one that its rows link to. This device's own writes are not in it.
    ///
    /// `None` when it holds no answer of the list.
    pub fn held_rows(&self, list: u64, field: String, table: String) -> Result<Option<Vec<u8>>, FfiError> {
        self.called();
        let kept = self.kept(list)?;
        let held = self.block(async { self.reactor.held_rows(&kept.opened().await, &field, &table).await })?;
        let attr: Arc<str> = field.into();
        let facts = |value: Option<SVal>| {
            Arc::new(Vec::from_iter(value.map(|value| Fact { attr: attr.clone(), value, time: 0 })))
        };
        Ok(held.map(|held| {
            let entities = held.into_iter().map(|(id, value)| (id, facts(value))).collect();
            encoded(Rows { entities, ..Rows::default() })
        }))
    }
}
