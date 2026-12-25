//! What a read for a question hands over beside the server's answer to it.
//!
//! The device keeps more than any one answer says: what other questions
//! brought, what this device wrote, what left an answer and is known from
//! elsewhere. A read finds, by their facts, all of it that looks like the
//! rows of a question. Most of that is right to show. Some is not: a row
//! that another device gave away still holds here the fact it is found by,
//! for the answer it left says no more of it than that it is not there.
//!
//! So a read that says which question it is for ([`Asked`]) is held to the
//! server's last answer. An entity it finds is handed over when
//!
//! ```text
//!   1  the answer holds it
//!   2  a write of this device's touches it that the question has not heard of
//!   3  what brings it in is newer than the answer
//!   4  the answer was cut, and it lies past the cut
//!   5  another open question tells of it
//! ```
//!
//! and any is while the server has never answered the question. The clock is
//! the server's own: an answer holds every transaction up to a number, and a
//! fact has the number of the answer, or of the write the server took, that
//! first said it as it is. An answer that an older client kept, and the rows
//! it held, have numbers from before the server's first
//! ([`super::older_answers`]).
//!
//! By 2 it is shown whatever the write says, for as long as that waits. When
//! the server takes the write, the question has yet to hear of it: another
//! one's answer can cover it first. What was written may decide nothing here,
//! and an entity that comes with each write and goes as that is taken comes
//! and goes under the hand that writes. So it stays until the answer has come
//! as far as the write ([`Beside::saved_since`]).
//!
//! What brings an entity in is what the question asks for
//! ([`super::deciding`]). An answer has two numbers to hold that to:
//!
//! ```text
//!   said     the question's own last word         a fact that is there
//!   stands   the last frame, about whatever       one that is not
//! ```
//!
//! For the server goes on with a question by what its last answer looked at.
//! It tells each change of an entity that the answer holds, and who comes to
//! lack something that is asked for. Of the others it watches one condition
//! alone: the rest it looked at in those that met that one. So a frame that
//! does not name the question says nothing of an entity that came to meet
//! another one. The entity is shown until the question's own next word.
//!
//! Such an entity may be here as it always was: nobody told the device that
//! it was another way for a while, and nothing of it is newer than the
//! answer. By 5 the answer to another question tells of it ([`witness`]).
//!
//! A list that its host keeps is told of single entities, too. By which such
//! a word an entity left is remembered, and it is held to that one when it is
//! the later one ([`Question::outside`]).
//!
//! Where an entity lies is told as the server tells it: by the value the
//! question orders by, or by when the server made the entity, and of two at
//! one place by their ids ([`Cut`]). One that only the host can place, by a
//! text say, may lie past the cut and is handed over. One that nobody was
//! told the making of has no place in a list by that, and 4 lets none in.
//!
//! An entity that a question shows under another one is held to the same, by
//! what the question asks for there. It comes by a link besides, and is handed
//! over when the answer says nothing of that:
//!
//! ```text
//!   6  the entity it was found from is not in the answer
//!   7  the link is newer than the answer, or a write the server has not
//!      answered made it
//! ```
//!
//! The server watches the links of each entity that the answer holds. What is
//! asked for at their far end comes behind them, and of that it says as little
//! as of any later condition. So for 7 the answer is as new as it stands.
//!
//! What else a row says is no news of its links. But those by one attribute
//! have one number: with a new one the others that the row had all along are
//! let in too, until the answer has gone as far, which is a moment.
//!
//! By 6 and 7 an entity is shown for another one's sake, and that one has to
//! be shown itself. A row that a write links to something leads there only a
//! question that comes to the row; and what was shown for its sake goes with
//! it. Two that lead to each other do not keep each other.
//!
//! What a row leads to may lie here as it always did when the row comes to a
//! question, and is named to nobody then. A host reads it for the rows it is
//! handed by their ids ([`Asked::shown`]).
//!
//! A list that its host keeps by questions of its own is held to what the host
//! says ([`KeptList`]). No frame says anything of a row that such a list lacks: a
//! host that asks what changed since hears of no change that left the row's
//! stamp as it was. What it says is its count, and that is of the rows of the
//! list. By 6 and 7, and by what is asked for there, the list is as new as its
//! last whole answer: nobody counted what lies under its rows since.
//!
//! What came by 2 to 7 may have to go when the server says more, and no row
//! of it changes then. So the store remembers what it handed over beside an
//! answer, and why ([`Beside`]), looks at it again when the answer changes
//! or its number moves, and tells the host which entities to read again.
//! What a read made once was handed is remembered for nobody
//! ([`Scope::once`](super::device::Scope::once)).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{CompactDiff, Eid, SVal};
use instant_core::paging::{Cursor, PageInfo};
use rusqlite::params;

use super::deciding::{Beyond, Decides, Deciding, Since};
use super::device::{key_of, namespace_of, Asked, Fact, Facts, Scope};
use super::laid::{Laid, Waiting};
use super::page::{place, place_of, Order, Page, Place};
use super::peer::Pieces;
use super::{Result, Tx};

#[path = "witness.rs"]
mod witness;

use witness::Others;
pub(crate) use witness::{Contested, OfSome, Open, Report};

/// An answer is asked for so many entities one by one. Past it all its ids
/// are read, which costs less than going on.
const ONE_BY_ONE: u32 = 32;

/// The most entities remembered, of all questions together: a few megabytes.
/// Past it nothing is, and the next answer of each question has its host
/// read everything again.
const REMEMBERED: usize = 50_000;

/// The most questions remembered. The ones that nothing was handed over
/// beside go first, those not read for longest before others.
const QUESTIONS: usize = 1_024;

/// The most entities remembered as saved here. Past it the half that the
/// server took first is not: those go by what they say.
const SAVED: usize = 4_096;

/// What the client knows of the question a read is for, and the store does
/// not.
#[derive(Clone, Debug, Default)]
pub(crate) struct Asking {
    pub stands: Stands,
    /// The namespaces the question reaches. `None` when a link leads to one
    /// that is not known.
    pub spaces: Option<HashMap<Arc<str>, Spoken>>,
    /// The links it reaches them by, but for those it only filters by.
    pub links: Vec<Link>,
    /// The questions that are open, this one among them.
    pub open: Arc<Vec<Open>>,
}

/// How far the server has got with an answer. It goes on without the answer's
/// changing, and is not written then.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Stands {
    /// The server last said as of this that the answer stands. `None` when it
    /// said nothing of the question since that was opened: the answer is as
    /// the store has it.
    pub upto: Option<i64>,
    /// `None` for an answer that the server goes on with.
    pub kept: Option<KeptList>,
}

/// How far a list has come that its host keeps ([`crate::Reactor::follow`]).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct KeptList {
    /// It has the rows that the server's list had as of this, by the host's
    /// last count or by the last whole answer. `None` when that is as the
    /// store has it.
    pub counted: Option<i64>,
    /// The last whole answer is as of this. What lies under the rows was not
    /// told of all of them since. `None` when that is as the store has it.
    pub whole: Option<i64>,
}

impl Stands {
    /// The store holds an earlier answer than the one this is about, and the
    /// number of that one.
    pub(crate) fn of_an_earlier_answer(self) -> Stands {
        Stands { upto: None, kept: self.kept.map(|_| KeptList::default()) }
    }

    /// As of when the answer says how each entity in it is, when the server
    /// does not tell it their changes. `None` when that is as the store has
    /// it.
    fn of_each(self) -> Option<i64> {
        self.kept.map_or(self.upto, |list| list.counted)
    }
}

/// A link that a question leads across.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Link {
    /// `namespace/label`, its forward name.
    pub name: Arc<str>,
    /// It lies in the row of the entity it leads to.
    pub reverse: bool,
    /// The namespace of what it leads to.
    pub to: Arc<str>,
}

/// Whether the answer to a question says which entities of a namespace there
/// are.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Spoken {
    Of,
    /// They are read to filter by, and the answer has no word of them.
    Not,
    /// At one place of the question it does and at another not, or nobody
    /// here can tell.
    Perhaps,
}

impl Spoken {
    pub(crate) fn and(self, elsewhere: Spoken) -> Spoken {
        if self == elsewhere {
            self
        } else {
            Spoken::Perhaps
        }
    }
}

/// How a read came to an entity.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Way {
    /// It is one of those the question asks for by itself, and stands here
    /// in the question's order ([`Question::stands`]). `None` when the store
    /// cannot say where.
    Itself(Option<Place>),
    /// Under these, which are shown.
    Links(Vec<Via>),
}

/// A link to an entity, by which a read came to it.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Via {
    pub from: Eid,
    /// `namespace/label`, its forward name.
    pub link: Arc<str>,
    /// It lies in the row of the entity it leads to.
    pub reverse: bool,
}

/// An entity handed over that the answer does not hold.
#[derive(Clone, Debug, PartialEq)]
struct Shown {
    until: Until,
    way: Way,
}

/// Until when an entity may be shown that the answer does not hold. A word
/// of the question's own has each of them looked at again; this is what else
/// does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Until {
    /// The answer stands as of this number.
    Stands(i64),
    /// The question says something that holds everything up to this number.
    /// A count that comes to it says as much.
    Says(i64),
    /// Another open question told of it ([`witness`]), when the last word of
    /// this one's own had this number. A later count is another word.
    Told(i64),
    /// Nothing else does.
    Another,
}

impl Until {
    fn has_come(self, Stands { upto, kept }: Stands) -> bool {
        let counted = kept.and_then(|list| list.counted);
        match self {
            Until::Stands(number) => upto.is_some_and(|upto| number <= upto),
            Until::Says(number) => counted.is_some_and(|counted| number <= counted),
            Until::Told(said) => counted.is_some_and(|counted| said < counted),
            Until::Another => false,
        }
    }
}

/// Of all that is shown beside an answer: the lowest number of each kind at
/// which something may have to go.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Due {
    stands: i64,
    says: i64,
}

impl Due {
    const NEVER: Due = Due { stands: i64::MAX, says: i64::MAX };

    fn note(&mut self, until: Until) {
        match until {
            Until::Stands(number) => self.stands = self.stands.min(number),
            Until::Says(number) => self.says = self.says.min(number),
            Until::Told(said) => self.says = self.says.min(said.saturating_add(1)),
            Until::Another => {}
        }
    }

    /// Whether an answer that `stands` so has something to look at.
    pub(crate) fn has_come(self, stands: Stands) -> bool {
        Until::Stands(self.stands).has_come(stands) || Until::Says(self.says).has_come(stands)
    }
}

/// A question reads were for.
struct Question {
    /// What it asks for by itself, without a link, as the reads for it said:
    /// with what their pages filter by, and neither their order nor their
    /// end. A host may read it by each of several values, all of one
    /// namespace.
    own: Vec<Scope>,
    /// In what order, as the last read said. One that said none may be in the
    /// order the server made the rows in.
    order: Option<Order>,
    spaces: Option<HashMap<Arc<str>, Spoken>>,
    links: Vec<Link>,
    /// What brings in the entities it shows, by the attributes it was worked
    /// out from. `None` until it is asked for.
    decides: Option<(Arc<HashMap<String, InstantDBAttr>>, Arc<Deciding>)>,
    shown: HashMap<Eid, Shown>,
    /// Entities that the answer lacks and that look like its own, or did when
    /// the server said that they left. Each with the number of that word, or
    /// the lowest there is when nobody told of it alone.
    outside: HashMap<Eid, i64>,
    /// No entity of `shown` has to go before this. It may be too early,
    /// which costs a look.
    due: Due,
    /// The newest thing there was to say for any that was left out. A word
    /// that does not come to that may let some of them in.
    left_out_to: i64,
    /// Entities were handed over because the answer is cut and nobody here
    /// can say on which side of the cut they lie. There may be thousands,
    /// and they stay for as long as it is cut: they are remembered as one.
    unplaced: bool,
    /// More was handed over than is remembered.
    unsure: bool,
    /// When it was last read for, in reads.
    read: u64,
}

impl Question {
    fn new() -> Question {
        Question {
            own: Vec::new(),
            order: None,
            spaces: None,
            links: Vec::new(),
            decides: None,
            shown: HashMap::new(),
            outside: HashMap::new(),
            due: Due::NEVER,
            left_out_to: i64::MIN,
            unplaced: false,
            unsure: false,
            read: 0,
        }
    }

    /// A host reads `scope` for it, and `asking` is what the client knows of
    /// it by that.
    fn is_read_by(&mut self, scope: &Scope, asked: &Asked, asking: &Asking) {
        let pred = scope.page.as_ref().and_then(|page| page.pred.clone());
        let page = pred.map(|pred| Page { pred: Some(pred), ..Page::default() });
        let own = Scope { filter: scope.filter.clone(), page, ..Scope::of(&scope.ns) };
        if !self.own.contains(&own) {
            self.own.push(own);
        }
        self.order = asked.order.clone();
        self.spaces = asking.spaces.clone();
        self.links = asking.links.clone();
    }

    /// The namespace of what it asks for by itself.
    fn root(&self) -> &str {
        self.own.first().map_or("", |own| &own.ns)
    }

    /// Whether it asks for the entity `id`, which holds `facts`, by itself.
    fn asks_for(&self, id: &Eid, facts: &[Fact]) -> bool {
        self.own.iter().any(|own| own.names(id, facts))
    }

    /// Whether the entity `id`, which holds `facts`, looks like one of those
    /// it asks for by itself, for all that the reads said.
    fn may_hold(&self, id: &Eid, facts: &[Fact]) -> bool {
        let lets_in = |own: &Scope| own.page.as_ref().is_none_or(|page| page.may_keep(id, facts));
        self.own.iter().any(|own| own.names(id, facts) && lets_in(own))
    }

    /// Where an entity that holds `facts` stands among those the question
    /// asks for by itself: in the order a host stated for it, or else in the
    /// order the server made them in. The answer says whether that is the
    /// question's ([`Cut::of`]).
    fn stands(&self, id: &Eid, facts: &[Fact]) -> Option<Place> {
        match &self.order {
            Some(order) => place(order, id, facts),
            None => made(self.root(), facts),
        }
    }

    /// What brings in the entities it shows. It is kept under `q_id`. From
    /// here on the store names whom that decides about ([`Beyond`]).
    fn decides(&mut self, tx: &mut Tx<'_>, attrs: Option<&AttrsStore>, q_id: i64) -> Result<Arc<Deciding>> {
        let Some(attrs) = attrs else { return Ok(Arc::new(Deciding::unknown())) };
        if let Some((_, decides)) = self.decides.as_ref().filter(|(by, _)| Arc::ptr_eq(by, &attrs.attrs)) {
            return Ok(decides.clone());
        }
        let asked: Option<String> = tx.row("SELECT query FROM queries WHERE q_id = ?1", [q_id], |r| r.get(0))?;
        let decides = Arc::new(Deciding::of(&asked.unwrap_or_default(), self.root(), attrs));
        tx.beside.beyond.learns(&decides);
        self.decides = Some((attrs.attrs.clone(), decides.clone()));
        Ok(decides)
    }

    /// The number of the word by which the entity left the answer, when that
    /// is known.
    fn left_at(&self, id: &Eid) -> i64 {
        self.outside.get(id).copied().unwrap_or(i64::MIN)
    }

    /// There was nothing newer than this to say for one that is left out.
    fn leaves_out(&mut self, newest: i64) {
        self.left_out_to = self.left_out_to.max(newest);
    }

    /// Remember that the entity is shown beside the answer.
    fn keep(&mut self, id: Eid, until: Until, way: Way) {
        self.due.note(until);
        self.shown.insert(id, Shown { until, way });
    }

    /// Whether the answer speaks of an entity whose facts are of `spaces`.
    /// `None` when the question does not reach it.
    fn speaks_of(&self, spaces: &[&str]) -> Option<Spoken> {
        let Some(reached) = &self.spaces else { return Some(Spoken::Perhaps) };
        spaces.iter().filter_map(|space| reached.get(*space).copied()).reduce(Spoken::and)
    }
}

/// Where the entity that holds `facts` stands among those of the namespace
/// `root` by when the server made it: at the time of the fact that says which
/// entity it is. `None` when nothing here says that.
fn made(root: &str, facts: &[Fact]) -> Option<Place> {
    let own = facts.iter().find(|fact| fact.attr.strip_prefix(root) == Some("/id"))?;
    (own.time > 0).then(|| made_at(own.time))
}

fn made_at(time: i64) -> Place {
    Place::Number(time as f64)
}

/// Whether the rows `asked` asks of `root` go down from the one the server
/// made last. `None` when they are in another order than that of making,
/// which is the order of a question that states none.
fn newest_first(asked: &str, root: &str) -> Option<bool> {
    let asked: serde_json::Value = serde_json::from_str(asked).ok()?;
    let order = &asked.get(root)?["$"]["order"];
    match order {
        serde_json::Value::Null => Some(false),
        order => Some(order.get("serverCreatedAt")? == "desc"),
    }
}

/// The namespaces `facts` are of. The facts of one attribute stand together.
fn spaces_of(facts: &[Fact]) -> Vec<&str> {
    let mut spaces: Vec<&str> = Vec::new();
    let mut last: Option<&Arc<str>> = None;
    for fact in facts {
        if last != Some(&fact.attr) {
            last = Some(&fact.attr);
            let space = namespace_of(&fact.attr);
            if !spaces.contains(&space) {
                spaces.push(space);
            }
        }
    }
    spaces
}

/// What reads handed over beside the answers to their questions, by the
/// question's name. In memory, on the store's thread: a host that starts
/// anew holds nothing.
#[derive(Default)]
pub(crate) struct Beside {
    questions: HashMap<String, Question>,
    /// What the server said of single entities, that they are in the answer
    /// to a question: as of when, for the ones it was no later than.
    joined: HashMap<Arc<str>, HashMap<Eid, i64>>,
    /// The entities that this device's writes touched, each with the server's
    /// transaction that the last of those was taken as.
    saved: HashMap<Eid, i64>,
    reads: u64,
    pub(super) beyond: Beyond,
}

impl Beside {
    /// For each question of which something was handed over beside its
    /// answer: when that may have to go.
    pub(crate) fn due(&self) -> HashMap<String, Due> {
        let due = self.questions.iter().filter(|(_, question)| question.due != Due::NEVER);
        due.map(|(key, question)| (key.clone(), question.due)).collect()
    }

    /// The attributes that questions look at in other rows than their own.
    pub(crate) fn looked_at(&self) -> Arc<HashSet<Arc<str>>> {
        self.beyond.attrs().clone()
    }

    /// What a transaction did is undone: what was forgotten in it may still
    /// be shown.
    pub(super) fn undone(&mut self) {
        for question in self.questions.values_mut() {
            question.unsure = true;
        }
    }

    /// The server took a write of this device's that touches these, as this
    /// transaction.
    pub(super) fn are_saved(&mut self, touched: &[Eid], taken: i64) {
        for id in touched {
            let last = self.saved.entry(id.clone()).or_insert(taken);
            *last = taken.max(*last);
        }
        if self.saved.len() > SAVED {
            let mut all: Vec<i64> = self.saved.values().copied().collect();
            all.sort_unstable();
            let middle = all[all.len() / 2];
            self.saved.retain(|_, taken| *taken > middle);
        }
    }

    /// As which transaction the server took the last of this device's writes
    /// that touch the entity, when a word up to `number` is not as new.
    pub(crate) fn saved_since(&self, id: &Eid, number: i64) -> Option<i64> {
        self.saved.get(id).copied().filter(|taken| *taken > number)
    }

    fn take(&mut self, key: &str) -> Option<Question> {
        self.questions.remove(key)
    }

    fn put(&mut self, key: &str, question: Question) {
        self.questions.insert(key.to_string(), question);
        let remembered = |question: &Question| question.shown.len() + question.outside.len();
        if self.questions.values().map(remembered).sum::<usize>() > REMEMBERED {
            for question in self.questions.values_mut().filter(|question| remembered(question) > 0) {
                question.shown = HashMap::new();
                question.outside = HashMap::new();
                question.due = Due::NEVER;
                question.unsure = true;
            }
        }
        if self.questions.len() > QUESTIONS {
            let mut idle: Vec<(bool, u64, String)> = self
                .questions
                .iter()
                .filter(|(_, question)| question.shown.is_empty() && !question.unplaced && !question.unsure)
                .map(|(key, question)| (!question.outside.is_empty(), question.read, key.clone()))
                .collect();
            idle.sort_unstable();
            for (.., key) in idle.into_iter().take(QUESTIONS / 2) {
                self.questions.remove(&key);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The server's answer
// ---------------------------------------------------------------------------

/// The server's last answer to a question, as the store holds it.
struct Answer {
    members: Members,
    /// The question's own last word, or the last count of its host, holds
    /// every transaction up to this.
    said: i64,
    /// The answer stands as of this.
    upto: i64,
    /// Of a list that its host keeps, or kept until it was closed: what lies
    /// under its rows it holds as of this.
    under: Option<i64>,
    /// The server spoke of it since it was opened: it is not only what the
    /// store holds of it.
    is_heard: bool,
    cut: Option<Cut>,
}

/// The last word on an entity that an answer lacks.
#[derive(Clone, Copy)]
struct LastWord {
    /// On what the device has of it.
    said: i64,
    /// On what the device has not.
    stands: i64,
}

impl LastWord {
    /// One of this number was about the entity alone.
    fn or(self, left: i64) -> LastWord {
        LastWord { said: self.said.max(left), stands: self.stands.max(left) }
    }
}

/// The entities that an answer holds.
struct Members {
    q_id: i64,
    /// What a trusted peer added to it since.
    pieces: Pieces,
    /// All of them, once enough were asked for.
    ids: Option<HashSet<Eid>>,
    asked: u32,
}

impl Members {
    fn of(tx: &Tx<'_>, q_id: i64) -> Result<Members> {
        Ok(Members { q_id, pieces: tx.peer_segments_of(q_id)?, ids: None, asked: 0 })
    }

    fn include(&mut self, tx: &Tx<'_>, id: &Eid) -> Result<bool> {
        if !self.pieces.segments.is_empty() {
            let key = key_of(id);
            let newest = self.pieces.segments.iter().rev().find_map(|piece| Some((piece, piece.find(&key)?)));
            if let Some((piece, at)) = newest {
                // One it says nothing of any more is one it removed.
                return Ok(!piece.data(at).is_empty());
            }
        }
        if let Some(ids) = &self.ids {
            return Ok(ids.contains(id));
        }
        self.asked += 1;
        if self.asked <= ONE_BY_ONE {
            let held = "SELECT 1 FROM query_entities WHERE q_id = ?1 AND e = ?2";
            return Ok(tx.row(held, params![self.q_id, key_of(id)], |_| Ok(()))?.is_some());
        }
        let ids = tx.ids_of_result(self.q_id)?;
        let held = ids.contains(id);
        self.ids = Some(ids);
        Ok(held)
    }
}

impl Answer {
    /// On an entity that the question asks for by itself.
    fn last_word(&self) -> LastWord {
        LastWord { said: self.said, stands: self.upto }
    }

    /// Whether an entity the answer does not hold, and no write touches, may
    /// be shown, and until when.
    fn allows(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        question: &mut Question,
        id: &Eid,
        way: &Way,
    ) -> Result<Allowed> {
        let until = match way {
            Way::Itself(place) => {
                match self.cut.as_ref().map_or(Past::No, |cut| cut.hides(id, *place)) {
                    Past::Yes => return Ok(Allowed::Until(Until::Another)),
                    Past::Unsaid => return Ok(Allowed::WhileCut),
                    Past::No => {}
                }
                let last = self.last_word().or(question.left_at(id));
                match tx.beside.saved_since(id, last.said) {
                    Some(taken) => Some(Until::Says(taken)),
                    None => {
                        let decides = question.decides(tx, laid.attrs(), self.members.q_id)?;
                        self.decided_since(tx, laid, question, id, &decides.itself, last)?
                    }
                }
            }
            Way::Links(from) => {
                let mut until = None;
                for via in from {
                    until = match self.members.include(tx, &via.from)? {
                        true => self.linked_since(tx, laid, question, id, via)?,
                        false => Some(Until::Another),
                    };
                    if until.is_some() {
                        break;
                    }
                }
                until
            }
        };
        Ok(until.map_or(Allowed::No, Allowed::Until))
    }

    /// Until when an entity that the answer lacks may be shown under one that
    /// it holds, for the link `via` which it was found, or for what is asked
    /// for there. `None` when the answer has the last word on both.
    fn linked_since(
        &self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        question: &mut Question,
        id: &Eid,
        via: &Via,
    ) -> Result<Option<Until>> {
        match self.under {
            None => self.linked_after(tx, laid, question, id, via, self.last_word()),
            Some(whole) => {
                let whole = LastWord { said: whole, stands: whole };
                let until = self.linked_after(tx, laid, question, id, via, whole)?;
                // No count and no frame says more of it.
                Ok(until.map(|_| Until::Another))
            }
        }
    }

    /// The same, when this was the `last` word on what lies there.
    fn linked_after(
        &self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        question: &mut Question,
        id: &Eid,
        via: &Via,
        last: LastWord,
    ) -> Result<Option<Until>> {
        if let Some(taken) = tx.beside.saved_since(id, last.stands) {
            return Ok(Some(Until::Stands(taken)));
        }
        let (holder, to) = if via.reverse { (id, &via.from) } else { (&via.from, id) };
        let mut newest = tx.device_number(holder)?;
        if laid.gives(holder, to) {
            newest = last.stands.saturating_add(1);
        } else if newest > last.stands {
            // Something of the row is newer: the link, or something else.
            let (_, told) = tx.device_told(holder, &[&via.link])?;
            newest = told[0].unwrap_or(newest);
        }
        if newest > last.stands {
            return Ok(Some(Until::Stands(newest)));
        }
        for decides in question.decides(tx, laid.attrs(), self.members.q_id)?.across(&via.link, via.reverse) {
            let until = self.decided_since(tx, laid, question, id, &decides, last)?;
            if until.is_some() {
                return Ok(until);
            }
        }
        question.leaves_out(newest);
        Ok(None)
    }

    /// Until when an entity that the answer lacks may be shown for what
    /// `decides` about it. `None` when this `last` word was later than all of
    /// that.
    fn decided_since(
        &self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        question: &mut Question,
        id: &Eid,
        decides: &Decides,
        LastWord { said, stands }: LastWord,
    ) -> Result<Option<Until>> {
        let number = tx.device_number(id)?;
        if number <= said && decides.is_of_the_row() {
            // No fact of a row is newer than the row.
            question.leaves_out(number);
            return Ok(None);
        }
        let Since { told, lacks, is_unsaid } = tx.since(laid, id, decides)?;
        if told > said {
            return Ok(Some(Until::Says(told)));
        }
        if let Some(newest) = lacks.filter(|newest| *newest > stands) {
            return Ok(Some(Until::Stands(newest)));
        }
        if is_unsaid && !self.is_heard {
            // The next frame is newer than whatever it was.
            return Ok(Some(Until::Stands(stands.saturating_add(1))));
        }
        question.leaves_out(told.max(lacks.unwrap_or(told)));
        Ok(None)
    }
}

enum Allowed {
    Until(Until),
    WhileCut,
    No,
}

/// Where the page an answer is ends, on each side that more rows lie: the
/// first or the last of the page, and where it stands. `None` within when the
/// store cannot say.
///
/// ```text
///   up      10 a   20 b   20 d │ 20 e   30 f       20 c is before the end: it left the page
///   down    30 f   20 e   20 d │ 20 b   10 a       here 20 c lies past the end
/// ```
///
/// Two at one place stand by their ids, up or down as the places do. That is
/// the server's own order, so one that ties with the end is on one side of it
/// for certain.
struct Cut {
    before: Option<Option<(Place, Eid)>>,
    after: Option<Option<(Place, Eid)>>,
    descending: bool,
    /// The rows stand by when the server made them, and not by a value.
    by_making: bool,
}

/// Whether a row lies where a cut hides it.
enum Past {
    No,
    Yes,
    Unsaid,
}

impl Cut {
    /// From the page info kept with the answer to `asked`. `None` for an
    /// answer that is all there is.
    fn of(info: &str, asked: &str, root: &str, order: Option<&Order>) -> Option<Cut> {
        let every: serde_json::Value = serde_json::from_str(info).ok()?;
        let info = PageInfo::from_json(every.get(root)?)?;
        if !info.has_previous_page && !info.has_next_page {
            return None;
        }
        let descending = order.map(|order| order.descending).or_else(|| newest_first(asked, root));
        let stands = |cursor: &Option<Cursor>| {
            let cursor = descending.and(cursor.as_ref())?;
            let place = match order {
                Some(_) => place_of(&SVal::from_value(cursor.value()))?,
                None => made_at(cursor.created_at_ms()),
            };
            Some((place, Eid::of(cursor.entity_id())))
        };
        Some(Cut {
            before: info.has_previous_page.then(|| stands(&info.start_cursor)),
            after: info.has_next_page.then(|| stands(&info.end_cursor)),
            descending: descending.unwrap_or(false),
            by_making: order.is_none() && descending.is_some(),
        })
    }

    /// Whether the entity `id`, which stands at `place`, lies past an end.
    fn hides(&self, id: &Eid, place: Option<Place>) -> Past {
        let Some(place) = place else { return if self.by_making { Past::No } else { Past::Unsaid } };
        let (first, last) = match self.descending {
            true => (&self.after, &self.before),
            false => (&self.before, &self.after),
        };
        let mut past = Past::No;
        for (edge, beyond) in [(first, std::cmp::Ordering::Less), (last, std::cmp::Ordering::Greater)] {
            match edge {
                None => {}
                Some(None) => past = Past::Unsaid,
                Some(Some((edge, last))) => {
                    let stands = place.cmp(edge).then_with(|| id.to_sval().cmp(&last.to_sval()));
                    if stands == beyond {
                        return Past::Yes;
                    }
                }
            }
        }
        past
    }
}

// ---------------------------------------------------------------------------
// A read
// ---------------------------------------------------------------------------

/// What one read hands over, as far as the question it is for goes. A read
/// that names none hands over all it finds.
#[derive(Default)]
pub(super) struct Judge {
    judged: Option<Box<Judged>>,
    others: Others,
}

struct Judged {
    /// What reads for the question are remembered under. `None` when this one
    /// is not.
    key: Option<String>,
    question: Question,
    /// `None` while the server has never answered.
    answer: Option<Answer>,
    /// What this read handed over that another link might not have let in, or
    /// found to be shown still for another's sake: one it comes to twice is
    /// there for every place, and not judged again.
    now: HashSet<Eid>,
    /// It goes on from rows that are shown ([`Asked::shown`]).
    from_shown: bool,
    /// Who of the [`Others`] can tell of an entity, by their places. `None`
    /// until it is asked for.
    who_tell: Option<Arc<[usize]>>,
}

impl Judge {
    /// Whether the read is for a question.
    pub(super) fn judges(&self) -> bool {
        self.judged.is_some()
    }

    /// The read begins, under the writes of `laid`.
    pub(super) fn begins(&mut self, tx: &mut Tx<'_>, laid: &Laid) -> Result<()> {
        if let Some(Judged { question, answer: Some(answer), .. }) = self.judged.as_deref_mut() {
            question.decides(tx, laid.attrs(), answer.members.q_id)?;
        }
        Ok(())
    }

    /// Whether the read is of what rows that are shown lead to.
    pub(super) fn goes_on_from_shown(&self) -> bool {
        self.judged.as_ref().is_some_and(|judged| judged.from_shown)
    }

    /// Whether the read hands over the entity `id`, which holds `facts`
    /// under the writes and is one the scope itself names: one the question
    /// asks for by itself, or one the host shows.
    pub(super) fn lets_in(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid, facts: &[Fact]) -> Result<bool> {
        let Judge { judged: Some(judged), others } = self else { return Ok(true) };
        if !judged.from_shown {
            return judged.judge_itself(tx, laid, id, facts, others);
        }
        let is_shown = judged.is_shown(tx, laid, id)?;
        if is_shown {
            judged.now.insert(id.clone());
        }
        Ok(is_shown)
    }

    /// The same of one found across a link: `from` these.
    pub(super) fn lets_across(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        from: impl FnOnce() -> Vec<Via>,
    ) -> Result<bool> {
        let Some(judged) = &mut self.judged else { return Ok(true) };
        judged.judge(tx, laid, id, |_| Way::Links(from()))
    }
}

impl Judged {
    /// For a look that no read is made for.
    fn of(question: Question, answer: Option<Answer>) -> Judged {
        Judged { key: None, question, answer, now: HashSet::new(), from_shown: false, who_tell: None }
    }

    fn judge(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        way: impl FnOnce(&Question) -> Way,
    ) -> Result<bool> {
        if self.is_known(tx, laid, id)? {
            return Ok(true);
        }
        let way = way(&self.question);
        self.is_let_in(tx, laid, id, way)
    }

    /// Whether the entity is handed over whichever way a read came to it: the
    /// answer holds it, or a write touches it. Whoever changes that names it,
    /// and what it was shown for before is forgotten.
    fn is_known(&mut self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid) -> Result<bool> {
        // What the host shows already it shows for a reason that stands,
        // whichever links lead there too.
        if self.now.contains(id) || (self.from_shown && self.question.shown.contains_key(id)) {
            return Ok(true);
        }
        if !self.question.shown.is_empty() {
            self.question.shown.remove(id);
        }
        let is_held = self.is_held(tx, id)?;
        if is_held && !self.question.outside.is_empty() {
            self.question.outside.remove(id);
        }
        Ok(is_held || laid.touches(id))
    }

    /// Whether one that is not known so is handed over for the way a read
    /// came to it, and remember why when the answer may change that.
    fn is_let_in(&mut self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid, way: Way) -> Result<bool> {
        let allowed = match &mut self.answer {
            Some(answer) => answer.allows(tx, laid, &mut self.question, id, &way)?,
            None => Allowed::Until(Until::Another),
        };
        match allowed {
            Allowed::Until(until) => self.question.keep(id.clone(), until, way),
            Allowed::WhileCut => self.question.unplaced = true,
            Allowed::No => return Ok(false),
        }
        self.now.insert(id.clone());
        Ok(true)
    }

    /// Whether an entity that the question may ask for by itself is handed
    /// over, which holds `facts`. When nothing else brings it in, one of the
    /// `others` can tell of it.
    fn judge_itself(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        facts: &[Fact],
        others: &mut Others,
    ) -> Result<bool> {
        // Until the question's own next word.
        let told = self.question.shown.get(id).map(|shown| shown.until).filter(|until| until.is_told());
        if self.judge(tx, laid, id, |question| Way::Itself(question.stands(id, facts)))? {
            return Ok(true);
        }
        if !self.question.may_hold(id, facts) {
            self.lacks_no_more(id);
            return Ok(false);
        }
        let until = match told {
            Some(told) => told,
            None if self.is_told_by(tx, laid, id, others)? => Until::Told(self.said()),
            None => return Ok(false),
        };
        let way = Way::Itself(self.question.stands(id, facts));
        self.question.keep(id.clone(), until, way);
        self.now.insert(id.clone());
        Ok(true)
    }

    /// The number of the question's own last word about its whole answer.
    fn said(&self) -> i64 {
        self.answer.as_ref().map_or(i64::MIN, |answer| answer.said)
    }

    /// The same of an entity read by its id, whose facts are of `spaces`, for
    /// what is said of it alone. That does not say what leads to it: one that
    /// is there only for another's sake waits for the others
    /// ([`Judged::follow`]).
    fn judge_by_id(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        facts: &[Fact],
        spaces: &[&str],
        others: &mut Others,
    ) -> Result<bool> {
        match spaces.contains(&self.question.root()) {
            true => self.judge_itself(tx, laid, id, facts, others),
            false => self.is_known(tx, laid, id),
        }
    }

    /// Whether the answer holds the entity.
    fn is_held(&mut self, tx: &Tx<'_>, id: &Eid) -> Result<bool> {
        self.answer.as_mut().map_or(Ok(false), |answer| answer.members.include(tx, id))
    }

    /// Of `entities`, those at the places `left` were let in for nothing that
    /// is said of them alone. One comes in all the same with whatever is
    /// shown and leads to it, and others come in with it, in whatever order
    /// they lie there. `left` keeps the rest.
    fn follow(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &mut Laid,
        entities: &[(Eid, Facts)],
        left: &mut Vec<usize>,
    ) -> Result<()> {
        let mut before = usize::MAX;
        while !left.is_empty() && left.len() < before {
            before = left.len();
            for at in std::mem::take(left) {
                let (id, facts) = &entities[at];
                let from = self.leading_to(tx, laid, id, facts)?;
                if from.is_empty() || !self.is_let_in(tx, laid, id, Way::Links(from))? {
                    left.push(at);
                }
            }
        }
        Ok(())
    }

    /// What is shown and leads to the entity `id`, though the answer lacks
    /// that: by what a read of the question's scopes would find it.
    fn leading_to(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid, facts: &[Fact]) -> Result<Vec<Via>> {
        let mut from: Vec<Via> = Vec::new();
        for via in self.links_to(tx, laid, id, facts)? {
            if !from.contains(&via) && self.leads(tx, laid, &via, id, &mut HashSet::from([id.clone()]))? {
                from.push(via);
            }
        }
        Ok(from)
    }

    /// Whether what `via` comes from is shown and leads to the entity `id`,
    /// which the answer does not hold. Under one that it does hold the answer
    /// has the last word, as far as it goes.
    fn leads(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &mut Laid,
        via: &Via,
        id: &Eid,
        asked: &mut HashSet<Eid>,
    ) -> Result<bool> {
        if !still_links(tx, laid, via, id)? {
            return Ok(false);
        }
        if !self.is_held(tx, &via.from)? {
            return self.is_beside(tx, laid, &via.from, asked);
        }
        let Judged { answer: Some(answer), question, .. } = self else { return Ok(true) };
        Ok(laid.touches(id) || answer.linked_since(tx, laid, question, id, via)?.is_some())
    }

    /// By what the question may come to the entity `id`, which holds `facts`,
    /// from another one.
    fn links_to(&self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid, facts: &[Fact]) -> Result<Vec<Via>> {
        let (spaces, mut all) = (spaces_of(facts), Vec::new());
        for Link { name, reverse, .. } in self.question.links.iter().filter(|link| spaces.contains(&&*link.to)) {
            let from: Vec<Eid> = match *reverse {
                true => facts.iter().filter(|fact| fact.attr == *name).map(|fact| fact.value.to_eid()).collect(),
                false => tx.device_linking(name, id)?.into_iter().chain(laid.valued(id).cloned()).collect(),
            };
            all.extend(from.into_iter().map(|from| Via { from, link: name.clone(), reverse: *reverse }));
        }
        Ok(all)
    }

    /// Whether the entity `id` is shown: by the answer, or beside it.
    fn is_shown(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid) -> Result<bool> {
        Ok(self.is_held(tx, id)? || self.is_beside(tx, laid, id, &mut HashSet::new())?)
    }

    /// Whether the entity `id`, which the answer does not hold, is shown
    /// beside it. `asked` are those that are being asked about already: one
    /// of them that leads back here is no reason to show it.
    ///
    /// One that was shown for another's sake is while something shown leads
    /// to it, and nobody may have been told since that nothing does. What a
    /// write touches is handed over whether the question comes to it or not,
    /// and is not remembered, nor yet when the server has just taken it. So
    /// both are asked here. Nor is each of those remembered that nobody here
    /// can place ([`Question::unplaced`]).
    fn is_beside(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid, asked: &mut HashSet<Eid>) -> Result<bool> {
        // More may be shown than is remembered, and this be one of those.
        if self.now.contains(id) || self.question.unsure {
            return Ok(true);
        }
        let heard = self.said().max(self.question.left_at(id));
        let is_touched = laid.touches(id) || tx.beside.saved_since(id, heard).is_some();
        let by_a_link = match self.question.shown.get(id).map(|shown| &shown.way) {
            Some(Way::Links(_)) => true,
            Some(Way::Itself(_)) => return Ok(true),
            None => false,
        };
        if !(is_touched || by_a_link || self.question.unplaced) || !asked.insert(id.clone()) {
            return Ok(false);
        }
        let Some(facts) = laid.state(tx, id)? else { return Ok(false) };
        if self.question.asks_for(id, &facts) && (is_touched || self.nobody_places(id, &facts)) {
            return Ok(true);
        }
        if !(is_touched || by_a_link) {
            return Ok(false);
        }
        for via in self.links_to(tx, laid, id, &facts)? {
            if self.leads(tx, laid, &via, id, asked)? {
                if by_a_link {
                    self.now.insert(id.clone());
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the entity may lie past the cut, for all that can be told
    /// here.
    fn nobody_places(&self, id: &Eid, facts: &[Fact]) -> bool {
        let cut = self.answer.as_ref().and_then(|answer| answer.cut.as_ref());
        cut.is_some_and(|cut| matches!(cut.hides(id, self.question.stands(id, facts)), Past::Unsaid))
    }

    /// Of those an entity was shown for the sake of, the ones that are shown
    /// still.
    fn still_shown(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, from: &[Via]) -> Result<Vec<Via>> {
        let mut still = Vec::new();
        for via in from {
            if self.is_shown(tx, laid, &via.from)? {
                still.push(via.clone());
            }
        }
        Ok(still)
    }
}

/// Whether `via` leads to `id` under the writes. The row it lies in may say so
/// no longer, or something else by a value that a write gave it.
fn still_links(tx: &mut Tx<'_>, laid: &mut Laid, via: &Via, id: &Eid) -> Result<bool> {
    if via.reverse || !laid.touches(&via.from) {
        return Ok(true);
    }
    let leads = |fact: &Fact| fact.attr == via.link && fact.value.to_eid() == *id;
    Ok(laid.state(tx, &via.from)?.is_some_and(|facts| facts.iter().any(leads)))
}

impl Tx<'_> {
    fn answer(&mut self, key: &str, question: &Question, stands: Stands) -> Result<Option<Answer>> {
        let held = "SELECT q_id, processed_tx_id, page_info, query, whole_tx_id FROM queries WHERE hash = ?1";
        let held = self.row(held, [key], |r| {
            let info = r.get_ref(2)?.as_str_or_null().unwrap_or_default();
            let asked = r.get_ref(3)?.as_str().unwrap_or_default();
            let cut = info.and_then(|info| Cut::of(info, asked, question.root(), question.order.as_ref()));
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?, cut, r.get::<_, Option<i64>>(4)?))
        })?;
        // Each word of the question's own is written with its number.
        let Some((q_id, held, cut, whole)) = held else { return Ok(None) };
        let said = stands.kept.and_then(|list| list.counted).or(held).unwrap_or(0);
        let under = |list: KeptList| list.whole.or(whole).or(held).unwrap_or(0);
        Ok(Some(Answer {
            members: Members::of(self, q_id)?,
            said,
            upto: stands.upto.unwrap_or(said),
            under: stands.kept.map(under).or(whole),
            is_heard: stands.upto.is_some(),
            cut,
        }))
    }

    /// Who judges a read of `scope`, for the question it names. It is given
    /// back once the read is over ([`Tx::judged`]).
    pub(super) fn judge(&mut self, scope: &Scope, asking: &Asking) -> Result<Judge> {
        let Some(asked) = &scope.asked else { return Ok(Judge::default()) };
        self.beside.reads += 1;
        // A read made once is judged by a question of its own.
        let known = (!asked.once).then(|| self.beside.take(&asked.key)).flatten();
        // A read of a part says nothing of what the question asks for. One
        // that nobody knows is as unknown after it.
        let key = (!asked.once && (known.is_some() || !asked.shown)).then(|| asked.key.clone());
        let mut question = known.unwrap_or_else(Question::new);
        if let Some(open) = self.beside.questions.get(&asked.key).filter(|_| asked.once) {
            // What was said of single entities, whoever reads for it.
            question.outside = open.outside.clone();
            let told = open.shown.iter().filter(|(_, shown)| shown.until.is_told());
            question.shown = told.map(|(id, shown)| (id.clone(), shown.clone())).collect();
        }
        if !asked.shown {
            question.is_read_by(scope, asked, asking);
        }
        question.read = self.beside.reads;
        let answer = match self.answer(&asked.key, &question, asking.stands) {
            Ok(answer) => answer,
            Err(error) => {
                if let Some(key) = &key {
                    self.beside.put(key, question);
                }
                return Err(error);
            }
        };
        let judged = Judged { key, from_shown: asked.shown, ..Judged::of(question, answer) };
        Ok(Judge { judged: Some(Box::new(judged)), others: Others::of(&asking.open) })
    }

    /// The read is over. One that failed may have forgotten what is shown.
    pub(super) fn judged(&mut self, judge: Judge, failed: bool) {
        let Some(judged) = judge.judged else { return };
        let Judged { key: Some(key), mut question, .. } = *judged else { return };
        question.unsure |= failed;
        self.beside.put(&key, question);
    }

    /// Who judges a read by ids for the questions `asked`, each with what is
    /// known of its answer ([`Asking::stands`]), when these are `open`. They
    /// are given back once the read is over ([`Tx::judged_by_id`]).
    pub(super) fn judges_by_id(&mut self, asked: &[(String, Stands)], open: &Arc<Vec<Open>>) -> JudgesById {
        let beside = &mut self.beside;
        beside.reads += 1;
        let judge = |(key, stands): &(String, Stands)| {
            let judged = beside.take(key).map(|question| Question { read: beside.reads, ..question });
            let judged = judged.map(|question| Judged::of(question, None));
            let (key, again) = (key.clone(), judged.is_none());
            JudgeById { key, judged, stands: *stands, is_read: false, left_out: Vec::new(), again }
        };
        JudgesById { judges: asked.iter().map(judge).collect(), others: Others::of(open) }
    }

    /// The read is over. What each question leaves out of it, by its place
    /// in what the read handed over; `None` when only a read of the
    /// question's scopes can tell.
    pub(super) fn judged_by_id(&mut self, judges: JudgesById, failed: bool) -> Vec<Option<Vec<usize>>> {
        let left_out = |JudgeById { key, judged, again, left_out, .. }: JudgeById| {
            if let Some(Judged { mut question, .. }) = judged {
                question.unsure |= failed;
                self.beside.put(&key, question);
            }
            (!again).then_some(left_out)
        };
        judges.judges.into_iter().map(left_out).collect()
    }

    // -----------------------------------------------------------------------
    // When the server says more
    // -----------------------------------------------------------------------

    /// The server's answer to the question `key` is another, by this `word`,
    /// and `stands` so. The store's copy of it is that one by now. Returns
    /// what a host that read for the question has to read again. `waiting` are
    /// the writes the server has not answered.
    pub(crate) fn answered(
        &mut self,
        key: &str,
        answered: &Answered<'_>,
        word: Word,
        stands: Stands,
        waiting: &Arc<Waiting>,
    ) -> Result<Told> {
        // One that left the answer is shown no more unless the device knows
        // better, whatever its row says,
        let left: Vec<Eid> = match answered {
            Answered::Changed(diff) => diff.removed.clone(),
            Answered::Over(held, whole) => {
                let now: HashSet<&Eid> = whole.upserted.iter().map(|(id, _)| id).collect();
                held.iter().filter(|id| !now.contains(id)).cloned().collect()
            }
            Answered::First(_) | Answered::Anew => Vec::new(),
        };
        let mut told = left.clone();
        // and one the answer names anew is, though its row may be as it was.
        match answered {
            Answered::Changed(diff) => told.extend(diff.entered().cloned()),
            Answered::Over(held, whole) => {
                told.extend(whole.upserted.iter().map(|(id, _)| id).filter(|id| !held.contains(*id)).cloned());
            }
            Answered::First(_) | Answered::Anew => {}
        }
        let Some(mut question) = self.beside.take(key) else { return Ok(Told::These(told)) };
        if let Answered::First(whole) = answered {
            // Until now all that was handed over is remembered. What else
            // the answer holds may lie here as it is, and be linked to only
            // from now on.
            let ids = whole.upserted.iter().map(|(id, _)| id);
            told.extend(ids.filter(|id| !question.shown.contains_key(id)).cloned());
        }
        let again = self.judge_again(key, &mut question, Again::By(word, &left), stands, waiting);
        question.unsure |= again.is_err();
        let any = matches!(answered, Answered::Anew) || std::mem::take(&mut question.unsure);
        self.beside.put(key, question);
        Ok(match again? {
            Told::These(more) if !any => {
                told.extend(more);
                Told::These(told)
            }
            _ => Told::Any,
        })
    }

    /// The answers to these questions stand, now as of this. Returns what is
    /// shown no more.
    pub(crate) fn went_on(&mut self, moved: &[(String, Stands)], waiting: &Arc<Waiting>) -> Result<Told> {
        let mut told = Vec::new();
        for (key, stands) in moved {
            if !self.beside.questions.get(key).is_some_and(|question| question.due.has_come(*stands)) {
                continue;
            }
            let Some(mut question) = self.beside.take(key) else { continue };
            let again = self.judge_again(key, &mut question, Again::Stands, *stands, waiting);
            question.unsure |= again.is_err();
            self.beside.put(key, question);
            match again? {
                Told::These(more) => told.extend(more),
                Told::Any => return Ok(Told::Any),
            }
        }
        Ok(Told::These(told))
    }

    /// Look again at what was handed over beside the answer to `question`,
    /// for this reason, and at what was shown for the sake of that. Returns
    /// what is to be read again.
    ///
    /// The others are not asked: that is for the read that comes of it, when
    /// all that the server said at once is taken in.
    fn judge_again(
        &mut self,
        key: &str,
        question: &mut Question,
        why: Again<'_>,
        stands: Stands,
        waiting: &Arc<Waiting>,
    ) -> Result<Told> {
        let mut answer = self.answer(key, question, stands)?;
        if let Some(answer) = &mut answer {
            answer.is_heard = true;
            if let Again::By(word @ (Word::First | Word::Next), left) = why {
                let is_behind = answer.said < question.left_out_to;
                if is_behind || word == Word::First {
                    // What another connection said has other numbers.
                    question.outside.values_mut().for_each(|left| *left = i64::MIN);
                }
                question.outside.extend(left.iter().map(|id| (id.clone(), answer.said)));
                if is_behind {
                    // The server is behind the one that answered before.
                    // Nobody knows what was left out by that one's word.
                    question.left_out_to = i64::MIN;
                    return Ok(Told::Any);
                }
            }
        }
        if question.unplaced && answer.as_ref().is_some_and(|answer| answer.cut.is_none()) {
            // What could lie past a cut has none to lie past.
            question.unplaced = false;
            return Ok(Told::Any);
        }
        if question.shown.is_empty() {
            question.due = Due::NEVER;
            return Ok(Told::These(Vec::new()));
        }
        let shown = std::mem::take(&mut question.shown);
        let taken = std::mem::replace(question, Question::new());
        let mut judged = Judged::of(taken, answer);
        judged.question.due = Due::NEVER;
        let is_due = |until: Until| match why {
            Again::By(Word::OfSome, _) => !until.is_told(),
            Again::By(..) => true,
            Again::Stands => until.has_come(stands),
        };
        let told = self.under(waiting, |tx, laid| {
            let (mut gone, mut led_to) = (Vec::new(), Vec::new());
            for (id, Shown { until, way }) in shown {
                match way {
                    Way::Links(from) => led_to.push((id, until, from)),
                    way if !is_due(until) => judged.question.keep(id, until, way),
                    way => {
                        if !judged.judge(tx, laid, &id, |_| way)? {
                            gone.push(id);
                        }
                    }
                }
            }
            // One that was shown for another's sake stays with that one, and
            // others with it.
            let mut before = usize::MAX;
            while led_to.len() < before {
                before = led_to.len();
                for (id, until, from) in std::mem::take(&mut led_to) {
                    let still = judged.still_shown(tx, laid, &from)?;
                    if still.is_empty() {
                        led_to.push((id, until, from));
                    } else if !is_due(until) {
                        judged.question.keep(id, until, Way::Links(still));
                    } else if !judged.judge(tx, laid, &id, |_| Way::Links(still))? {
                        gone.push(id);
                    }
                }
            }
            gone.extend(led_to.into_iter().map(|(id, ..)| id));
            Ok(gone)
        });
        *question = judged.question;
        told.map(Told::These)
    }
}

/// The judges of a read by ids, one for each question it is for.
pub(super) struct JudgesById {
    judges: Vec<JudgeById>,
    others: Others,
}

struct JudgeById {
    /// What the question is kept under.
    key: String,
    /// `None` for a question that no scope was read for, as far as is
    /// remembered here.
    judged: Option<Judged>,
    stands: Stands,
    /// Its answer is, with the first entity it speaks of.
    is_read: bool,
    left_out: Vec<usize>,
    /// Only a read of its scopes can tell what it shows.
    again: bool,
}

impl JudgesById {
    /// The attributes of an entity that tell whether a question shows it,
    /// beside the namespaces it is of.
    pub(super) fn tells(&self) -> Vec<String> {
        let mut tells = Vec::new();
        let questions = self.judges.iter().filter_map(|judge| Some(&judge.judged.as_ref()?.question));
        for Question { own, order, links, .. } in questions {
            for own in own {
                tells.extend(own.filter.iter().map(|(attr, _)| attr.clone()));
                own.page.iter().for_each(|page| page.referenced_attrs(&mut tells));
            }
            tells.extend(order.iter().map(|order| order.attr.clone()));
            tells.extend(links.iter().filter(|link| link.reverse).map(|link| link.name.to_string()));
        }
        tells
    }

    /// The read hands over the entity `id`, which holds `facts` under the
    /// writes, `at` this place. Notes which questions leave it out, for all
    /// that is said of it without the others ([`JudgesById::follow`]).
    pub(super) fn look(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        at: usize,
        id: &Eid,
        facts: &[Fact],
    ) -> Result<()> {
        let JudgesById { judges, others } = self;
        if judges.is_empty() {
            return Ok(());
        }
        let spaces = spaces_of(facts);
        for JudgeById { key, judged, stands, is_read, left_out, again } in judges {
            let Some(judged) = judged else { continue };
            match judged.question.speaks_of(&spaces) {
                None | Some(Spoken::Not) => continue,
                Some(Spoken::Perhaps) => {
                    *again = true;
                    continue;
                }
                Some(Spoken::Of) => {}
            }
            if !*is_read {
                judged.answer = tx.answer(key, &judged.question, *stands)?;
                *is_read = true;
            }
            if !judged.judge_by_id(tx, laid, id, facts, &spaces, others)? {
                left_out.push(at);
            }
        }
        Ok(())
    }

    /// The device holds nothing of `id`: no question shows it.
    pub(super) fn gone(&mut self, id: &Eid) {
        for judged in self.judges.iter_mut().filter_map(|judge| judge.judged.as_mut()) {
            judged.question.shown.remove(id);
            judged.lacks_no_more(id);
        }
    }

    /// The read hands over all of `entities`. One that was left out comes
    /// with whatever is shown and leads to it, and others come with it: in
    /// whatever order the host named them.
    pub(super) fn follow(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, entities: &[(Eid, Facts)]) -> Result<()> {
        for JudgeById { judged, left_out, .. } in &mut self.judges {
            if let Some(judged) = judged {
                judged.follow(tx, laid, entities, left_out)?;
            }
        }
        Ok(())
    }
}

/// How the store's copy of an answer is another.
pub(crate) enum Answered<'a> {
    /// The server's first, with these rows: until now every row was one it
    /// might hold.
    First(&'a CompactDiff),
    /// By this change of the one held.
    Changed(&'a CompactDiff),
    /// These rows, over one that was held by the names of these entities
    /// ([`super::older_answers`]).
    Over(&'a HashSet<Eid>, &'a CompactDiff),
    /// Written whole over one held, which nobody compared it with.
    Anew,
}

/// What the server said when it spoke of a question.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Word {
    /// All that the answer holds, for the first time over this connection.
    First,
    /// The same again, or what it holds from here on.
    Next,
    /// How single entities are in it. Of the others it said nothing.
    OfSome,
}

/// Why what was handed over beside an answer is looked at again.
#[derive(Clone, Copy)]
enum Again<'a> {
    /// The question has a word of its own. By one about the whole answer
    /// these left it.
    By(Word, &'a [Eid]),
    /// The answer stands until later.
    Stands,
}

/// What a host is told to read again.
#[derive(Debug, PartialEq)]
pub(crate) enum Told {
    These(Vec<Eid>),
    /// Everything it holds.
    Any,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entity(n: usize) -> Eid {
        Eid::of(&format!("note-{n}"))
    }

    #[test]
    fn what_was_saved_here_is_known_by_the_last_write_that_touched_it() {
        let mut beside = Beside::default();
        beside.are_saved(&[entity(1), entity(2)], 7);
        beside.are_saved(&[entity(2)], 9);
        // The disk can hear of an earlier write after a later one.
        beside.are_saved(&[entity(2)], 8);
        for (n, heard, taken) in [
            (1, 6, Some(7)),
            (1, 7, None),
            (2, 7, Some(9)),
            (2, 8, Some(9)),
            (2, 9, None),
            (3, i64::MIN, None),
        ] {
            assert_eq!(beside.saved_since(&entity(n), heard), taken, "note {n}, heard {heard}");
        }
    }

    #[test]
    fn of_very_many_that_were_saved_here_the_later_half_is_remembered() {
        let mut beside = Beside::default();
        for n in 0..SAVED {
            beside.are_saved(&[entity(n)], n as i64);
        }
        assert_eq!(beside.saved.len(), SAVED);
        beside.are_saved(&[entity(SAVED)], SAVED as i64);
        assert_eq!(beside.saved.len(), SAVED / 2);
        for (n, is_remembered) in [(0, false), (SAVED / 2, false), (SAVED / 2 + 1, true), (SAVED, true)] {
            assert_eq!(beside.saved_since(&entity(n), i64::MIN).is_some(), is_remembered, "note {n}");
        }
    }
}
