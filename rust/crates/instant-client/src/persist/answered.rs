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
//!   2  a write the server has not answered touches it
//!   3  it changed after the answer was made     its number > the answer's
//!   4  the answer was cut, and it lies past the cut
//! ```
//!
//! and any is while the server has never answered the question. The clock is
//! the server's own: an answer holds every transaction up to a number, and an
//! entity's row has the number of the answer, or of the write the server
//! took, that last changed it. An answer that an older client kept, and the
//! rows it held, have numbers from before the server's first
//! ([`super::older_answers`]).
//!
//! Where an entity lies is told as the server tells it: by the value the
//! question orders by, or by when the server made the entity, and of two at
//! one place by their ids ([`Cut`]). One that only the host can place, by a
//! text say, may lie past the cut and is handed over. One that nobody was
//! told the making of has no place in a list by that, and 4 lets none in.
//!
//! An entity across a link is held to the same, and handed over besides when
//! the answer says nothing of its link:
//!
//! ```text
//!   5  the entity it was found from is not in the answer
//!   6  the link lies in that entity's row, and is newer than the answer: a
//!      write the server has not answered made it, or 3 is so of that row
//! ```
//!
//! A change to a row lets in what it links to from then on, and nothing else
//! the row linked to all along. Of a row that is only known to be newer
//! nobody can say which of its links are, and all are let in: until the
//! answer has gone as far, which is a moment.
//!
//! What came by 2 to 6 may have to go when the server says more, and no row
//! of it changes then. So the store remembers what it handed over beside an
//! answer, and why ([`Beside`]), looks at it again when the answer changes
//! or its number moves, and tells the host which entities to read again.
//! What a read made once was handed is remembered for nobody
//! ([`Scope::once`](super::device::Scope::once)).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::compact::{CompactDiff, Eid, SVal};
use instant_core::paging::{Cursor, PageInfo};
use rusqlite::params;

use super::device::{key_of, namespace_of, Asked, Fact, Facts};
use super::laid::{Laid, Waiting};
use super::page::{place, place_of, Order, Place};
use super::peer::Pieces;
use super::{Result, Tx};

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

/// What the client knows of the question a read is for, and the store does
/// not.
#[derive(Clone, Debug, Default)]
pub(crate) struct Asking {
    /// The number the server's last answer is known to hold everything up
    /// to. It moves without the answer's changing, and is then not written.
    pub upto: Option<i64>,
    /// The namespaces the question reaches. `None` when a link leads to one
    /// that is not known.
    pub spaces: Option<HashMap<Arc<str>, Spoken>>,
    /// The links it reaches them by, but for those it only filters by.
    pub links: Vec<Link>,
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
    /// Across a link from these, each with whether the link lies in that
    /// one's row. Empty when nobody knows from where.
    Links(Vec<(Eid, bool)>),
}

/// An entity handed over that the answer does not hold.
#[derive(Clone, Debug, PartialEq)]
struct Shown {
    /// It may be shown until the answer holds everything up to this number.
    /// `i64::MAX`: until the answer itself is another.
    until: i64,
    way: Way,
}

/// A question reads were for.
struct Question {
    /// The namespace it asks for, and in what order, as the last read said.
    /// One that said none may be in the order the server made the rows in.
    root: String,
    order: Option<Order>,
    spaces: Option<HashMap<Arc<str>, Spoken>>,
    links: Vec<Link>,
    shown: HashMap<Eid, Shown>,
    /// No entity of `shown` has to go while the answer's number is below
    /// this. It may be too low, which costs a look.
    least: i64,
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
            root: String::new(),
            order: None,
            spaces: None,
            links: Vec::new(),
            shown: HashMap::new(),
            least: i64::MAX,
            unplaced: false,
            unsure: false,
            read: 0,
        }
    }

    /// Where an entity that holds `facts` stands among those the question
    /// asks for by itself: in the order a host stated for it, or else in the
    /// order the server made them in. The answer says whether that is the
    /// question's ([`Cut::of`]).
    fn stands(&self, id: &Eid, facts: &[Fact]) -> Way {
        Way::Itself(match &self.order {
            Some(order) => place(order, id, facts),
            None => made(&self.root, facts),
        })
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
    reads: u64,
}

impl Beside {
    /// For each question of which something was handed over beside its
    /// answer: the lowest number at which that may have to go.
    pub(crate) fn due(&self) -> HashMap<String, i64> {
        let due = self.questions.iter().filter(|(_, question)| question.least < i64::MAX);
        due.map(|(key, question)| (key.clone(), question.least)).collect()
    }

    /// What a transaction did is undone: what was forgotten in it may still
    /// be shown.
    pub(super) fn undone(&mut self) {
        for question in self.questions.values_mut() {
            question.unsure = true;
        }
    }

    fn take(&mut self, key: &str) -> Option<Question> {
        self.questions.remove(key)
    }

    fn put(&mut self, key: &str, question: Question) {
        self.questions.insert(key.to_string(), question);
        if self.questions.values().map(|question| question.shown.len()).sum::<usize>() > REMEMBERED {
            for question in self.questions.values_mut().filter(|question| !question.shown.is_empty()) {
                question.shown = HashMap::new();
                question.least = i64::MAX;
                question.unsure = true;
            }
        }
        if self.questions.len() > QUESTIONS {
            let mut idle: Vec<(u64, String)> = self
                .questions
                .iter()
                .filter(|(_, question)| question.shown.is_empty() && !question.unplaced && !question.unsure)
                .map(|(key, question)| (question.read, key.clone()))
                .collect();
            idle.sort_unstable();
            for (_, key) in idle.into_iter().take(QUESTIONS / 2) {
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
    q_id: i64,
    /// It holds every transaction up to this number.
    upto: i64,
    cut: Option<Cut>,
    /// What a trusted peer added to it since.
    pieces: Pieces,
    /// The entities it holds, once enough of them were asked for.
    ids: Option<HashSet<Eid>>,
    asked: u32,
}

impl Answer {
    fn holds(&mut self, tx: &Tx<'_>, id: &Eid) -> Result<bool> {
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

    /// Whether an entity the answer does not hold, and no write touches, may
    /// be shown, and until when.
    fn allows(&mut self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid, way: &Way) -> Result<Allowed> {
        let mut until = tx.device_number(id)?;
        match way {
            Way::Itself(place) => match self.cut.as_ref().map_or(Past::No, |cut| cut.hides(id, *place)) {
                Past::Yes => return Ok(Allowed::Until(i64::MAX)),
                Past::Unsaid => return Ok(Allowed::WhileCut),
                Past::No => {}
            },
            Way::Links(from) => {
                for (parent, holds_the_link) in from {
                    if !self.holds(tx, parent)? {
                        return Ok(Allowed::Until(i64::MAX));
                    }
                    if *holds_the_link {
                        until = until.max(tx.device_number(parent)?);
                        if laid.gives(parent, id) {
                            until = until.max(self.upto.saturating_add(1));
                        }
                    }
                }
            }
        }
        Ok(if until > self.upto { Allowed::Until(until) } else { Allowed::No })
    }
}

enum Allowed {
    /// The answer holds it, or a write of this device's does: whoever
    /// changes that names it.
    Known,
    Until(i64),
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
pub(super) struct Judge(Option<Box<Judged>>);

struct Judged {
    /// What reads for the question are remembered under. `None` when this one
    /// is not.
    key: Option<String>,
    question: Question,
    /// `None` while the server has never answered.
    answer: Option<Answer>,
    /// What this read handed over that another link might not have let in: one
    /// it comes to twice is there for every place, and not judged again.
    now: HashSet<Eid>,
}

impl Judge {
    /// Whether the read is for a question.
    pub(super) fn judges(&self) -> bool {
        self.0.is_some()
    }

    /// Whether the read hands over the entity `id`, which holds `facts`
    /// under the writes and is one the question asks for by itself.
    pub(super) fn lets_in(&mut self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid, facts: &[Fact]) -> Result<bool> {
        let Some(judged) = &mut self.0 else { return Ok(true) };
        judged.judge(tx, laid, id, |question| question.stands(id, facts))
    }

    /// The same of one found across a link from `parents`.
    pub(super) fn lets_across(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        parents: impl FnOnce() -> Vec<(Eid, bool)>,
    ) -> Result<bool> {
        let Some(judged) = &mut self.0 else { return Ok(true) };
        judged.judge(tx, laid, id, |_| Way::Links(parents()))
    }
}

impl Judged {
    fn judge(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        way: impl FnOnce(&Question) -> Way,
    ) -> Result<bool> {
        if self.now.contains(id) {
            return Ok(true);
        }
        let held = match &mut self.answer {
            Some(answer) => answer.holds(tx, id)?,
            None => false,
        };
        if held || laid.touches(id) {
            return Ok(self.remember(id, Allowed::Known, None));
        }
        let way = way(&self.question);
        let allowed = match &mut self.answer {
            Some(answer) => answer.allows(tx, laid, id, &way)?,
            None => Allowed::Until(i64::MAX),
        };
        Ok(self.remember(id, allowed, Some(way)))
    }

    /// Whether the entity is handed over, and remember why when the answer
    /// may change that.
    fn remember(&mut self, id: &Eid, allowed: Allowed, way: Option<Way>) -> bool {
        let question = &mut self.question;
        if let (Allowed::Until(until), Some(way)) = (&allowed, way) {
            question.least = question.least.min(*until);
            question.shown.insert(id.clone(), Shown { until: *until, way });
            self.now.insert(id.clone());
            return true;
        }
        if !question.shown.is_empty() {
            question.shown.remove(id);
        }
        match allowed {
            Allowed::Known | Allowed::Until(_) => true,
            Allowed::WhileCut => {
                question.unplaced = true;
                self.now.insert(id.clone());
                true
            }
            Allowed::No => false,
        }
    }

    /// The same of an entity read by its id, whose facts are of `spaces`, by
    /// itself and by what a read of the question found it from.
    fn judge_by_id(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &Laid,
        id: &Eid,
        facts: &[Fact],
        spaces: &[&str],
    ) -> Result<bool> {
        // How it was come to is what a read of the question said last. That
        // way may be gone, and the entity stand there by itself.
        let before = match self.question.shown.get(id) {
            Some(Shown { way: Way::Links(from), .. }) if !from.is_empty() => Some(Way::Links(from.clone())),
            _ => None,
        };
        let itself = spaces.contains(&&*self.question.root).then(|| self.question.stands(id, facts));
        let ways = match before {
            Some(links) => [Some(links), itself],
            None => [itself.or(Some(Way::Links(Vec::new()))), None],
        };
        for way in ways.into_iter().flatten() {
            if self.judge(tx, laid, id, |_| way)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The same of one that is not let in so, by what leads to it now.
    fn judge_by_links(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, id: &Eid, facts: &[Fact]) -> Result<bool> {
        let from = self.newly_from(tx, laid, id, facts, &spaces_of(facts))?;
        Ok(!from.is_empty() && self.judge(tx, laid, id, |_| Way::Links(from))?)
    }

    /// Where a link that is newer than the answer leads to `id` from, across
    /// what the question asks for: what a read of its scopes would find.
    fn newly_from(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &mut Laid,
        id: &Eid,
        facts: &[Fact],
        spaces: &[&str],
    ) -> Result<Vec<(Eid, bool)>> {
        let Judged { question: Question { links, shown, .. }, answer: Some(answer), .. } = self else {
            return Ok(Vec::new());
        };
        let mut from = Vec::new();
        for link in links.iter().filter(|link| spaces.contains(&&*link.to)) {
            if link.reverse {
                let parents = facts.iter().filter(|fact| fact.attr == link.name).map(|fact| fact.value.to_eid());
                from.extend(parents.filter(|parent| shown.contains_key(parent)).map(|parent| (parent, false)));
                continue;
            }
            let mut holders = tx.device_linking(&link.name, id)?;
            holders.extend(laid.valued(id).cloned());
            for holder in holders {
                let is_newer = laid.gives(&holder, id)
                    || shown.contains_key(&holder)
                    || answer.holds(tx, &holder)? && tx.device_number(&holder)? > answer.upto;
                if !is_newer || from.iter().any(|(other, _)| *other == holder) {
                    continue;
                }
                // Under the writes it may link there no longer, or by
                // something else.
                let leads = |fact: &Fact| fact.attr == link.name && fact.value.to_eid() == *id;
                let stands = !laid.touches(&holder)
                    || laid.state(tx, &holder)?.is_some_and(|facts| facts.iter().any(leads));
                if stands {
                    from.push((holder, true));
                }
            }
        }
        Ok(from)
    }
}

impl Tx<'_> {
    fn answer(&mut self, key: &str, question: &Question, upto: Option<i64>) -> Result<Option<Answer>> {
        let held = "SELECT q_id, processed_tx_id, page_info, query FROM queries WHERE hash = ?1";
        let held = self.row(held, [key], |r| {
            let info = r.get_ref(2)?.as_str_or_null().unwrap_or_default();
            let asked = r.get_ref(3)?.as_str().unwrap_or_default();
            let cut = info.and_then(|info| Cut::of(info, asked, &question.root, question.order.as_ref()));
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?, cut))
        })?;
        let Some((q_id, kept, cut)) = held else { return Ok(None) };
        let kept = kept.unwrap_or(0);
        Ok(Some(Answer {
            q_id,
            upto: upto.map_or(kept, |upto| kept.max(upto)),
            cut,
            pieces: self.peer_segments_of(q_id)?,
            ids: None,
            asked: 0,
        }))
    }

    /// Who judges a read of the namespace `root` for the question `asked`.
    /// It is given back once the read is over ([`Tx::judged`]).
    pub(super) fn judge(&mut self, root: &str, asked: Option<&Asked>, asking: &Asking) -> Result<Judge> {
        let Some(asked) = asked else { return Ok(Judge::default()) };
        self.beside.reads += 1;
        // A read made once is judged by a question of its own.
        let key = (!asked.once).then(|| asked.key.clone());
        let known = key.as_ref().and_then(|key| self.beside.take(key));
        let mut question = known.unwrap_or_else(Question::new);
        question.root = root.to_string();
        question.order = asked.order.clone();
        question.spaces = asking.spaces.clone();
        question.links = asking.links.clone();
        question.read = self.beside.reads;
        let answer = match self.answer(&asked.key, &question, asking.upto) {
            Ok(answer) => answer,
            Err(error) => {
                if let Some(key) = &key {
                    self.beside.put(key, question);
                }
                return Err(error);
            }
        };
        Ok(Judge(Some(Box::new(Judged { key, question, answer, now: HashSet::new() }))))
    }

    /// The read is over. One that failed may have forgotten what is shown.
    pub(super) fn judged(&mut self, judge: Judge, failed: bool) {
        let Some(judged) = judge.0 else { return };
        let Judged { key: Some(key), mut question, .. } = *judged else { return };
        question.unsure |= failed;
        self.beside.put(&key, question);
    }

    /// Who judges a read by ids for the questions `asked`, each with the
    /// number its answer is known to hold everything up to. They are given
    /// back once the read is over ([`Tx::judged_by_id`]).
    pub(super) fn judges_by_id(&mut self, asked: &[(String, Option<i64>)]) -> JudgesById {
        let beside = &mut self.beside;
        beside.reads += 1;
        let judge = |(key, upto): &(String, Option<i64>)| {
            let judged = beside.take(key).map(|question| Judged {
                key: Some(key.clone()),
                question: Question { read: beside.reads, ..question },
                answer: None,
                now: HashSet::new(),
            });
            let (key, again) = (key.clone(), judged.is_none());
            JudgeById { key, judged, upto: *upto, is_read: false, left_out: Vec::new(), again }
        };
        JudgesById(asked.iter().map(judge).collect())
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
        judges.0.into_iter().map(left_out).collect()
    }

    // -----------------------------------------------------------------------
    // When the server says more
    // -----------------------------------------------------------------------

    /// The server's answer to the question `key` is another, and so is the
    /// store's copy of it: what a host that read for the question has to
    /// read again. `waiting` are the writes the server has not answered.
    pub(crate) fn answered(&mut self, key: &str, answered: &Answered<'_>, waiting: &Arc<Waiting>) -> Result<Told> {
        let mut told = Vec::new();
        match answered {
            // One that left the answer is shown no more unless the device
            // knows better, whatever its row says, and one the answer names
            // anew is, though its row may be as it was.
            Answered::Changed(diff) => {
                told.extend(diff.removed.iter().cloned());
                told.extend(diff.entered().cloned());
            }
            Answered::Over(held, whole) => {
                let now: HashSet<&Eid> = whole.upserted.iter().map(|(id, _)| id).collect();
                told.extend(held.iter().filter(|id| !now.contains(id)).cloned());
                told.extend(now.into_iter().filter(|id| !held.contains(*id)).cloned());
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
        let again = self.judge_again(key, &mut question, None, waiting);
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

    /// The answers to these questions stand, and now hold everything up to
    /// these numbers. Returns what is shown no more.
    pub(crate) fn went_on(&mut self, moved: &[(String, i64)], waiting: &Arc<Waiting>) -> Result<Told> {
        let mut told = Vec::new();
        for (key, upto) in moved {
            if self.beside.questions.get(key).is_none_or(|question| question.least > *upto) {
                continue;
            }
            let Some(mut question) = self.beside.take(key) else { continue };
            let again = self.judge_again(key, &mut question, Some(*upto), waiting);
            question.unsure |= again.is_err();
            self.beside.put(key, question);
            match again? {
                Told::These(more) => told.extend(more),
                Told::Any => return Ok(Told::Any),
            }
        }
        Ok(Told::These(told))
    }

    /// Look again at what was handed over beside the answer to `question`:
    /// at all of it, or, when the answer stands and only its number moved to
    /// `upto`, at what may have been shown until then.
    fn judge_again(
        &mut self,
        key: &str,
        question: &mut Question,
        upto: Option<i64>,
        waiting: &Arc<Waiting>,
    ) -> Result<Told> {
        let answer = self.answer(key, question, upto)?;
        if question.unplaced && answer.as_ref().is_some_and(|answer| answer.cut.is_none()) {
            // What could lie past a cut has none to lie past.
            question.unplaced = false;
            return Ok(Told::Any);
        }
        if question.shown.is_empty() {
            question.least = i64::MAX;
            return Ok(Told::These(Vec::new()));
        }
        let shown = std::mem::take(&mut question.shown);
        let taken = std::mem::replace(question, Question::new());
        let mut judged = Judged { key: None, question: taken, answer, now: HashSet::new() };
        judged.question.least = i64::MAX;
        let told = self.under(waiting, |tx, laid| {
            let mut gone = Vec::new();
            for (id, Shown { until, way }) in shown {
                if upto.is_some_and(|upto| until > upto) {
                    judged.question.least = judged.question.least.min(until);
                    judged.question.shown.insert(id, Shown { until, way });
                } else if !judged.judge(tx, laid, &id, |_| way)? {
                    gone.push(id);
                }
            }
            Ok(gone)
        });
        *question = judged.question;
        told.map(Told::These)
    }
}

/// The judges of a read by ids, one for each question it is for.
pub(super) struct JudgesById(Vec<JudgeById>);

struct JudgeById {
    /// What the question is kept under.
    key: String,
    /// `None` for a question that no scope was read for, as far as is
    /// remembered here.
    judged: Option<Judged>,
    upto: Option<i64>,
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
        let questions = self.0.iter().filter_map(|judge| Some(&judge.judged.as_ref()?.question));
        questions
            .flat_map(|question| {
                let order = question.order.iter().map(|order| order.attr.clone());
                let links = question.links.iter().filter(|link| link.reverse).map(|link| link.name.to_string());
                order.chain(links)
            })
            .collect()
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
        if self.0.is_empty() {
            return Ok(());
        }
        let spaces = spaces_of(facts);
        for JudgeById { key, judged, upto, is_read, left_out, again } in &mut self.0 {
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
                judged.answer = tx.answer(key, &judged.question, *upto)?;
                *is_read = true;
            }
            if !judged.judge_by_id(tx, laid, id, facts, &spaces)? {
                left_out.push(at);
            }
        }
        Ok(())
    }

    /// The read hands over all of `entities`. One that was left out comes
    /// with whatever is shown and leads to it, and others come with it: in
    /// whatever order the host named them.
    pub(super) fn follow(&mut self, tx: &mut Tx<'_>, laid: &mut Laid, entities: &[(Eid, Facts)]) -> Result<()> {
        for JudgeById { judged, left_out, .. } in &mut self.0 {
            let Some(judged) = judged else { continue };
            let mut before = usize::MAX;
            while !left_out.is_empty() && left_out.len() < before {
                before = left_out.len();
                for at in std::mem::take(left_out) {
                    let (id, facts) = &entities[at];
                    if !judged.judge_by_links(tx, laid, id, facts)? {
                        left_out.push(at);
                    }
                }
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

/// What a host is told to read again.
#[derive(Debug, PartialEq)]
pub(crate) enum Told {
    These(Vec<Eid>),
    /// Everything it holds.
    Any,
}
