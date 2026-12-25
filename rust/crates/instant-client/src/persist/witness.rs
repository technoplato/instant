//! What another open question tells of an entity that an answer lacks.
//!
//! The server tells a question nothing of an entity that comes to meet one of
//! its later conditions ([`super`]). But it tells each change of an entity
//! that an answer holds. So where the answer to another open question holds
//! the entity, and says of it all that decides here, the entity is as that
//! one says. When it meets the conditions so, it is shown.
//!
//! ```text
//!   my notes that say "now"    told that note 2 says something else    1  3
//!     another device has note 2 say "now" again              told to nobody
//!   every note                 asked for, and answered now          1  2  3
//! ```
//!
//! Such a question is a witness for as long as it is open. It says how its
//! entities are as of
//!
//! ```text
//!   now                           the server tells it their changes
//!   its last count                its host keeps it ([`Stands::kept`])
//!   the last frame it heard       its connection ended
//!   the number on disk            nobody said anything since it was opened
//! ```
//!
//! It is believed when that is no older than the last word of the question's
//! own. Of two that have the same number nobody can say which one knows more:
//! the server reads the number before it works an answer out, and it works a
//! frame's answers out one after another. Then the entity is shown, for one
//! too many is the smaller fault. But a word by which the entity left comes
//! before one of the same number about a whole answer: a list that is counted
//! may have yet to hear of what that said.
//!
//! What a witness told stands until the question's own next word
//! ([`Until::Told`]), also when the witness closes or lets go of the entity.
//!
//! No fact of the entity need change by any of this. So the store remembers
//! which entities a question leaves out though they look like its own
//! ([`Question::outside`]), and names them when another one says something.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use instant_core::attrs::AttrsStore;
use instant_core::compact::Eid;

use super::{Again, Beside, Judged, Members, Question, Stands, Told, Until, Word};
use crate::persist::deciding::Decides;
use crate::persist::device::{Coverage, Removed};
use crate::persist::laid::{Laid, Waiting};
use crate::persist::{Result, Tx};

/// A question that is open and has an answer, as of when a read was sent.
#[derive(Clone, Debug)]
pub(crate) struct Open {
    /// What it is kept under.
    pub key: Arc<str>,
    /// What its answer says of an entity in it.
    pub says: Arc<Coverage>,
    pub stands: Stands,
    /// The server tells it each change of its answer.
    pub is_told_on: bool,
}

/// What there is to report of the answers to some questions.
#[derive(Debug)]
pub(crate) enum Report {
    /// They are others now, or stand until later.
    OfAll,
    /// How single entities are in the one answer it is about.
    OfSome(OfSome),
    /// Its question was opened, and this is the answer as the disk has it.
    /// Nobody told that question what the others said before.
    Opened,
}

/// The server said how single entities are in the answer to a question.
#[derive(Debug)]
pub(crate) struct OfSome {
    /// As of this transaction. `None` when it did not say.
    pub upto: Option<i64>,
    /// The answer holds these,
    pub joined: Vec<Eid>,
    /// and lacks these, each as of its own transaction: some may have been
    /// named no more before the answer to these came.
    pub left: Vec<Removed>,
}

/// What decides about the questions that leave out an entity another one can
/// tell of.
#[derive(Debug, Default)]
pub(crate) struct Contested(Vec<Arc<Decides>>);

impl Contested {
    /// Whether an answer that `says` so much can tell one of them.
    pub(crate) fn hears(&self, says: &Coverage) -> bool {
        self.0.iter().any(|decides| decides.is_told_by(says))
    }
}

impl Beside {
    pub(crate) fn contested(&self) -> Contested {
        let contested = self.questions.values().filter(|question| question.is_contested());
        let mut by: Vec<Arc<Decides>> = Vec::new();
        for (_, decides) in contested.flat_map(|question| &question.decides) {
            if !by.contains(&decides.itself) {
                by.push(decides.itself.clone());
            }
        }
        Contested(by)
    }

    /// How many words about single entities are remembered.
    #[cfg(test)]
    pub(crate) fn words_of_one(&self) -> usize {
        self.joined.values().map(HashMap::len).sum()
    }
}

/// The open questions, as far as a read has asked them.
#[derive(Default)]
pub(super) struct Others {
    open: Arc<Vec<Open>>,
    /// The answers of those that were asked, by their places there. `None`
    /// for one that the store has no answer of.
    answers: HashMap<usize, Option<Other>>,
}

/// The answer to another question.
struct Other {
    /// It says how each of its entities is as of this transaction.
    upto: i64,
    members: Members,
}

impl Others {
    pub(super) fn of(open: &Arc<Vec<Open>>) -> Others {
        Others { open: open.clone(), answers: HashMap::new() }
    }

    /// The places of those whose answers tell all that `decides`. The
    /// question itself may be among them: whatever they are asked about, its
    /// answer lacks.
    fn who_tell(&self, decides: &Decides) -> Arc<[usize]> {
        let tell = self.open.iter().enumerate().filter(|(_, open)| decides.is_told_by(&open.says));
        tell.map(|(at, _)| at).collect()
    }

    /// As of when the answer at this place says how the entity is. `None` when
    /// it does not hold it.
    fn say(&mut self, tx: &Tx<'_>, at: usize, id: &Eid) -> Result<Option<i64>> {
        let other = match self.answers.entry(at) {
            Entry::Occupied(other) => other.into_mut(),
            Entry::Vacant(place) => place.insert(Other::of(tx, &self.open[at])?),
        };
        match other {
            Some(Other { upto, members }) => Ok(members.include(tx, id)?.then_some(*upto)),
            None => Ok(None),
        }
    }
}

impl Other {
    fn of(tx: &Tx<'_>, open: &Open) -> Result<Option<Other>> {
        let held = "SELECT q_id, processed_tx_id FROM queries WHERE hash = ?1";
        let held = tx.row(held, [&*open.key], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?)))?;
        let Some((q_id, said)) = held else { return Ok(None) };
        let upto = match open.stands {
            Stands { upto: Some(_), .. } if open.is_told_on => Some(i64::MAX),
            stands => stands.of_each().or(said),
        };
        let Some(upto) = upto else { return Ok(None) };
        Ok(Some(Other { upto, members: Members::of(tx, q_id)? }))
    }
}

impl Question {
    /// Whether it leaves out an entity that another one can tell of. While
    /// nobody asked what decides about it, its host has yet to read what left
    /// it, and asks the others then.
    fn is_contested(&self) -> bool {
        !self.outside.is_empty() && self.can_be_told()
    }

    fn can_be_told(&self) -> bool {
        self.decides.as_ref().is_some_and(|(_, decides)| decides.itself.can_be_told())
    }

    /// Whether one of the others at the places `spoke` can tell it of an
    /// entity, by these attributes.
    fn may_hear(&self, spoke: &[usize], others: &Others, attrs: Option<&AttrsStore>) -> bool {
        match &self.decides {
            Some((by, decides)) if attrs.is_some_and(|attrs| Arc::ptr_eq(by, &attrs.attrs)) => {
                spoke.iter().any(|at| decides.itself.is_told_by(&others.open[*at].says))
            }
            _ => true,
        }
    }
}

impl Judged {
    /// Whether one of the others tells of the entity, which looks like one of
    /// the question's own and which its answer leaves out.
    pub(super) fn is_told_by(&mut self, tx: &mut Tx<'_>, laid: &Laid, id: &Eid, others: &mut Others) -> Result<bool> {
        let who_tell = self.who_tell(tx, laid, others)?;
        let said = self.said();
        let left = self.question.outside.get(id).copied().unwrap_or(i64::MIN);
        for at in who_tell.iter().copied() {
            let Some(upto) = others.say(tx, at, id)? else { continue };
            let of_it = tx.beside.joined.get(&others.open[at].key).and_then(|joined| joined.get(id));
            let of_it = of_it.copied().unwrap_or(i64::MIN);
            if (upto >= said && upto > left) || of_it >= said.max(left) {
                return Ok(true);
            }
            // It would be believed, were the question's own word an older one.
            let newest = upto.max(of_it).saturating_add(1);
            self.question.leaves_out(newest);
        }
        if self.question.can_be_told() {
            self.question.outside.entry(id.clone()).or_insert(i64::MIN);
        }
        Ok(false)
    }

    /// The entity does not look like one of the question's own, or not any
    /// more. A word by which it left, and that is newer than the last one
    /// about the whole answer, is remembered all the same.
    pub(super) fn lacks_no_more(&mut self, id: &Eid) {
        let said = self.said();
        if self.question.outside.get(id).is_some_and(|left| *left <= said) {
            self.question.outside.remove(id);
        }
    }

    /// The places of the others that can tell of the question's entities.
    fn who_tell(&mut self, tx: &mut Tx<'_>, laid: &Laid, others: &Others) -> Result<Arc<[usize]>> {
        if let Some(who_tell) = &self.who_tell {
            return Ok(who_tell.clone());
        }
        let who_tell = match &self.answer {
            Some(answer) => others.who_tell(&self.question.decides(tx, laid.attrs(), answer.members.q_id)?.itself),
            None => Arc::default(),
        };
        self.who_tell = Some(who_tell.clone());
        Ok(who_tell)
    }

    /// Of the entities that the question leaves out, those that it shows now
    /// that the others at the places `spoke` said something.
    fn shown_by_others(
        &mut self,
        tx: &mut Tx<'_>,
        laid: &mut Laid,
        spoke: &[usize],
        others: &mut Others,
    ) -> Result<Vec<Eid>> {
        self.looks_back(tx, laid)?;
        let who_tell = self.who_tell(tx, laid, others)?;
        let spoke: Vec<usize> = spoke.iter().copied().filter(|at| who_tell.contains(at)).collect();
        let mut shown = Vec::new();
        if spoke.is_empty() {
            return Ok(shown);
        }
        let is_left_out = |id: &&Eid| !self.question.shown.contains_key(*id);
        let left_out: Vec<Eid> = self.question.outside.keys().filter(is_left_out).cloned().collect();
        for id in left_out {
            let mut is_theirs = false;
            for at in &spoke {
                is_theirs = is_theirs || others.say(tx, *at, &id)?.is_some();
            }
            if !is_theirs {
                continue;
            }
            match laid.state(tx, &id)? {
                Some(facts) if self.judge_itself(tx, laid, &id, &facts, others)? => shown.push(id),
                Some(_) => {}
                None => self.lacks_no_more(&id),
            }
        }
        Ok(shown)
    }

    /// The question's own last word is later than those by which some entities
    /// left. They are like all else that its answer lacks from here on.
    fn looks_back(&mut self, tx: &mut Tx<'_>, laid: &mut Laid) -> Result<()> {
        let said = self.said();
        let past = self.question.outside.iter().filter(|(_, left)| **left > i64::MIN && **left < said);
        let past: Vec<Eid> = past.map(|(id, _)| id.clone()).collect();
        for id in past {
            match laid.state(tx, &id)? {
                Some(facts) if self.question.may_hold(&id, &facts) => {
                    self.question.outside.insert(id, i64::MIN);
                }
                _ => {
                    self.question.outside.remove(&id);
                }
            }
        }
        Ok(())
    }
}

impl Tx<'_> {
    /// There is a `report` of the answers to the questions `spoke`. The store
    /// has it by now, and these are `open`. Returns what a host has to read
    /// again for it, beside what [`Tx::answered`] and [`Tx::went_on`] told.
    pub(crate) fn others_spoke(
        &mut self,
        spoke: &[String],
        report: &Report,
        open: &Arc<Vec<Open>>,
        waiting: &Arc<Waiting>,
    ) -> Result<Told> {
        // What was said of single entities counts until a later word about the
        // whole answer.
        self.beside.joined.retain(|key, joined| {
            let its = open.iter().find(|open| open.key == *key).filter(|open| !open.is_told_on);
            let said = its.map(|open| open.stands.of_each().unwrap_or(i64::MIN));
            joined.retain(|_, upto| said.is_some_and(|said| *upto >= said));
            !joined.is_empty()
        });
        let mut told = Vec::new();
        if let (Report::OfSome(of_some), [key]) = (report, spoke) {
            let stands = open.iter().find(|open| *open.key == **key).map(|open| open.stands).unwrap_or_default();
            match self.heard_of_some(key, of_some, stands, waiting)? {
                Told::These(ids) => told = ids,
                Told::Any => return Ok(Told::Any),
            }
        }
        if self.beside.questions.values().any(Question::is_contested) {
            told.extend(self.others_hear(spoke, matches!(report, Report::Opened), open, waiting)?);
        }
        Ok(Told::These(told))
    }

    /// The entities that a question shows from here on, for what the ones that
    /// `spoke` say of them. One that was just opened hears of all others.
    fn others_hear(
        &mut self,
        spoke: &[String],
        is_opened: bool,
        open: &Arc<Vec<Open>>,
        waiting: &Arc<Waiting>,
    ) -> Result<Vec<Eid>> {
        let spoke: HashSet<&str> = spoke.iter().map(String::as_str).collect();
        let every: Vec<usize> = (0..open.len()).collect();
        let spoke: Vec<usize> = every.iter().copied().filter(|at| spoke.contains(&*open[*at].key)).collect();
        let mut others = Others::of(open);
        self.under(waiting, |tx, laid| {
            let mut shown = Vec::new();
            for (at, Open { key, stands, .. }) in open.iter().enumerate() {
                let hears = |question: &Question| {
                    question.is_contested() && (spoke.contains(&at) || question.may_hear(&spoke, &others, laid.attrs()))
                };
                if !tx.beside.questions.get(&**key).is_some_and(hears) {
                    continue;
                }
                let Some(question) = tx.beside.take(key) else { continue };
                let answer = tx.answer(key, &question, *stands);
                let mut judged = Judged::of(question, None);
                let now = answer.and_then(|answer| {
                    judged.answer = answer;
                    let spoke = if is_opened && spoke.contains(&at) { &every } else { &spoke };
                    judged.shown_by_others(tx, laid, spoke, &mut others)
                });
                judged.question.unsure |= now.is_err();
                tx.beside.put(key, judged.question);
                shown.extend(now?);
            }
            Ok(shown)
        })
    }

    /// The server said of single entities how they are in the answer to the
    /// question `key`, which `stands` so. That is newer than what others told
    /// of them, and than what the device had of them until then.
    fn heard_of_some(
        &mut self,
        key: &str,
        OfSome { upto, joined, left }: &OfSome,
        stands: Stands,
        waiting: &Arc<Waiting>,
    ) -> Result<Told> {
        if let Some(upto) = upto {
            let its = self.beside.joined.entry(Arc::from(key)).or_default();
            for Removed { id, .. } in left {
                its.remove(id);
            }
            its.extend(joined.iter().map(|id| (id.clone(), *upto)));
        }
        let Some(mut question) = self.beside.take(key) else { return Ok(Told::These(Vec::new())) };
        let mut gone = Vec::new();
        for Removed { id, upto: left_at, .. } in left {
            if upto.is_some() {
                question.outside.insert(id.clone(), *left_at);
            }
            if question.shown.remove(id).is_some() {
                gone.push(id.clone());
            }
        }
        let again = match gone.is_empty() {
            true => Ok(Told::These(Vec::new())),
            // What was shown for their sake goes with them.
            false => self.judge_again(key, &mut question, Again::By(Word::OfSome, &[]), stands, waiting),
        };
        question.unsure |= again.is_err();
        self.beside.put(key, question);
        Ok(match again? {
            Told::These(more) => {
                gone.extend(more);
                Told::These(gone)
            }
            Told::Any => Told::Any,
        })
    }
}

impl Until {
    /// Whether the entity is shown for what another question told of it.
    pub(super) fn is_told(self) -> bool {
        matches!(self, Until::Told(_))
    }
}
