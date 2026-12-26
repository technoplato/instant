//! What the server is asked a question under, and when it is asked again.
//!
//! The server knows a connection's questions by their texts, and by nothing
//! else. What a run of a question does when it ends goes by the text it was
//! started for:
//!
//! - One that was stopped takes its question off, up to half a second after
//!   the server said that it gave up.
//! - One that gets to its end takes off what stands under its text with a
//!   lower version than its own, and a question just asked begins at one.
//!
//! A question that is ended and asked again under the same text can meet
//! either: it is answered, and followed no more, and nobody is told. So over
//! one connection no text is used again once it was ended. The next asking
//! has a number, among the values that Instant hands to an app's permission
//! rules and that are no part of a question.
//!
//! ```text
//!   {"notes": {}}                                       the first asking
//!   {"notes": {}, "$$ruleParams": {"askedAgain": 3}}    one after that was ended
//! ```
//!
//! The frames that come name a question by its text. Which question that is,
//! and whether it speaks of the last asking, is told here
//! ([`Askings::named`]), and nothing behind it knows of the number.
//!
//! A question's end can also come in while a refresh of it is worked out. The
//! server marks what it has worked out, and puts back what is gone: it
//! confirms the end, and answers the question all the same at every change,
//! for as long as the connection lasts. So a text that is answered after the
//! server confirmed its end is ended once more ([`Askings::ends_again`]). What
//! comes before that was on its way.
//!
//! This is a part of the reactor, and a child of its module to reach the
//! state of a query.

use std::collections::HashSet;

use super::*;

/// The values for an app's permission rules, in a question.
const RULE_PARAMS: &str = "$$ruleParams";
/// Among them, the number of the asking.
const ASKED_AGAIN: &str = "askedAgain";

// ---------------------------------------------------------------------------
// The texts
// ---------------------------------------------------------------------------

/// How the server was asked each question over the connection that is open.
#[derive(Default)]
pub(super) struct Askings {
    /// The last asking of each question, by its hash.
    last: HashMap<String, Asking>,
    /// The question that was asked under each number, from one on.
    numbered: Vec<String>,
    /// The askings whose end the server has not confirmed yet, each as
    /// [`Askings::asked_by`] names it.
    ending: HashSet<(usize, String)>,
}

struct Asking {
    /// Of none, the text is the question as it is.
    number: usize,
    text: Text,
    /// Rows came under it.
    is_answered: bool,
    /// The newest transaction that the host of the followed lists had been
    /// told of as it went out.
    told: Option<i64>,
}

/// What the server does with the text of an asking.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Text {
    /// It follows the question by it.
    Followed,
    /// It may end it by itself, or hold it and say nothing more: it is to be
    /// ended before the question is asked again.
    Spent,
    Ended,
}

/// The question a text asks.
pub(super) struct Named {
    pub(super) hash: String,
    /// The number of the asking it is the text of.
    pub(super) number: usize,
    /// Under the text it was asked under last.
    pub(super) is_last: bool,
}

/// Whether this part of a text is there for the number of its asking alone,
/// and is no part of the question.
pub(crate) fn is_the_number_of_an_asking(name: &str, part: &Value) -> bool {
    name == RULE_PARAMS && part.as_object().is_some_and(|rules| rules.len() == 1 && rules.contains_key(ASKED_AGAIN))
}

/// `question` as the asking of this number says it.
fn text_of(mut question: Value, number: usize) -> Value {
    if number > 0 {
        if let Some(parts) = question.as_object_mut() {
            let rules = parts.entry(RULE_PARAMS).or_insert(Value::Null);
            if !rules.is_object() {
                *rules = Value::Object(serde_json::Map::new());
            }
            rules[ASKED_AGAIN] = Value::from(number);
        }
    }
    question
}

impl Askings {
    /// The text a question goes to the server under now, when the host of the
    /// followed lists has been told of this transaction.
    fn asks(&mut self, hash: &str, question: Value, told: Option<i64>) -> Value {
        let number = match self.last.get(hash) {
            None => 0,
            Some(asking) if asking.text == Text::Followed => asking.number,
            Some(_) => {
                self.numbered.push(hash.to_owned());
                self.numbered.len()
            }
        };
        self.last.insert(hash.to_owned(), Asking { number, text: Text::Followed, is_answered: false, told });
        text_of(question, number)
    }

    /// The number of its last asking.
    pub(super) fn number(&self, hash: &str) -> usize {
        self.last.get(hash).map_or(0, |asking| asking.number)
    }

    /// The question with this hash, by its last asking.
    pub(super) fn last_of(&self, hash: String) -> Named {
        Named { number: self.number(&hash), hash, is_last: true }
    }

    /// The text it was asked under last.
    pub(super) fn text(&self, hash: &str, question: &Value) -> Value {
        text_of(question.clone(), self.number(hash))
    }

    /// The server need not go on with this question.
    pub(super) fn ends(&mut self, hash: &str, question: &Value) -> Outgoing {
        let q = self.text(hash, question);
        self.becomes(hash, Text::Ended);
        self.ending.insert((self.last[hash].number, hash.to_owned()));
        Outgoing { id: new_event_id(), msg: ClientMessage::RemoveQuery { q } }
    }

    /// The server confirms the end of a text.
    pub(super) fn has_ended(&mut self, text: &Value) {
        let asking = self.asked_by(text);
        self.ending.remove(&asking);
    }

    /// The server failed to answer it. That ends it there, and may do so only
    /// a while after it was said.
    pub(super) fn has_failed(&mut self, hash: &str) {
        self.becomes(hash, Text::Ended);
    }

    /// Rows came under its last text. The server goes on with that, unless it
    /// was told not to while they were on their way.
    pub(super) fn is_answered(&mut self, hash: &str) {
        if let Some(asking) = self.last.get_mut(hash) {
            asking.is_answered = true;
            if asking.text == Text::Spent {
                asking.text = Text::Followed;
            }
        }
    }

    /// The server has answered it as it was asked last, and says what
    /// changes.
    pub(super) fn goes_on(&self, hash: &str) -> bool {
        self.last.get(hash).is_some_and(|asking| asking.text == Text::Followed && asking.is_answered)
    }

    fn becomes(&mut self, hash: &str, text: Text) {
        let as_it_is = Asking { number: 0, text, is_answered: false, told: None };
        let asking = self.last.entry(hash.to_owned()).or_insert(as_it_is);
        // One that was ended is of no more use, whatever comes.
        if asking.text != Text::Ended {
            asking.text = text;
        }
    }

    /// The question a text asks, and the number of its asking.
    fn asked_by(&self, text: &Value) -> (usize, String) {
        let number = || text.get(RULE_PARAMS)?.get(ASKED_AGAIN)?.as_f64().map(|number| number as usize);
        let numbered = number().and_then(|number| Some((number, self.numbered.get(number.checked_sub(1)?)?.clone())));
        numbered.unwrap_or_else(|| (0, query_hash(text)))
    }

    /// What ends a text once more that the server answers after its end.
    /// `None` for one that goes on, for one that was never asked, and until
    /// the end is confirmed.
    pub(super) fn ends_again(&mut self, text: &Value) -> Option<Outgoing> {
        let asking = self.asked_by(text);
        let last = self.last.get(&asking.1)?;
        // An asking is ended before the next one goes out.
        let was_ended = last.number != asking.0 || last.text == Text::Ended;
        let ends = || Outgoing { id: new_event_id(), msg: ClientMessage::RemoveQuery { q: text.clone() } };
        (was_ended && self.ending.insert(asking)).then(ends)
    }

    /// Which question a frame speaks of, by the text in it. `None` when that
    /// is of an asking before the last, and the last has rows of its own:
    /// they may be newer than anything that is still said of it.
    pub(super) fn named(&self, text: &Value) -> Option<Named> {
        let (number, hash) = self.asked_by(text);
        let last = self.last.get(&hash);
        let is_last = last.is_none_or(|asking| asking.number == number);
        let is_over = !is_last && last.is_some_and(|asking| asking.is_answered);
        (!is_over).then_some(Named { hash, number, is_last })
    }
}

// ---------------------------------------------------------------------------
// Asking
// ---------------------------------------------------------------------------

/// Queued under the state's lock, so that the server hears of things in the
/// order they were decided in (see `run_session`).
pub(super) fn send(to: &mpsc::UnboundedSender<Outgoing>, frames: impl IntoIterator<Item = Outgoing>) {
    for frame in frames {
        let _ = to.send(frame);
    }
}

impl ReactorState {
    /// What asks the server the question with this hash, so that its answer,
    /// or its refusal, comes back to it. An older request it still waits for
    /// is nobody's from here, and a pause it waits out is over.
    pub(super) fn asks(&mut self, hash: &str) -> Vec<Outgoing> {
        // Nobody waits for an answer to a list that stands by.
        let is_wanted = self.is_open(hash) || self.once.contains_key(hash);
        let Some(question) = self.question(hash).filter(|_| is_wanted).cloned() else { return Vec::new() };
        self.asked_for(hash).for_each(QuerySub::goes_out);
        self.goes_out_beside(hash);
        self.is_not_asked(hash);
        let is_spent = self.askings.last.get(hash).is_some_and(|asking| asking.text == Text::Spent);
        let over = is_spent.then(|| self.askings.ends(hash, &question));
        let (id, q) = (new_event_id(), self.askings.asks(hash, question, self.followed.told()));
        self.requests.insert(id.clone(), Request::AddQuery(hash.to_owned()));
        let asked = Outgoing { id, msg: ClientMessage::AddQuery { q, return_type: None } };
        over.into_iter().chain([asked]).collect()
    }

    /// The same, when the server would say nothing more under the text it
    /// was asked under last, or nothing that can be used.
    pub(super) fn asks_anew(&mut self, hash: &str) -> Vec<Outgoing> {
        self.askings.becomes(hash, Text::Spent);
        self.asks(hash)
    }

    /// What asks this question so that a whole answer comes. One that is on
    /// its way will do, but for two:
    ///
    /// - A refresh has overtaken it. It is the older one of the two, and is
    ///   told to nobody.
    /// - The host of the followed lists was told of something newer since it
    ///   was asked for. The server reads how far it is before it works an
    ///   answer out, so this one can be from before that. The number of one
    ///   that is asked for now is not lower: the server's never goes back.
    pub(super) fn asks_whole(&mut self, hash: &str) -> Vec<Outgoing> {
        let is_on_its_way = self.is_asked(hash);
        let can_be_older = self.askings.last.get(hash).is_some_and(|asking| asking.told < self.followed.told());
        if self.askings.goes_on(hash) || (is_on_its_way && can_be_older) {
            self.asks_anew(hash)
        } else if is_on_its_way {
            Vec::new()
        } else {
            self.asks(hash)
        }
    }

    /// What asks the server of a new session everything that is asked here.
    /// It has heard of no question yet, and gave up on nothing.
    pub(super) fn asks_all(&mut self) -> Vec<Outgoing> {
        self.askings = Askings::default();
        for sub in self.queries.values_mut() {
            sub.goes_out();
            sub.given_up = None;
        }
        self.followed.begins_anew();
        let shown = self.queries.keys().filter(|hash| !self.followed.stands_by(hash));
        let hashes: HashSet<String> = shown.chain(self.once.keys()).chain(self.followed.hashes()).cloned().collect();
        hashes.iter().flat_map(|hash| self.asks(hash)).collect()
    }

    /// Which open question these rows are for, which hold everything up to
    /// `upto`. Rows of an asking before the last are shown for as long as
    /// there are none of the last, unless what is shown is newer.
    pub(super) fn rows_for(&self, text: &Value, upto: Option<i64>) -> Option<Named> {
        let named = self.askings.named(text)?;
        let held = self.queries.get(&named.hash).and_then(|sub| sub.processed_tx_id);
        (named.is_last || upto >= held).then_some(named)
    }
}

/// Ask it again when this is over, unless somebody has by then.
pub(super) fn asks_later(cx: &SessionCtx<'_>, hash: &str, pause: Duration) -> Later {
    let (state, outgoing_tx, hash) = (Arc::downgrade(cx.state), cx.outgoing_tx.clone(), hash.to_owned());
    Later(tokio::spawn(async move {
        tokio::time::sleep(pause).await;
        let Some(state) = state.upgrade() else { return };
        let mut s = state.write().await;
        send(&outgoing_tx, s.asks(&hash));
    }))
}

// ---------------------------------------------------------------------------
// Refreshes the server gave up on
// ---------------------------------------------------------------------------

/// The refreshes of a query that the server gave up on, one after the other.
pub(super) struct GivenUp {
    times: u32,
    /// When the query was asked for because of the last, or is to be.
    asked_at: Instant,
    /// It is to be asked for when this is over.
    again: Option<Later>,
}

/// One that is given up this long after the query was asked for because of
/// the one before is the first of a new run.
const A_RUN_ENDS_AFTER: Duration = Duration::from_secs(60);

/// Every asking brings the whole answer. A query that is too slow for each
/// refresh costs the server one of them a minute in the end, and not one for
/// every change.
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

impl QuerySub {
    /// It is asked for, and nothing is held of the asking to come: its
    /// versions begin at one again.
    pub(super) fn goes_out(&mut self) {
        self.served = false;
        self.version = None;
        if let Some(failing) = &mut self.failing {
            failing.again = None;
        }
        if let Some(given_up) = &mut self.given_up {
            given_up.again = None;
        }
    }

    /// The server gave up on a refresh of it, and it is still to be asked for.
    pub(super) fn is_behind(&self) -> bool {
        self.given_up.as_ref().is_some_and(|given_up| given_up.again.is_some())
    }

    /// It is asked for when a pause is over, whatever that is for.
    fn waits(&self) -> bool {
        self.is_behind() || self.failing.as_ref().is_some_and(|failing| failing.again.is_some())
    }
}

impl Reactor {
    /// The server works out all that changed for a connection within a few
    /// seconds, and sends all of it or nothing. It gave up, and names the
    /// questions that had changed. Some it may follow no more, and of others
    /// it takes what it did not send for sent. It does not say which, so all
    /// that are open are asked again.
    ///
    /// One is asked at once the first time, and after a pause when this
    /// happens to it again within a minute. What happens while it waits adds
    /// nothing: the asking to come brings all of it.
    pub(super) fn refresh_given_up(cx: &SessionCtx<'_>, s: &mut ReactorState, texts: &[Value], error: &ServerError) {
        let (now, now_ms) = (s.clock.now(), crate::persist::now_ms());
        let (mut asked, mut longest) = (0, Duration::ZERO);
        for text in texts {
            let Some(Named { hash, is_last: true, .. }) = s.askings.named(text) else { continue };
            // Who shows it and who asks it beside a list wait for one asking.
            let is_next = |before: &&GivenUp| now.saturating_duration_since(before.asked_at) < A_RUN_ENDS_AFTER;
            let (mut is_open, mut waits, mut before) = (false, false, 0);
            for sub in s.asked_for(&hash) {
                // Its rows are behind, whatever the server says next of others.
                sub.served = false;
                is_open = true;
                waits |= sub.waits();
                before = before.max(sub.given_up.as_ref().filter(is_next).map_or(0, |before| before.times));
            }
            asked += u32::from(is_open);
            if waits || !is_open {
                continue;
            }
            let most = cx.options.retry_max.max(LONGEST_PAUSE);
            let pause = failing::pause_up_to(most, cx.options, before, error.retry_at_ms, now_ms);
            for sub in s.asked_for(&hash) {
                let again = (!pause.is_zero()).then(|| asks_later(cx, &hash, pause));
                sub.given_up = Some(GivenUp { times: before.saturating_add(1), asked_at: now + pause, again });
            }
            s.askings.becomes(&hash, Text::Spent);
            if pause.is_zero() {
                send(cx.outgoing_tx, s.asks(&hash));
            }
            longest = longest.max(pause);
        }
        tracing::warn!(
            named = texts.len(),
            asked,
            ?longest,
            trace_id = error.trace_id.as_deref(),
            "instant-client: the server gave up on a refresh, and what it was to bring is asked for again: {}",
            error.message
        );
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The parts of a text that are the question, and the rest of what the
    /// app says to its rules, are as they were.
    #[test]
    fn a_text_is_the_question_and_the_number_of_its_asking() {
        let text = |question: Value| text_of(question, 7);
        assert_eq!(text_of(json!({"notes": {}}), 0), json!({"notes": {}}));
        assert_eq!(text(json!({"notes": {}})), json!({"notes": {}, "$$ruleParams": {"askedAgain": 7}}));
        assert_eq!(
            text(json!({"notes": {"$": {"first": 2}}, "$$ruleParams": {"as": "me"}})),
            json!({"notes": {"$": {"first": 2}}, "$$ruleParams": {"as": "me", "askedAgain": 7}})
        );
        assert_eq!(text(json!({"notes": {}, "$$ruleParams": null}))["$$ruleParams"], json!({"askedAgain": 7}));
        assert_eq!(text(json!("no question")), json!("no question"));
    }

    /// What a frame speaks of is told from its text alone.
    #[test]
    fn a_text_names_its_question_and_whether_that_was_asked_again_since() {
        let mut askings = Askings::default();
        let (notes, boards) = (json!({"notes": {}}), json!({"boards": {}}));
        let (of_notes, of_boards) = (query_hash(&notes), query_hash(&boards));
        let says = |askings: &Askings, text: &Value| askings.named(text).map(|named| (named.hash, named.is_last));

        let first = askings.asks(&of_notes, notes.clone(), None);
        assert_eq!(first, notes);
        askings.is_answered(&of_notes);
        assert_eq!(says(&askings, &first), Some((of_notes.clone(), true)));

        askings.ends(&of_notes, &notes);
        let second = askings.asks(&of_notes, notes.clone(), None);
        askings.asks(&of_boards, boards.clone(), None);
        askings.ends(&of_boards, &boards);
        let other = askings.asks(&of_boards, boards.clone(), None);
        assert!(second != first && other != boards && second != other);
        assert_eq!(says(&askings, &second), Some((of_notes.clone(), true)));
        assert_eq!(says(&askings, &other), Some((of_boards, true)));
        assert_eq!(says(&askings, &first), Some((of_notes.clone(), false)), "the second has no rows yet");
        askings.is_answered(&of_notes);
        assert_eq!(says(&askings, &first), None);

        // Rows that were on their way when it was ended give no text back.
        askings.ends(&of_notes, &notes);
        askings.is_answered(&of_notes);
        assert_ne!(askings.asks(&of_notes, notes.clone(), None), second);

        // The app's own words to its rules are none of ours.
        for own in [json!(0), json!(9), json!(-1), json!("again"), json!(null)] {
            let text = json!({"notes": {}, "$$ruleParams": {"askedAgain": own}});
            assert_eq!(says(&askings, &text), Some((query_hash(&text), true)), "{text}");
        }
    }
}
