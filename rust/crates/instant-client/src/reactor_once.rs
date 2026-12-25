//! A question asked once. Its answer goes to whoever asked, and nowhere
//! else.
//!
//! ```text
//!   answer_once(q) ─┬─ q is open here and answered ───────▶ what the server said last, at once
//!                   ├─ q is open, its answer on the way ──▶ that answer
//!                   └─ nobody has q open ── add-query ────▶ its answer ── remove-query
//! ```
//!
//! The answer is the server's alone: no unanswered write of this client's is
//! laid over it. And none of it is kept. A question nobody has open is not
//! among the client's queries, so its rows do not join the device's, no
//! result is stored for it, and no stored one has to go to make room for it:
//! a host can read a list of any length through, a page at a time.
//!
//! A question has one answer on the way at most, whoever waits for it. Its
//! readers stay with it when it is opened meanwhile, and when it is closed:
//! what the server was asked, it is not asked again.
//!
//! This is a part of the reactor. It is told of what happens to a question
//! where that happens, and is a child of the reactor's module to reach the
//! state of a query.

use std::collections::hash_map::Entry;
use std::fmt;
use std::future::Future;

use instant_core::compact::{Datoms, Eid, SVal};
use instant_core::paging::PageInfo;
use instant_core::value::Value as CoreValue;
use tokio::sync::oneshot;

use super::*;
use crate::persist::device::{facts_of, sort, Fact, Facts, Kept};

/// What the server answered a question that was asked once.
#[derive(Clone)]
pub struct ServerAnswer(Arc<Said>);

pub(super) struct Said {
    rows: CompactDiff,
    /// What it is read by.
    attrs: AttrsStore,
    page_info: Option<CoreValue>,
    processed_tx_id: Option<i64>,
    /// Which of the client's users it was said to ([`ReactorState::users`]).
    users: u64,
}

/// An answer, or why the server gave none.
pub type Answered = std::result::Result<ServerAnswer, Arc<QueryFailure>>;

impl ServerAnswer {
    /// Every entity the answer names, with all it says of it: the question's
    /// rows, and what they link to where the question reads across.
    pub fn entities(&self) -> Vec<(Eid, Facts)> {
        let Said { rows, attrs, .. } = &*self.0;
        let kept: Vec<Option<Kept>> = rows.attr_ids().iter().map(|id| attrs.get_attr(id).map(Kept::of)).collect();
        let named = |(id, datoms): &(Eid, Datoms)| {
            let mut facts = facts_of(datoms, &kept);
            sort(&mut facts);
            (id.clone(), Arc::new(facts))
        };
        rows.upserted.iter().map(named).filter(|(_, facts)| !facts.is_empty()).collect()
    }

    /// Where the page of `key`'s rows starts and ends, as
    /// [`QueryData::page_info`] says it of a query that is open.
    pub fn page_info(&self, key: &str) -> Option<PageInfo> {
        self.0.page_info.as_ref()?.get(key).and_then(PageInfo::from_value)
    }

    /// The newest transaction the answer includes.
    pub fn processed_tx_id(&self) -> Option<i64> {
        self.0.processed_tx_id
    }

    /// The same answer, had it named these of its rows alone, and said of each
    /// what it leaves out. What it does say of a field stands. So a host that
    /// knows the rest of a row has it whole from an answer that asked for a
    /// part.
    ///
    /// Fails for a row that the answer does not name, and for a fact of an
    /// attribute that it is not read by.
    pub fn saying(&self, rows: Vec<(Eid, Vec<Fact>)>) -> std::result::Result<ServerAnswer, String> {
        let Said { rows: named, attrs, page_info, processed_tx_id, users } = &*self.0;
        let mut left_out: HashMap<Eid, Vec<Fact>> = rows.into_iter().collect();
        let mut triples = Vec::new();
        for (id, datoms) in &named.upserted {
            let Some(facts) = left_out.remove(id) else { continue };
            let triple = |attr: &str, value: &SVal, time| vec![id.to_value(), attr.into(), value.to_value(), time];
            let own = datoms.iter().map(|datom| (named.attr_id(datom), datom));
            triples.extend(own.map(|(attr, datom)| triple(attr, &datom.v, named.time_of(datom).to_value())));
            for Fact { attr, value, time } in facts {
                let read_by = attr.split_once('/').and_then(|(space, label)| attrs.fwd_ident(space, label));
                let attr = &*read_by.ok_or_else(|| format!("the answer is read by no attribute {attr}"))?.id;
                if !datoms.iter().any(|datom| named.attr_id(datom) == attr) {
                    triples.push(triple(attr, &value, time.into()));
                }
            }
        }
        match left_out.keys().next() {
            Some(id) => Err(format!("the answer does not name {}", id.to_value())),
            None => Ok(Said::of(&triples, attrs, page_info.clone(), *processed_tx_id, *users)),
        }
    }

    /// What it says, up to which transaction, and to which user.
    pub(super) fn to_join(&self) -> (&CompactDiff, Option<i64>, u64) {
        let Said { rows, processed_tx_id, users, .. } = &*self.0;
        (rows, *processed_tx_id, *users)
    }

    /// Where its pages start and end, as the server said it.
    pub(super) fn its_pages(&self) -> Option<&CoreValue> {
        self.0.page_info.as_ref()
    }
}

impl Said {
    /// An answer that says these triples.
    pub(super) fn of(
        triples: &[Vec<CoreValue>],
        attrs: &AttrsStore,
        page_info: Option<CoreValue>,
        processed_tx_id: Option<i64>,
        users: u64,
    ) -> ServerAnswer {
        let rows = CompactStore::from_triples(attrs, triples, None, None).whole();
        ServerAnswer(Arc::new(Said { rows, attrs: attrs.clone(), page_info, processed_tx_id, users }))
    }
}

impl fmt::Debug for ServerAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Said { rows, processed_tx_id, .. } = &*self.0;
        f.debug_struct("ServerAnswer").field("entities", &rows.len()).field("processed_tx_id", processed_tx_id).finish()
    }
}

/// Whoever waits for a question's answer, and for nothing after it.
#[derive(Default)]
pub(super) struct Readers(Vec<Reader>);

struct Reader {
    /// It wants an answer that came after this many others.
    after: u64,
    told: oneshot::Sender<Answered>,
}

impl Readers {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn join(&mut self, told: oneshot::Sender<Answered>, after: u64) {
        self.0.push(Reader { after, told });
    }

    /// Those who no longer listen go.
    fn let_go(&mut self) {
        self.0.retain(|reader| !reader.told.is_closed());
    }

    fn wait_for(&self, answer: u64) -> bool {
        self.0.iter().any(|reader| reader.after < answer)
    }

    fn tell(&mut self, answer: u64, said: &ServerAnswer) {
        let (told, waiting) = std::mem::take(&mut self.0).into_iter().partition(|reader| reader.after < answer);
        self.0 = waiting;
        Self::hear(told, Ok(said.clone()));
    }

    fn fail(&mut self, why: &Arc<QueryFailure>) {
        Self::hear(std::mem::take(&mut self.0), Err(why.clone()));
    }

    fn hear(readers: Vec<Reader>, answered: Answered) {
        for reader in readers {
            // One who has left hears nothing.
            let _ = reader.told.send(answered.clone());
        }
    }
}

/// A question nobody has open, asked for its readers alone.
pub(super) struct Once {
    pub(super) query: Value,
    readers: Readers,
}

impl Once {
    /// Read an answer as an open query's is read, tell the readers, and keep
    /// nothing. Nobody needs the reactor's state for it.
    pub(super) fn is_answered(
        self,
        attrs: Option<&AttrsStore>,
        users: u64,
        result: ResultSource<'_>,
        processed_tx_id: Option<i64>,
    ) {
        let Some(attrs) = attrs else {
            let why = QueryFailure::new(Failure::Transient, "the server has yet to say its attributes");
            return self.has_failed(&Arc::new(why));
        };
        let (results, _) = watch::channel(QueryState::Loading);
        let mut sub = QuerySub::new(self.query, results);
        sub.readers = self.readers;
        sub.set_server_result(attrs, result, None, processed_tx_id, false);
        sub.tell_readers(attrs, users);
    }

    /// Whoever else waits for the answer to the same question.
    pub(super) fn is_joined_by(&mut self, others: Once) {
        self.readers.0.extend(others.readers.0);
    }

    pub(super) fn has_failed(mut self, why: &Arc<QueryFailure>) {
        self.readers.fail(why);
    }
}

impl QuerySub {
    /// Tell its readers what the server said last of this query, if that is
    /// what they wait for. While its rows are out being computed they wait
    /// for them.
    pub(super) fn tell_readers(&mut self, attrs: &AttrsStore, users: u64) {
        if !self.readers.wait_for(self.refreshes) {
            return;
        }
        if let Some(said) = self.said(attrs, users) {
            self.readers.tell(self.refreshes, &said);
        }
    }

    /// What the server said last of this query, when that is here.
    pub(super) fn said(&self, attrs: &AttrsStore, users: u64) -> Option<ServerAnswer> {
        let said = Said {
            rows: self.server_store.as_ref()?.whole(),
            attrs: attrs.clone(),
            page_info: self.page_info.clone(),
            processed_tx_id: self.processed_tx_id,
            users,
        };
        Some(ServerAnswer(Arc::new(said)))
    }

    pub(super) fn fail_readers(&mut self, why: &Arc<QueryFailure>) {
        self.readers.fail(why);
    }

    /// Nobody has this query open any more. What is left of it: whoever still
    /// waits for its answer.
    pub(super) fn left_to_its_readers(mut self) -> Option<Once> {
        self.readers.let_go();
        for reader in &mut self.readers.0 {
            reader.after = 0;
        }
        (!self.readers.is_empty()).then_some(Once { query: self.query, readers: self.readers })
    }
}

impl ReactorState {
    /// The question of this hash: open here, asked for its readers, or asked
    /// beside a list.
    pub(super) fn question(&self, hash: &str) -> Option<&Value> {
        let open = self.queries.get(hash).map(|sub| &sub.query);
        open.or_else(|| self.once.get(hash).map(|once| &once.query)).or_else(|| self.followed.question(hash))
    }

    /// The server was sent this question and has yet to reply.
    pub(super) fn is_asked(&self, hash: &str) -> bool {
        self.requests.values().any(|request| matches!(request, Request::AddQuery(asked) if asked == hash))
    }

    /// No reply to this question is on its way any more, or one that is
    /// nobody's.
    pub(super) fn is_not_asked(&mut self, hash: &str) {
        self.requests.retain(|_, request| !matches!(request, Request::AddQuery(asked) if asked == hash));
    }

    /// Nobody has this question open any more, and these readers of it wait.
    pub(super) fn is_left_to(&mut self, hash: &str, readers: Once) {
        match self.once.entry(hash.to_owned()) {
            Entry::Occupied(mut waiting) => waiting.get_mut().is_joined_by(readers),
            Entry::Vacant(none) => {
                none.insert(readers);
            }
        }
    }

    /// The query is opened while its readers wait: one answer serves both.
    pub(super) fn readers_of(&mut self, hash: &str) -> Readers {
        self.once.remove(hash).map(|once| once.readers).unwrap_or_default()
    }

    #[cfg(test)]
    pub(super) fn readers(&self, hash: &str) -> usize {
        let open = self.queries.get(hash).map(|sub| &sub.readers);
        open.or_else(|| self.once.get(hash).map(|once| &once.readers)).map_or(0, |readers| readers.0.len())
    }
}

impl Reactor {
    /// Ask the server a question once, for this caller alone (the module says
    /// how, `reactor_once.rs`).
    ///
    /// It waits for as long as the answer takes: a session that opens
    /// meanwhile is asked again. `None` when `given_up` was over first, or
    /// the client stopped.
    pub async fn answer_once(&self, query: &Value, given_up: impl Future<Output = ()>) -> Option<Answered> {
        let hash = query_hash(query);
        let (reader, mut told) = oneshot::channel();
        self.reader_comes(&hash, query, reader).await;
        tokio::select! {
            biased;
            answered = &mut told => return answered.ok(),
            () = given_up => {}
        }
        drop(told);
        self.reader_left(&hash).await;
        None
    }

    async fn reader_comes(&self, hash: &str, query: &Value, reader: oneshot::Sender<Answered>) {
        let is_live = self.connection_status() == ConnectionStatus::Authenticated;
        let mut s = self.state.write().await;
        let s = &mut *s;
        match s.queries.get_mut(hash) {
            Some(sub) => {
                // Each refresh since has kept its last answer current, for as
                // long as the session is open. After it, the next one counts.
                let is_current = is_live && sub.served;
                sub.readers.join(reader, sub.refreshes.saturating_sub(u64::from(is_current)));
                if is_current {
                    if let Some(attrs) = s.catalogs.server() {
                        sub.tell_readers(attrs, s.users);
                    }
                    return;
                }
                // The server is not asked for it. Its host will say when it
                // is as the server has it.
                if s.followed.stands_by(hash) {
                    return;
                }
            }
            None => {
                let asked = || Once { query: query.clone(), readers: Readers::default() };
                s.once.entry(hash.to_owned()).or_insert_with(asked).readers.join(reader, 0);
            }
        }
        // An open one that is not on its way is one the server failed, and
        // lets go of. It is due again some time later; who comes now asks now.
        self.ask(s, hash);
    }

    async fn reader_left(&self, hash: &str) {
        let mut s = self.state.write().await;
        let s = &mut *s;
        if let Some(sub) = s.queries.get_mut(hash) {
            sub.readers.let_go();
            return;
        }
        let Some(once) = s.once.get_mut(hash) else { return };
        once.readers.let_go();
        if once.readers.is_empty() {
            let question = once.query.clone();
            s.once.remove(hash);
            send(&self.outgoing_tx, s.ends_if_unwanted(hash, &question));
        }
    }

    /// Have the server answer the question with this hash whole, unless that
    /// answer is on its way. Queued under the state lock (see `run_session`).
    pub(super) fn ask(&self, s: &mut ReactorState, hash: &str) {
        send(&self.outgoing_tx, s.asks_whole(hash));
    }
}
