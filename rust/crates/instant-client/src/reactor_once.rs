//! A question asked once. Its answer goes to whoever asked.


use std::fmt;
use std::future::Future;

use instant_core::compact::{Datoms, Eid};
use instant_core::paging::PageInfo;
use instant_core::value::Value as CoreValue;
use tokio::sync::oneshot;

use super::*;
use crate::persist::device::{facts_of, sort, Facts, Kept};

/// What the server answered a question that was asked once.
#[derive(Clone)]
pub struct ServerAnswer(Arc<Said>);

struct Said {
    rows: CompactDiff,
    /// What it is read by.
    attrs: AttrsStore,
    page_info: Option<CoreValue>,
    processed_tx_id: Option<i64>,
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

    /// The attributes the answer is read by.
    pub fn attrs(&self) -> &AttrsStore {
        &self.0.attrs
    }
}

impl fmt::Debug for ServerAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Said { rows, processed_tx_id, .. } = &*self.0;
        f.debug_struct("ServerAnswer").field("entities", &rows.len()).field("processed_tx_id", processed_tx_id).finish()
    }
}

impl ReactorState {
    #[cfg(test)]
    pub(super) fn readers(&self, hash: &str) -> usize {
        self.queries.get(hash).map_or(0, |sub| sub.ref_count)
    }
}

impl Reactor {
    /// Ask the server a question once, for this caller alone.
    ///
    /// It waits for as long as the answer takes. `None` when `given_up` was
    /// over first, or the client stopped.
    pub async fn answer_once(&self, query: &Value, given_up: impl Future<Output = ()>) -> Option<Answered> {
        let mut shown = self.subscribe(query.clone()).await;
        let answered = async {
            loop {
                match &*shown.borrow_and_update() {
                    QueryState::Data(data) if data.failure().is_some() => return data.failure().cloned().map(Err),
                    QueryState::Data(data) if data.from_server() => return Some(Ok(())),
                    QueryState::Error(why) => return Some(Err(why.clone())),
                    QueryState::Loading | QueryState::Data(_) => {}
                }
                shown.changed().await.ok()?;
            }
        };
        let answered = tokio::select! {
            biased;
            answered = answered => answered,
            () = given_up => None,
        };
        let said = match answered {
            Some(Ok(())) => self.shows(query).await.map(Ok),
            Some(Err(why)) => Some(Err(why)),
            None => None,
        };
        self.unsubscribe(query).await;
        said
    }

    /// What a query that is open shows.
    async fn shows(&self, query: &Value) -> Option<ServerAnswer> {
        let s = self.state.read().await;
        let sub = s.queries.get(&query_hash(query))?;
        let store = sub.server_store.as_ref()?;
        let mut rows = store.restated([]);
        rows.upserted = store.entities().map(|(id, datoms): (&Eid, &Datoms)| (id.clone(), datoms.clone())).collect();
        Some(ServerAnswer(Arc::new(Said {
            rows,
            attrs: s.catalogs.server()?.clone(),
            page_info: sub.page_info.clone(),
            processed_tx_id: sub.processed_tx_id,
        })))
    }
}
