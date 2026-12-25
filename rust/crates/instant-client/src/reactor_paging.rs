//! What a server result says beside its rows, kept with its query.
//!
//! ```text
//!   add-query-ok / refresh-ok                         QuerySub
//!     result[0].data["page-info"]  ─┐                   page_info ──▶ the engine (a page the server
//!     result[0].data["aggregate"]  ─┼─ take_beside ──▶  aggregate       cut is shown by its bounds)
//!     instaql-delta["page-info"]   ─┘  (a delta keeps   processed_isn ─▶ each published result
//!     processed-isn                     what it does                  ─▶ the store on disk
//!                                       not carry)
//! ```
//!
//! This file is a child of the reactor's module so that it can reach a
//! query's state. The reactor and its write path call into it from one-line
//! seams; everything about these values is here.
//!
//! The rule for a delta is the server's and the TypeScript client's: a delta
//! that carries `page-info` (or `aggregate`) replaces what the query held; a
//! delta that does not leaves it as it was.

use super::{query_hash, QuerySub, Reactor, ResultSource};
use crate::query_data::ResultInfo;
use instant_core::compact::val::value_to_json;
use instant_core::paging::PageInfo;
use instant_core::value::Value as CoreValue;
use std::sync::Arc;

impl Reactor {
    /// Where the page the store keeps for `query` starts and ends, for its
    /// top-level name `key`, as the server said when it last answered.
    ///
    /// It asks nobody and subscribes to nothing. A host that shows the
    /// device's rows of a page before it asks the server for it shows them
    /// with their bounds.
    ///
    /// `None` when no result of the query is kept, and for one that is no
    /// page.
    pub async fn kept_page_info(&self, query: &serde_json::Value, key: &str) -> Option<PageInfo> {
        let durable = self.state.read().await.writes.durable.clone()?;
        let hash = query_hash(query);
        let text = durable.read(move |tx| tx.query_page_info(&hash)).await.ok()??;
        let every: serde_json::Value = serde_json::from_str(&text).ok()?;
        PageInfo::from_json(every.get(key)?)
    }
}

impl ResultSource<'_> {
    /// The result's page info and aggregate: `result[0].data["page-info"]`
    /// and `result[0].data["aggregate"]`, where the TypeScript client reads
    /// them. A null is none.
    fn beside(&self) -> (Option<CoreValue>, Option<CoreValue>) {
        match self {
            ResultSource::Text(view) => (view.page_info().cloned(), view.aggregate().cloned()),
            ResultSource::Tree(tree) => {
                let data = tree.get(0).and_then(|node| node.get("data"));
                let read = |key: &str| {
                    data.and_then(|d| d.get(key))
                        .filter(|v| !v.is_null())
                        .map(CoreValue::from_json)
                };
                (read("page-info"), read("aggregate"))
            }
        }
    }
}

impl QuerySub {
    /// A whole result: what it says beside its rows replaces what the query
    /// held, and a result that says nothing leaves the query with nothing.
    pub(super) fn take_beside(&mut self, result: &ResultSource<'_>) {
        let (page_info, aggregate) = result.beside();
        self.set_beside(page_info, aggregate);
    }

    /// A delta: `Some` is what the delta carries (a null there clears), and
    /// `None` is a delta that says nothing, which changes nothing.
    pub(super) fn take_delta_beside(&mut self, page_info: Option<CoreValue>, aggregate: Option<CoreValue>) {
        let not_null = |v: CoreValue| (!v.is_null()).then_some(v);
        let page_info = match page_info {
            Some(carried) => not_null(carried),
            None => self.page_info.take(),
        };
        let aggregate = match aggregate {
            Some(carried) => not_null(carried),
            None => self.aggregate.take(),
        };
        self.set_beside(page_info, aggregate);
    }

    /// Its page starts and ends where that of another answer does. One that
    /// says nothing of a page leaves it as it was. Says whether that is news.
    pub(super) fn ends_as(&mut self, page_info: Option<&CoreValue>) -> bool {
        if page_info.is_none() || self.page_info.as_ref() == page_info {
            return false;
        }
        let aggregate = self.aggregate.take();
        self.set_beside(page_info.cloned(), aggregate);
        true
    }

    fn set_beside(&mut self, page_info: Option<CoreValue>, aggregate: Option<CoreValue>) {
        if self.page_info != page_info || self.aggregate != aggregate {
            self.beside_unsaved = true;
        }
        self.page_info = page_info;
        self.aggregate = aggregate;
    }

    /// The ISN a result arrived with, when it arrived with one.
    pub(super) fn note_isn(&mut self, isn: Option<&Arc<str>>) {
        if let Some(isn) = isn {
            self.processed_isn = Some(isn.clone());
        }
    }

    /// What goes out with the query's rows.
    pub(super) fn info(&self) -> ResultInfo {
        ResultInfo {
            processed_tx_id: self.processed_tx_id,
            processed_isn: self.processed_isn.clone(),
            aggregate: self.aggregate.clone(),
            // Rows read back from disk are shown before the server has sent
            // a result in this process.
            from_server: self.refreshes > 0,
            device_only: self.local_only,
            failure: self.failing.as_ref().map(|failing| failing.why.clone()),
        }
    }

    /// The page info and the aggregate as the text the store on disk keeps.
    pub(super) fn beside_text(&self) -> (Option<String>, Option<String>) {
        let text = |v: &Option<CoreValue>| v.as_ref().map(|v| value_to_json(v).to_string());
        (text(&self.page_info), text(&self.aggregate))
    }

    /// [`QuerySub::beside_text`], when it changed since the store was last
    /// told; the caller writes it. `None` when the store already holds it.
    pub(super) fn beside_to_save(&mut self) -> Option<(Option<String>, Option<String>)> {
        std::mem::take(&mut self.beside_unsaved).then(|| self.beside_text())
    }

    /// The whole of it is being written with the query's rows.
    pub(super) fn beside_saved(&mut self) {
        self.beside_unsaved = false;
    }

    /// Whether the store on disk has yet to be told of a change.
    pub(super) fn beside_is_unsaved(&self) -> bool {
        self.beside_unsaved
    }

    /// Take back what the store on disk kept, with the rows it kept: a page
    /// the server cut is shown from disk by the bounds the server gave it.
    pub(super) fn restore_beside(&mut self, page_info: Option<&str>, aggregate: Option<&str>) {
        let read = |text: Option<&str>| {
            text.and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
                .filter(|v| !v.is_null())
                .map(|v| CoreValue::from_json(&v))
        };
        self.page_info = read(page_info);
        self.aggregate = read(aggregate);
        self.beside_unsaved = false;
    }
}
