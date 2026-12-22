//! Reading every row of a collection in pages, and never missing one.
//!
//! ```text
//!   server's clock ───────────────────────────────────────────────────▶
//!        rows read and settled            │   unsettled    │ newest row seen
//!   ──────────────────────────────────────┤◀── settle_ms ─▶│
//!                                       fence
//!        never read again                    read again by the next
//!                                            pass and by the live tail
//! ```
//!
//! # Why the server's clock
//!
//! A reader that remembers "the newest time I have seen" and asks for rows
//! after it misses a row whenever a row can enter the table *behind* that
//! mark. On a client's clock that is unbounded: a device that wrote a row
//! while offline sends it hours later, carrying the time it was written.
//!
//! The server stamps each row itself, with the moment the transaction that
//! created it began (`serverCreatedAt`; no client's clock is in it). An
//! offline row gets its stamp when it *arrives*, so the unbounded lateness is
//! gone. What is left is small and bounded: a transaction that began earlier
//! may commit later, landing behind a row already read, by at most as long as
//! a write transaction stays open (a session's is cancelled at 5 s).
//!
//! # The contract
//!
//! 1. A catch-up read orders by `{"serverCreatedAt": "asc"}` and nothing
//!    else. Never by an attribute a client writes.
//! 2. It pages with `first: N, after: <cursor>` until the server says there
//!    is no next page. There is no "all rows" read.
//! 3. The **fence** is what is saved, and it trails. After a page it moves
//!    only to a row whose `created_at` is at least [`DEFAULT_SETTLE_MS`]
//!    behind the newest `created_at` this reader has seen, both by the
//!    server's clock. A row that old was committed before the page that held
//!    it was read, so nothing can still land at or behind it.
//! 4. The next pass, and the live query that follows it
//!    ([`CatchUpState::tail_query`]), start *at the fence*, not at the last
//!    row read. They read the unsettled rows again. Rows are keyed by id, so
//!    reading one twice changes nothing, and a late one is there this time.
//! 5. The fence is saved in the same SQLite transaction that applies the
//!    page's rows ([`SettledFence::save`]), with the transaction id and ISN
//!    the page reached. A crash cannot leave the fence ahead of the rows.
//! 6. A page that says there are more rows and gives no cursor to read on
//!    from (a permission rule hid every row of it) is an error
//!    ([`CatchUpError::NextPageWithoutCursor`]), not the end.
//! 7. `offset` is never used: rows shift under it.
//!
//! [`CatchUpState`] is that contract as a value with no I/O: queries come out,
//! pages go in. [`catch_up`] drives it through a [`Reactor`].

pub use instant_core::paging::{Cursor, PageInfo};

use crate::error::ClientError;
use crate::failing::Failure;
use crate::persist::Tx;
use crate::query_data::QueryData;
use crate::reactor::Reactor;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

/// How far behind the newest row seen the fence stays, in milliseconds by the
/// server's clock. It must be longer than the longest write transaction: six
/// times the 5 s at which the server cancels a session's.
pub const DEFAULT_SETTLE_MS: i64 = 30_000;

/// Where a catch-up read has got to. This is what is saved.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SettledFence {
    /// Every row at or before this cursor has been read and cannot be joined
    /// by another. `None`: nothing is settled yet, read from the beginning.
    pub cursor: Option<Cursor>,
    /// The newest `created_at` this reader has seen, by the server's clock.
    /// The server's clock had reached it then, so it bounds what has settled
    /// in every later pass too.
    pub newest_seen_ms: Option<i64>,
    /// The newest transaction the pages read so far included.
    pub processed_tx_id: Option<i64>,
    /// How far through the database's commit order they reached.
    pub processed_isn: Option<String>,
}

impl SettledFence {
    /// The fence as text, for a caller that keeps it in a store of its own.
    pub fn to_text(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// A fence kept with [`SettledFence::to_text`].
    pub fn from_text(text: &str) -> Option<SettledFence> {
        serde_json::from_str(text).ok()
    }

    /// Save the fence under `name` in the client's store, as a step of the
    /// caller's transaction: it lands with the page's rows or not at all.
    pub fn save(&self, tx: &mut Tx<'_>, name: &str) -> crate::persist::Result<()> {
        tx.save_fence(name, &self.to_text())
    }

    /// The fence saved under `name`, or `None` when there is none (or what
    /// is there is not one).
    pub fn load(tx: &Tx<'_>, name: &str) -> crate::persist::Result<Option<SettledFence>> {
        Ok(tx.load_fence(name)?.as_deref().and_then(SettledFence::from_text))
    }
}

/// A row of a page, as the fence needs it: its id and when the server
/// created it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRow {
    pub id: String,
    /// The creation time of the row's `id` triple, by the server's clock.
    pub created_at_ms: i64,
}

/// Why a catch-up read cannot go on.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CatchUpError {
    /// The server said there are more rows and gave no cursor to read on
    /// from. Its permission rules hid every row of the page; the rows after
    /// it cannot be reached by this reader.
    #[error("the server said there is a next page of {etype} and gave no cursor to read it from (a permission rule hid every row of the page)")]
    NextPageWithoutCursor { etype: String },
    /// A page's rows were not in the order asked for, oldest first.
    #[error("a page of {etype} was not in the server's order of creation")]
    OutOfOrder { etype: String },
    /// The server refused the page's query.
    #[error("the server refused a page of {etype}: {message}")]
    Refused { etype: String, message: String },
    /// No answer came within the time allowed.
    #[error("no answer for a page of {etype} within {waited:?}")]
    TimedOut { etype: String, waited: Duration },
    /// The client stopped, or the caller's own step failed.
    #[error("{0}")]
    Stopped(String),
}

impl From<CatchUpError> for ClientError {
    fn from(error: CatchUpError) -> ClientError {
        ClientError::ServerError(error.to_string())
    }
}

/// What taking a page did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advance {
    /// The fence to save with this page's rows.
    pub fence: SettledFence,
    /// Whether the server has a next page: ask for [`CatchUpState::next_query`].
    pub more: bool,
}

/// A catch-up read of one entity type, with no I/O: it says what to ask and
/// is told what came back.
#[derive(Debug, Clone)]
pub struct CatchUpState {
    etype: String,
    page_size: usize,
    settle_ms: i64,
    filter: Option<Value>,
    fence: SettledFence,
    /// Where this pass has read to: the last page's end. `None` before the
    /// first page of a pass, which starts at the fence.
    position: Option<Cursor>,
    /// Whether the fence may still move in this pass. It stops at the first
    /// row that was not settled when its page was read: the rows after it
    /// were read too early to be sure of, whatever is learned later.
    fence_follows: bool,
    finished: bool,
}

impl CatchUpState {
    /// A read of `etype` from the beginning, `page_size` rows at a time.
    pub fn new(etype: impl Into<String>, page_size: usize) -> CatchUpState {
        CatchUpState::resume(etype, page_size, SettledFence::default())
    }

    /// A read that goes on from a saved fence.
    pub fn resume(etype: impl Into<String>, page_size: usize, fence: SettledFence) -> CatchUpState {
        CatchUpState {
            etype: etype.into(),
            page_size: page_size.max(1),
            settle_ms: DEFAULT_SETTLE_MS,
            filter: None,
            fence,
            position: None,
            fence_follows: true,
            finished: false,
        }
    }

    /// How far behind the newest row seen the fence stays. Shorter than the
    /// longest write transaction and a late row can be missed.
    pub fn with_settle_ms(mut self, settle_ms: i64) -> CatchUpState {
        self.settle_ms = settle_ms.max(0);
        self
    }

    /// Read only the rows a `where` clause keeps (`{"sessionId": ".."}`).
    pub fn with_where(mut self, filter: Value) -> CatchUpState {
        self.filter = Some(filter);
        self
    }

    pub fn etype(&self) -> &str {
        &self.etype
    }

    /// The fence as it stands: what the next pass starts from.
    pub fn fence(&self) -> &SettledFence {
        &self.fence
    }

    /// Whether this pass has read to the end.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Start another pass, from the fence: after a reconnect, or to pick up
    /// what has arrived since.
    pub fn begin_pass(&mut self) {
        self.position = None;
        self.fence_follows = true;
        self.finished = false;
    }

    fn query(&self, mut dollar: Map<String, Value>) -> Value {
        if let Some(filter) = &self.filter {
            dollar.insert("where".to_string(), filter.clone());
        }
        let mut form = Map::new();
        form.insert("$".to_string(), Value::Object(dollar));
        let mut query = Map::new();
        query.insert(self.etype.clone(), Value::Object(form));
        Value::Object(query)
    }

    /// The newest row there is, to learn how far the server's clock has got
    /// before the first page is read: tell [`CatchUpState::note_newest`] its
    /// creation time. Without it a first pass can settle no more than its
    /// first page, since each page only shows the clock as far as its own
    /// last row.
    pub fn probe_query(&self) -> Value {
        let mut dollar = Map::new();
        dollar.insert("order".to_string(), json!({"serverCreatedAt": "desc"}));
        dollar.insert("first".to_string(), json!(1));
        self.query(dollar)
    }

    /// The server's clock has reached `created_at_ms`: a row created then
    /// exists.
    pub fn note_newest(&mut self, created_at_ms: i64) {
        if self.fence.newest_seen_ms.is_none_or(|seen| created_at_ms > seen) {
            self.fence.newest_seen_ms = Some(created_at_ms);
        }
    }

    /// The next page of this pass: oldest first, `page_size` rows, after
    /// where the pass has read to (the fence, for a pass's first page).
    pub fn next_query(&self) -> Value {
        let mut dollar = Map::new();
        dollar.insert("order".to_string(), json!({"serverCreatedAt": "asc"}));
        dollar.insert("first".to_string(), json!(self.page_size));
        if let Some(after) = self.position.as_ref().or(self.fence.cursor.as_ref()) {
            dollar.insert("after".to_string(), after.to_json());
        }
        self.query(dollar)
    }

    /// The live query to hold once a pass has finished: every row after the
    /// fence, oldest first. The unsettled rows are inside it, so the server
    /// refreshes it when a late transaction commits among them.
    pub fn tail_query(&self) -> Value {
        let mut dollar = Map::new();
        dollar.insert("order".to_string(), json!({"serverCreatedAt": "asc"}));
        if let Some(after) = &self.fence.cursor {
            dollar.insert("after".to_string(), after.to_json());
        }
        self.query(dollar)
    }

    /// Take the page the server sent for [`CatchUpState::next_query`]: its
    /// rows oldest first, its page info, and the transaction and ISN the
    /// result reached. Returns the fence to save with the page's rows.
    pub fn apply_page(
        &mut self,
        rows: &[PageRow],
        page_info: &PageInfo,
        processed_tx_id: Option<i64>,
        processed_isn: Option<&str>,
    ) -> Result<Advance, CatchUpError> {
        if page_info.has_next_page && page_info.end_cursor.is_none() {
            return Err(CatchUpError::NextPageWithoutCursor {
                etype: self.etype.clone(),
            });
        }
        if rows.windows(2).any(|pair| pair[0].created_at_ms > pair[1].created_at_ms) {
            return Err(CatchUpError::OutOfOrder {
                etype: self.etype.clone(),
            });
        }

        // How far the server's clock is known to have got when this page was
        // read: the newest row anyone has shown this reader.
        if let Some(newest) = rows.last() {
            self.note_newest(newest.created_at_ms);
        }
        if let Some(end) = &page_info.end_cursor {
            self.note_newest(end.created_at_ms());
        }

        if self.fence_follows && !rows.is_empty() {
            let settled_until = self.fence.newest_seen_ms.unwrap_or(i64::MIN).saturating_sub(self.settle_ms);
            let settled = rows.partition_point(|row| row.created_at_ms <= settled_until);
            // The attribute a cursor of this order names: the entity type's
            // `id`. Any cursor the server gave carries it.
            let id_attr = [&page_info.end_cursor, &page_info.start_cursor, &self.fence.cursor]
                .into_iter()
                .flatten()
                .map(|cursor| cursor.attr_id().to_string())
                .next();
            match (settled.checked_sub(1).map(|last| &rows[last]), id_attr) {
                (Some(row), Some(id_attr)) => {
                    self.fence.cursor = Some(Cursor::of_row(id_attr, row.id.clone(), row.created_at_ms));
                }
                // Settled rows and no cursor to name them by: the fence
                // stays, and the next pass reads them again.
                (Some(_), None) => self.fence_follows = false,
                (None, _) => {}
            }
            if settled < rows.len() {
                // From here on the rows were read before they settled.
                self.fence_follows = false;
            }
        }

        if let Some(tx_id) = processed_tx_id {
            if self.fence.processed_tx_id.is_none_or(|held| tx_id > held) {
                self.fence.processed_tx_id = Some(tx_id);
            }
        }
        if let Some(isn) = processed_isn {
            self.fence.processed_isn = Some(isn.to_string());
        }

        if let Some(end) = &page_info.end_cursor {
            self.position = Some(end.clone());
        }
        self.finished = !page_info.has_next_page;
        Ok(Advance {
            fence: self.fence.clone(),
            more: !self.finished,
        })
    }
}

// ---------------------------------------------------------------------------
// Through a client
// ---------------------------------------------------------------------------

/// One page of a catch-up read, handed to the caller to apply.
#[derive(Debug, Clone)]
pub struct Page {
    /// The page's rows, shared with the client's store.
    pub data: QueryData,
    /// Each row's id and creation time, oldest first.
    pub rows: Vec<PageRow>,
    pub page_info: PageInfo,
    /// The fence to save in the same transaction that applies these rows.
    pub fence: SettledFence,
}

/// What a pass read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CatchUpSummary {
    pub pages: usize,
    pub rows: usize,
}

/// The id and creation time of every row of `etype` in a result.
pub fn page_rows(data: &QueryData, etype: &str) -> Vec<PageRow> {
    let Some(rows) = data.snapshot().and_then(|snapshot| snapshot.rows(etype)) else {
        return Vec::new();
    };
    (0..rows.len())
        .filter_map(|index| {
            Some(PageRow {
                id: rows.id(index)?,
                created_at_ms: rows.created_at(index)?,
            })
        })
        .collect()
}

/// Ask the server for `query` once and return its answer: a result the
/// server sent in this session, never rows read back from disk. While the
/// server fails it in passing, the client asks again.
async fn ask(reactor: &Reactor, etype: &str, query: &Value, timeout: Duration) -> Result<QueryData, CatchUpError> {
    let mut results = reactor.subscribe(query.clone()).await;
    let answer = tokio::time::timeout(timeout, async {
        loop {
            let state = results.borrow_and_update().clone();
            match (state.failure(), state.query_data()) {
                (Some(why), _) if why.means != Failure::Transient => {
                    return Err(CatchUpError::Refused {
                        etype: etype.to_string(),
                        message: why.to_string(),
                    })
                }
                (None, Some(data)) if data.from_server() => return Ok(data.clone()),
                _ => {}
            }
            if results.changed().await.is_err() {
                return Err(CatchUpError::Stopped("the client stopped".to_string()));
            }
        }
    })
    .await;
    reactor.unsubscribe(query).await;
    answer.unwrap_or_else(|_| {
        Err(CatchUpError::TimedOut {
            etype: etype.to_string(),
            waited: timeout,
        })
    })
}

/// Read one pass: every page from the fence to the end, each handed to
/// `apply` with the fence to save with it.
///
/// `apply` is where the caller writes the page's rows wherever it keeps them
/// and saves `page.fence` in the same transaction. An error from it stops
/// the pass; the fence the caller last saved is where the next pass starts.
///
/// Each page is asked for once and waited for up to `timeout`. A client that
/// is offline does not answer: the pass ends with
/// [`CatchUpError::TimedOut`], and is begun again when the client is back.
pub async fn catch_up<F, Fut>(
    reactor: &Reactor,
    state: &mut CatchUpState,
    timeout: Duration,
    mut apply: F,
) -> Result<CatchUpSummary, CatchUpError>
where
    F: FnMut(Page) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    state.begin_pass();
    let etype = state.etype().to_string();

    // How far the server's clock has got, from the newest row there is.
    let newest = ask(reactor, &etype, &state.probe_query(), timeout).await?;
    if let Some(end) = newest.page_info(&etype).and_then(|page| page.end_cursor) {
        state.note_newest(end.created_at_ms());
    }

    let mut summary = CatchUpSummary::default();
    loop {
        let data = ask(reactor, &etype, &state.next_query(), timeout).await?;
        let rows = page_rows(&data, &etype);
        let page_info = data.page_info(&etype).unwrap_or_default();
        let advance = state.apply_page(&rows, &page_info, data.processed_tx_id(), data.processed_isn())?;
        summary.pages += 1;
        summary.rows += rows.len();
        apply(Page {
            data,
            rows,
            page_info,
            fence: advance.fence,
        })
        .await
        .map_err(CatchUpError::Stopped)?;
        if !advance.more {
            return Ok(summary);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, at: i64) -> PageRow {
        PageRow {
            id: id.to_string(),
            created_at_ms: at,
        }
    }

    fn page(rows: &[PageRow], more: bool) -> PageInfo {
        let cursor = |row: &PageRow| Cursor::of_row("a-id", row.id.clone(), row.created_at_ms);
        PageInfo {
            start_cursor: rows.first().map(cursor),
            end_cursor: rows.last().map(cursor),
            has_next_page: more,
            has_previous_page: false,
        }
    }

    #[test]
    fn the_queries_are_ordered_by_the_servers_clock_and_nothing_else() {
        let mut state = CatchUpState::new("lines", 100).with_where(json!({"sessionId": "s-1"}));
        assert_eq!(
            state.next_query(),
            json!({"lines": {"$": {"order": {"serverCreatedAt": "asc"}, "first": 100, "where": {"sessionId": "s-1"}}}})
        );
        assert_eq!(
            state.probe_query(),
            json!({"lines": {"$": {"order": {"serverCreatedAt": "desc"}, "first": 1, "where": {"sessionId": "s-1"}}}})
        );

        // Once a page is read, the next starts after its end; the tail starts at the fence.
        let rows = [row("l1", 1_000), row("l2", 50_000)];
        state.apply_page(&rows, &page(&rows, true), Some(7), Some("0/1/A")).unwrap();
        assert_eq!(state.next_query()["lines"]["$"]["after"], json!(["l2", "a-id", "l2", 50_000]));
        assert_eq!(state.tail_query()["lines"]["$"]["after"], json!(["l1", "a-id", "l1", 1_000]));
        assert!(state.tail_query()["lines"]["$"].get("first").is_none());
        assert!(state.next_query()["lines"]["$"].get("offset").is_none());
    }

    #[test]
    fn a_fence_is_text_that_reads_back() {
        let fence = SettledFence {
            cursor: Some(Cursor::of_row("a-id", "l1", 1_000)),
            newest_seen_ms: Some(50_000),
            processed_tx_id: Some(7),
            processed_isn: Some("0/1/A".to_string()),
        };
        assert_eq!(SettledFence::from_text(&fence.to_text()), Some(fence));
        assert_eq!(SettledFence::from_text("not a fence"), None);
        assert_eq!(SettledFence::from_text("{}"), Some(SettledFence::default()));
    }

    #[test]
    fn a_next_page_with_no_cursor_to_read_it_from_is_an_error() {
        let mut state = CatchUpState::new("lines", 2);
        let hidden = PageInfo {
            has_next_page: true,
            ..PageInfo::default()
        };
        assert_eq!(
            state.apply_page(&[], &hidden, None, None),
            Err(CatchUpError::NextPageWithoutCursor {
                etype: "lines".to_string()
            })
        );
        // The fence did not move, and an empty last page is simply the end.
        assert_eq!(state.fence(), &SettledFence::default());
        let end = state.apply_page(&[], &PageInfo::default(), None, None).unwrap();
        assert!(!end.more && state.is_finished());
    }
}
