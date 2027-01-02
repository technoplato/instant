//! The client's store on disk, in one SQLite file.
//!
//! ```text
//!   Store::write(|tx| ..)      one transaction: all of it lands, or none
//!     ├─ outbox                writes the server has not passed yet, one row
//!     │                        each
//!     ├─ refused               writes the server refused, out of the line
//!     ├─ queries + entities    each query's last result, one row per entity,
//!     │                        rewritten only where the result changed
//!     ├─ attrs                 the attribute catalog
//!     ├─ local ids, user, write streams
//!     └─ quarantined, migrated what a store of the Swift client's held
//!                              ([`migrate_from_swift_sqlite`])
//! ```
//!
//! This is part of the client, not a library beside it: a client that is to
//! work with no network needs its writes and its rows on disk, so the engine
//! that keeps them ships with it. The SQL stays in this folder. A write's
//! steps and an attribute are text it stores and hands back; a result's
//! entities are bytes ([`codec`]) that only the codec reads.
//!
//! What the schema guarantees, so that no caller has to remember it:
//!
//! 1. **Every change is a transaction.** There is no method that writes
//!    outside [`Store::write`], so a crash leaves each write whole or absent.
//! 2. **A refused write is not in the outbox.** [`Tx::refuse`] moves it to its
//!    own table in the same transaction: it is never sent again by a replay,
//!    and the writes made after it are not held behind it.
//! 3. **Reading refusals costs what the page costs.** The count is one stored
//!    number kept by triggers. A page is a bounded read of summaries
//!    ([`PageLimit`]). A write's body sits in another table and is read by id.
//! 4. **Supersession is recorded when it happens.** When a later write is
//!    accepted, the refused slots it covers are marked in that transaction.
//!    Nothing is worked out at read time, and the record outlives the accepted
//!    write, which leaves the outbox soon after.
//! 5. **A file belongs to one app on one server** ([`Store::bind`]), so a
//!    client pointed elsewhere cannot replay one server's writes to another.
//!
//! What it costs, so that keeping rows on disk does not slow a client down:
//!
//! - A result that changed in one entity writes one entity
//!   ([`Tx::patch_query`]), whether the server sent a delta or restated the
//!   whole result.
//! - A write accepted while nothing is refused reads no slot and probes no
//!   refusal: the store keeps the number of open refusals in memory.
//! - Every statement on those paths is prepared once and kept.
//! - [`PersistMetrics`] counts the commits and the rows written, so a
//!   benchmark can hold these to a number.

pub(crate) mod answered;
mod body;
mod cache;
pub mod codec;
pub(crate) mod deciding;
pub mod device;
mod files;
mod found;
mod hand_back;
mod head;
mod inflate;
pub(crate) mod laid;
mod migrate_swift;
mod older_answers;
pub(crate) mod older_rows;
mod outbox;
pub mod page;
mod peer;
pub(crate) mod push;
mod schema;
mod swift_body;

pub use cache::{QueryMeta, StreamWriter};
pub use codec::{EncodedDiff, EntityRows, Loaded};
/// A stored write's steps, each number the one its digits say.
///
/// `serde_json` reads a long decimal the fast way and may land one unit in
/// the last place away from it, so a write read back with it could be sent
/// with a number its caller never wrote. `None` when `text` is not JSON.
pub fn read_steps(text: &str) -> Option<serde_json::Value> {
    swift_body::Json::parse(text).ok()?.to_value()
}

pub use peer::{xxh64, PeerApplied, PeerDeltaBuilder, PeerSegment, PeerView, PEER_FILE_MIN};
pub use migrate_swift::{
    migrate_from_swift_sqlite, migrate_from_swift_sqlite_for, migrate_from_swift_sqlite_with, HeldAside,
    MigratedWrite, QuarantinedWrite, SetAside, SwiftMigration, SwiftMigrationOptions, TAKING_BACK,
};
pub use hand_back::{HandBack, HandedAnswer, HandedFiles, HandedWrite, Stands};
pub use files::{bring_older_files, FileCopies, FileRecord, OlderFiles};
pub use older_rows::{bring_older_rows, swift_operations_rows, OlderRows};
pub use outbox::{
    Confirmed, HeldWrite, Made, NewWrite, OutboxRow, PageLimit, Refusal, RefusalKind,
    RefusedCounts, RefusedSummary, Resent, Slot, WriteAnswer, WriteState,
};

/// The steps the Swift client would send for `operations`, a write's
/// operations as that client codes them (`[{"insert":{"_0":{..}}}, ..]`), as
/// JSON text. Each attribute keeps the name that client gives it
/// (`todos/title`); [`crate::Reactor::enqueue_swift_operations_as`] names it
/// by the server's id.
///
/// This is the reading a migration gives a stored write
/// ([`migrate_from_swift_sqlite`]): a write made now and one brought across
/// are sent the same.
pub fn swift_operations_steps(operations: &str) -> std::result::Result<String, String> {
    let read = swift_body::Json::parse(operations)?;
    Ok(swift_body::lower(&read, &std::collections::HashSet::new())?.steps)
}

/// The size of a page in a file this build creates, in bytes: SQLite's own.
///
/// A commit appends every page it changed to the log, whole, so a line
/// written alone costs its pages and not its bytes: about three of 8,192, or
/// four of these. The tables that hold wide rows (an entity, a waiting
/// write) are ordinary ones, which keep a row of up to about a page in one
/// place; a table that is its own index (`WITHOUT ROWID`) keeps only a
/// quarter of a page so, and holds keys here. A file made with another page
/// size keeps it.
pub const PAGE_SIZE: u32 = 4096;

/// How many pages of the log are written before SQLite copies them into the
/// file (a checkpoint). SQLite's own number is 1,000.
pub const CHECKPOINT_PAGES: u32 = 4000;

/// The memory one connection may use for pages it has read, in KiB: 2 MiB.
pub const CACHE_KIB: i64 = 2048;

/// The version of the SQLite this crate runs on: the one compiled in
/// (`bundled-sqlite`), or the system's.
pub fn sqlite_version() -> &'static str {
    rusqlite::version()
}

/// How long a statement waits for another connection's lock: 10 s.
pub const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

use crate::counts::function_of;
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// What can go wrong in the store.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("SQLite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The file was made for another app or another server.
    #[error("this store belongs to {held}, not {asked}")]
    WrongOwner { held: String, asked: String },
    /// The file was written by a newer version of this crate.
    #[error("this store is at schema version {found}; this build reads up to {supported}")]
    NewerSchema { found: i64, supported: i64 },
    /// A caller asked for something the stored rows do not allow.
    #[error("{0}")]
    Invariant(String),
}

impl Error {
    /// Whether the same call may go well later with nothing done about the
    /// file: a device that is still locked, a disk that is full or does not
    /// answer, another connection in the way. It says nothing of what is in
    /// the file. A damaged one, or another app's, stays what it is.
    pub fn may_pass(&self) -> bool {
        use rusqlite::ErrorCode::*;
        let Error::Sqlite(rusqlite::Error::SqliteFailure(why, _)) = self else { return false };
        matches!(
            why.code,
            CannotOpen
                | PermissionDenied
                | AuthorizationForStatementDenied
                | ReadOnly
                | DatabaseBusy
                | DatabaseLocked
                | FileLockingProtocolFailed
                | OperationInterrupted
                | SystemIoFailure
                | DiskFull
                | OutOfMemory
        )
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// The time in milliseconds since 1970. A test puts its own in.
pub type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// How hard a commit is pushed to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    /// Every commit is synced before it returns (`synchronous = FULL`). A
    /// write that was acknowledged survives a power cut.
    #[default]
    Full,
    /// Commits are synced at checkpoints (`synchronous = NORMAL`), and a
    /// checkpoint asks the drive itself to write what it holds
    /// (`checkpoint_fullfsync = ON`, `F_FULLFSYNC` on Apple's systems). A
    /// crash of the process loses nothing; a power cut can lose the commits
    /// since the last checkpoint, never corrupt the file.
    ///
    /// These are the settings Apple's own SQLite gives a WAL file, so a store
    /// opened this way does the disk work an app using the system's SQLite
    /// does.
    Normal,
}

/// The settings a store's connection runs with, read back from SQLite
/// ([`Tx::settings`]): what was asked for is not always what a file allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Bytes in a page of this file.
    pub page_size: i64,
    /// `wal`, or `memory` for a store that is not a file.
    pub journal_mode: String,
    /// 1 is NORMAL, 2 is FULL.
    pub synchronous: i64,
    /// Whether a checkpoint asks the drive to write what it holds.
    pub checkpoint_fullfsync: bool,
    /// Pages of the log written before a checkpoint.
    pub wal_autocheckpoint: i64,
    /// The page cache: negative is KiB, positive is pages.
    pub cache_size: i64,
    /// 2 is memory.
    pub temp_store: i64,
    pub busy_timeout_ms: i64,
    pub foreign_keys: bool,
}

/// How many refused writes are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Retention {
    /// Every refusal stays until a caller discards it or sends it again.
    #[default]
    KeepAll,
    /// At most `rows` refusals, as far as `when_full` allows.
    KeepNewest { rows: u32, when_full: WhenFull },
}

/// What may be removed when there are more refusals than the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenFull {
    /// Only refusals a later accepted write has fully covered, oldest first.
    /// A refusal nothing covers is the only copy of what was written, so it
    /// stays even over the limit.
    RetireSuperseded,
    /// Superseded ones first, then the oldest of the rest. This drops writes
    /// the server never took.
    RetireOldest,
}

/// Which query results stay on the disk: those used last, for as long as
/// they pass none of these limits. A query that is subscribed keeps its
/// result whatever they say.
///
/// By default they are the TypeScript client's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeptResults {
    /// How many.
    pub results: usize,
    /// How many triples they hold together.
    pub triples: u64,
    /// For how long one that nobody uses.
    pub unused_ms: i64,
}

impl Default for KeptResults {
    fn default() -> Self {
        KeptResults { results: 1_000, triples: 1_000_000, unused_ms: 52 * 7 * 24 * 60 * 60 * 1_000 }
    }
}

/// How a store is opened.
#[derive(Clone, Default)]
pub struct OpenOptions {
    pub durability: Durability,
    pub refused: Retention,
    /// The clock, when a test needs to set the time. The system's otherwise.
    pub clock: Option<ClockFn>,
    /// The file system SQLite goes through, by the name it is registered
    /// under in this process (`sqlite3_vfs`): one of the host's that counts
    /// what is read and written, say. SQLite's own otherwise, and when there
    /// is none of that name: a store opens whoever counts.
    pub vfs: Option<String>,
}

/// What the store has written since it was opened. Read it before and after
/// a piece of work ([`PersistMetrics::since`]) to learn what that work cost
/// the disk. Only what a commit kept is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PersistMetrics {
    /// Transactions committed: each is one append to the log, and with
    /// [`Durability::Full`] one sync of the disk. One that found nothing to
    /// change appends nothing, and is not among them.
    pub commits: u64,
    /// Entities of query results written (new or changed).
    pub entity_upserts: u64,
    /// Entities of query results removed.
    pub entity_deletes: u64,
    /// Bytes of entity ids and entity data written.
    pub blob_bytes_written: u64,
    /// Writes put in the outbox.
    pub outbox_enqueues: u64,
    /// Writes marked accepted.
    pub outbox_confirms: u64,
    /// Writes removed from the outbox.
    pub outbox_removals: u64,
}

impl PersistMetrics {
    /// What was written between `earlier` and this reading.
    pub fn since(&self, earlier: &PersistMetrics) -> PersistMetrics {
        PersistMetrics {
            commits: self.commits - earlier.commits,
            entity_upserts: self.entity_upserts - earlier.entity_upserts,
            entity_deletes: self.entity_deletes - earlier.entity_deletes,
            blob_bytes_written: self.blob_bytes_written - earlier.blob_bytes_written,
            outbox_enqueues: self.outbox_enqueues - earlier.outbox_enqueues,
            outbox_confirms: self.outbox_confirms - earlier.outbox_confirms,
            outbox_removals: self.outbox_removals - earlier.outbox_removals,
        }
    }
}

/// What some work wrote to the disk.
///
/// A page is written to the log for each commit that changed it, whole, and
/// to a temporary file for a table that is only for the moment. What a
/// checkpoint copies from the log into the file later is not among them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Written {
    /// Transactions that could write, kept or undone.
    pub transactions: u64,
    /// Pages SQLite wrote for them ([`PAGE_SIZE`]).
    pub pages: u64,
}

/// The counters behind [`PersistMetrics`], shared between the store and
/// whoever reads them from another thread. Added to once per commit.
#[derive(Debug, Default)]
pub(crate) struct Meters {
    /// What each kind of work wrote, under the name of the function it is
    /// written in.
    written: Mutex<BTreeMap<String, Written>>,
    commits: AtomicU64,
    entity_upserts: AtomicU64,
    entity_deletes: AtomicU64,
    blob_bytes_written: AtomicU64,
    outbox_enqueues: AtomicU64,
    outbox_confirms: AtomicU64,
    outbox_removals: AtomicU64,
}

impl Meters {
    fn add(&self, n: &PersistMetrics) {
        let add = |cell: &AtomicU64, by: u64| {
            if by != 0 {
                cell.fetch_add(by, Ordering::Relaxed);
            }
        };
        add(&self.commits, n.commits);
        add(&self.entity_upserts, n.entity_upserts);
        add(&self.entity_deletes, n.entity_deletes);
        add(&self.blob_bytes_written, n.blob_bytes_written);
        add(&self.outbox_enqueues, n.outbox_enqueues);
        add(&self.outbox_confirms, n.outbox_confirms);
        add(&self.outbox_removals, n.outbox_removals);
    }

    /// A transaction of this work's is over, and SQLite wrote these pages for
    /// it.
    fn wrote(&self, work: &str, pages: u64) {
        let mut written = self.written.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let of_this = crate::counts::under(&mut written, work);
        of_this.transactions += 1;
        of_this.pages += pages;
    }

    /// What each kind of work wrote.
    pub(crate) fn written(&self) -> BTreeMap<String, Written> {
        self.written.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    pub(crate) fn read(&self) -> PersistMetrics {
        let get = |cell: &AtomicU64| cell.load(Ordering::Relaxed);
        PersistMetrics {
            commits: get(&self.commits),
            entity_upserts: get(&self.entity_upserts),
            entity_deletes: get(&self.entity_deletes),
            blob_bytes_written: get(&self.blob_bytes_written),
            outbox_enqueues: get(&self.outbox_enqueues),
            outbox_confirms: get(&self.outbox_confirms),
            outbox_removals: get(&self.outbox_removals),
        }
    }
}

/// Numbers the store keeps in memory so that the common path reads nothing
/// to learn them ([`Tx::work_out`]). Each is a count of rows; a transaction
/// works on its own copy, which replaces the store's only when the
/// transaction commits.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Known {
    /// Refusals held.
    pub(crate) refusals: u64,
    /// Refusals a later accepted write could still cover: those held less
    /// those already superseded. While it is 0, accepting a write has
    /// nothing to mark.
    pub(crate) open_refusals: u64,
    /// Queries a result is stored for.
    pub(crate) queries: u64,
    /// Triples those results hold together, once somebody has asked
    /// ([`Tx::stored_triples`]).
    pub(crate) triples: Option<u64>,
    /// Frames from a trusted peer held over results, or more: a result
    /// removed takes its frames with it uncounted. While it is 0 no result
    /// has one, and nothing is read to learn that.
    pub(crate) peer_segments: u64,
    /// The number the next write in the line gets: higher than any the file
    /// names, a waiting write's, a refused one's or the last a server may
    /// have been given.
    pub(crate) next_seq: i64,
    /// The latest time a write in the line says it was made.
    pub(crate) last_made: i64,
}

/// A store file's pages, as SQLite counts them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilePages {
    /// Bytes a page.
    pub page_size: i64,
    /// Pages in the file, free ones among them.
    pub page_count: i64,
    /// Pages no row is on: a later write uses them, and only a `VACUUM`
    /// gives them back to the file system.
    pub free_page_count: i64,
    /// SQLite's `auto_vacuum`: 0 none, 1 full, 2 incremental.
    pub auto_vacuum: i64,
}

/// How many statements a connection keeps prepared. Every statement of the
/// outbox and the cache fits, so none is parsed twice.
const STATEMENTS_KEPT: usize = 128;

/// One SQLite file, opened for one client.
///
/// Another client may have the same file open, in this process or in another
/// one. Each reads and writes it as the other left it.
pub struct Store {
    conn: Connection,
    clock: ClockFn,
    refused: Retention,
    /// The state of the file that everything below about its rows was worked
    /// out from ([`version`]). `None` when it has to be worked out.
    seen: Option<i64>,
    known: Known,
    meters: Arc<Meters>,
    /// How many pages SQLite had written when that was last counted.
    pages_counted: i64,
    /// Where a peer's large frames are kept ([`peer`]): a folder beside the
    /// file. `None` for a store in memory.
    peer_dir: Option<PathBuf>,
    durability: Durability,
    /// The names the device's rows use ([`device`]), read once.
    names: device::Names,
    /// The unanswered writes, laid over those rows as they were last read.
    laid: laid::Laid,
    /// What reads of those rows handed over beside the server's answers.
    beside: answered::Beside,
    /// The older store whose rows are being brought, for an entity of it
    /// that has not come ([`older_rows`]).
    behind: older_rows::Behind,
    /// How many rows the run ([`found`]) holds when it next is worth putting
    /// into the tables between two jobs.
    run_is_long_at: u64,
}

/// SQLite's number for the state of the file: it moves when another
/// connection changes the file, and not for what this one commits. Inside a
/// transaction it is that of the state the transaction sees.
fn version(conn: &Connection) -> Result<i64> {
    Ok(conn.prepare_cached("PRAGMA data_version")?.query_row((), |r| r.get(0))?)
}

/// Whether SQLite has a file system of this name in this process.
fn is_registered(vfs: &str) -> bool {
    std::ffi::CString::new(vfs).is_ok_and(|name| {
        // SAFETY: the name ends in a zero byte and lives through the call,
        // which only compares it with the names it has.
        !unsafe { rusqlite::ffi::sqlite3_vfs_find(name.as_ptr()) }.is_null()
    })
}

/// The first dozen of these writes' ids, for a line of the log: enough to
/// find the rest by.
pub(crate) fn a_dozen<'a>(ids: impl IntoIterator<Item = &'a str>) -> String {
    ids.into_iter().take(12).collect::<Vec<_>>().join(",")
}

/// The system's clock, in milliseconds since 1970.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Store {
    /// Open the file at `path`, creating it and its tables when it is new.
    pub fn open(path: impl AsRef<Path>, options: OpenOptions) -> Result<Store> {
        let peer_dir = peer::frames_dir(path.as_ref());
        let conn = Self::connect(path.as_ref(), options.vfs.as_deref())?;
        // Before anything else is read: every table's first page, at once.
        head::read_head(&conn);
        Self::size_pages(&conn)?;
        Self::log_ahead(&conn)?;
        Self::prepare(conn, options, peer_dir)
    }

    /// Open the file, through the host's file system when it named one.
    fn connect(path: &Path, vfs: Option<&str>) -> Result<Connection> {
        if let Some(name) = vfs {
            if is_registered(name) {
                return Ok(Connection::open_with_flags_and_vfs(path, OpenFlags::default(), name)?);
            }
            tracing::warn!("instant-client: SQLite has no file system named {name:?}; the store opens through its own");
        }
        Ok(Connection::open(path)?)
    }

    /// A store in memory, for tests and for a client that keeps nothing.
    pub fn open_in_memory() -> Result<Store> {
        Self::open_in_memory_with(OpenOptions::default())
    }

    pub fn open_in_memory_with(options: OpenOptions) -> Result<Store> {
        let conn = Connection::open_in_memory()?;
        Self::size_pages(&conn)?;
        Self::prepare(conn, options, None)
    }

    /// WAL: a reader never blocks the writer, and a commit appends to one
    /// file instead of rewriting pages in place.
    ///
    /// The file says so once and for all, and the client that writes that
    /// down needs the file to itself for the moment. When several open a new
    /// file at once, SQLite tells the others "locked" without the wait it
    /// gives every other statement, so it is made here, as long.
    fn log_ahead(conn: &Connection) -> Result<()> {
        let asked = std::time::Instant::now();
        loop {
            match conn.pragma_update(None, "journal_mode", "WAL") {
                Err(rusqlite::Error::SqliteFailure(why, _))
                    if why.code == rusqlite::ErrorCode::DatabaseBusy && asked.elapsed() < BUSY_TIMEOUT =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                done => return Ok(done?),
            }
        }
    }

    /// Ask for pages of [`PAGE_SIZE`] bytes. This decides the size only for a
    /// file with nothing in it yet, and only when asked before the file is
    /// put in WAL mode: a file that holds pages keeps the size they have.
    fn size_pages(conn: &Connection) -> Result<()> {
        conn.pragma_update(None, "page_size", PAGE_SIZE)?;
        Ok(())
    }

    fn prepare(conn: Connection, options: OpenOptions, peer_dir: Option<PathBuf>) -> Result<Store> {
        match options.durability {
            Durability::Full => conn.pragma_update(None, "synchronous", "FULL")?,
            Durability::Normal => {
                conn.pragma_update(None, "synchronous", "NORMAL")?;
                conn.pragma_update(None, "checkpoint_fullfsync", "ON")?;
            }
        }
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // Sorting and temporary tables stay out of the file system, and the
        // page cache is held to 2 MiB: a client's store is small, and a phone
        // has better uses for memory.
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
        // The log is copied into the file every 4,000 pages, not every 1,000:
        // a checkpoint is where the syncing is done, so fewer of them is
        // fewer syncs for the same writes.
        conn.pragma_update(None, "wal_autocheckpoint", CHECKPOINT_PAGES)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        // A kept statement is compiled once. SQLite would else make its plan
        // by what is bound to it, by a limit too since 3.47, and make it anew
        // at the next use. No partial index here is found by a bound value.
        conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
        conn.set_prepared_statement_cache_capacity(STATEMENTS_KEPT);
        let mut store = Store {
            conn,
            clock: options.clock.unwrap_or_else(|| Arc::new(now_ms)),
            refused: options.refused,
            seen: None,
            known: Known::default(),
            meters: Arc::new(Meters::default()),
            pages_counted: 0,
            peer_dir,
            durability: options.durability,
            names: device::Names::default(),
            laid: laid::Laid::default(),
            beside: answered::Beside::default(),
            behind: older_rows::Behind::default(),
            run_is_long_at: found::LONG_AT_FIRST,
        };
        schema::migrate(&mut store.conn)?;
        store.count_pages("open");
        // The first transaction works out what is kept in memory of the file.
        store.read(|_| Ok(()))?;
        // The rule may be new to this file, or stricter than the one it was
        // last opened under. Asked only when it could remove a row, so an
        // open that has nothing to retire writes nothing.
        let superseded = store.known.refusals - store.known.open_refusals;
        let due = match store.refused {
            Retention::KeepAll => false,
            Retention::KeepNewest { rows, when_full } => {
                store.known.refusals > u64::from(rows)
                    && (when_full == WhenFull::RetireOldest || superseded > 0)
            }
        };
        if due {
            store.write(|tx| tx.apply_retention())?;
        }
        Ok(store)
    }

    /// Say whose store this is. The first call writes it down; every later
    /// one must name the same app and server, or it fails and nothing in the
    /// file is touched.
    pub fn bind(&mut self, app_id: &str, origin: &str) -> Result<()> {
        self.write(|tx| tx.bind(app_id, origin))
    }

    /// Run `f` in one transaction. It commits when `f` returns `Ok`; any
    /// error undoes everything `f` did.
    pub fn write<T>(&mut self, f: impl FnOnce(&mut Tx<'_>) -> Result<T>) -> Result<T> {
        self.write_as(function_of(&f), |tx| match f(tx) {
            Ok(value) => (Ok(value), true),
            Err(error) => (Err(error), false),
        })?
    }

    /// [`Store::write`] for a caller that decides at the end: `f` returns its
    /// value and whether to keep what it did. Undoing is not an error here.
    pub fn write_if<T>(&mut self, f: impl FnOnce(&mut Tx<'_>) -> (T, bool)) -> Result<T> {
        self.write_as(function_of(&f), f)
    }

    /// [`Store::write_if`], with what it writes counted as this work's.
    pub(crate) fn write_as<T>(&mut self, work: &str, f: impl FnOnce(&mut Tx<'_>) -> (T, bool)) -> Result<T> {
        let ended = self.transact(TransactionBehavior::Immediate, f);
        self.count_pages(work);
        ended
    }

    /// Count the pages written since the last time as this work's.
    fn count_pages(&mut self, work: &str) {
        let now = self.pages_written();
        self.meters.wrote(work, (now - self.pages_counted).try_into().unwrap_or(0));
        self.pages_counted = now;
    }

    /// How many pages SQLite has written for this connection, to the log or to
    /// a temporary file, since it opened (`SQLITE_DBSTATUS_CACHE_WRITE`).
    fn pages_written(&self) -> i64 {
        let (mut now, mut high) = (0, 0);
        // SAFETY: the connection is open for as long as `self` is borrowed,
        // and SQLite writes two integers through the two pointers.
        unsafe {
            rusqlite::ffi::sqlite3_db_status(
                self.conn.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
                &mut now,
                &mut high,
                0,
            );
        }
        i64::from(now)
    }

    /// Run `f` against one consistent view of the store. Nothing it does is
    /// kept, and the file is not locked for it.
    pub fn read<T>(&mut self, f: impl FnOnce(&mut Tx<'_>) -> Result<T>) -> Result<T> {
        self.transact(TransactionBehavior::Deferred, |tx| (f(tx), false))?
    }

    /// Run `f` in one transaction, and keep what it did when it says to.
    ///
    /// `f` finds in memory what the store keeps there of the file. When
    /// another connection changed the file since, the transaction works that
    /// out again first, from the state it sees and holds to its end: whatever
    /// anybody does meanwhile, `f` never reads one state and remembers
    /// another. That much is kept even when nothing `f` did is.
    fn transact<T>(&mut self, how: TransactionBehavior, f: impl FnOnce(&mut Tx<'_>) -> (T, bool)) -> Result<T> {
        let writes = matches!(how, TransactionBehavior::Immediate);
        let tx = self.conn.transaction_with_behavior(how)?;
        let version = version(&tx)?;
        let changes = tx.total_changes();
        let stale = self.seen != Some(version);
        let mut tx = Tx {
            tx,
            version,
            now: (self.clock)(),
            refused: self.refused,
            known: self.known,
            counts: PersistMetrics::default(),
            retired: Vec::new(),
            files: peer::PeerFiles::new(
                self.peer_dir.as_deref(),
                self.durability == Durability::Full,
            ),
            names: &mut self.names,
            laid: &mut self.laid,
            beside: &mut self.beside,
            behind: &mut self.behind,
        };
        if stale {
            self.seen = None;
            tx.work_out()?;
            tx.tx.execute_batch("SAVEPOINT worked_out")?;
            self.known = tx.known;
        }
        let (value, keep) = f(&mut tx);
        let Tx {
            tx,
            known,
            mut counts,
            retired,
            files,
            names,
            laid,
            beside,
            behind,
            ..
        } = tx;
        let has_written = tx.total_changes() != changes;
        let ended = if keep {
            tx.commit()
        } else if stale {
            tx.execute_batch("ROLLBACK TO worked_out").and_then(|()| tx.commit())
        } else {
            // Dropped, it is rolled back.
            drop(tx);
            Ok(())
        };
        if ended.is_ok() {
            self.seen = Some(version);
            if keep {
                files.committed();
                self.known = known;
                counts.commits = u64::from(has_written);
                self.meters.add(&counts);
                outbox::say_retired(&retired);
                return Ok(value);
            }
        }
        // A file it wrote for a peer's frame goes with what it did, and so
        // does a name it added.
        files.undone();
        if writes {
            names.forget();
            laid.forget();
            beside.undone();
            behind.undone();
        }
        match ended {
            Err(error) if keep => Err(error.into()),
            // What `f` says stands. With an error, SQLite undid what was
            // worked out as well, and the next transaction does it again.
            _ => Ok(value),
        }
    }

    /// What the store has written since it was opened.
    pub fn metrics(&self) -> PersistMetrics {
        self.meters.read()
    }

    /// The file's pages as SQLite counts them: four reads of its header.
    pub fn file_pages(&self) -> Result<FilePages> {
        let number = |pragma: &str| -> Result<i64> {
            Ok(self.conn.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0))?)
        };
        Ok(FilePages {
            page_size: number("page_size")?,
            page_count: number("page_count")?,
            free_page_count: number("freelist_count")?,
            auto_vacuum: number("auto_vacuum")?,
        })
    }

    /// Write the file again without its free pages: one `VACUUM`, between
    /// two transactions. Returns the file's pages after it.
    ///
    /// SQLite reuses a free page before it grows the file and never gives
    /// one back by itself. The copy is built in a temporary file and written
    /// through the log, so the volume needs room for the live pages twice
    /// over meanwhile, and every write waits until it is done: a host runs
    /// it when the free pages are worth it and nothing else needs the store.
    /// The connection keeps at most 256 changed pages in memory while it
    /// runs, whatever it keeps otherwise.
    pub fn vacuum(&mut self) -> Result<FilePages> {
        let spill: i64 = self.conn.query_row("PRAGMA cache_spill", [], |r| r.get(0)).unwrap_or(0);
        let _ = self.conn.pragma_update(None, "cache_spill", 256);
        let done = self.conn.execute_batch("VACUUM");
        self.count_pages("vacuum");
        if spill > 0 {
            let _ = self.conn.pragma_update(None, "cache_spill", spill);
        }
        done?;
        // The file shrinks when the log is written back into it; a reader
        // that still holds an older view leaves that for a later checkpoint.
        let _ = self.conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()));
        self.file_pages()
    }

    /// What each kind of work has written since the store was opened, under
    /// the name of the function it is written in.
    pub fn written(&self) -> BTreeMap<String, Written> {
        self.meters.written()
    }

    pub(crate) fn meters(&self) -> Arc<Meters> {
        self.meters.clone()
    }
}

/// An open transaction. Every operation of the store is a method of this, so
/// none can run outside one.
pub struct Tx<'a> {
    pub(crate) tx: rusqlite::Transaction<'a>,
    /// The state of the file it sees ([`version`]).
    version: i64,
    /// The time this transaction started.
    pub(crate) now: i64,
    pub(crate) refused: Retention,
    /// The store's [`Known`] as this transaction leaves it.
    pub(crate) known: Known,
    /// What this transaction has written so far.
    pub(crate) counts: PersistMetrics,
    /// The refusals it has let go of, which is said once they are gone from
    /// the disk.
    pub(crate) retired: Vec<outbox::Retired>,
    /// The files of a peer's large frames this transaction wrote and forgot.
    pub(crate) files: peer::PeerFiles<'a>,
    /// The names the device's rows use, kept between transactions.
    pub(crate) names: &'a mut device::Names,
    pub(crate) laid: &'a mut laid::Laid,
    pub(crate) beside: &'a mut answered::Beside,
    pub(crate) behind: &'a mut older_rows::Behind,
}

impl Tx<'_> {
    /// Run a statement that returns nothing, prepared once and kept. Returns
    /// how many rows it changed.
    pub(crate) fn exec(&self, sql: &str, params: impl rusqlite::Params) -> Result<usize> {
        Ok(self.tx.prepare_cached(sql)?.execute(params)?)
    }

    /// Read one row with a statement prepared once and kept. `None` when
    /// there is no row.
    pub(crate) fn row<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Option<T>> {
        optional(self.tx.prepare_cached(sql)?.query_row(params, read))
    }

    /// Work out from the file's rows what the store keeps of them in memory,
    /// so as not to read it for every job: the names and the counts, and what
    /// finds an entity ([`found`]) and a waiting write ([`outbox`]).
    fn work_out(&mut self) -> Result<()> {
        // A newer build may have the file open as well.
        schema::version(&self.tx)?;
        self.names.forget();
        self.laid.forget();
        self.behind.undone();
        self.gather_again()?;
        let (newest, last_made) = self.find_writes()?;
        let given = self.known.next_seq;
        self.known = self.count_known()?;
        self.known.next_seq = self.known.next_seq.max(newest + 1).max(given);
        self.known.last_made = last_made;
        Ok(())
    }

    /// Whether the file is as it was when a transaction of this client's saw
    /// it at `version`, but for what this client itself did since.
    pub(crate) fn alone_since(&self, version: i64) -> bool {
        self.version == version
    }

    /// The state of the file this transaction sees, for [`Tx::alone_since`].
    pub(crate) fn version(&self) -> i64 {
        self.version
    }

    /// [`Known`], counted from the rows.
    fn count_known(&self) -> Result<Known> {
        let mut known = self.known;
        known.queries = self
            .row("SELECT COUNT(*) FROM queries", (), |r| r.get::<_, i64>(0))?
            .unwrap_or(0) as u64;
        known.triples = None;
        known.peer_segments = self
            .row("SELECT COUNT(*) FROM peer_segments", (), |r| r.get::<_, i64>(0))?
            .unwrap_or(0) as u64;
        self.read_refusal_counts(&mut known)?;
        known.next_seq = 1 + self
            .row(
                "SELECT MAX((SELECT COALESCE(MAX(seq), 0) FROM refused),
                            (SELECT value FROM counters WHERE name = 'offered'))",
                (),
                |r| r.get(0),
            )?
            .unwrap_or(0);
        Ok(known)
    }

    /// The two stored counts of refusals, into `known`.
    pub(crate) fn read_refusal_counts(&self, known: &mut Known) -> Result<()> {
        let (total, superseded) = self
            .row(
                "SELECT (SELECT value FROM counters WHERE name = 'refused'),
                        (SELECT value FROM counters WHERE name = 'refused_superseded')",
                (),
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )?
            .unwrap_or((0, 0));
        known.refusals = total as u64;
        known.open_refusals = (total - superseded).max(0) as u64;
        Ok(())
    }

    /// The settings this connection runs with, as SQLite reports them.
    pub fn settings(&self) -> Result<Settings> {
        let number = |pragma: &str| -> Result<i64> {
            Ok(self
                .tx
                .query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0))?)
        };
        Ok(Settings {
            page_size: number("page_size")?,
            journal_mode: self
                .tx
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))?,
            synchronous: number("synchronous")?,
            checkpoint_fullfsync: number("checkpoint_fullfsync")? != 0,
            wal_autocheckpoint: number("wal_autocheckpoint")?,
            cache_size: number("cache_size")?,
            temp_store: number("temp_store")?,
            busy_timeout_ms: number("busy_timeout")?,
            foreign_keys: number("foreign_keys")? != 0,
        })
    }

    /// [`Store::bind`], as a step of a transaction.
    pub fn bind(&mut self, app_id: &str, origin: &str) -> Result<()> {
        if !self.is_bound_to(app_id, origin)? {
            let asked = owner_of(app_id, origin);
            self.exec("INSERT INTO meta (key, value) VALUES ('owner', ?1)", [&asked])?;
        }
        Ok(())
    }

    /// Whether this store already says it is this app's on this server: what
    /// [`Tx::bind`] finds, read and not written. `false` for a store nobody
    /// has bound yet; an error for one bound to another app or server.
    pub fn is_bound_to(&self, app_id: &str, origin: &str) -> Result<bool> {
        bound_to(&self.tx, app_id, origin)
    }

    /// Run `f` as a step that can fail by itself: its error undoes what `f`
    /// did and leaves the rest of the transaction as it was. This is how many
    /// callers' jobs share one commit, and one sync of the disk.
    ///
    /// One name serves every depth: SQLite releases, and rolls back to, the
    /// newest savepoint of a name. So the three statements are fixed text,
    /// prepared once.
    pub fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.exec("SAVEPOINT step", ())?;
        let (known, counts, retired) = (self.known, self.counts, self.retired.len());
        match f(self) {
            Ok(value) => {
                self.exec("RELEASE step", ())?;
                Ok(value)
            }
            Err(error) => {
                self.known = known;
                self.counts = counts;
                self.retired.truncate(retired);
                // A name the step added is undone with it.
                self.names.forget();
                self.laid.forget();
                self.beside.undone();
                self.behind.undone();
                self.exec("ROLLBACK TO step", ())?;
                self.exec("RELEASE step", ())?;
                Err(error)
            }
        }
    }
}

/// [`Tx::is_bound_to`], of the store `conn` is open on.
pub(crate) fn bound_to(conn: &Connection, app_id: &str, origin: &str) -> Result<bool> {
    let asked = owner_of(app_id, origin);
    let held: Option<String> = optional(
        conn.prepare_cached("SELECT value FROM meta WHERE key = 'owner'")?.query_row((), |r| r.get(0)),
    )?;
    match held {
        Some(held) if held == asked => Ok(true),
        Some(held) => Err(Error::WrongOwner { held, asked }),
        None => Ok(false),
    }
}

/// How a store names its owner.
fn owner_of(app_id: &str, origin: &str) -> String {
    format!("app {app_id} on {origin}")
}

/// `QueryReturnedNoRows` as `None`.
pub(crate) fn optional<T>(result: rusqlite::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::Store;
    use rusqlite::StatementStatus;

    /// A kept statement is compiled once, whatever is bound to it. SQLite's
    /// planner looks at a value that is compared with a partial index's
    /// column, and since 3.47 at a limit. The plan it then makes is void as
    /// soon as another value is bound, or the same one again.
    #[test]
    fn a_kept_statement_is_compiled_once() {
        let store = Store::open_in_memory().unwrap();
        store
            .conn
            .execute_batch("CREATE TEMP TABLE some (n); CREATE INDEX temp.few ON some (n) WHERE n < 10")
            .unwrap();
        for sql in ["SELECT n FROM some WHERE n < ?1", "SELECT n FROM some LIMIT ?1"] {
            for most in 1..=5 {
                let mut kept = store.conn.prepare_cached(sql).unwrap();
                assert_eq!(kept.query_row([most], |r| r.get::<_, i64>(0)).ok(), None);
                assert_eq!(kept.get_status(StatementStatus::RePrepare), 0, "{sql}, use {most}");
                assert_eq!(kept.get_status(StatementStatus::Run), most, "{sql} is not the one that was kept");
            }
        }
    }
}
