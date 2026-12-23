//! Bring a store the Swift client wrote into this one.
//!
//! ```text
//!   the Swift file (opened read-only, never written)
//!     ├─ instant_outbox + bodies ──▶ pending    ─▶ outbox, in the order made
//!     │  or instant_outbox_log       confirmed  ─▶ outbox, accepted, with its transaction id
//!     │                              failed     ─▶ refused, with the server's answer
//!     │                              unreadable ─▶ quarantined, whole
//!     │                              every row  ─▶ migrated_writes, byte for byte
//!     ├─ instant_outbox_quarantined ─▶ quarantined (those still held)
//!     ├─ instant_auth_sessions ──────▶ the signed-in user
//!     ├─ instant_local_ids ──────────▶ local ids
//!     ├─ instant_sync_metadata ──────▶ meta, under `swift/`; what the host noted
//!     │                                of its lists' first pages, as its notes
//!     ├─ instant_live_query_results ─▶ queries, each by the names of what it held
//!     │  + instant_live_query_triples  ([`super::older_answers`])
//!     ├─ instant_attributes ─────────▶ swift_attributes, as stored
//!     └─ instant_triples ────────────▶ the device's copy of every entity
//!                                      (a store of up to 50,000 facts here;
//!                                      a larger one behind the client)
//! ```
//!
//! Three promises:
//!
//! 1. **The Swift file is not written.** It is opened read-only, so going
//!    back is opening it with the Swift client again. (SQLite may make or
//!    update the `-shm` file beside it, its index of the log, which any
//!    reader rebuilds. The database and its log keep every byte.)
//! 2. **All of it lands, or none.** The copy is one transaction of this
//!    store, and the receipt is its last row.
//! 3. **Once.** A store that holds the receipt is not read into again: the
//!    call returns the receipt.
//!
//! The receipt holds for as long as the Swift file is as it was. A host that
//! went back to the Swift client and used it has a store here that knows
//! nothing of that use, and would undo it row by row. So the Swift file's own
//! counters, kept with the copy, are compared at each launch: when they moved
//! on, the store is put aside, whole and under a name of its own, and the
//! copy is made again. What the Swift client takes back out of a store when a
//! host returns to it is in [`super::hand_back`].
//!
//! The rows the Swift client held of the server's answers come across as
//! the device's own copy of each entity ([`super::older_rows`]), so a read
//! with no query open finds what that client's found. A store too large to
//! read at a launch is left for the client to bring behind its own work:
//! the launch copies everything above and returns. What is not copied is
//! what the stored results said of the entities they held: this store asks
//! the server for that.
//!
//! A write's attributes keep the names the Swift client gave them
//! ([`super::swift_body`]); a client resolves them when it has a catalog.
//!
//! Run it before the Swift client opens its file in this process, or after
//! it has closed it. Two copies of SQLite on one open file do not see each
//! other's locks (see this crate's `bundled-sqlite` feature).

use super::inflate::Sha256;
use super::older_answers::{what_comes_first, OlderAnswer};
use super::older_rows::{way_back, Names, Source, Turn, SHOWN_AT_ONCE};
use super::swift_body::{body_text, lower, Json, Why};
use super::{optional, Error, OpenOptions, PageLimit, Refusal, Result, Store, Tx};
use crate::failing::{says_it_passes, ServerError};
use rusqlite::types::{Value, ValueRef};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;

/// Where the receipt is kept in `meta`.
const RECEIPT: &str = "migrated/swift-sqlite";
/// The name migrated rows carry.
const SOURCE: &str = "swift-sqlite";
/// Where the digest of the Swift file's sign-in is kept in `meta`.
const SIGN_IN: &str = "swift/sign-in-sha256";

/// How many launches in a row stop because the Swift file cannot be read for
/// now. The next one goes on from the store as it is: a file that stays shut
/// must not keep an app from opening.
const STOPS: u32 = 3;
/// Where those launches are counted in `meta`.
const STOPPED: &str = "swift/stopped-launches";

/// How the keys of the Swift file's `instant_sync_metadata` begin that are
/// notes of its host's, one for each long list: where the pages at its top
/// start. A host finds such a note here by the same name
/// ([`Tx::host_notes`]), with the time it was made before its text.
const TOP_PAGES: &str = "infinite-query-top-pages:";

/// The key of the Swift file's `instant_sync_metadata` that says the Swift
/// client is taking back what a store holds beyond the file, and is not done.
/// Its value names the store: the copy's `migrated_at_ms`, or [`ALL_OF_IT`].
pub const TAKING_BACK: &str = "rust.taking-back";
/// Its value while a store is taken back whole: there is no Swift file, so
/// what that client makes holds nothing of its own yet.
pub(super) const ALL_OF_IT: &str = "all";

/// The value of [`TAKING_BACK`] once everything `mark` names is in: a store
/// made later is not the one that was taken back.
pub(super) fn taken(mark: &str) -> String {
    format!("taken-back {mark}")
}

/// What a migration did: counts and one digest, nothing a store holds.
///
/// `writes_found` is every write the Swift file held. Each is in exactly one
/// of the `found_` counts and exactly one of the `to_` counts (with
/// `archived_only` and `already_held`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SwiftMigration {
    /// The store was migrated before: this is that run's receipt, and this
    /// call read and wrote nothing.
    pub already_migrated: bool,
    pub migrated_at_ms: i64,
    /// How long the run took, in microseconds. In the stored receipt, up to
    /// the commit; in the value a run returns, the whole call.
    pub duration_micros: u64,
    /// The size of the Swift file, without its log.
    pub source_bytes: u64,
    /// How many schema changes the Swift file had been through.
    pub source_schema_migrations: u64,

    pub writes_found: u64,
    /// Writes the server had not answered.
    pub found_pending: u64,
    /// Writes the server refused.
    pub found_failed: u64,
    /// Writes the server accepted that the Swift client still held.
    pub found_confirmed: u64,
    /// Writes the Swift client had moved aside and still held.
    pub found_quarantined: u64,
    /// Writes it had moved aside and since dealt with.
    pub found_resolved_quarantined: u64,
    /// Writes in a state this build does not know.
    pub found_other: u64,

    /// Now in the outbox, to be sent.
    pub to_outbox: u64,
    /// Now in the outbox as accepted, with the server's transaction id.
    pub to_confirmed: u64,
    /// Now refusals.
    pub to_refused: u64,
    /// Held aside whole: the Swift client held them, or this build could
    /// not read them.
    pub to_quarantined: u64,
    /// Kept only in `migrated_writes`: nothing is left to send or wait for.
    pub archived_only: u64,
    /// Not copied: this store already held a write under that id.
    pub already_held: u64,

    /// Steps written, over every write.
    pub steps: u64,
    /// SHA-256 over every write read, in the order read: for each, the
    /// length of its id (four bytes, big-endian), the id, a byte for its
    /// stored body's type (0 none, 1 text, 2 bytes), the body's length (four
    /// bytes, big-endian) and the body as stored.
    pub archive_sha256: String,

    /// The Swift file held one sign-in for this app, and it was copied.
    pub signed_in: bool,
    /// This store already had a signed-in user; it was kept.
    pub kept_existing_user: bool,
    pub local_ids: u64,
    pub sync_keys: u64,
    /// The last transaction the Swift client had processed.
    pub processed_tx_id: Option<i64>,
    /// Tables of the Swift file with rows that were left there.
    pub left_in_source: Vec<String>,
    /// Rows of the Swift catalog kept, each as it was stored.
    #[serde(default)]
    pub attributes: u64,
    /// Results the Swift client had stored, each kept by the names of what it
    /// held.
    #[serde(default)]
    pub answers: u64,
    /// Entities of the server's the Swift client held, written to the
    /// device's copy by this run.
    #[serde(default)]
    pub older_entities: u64,
    /// The Swift file holds more rows than a launch brings: they were left
    /// for the client to bring behind its own work.
    #[serde(default)]
    pub older_rows_waiting: bool,
    /// Records of stored files the Swift client held, written by this run
    /// ([`super::files`]).
    #[serde(default)]
    pub files: u64,
    /// The Swift file holds more file records than a launch brings: they
    /// were left for the client to bring behind its own work.
    #[serde(default)]
    pub older_files_waiting: bool,

    /// The store this one was made in place of.
    #[serde(default)]
    pub set_aside: Option<SetAside>,
    /// The Swift client is taking back what this store holds beyond the
    /// Swift file ([`super::HandBack`]) and did not finish: that comes first.
    /// Nothing was read or written.
    #[serde(default)]
    pub taking_back: bool,
}

/// A store put aside because the Swift client had used its own file since
/// the store was made from it, or was taken back into it. It is whole, and
/// nothing in it was sent on.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SetAside {
    /// Its file's name, in the same folder.
    pub file: String,
    pub bytes: u64,
    /// When it was made from the Swift file; for one that was not, when it
    /// was put aside.
    pub migrated_at_ms: i64,
    /// Writes made over it that no server had answered, and that are nowhere
    /// else: none, when the Swift client took back what it held.
    pub waiting: u64,
    /// The same, of those the server had refused.
    pub refused: u64,
}

/// How a migration is run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SwiftMigrationOptions {
    /// A Swift file of at most this many facts has its rows brought in the
    /// migration's own transaction. A larger one is left for the client.
    pub rows_at_once: u64,
}

impl Default for SwiftMigrationOptions {
    fn default() -> Self {
        SwiftMigrationOptions { rows_at_once: super::older_rows::AT_ONCE }
    }
}

/// A write held aside, without its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedWrite {
    pub id: i64,
    pub event_id: String,
    /// Where it came from: `swift-sqlite`.
    pub source: String,
    pub reason: String,
    /// The state it was in there: `pending`, `failed`, `confirmed`.
    pub state: String,
    pub message: Option<String>,
    pub created_at_ms: i64,
    pub quarantined_at_ms: i64,
    pub byte_count: u64,
}

/// A write held aside and not yet settled, whole: what a host shows, and
/// sends again from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldAside {
    pub id: i64,
    pub event_id: String,
    /// Where it came from: `swift-sqlite`.
    pub source: String,
    pub reason: String,
    /// The state it was in there: `pending`, `failed`, `confirmed`.
    pub state: String,
    pub message: Option<String>,
    pub created_at_ms: i64,
    pub quarantined_at_ms: i64,
    /// The body as it was stored where it came from, text or bytes.
    pub body: Vec<u8>,
    /// The body as text: the stored text, or the stored bytes inflated. `None`
    /// for a body this build does not read.
    pub text: Option<String>,
    /// Every other column of the row it was there, as a JSON object, when a
    /// migration kept it.
    pub row: Option<String>,
}

/// A row of `migrated_writes`: a write as the other client stored it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigratedWrite {
    pub source_table: String,
    pub event_id: String,
    pub status: String,
    pub created_at_ms: i64,
    /// The body as stored, text or bytes. `None` when there was none.
    pub body: Option<Vec<u8>>,
    /// Whether the body was stored as bytes (compressed).
    pub body_is_bytes: bool,
    /// `outbox`, `confirmed`, `refused`, `quarantined` or `archive`.
    pub landed: String,
}

/// Copy what only the Swift client's store holds into the store at
/// `rust_db`, making that file when it is new. See the module's promises.
pub fn migrate_from_swift_sqlite(
    swift_db: impl AsRef<Path>,
    rust_db: impl AsRef<Path>,
) -> Result<SwiftMigration> {
    migrate(swift_db.as_ref(), rust_db.as_ref(), None, SwiftMigrationOptions::default())
}

/// [`migrate_from_swift_sqlite`], or with `owner` (an app id and a server)
/// [`migrate_from_swift_sqlite_for`], run as `options` say.
pub fn migrate_from_swift_sqlite_with(
    swift_db: impl AsRef<Path>,
    rust_db: impl AsRef<Path>,
    owner: Option<(&str, &str)>,
    options: SwiftMigrationOptions,
) -> Result<SwiftMigration> {
    migrate(swift_db.as_ref(), rust_db.as_ref(), owner, options)
}

/// [`migrate_from_swift_sqlite`] for a store that is one app's on one
/// server: the store is bound to them ([`Store::bind`]) in the same
/// transaction, and only that app's sign-in and sync position are copied.
/// Fails, writing nothing, when the store is already another's.
pub fn migrate_from_swift_sqlite_for(
    swift_db: impl AsRef<Path>,
    rust_db: impl AsRef<Path>,
    app_id: &str,
    origin: &str,
) -> Result<SwiftMigration> {
    migrate(swift_db.as_ref(), rust_db.as_ref(), Some((app_id, origin)), SwiftMigrationOptions::default())
}

fn migrate(
    swift_db: &Path,
    rust_db: &Path,
    owner: Option<(&str, &str)>,
    options: SwiftMigrationOptions,
) -> Result<SwiftMigration> {
    let started = std::time::Instant::now();
    let mut set_aside = None;
    if let Some(copy) = Copy::of(rust_db)? {
        if let Some((app_id, origin)) = owner {
            super::bound_to(&copy.store, app_id, origin)?;
        }
        match copy.since_at_a_launch(swift_db, rust_db)? {
            Since::TakenBack => set_aside = Some(copy.set_aside(rust_db, true)?),
            Since::MovedOn => set_aside = Some(copy.set_aside(rust_db, false)?),
            // It keeps what it holds: the file is read into it.
            Since::NeverRead => {}
            Since::Nothing if copy.receipt.is_none() => {}
            since => {
                return Ok(SwiftMigration {
                    already_migrated: true,
                    taking_back: matches!(since, Since::TakingBack { .. }),
                    ..copy.receipt.unwrap_or_default()
                });
            }
        }
    }
    if !swift_db.exists() {
        return Err(Error::Invariant("there is no file of the Swift client's to copy".to_string()));
    }
    let source = to_read(swift_db)?;
    source.pragma_update(None, "query_only", "ON")?;
    if has_nothing(&source)? {
        return Ok(SwiftMigration::default());
    }
    let mut store = Store::open(rust_db, OpenOptions::default())?;
    let source_bytes = std::fs::metadata(swift_db).map(|m| m.len()).unwrap_or(0);

    let mut receipt = store.write(|tx| {
        if let Some((app_id, origin)) = owner {
            tx.bind(app_id, origin)?;
        }
        // One view of the Swift file for all of it.
        let view = source.unchecked_transaction()?;
        let catalog = Source::over(&view).attributes()?;
        let mut names = Names::of_catalog(&catalog);
        let mut receipt = copy(&view, tx, owner.map(|(app_id, _)| app_id), &mut names)?;
        receipt.attributes = tx.keep_swift_attributes(&catalog)?;
        let answers = Source::over(&view).answers()?;
        receipt.answers = tx.keep_older_answers(&answers)?;
        copy_rows(&view, tx, swift_db, options, &mut names, &answers, &mut receipt)?;
        receipt.source_bytes = source_bytes;
        receipt.set_aside = set_aside;
        receipt.duration_micros = started.elapsed().as_micros() as u64;
        let json = serde_json::to_string(&receipt)
            .map_err(|e| Error::Invariant(format!("the receipt could not be written: {e}")))?;
        tx.exec(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)",
            params![RECEIPT, json],
        )?;
        Ok(receipt)
    })?;
    receipt.duration_micros = started.elapsed().as_micros() as u64;
    Ok(receipt)
}

// ---------------------------------------------------------------------------
// Whether the copy still stands for the file
// ---------------------------------------------------------------------------

/// How the Swift file stands to a store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Since {
    /// Nothing was written to it: the copy, and what was made of it since,
    /// is the newer of the two.
    AsCopied,
    /// The Swift client is taking what is newer back into it: all the store
    /// holds, when it had no file.
    TakingBack { all: bool },
    /// It took all of that back, and used it since.
    TakenBack,
    /// The Swift client used it on its own.
    MovedOn,
    /// The store was not made from it.
    NeverRead,
    /// The Swift client holds nothing there: there is no file, or one it was
    /// ended right after making.
    Nothing,
}

/// A store, open for what it says of its copy of a Swift file and nothing
/// else: a store about to be put aside is not first brought to this build's
/// schema, which for a large one is a second copy.
pub(super) struct Copy {
    pub(super) store: Connection,
    /// `None` for a store no Swift file was read into.
    pub(super) receipt: Option<SwiftMigration>,
}

impl Copy {
    /// `None` when there is no store at `rust_db`.
    pub(super) fn of(rust_db: &Path) -> Result<Option<Copy>> {
        if !rust_db.exists() {
            return Ok(None);
        }
        // To read only: a connection that may write puts the log into the
        // file when it is closed, and this one is closed at every launch.
        let store = Connection::open_with_flags(
            rust_db,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        store.busy_timeout(super::BUSY_TIMEOUT)?;
        if !has_table(&store, "meta")? {
            return Ok(None);
        }
        let json: Option<String> =
            optional(store.query_row("SELECT value FROM meta WHERE key = ?1", [RECEIPT], |r| r.get(0)))?;
        Ok(Some(Copy { store, receipt: json.map(|json| receipt_of(&json)).transpose()? }))
    }

    /// Whether the store holds anything a host would miss.
    pub(super) fn holds_anything(&self) -> Result<bool> {
        for table in ["outbox", "refused", "quarantined", "device_entities", "files", "local_ids"] {
            let any = format!("SELECT 1 FROM {table} LIMIT 1");
            if has_table(&self.store, table)? && self.store.prepare(&any)?.exists([])? {
                return Ok(true);
            }
        }
        Ok(self.store.prepare("SELECT 1 FROM meta WHERE key = 'user'")?.exists([])?)
    }

    /// What became of the Swift file since. A damaged one was not used. One
    /// that cannot be read now does not say, and fails.
    pub(super) fn since(&self, swift_db: &Path) -> Result<Since> {
        let now = match Mark::in_file(swift_db) {
            Ok(Some(now)) => now,
            Ok(None) => return Ok(Since::Nothing),
            Err(why) if why.may_pass() => return Err(why),
            Err(why) => {
                tracing::warn!("instant-client: the Swift file was not read to compare it with its copy: {why}");
                return Ok(if self.receipt.is_some() { Since::AsCopied } else { Since::NeverRead });
            }
        };
        let mark = self.receipt.as_ref().map(|receipt| receipt.migrated_at_ms.to_string());
        match now.taking_back.as_deref() {
            Some(ALL_OF_IT) => return Ok(Since::TakingBack { all: true }),
            Some(says) if mark.as_deref() == Some(says) => return Ok(Since::TakingBack { all: false }),
            Some(says) if says == taken(mark.as_deref().unwrap_or(ALL_OF_IT)) => return Ok(Since::TakenBack),
            _ if mark.is_none() => return Ok(Since::NeverRead),
            _ => {}
        }
        for (key, value) in &now.counters {
            if self.kept(&format!("swift/{key}"))?.as_ref() != Some(value) {
                return Ok(Since::MovedOn);
            }
        }
        // A store an earlier build made says nothing of the sign-in.
        let as_copied = self.kept(SIGN_IN)?.is_none_or(|sign_in| sign_in == now.sign_in);
        Ok(if as_copied { Since::AsCopied } else { Since::MovedOn })
    }

    /// [`Copy::since`] for a launch over the store at `rust_db`. One that
    /// cannot tell fails, [`STOPS`] times in a row at most.
    fn since_at_a_launch(&self, swift_db: &Path, rust_db: &Path) -> Result<Since> {
        let stopped = self.kept(STOPPED)?.and_then(|count| count.parse().ok()).unwrap_or(0);
        let (count, since) = match self.since(swift_db) {
            Err(why) if why.may_pass() && stopped < STOPS => (stopped + 1, Err(why)),
            Err(why) if why.may_pass() => {
                tracing::warn!("instant-client: the Swift file stays shut, and its copy is gone on from: {why}");
                (stopped, Ok(Since::AsCopied))
            }
            since => (0, since),
        };
        if count != stopped {
            Store::open(rust_db, OpenOptions::default())?.write(|tx| tx.count_stopped_launches(count))?;
        }
        since
    }

    fn kept(&self, key: &str) -> Result<Option<String>> {
        optional(self.store.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)))
    }

    /// Put the store's file aside, under a name that says which copy it was.
    /// Its log is in it by then, so the file is all there is of it: the one
    /// rename is the step that counts.
    fn set_aside(self, rust_db: &Path, taken_back: bool) -> Result<SetAside> {
        let count = |sql: &str| -> Result<u64> {
            if taken_back {
                return Ok(0);
            }
            Ok(self.store.query_row(sql, [], |r| r.get::<_, i64>(0))? as u64)
        };
        let failed = |why: std::io::Error| Error::Invariant(format!("the store could not be put aside: {why}"));
        let made_here = "event_id NOT IN (SELECT event_id FROM migrated_writes)";
        let mut aside = SetAside {
            migrated_at_ms: self.receipt.as_ref().map_or_else(super::now_ms, |receipt| receipt.migrated_at_ms),
            waiting: count(&format!("SELECT COUNT(*) FROM outbox WHERE state = 'pending' AND {made_here}"))?,
            refused: count(&format!("SELECT COUNT(*) FROM refused WHERE {made_here}"))?,
            ..SetAside::default()
        };
        self.store.close().map_err(|(_, why)| why)?;
        // Leaving the write-ahead log puts it into the file, and is refused
        // while anyone else has the store open: a client that had would go on
        // writing in the file put aside.
        let whole = Connection::open(rust_db)?;
        let mode = whole.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get::<_, String>(0));
        whole.close().map_err(|(_, why)| why)?;
        match mode {
            Ok(mode) if mode == "delete" => {}
            Ok(_) | Err(rusqlite::Error::SqliteFailure(..)) => {
                return Err(Error::Invariant("the store to put aside is open somewhere else".into()));
            }
            Err(why) => return Err(why.into()),
        }

        // `app.rust.sqlite` is kept as `app.<when it was made>.rust.sqlite`.
        let name = rust_db.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
        let kind = [".rust.sqlite", ".sqlite"].into_iter().find(|kind| name.ends_with(kind)).unwrap_or_default();
        let base = &name[..name.len() - kind.len()];
        aside.file = (1..)
            .map(|time| match time {
                1 => format!("{base}.{}{kind}", aside.migrated_at_ms),
                _ => format!("{base}.{}-{time}{kind}", aside.migrated_at_ms),
            })
            .find(|name| !rust_db.with_file_name(name).exists())
            .unwrap_or_default();
        let to = rust_db.with_file_name(&aside.file);
        if let Some((frames, kept)) = super::peer::frames_dir(rust_db).zip(super::peer::frames_dir(&to)) {
            if frames.is_dir() {
                std::fs::rename(frames, kept).map_err(failed)?;
            }
        }
        std::fs::rename(rust_db, &to).map_err(failed)?;
        aside.bytes = std::fs::metadata(&to).map_err(failed)?.len();
        Ok(aside)
    }
}

fn receipt_of(json: &str) -> Result<SwiftMigration> {
    serde_json::from_str(json).map_err(|e| Error::Invariant(format!("the migration receipt does not read: {e}")))
}

/// What a Swift file says of its own use: the counters the Swift client moves
/// with every change of its rows, its writes, its results and its catalog,
/// how far it was in the server's log, and who is signed in.
struct Mark {
    counters: Vec<(String, String)>,
    sign_in: String,
    taking_back: Option<String>,
}

impl Mark {
    /// `None` when the Swift client holds nothing there ([`Since::Nothing`]).
    fn in_file(swift_db: &Path) -> Result<Option<Mark>> {
        if !swift_db.exists() {
            return Ok(None);
        }
        let swift = to_read(swift_db)?;
        if has_nothing(&swift)? {
            return Ok(None);
        }
        Mark::of(&swift).map(Some)
    }

    fn of(swift: &Connection) -> Result<Mark> {
        let mut mark = Mark { counters: Vec::new(), sign_in: String::new(), taking_back: None };
        if has_table(swift, "instant_sync_metadata")? {
            let mut select = swift.prepare("SELECT key, value FROM instant_sync_metadata ORDER BY key")?;
            let mut rows = select.query([])?;
            while let Some(row) = rows.next()? {
                let (key, value): (String, String) = (row.get(0)?, row.get(1)?);
                if key == TAKING_BACK {
                    mark.taking_back = Some(value);
                } else if key.ends_with("_revision") || key.starts_with("sync.processed_transaction_id:") {
                    mark.counters.push((key, value));
                }
            }
        }
        let mut sha = Sha256::new();
        if has_table(swift, "instant_auth_sessions")? {
            let mut select = swift.prepare("SELECT key, json FROM instant_auth_sessions ORDER BY key")?;
            let mut rows = select.query([])?;
            while let Some(row) = rows.next()? {
                for text in [row.get::<_, String>(0)?, row.get::<_, String>(1)?] {
                    sha.update(&(text.len() as u32).to_be_bytes());
                    sha.update(text.as_bytes());
                }
            }
        }
        mark.sign_in = sha.hex();
        Ok(mark)
    }
}

// ---------------------------------------------------------------------------
// Reading the Swift file
// ---------------------------------------------------------------------------

/// The Swift file, open to be read and nothing else.
fn to_read(swift_db: &Path) -> Result<Connection> {
    let source = Connection::open_with_flags(
        swift_db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    source.busy_timeout(super::BUSY_TIMEOUT)?;
    Ok(source)
}

/// Whether there is not one table in it: the client that made it was ended
/// before it wrote anything.
fn has_nothing(source: &Connection) -> Result<bool> {
    Ok(!source.prepare("SELECT 1 FROM sqlite_schema LIMIT 1")?.exists([])?)
}

fn has_table(source: &Connection, name: &str) -> Result<bool> {
    Ok(source
        .prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1")?
        .exists([name])?)
}

fn columns(source: &Connection, table: &str) -> Result<Vec<String>> {
    let mut select = source.prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")?;
    let names = select
        .query_map([table], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(names)
}

/// `"name"`, for a column name put into SQL.
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `json_object('a', t."a", ..)` over these columns of the table named `t`.
fn row_as_json(table_alias: &str, columns: &[&String]) -> String {
    let members: Vec<String> = columns
        .iter()
        .map(|c| format!("'{}', {table_alias}.{}", c.replace('\'', "''"), ident(c)))
        .collect();
    format!("json_object({})", members.join(", "))
}

/// A write as the Swift file holds it.
struct Found {
    source_table: &'static str,
    event_id: String,
    status: String,
    created_at_ms: i64,
    delivery_state: Option<String>,
    failure_message: Option<String>,
    server_tx: Option<String>,
    /// The Swift client gave it to a server, or does not say that it did not.
    offered: bool,
    /// Held aside by the Swift client and dealt with since.
    resolved: bool,
    reason: Option<String>,
    row: String,
    body: Value,
    lifecycle: Value,
    quarantine_body: Value,
    quarantine_lifecycle: Value,
}

/// The writes the Swift client is not done with, in the order they were made.
///
/// A later version of it keeps each in one row of a log, its body in it, and
/// the older tables beside it, empty. An older version finds its writes in
/// those tables again, so whatever is there is the newer word of the two.
fn outbox_rows(source: &Connection) -> Result<Vec<Found>> {
    let mut rows = rows_of(source, "instant_outbox")?;
    if has_table(source, "instant_outbox_log")? {
        let named: HashSet<String> = rows.iter().map(|row| row.event_id.clone()).collect();
        let log = rows_of(source, "instant_outbox_log")?;
        rows.extend(log.into_iter().filter(|row| !named.contains(&row.event_id)));
        rows.sort_by(|a, b| (a.created_at_ms, &a.event_id).cmp(&(b.created_at_ms, &b.event_id)));
    }
    Ok(rows)
}

/// The writes in one of the two tables the Swift client may keep them in.
fn rows_of(source: &Connection, table: &'static str) -> Result<Vec<Found>> {
    let outbox = columns(source, table)?;
    for needed in ["mutation_id", "status", "created_at_ms"] {
        if !outbox.iter().any(|c| c == needed) {
            return Err(Error::Invariant(format!(
                "the Swift store's {table} has no {needed} column: this build cannot read it"
            )));
        }
    }
    let bodies = if table == "instant_outbox" && has_table(source, "instant_outbox_bodies")? {
        columns(source, "instant_outbox_bodies")?
    } else {
        Vec::new()
    };
    // A body is in the bodies table, or (in the log, and in a file older
    // than that table) in the write's row itself.
    let body_columns = [
        "json",
        "lifecycle_json",
        "quarantine_json",
        "quarantine_lifecycle_json",
    ];
    let body = |name: &str| -> String {
        if bodies.iter().any(|c| c == name) {
            format!("b.{}", ident(name))
        } else if outbox.iter().any(|c| c == name) {
            format!("o.{}", ident(name))
        } else {
            "NULL".to_string()
        }
    };
    let optional_column = |name: &str| -> String {
        if outbox.iter().any(|c| c == name) {
            format!("o.{}", ident(name))
        } else {
            "NULL".to_string()
        }
    };
    // What else is kept of the row is its delivery state, which both tables
    // hold. The names the log has beside it are worked out from the body.
    let state = columns(source, "instant_outbox")?;
    let plain: Vec<&String> = outbox
        .iter()
        .filter(|c| state.contains(c) && !body_columns.contains(&c.as_str()))
        .collect();
    let join = if bodies.is_empty() {
        ""
    } else {
        "LEFT JOIN instant_outbox_bodies b ON b.mutation_id = o.mutation_id"
    };
    // A row of the log with no id is one whose write is done.
    let sql = format!(
        "SELECT o.mutation_id, o.status, o.created_at_ms, {}, {}, {}, {}, {}, {}, {}, {}, COALESCE({}, 1) <> 0
           FROM {table} o {join}
          WHERE o.mutation_id IS NOT NULL
          ORDER BY o.created_at_ms, o.mutation_id",
        optional_column("delivery_state"),
        optional_column("failure_message"),
        optional_column("server_transaction_id"),
        row_as_json("o", &plain),
        body("json"),
        body("lifecycle_json"),
        body("quarantine_json"),
        body("quarantine_lifecycle_json"),
        optional_column("delivery_started"),
    );
    let mut select = source.prepare(&sql)?;
    let rows = select
        .query_map([], |r| {
            Ok(Found {
                source_table: table,
                event_id: r.get(0)?,
                status: r.get(1)?,
                created_at_ms: r.get(2)?,
                delivery_state: r.get(3)?,
                failure_message: r.get(4)?,
                server_tx: match r.get_ref(5)? {
                    ValueRef::Text(text) => Some(String::from_utf8_lossy(text).into_owned()),
                    ValueRef::Integer(n) => Some(n.to_string()),
                    _ => None,
                },
                resolved: false,
                reason: None,
                row: r.get(6)?,
                body: r.get(7)?,
                lifecycle: r.get(8)?,
                quarantine_body: r.get(9)?,
                quarantine_lifecycle: r.get(10)?,
                offered: r.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// The writes the Swift client moved to its quarantine table.
fn quarantine_rows(source: &Connection) -> Result<Vec<Found>> {
    if !has_table(source, "instant_outbox_quarantined")? {
        return Ok(Vec::new());
    }
    let held = columns(source, "instant_outbox_quarantined")?;
    let plain: Vec<&String> = held.iter().filter(|c| c.as_str() != "json").collect();
    let resolution = if held.iter().any(|c| c == "resolution") {
        "q.resolution"
    } else {
        "NULL"
    };
    let sql = format!(
        "SELECT q.mutation_id, q.status, q.created_at_ms, q.reason, {resolution}, {}, q.json
           FROM instant_outbox_quarantined q
          ORDER BY q.created_at_ms, q.mutation_id, q.quarantine_id",
        row_as_json("q", &plain),
    );
    let mut select = source.prepare(&sql)?;
    let rows = select
        .query_map([], |r| {
            let resolution: Option<String> = r.get(4)?;
            Ok(Found {
                source_table: "instant_outbox_quarantined",
                event_id: r.get(0)?,
                status: r.get(1)?,
                created_at_ms: r.get(2)?,
                delivery_state: None,
                failure_message: None,
                server_tx: None,
                resolved: resolution.is_some(),
                reason: r.get(3)?,
                row: r.get(5)?,
                body: r.get(6)?,
                lifecycle: Value::Null,
                quarantine_body: Value::Null,
                quarantine_lifecycle: Value::Null,
                offered: true,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// The attributes the Swift client's catalog says hold many values, under
/// the names a write may use for them.
fn many_valued(source: &Connection) -> Result<HashSet<String>> {
    let mut many = HashSet::new();
    if !has_table(source, "instant_attributes")? {
        return Ok(many);
    }
    let mut select = source.prepare("SELECT id, json FROM instant_attributes")?;
    let mut rows = select.query([])?;
    while let Some(row) = rows.next()? {
        let (id, json): (String, String) = (row.get(0)?, row.get(1)?);
        // An attribute this build cannot read is taken to hold one value.
        let Ok(attr) = serde_json::from_str::<serde_json::Value>(&json) else {
            continue;
        };
        if attr.get("cardinality").and_then(|c| c.as_str()) != Some("many") {
            continue;
        }
        many.insert(id);
        if let Some(name) = attr.get("forwardIdentity").and_then(|n| n.as_str()) {
            many.insert(name.to_string());
        }
    }
    Ok(many)
}

// ---------------------------------------------------------------------------
// Landing each write
// ---------------------------------------------------------------------------

/// The server's answer to a refused write, as its body and its row say it.
fn answer_of(body: &Json<'_>, found: &Found) -> ServerError {
    let failure = body.get("failure");
    let server_type = failure
        .and_then(|f| f.get("type"))
        .and_then(Json::str)
        .map(String::from);
    let status = failure
        .and_then(|f| f.get("status"))
        .and_then(Json::number)
        .and_then(|digits| digits.parse::<u16>().ok());
    let message = found
        .failure_message
        .clone()
        .or_else(|| {
            body.get("failureMessage")
                .and_then(Json::str)
                .map(String::from)
        })
        .or_else(|| {
            failure
                .and_then(|f| f.get("message"))
                .and_then(Json::str)
                .map(String::from)
        })
        .unwrap_or_else(|| "the Swift client kept no message for this refusal".to_string());
    ServerError::new(status.map(i64::from), server_type, Some(message), None, 0)
}

/// Whether the Swift client sends a write it holds as failed again by itself,
/// and shows it until then: one whose answer never came, or that a server
/// could not take just then.
fn goes_again(body: &Json<'_>, answer: &ServerError) -> bool {
    body.get("optimisticOverlayState").and_then(Json::str) == Some("applied") && says_it_passes(&answer.message)
}

/// Where a write went.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Landed {
    Outbox,
    Confirmed,
    Refused,
    Quarantined,
    Archive,
}

impl Landed {
    fn as_str(self) -> &'static str {
        match self {
            Landed::Outbox => "outbox",
            Landed::Confirmed => "confirmed",
            Landed::Refused => "refused",
            Landed::Quarantined => "quarantined",
            Landed::Archive => "archive",
        }
    }
}

fn bytes_of(value: &Value) -> (u8, &[u8]) {
    match value {
        Value::Text(text) => (1, text.as_bytes()),
        Value::Blob(bytes) => (2, bytes),
        _ => (0, &[]),
    }
}

fn as_ref(value: &Value) -> ValueRef<'_> {
    match value {
        Value::Text(text) => ValueRef::Text(text.as_bytes()),
        Value::Blob(bytes) => ValueRef::Blob(bytes),
        Value::Integer(n) => ValueRef::Integer(*n),
        Value::Real(n) => ValueRef::Real(*n),
        Value::Null => ValueRef::Null,
    }
}

impl Tx<'_> {
    /// Put a write in the line under the time it was made. `None`, changing
    /// nothing, when the store already holds a write with this id, in the
    /// line or among the refusals.
    fn insert_migrated(
        &mut self,
        found: &Found,
        steps: &str,
        slots: &[super::Slot],
    ) -> Result<Option<i64>> {
        let refused: Option<i64> = self.row(
            "SELECT id FROM refused WHERE event_id = ?1",
            [&found.event_id],
            |r| r.get(0),
        )?;
        if refused.is_some() {
            return Ok(None);
        }
        let body = super::body::pack(steps, slots, None);
        self.put_in_line(&found.event_id, &body, Some(found.created_at_ms), found.offered)
    }

    /// Hold a write aside, whole.
    fn quarantine(&mut self, found: &Found, reason: &str) -> Result<()> {
        // What the Swift client itself set aside is the original; the body
        // beside it is then a stand-in it wrote.
        let body = match &found.quarantine_body {
            Value::Null => &found.body,
            original => original,
        };
        self.exec(
            "INSERT INTO quarantined
               (event_id, source, reason, state, message, created_at_ms, quarantined_at_ms, body)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                found.event_id,
                SOURCE,
                reason,
                found.status,
                found.failure_message,
                found.created_at_ms,
                self.now,
                body,
            ],
        )?;
        Ok(())
    }

    /// Put one write where its state says, and say where that was.
    fn land(
        &mut self,
        found: &Found,
        many: &HashSet<String>,
        names: &mut Names,
        receipt: &mut SwiftMigration,
    ) -> Result<Landed> {
        if found.source_table == "instant_outbox_quarantined" {
            if found.resolved {
                return Ok(Landed::Archive);
            }
            let reason = found
                .reason
                .as_deref()
                .unwrap_or("held aside by the Swift client");
            self.quarantine(found, reason)?;
            return Ok(Landed::Quarantined);
        }
        // The Swift client found it could not read this one, kept the
        // original aside in the row and refuses to send or discard it.
        if found.delivery_state.as_deref() == Some("invalid")
            || found.quarantine_body != Value::Null
        {
            self.quarantine(
                found,
                "the Swift client could not read this write and held it",
            )?;
            return Ok(Landed::Quarantined);
        }
        if !matches!(found.status.as_str(), "pending" | "failed" | "confirmed") {
            self.quarantine(
                found,
                &format!(
                    "its state, {}, is one this build does not know",
                    found.status
                ),
            )?;
            return Ok(Landed::Quarantined);
        }

        let read = (|| -> std::result::Result<_, Why> {
            let text = body_text(as_ref(&found.body))?;
            let body = Json::parse(&text)?;
            let operations = body
                .get("transaction")
                .and_then(|t| t.get("operations"))
                .ok_or("the body holds no operations")?;
            let lowered = lower(operations, many)?;
            let answer = (found.status == "failed")
                .then(|| answer_of(&body, found))
                .filter(|answer| !goes_again(&body, answer));
            let server_tx = found.server_tx.clone().or_else(|| {
                body.get("serverTransactionID")
                    .and_then(Json::str)
                    .map(String::from)
            });
            // One this build cannot take out of the rows stays in them, as
            // the Swift client shows it.
            let back = match found.status.as_str() {
                // What the server took is the server's.
                "confirmed" => Default::default(),
                _ => way_back(&body, names).unwrap_or_else(|why| {
                    tracing::warn!("instant-client: what an unanswered write did to the rows stays in them: {why}");
                    Default::default()
                }),
            };
            Ok((lowered, answer, server_tx, back))
        })();
        let (lowered, answer, server_tx, back) = match read {
            Ok(read) => read,
            // A write the server holds is not held aside for a body this
            // build cannot read: there is nothing to send. Its bytes stay
            // in `migrated_writes`.
            Err(_) if found.status == "confirmed" => return Ok(Landed::Archive),
            Err(why) => {
                self.quarantine(found, &why)?;
                return Ok(Landed::Quarantined);
            }
        };

        // An accepted write waits for a transaction to be passed. With no
        // transaction id there is nothing to wait for.
        let tx_id = server_tx.as_deref().and_then(|id| id.parse::<i64>().ok());
        if found.status == "confirmed" && tx_id.is_none() {
            return Ok(Landed::Archive);
        }
        if self
            .insert_migrated(found, &lowered.steps, &lowered.slots)?
            .is_none()
        {
            receipt.already_held += 1;
            return Ok(Landed::Archive);
        }
        receipt.steps += lowered.step_count;
        self.keep_way_back(receipt.writes_found as i64, &back)?;
        match answer {
            None if found.status == "confirmed" => {
                // As an answer arriving now would: it covers the refused
                // slots it sets that were made before it.
                self.mark_confirmed(&found.event_id, tx_id)?;
                Ok(Landed::Confirmed)
            }
            None => Ok(Landed::Outbox),
            Some(answer) => {
                self.refuse(&found.event_id, &Refusal::from(&answer))?;
                Ok(Landed::Refused)
            }
        }
    }

    // ----- reading what a migration left -----------------------------------

    /// The receipt of the migration from the Swift client's store, when
    /// this store has been through one.
    pub fn swift_migration(&self) -> Result<Option<SwiftMigration>> {
        let json: Option<String> =
            self.row("SELECT value FROM meta WHERE key = ?1", [RECEIPT], |r| {
                r.get(0)
            })?;
        match json {
            None => Ok(None),
            Some(json) => receipt_of(&json).map(Some),
        }
    }

    fn count_stopped_launches(&mut self, count: u32) -> Result<()> {
        match count {
            0 => self.exec("DELETE FROM meta WHERE key = ?1", [STOPPED])?,
            count => self.exec(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                params![STOPPED, count.to_string()],
            )?,
        };
        Ok(())
    }

    /// A value of the Swift client's sync bookkeeping, as it was stored
    /// there under `key`.
    pub fn swift_sync_value(&self, key: &str) -> Result<Option<String>> {
        self.row(
            "SELECT value FROM meta WHERE key = ?1",
            [format!("swift/{key}")],
            |r| r.get(0),
        )
    }

    /// How many writes are held aside and not settled
    /// ([`Tx::settle_held_aside`]).
    pub fn quarantined_count(&self) -> Result<u64> {
        let count: i64 = self
            .row("SELECT COUNT(*) FROM quarantined WHERE resolution IS NULL", (), |r| r.get(0))?
            .unwrap_or(0);
        Ok(count as u64)
    }

    /// The oldest `limit` writes held aside and not settled, in the order
    /// they were made, each whole.
    pub fn held_aside_page(&self, limit: PageLimit) -> Result<Vec<HeldAside>> {
        let mut select = self.tx.prepare_cached(&format!(
            "{HELD} WHERE q.resolution IS NULL ORDER BY q.created_at_ms, q.event_id, q.id LIMIT ?1"
        ))?;
        let rows = select.query_map([limit.get()], read_held_aside)?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// The write held aside under `event_id`, when one is and is not settled.
    pub fn held_aside(&self, event_id: &str) -> Result<Option<HeldAside>> {
        optional(
            self.tx
                .prepare_cached(&format!(
                    "{HELD} WHERE q.resolution IS NULL AND q.event_id = ?1 ORDER BY q.id LIMIT 1"
                ))?
                .query_row([event_id], read_held_aside),
        )
    }

    /// Record what was done with the write held aside under `event_id`
    /// (`sent-again`, `completed`, `discarded`). It is kept as it was and no
    /// longer listed or counted as held. `false` when none is held under it.
    pub fn settle_held_aside(&mut self, event_id: &str, resolution: &str) -> Result<bool> {
        let settled = self.exec(
            "UPDATE quarantined SET resolution = ?2, resolved_at_ms = ?3
              WHERE resolution IS NULL AND event_id = ?1",
            params![event_id, resolution, self.now],
        )?;
        Ok(settled > 0)
    }

    /// One page of the writes held aside, newest first. `before` is the id
    /// of the last row of the page before it.
    pub fn quarantined_page(
        &self,
        before: Option<i64>,
        limit: PageLimit,
    ) -> Result<Vec<QuarantinedWrite>> {
        let mut select = self.tx.prepare_cached(
            "SELECT id, event_id, source, reason, state, message, created_at_ms, quarantined_at_ms,
                    COALESCE(length(CAST(body AS BLOB)), 0)
               FROM quarantined
              WHERE id < ?1
              ORDER BY id DESC
              LIMIT ?2",
        )?;
        let rows = select
            .query_map(params![before.unwrap_or(i64::MAX), limit.get()], |r| {
                Ok(QuarantinedWrite {
                    id: r.get(0)?,
                    event_id: r.get(1)?,
                    source: r.get(2)?,
                    reason: r.get(3)?,
                    state: r.get(4)?,
                    message: r.get(5)?,
                    created_at_ms: r.get(6)?,
                    quarantined_at_ms: r.get(7)?,
                    byte_count: r.get::<_, i64>(8)? as u64,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// A held write's body as it was stored where it came from.
    pub fn quarantined_body(&self, id: i64) -> Result<Option<Vec<u8>>> {
        let body = optional(
            self.tx
                .prepare_cached("SELECT body FROM quarantined WHERE id = ?1")?
                .query_row([id], |r| {
                    Ok(match r.get_ref(0)? {
                        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes.to_vec(),
                        _ => Vec::new(),
                    })
                }),
        )?;
        Ok(body)
    }

    /// Every write a migration read, as it was stored there, in the order
    /// read. For a proof that nothing was lost; it reads every row.
    pub fn migrated_writes(&self) -> Result<Vec<MigratedWrite>> {
        let mut select = self.tx.prepare(
            "SELECT source_table, event_id, status, created_at_ms, body, landed
               FROM migrated_writes ORDER BY id",
        )?;
        let rows = select
            .query_map([], |r| {
                let (body, body_is_bytes) = match r.get_ref(4)? {
                    ValueRef::Text(bytes) => (Some(bytes.to_vec()), false),
                    ValueRef::Blob(bytes) => (Some(bytes.to_vec()), true),
                    _ => (None, false),
                };
                Ok(MigratedWrite {
                    source_table: r.get(0)?,
                    event_id: r.get(1)?,
                    status: r.get(2)?,
                    created_at_ms: r.get(3)?,
                    body,
                    body_is_bytes,
                    landed: r.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

/// A held write, with the row a migration kept of it.
const HELD: &str = "SELECT q.id, q.event_id, q.source, q.reason, q.state, q.message, q.created_at_ms,
                           q.quarantined_at_ms, q.body,
                           (SELECT m.row FROM migrated_writes m
                             WHERE m.event_id = q.event_id AND m.landed = 'quarantined'
                             ORDER BY m.id DESC LIMIT 1)
                      FROM quarantined q";

fn read_held_aside(r: &rusqlite::Row<'_>) -> rusqlite::Result<HeldAside> {
    Ok(HeldAside {
        id: r.get(0)?,
        event_id: r.get(1)?,
        source: r.get(2)?,
        reason: r.get(3)?,
        state: r.get(4)?,
        message: r.get(5)?,
        created_at_ms: r.get(6)?,
        quarantined_at_ms: r.get(7)?,
        body: match r.get_ref(8)? {
            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes.to_vec(),
            _ => Vec::new(),
        },
        text: body_text(r.get_ref(8)?).ok(),
        row: r.get(9)?,
    })
}

// ---------------------------------------------------------------------------
// The copy
// ---------------------------------------------------------------------------

/// How many facts one read of the Swift file's rows asks for, inside the
/// migration's transaction.
const ROWS_A_READ: usize = 8_192;

/// The rows the Swift client held of the server's `answers`: all of them here
/// when they are few, and otherwise what it showed at a launch and a note
/// that the rest wait ([`super::older_rows`]).
fn copy_rows(
    source: &Connection,
    tx: &mut Tx<'_>,
    swift_db: &Path,
    options: SwiftMigrationOptions,
    names: &mut Names,
    answers: &[OlderAnswer],
    receipt: &mut SwiftMigration,
) -> Result<()> {
    let source = Source::over(source);
    // The records of stored files: a launch brings as many of them as it
    // brings facts, and 2,000 at the most.
    let files_at_once = options.rows_at_once.min(super::files::AT_ONCE);
    if source.holds_more_files_than(files_at_once)? {
        tx.older_files_begin(swift_db)?;
        receipt.older_files_waiting = true;
    } else {
        let turn = source.files_turn(None, files_at_once as usize + 1)?;
        receipt.files = tx.older_files_import(&turn.records)?;
    }
    let first = what_comes_first(tx.unanswered_touched()?, tx.taken_touched()?, answers);
    if source.holds_more_than(options.rows_at_once)? {
        tx.older_rows_begin(swift_db)?;
        receipt.older_rows_waiting = true;
        let most = options.rows_at_once.min(SHOWN_AT_ONCE);
        receipt.older_entities += tx.older_rows_first(&source, names, &first, most)?;
        return Ok(());
    }
    // What an unanswered write deleted is in no row of the file: it is asked
    // for by its id.
    receipt.older_entities += tx.older_rows_first(&source, names, &first, u64::MAX)?;
    let mut after: Option<String> = None;
    loop {
        let Turn { entities, last, done } = source.turn(names, after.as_deref(), ROWS_A_READ)?;
        let entities = tx.all_before_unanswered(entities)?;
        receipt.older_entities += tx.device_import(entities)?;
        if done {
            return tx.forget_way_back();
        }
        after = last.or(after);
    }
}

/// Tables of the Swift file whose rows this copies, or reads to copy.
const READ: &[&str] = &[
    "instant_outbox",
    "instant_outbox_bodies",
    "instant_outbox_log",
    "instant_outbox_quarantined",
    "instant_auth_sessions",
    "instant_local_ids",
    "instant_sync_metadata",
    "instant_schema_migrations",
    "instant_attributes",
    "instant_triples",
    "instant_live_query_results",
    "instant_live_query_triples",
    "instant_files",
];

fn copy(source: &Connection, tx: &mut Tx<'_>, app_id: Option<&str>, names: &mut Names) -> Result<SwiftMigration> {
    if !has_table(source, "instant_outbox")? {
        return Err(Error::Invariant(
            "this is not a store the Swift client wrote: it has no instant_outbox table".into(),
        ));
    }
    let mut receipt = SwiftMigration {
        migrated_at_ms: tx.now,
        ..SwiftMigration::default()
    };
    if has_table(source, "instant_schema_migrations")? {
        receipt.source_schema_migrations =
            source.query_row("SELECT COUNT(*) FROM instant_schema_migrations", [], |r| {
                r.get::<_, i64>(0)
            })? as u64;
    }

    // ----- the writes ------------------------------------------------------
    let many = many_valued(source)?;
    let mut writes = outbox_rows(source)?;
    writes.extend(quarantine_rows(source)?);
    let mut sha = Sha256::new();
    for found in &writes {
        receipt.writes_found += 1;
        match (found.source_table, found.status.as_str()) {
            ("instant_outbox_quarantined", _) if found.resolved => {
                receipt.found_resolved_quarantined += 1
            }
            ("instant_outbox_quarantined", _) => receipt.found_quarantined += 1,
            (_, "pending") => receipt.found_pending += 1,
            (_, "failed") => receipt.found_failed += 1,
            (_, "confirmed") => receipt.found_confirmed += 1,
            _ => receipt.found_other += 1,
        }
        let (kind, body) = bytes_of(&found.body);
        sha.update(&(found.event_id.len() as u32).to_be_bytes());
        sha.update(found.event_id.as_bytes());
        sha.update(&[kind]);
        sha.update(&(body.len() as u32).to_be_bytes());
        sha.update(body);

        let landed = tx.land(found, &many, names, &mut receipt)?;
        match landed {
            Landed::Outbox => receipt.to_outbox += 1,
            Landed::Confirmed => receipt.to_confirmed += 1,
            Landed::Refused => receipt.to_refused += 1,
            Landed::Quarantined => receipt.to_quarantined += 1,
            Landed::Archive => receipt.archived_only += 1,
        }
        tx.exec(
            "INSERT INTO migrated_writes
               (source, source_table, event_id, status, created_at_ms, row, body, lifecycle,
                quarantine_body, quarantine_lifecycle, landed)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                SOURCE,
                found.source_table,
                found.event_id,
                found.status,
                found.created_at_ms,
                found.row,
                found.body,
                found.lifecycle,
                found.quarantine_body,
                found.quarantine_lifecycle,
                landed.as_str(),
            ],
        )?;
    }
    // `already_held` was counted as it happened, and is not `archived_only`.
    receipt.archived_only -= receipt.already_held;
    receipt.archive_sha256 = sha.hex();

    // ----- the signed-in user ----------------------------------------------
    if has_table(source, "instant_auth_sessions")? {
        let sessions: Vec<(String, String)> = source
            .prepare("SELECT key, json FROM instant_auth_sessions ORDER BY key")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let parsed: Vec<serde_json::Value> = sessions
            .iter()
            .filter(|(key, _)| app_id.is_none_or(|app| key == &format!("auth:{app}")))
            .filter_map(|(_, json)| serde_json::from_str(json).ok())
            .collect();
        // One sign-in is the user's. More than one, with no app named, is
        // not a thing to choose between here.
        if let [session] = parsed.as_slice() {
            let token = session.get("refreshToken").and_then(|t| t.as_str());
            let id = session.get("userID").and_then(|t| t.as_str());
            if let (Some(token), Some(id)) = (token, id) {
                if tx.load_user()?.is_some() {
                    receipt.kept_existing_user = true;
                } else {
                    let mut user = serde_json::Map::new();
                    user.insert("id".into(), id.into());
                    user.insert("refresh_token".into(), token.into());
                    for key in ["email", "imageURL", "isGuest", "type"] {
                        if let Some(value) = session.get(key).filter(|v| !v.is_null()) {
                            user.insert(key.into(), value.clone());
                        }
                    }
                    // A time as the Swift client codes one, under the name a
                    // host of this client keeps it by.
                    for (theirs, ours) in [("createdAt", "createdAtMs"), ("updatedAt", "updatedAtMs")] {
                        if let Some(at) = session.get(theirs).and_then(|at| at.get("milliseconds")) {
                            user.insert(ours.into(), at.clone());
                        }
                    }
                    tx.save_user(Some(&serde_json::Value::Object(user).to_string()))?;
                    receipt.signed_in = true;
                }
            }
        }
    }
    tx.exec(
        "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
        params![SIGN_IN, Mark::of(source)?.sign_in],
    )?;

    // ----- local ids -------------------------------------------------------
    if has_table(source, "instant_local_ids")? {
        let mut select =
            source.prepare("SELECT name, entity_id FROM instant_local_ids ORDER BY name")?;
        let mut rows = select.query([])?;
        while let Some(row) = rows.next()? {
            let (name, id): (String, String) = (row.get(0)?, row.get(1)?);
            // An id this store already gave out under the name stays.
            receipt.local_ids += tx.exec(
                "INSERT INTO local_ids (name, id) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
                params![name, id],
            )? as u64;
        }
    }

    // ----- where the Swift client was in the server's log -------------------
    if has_table(source, "instant_sync_metadata")? {
        let mut select =
            source.prepare("SELECT key, value, updated_at_ms FROM instant_sync_metadata ORDER BY key")?;
        let mut rows = select.query([])?;
        while let Some(row) = rows.next()? {
            let (key, value): (String, String) = (row.get(0)?, row.get(1)?);
            receipt.sync_keys += 1;
            if key.starts_with(TOP_PAGES) {
                // One this store's host has made since stays.
                if tx.host_note(&key)?.is_none() {
                    tx.keep_host_note(&key, Some(&format!("{} {value}", row.get::<_, i64>(2)?)))?;
                }
                continue;
            }
            tx.exec(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                params![format!("swift/{key}"), value],
            )?;
            if let Some(of_app) = key.strip_prefix("sync.processed_transaction_id:") {
                if app_id.is_none_or(|app| app == of_app) {
                    receipt.processed_tx_id =
                        value.trim().parse::<i64>().ok().or(receipt.processed_tx_id);
                }
            }
        }
    }

    // ----- what stays ------------------------------------------------------
    let tables: Vec<String> = source
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for table in tables {
        if READ.contains(&table.as_str()) {
            continue;
        }
        // Whether it has a row, not how many: counting the cached rows
        // would read all of a file of gigabytes.
        if source
            .prepare(&format!("SELECT 1 FROM {} LIMIT 1", ident(&table)))?
            .exists([])?
        {
            receipt.left_in_source.push(table);
        }
    }
    Ok(receipt)
}
