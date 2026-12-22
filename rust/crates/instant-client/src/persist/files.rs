//! The record of each stored file this device uploaded or holds a copy of.
//!
//! ```text
//!   files        one row a file, by app: its name, size, owner, when it was
//!                made, where its copy is on this device ("" for none), and
//!                whether an older store holds the record as it is here
//!   files_gone   the records removed since an older store was copied: the
//!                ones still to come across do not bring them back, and that
//!                store is told of them should it be used again
//! ```
//!
//! The store keeps the record and nothing of the file: its bytes are the
//! host's, in a folder of the host's, and the host sends and fetches them.
//!
//! A Swift client's store holds such records too, tens of thousands on a
//! phone. They come across as its rows do ([`super::older_rows`]): a few in
//! the first launch's own transaction, more a turn at a time behind the
//! client, from where the last turn stopped. They are read in the order of
//! their keys, which is the order they are kept in here: a turn then fills
//! pages one after another, where records in the order they were made would
//! each rewrite a page of its own. A record is written only when the device
//! holds none under its id and has removed none since: what the device did
//! since the first launch stands.

use std::path::{Path, PathBuf};

use rusqlite::params;

use super::{Result, Store, Tx};

/// How many records a first launch brings in its own transaction.
pub(crate) const AT_ONCE: u64 = 2_000;

/// The note that says where the older store's records are.
const SOURCE: &str = "older/files";
/// The note that holds the key of the last record brought, `["app","file"]`.
const CURSOR: &str = "older/files-cursor";

/// A record's key: its app, and its id there.
pub(crate) type FileKey = (String, String);

/// One stored file, as the device records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRecord {
    pub app_id: String,
    pub id: String,
    pub name: String,
    pub content_type: Option<String>,
    pub byte_count: i64,
    /// Where the device's copy is. Empty when it holds none.
    pub local_path: String,
    pub owner_user_id: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub remote_url: Option<String>,
}

/// The copies an app's records name on this device.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileCopies {
    pub count: u64,
    /// The sizes the records give, summed.
    pub bytes: i64,
}

/// What a turn of an older store's records did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OlderFiles {
    /// Records written this turn. One the device already held, or removed
    /// since, is not among them.
    pub records: u64,
    /// Whether records are still to be brought.
    pub waiting: bool,
}

/// What a turn read of the older store: records, and where it stopped.
pub(crate) struct FilesTurn {
    pub(crate) records: Vec<FileRecord>,
    /// The key the turn stopped at; `None` when it read none.
    pub(crate) last: Option<FileKey>,
    /// Nothing is left after it.
    pub(crate) done: bool,
}

/// Where a store is in bringing an older store's records.
pub(crate) struct FilesPlace {
    pub(crate) source: PathBuf,
    pub(crate) after: Option<FileKey>,
}

const COLUMNS: &str = "app_id, file_id, name, content_type, byte_count, local_path, owner_user_id,
                       created_at_ms, updated_at_ms, remote_url";

fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<FileRecord> {
    Ok(FileRecord {
        app_id: row.get(0)?,
        id: row.get(1)?,
        name: row.get(2)?,
        content_type: row.get(3)?,
        byte_count: row.get(4)?,
        local_path: row.get(5)?,
        owner_user_id: row.get(6)?,
        created_at_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
        remote_url: row.get(9)?,
    })
}

impl Tx<'_> {
    /// Keep `file`'s record, in place of the one held under its id.
    pub fn file_put(&mut self, file: &FileRecord) -> Result<()> {
        self.exec(
            "INSERT INTO files (app_id, file_id, name, content_type, byte_count, local_path, owner_user_id,
                                created_at_ms, updated_at_ms, remote_url, since)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 1)
             ON CONFLICT (app_id, file_id) DO UPDATE SET since = 1,
               name = excluded.name, content_type = excluded.content_type, byte_count = excluded.byte_count,
               local_path = excluded.local_path, owner_user_id = excluded.owner_user_id,
               created_at_ms = excluded.created_at_ms, updated_at_ms = excluded.updated_at_ms,
               remote_url = excluded.remote_url",
            params![
                file.app_id,
                file.id,
                file.name,
                file.content_type,
                file.byte_count,
                file.local_path,
                file.owner_user_id,
                file.created_at_ms,
                file.updated_at_ms,
                file.remote_url,
            ],
        )?;
        Ok(())
    }

    /// The record of one file.
    pub fn file(&mut self, app_id: &str, id: &str) -> Result<Option<FileRecord>> {
        self.row(
            &format!("SELECT {COLUMNS} FROM files WHERE app_id = ?1 AND file_id = ?2"),
            params![app_id, id],
            read,
        )
    }

    /// Every record of an app, in the order the files were made.
    pub fn files(&mut self, app_id: &str) -> Result<Vec<FileRecord>> {
        let mut select = self.tx.prepare_cached(&format!(
            "SELECT {COLUMNS} FROM files WHERE app_id = ?1 ORDER BY created_at_ms, file_id"
        ))?;
        let records = select.query_map([app_id], read)?.collect::<rusqlite::Result<_>>()?;
        Ok(records)
    }

    /// The records of an app that are not as an older store holds them, or
    /// with `all` every one, in the order of their ids: `records` of them
    /// after the id `after`.
    pub(super) fn files_since_the_copy(
        &mut self,
        app_id: &str,
        all: bool,
        after: &str,
        records: usize,
    ) -> Result<Vec<FileRecord>> {
        let mut select = self.tx.prepare_cached(&format!(
            "SELECT {COLUMNS} FROM files WHERE app_id = ?1 AND file_id > ?2 AND (since = 1 OR ?4)
              ORDER BY file_id LIMIT ?3"
        ))?;
        let limit = i64::try_from(records).unwrap_or(i64::MAX);
        let records = select.query_map(params![app_id, after, limit, all], read)?.collect::<rusqlite::Result<_>>()?;
        Ok(records)
    }

    /// The ids of an app's files that an older store has a record of and the
    /// device let go of since.
    pub(super) fn files_gone_since_the_copy(&mut self, app_id: &str) -> Result<Vec<String>> {
        let mut select = self.tx.prepare_cached(
            "SELECT file_id FROM files_gone g WHERE app_id = ?1
                AND NOT EXISTS (SELECT 1 FROM files f WHERE f.app_id = g.app_id AND f.file_id = g.file_id)
              ORDER BY file_id",
        )?;
        let ids = select.query_map([app_id], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(ids)
    }

    /// The records of `ids` alone, in the order the files were made. An id
    /// the store holds nothing of is passed over.
    pub fn files_named(&mut self, app_id: &str, ids: &[String]) -> Result<Vec<FileRecord>> {
        let mut records = Vec::with_capacity(ids.len());
        let mut select = self
            .tx
            .prepare_cached(&format!("SELECT {COLUMNS} FROM files WHERE app_id = ?1 AND file_id = ?2"))?;
        for id in ids {
            if let Some(record) = super::optional(select.query_row(params![app_id, id], read))? {
                records.push(record);
            }
        }
        records.sort_by(|a: &FileRecord, b| (a.created_at_ms, &a.id).cmp(&(b.created_at_ms, &b.id)));
        records.dedup_by(|a, b| a.id == b.id);
        Ok(records)
    }

    /// Remove a file's record. `false` when the store held none.
    ///
    /// In a store made from an older one the id is remembered, held or not:
    /// that store holds a record of it still. One that is yet to come across
    /// stays there, and that store is told should it be used again.
    pub fn file_delete(&mut self, app_id: &str, id: &str) -> Result<bool> {
        let removed = self.exec("DELETE FROM files WHERE app_id = ?1 AND file_id = ?2", params![app_id, id])?;
        if self.swift_migration()?.is_some() || self.device_note(SOURCE)?.is_some() {
            self.exec("INSERT OR IGNORE INTO files_gone (app_id, file_id) VALUES (?1, ?2)", params![app_id, id])?;
        }
        Ok(removed > 0)
    }

    /// How many of an app's records name a copy on this device, and their
    /// sizes summed.
    pub fn file_copies(&mut self, app_id: &str) -> Result<FileCopies> {
        let copies = self.row(
            "SELECT COUNT(*), COALESCE(SUM(byte_count), 0) FROM files WHERE app_id = ?1 AND local_path <> ''",
            [app_id],
            |r| Ok(FileCopies { count: r.get::<_, i64>(0)? as u64, bytes: r.get(1)? }),
        )?;
        Ok(copies.unwrap_or_default())
    }

    /// From now on the records of the Swift file at `source` are being
    /// brought: a record removed meanwhile is remembered as gone.
    pub(crate) fn older_files_begin(&mut self, source: &Path) -> Result<()> {
        self.set_device_note(SOURCE, Some(&source.to_string_lossy()))
    }

    /// Where the records are being brought from and up to where they were;
    /// `None` when none are waiting.
    pub(crate) fn older_files_place(&mut self) -> Result<Option<FilesPlace>> {
        let Some(source) = self.device_note(SOURCE)? else { return Ok(None) };
        // A note that names no key (an earlier build kept a row's number)
        // starts over: a record that is held is passed over.
        let after = self.device_note(CURSOR)?.and_then(|key| serde_json::from_str(&key).ok());
        Ok(Some(FilesPlace { source: self.older_store_now(&source), after }))
    }

    /// Write the records an older store held: each the device holds none of
    /// and has removed none of since. Returns how many were written.
    pub(crate) fn older_files_import(&mut self, records: &[FileRecord]) -> Result<u64> {
        let mut written = 0;
        for file in records {
            written += self.exec(
                "INSERT INTO files (app_id, file_id, name, content_type, byte_count, local_path, owner_user_id,
                                    created_at_ms, updated_at_ms, remote_url, since)
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0
                  WHERE NOT EXISTS (SELECT 1 FROM files_gone WHERE app_id = ?1 AND file_id = ?2)
                 ON CONFLICT (app_id, file_id) DO NOTHING",
                params![
                    file.app_id,
                    file.id,
                    file.name,
                    file.content_type,
                    file.byte_count,
                    file.local_path,
                    file.owner_user_id,
                    file.created_at_ms,
                    file.updated_at_ms,
                    file.remote_url,
                ],
            )? as u64;
        }
        Ok(written)
    }

    /// Write what a turn read, and where it stopped, as one change.
    ///
    /// Once every record is in, one the device removes is not written down as
    /// gone. So when another client of the file brought the last of them
    /// while this one read, its turn is not taken.
    pub(crate) fn older_files_take(&mut self, turn: FilesTurn) -> Result<OlderFiles> {
        if self.older_files_place()?.is_none() {
            return Ok(OlderFiles::default());
        }
        let FilesTurn { records, last, done } = turn;
        let records = self.older_files_import(&records)?;
        if done {
            self.set_device_note(CURSOR, None)?;
            self.set_device_note(SOURCE, None)?;
        } else if let Some((app_id, id)) = last {
            self.set_device_note(CURSOR, Some(&serde_json::json!([app_id, id]).to_string()))?;
        }
        Ok(OlderFiles { records, waiting: !done })
    }
}

/// Bring the next file records an older store held into `store`, at most
/// `records` of them: one turn. With none waiting it reads nothing.
///
/// A client brings them itself, behind its own work
/// ([`crate::Reactor::bring_older_rows`]); this is for a store with no
/// client on it.
pub fn bring_older_files(store: &mut Store, records: usize) -> Result<OlderFiles> {
    let Some(place) = store.read(|tx| tx.older_files_place())? else {
        return Ok(OlderFiles::default());
    };
    let source = super::older_rows::Source::open(&place.source)?;
    let turn = source.by_ref().files_turn(place.after.as_ref(), records)?;
    store.write(|tx| tx.older_files_take(turn))
}
