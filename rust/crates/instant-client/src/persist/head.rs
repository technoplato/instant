//! One read of the front of the file when a store is opened.
//!
//! Every table of the store starts on a page near the front of its file:
//! the schema makes them all before a row is written. Opening a store reads
//! a page of nearly each (whose store it is, the outbox, the refusals, the
//! results it holds), and from a file the system does not hold in memory,
//! as at a launch, each of those is a wait for the disk. One read of the
//! front brings them in together, and the reads that follow find them
//! there.

use rusqlite::{ffi, Connection};

use super::PAGE_SIZE;

/// How much of the front is read: 44 pages, 352 KiB. The tables and indexes
/// of the schema start on pages 2 to 43 (the device's own copy of every
/// entity and the Swift catalog, schema version 7, added eight; the index
/// of the device's rows by value, version 10, added two).
pub(crate) const HEAD_BYTES: usize = 44 * PAGE_SIZE as usize;

/// Read the front of the store's file once and let go of it: what is wanted
/// is that the system holds those pages. Returns how many bytes were asked
/// for: 0 for a store in memory, and for a file with nothing in it yet.
///
/// The read goes through the handle SQLite itself holds on the file. A
/// second handle would have to be closed, and closing any handle on a file
/// drops the locks the process holds on it through every other.
pub(crate) fn read_head(conn: &Connection) -> usize {
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: the connection is open for as long as `conn` is borrowed.
    // SQLite writes one pointer, to its own object for the main database's
    // file, which lives as long as the connection does; the object's table
    // of methods is null when the database has no file. `xFileSize` writes
    // one integer, and `xRead` writes at most the `want` bytes of `head`.
    unsafe {
        let found = ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            std::ptr::addr_of_mut!(file).cast(),
        );
        if found != ffi::SQLITE_OK || file.is_null() || (*file).pMethods.is_null() {
            return 0;
        }
        let methods = &*(*file).pMethods;
        let (Some(size_of), Some(read)) = (methods.xFileSize, methods.xRead) else {
            return 0;
        };
        let mut size: ffi::sqlite3_int64 = 0;
        if size_of(file, &mut size) != ffi::SQLITE_OK || size <= 0 {
            return 0;
        }
        let want = (size as u64).min(HEAD_BYTES as u64) as usize;
        let mut head = vec![0u8; want];
        // A read that fails or comes back short changes nothing: SQLite
        // reads each page for itself when it wants it.
        let _ = read(
            file,
            head.as_mut_ptr().cast(),
            want as std::os::raw::c_int,
            0,
        );
        want
    }
}

#[cfg(test)]
mod tests {
    use super::{read_head, HEAD_BYTES};
    use crate::persist::{OpenOptions, Store, PAGE_SIZE};
    use rusqlite::Connection;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("instant-head-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("store.sqlite")
    }

    #[test]
    fn a_file_with_nothing_in_it_and_a_store_in_memory_have_no_front_to_read() {
        let path = scratch("empty");
        let conn = Connection::open(&path).unwrap();
        assert_eq!(read_head(&conn), 0, "a file SQLite has only just made");
        assert_eq!(read_head(&Connection::open_in_memory().unwrap()), 0);
    }

    #[test]
    fn the_front_is_the_whole_of_a_small_file_and_no_more_than_the_head_of_a_large_one() {
        let path = scratch("sizes");
        // A new store is its tables' first pages and nothing else: under the head.
        drop(Store::open(&path, OpenOptions::default()).unwrap());
        let conn = Connection::open(&path).unwrap();
        // The log was moved into the file when the store closed.
        let small = std::fs::metadata(&path).unwrap().len() as usize;
        assert!(small > 0 && small < HEAD_BYTES, "{small}");
        assert_eq!(read_head(&conn), small);

        conn.execute_batch("CREATE TABLE filler (body BLOB) STRICT;")
            .unwrap();
        conn.execute(
            "INSERT INTO filler VALUES (zeroblob(?1))",
            [2 * HEAD_BYTES as i64],
        )
        .unwrap();
        conn.pragma_update(None, "wal_checkpoint", "TRUNCATE")
            .unwrap();
        assert!(std::fs::metadata(&path).unwrap().len() as usize > 2 * HEAD_BYTES);
        assert_eq!(read_head(&conn), HEAD_BYTES);
    }

    #[test]
    fn every_table_of_a_new_store_starts_inside_the_head() {
        let path = scratch("roots");
        let store = Store::open(&path, OpenOptions::default()).unwrap();
        let last: i64 = store
            .conn
            .query_row("SELECT max(rootpage) FROM sqlite_schema", (), |r| r.get(0))
            .unwrap();
        assert!(
            (last as usize) * PAGE_SIZE as usize <= HEAD_BYTES,
            "the last table starts on page {last}, past the {HEAD_BYTES} bytes read at open"
        );
    }

    #[test]
    fn a_store_opened_again_holds_what_it_held() {
        let path = scratch("again");
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        store.bind("app", "https://example.test").unwrap();
        drop(store);
        let mut store = Store::open(&path, OpenOptions::default()).unwrap();
        // The same app is taken, another is refused: the file is as it was.
        store.bind("app", "https://example.test").unwrap();
        assert!(store.bind("other", "https://example.test").is_err());
    }
}
