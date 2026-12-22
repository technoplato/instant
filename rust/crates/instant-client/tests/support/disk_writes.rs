//! What SQLite writes, counted where every byte of it passes: its own file
//! layer (a VFS).
//!
//! ```text
//!   the store ─▶ SQLite ─▶ [ counted here ] ─▶ the system's files
//!                            xWrite, xSync, by what the file is:
//!                            the store, its log, anything else
//! ```
//!
//! `PersistMetrics` counts the rows a commit kept. A row is not what a disk
//! is asked to write: SQLite writes whole pages, once to the log and once
//! more when the log is copied into the file, and a page is written again
//! each time a later commit changes one row of it. The rows can be few and
//! the bytes many, and only the bytes wear a phone.
//!
//! A sync is counted and not made: the files are a test's, gone with it, and
//! a test that waits for a busy disk measures the other work on it.
//! `DISK_WRITES_SYNC=1` makes them, for a run whose time is the question.
//!
//! The counts are the process's own, so a test that reads them holds
//! [`alone`] for as long as it measures.
//!
//! The same layer can refuse ([`in_trouble`]): a disk with no room, or one
//! whose files are sealed. It answers as the system's own layer does then, so
//! what SQLite makes of it, and what the client makes of that, are the real
//! thing.

use rusqlite::ffi;
use std::ffi::{c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Mutex, MutexGuard, Once};

/// What was written, in bytes, and how often the disk was asked to keep it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DiskWrites {
    /// Into database files.
    pub(crate) store: u64,
    /// Into their logs (WAL).
    pub(crate) log: u64,
    /// Into anything else SQLite keeps: rollback journals, temporary files.
    pub(crate) other: u64,
    pub(crate) syncs: u64,
}

impl DiskWrites {
    pub(crate) fn total(&self) -> u64 {
        self.store + self.log + self.other
    }

    pub(crate) fn since(&self, earlier: &DiskWrites) -> DiskWrites {
        DiskWrites {
            store: self.store - earlier.store,
            log: self.log - earlier.log,
            other: self.other - earlier.other,
            syncs: self.syncs - earlier.syncs,
        }
    }
}

static STORE: AtomicU64 = AtomicU64::new(0);
static LOG: AtomicU64 = AtomicU64::new(0);
static OTHER: AtomicU64 = AtomicU64::new(0);
static SYNCS: AtomicU64 = AtomicU64::new(0);

/// Everything written so far by files opened since [`count`] was first called.
pub(crate) fn written() -> DiskWrites {
    DiskWrites {
        store: STORE.load(Ordering::Relaxed),
        log: LOG.load(Ordering::Relaxed),
        other: OTHER.load(Ordering::Relaxed),
        syncs: SYNCS.load(Ordering::Relaxed),
    }
}

/// Hold this while measuring: the counts are of the whole process. Counting
/// begins with the first call, for every file opened after it.
pub(crate) fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    count();
    ONE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What is wrong with the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Trouble {
    /// It has no room: nothing can be written.
    Full = 1,
    /// Its files are sealed, as a phone's are until it is first unlocked:
    /// none can be opened, read, written or locked.
    Sealed = 2,
}

static TROUBLE: AtomicU8 = AtomicU8::new(0);

fn is(trouble: Trouble) -> bool {
    TROUBLE.load(Ordering::SeqCst) == trouble as u8
}

/// The disk is in this trouble, for every file this process opened since
/// [`alone`] was first called, until what this returns is dropped. Hold
/// [`alone`] for as long.
#[must_use]
pub(crate) fn in_trouble(trouble: Trouble) -> InTrouble {
    TROUBLE.store(trouble as u8, Ordering::SeqCst);
    InTrouble(())
}

pub(crate) struct InTrouble(());

impl Drop for InTrouble {
    fn drop(&mut self) {
        TROUBLE.store(0, Ordering::SeqCst);
    }
}

/// A file's methods as SQLite's own layer gave them, with the ones that write
/// replaced. `methods` is first: SQLite is handed a pointer to it, and that
/// pointer is this struct's.
#[repr(C)]
struct Counted {
    methods: ffi::sqlite3_io_methods,
    inner: *const ffi::sqlite3_io_methods,
    into: &'static AtomicU64,
}

unsafe fn counted(file: *mut ffi::sqlite3_file) -> &'static Counted {
    &*((*file).pMethods as *const Counted)
}

unsafe extern "C" fn write(file: *mut ffi::sqlite3_file, from: *const c_void, n: c_int, at: i64) -> c_int {
    if is(Trouble::Full) {
        return ffi::SQLITE_FULL;
    }
    if is(Trouble::Sealed) {
        return ffi::SQLITE_IOERR_WRITE;
    }
    let file_of = counted(file);
    file_of.into.fetch_add(n as u64, Ordering::Relaxed);
    ((*file_of.inner).xWrite.expect("a file is written"))(file, from, n, at)
}

unsafe extern "C" fn read(file: *mut ffi::sqlite3_file, into: *mut c_void, n: c_int, at: i64) -> c_int {
    if is(Trouble::Sealed) {
        return ffi::SQLITE_IOERR_READ;
    }
    ((*counted(file).inner).xRead.expect("a file is read"))(file, into, n, at)
}

/// Every transaction over a log begins with one of these. What is locked can
/// always be let go of.
unsafe extern "C" fn lock(file: *mut ffi::sqlite3_file, from: c_int, n: c_int, how: c_int) -> c_int {
    if is(Trouble::Sealed) && how & ffi::SQLITE_SHM_LOCK != 0 {
        return ffi::SQLITE_IOERR_SHMLOCK;
    }
    ((*counted(file).inner).xShmLock.expect("a log is locked"))(file, from, n, how)
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    SYNCS.fetch_add(1, Ordering::Relaxed);
    if !SYNC.load(Ordering::Relaxed) {
        return ffi::SQLITE_OK;
    }
    ((*counted(file).inner).xSync.expect("a file is synced"))(file, flags)
}

/// Whether a sync is made, or only counted.
static SYNC: AtomicBool = AtomicBool::new(false);

/// SQLite's own layer, asked for by the one that counts.
static INNER: AtomicU64 = AtomicU64::new(0);

unsafe extern "C" fn open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    if is(Trouble::Sealed) {
        (*file).pMethods = std::ptr::null();
        return ffi::SQLITE_CANTOPEN;
    }
    let inner = INNER.load(Ordering::Acquire) as *mut ffi::sqlite3_vfs;
    // The layer reads its own settings from the struct it is handed: this
    // one is a copy of it, and holds the same.
    let opened = ((*inner).xOpen.expect("files are opened"))(vfs, name, file, flags, out);
    if opened != ffi::SQLITE_OK || (*file).pMethods.is_null() {
        return opened;
    }
    let into: &'static AtomicU64 = if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
        &STORE
    } else if flags & ffi::SQLITE_OPEN_WAL != 0 {
        &LOG
    } else {
        &OTHER
    };
    // One of these a file, for the life of the process: a test opens few.
    let own = (*file).pMethods;
    let mut methods = *own;
    methods.xWrite = Some(write);
    methods.xRead = Some(read);
    if methods.xShmLock.is_some() {
        methods.xShmLock = Some(lock);
    }
    methods.xSync = Some(sync);
    let kept: &'static Counted = Box::leak(Box::new(Counted { methods, inner: own, into }));
    (*file).pMethods = &kept.methods;
    opened
}

/// Count from now on, for every file this process opens through SQLite.
pub(crate) fn count() {
    static ONCE: Once = Once::new();
    SYNC.store(std::env::var_os("DISK_WRITES_SYNC").is_some(), Ordering::Relaxed);
    ONCE.call_once(|| unsafe {
        let own = ffi::sqlite3_vfs_find(std::ptr::null());
        assert!(!own.is_null(), "SQLite has a file layer");
        INNER.store(own as u64, Ordering::Release);
        let counting: &'static mut ffi::sqlite3_vfs = Box::leak(Box::new(*own));
        counting.zName = c"counting".as_ptr();
        counting.pNext = std::ptr::null_mut();
        counting.xOpen = Some(open);
        let registered = ffi::sqlite3_vfs_register(counting, 1);
        assert_eq!(registered, ffi::SQLITE_OK, "the counting layer is SQLite's own from here on");
    });
}
