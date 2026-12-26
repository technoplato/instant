//! The client's store on disk, as the reactor uses it.
//!
//! ```text
//!   reactor (async) ── job ──▶ channel ──▶ writer thread ──▶ SQLite (WAL)
//!        ▲                                   one transaction for every job
//!        └────────── ack, after the commit ──┘ waiting in the channel
//! ```
//!
//! One thread owns the SQLite connection. Jobs reach it through a channel and
//! run in the order they were sent, so what is on disk follows what the
//! reactor did. Every job waiting when the thread wakes shares one
//! transaction and one sync of the disk (a group commit): under load the
//! cost of durability is paid once per batch, not once per write.
//!
//! A job that fails is undone alone and the rest of the batch stands. In a
//! batch that takes a savepoint around each job. A job that is alone needs
//! none: the transaction is its own, and is rolled back whole if it fails.
//! That is the common case when the client is not under load, and it saves
//! two statements a job.
//!
//! A caller is told its job is done only after the commit that holds it has
//! returned. That is the promise behind [`crate::Reactor::enqueue_write`]: when it
//! returns, the write is on disk. When it is not, the caller is told why in
//! SQLite's own words, also when the transaction never began and the job did
//! not run: a full disk, a file that is sealed, another client that keeps the
//! store.
//!
//! A job that only reads ([`Durable::read`]) runs in its place in the same
//! order, in no transaction of the writer's: it takes no write lock, appends
//! nothing to the log and counts no commit. Opening a client over a store
//! that is already its own, and showing the rows the store holds, read and
//! write nothing.
//!
//! The tables, and what the database keeps true about them by itself, are in
//! [`crate::persist`]. This module adds the thread and nothing else.

use crate::counts::function_of;
use crate::error::{ClientError, Result};
pub use crate::persist::{
    Durability, KeptResults, PageLimit, PersistMetrics, RefusalKind, RefusedCounts, RefusedSummary, Retention,
    Settings, WhenFull, Written,
};
use crate::persist::{self, Meters, OpenOptions, Store, Tx};
use instant_core::attrs::AttrsStore;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{mpsc, Arc};

/// How many jobs one transaction takes at most. A batch larger than this
/// would hold the database's write lock, and delay every ack in it, for
/// longer than one sync is worth.
const MAX_BATCH: usize = 256;

/// How the client's store is opened.
#[derive(Clone)]
pub struct DurableOptions {
    /// How hard a commit is pushed to the disk. `Full` by default: a write
    /// that `enqueue_write` returned for survives a power cut. `Normal` is
    /// what an app on Apple's own SQLite gets, and is the setting to compare
    /// with one: see [`Durability::Normal`].
    pub durability: Durability,
    /// How many refused writes are kept. Every one by default.
    pub refused: Retention,
    /// Which query results are kept, for a client that shows them before it
    /// has heard from the server, or cannot hear from it.
    pub results: KeptResults,
    /// The file system SQLite goes through, by the name the host registered
    /// it under: see [`OpenOptions::vfs`].
    pub vfs: Option<String>,
}

impl Default for DurableOptions {
    fn default() -> Self {
        DurableOptions {
            durability: Durability::Full,
            refused: Retention::KeepAll,
            results: KeptResults::default(),
            vfs: None,
        }
    }
}

/// Whether a job has the transaction to itself.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Company {
    /// The only job of its transaction: its failure undoes the transaction.
    Alone,
    /// One of several: its failure must undo it alone (a savepoint).
    Shared,
}

/// A change the store's thread is sent: run in a transaction, then told how
/// that ended, whether or not it came to run.
trait Change: Send {
    /// What it is called where what it wrote is counted.
    fn is(&self) -> &'static str;

    /// Make it. False when it failed, and is undone.
    fn make(&mut self, tx: &mut Tx<'_>, company: Company) -> bool;

    /// The transaction committed (`None`), or it did not begin or commit, and
    /// why.
    fn ended(self: Box<Self>, failure: Option<String>);
}

/// A [`Change`] made by `f`. `tell` is called once, whatever happens, with
/// what `f` returned once that is on disk, or with why it is not: also when
/// the job is dropped because the store closed before its turn.
struct Job<T, F, E: FnOnce(std::result::Result<T, String>)> {
    /// The function that `f` is written in.
    is: &'static str,
    f: Option<F>,
    made: Option<persist::Result<T>>,
    tell: Option<E>,
}

impl<T, F, E> Job<T, F, E>
where
    T: Send + 'static,
    F: FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send + 'static,
    E: FnOnce(std::result::Result<T, String>) + Send + 'static,
{
    fn work(f: F, tell: E) -> Work {
        Work::Write(Box::new(Job { is: function_of(&f), f: Some(f), made: None, tell: Some(tell) }))
    }
}

impl<T, F, E> Change for Job<T, F, E>
where
    T: Send,
    F: FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send,
    E: FnOnce(std::result::Result<T, String>) + Send,
{
    fn is(&self) -> &'static str {
        self.is
    }

    fn make(&mut self, tx: &mut Tx<'_>, company: Company) -> bool {
        self.made = self.f.take().map(|f| match company {
            Company::Alone => f(tx),
            Company::Shared => tx.nested(f),
        });
        matches!(self.made, Some(Ok(_)))
    }

    fn ended(mut self: Box<Self>, failure: Option<String>) {
        let told = match (failure, self.made.take()) {
            (Some(why), _) => Err(why),
            (None, Some(made)) => made.map_err(|error| error.to_string()),
            // Not reached: a transaction that ended well ran every job of it.
            (None, None) => return,
        };
        if let Some(tell) = self.tell.take() {
            tell(told);
        }
    }
}

impl<T, F, E: FnOnce(std::result::Result<T, String>)> Drop for Job<T, F, E> {
    fn drop(&mut self) {
        if let Some(tell) = self.tell.take() {
            tell(Err(CLOSED.to_string()));
        }
    }
}

/// What is said of a job the store closed before.
const CLOSED: &str = "the store is closed";

/// A job that reads: run against the store between two transactions, in none.
type ReadJob = Box<dyn FnOnce(&mut Store) + Send>;

/// What the store's thread is sent.
enum Work {
    Write(Box<dyn Change>),
    Read(ReadJob),
    /// End, with the file closed, and say so.
    Close(tokio::sync::oneshot::Sender<()>),
}

/// A handle to the store. Cheap to clone; the file closes when the last
/// handle is dropped and the thread has finished what it was sent, or when
/// one is told to [`Durable::close`] it.
#[derive(Clone)]
pub struct Durable {
    jobs: mpsc::Sender<Work>,
    results: KeptResults,
    meters: Arc<Meters>,
}

impl std::fmt::Debug for Durable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Durable").finish_non_exhaustive()
    }
}

fn persistence(error: impl std::fmt::Display) -> ClientError {
    ClientError::Persistence(error.to_string())
}

impl Durable {
    /// Open the store at `path`, creating it when it is new.
    pub fn open(path: impl AsRef<Path>, options: DurableOptions) -> Result<Durable> {
        let store = Store::open(
            path,
            OpenOptions {
                durability: options.durability,
                refused: options.refused,
                clock: None,
                vfs: options.vfs,
            },
        )
        .map_err(persistence)?;
        Ok(Self::spawn(store, options.results))
    }

    /// A store in memory: the same code paths with nothing kept after the
    /// last handle is dropped.
    pub fn in_memory(options: DurableOptions) -> Result<Durable> {
        let store = Store::open_in_memory_with(OpenOptions {
            durability: options.durability,
            refused: options.refused,
            clock: None,
            vfs: None,
        })
        .map_err(persistence)?;
        Ok(Self::spawn(store, options.results))
    }

    fn spawn(mut store: Store, results: KeptResults) -> Durable {
        let (jobs, inbox) = mpsc::channel::<Work>();
        let meters = store.meters();
        // Its thread is nobody else's: what it says is heard by whoever hears
        // the one that opened the store. With nobody there, it is left to
        // whoever comes to hear the whole program.
        let heard_by = tracing::dispatcher::get_default(|by| {
            (!by.is::<tracing::subscriber::NoSubscriber>()).then(|| by.clone())
        });
        std::thread::Builder::new()
            .name("instant-store".into())
            .spawn(move || {
                let _heard = heard_by.as_ref().map(tracing::dispatcher::set_default);
                let mut batch: Vec<Work> = Vec::new();
                let mut writes: Vec<Box<dyn Change>> = Vec::new();
                // Whether a long run is being put into its tables: a part at a
                // time, while nothing else is asked.
                let mut settling = false;
                // Ends when every handle is gone and the channel is empty,
                // or when it is told to.
                let closed = 'open: loop {
                    settling = settling || store.run_is_long();
                    let first = if settling {
                        match inbox.try_recv() {
                            Ok(work) => work,
                            Err(mpsc::TryRecvError::Empty) => {
                                settling = store.settle_a_part();
                                continue;
                            }
                            Err(mpsc::TryRecvError::Disconnected) => break 'open None,
                        }
                    } else {
                        match inbox.recv() {
                            Ok(work) => work,
                            Err(_) => break 'open None,
                        }
                    };
                    batch.push(first);
                    while batch.len() < MAX_BATCH {
                        match inbox.try_recv() {
                            Ok(work) => batch.push(work),
                            Err(_) => break,
                        }
                    }
                    // In the order sent: each run of writes shares one
                    // transaction, and a read runs between two of them, so
                    // it sees every write sent before it and none after.
                    for work in batch.drain(..) {
                        match work {
                            Work::Write(job) => writes.push(job),
                            Work::Read(read) => {
                                Self::commit(&mut store, &mut writes);
                                read(&mut store);
                            }
                            // What was sent after it is dropped, which tells
                            // whoever waits on it.
                            Work::Close(done) => {
                                Self::commit(&mut store, &mut writes);
                                break 'open Some(done);
                            }
                        }
                    }
                    Self::commit(&mut store, &mut writes);
                };
                drop(store);
                if let Some(done) = closed {
                    let _ = done.send(());
                }
            })
            .expect("start the store's thread");
        Durable {
            jobs,
            results,
            meters,
        }
    }

    /// Run the writes gathered so far in one transaction, and tell each how it
    /// ended.
    fn commit(store: &mut Store, writes: &mut Vec<Box<dyn Change>>) {
        let ended = match writes.as_mut_slice() {
            [] => return,
            // One by itself needs no savepoint: its failure rolls the
            // transaction back, which undoes exactly that job.
            [alone] => store.write_as(alone.is(), |tx| ((), alone.make(tx, Company::Alone))),
            several => store.write_as(&Self::name(several), |tx| {
                for job in several {
                    job.make(tx, Company::Shared);
                }
                ((), true)
            }),
        };
        let failure = ended.err().map(|error| error.to_string());
        for job in writes.drain(..) {
            job.ended(failure.clone());
        }
    }

    /// What jobs that share a transaction are counted as, for they write their
    /// pages together: each of them once.
    fn name(jobs: &[Box<dyn Change>]) -> String {
        let names: BTreeSet<_> = jobs.iter().map(|job| job.is()).collect();
        names.into_iter().collect::<Vec<_>>().join("+")
    }

    /// Run `f` in the store and wait for its commit. The error of `f` undoes
    /// `f` alone.
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send + 'static,
    ) -> Result<T> {
        self.begin(f).await
    }

    /// [`Durable::run`] in two steps: `f` is sent to the store here, at
    /// once, in order with every other job; the future that comes back waits
    /// for its commit. For a caller that must fix the order of its job while
    /// it holds a lock it must not wait under.
    pub fn begin<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<T>> + Send + 'static {
        let (done, wait) = tokio::sync::oneshot::channel();
        // A store that is closed drops what it is sent, which tells `wait`.
        let _ = self.jobs.send(Job::work(f, move |told| {
            let _ = done.send(told);
        }));
        async move { wait.await.unwrap_or_else(|_| Err(CLOSED.to_string())).map_err(persistence) }
    }

    /// Run `f` against one consistent view of the store and wait for its
    /// answer. It reads only: no write lock is taken, nothing is appended to
    /// the log, and no commit is made or counted. Whatever `f` changes is
    /// undone.
    ///
    /// It runs in its place among the jobs sent, so it sees every write sent
    /// before it, committed.
    pub async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send + 'static,
    ) -> Result<T> {
        self.begin_read(f).await
    }

    /// [`Durable::read`] in two steps, as [`Durable::begin`] is
    /// [`Durable::run`] in two: the read takes its place among the jobs
    /// here, at once, and the future that comes back waits for it. For a
    /// caller that must fix what the read comes after while it holds a lock
    /// it must not wait under.
    pub fn begin_read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<T> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<T>> + Send + 'static {
        self.between(|store| store.read(f))
    }

    /// Send `f` to the store without waiting. It runs after everything sent
    /// before it. A failure is an error in the log: nobody is waiting to be
    /// told.
    pub fn submit(
        &self,
        what: &'static str,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<()> + Send + 'static,
    ) {
        self.submit_or(what, f, || {});
    }

    /// [`Durable::submit`], with `failed` called (on the store's thread) when
    /// `f` or its commit failed: for a caller that keeps something in memory
    /// about what the disk holds, and must stop believing it.
    pub fn submit_or(
        &self,
        what: &'static str,
        f: impl FnOnce(&mut Tx<'_>) -> persist::Result<()> + Send + 'static,
        failed: impl FnOnce() + Send + 'static,
    ) {
        // Whether it is told here or on the store's thread, it is told once.
        let _ = self.jobs.send(Job::work(f, move |told| {
            let Err(why) = told else { return };
            if why == CLOSED {
                // Whoever closed it knows.
                tracing::debug!("instant-client: {CLOSED}, and did not {what}");
            } else {
                tracing::error!(
                    name: "store.work-failed",
                    work = what,
                    error = %why,
                    "instant-client: the store could not {what}: {why}"
                );
            }
            failed();
        }));
    }

    /// Let go of the file, once every job sent before is done, whoever still
    /// holds a handle: a job sent after this fails. Returns with the file
    /// closed, so that it can be renamed, or opened by another process that
    /// must be the only one.
    pub async fn close(&self) {
        let (done, closed) = tokio::sync::oneshot::channel();
        if self.jobs.send(Work::Close(done)).is_ok() {
            // An error is a thread that has ended, its file closed with it.
            let _ = closed.await;
        }
    }

    /// Wait until everything sent so far is committed.
    pub async fn flush(&self) -> Result<()> {
        self.run(|_| Ok(())).await
    }

    /// What each kind of work has written since the store was opened, under
    /// the name of the function it is written in. Jobs that shared a
    /// transaction wrote their pages together, and stand together:
    /// `one+another`.
    pub fn written(&self) -> BTreeMap<String, Written> {
        self.meters.written()
    }

    /// What the store has written since it was opened: commits, entities of
    /// query results, bytes, and the outbox's rows. Read it before and after
    /// a piece of work to hold that work to a number.
    pub fn metrics(&self) -> PersistMetrics {
        self.meters.read()
    }

    /// The settings the store's connection runs with, read back from
    /// SQLite: the page size the file has, how commits are synced, when the
    /// log is checkpointed.
    pub async fn settings(&self) -> Result<Settings> {
        self.run(|tx| tx.settings()).await
    }

    /// The file's pages as SQLite counts them ([`persist::Store::file_pages`]),
    /// read after every write sent so far.
    pub async fn file_pages(&self) -> Result<persist::FilePages> {
        self.between(|store| store.file_pages()).await
    }

    /// Write the file again without its free pages
    /// ([`persist::Store::vacuum`]), after every write sent so far and before
    /// any sent later, which wait for it. Returns the file's pages after it.
    pub async fn vacuum(&self) -> Result<persist::FilePages> {
        self.between(|store| store.vacuum()).await
    }

    /// Give back the memory an older store's rows were gathered in, once
    /// they are all in their tables ([`persist::Store::let_go_of_the_run`]).
    pub(crate) async fn let_go_of_the_run(&self) -> Result<()> {
        self.between(|store| store.let_go_of_the_run()).await
    }

    /// Bring the next rows an older store held as one change, which no other
    /// client's comes between ([`persist::older_rows::bring_a_turn`]). The
    /// older store is read on the store's thread for it.
    pub(crate) async fn bring_a_turn(&self, facts: usize, attrs: Option<AttrsStore>) -> Result<persist::OlderRows> {
        self.between(move |store| persist::older_rows::bring_a_turn(store, facts, attrs)).await
    }

    /// Run `f` on the store between two transactions, in its place among the
    /// jobs sent, and wait for its answer.
    fn between<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> persist::Result<T> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<T>> + Send + 'static {
        let (done, wait) = tokio::sync::oneshot::channel();
        let _ = self.jobs.send(Work::Read(Box::new(move |store| {
            let _ = done.send(f(store).map_err(persistence));
        })));
        // A store that is closed drops what it is sent, and `done` with it.
        async move { wait.await.map_err(|_| persistence(CLOSED))? }
    }

    /// Which query results stay ([`DurableOptions::results`]).
    pub(crate) fn results_kept(&self) -> KeptResults {
        self.results
    }
}
