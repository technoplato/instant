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
//! returns, the write is on disk.
//!
//! A job that only reads ([`Durable::read`]) runs in its place in the same
//! order, in no transaction of the writer's: it takes no write lock, appends
//! nothing to the log and counts no commit. Opening a client over a store
//! that is already its own, and showing the rows the store holds, read and
//! write nothing.
//!
//! The tables, and what the database keeps true about them by itself, are in
//! [`crate::persist`]. This module adds the thread and nothing else.

use crate::error::{ClientError, Result};
pub use crate::persist::{
    Durability, PageLimit, PersistMetrics, RefusalKind, RefusedCounts, RefusedSummary, Retention,
    Settings, WhenFull,
};
use crate::persist::{self, Meters, OpenOptions, Store, Tx};
use instant_core::attrs::AttrsStore;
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
    /// How many query results are kept for queries nobody is subscribed to.
    /// The TypeScript client's `queryCacheLimit` default.
    pub query_cache_limit: usize,
}

impl Default for DurableOptions {
    fn default() -> Self {
        DurableOptions {
            durability: Durability::Full,
            refused: Retention::KeepAll,
            query_cache_limit: 10,
        }
    }
}

/// What the writer thread calls once the transaction a job ran in has
/// committed (`None`) or failed to (`Some(why)`).
type Completion = Box<dyn FnOnce(Option<&str>) + Send>;

/// Whether a job has the transaction to itself.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Company {
    /// The only job of its transaction: its failure undoes the transaction.
    Alone,
    /// One of several: its failure must undo it alone (a savepoint).
    Shared,
}

/// A job that has run.
struct Ran {
    /// Whether the job itself failed. Its own error is inside `done`.
    failed: bool,
    done: Completion,
}

type Job = Box<dyn for<'a, 'b> FnOnce(&'a mut Tx<'b>, Company) -> Ran + Send>;

/// A job that reads: run against the store between two transactions, in none.
type ReadJob = Box<dyn FnOnce(&mut Store) + Send>;

/// What the store's thread is sent.
enum Work {
    Write(Job),
    Read(ReadJob),
    /// End, with the file closed, and say so.
    Close(tokio::sync::oneshot::Sender<()>),
}

/// Run `f` so that its failure undoes it and nothing else.
fn step<T>(
    tx: &mut Tx<'_>,
    company: Company,
    f: impl FnOnce(&mut Tx<'_>) -> persist::Result<T>,
) -> persist::Result<T> {
    match company {
        Company::Alone => f(tx),
        Company::Shared => tx.nested(f),
    }
}

/// A handle to the store. Cheap to clone; the file closes when the last
/// handle is dropped and the thread has finished what it was sent, or when
/// one is told to [`Durable::close`] it.
#[derive(Clone)]
pub struct Durable {
    jobs: mpsc::Sender<Work>,
    query_cache_limit: usize,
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
            },
        )
        .map_err(persistence)?;
        Ok(Self::spawn(store, options.query_cache_limit))
    }

    /// A store in memory: the same code paths with nothing kept after the
    /// last handle is dropped.
    pub fn in_memory(options: DurableOptions) -> Result<Durable> {
        let store = Store::open_in_memory_with(OpenOptions {
            durability: options.durability,
            refused: options.refused,
            clock: None,
        })
        .map_err(persistence)?;
        Ok(Self::spawn(store, options.query_cache_limit))
    }

    fn spawn(mut store: Store, query_cache_limit: usize) -> Durable {
        let (jobs, inbox) = mpsc::channel::<Work>();
        let meters = store.meters();
        std::thread::Builder::new()
            .name("instant-store".into())
            .spawn(move || {
                let mut batch: Vec<Work> = Vec::new();
                let mut writes: Vec<Job> = Vec::new();
                let mut ran: Vec<Ran> = Vec::new();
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
                                Self::commit(&mut store, &mut writes, &mut ran);
                                read(&mut store);
                            }
                            // What was sent after it is dropped, which tells
                            // whoever waits on it.
                            Work::Close(done) => {
                                Self::commit(&mut store, &mut writes, &mut ran);
                                break 'open Some(done);
                            }
                        }
                    }
                    Self::commit(&mut store, &mut writes, &mut ran);
                };
                drop(store);
                if let Some(done) = closed {
                    let _ = done.send(());
                }
            })
            .expect("start the store's thread");
        Durable {
            jobs,
            query_cache_limit,
            meters,
        }
    }

    /// Run the writes gathered so far in one transaction, and tell whoever
    /// waits on each.
    fn commit(store: &mut Store, writes: &mut Vec<Job>, ran: &mut Vec<Ran>) {
        match writes.len() {
            0 => return,
            1 => return Self::run_alone(store, writes.pop().expect("one job")),
            _ => {}
        }
        let committed = store.write(|tx| {
            for job in writes.drain(..) {
                ran.push(job(tx, Company::Shared));
            }
            Ok(())
        });
        // A transaction that never began ran none of them: they are dropped
        // here, and whoever waits on one is told.
        writes.clear();
        let failure = committed.err().map(|e| e.to_string());
        for job in ran.drain(..) {
            (job.done)(failure.as_deref());
        }
    }

    /// One job in a transaction of its own: no savepoint. The job's failure
    /// rolls the transaction back, which undoes exactly that job.
    fn run_alone(store: &mut Store, job: Job) {
        let mut ran: Option<Ran> = None;
        let outcome = store.write_if(|tx| {
            let job = job(tx, Company::Alone);
            let keep = !job.failed;
            ran = Some(job);
            ((), keep)
        });
        // Committed, or undone because the job failed: the job's own result
        // is the answer. A commit that failed is the answer instead. A job
        // that never ran (the transaction could not begin) was dropped with
        // the closure, which tells whoever waits on it.
        if let Some(job) = ran {
            let failure = outcome.err().map(|e| e.to_string());
            (job.done)(failure.as_deref());
        }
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
        let job: Job = Box::new(move |tx, company| {
            let result = step(tx, company, f);
            Ran {
                failed: result.is_err(),
                done: Box::new(move |commit_failure| {
                    let _ = done.send(match commit_failure {
                        Some(why) => Err(persistence(why)),
                        None => result.map_err(persistence),
                    });
                }),
            }
        });
        let sent = self.jobs.send(Work::Write(job)).is_ok();
        async move {
            if !sent {
                return Err(persistence("the store's thread has ended"));
            }
            wait.await
                .map_err(|_| persistence("the store could not run or commit the job"))?
        }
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
        let (done, wait) = tokio::sync::oneshot::channel();
        let read: ReadJob = Box::new(move |store| {
            let _ = done.send(store.read(f).map_err(persistence));
        });
        let sent = self
            .jobs
            .send(Work::Read(read))
            .map_err(|_| persistence("the store's thread has ended"));
        async move {
            sent?;
            wait.await
                .map_err(|_| persistence("the store could not run the read"))?
        }
    }

    /// Send `f` to the store without waiting. It runs after everything sent
    /// before it. A failure is logged: nobody is waiting to be told.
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
        /// Calls `failed` when dropped, unless the job landed first: so also
        /// when the job is dropped without having run.
        struct Unless<F: FnOnce()>(Option<F>);
        impl<F: FnOnce()> Unless<F> {
            fn landed(mut self) {
                self.0 = None;
            }
        }
        impl<F: FnOnce()> Drop for Unless<F> {
            fn drop(&mut self) {
                if let Some(failed) = self.0.take() {
                    failed();
                }
            }
        }

        let unless = Unless(Some(failed));
        let job: Job = Box::new(move |tx, company| {
            let result = step(tx, company, f);
            Ran {
                failed: result.is_err(),
                done: Box::new(move |commit_failure| {
                    let failure = match (commit_failure, result) {
                        (Some(why), _) => Some(why.to_string()),
                        (None, Err(e)) => Some(e.to_string()),
                        (None, Ok(())) => None,
                    };
                    match failure {
                        // `unless` is dropped here, which tells the sender.
                        Some(why) => {
                            tracing::warn!("instant-client: the store could not {what}: {why}")
                        }
                        None => unless.landed(),
                    }
                }),
            }
        });
        if self.jobs.send(Work::Write(job)).is_err() {
            tracing::warn!("instant-client: the store's thread has ended; could not {what}");
        }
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
        let job: ReadJob = Box::new(move |store| {
            let _ = done.send(f(store).map_err(persistence));
        });
        let sent = self
            .jobs
            .send(Work::Read(job))
            .map_err(|_| persistence("the store's thread has ended"));
        async move {
            sent?;
            wait.await
                .map_err(|_| persistence("the store could not run the job"))?
        }
    }

    pub(crate) fn query_cache_limit(&self) -> usize {
        self.query_cache_limit
    }
}
