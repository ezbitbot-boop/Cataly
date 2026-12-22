//! The store (DESIGN 7): one SQLite file in WAL mode with `synchronous=FULL`, embedded migrations, a
//! single writer thread that takes typed requests and batches them into one transaction, and a small
//! pool of read-only connections.

pub(crate) mod coord;
pub(crate) mod host;
pub(crate) mod lanes;
pub(crate) mod lead;
pub(crate) mod promise;
mod read;
pub(crate) mod relay;
mod schema;
mod writer;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;

use crate::sys::ErrorClass;
use crate::sys::latency::Latency;

pub(crate) use read::Reads;
pub(crate) use schema::latest as latest_schema;
use writer::Request;

/// Concurrent reads per queue. Ordinary reads and followers have independent permits.
const READERS: u16 = 2;
/// Keep the second reader across bursts, not for the lifetime of the hub.
const SPARE_IDLE: Duration = Duration::from_secs(5);
/// Let overlapping short reads share a warm connection before opening another.
const READER_HANDOFF: Duration = Duration::from_millis(1);
/// Page cache of the writer's connection, in KiB (DESIGN 7.2: 1 MiB); a reader's is a quarter.
const CACHE_KIB: i64 = 1024;
/// How long the writer waits for the write lock while another connection holds it for a moment
/// (a reader re-reading a WAL index it caught mid-update, a checkpoint, the owner's `sqlite3`).
/// A lock held longer fails the write, and the hub exits.
const WRITE_WAIT_MS: u32 = 5000;
/// Bound the work per cleanup pass, including after a restart with a backlog.
const OUTPUT_CLEANUP_LIMIT: u32 = 128;
const OUTPUT_RETRY_MS: i64 = 10 * 60 * 1000;

/// A store operation failed.
#[derive(Debug, Clone)]
pub(crate) enum StoreError {
    Sql(String),
    Io(String),
    /// The writer thread is gone; the hub must exit.
    WriterGone,
    /// The schema on disk needs a newer binary.
    TooNew {
        found: i64,
        known: i64,
        backup: Option<PathBuf>,
    },
}

/// A [`Store::read`] closure with its result type erased.
type ErasedRead =
    Box<dyn FnOnce(&Reads) -> Result<Box<dyn std::any::Any + Send>, rusqlite::Error> + Send>;

impl StoreError {
    pub(crate) fn class(&self) -> ErrorClass {
        match self {
            Self::Sql(_) | Self::Io(_) => ErrorClass::Transient,
            Self::WriterGone | Self::TooNew { .. } => ErrorClass::Fatal,
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(e) => write!(f, "store: {e}"),
            Self::Io(e) => write!(f, "store file: {e}"),
            Self::WriterGone => f.write_str("store writer stopped"),
            Self::TooNew {
                found,
                known,
                backup: Some(backup),
            } => write!(
                f,
                "store schema v{found} needs a newer cataly (this one knows v{known}); install the newer \
                 version or restore {}",
                backup.display()
            ),
            Self::TooNew {
                found,
                known,
                backup: None,
            } => write!(
                f,
                "store schema v{found} needs a newer cataly (this one knows v{known}); install the newer \
                 version; no verified compatible backup was found to restore"
            ),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e.to_string())
    }
}

/// One stored event, as the stream, the CLI and the event log see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EventRecord {
    pub(crate) id: i64,
    pub(crate) at_ms: i64,
    pub(crate) job: String,
    pub(crate) subject: String,
    pub(crate) kind: String,
    pub(crate) severity: String,
    pub(crate) text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) body_path: Option<String>,
    pub(crate) urgent: bool,
    pub(crate) dry: bool,
    /// The named fields as one JSON object, for destinations that word the event themselves.
    #[serde(skip)]
    pub(crate) fields: Option<String>,
}

/// The part of an event needed to group and print it in the away digest.
pub(crate) struct EventSummary {
    pub(crate) at_ms: i64,
    pub(crate) kind: String,
    pub(crate) severity: String,
    pub(crate) text: String,
}

/// An event to append, with the destinations it is routed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NewEvent {
    pub(crate) at_ms: i64,
    pub(crate) job: String,
    pub(crate) subject: String,
    pub(crate) kind: &'static str,
    pub(crate) severity: &'static str,
    pub(crate) text: String,
    pub(crate) body: Option<String>,
    pub(crate) body_path: Option<String>,
    /// The named fields as one JSON object (`None` when there are none).
    pub(crate) fields: Option<String>,
    pub(crate) urgent: bool,
    pub(crate) dry: bool,
    pub(crate) destinations: Vec<String>,
}

/// A job's durable scheduling state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobRow {
    pub(crate) name: String,
    pub(crate) kind: String,
    pub(crate) trigger: String,
    pub(crate) held: bool,
    pub(crate) consumed: bool,
    pub(crate) needs_ack: bool,
    pub(crate) next_due_ms: Option<i64>,
    pub(crate) skipped: i64,
    pub(crate) created_ms: i64,
}

/// Changes to a job row; `None` leaves a field as it is.
#[derive(Debug, Clone, Default)]
pub(crate) struct JobPatch {
    pub(crate) held: Option<bool>,
    pub(crate) consumed: Option<bool>,
    pub(crate) needs_ack: Option<bool>,
    /// `Some(None)` clears the due time; `None` leaves it.
    #[allow(clippy::option_option)]
    pub(crate) next_due_ms: Option<Option<i64>>,
    pub(crate) add_skipped: i64,
}

/// Keep one scheduler request within the writer's transaction budget.
pub(crate) const JOB_BATCH: usize = writer::BATCH;

/// Registers a configured job; a changed trigger replaces the next due time unless consumed.
#[derive(Debug, Clone)]
pub(crate) struct JobRegistration {
    pub(crate) name: String,
    pub(crate) kind: &'static str,
    pub(crate) trigger: String,
    pub(crate) next_due_ms: Option<i64>,
    pub(crate) now_ms: i64,
    /// Start a re-enabled recurring schedule afresh, unless consumed.
    pub(crate) restart: bool,
    /// Discard trial state when switching to live operation.
    pub(crate) discard_dry: bool,
}

/// One run of a job command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunRecord {
    pub(crate) id: i64,
    pub(crate) job: String,
    pub(crate) dry: bool,
    pub(crate) scheduled_ms: i64,
    pub(crate) started_ms: i64,
    pub(crate) pid: Option<i64>,
    pub(crate) ended_ms: Option<i64>,
    pub(crate) exit_code: Option<i64>,
    pub(crate) signal: Option<i64>,
    pub(crate) timed_out: bool,
    pub(crate) state: String,
    pub(crate) outcome: Option<String>,
    pub(crate) stdout_path: Option<String>,
    pub(crate) stderr_path: Option<String>,
    pub(crate) bytes: Option<i64>,
    pub(crate) output_hash: Option<String>,
    pub(crate) kept: bool,
}

/// Durable record written before a run's child is spawned.
#[derive(Debug, Clone)]
pub(crate) struct RunStart {
    pub(crate) job: String,
    pub(crate) dry: bool,
    pub(crate) scheduled_ms: i64,
    pub(crate) started_ms: i64,
    pub(crate) stdout_path: String,
    pub(crate) stderr_path: Option<String>,
    /// One-shot jobs are consumed (held for good) in the same transaction.
    pub(crate) consume: bool,
}

/// How a run's child ended.
#[derive(Debug, Clone)]
pub(crate) struct RunEnd {
    pub(crate) run: i64,
    pub(crate) ended_ms: i64,
    pub(crate) exit_code: Option<i64>,
    pub(crate) signal: Option<i64>,
    pub(crate) timed_out: bool,
    pub(crate) bytes: i64,
    pub(crate) output_hash: Option<String>,
    pub(crate) outcome: String,
    /// The run was broken off (hub stopping); its job goes on hold and needs an acknowledgement.
    pub(crate) broken: bool,
}

/// One transition-memory change; `value: None` deletes the entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemoryWrite {
    pub(crate) job: String,
    pub(crate) subject: String,
    pub(crate) condition: String,
    pub(crate) dry: bool,
    pub(crate) value: Option<String>,
}

/// The state commit that follows a run's events: transition memory, run state and output bookkeeping.
#[derive(Debug, Clone, Default)]
pub(crate) struct Apply {
    /// The run this commit applies; it becomes `applied`.
    pub(crate) run: Option<i64>,
    /// Replaces the run's recorded outcome (a probe success that fired).
    pub(crate) outcome: Option<String>,
    pub(crate) memory: Vec<MemoryWrite>,
    /// Events and their delivery rows, committed with this state before live fan-out.
    pub(crate) events: Vec<NewEvent>,
    /// An owner tick's next due time; absent for a manual run.
    pub(crate) next_due: Option<(String, i64)>,
    /// Runs relinquishing ownership of their output files in this commit.
    pub(crate) outputs_dropped: Vec<i64>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct OutputCleanup {
    pub(crate) removed: usize,
    pub(crate) missing: usize,
    pub(crate) failed: usize,
}

/// Delivery states of an event at one destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// Claim the delivery; `detail` holds the replay proof, if any, until settlement.
    Attempting,
    /// Bind a claimed, first-attempt channel name to its resolved receiver before sending.
    Resolved,
    Sent,
    Failed,
    Uncertain,
    /// The uncertainty is retained, but its one retry decision is finished.
    UncertainFinal,
}

impl Delivery {
    fn as_str(self) -> &'static str {
        match self {
            Self::Attempting | Self::Resolved => "attempting",
            Self::Sent => "sent",
            Self::Failed => "failed",
            Self::Uncertain | Self::UncertainFinal => "uncertain",
        }
    }
}

pub(crate) struct DeliveryAttempt {
    pub(crate) event_id: i64,
    pub(crate) destination: String,
    pub(crate) uncertain: bool,
    pub(crate) retry_done: bool,
    pub(crate) attempted_ms: Option<i64>,
    /// The unresolved receipt, which may start with a proof. Older rows contain only a reason.
    pub(crate) proof: Option<String>,
}

/// What start-up recovery found.
#[derive(Debug, Clone, Default)]
pub(crate) struct Recovery {
    /// Runs that were in progress when the hub stopped; now broken off, their jobs on hold.
    pub(crate) broken: Vec<RunRecord>,
    /// Runs that finished but whose outcome was not applied; applied again, so events may repeat.
    pub(crate) unapplied: Vec<RunRecord>,
    /// Interrupted attempts, now uncertain. The router checks for proof before any replay.
    pub(crate) uncertain_deliveries: usize,
}

/// A wake often has just a few new events for every subscriber. Lookahead is only
/// requested when the previous page filled and there may be a sustained backlog.
#[derive(Clone, Copy)]
pub(crate) enum FollowRead {
    Wake,
    Lookahead,
}

/// Ramp up only while catching up from an explicit cursor. A lookahead
/// can reuse body storage from the same follower's last completed write.
pub(crate) enum FollowPage {
    Start(oneshot::Sender<EventRecord>),
    FirstLookahead(Vec<String>),
    Steady(Vec<String>),
}

/// Handle to the store: cheap to clone.
#[derive(Clone)]
pub(crate) struct Store {
    tx: mpsc::Sender<Request>,
    readers: Arc<ReaderPool>,
    commit_latency: Latency,
}

#[derive(Default)]
struct IdleReaders {
    warm: Option<Reads>,
    spare: Option<(Instant, Reads)>,
}

struct ReaderPool {
    path: PathBuf,
    idle: Mutex<IdleReaders>,
    spare_ready: Notify,
    warm_turn: tokio::sync::Mutex<()>,
    ordinary: Arc<tokio::sync::Semaphore>,
    follower: Arc<tokio::sync::Semaphore>,
    output_cleanup: Arc<tokio::sync::Mutex<()>>,
    turn_writes: tokio::sync::watch::Sender<std::collections::BTreeMap<String, usize>>,
    #[cfg(windows)]
    _storage: Vec<std::fs::File>,
    #[cfg(test)]
    _scratch: Option<crate::sys::fs::tests::Scratch>,
}

/// Joins the writer thread; `Err` means the writer failed and the hub must exit.
pub(crate) type WriterHandle = std::thread::JoinHandle<Result<(), StoreError>>;

impl Store {
    /// Opens (creating owner-only when missing) and migrates the store, then starts the writer thread.
    pub(crate) fn open(db: &Path, backup_dir: &Path) -> Result<(Self, WriterHandle), StoreError> {
        Self::open_inner(
            db,
            backup_dir,
            #[cfg(test)]
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn open_in_scratch(
        scratch: &crate::sys::fs::tests::Scratch,
        db: &Path,
        backup_dir: &Path,
    ) -> Result<(Self, WriterHandle), StoreError> {
        Self::open_inner(db, backup_dir, Some(scratch.clone()))
    }

    fn open_inner(
        db: &Path,
        backup_dir: &Path,
        #[cfg(test)] scratch: Option<crate::sys::fs::tests::Scratch>,
    ) -> Result<(Self, WriterHandle), StoreError> {
        #[cfg(unix)]
        prepare_file(db)?;
        #[cfg(windows)]
        let storage = prepare_file(db)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        #[cfg(unix)]
        let flags = flags | OpenFlags::SQLITE_OPEN_CREATE;
        let mut conn = Connection::open_with_flags(db, flags)?;
        conn.execute_batch(&format!(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; \
             PRAGMA journal_size_limit=1048576; PRAGMA busy_timeout={WRITE_WAIT_MS}; \
             PRAGMA cache_size=-64;"
        ))?;
        // Schema creation touches every table and index once. Don't fill the
        // long-lived writer's cache with those pages before any job runs.
        schema::migrate(&mut conn, backup_dir)?;
        // Release clean migration pages before the normal write workload begins.
        conn.execute_batch("PRAGMA shrink_memory;")?;
        conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
        let commit_latency = Latency::default();
        let (tx, handle) = writer::start(
            conn,
            commit_latency.clone(),
            #[cfg(test)]
            scratch.clone(),
        )?;
        let readers = Arc::new(ReaderPool {
            path: db.to_path_buf(),
            idle: Mutex::default(),
            spare_ready: Notify::new(),
            warm_turn: tokio::sync::Mutex::new(()),
            ordinary: Arc::new(tokio::sync::Semaphore::new(usize::from(READERS))),
            follower: Arc::new(tokio::sync::Semaphore::new(usize::from(READERS))),
            output_cleanup: Arc::default(),
            turn_writes: tokio::sync::watch::Sender::new(std::collections::BTreeMap::new()),
            #[cfg(windows)]
            _storage: storage,
            #[cfg(test)]
            _scratch: scratch,
        });
        Ok((
            Self {
                tx,
                readers,
                commit_latency,
            },
            handle,
        ))
    }

    pub(crate) fn commit_latency(&self) -> &Latency {
        &self.commit_latency
    }

    /// Keep one warm reader. The deadline lives in the pool so maintenance can
    /// interrupt this wait for cleanup or shutdown without losing a pending trim.
    pub(crate) async fn retire_spare_reader(&self) {
        let spare = loop {
            let deadline = {
                let mut idle = self
                    .readers
                    .idle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some((_, reader)) = idle.spare.take_if(|(at, _)| *at <= Instant::now()) {
                    break reader;
                }
                idle.spare.as_ref().map(|(at, _)| *at)
            };
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => self.readers.spare_ready.notified().await,
            }
        };
        // Close SQLite outside the pool lock and off the async workers. Keep
        // the storage handles alive even if shutdown cancels maintenance.
        let pool = Arc::clone(&self.readers);
        let _ = tokio::task::spawn_blocking(move || drop((spare, pool))).await;
    }

    /// Queues one request in the writer's order; the receiver answers after its commit.
    async fn queue<T>(
        &self,
        make: impl FnOnce(writer::Reply<T>) -> Request,
    ) -> Result<oneshot::Receiver<Result<T, StoreError>>, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(make(reply))
            .await
            .map_err(|_| StoreError::WriterGone)?;
        Ok(rx)
    }

    async fn call<T>(
        &self,
        make: impl FnOnce(writer::Reply<T>) -> Request,
    ) -> Result<T, StoreError> {
        self.queue(make)
            .await?
            .await
            .map_err(|_| StoreError::WriterGone)?
    }

    pub(crate) async fn append_events(
        &self,
        events: Vec<NewEvent>,
    ) -> Result<Vec<EventRecord>, StoreError> {
        self.commit(Apply {
            events,
            ..Apply::default()
        })
        .await
    }

    /// In configuration order. An error stops registration at the first failed job.
    pub(crate) async fn register_jobs(
        &self,
        jobs: Vec<JobRegistration>,
    ) -> Result<Vec<JobRow>, StoreError> {
        debug_assert!((1..=JOB_BATCH).contains(&jobs.len()));
        self.call(|r| Request::RegisterJobs(jobs, r)).await
    }

    pub(crate) async fn patch_job(
        &self,
        name: String,
        patch: JobPatch,
    ) -> Result<Option<JobRow>, StoreError> {
        self.patch_job_with_events(name, patch, Vec::new())
            .await
            .map(|(_, row)| row)
    }

    /// Changes the job and appends its events in the same transaction.
    pub(crate) async fn patch_job_with_events(
        &self,
        name: String,
        patch: JobPatch,
        events: Vec<NewEvent>,
    ) -> Result<(Vec<EventRecord>, Option<JobRow>), StoreError> {
        self.call(|r| Request::PatchJob(name, patch, events, r))
            .await
    }

    pub(crate) async fn run_started(&self, start: RunStart) -> Result<i64, StoreError> {
        self.call(|r| Request::RunStarted(start, r)).await
    }

    pub(crate) async fn run_pid(&self, run: i64, pid: i64) -> Result<(), StoreError> {
        self.call(|r| Request::RunPid(run, pid, r)).await
    }

    pub(crate) async fn run_ended(&self, end: RunEnd) -> Result<(), StoreError> {
        self.call(|r| Request::RunEnded(end, r)).await
    }

    pub(crate) async fn apply(&self, apply: Apply) -> Result<(), StoreError> {
        self.commit(apply).await.map(drop)
    }

    pub(crate) async fn commit(&self, apply: Apply) -> Result<Vec<EventRecord>, StoreError> {
        self.call(|r| Request::Apply(apply, r)).await
    }

    pub(crate) async fn delivery(
        &self,
        event_id: i64,
        destination: String,
        state: Delivery,
        detail: Option<String>,
    ) -> Result<(), StoreError> {
        self.call(|r| Request::Delivery {
            event_id,
            destination,
            state,
            detail,
            reply: r,
        })
        .await
    }

    pub(crate) async fn recover(&self, now_ms: i64) -> Result<Recovery, StoreError> {
        self.call(|r| Request::Recover(now_ms, r)).await
    }

    /// Applies retention and records output unlinks in the same commit.
    pub(crate) async fn maintain(&self, now_ms: i64) -> Result<(), StoreError> {
        self.call(|r| Request::Maintain(now_ms, r)).await
    }

    /// Unlinks a bounded batch of committed, unreferenced files and postpones failed attempts.
    pub(crate) async fn cleanup_outputs(&self, now_ms: i64) -> Result<OutputCleanup, StoreError> {
        let guard = Arc::clone(&self.readers.output_cleanup).lock_owned().await;
        let paths = self
            .read(move |r| {
                r.0.prepare_cached(
                    "SELECT path FROM output_cleanup WHERE retry_ms <= ?1 \
                     ORDER BY retry_ms, path LIMIT ?2",
                )?
                .query_map(rusqlite::params![now_ms, OUTPUT_CLEANUP_LIMIT], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await?;
        if paths.is_empty() {
            return Ok(OutputCleanup::default());
        }
        // If the caller cancels, a second pass must still wait for the in-flight unlinks.
        let (guard, counts, done, failed) = tokio::task::spawn_blocking(move || {
            let mut counts = OutputCleanup::default();
            let mut done = Vec::new();
            let mut failed = Vec::new();
            for path in paths {
                match std::fs::remove_file(&path) {
                    Ok(()) => {
                        counts.removed += 1;
                        done.push(path);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        counts.missing += 1;
                        done.push(path);
                    }
                    Err(e) => {
                        counts.failed += 1;
                        crate::log::warn(
                            "output cleanup failed",
                            &[("path", &path), ("error", &e)],
                        );
                        failed.push(path);
                    }
                }
            }
            (guard, counts, done, failed)
        })
        .await
        .map_err(|e| StoreError::Io(format!("output cleanup task: {e}")))?;
        self.call(|reply| Request::FinishOutputCleanup {
            done,
            failed,
            retry_ms: now_ms.saturating_add(OUTPUT_RETRY_MS),
            reply,
        })
        .await?;
        drop(guard);
        Ok(counts)
    }

    /// Use the follower queue for subscription, wake and replay reads.
    pub(crate) fn read_follower<T: Send + 'static>(
        &self,
        mode: FollowRead,
        f: impl FnOnce(&Reads) -> rusqlite::Result<T> + Send + 'static,
    ) -> impl Future<Output = Result<T, StoreError>> {
        self.read_pooled(Some(mode), f)
    }

    /// Runs a read on a pooled read-only connection, off the async workers.
    pub(crate) fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Reads) -> rusqlite::Result<T> + Send + 'static,
    ) -> impl Future<Output = Result<T, StoreError>> {
        self.read_pooled(None, f)
    }

    async fn read_pooled<T: Send + 'static>(
        &self,
        follower: Option<FollowRead>,
        f: impl FnOnce(&Reads) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let value = self
            .read_erased(
                follower,
                Box::new(move |reads| {
                    f(reads).map(|v| Box::new(v) as Box<dyn std::any::Any + Send>)
                }),
            )
            .await?;
        value
            .downcast::<T>()
            .map(|v| *v)
            .map_err(|_| StoreError::Io("read task: result type mismatch".into()))
    }

    /// The one copy of [`Store::read`]'s blocking-pool machinery, shared by every caller.
    async fn read_erased(
        &self,
        follower: Option<FollowRead>,
        f: ErasedRead,
    ) -> Result<Box<dyn std::any::Any + Send>, StoreError> {
        let pool = Arc::clone(&self.readers);
        // Queue before spawning: a startup burst otherwise opens a SQLite connection
        // per blocking worker, only to discard all but READERS. A long ordinary read
        // (such as a backup) must not hold up the follower queue or vice versa.
        let (queue, permits) = match follower {
            None => (&pool.ordinary, 1),
            // Take turns on the warm connection at subscription and after a wake.
            Some(FollowRead::Wake) => (&pool.follower, u32::from(READERS)),
            Some(FollowRead::Lookahead) => (&pool.follower, 1),
        };
        let permit = Arc::clone(queue)
            .acquire_many_owned(permits)
            .await
            .map_err(|_| StoreError::Io("reader pool closed".into()))?;
        // This hint can be released on cancellation. The actual permit stays
        // with the blocking operation. Followers never queue for this turn.
        let _turn = match follower {
            None => self.readers.prefer_warm().await,
            Some(_) => None,
        };
        tokio::task::spawn_blocking(move || {
            let reads = pool.take()?;
            let result = f(&reads);
            pool.give(reads);
            // Return the connection before waking another reader, even if the
            // caller was cancelled or is still sending the previous page.
            drop(permit);
            result.map_err(StoreError::from)
        })
        .await
        .map_err(|e| StoreError::Io(format!("read task: {e}")))?
    }

    /// One session-host mutation (sessions, inbox, deliveries, receipts).
    pub(crate) async fn host(&self, write: host::HostWrite) -> Result<host::HostDone, StoreError> {
        self.call(|r| Request::Host(Box::new(write), r)).await
    }

    /// Reserve a session before changing its live settings. Only recovery may replace a
    /// reservation, and only the one identified by `replace`.
    pub(crate) async fn begin_model_change(
        &self,
        key: &str,
        id: &str,
        payload: &str,
        replace: Option<&str>,
    ) -> Result<(), StoreError> {
        self.call(|reply| Request::BeginModelChange {
            key: key.into(),
            id: id.into(),
            payload: payload.into(),
            replace: replace.map(str::to_owned),
            reply,
        })
        .await
    }

    /// Release only the reservation that the caller completed.
    pub(crate) async fn finish_model_change(&self, key: &str, id: &str) -> Result<(), StoreError> {
        self.call(|r| Request::FinishModelChange(key.into(), id.into(), r))
            .await
    }

    /// One relay mutation (positions, arrival queue, hand-offs, replies).
    pub(crate) async fn relay(
        &self,
        write: relay::RelayWrite,
    ) -> Result<relay::RelayDone, StoreError> {
        self.call(|r| Request::Relay(Box::new(write), r)).await
    }

    /// One relay mutation queued now, its answer awaited later. The writer applies requests in
    /// the order they were queued, so a write queued after this one never commits before it: a
    /// live arrival's hand-off can start while the arrival commits (decision 15).
    pub(crate) async fn relay_queued(
        &self,
        write: relay::RelayWrite,
    ) -> Result<impl Future<Output = Result<relay::RelayDone, StoreError>> + use<>, StoreError>
    {
        let rx = self.queue(|r| Request::Relay(Box::new(write), r)).await?;
        Ok(async move { rx.await.map_err(|_| StoreError::WriterGone)? })
    }

    /// One lead-record mutation (stream jobs, meta values, once-only owner messages, reminders).
    pub(crate) async fn lead(&self, write: lead::LeadWrite) -> Result<lead::LeadDone, StoreError> {
        self.call(|r| Request::Lead(Box::new(write), r)).await
    }

    /// One lane mutation (records, reports, steps, thread journal).
    pub(crate) async fn lanes(
        &self,
        write: lanes::LaneWrite,
    ) -> Result<lanes::LaneDone, StoreError> {
        self.call(|r| Request::Lanes(Box::new(write), r)).await
    }

    /// One coordination-record mutation (queued launches, items, planner, verdicts, files, rules,
    /// board posts).
    pub(crate) async fn coord(
        &self,
        write: coord::CoordWrite,
    ) -> Result<coord::CoordDone, StoreError> {
        self.call(|r| Request::Coord(Box::new(write), r)).await
    }
}

impl ReaderPool {
    /// Idle polls tend to arrive together. Give the current read a chance to
    /// finish instead of immediately paying for a second schema and page cache.
    /// A cached spare or a longer read still permits ordinary reads in parallel.
    async fn prefer_warm(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if let Ok(turn) = self.warm_turn.try_lock() {
            return Some(turn);
        }
        if self
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spare
            .is_some()
        {
            return None;
        }
        tokio::time::timeout(READER_HANDOFF, self.warm_turn.lock())
            .await
            .ok()
    }

    fn take(&self) -> Result<Reads, StoreError> {
        {
            let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
            // Only borrowing the spare cancels its deadline. A serial query
            // can keep using the warm connection even while the spare closes.
            if let Some(reader) = idle
                .warm
                .take()
                .or_else(|| idle.spare.take().map(|(_, r)| r))
            {
                return Ok(reader);
            }
        }
        let conn = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.execute_batch(&format!(
            "PRAGMA busy_timeout=250; PRAGMA cache_size=-{}; PRAGMA query_only=ON;",
            CACHE_KIB / 4
        ))?;
        Ok(Reads(conn))
    }

    fn give(&self, conn: Reads) {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.warm.is_some() && idle.spare.is_some() {
            return;
        }
        if let Some(older) = idle.warm.replace(conn) {
            idle.spare = Some((Instant::now() + SPARE_IDLE, older));
            self.spare_ready.notify_one();
        }
    }
}

/// Creates the database file owner-only before SQLite does (its WAL and shared-memory files copy the
/// main file's mode), and refuses an existing file that is not the owner's.
#[cfg(unix)]
fn prepare_file(db: &Path) -> Result<(), StoreError> {
    match std::fs::symlink_metadata(db) {
        Ok(meta) => {
            crate::sys::fs::check_private_file(db, &meta).map_err(|e| StoreError::Io(e.to_string()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => crate::sys::fs::create_private(db)
            .map(drop)
            .map_err(|e| StoreError::Io(e.to_string())),
        Err(e) => Err(StoreError::Io(format!("{}: {e}", db.display()))),
    }
}

/// NTFS sidecars take the directory's inherited ACL, not the main file's protected ACL. Check the
/// directory and preexisting sidecars before SQLite opens any path-based handle.
#[cfg(windows)]
fn prepare_file(db: &Path) -> Result<Vec<std::fs::File>, StoreError> {
    use crate::sys::fs::{lock_file, open_checked_sidecar, pin_private_storage};

    let parent = db
        .parent()
        .ok_or_else(|| StoreError::Io(format!("{} has no parent", db.display())))?;
    let mut storage = pin_private_storage(parent).map_err(|e| StoreError::Io(e.to_string()))?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut path = db.as_os_str().to_os_string();
        path.push(suffix);
        drop(open_checked_sidecar(Path::new(&path)).map_err(|e| StoreError::Io(e.to_string()))?);
    }
    // Prevent replacement of the validated main database while SQLite owns its handles.
    let (main, _parents) =
        lock_file(db, true).map_err(|e| StoreError::Io(format!("{}: {e}", db.display())))?;
    storage.push(main);
    Ok(storage)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::sys::fs::tests::{Scratch, scratch};

    pub(crate) fn open_temp(tag: &str) -> (Store, WriterHandle, Scratch) {
        let dir = scratch(tag);
        let (store, handle) =
            Store::open_in_scratch(&dir, &dir.join("cataly.db"), &dir.join("backup")).unwrap();
        (store, handle, dir)
    }

    pub(crate) fn event(job: &str, kind: &'static str, destinations: &[&str]) -> NewEvent {
        NewEvent {
            at_ms: 1,
            job: job.into(),
            subject: job.into(),
            kind,
            severity: "info",
            text: format!("{job} {kind}"),
            body: None,
            body_path: None,
            fields: None,
            urgent: false,
            dry: false,
            destinations: destinations.iter().map(|d| (*d).to_string()).collect(),
        }
    }

    #[tokio::test]
    async fn pragmas_and_modes() {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let (store, handle, dir) = open_temp("store-open");
        let mode = store
            .read(|r| {
                r.0.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            })
            .await
            .unwrap();
        assert_eq!(mode, "wal");
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(dir.join("cataly.db")).unwrap().mode() & 0o777,
            0o600
        );
        #[cfg(windows)]
        assert!(
            crate::sys::fs::open_checked_private(&dir.join("cataly.db"))
                .unwrap()
                .is_some()
        );
        // Cross the automatic-checkpoint threshold, then reuse the checkpointed WAL. It may
        // grow for a transaction, but should not retain that high-water allocation afterward.
        let mut large = event("wal-size", "run.done", &[]);
        large.text = "x".repeat(5 * 1024 * 1024);
        store.append_events(vec![large]).await.unwrap();
        store
            .append_events(vec![event("wal-reuse", "run.done", &[])])
            .await
            .unwrap();
        let wal = std::fs::metadata(dir.join("cataly.db-wal")).unwrap().len();
        eprintln!("checkpointed WAL bytes: {wal}");
        assert!(wal <= 1024 * 1024, "retained WAL: {wal}");
        #[cfg(windows)]
        for name in ["cataly.db-wal", "cataly.db-shm"] {
            assert!(
                crate::sys::fs::open_checked_sidecar(&dir.join(name))
                    .unwrap()
                    .is_some()
            );
        }
        drop(store);
        assert!(
            tokio::task::spawn_blocking(move || handle.join())
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
    }

    #[cfg(windows)]
    #[test]
    fn refuses_a_loose_sidecar_before_sqlite_can_open_it() {
        let dir = scratch("store-win-sidecar");
        let wal = dir.join("cataly.db-wal");
        crate::sys::fs::write_atomic(&wal, b"untrusted").unwrap();
        crate::sys::fs::tests::grant_world_read(&wal);
        let db = dir.join("cataly.db");
        let Err(error) = Store::open(&db, &dir.join("backup")) else {
            panic!("opened SQLite beside an unsafe WAL");
        };
        assert!(error.to_string().contains("DACL"));
        assert_eq!(std::fs::read(&wal).unwrap(), b"untrusted");
        assert!(
            !db.exists(),
            "SQLite must not be started before sidecar checks"
        );
    }

    /// The bundled SQLite is built without the parts the store never uses (`.cargo/config.toml`).
    #[tokio::test]
    async fn sqlite_is_built_without_the_unused_parts() {
        let (store, _h, _dir) = open_temp("store-options");
        let options = store
            .read(|r| {
                r.0.prepare("PRAGMA compile_options")?
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()
            })
            .await
            .unwrap();
        let unused: Vec<&String> = options
            .iter()
            .filter(|o| {
                ["FTS3", "FTS5", "RTREE", "SOUNDEX", "DBSTAT", "STAT4"]
                    .iter()
                    .any(|part| o.contains(part))
            })
            .collect();
        assert!(unused.is_empty(), "{unused:?}");
        // Still there: the options every build of the store relies on.
        assert!(options.contains(&"THREADSAFE=1".to_string()), "{options:?}");
    }

    #[tokio::test]
    async fn batched_writes_and_reads() {
        let (store, _h, _dir) = open_temp("store-batch");
        let writes = (0..20).map(|i| {
            let s = store.clone();
            tokio::spawn(async move {
                s.append_events(vec![event(&format!("j{i}"), "run.done", &["x"])])
                    .await
            })
        });
        for w in writes {
            assert_eq!(w.await.unwrap().unwrap().len(), 1);
        }
        let all = store.read(|r| r.events_after(0, 100)).await.unwrap();
        assert_eq!(all.len(), 20);
        let (latest, more) = store
            .read(|r| r.event_page(None, None, 3, |_| true))
            .await
            .unwrap();
        assert_eq!(more, None);
        assert!(
            latest
                .iter()
                .map(|e| e.id)
                .eq(all[17..].iter().map(|e| e.id))
        );
        let pending = store.read(|r| r.waiting_deliveries(100)).await.unwrap();
        assert_eq!(pending.len(), 20);
        assert!(store.commit_latency().summary().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn reusing_a_spare_renews_its_lease_and_keeps_the_hot_reader() {
        use futures_util::FutureExt as _;

        let (store, _writer, _dir) = open_temp("reader-idle");
        let pool = &store.readers;
        // Connection-local values identify a reused handle without relying on
        // allocator addresses or on how many file descriptors SQLite retains.
        let marker = |r: &Reads| {
            r.0.pragma_query_value(None, "busy_timeout", |row| row.get::<_, u32>(0))
                .unwrap()
        };
        let hot = pool.take().unwrap();
        let spare = pool.take().unwrap();
        hot.0.pragma_update(None, "busy_timeout", 101).unwrap();
        spare.0.pragma_update(None, "busy_timeout", 102).unwrap();
        pool.give(spare);
        pool.give(hot);

        {
            let trim = store.retire_spare_reader();
            tokio::pin!(trim);
            assert!(trim.as_mut().now_or_never().is_none());
            tokio::time::advance(SPARE_IDLE / 2).await;
            let hot = pool.take().unwrap();
            let spare = pool.take().unwrap();
            assert_eq!((marker(&hot), marker(&spare)), (101, 102));
            pool.give(spare);
            pool.give(hot);
            tokio::time::advance(SPARE_IDLE / 2).await;
            assert!(trim.as_mut().now_or_never().is_none());
        }

        // An unrelated maintenance pass may interrupt the wait. A serial
        // query must neither extend the spare's life nor evict the hot handle.
        let hot = pool.take().unwrap();
        tokio::time::advance(SPARE_IDLE / 2).await;
        tokio::time::timeout(Duration::from_secs(1), store.retire_spare_reader())
            .await
            .unwrap();
        pool.give(hot);
        let hot = pool.take().unwrap();
        let next = pool.take().unwrap();
        assert_eq!(marker(&hot), 101);
        assert_ne!(marker(&next), 102);
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_short_reads_reuse_the_connection_before_opening_another() {
        use futures_util::FutureExt as _;

        let (store, _writer, _dir) = open_temp("reader-handoff");
        let (started, ready) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let first = store.read(move |r| {
            r.0.pragma_update(None, "busy_timeout", 101)?;
            started.send(()).unwrap();
            wait.blocking_recv().unwrap();
            Ok(())
        });
        tokio::pin!(first);
        assert!(first.as_mut().now_or_never().is_none());
        ready.await.unwrap();
        let next = store.read(|r| {
            r.0.pragma_query_value(None, "busy_timeout", |row| row.get::<_, u32>(0))
        });
        tokio::pin!(next);
        assert!(next.as_mut().now_or_never().is_none());
        release.send(()).unwrap();
        first.await.unwrap();
        assert_eq!(next.await.unwrap(), 101);
    }

    #[tokio::test]
    async fn busy_reads_queue_without_blocking_followers_or_running_cancelled_work() {
        use futures_util::FutureExt as _;
        use std::time::Duration;

        let (store, _h, _dir) = open_temp("store-busy");
        let mut held = Vec::new();
        for _ in 0..READERS {
            let (started, ready) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            let s = store.clone();
            let read = tokio::spawn(async move {
                s.read(move |r| {
                    let cursor = r.last_event_id()?;
                    let _ = started.send(());
                    let _ = wait.blocking_recv();
                    Ok(cursor)
                })
                .await
            });
            held.push((release, read));
            tokio::time::timeout(Duration::from_secs(5), ready)
                .await
                .unwrap()
                .unwrap();
        }

        // Cancelling the caller must not free a slot while its query is running.
        let (resume, caller) = held.pop().unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        // Drop a queued query. It must not be handed to a blocking worker.
        let (ran, mut observed) = oneshot::channel();
        let queued = store.read(move |r| {
            let _ = ran.send(());
            r.last_event_id()
        });
        assert!(queued.now_or_never().is_none());
        assert_eq!(
            observed.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );

        let events = store
            .append_events(vec![event("j", "run.done", &[])])
            .await
            .unwrap();
        let cursor = events[0].id;
        for mode in [FollowRead::Wake, FollowRead::Lookahead] {
            let load = store.read_follower(mode, Reads::last_event_id);
            let seen = tokio::time::timeout(Duration::from_secs(5), load)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(seen, cursor);
        }
        resume.send(()).unwrap();
        for (release, read) in held {
            release.send(()).unwrap();
            assert!(read.await.unwrap().unwrap() < cursor);
        }
        assert_eq!(store.read(Reads::last_event_id).await.unwrap(), cursor);
    }

    #[test]
    fn latest_page_replays_the_same_range_across_a_concurrent_append() {
        let dir = scratch("latest-snapshot");
        let path = dir.join("cataly.db");
        let mut writer = Connection::open(&path).unwrap();
        writer.pragma_update(None, "journal_mode", "WAL").unwrap();
        schema::migrate(&mut writer, &dir.join("backup")).unwrap();
        let insert = |id: i64| {
            writer
                .execute(
                    "INSERT INTO events (id, at_ms, job, subject, kind, severity, text, urgent, dry)
                     VALUES (?1, 1, 'j', 'j', 'run.done', 'info', 'ok', 0, 0)",
                    [id],
                )
                .unwrap();
        };
        for id in [10, 20, 70, 150] {
            insert(id);
        }
        let reads = Reads(Connection::open(&path).unwrap());
        let (latest, more) = reads
            .event_page(None, None, 3, |event| {
                if event.id == 150 {
                    insert(200);
                    return true;
                }
                false
            })
            .unwrap();
        assert!(latest.iter().map(|e| e.id).eq([150]));
        assert_eq!(more, Some(19));
        let replay = reads.events_after(more.unwrap(), 3).unwrap();
        assert!(replay.iter().map(|e| e.id).eq([20, 70, 150]));
    }

    #[tokio::test]
    async fn failed_request_does_not_spoil_its_batch() {
        let (store, _h, _dir) = open_temp("store-savepoint");
        // A severity outside the CHECK list fails its own request; the append beside it survives.
        let mut broken = event("bad", "run.done", &[]);
        broken.severity = "loud";
        let bad = store.append_events(vec![broken]);
        let good = store.append_events(vec![event("j", "run.done", &[])]);
        let (bad, good) = tokio::join!(bad, good);
        assert!(matches!(bad, Err(StoreError::Sql(_))));
        assert_eq!(good.unwrap().len(), 1);
        assert_eq!(
            store.read(|r| r.events_after(0, 10)).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn writer_ends_when_handles_drop() {
        let (store, handle, _dir) = open_temp("store-drop");
        drop(store);
        assert!(
            tokio::task::spawn_blocking(move || handle.join())
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
    }

    #[test]
    fn the_store_scratch_outlives_open_database_handles() {
        let (store, writer, scratch) = open_temp("store-scratch-lifetime");
        let root = scratch.to_path_buf();
        drop(scratch);
        assert!(root.join("cataly.db").is_file());
        drop(store);
        writer.join().unwrap().unwrap();
        assert!(!root.exists(), "{} left behind", root.display());
    }

    /// Another connection may hold the write lock for a moment while the hub runs: here a FULL
    /// checkpoint, opened and closed beside the hub, holds it while it waits for a reader pinned
    /// on an older snapshot. The writer waits it out; failing would end the hub.
    #[tokio::test]
    async fn writer_waits_out_a_checkpoint_beside_it() {
        use std::time::Duration;
        let (store, handle, dir) = open_temp("store-busy");
        let db = dir.join("cataly.db");
        store
            .append_events(vec![event("before", "run.done", &[])])
            .await
            .unwrap();
        let pin = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        pin.execute_batch("BEGIN").unwrap();
        let _: i64 = pin
            .query_row("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap();
        store
            .append_events(vec![event("after", "run.done", &[])])
            .await
            .unwrap();
        let probe = Connection::open(&db).unwrap();
        probe.busy_timeout(Duration::ZERO).unwrap();
        let checkpoint = std::thread::spawn(move || {
            let conn = Connection::open(&db).unwrap();
            conn.busy_timeout(Duration::from_secs(1)).unwrap();
            conn.query_row("PRAGMA wal_checkpoint(FULL)", [], |r| r.get::<_, i64>(0))
                .unwrap()
        });
        // Writes from here on find the write lock held until the checkpoint gives up.
        while probe.execute_batch("BEGIN IMMEDIATE; ROLLBACK;").is_ok() {
            assert!(
                !checkpoint.is_finished(),
                "the checkpoint never held the lock"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        store
            .append_events(vec![event("during", "run.done", &[])])
            .await
            .unwrap();
        assert_eq!(
            checkpoint.join().unwrap(),
            1,
            "the pinned reader kept it waiting"
        );
        drop((pin, store));
        assert!(
            tokio::task::spawn_blocking(move || handle.join())
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
    }

    /// A pruned event's file may be unlinked only if no kept run still names it.
    #[tokio::test]
    async fn maintenance_preserves_files_still_kept_by_a_run() {
        let (store, _h, dir) = open_temp("store-event-files");
        let [pruned, kept, recent] = ["pruned", "kept", "recent"].map(|name| dir.join(name));
        for path in [&pruned, &kept, &recent] {
            std::fs::write(path, "body").unwrap();
        }
        let now = 8 * 24 * 3600 * 1000;
        store
            .run_started(RunStart {
                job: "j".into(),
                dry: false,
                scheduled_ms: now,
                started_ms: now,
                stdout_path: kept.display().to_string(),
                stderr_path: None,
                consume: false,
            })
            .await
            .unwrap();
        let mut events: Vec<NewEvent> = (0..1002)
            .map(|_| event("hub", "stream.line", &[]))
            .collect();
        events[0].body_path = Some(pruned.display().to_string());
        events[1].body_path = Some(kept.display().to_string());
        events[1001].body_path = Some(recent.display().to_string());
        store.append_events(events).await.unwrap();
        store.maintain(now).await.unwrap();
        assert!(pruned.exists());
        assert_eq!(
            store.cleanup_outputs(now).await.unwrap(),
            OutputCleanup {
                removed: 1,
                missing: 0,
                failed: 0,
            }
        );
        assert!(!pruned.exists());
        assert!(kept.exists());
        assert!(recent.exists());
        assert_eq!(
            store.read(|r| r.events_after(0, 2000)).await.unwrap().len(),
            1000
        );
    }
}
