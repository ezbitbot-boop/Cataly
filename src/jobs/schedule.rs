//! The scheduler: one task holding a min-heap of due times (DESIGN 6.2, WS req. 56-58). It sleeps until
//! the next due time, waking early for commands and config changes. Each sleep is capped at 60 s so a
//! wall-clock jump is noticed within a minute; due times are wall-clock instants.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::config::{Config, Job, Trigger, Work};
use crate::store::{EventRecord, JobPatch, JobRegistration, JobRow};
use crate::sys::now_ms;

use super::cron::Cron;
use super::event::{Emit, EventKind, Severity, build};
use super::{Command, Ctx, JobsError, RunClaim, duration_ms, log_failure};

/// An occurrence this late or later is skipped, never replayed.
pub(super) const LATE_MS: i64 = 60_000;
/// The reason a late occurrence is skipped.
pub(super) const LATE: &str = "60 s or more late";
const OVERLAP: &str = "previous run unfinished";
/// Most skipped occurrences counted per evaluation.
const SKIP_COUNT_MAX: u64 = 1000;
/// Longest single sleep.
const MAX_SLEEP: Duration = Duration::from_secs(60);
/// Superseded due times the heap may hold beyond two per job before they are dropped (each
/// reschedule, config reload or command leaves the earlier one until its time comes).
const HEAP_SLACK: usize = 16;

/// What a cron evaluation decided.
struct CronDue<T> {
    run: Option<T>,
    late: u64,
    overlap: u64,
    next: Option<i64>,
}

/// Walks occurrences from `due` up to `now`. The first less than 60 s late must claim execution;
/// a failed claim (or a subsequent timely occurrence) counts as overlap. After counting 1,000 skips,
/// jump over the remaining late occurrences so a timely one can still claim execution.
fn cron_due<T>(
    cron: &Cron,
    tz: &TimeZone,
    due: i64,
    now: i64,
    try_run: impl FnOnce(i64) -> Option<T>,
) -> CronDue<T> {
    let mut try_run = Some(try_run);
    let mut out = CronDue {
        run: None,
        late: 0,
        overlap: 0,
        next: None,
    };
    let next_after = |ms: i64| {
        Timestamp::from_millisecond(ms)
            .ok()
            .and_then(|t| cron.next_after(tz, t))
            .map(Timestamp::as_millisecond)
    };
    let capped = |out: &CronDue<T>| out.late + out.overlap >= SKIP_COUNT_MAX;
    // A stored due time that is not an occurrence (computed under an older rule) moves to the first
    // occurrence at or after it.
    let mut occurrence = next_after(due.saturating_sub(1));
    while let Some(at) = occurrence.filter(|at| *at <= now) {
        if now - at >= LATE_MS {
            out.late += 1;
        } else if let Some(run) = try_run.take().and_then(|claim| claim(at)) {
            out.run = Some(run);
        } else if !capped(&out) {
            out.overlap += 1;
        }
        // Past the cap, only occurrences less than 60 s late are left to look at.
        occurrence = if capped(&out) {
            next_after(at.max(now.saturating_sub(LATE_MS)))
        } else {
            next_after(at)
        };
    }
    out.next = occurrence;
    out
}

/// A condition job's next probe: the later of finish and scheduled time, plus the interval. A
/// backwards clock step therefore never probes early.
pub(super) fn probe_next(scheduled: i64, finished: i64, every: Duration) -> i64 {
    scheduled.max(finished).saturating_add(duration_ms(every))
}

/// The first due time of a newly registered (or changed) job.
fn fresh_due(job: &Job, now: i64) -> Option<i64> {
    match &job.trigger {
        Trigger::Cron { cron, zone, .. } => Timestamp::from_millisecond(now)
            .ok()
            .and_then(|t| cron.next_after(zone, t))
            .map(Timestamp::as_millisecond),
        Trigger::Once { at } => Some(at.as_millisecond()),
        // The first probe or owner tick runs at creation.
        Trigger::Probe { .. } | Trigger::Every { .. } => Some(now),
    }
}

struct Slot {
    job: Arc<Job>,
    row: JobRow,
    generation: u64,
    /// Interval occurrence awaiting its finish; the durable due time is kept for crash replay.
    in_flight: Option<i64>,
}

#[derive(Default)]
struct Sched {
    slots: HashMap<String, Slot>,
    /// A one-shot claim reserves its name until the run finishes, even across remove/re-add.
    pending_once: HashSet<String>,
    heap: BinaryHeap<Reverse<(i64, u64, String)>>,
    generation: u64,
}

pub(super) async fn scheduler(ctx: Arc<Ctx>) -> Result<(), JobsError> {
    let mut commands = ctx.commands.lock().await;
    let mut config_rx = ctx.config.clone();
    let mut shutdown = ctx.shutdown.clone();
    let mut sched = Sched::default();
    let mut config_open = true;
    // Don't pin the startup config and all its jobs across later reloads.
    {
        let initial = Arc::clone(&config_rx.borrow_and_update());
        sched.reconcile(&ctx, &initial, None).await?;
    }
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        let wait = sched.sleep_for(now_ms());
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            command = commands.recv() => match command {
                Some(command) => sched.command(&ctx, command).await?,
                None => return Ok(()),
            },
            changed = config_rx.changed(), if config_open => {
                if changed.is_err() {
                    // No more config changes can come; keep scheduling what is configured.
                    config_open = false;
                    continue;
                }
                let config = Arc::clone(&config_rx.borrow_and_update());
                let previous: HashMap<String, Arc<Job>> =
                    sched.slots.iter().map(|(k, s)| (k.clone(), Arc::clone(&s.job))).collect();
                sched.reconcile(&ctx, &config, Some(&previous)).await?;
            }
            _ = shutdown.changed() => {}
        }
        if !*shutdown.borrow() {
            sched.fire_due(&ctx, now_ms()).await?;
        }
    }
}

impl Sched {
    fn sleep_for(&self, now: i64) -> Duration {
        self.heap.peek().map_or(MAX_SLEEP, |Reverse((due, _, _))| {
            Duration::from_millis(u64::try_from(due.saturating_sub(now)).unwrap_or(0))
                .min(MAX_SLEEP)
        })
    }

    fn schedulable(slot: &Slot) -> bool {
        slot.job.enabled && !slot.row.held && !slot.row.consumed && slot.row.next_due_ms.is_some()
    }

    fn put(&mut self, name: &str, job: Arc<Job>, mut row: JobRow) {
        let in_flight = self.slots.get(name).and_then(|slot| {
            slot.in_flight.filter(|&due| {
                row.next_due_ms == Some(due)
                    && row.kind == slot.row.kind
                    && row.trigger == slot.row.trigger
            })
        });
        // A refresh or reload must not queue a claimed occurrence again while it still owns the
        // durable due time. A changed one-shot also cannot rearm the name while it is being consumed.
        if in_flight.is_some() || self.pending_once.contains(name) {
            row.next_due_ms = None;
        }
        self.generation += 1;
        let slot = Slot {
            job,
            row,
            generation: self.generation,
            in_flight,
        };
        if Self::schedulable(&slot)
            && let Some(due) = slot.row.next_due_ms
        {
            self.heap
                .push(Reverse((due, slot.generation, name.to_string())));
        }
        self.slots.insert(name.to_string(), slot);
        if self.heap.len() > 2 * self.slots.len() + HEAP_SLACK {
            let slots = &self.slots;
            self.heap.retain(|Reverse((_, generation, name))| {
                slots.get(name).is_some_and(|s| s.generation == *generation)
            });
        }
    }

    /// Registers every configured job; with `previous`, an unconsumed recurring job switched from
    /// disabled to enabled restarts its schedule from now, and a job going live discards its dry-run state.
    async fn reconcile(
        &mut self,
        ctx: &Ctx,
        config: &Config,
        previous: Option<&HashMap<String, Arc<Job>>>,
    ) -> Result<(), JobsError> {
        let now = now_ms();
        self.slots.retain(|name, _| config.jobs.contains_key(name));
        for (name, job) in &config.jobs {
            let fresh = fresh_due(job, now);
            let mut row = ctx
                .store
                .register_job(JobRegistration {
                    name: name.clone(),
                    kind: job.kind(),
                    trigger: job.trigger.canonical(),
                    next_due_ms: fresh,
                    now_ms: now,
                })
                .await?;
            if let Some(old) = previous.and_then(|p| p.get(name)) {
                if !row.consumed
                    && !old.enabled
                    && job.enabled
                    && !matches!(job.trigger, Trigger::Once { .. })
                {
                    let patch = JobPatch {
                        next_due_ms: Some(fresh),
                        ..JobPatch::default()
                    };
                    row = ctx
                        .store
                        .patch_job(name.clone(), patch)
                        .await?
                        .unwrap_or(row);
                }
                if old.dry_run && !job.dry_run {
                    ctx.store.discard_dry(name.clone()).await?;
                }
            }
            self.put(name, Arc::clone(job), row);
        }
        Ok(())
    }

    async fn command(&mut self, ctx: &Ctx, command: Command) -> Result<(), JobsError> {
        match command {
            Command::Refresh(name) => self.refresh(ctx, &name).await,
            Command::OnceFinished(name) => {
                self.pending_once.remove(&name);
                Ok(())
            }
            Command::Finished {
                name,
                scheduled_ms,
                finished_ms,
            } => {
                let Some(slot) = self.slots.get(&name) else {
                    return Ok(());
                };
                let Some(every) = slot.job.trigger.every() else {
                    return Ok(());
                };
                let next = probe_next(scheduled_ms, finished_ms, every);
                let patch = JobPatch {
                    next_due_ms: Some(Some(next)),
                    ..JobPatch::default()
                };
                ctx.store.patch_job(name.clone(), patch).await?;
                self.refresh(ctx, &name).await
            }
        }
    }

    async fn refresh(&mut self, ctx: &Ctx, name: &str) -> Result<(), JobsError> {
        let Some(job) = self.slots.get(name).map(|s| Arc::clone(&s.job)) else {
            return Ok(());
        };
        let key = name.to_string();
        if let Some(row) = ctx.store.read(move |r| r.job(&key)).await? {
            self.put(name, job, row);
        }
        Ok(())
    }

    async fn fire_due(&mut self, ctx: &Arc<Ctx>, now: i64) -> Result<(), JobsError> {
        while let Some(Reverse((due, generation, name))) = self.heap.peek().cloned() {
            if due > now {
                break;
            }
            self.heap.pop();
            let Some(slot) = self.slots.get(&name) else {
                continue;
            };
            if slot.generation != generation || !Self::schedulable(slot) {
                continue;
            }
            let job = Arc::clone(&slot.job);
            self.due(ctx, &job, due, now).await?;
        }
        Ok(())
    }

    async fn due(
        &mut self,
        ctx: &Arc<Ctx>,
        job: &Arc<Job>,
        due: i64,
        now: i64,
    ) -> Result<(), JobsError> {
        let name = job.name.as_str();
        let consume = matches!(job.trigger, Trigger::Once { .. });
        let interval = job.trigger.every().is_some();
        let try_run = |at| ctx.claim(job).map(|claim| (at, claim));
        let mut skips = Vec::new();
        let (run, next) = match &job.trigger {
            Trigger::Cron { cron, zone, .. } => {
                let d = cron_due(cron, zone, due, now, try_run);
                if d.late > 0 {
                    skips.push((d.late, LATE));
                }
                if d.overlap > 0 {
                    skips.push((d.overlap, OVERLAP));
                }
                (d.run, d.next)
            }
            Trigger::Once { .. } if now - due >= LATE_MS => {
                skips.push((1, LATE));
                (None, None)
            }
            Trigger::Once { .. } => {
                let run = try_run(due);
                if run.is_none() {
                    skips.push((1, OVERLAP));
                }
                (run, None)
            }
            Trigger::Probe { every, .. } | Trigger::Every { every } => {
                if let Some(run) = try_run(due) {
                    (Some(run), None)
                } else {
                    skips.push((1, OVERLAP));
                    (None, Some(now.saturating_add(duration_ms(*every))))
                }
            }
        };

        if (consume || interval)
            && let Some((scheduled, claim)) = run
        {
            // Until the run starts (once) or finishes (interval), keep its due time durable
            // for restart but do not requeue it on a refresh or reload.
            if consume {
                self.pending_once.insert(name.to_string());
            }
            if let Some(slot) = self.slots.get_mut(name) {
                slot.row.next_due_ms = None;
                slot.in_flight = interval.then_some(scheduled);
            }
            start_run(claim, scheduled, consume);
            return Ok(());
        }

        // An admitted cron run keeps its claim while this commit advances the schedule.
        let patch = JobPatch {
            next_due_ms: Some(next),
            consumed: consume.then_some(true),
            held: consume.then_some(true),
            ..JobPatch::default()
        };
        if let (_, Some(row)) = record_skips(ctx, job, &skips, now, patch).await? {
            self.put(name, Arc::clone(job), row);
        }
        if let Some((scheduled, claim)) = run {
            start_run(claim, scheduled, false);
        }
        Ok(())
    }
}

/// Commits a `run.skipped` event per reason with the corresponding schedule and skip count
/// (WS req. 56-57). Also used when a timed run turns late waiting for a command slot.
pub(super) async fn record_skips(
    ctx: &Ctx,
    job: &Job,
    skips: &[(u64, &str)],
    now: i64,
    patch: JobPatch,
) -> Result<(Vec<EventRecord>, Option<JobRow>), JobsError> {
    let name = job.name.as_str();
    let events = skips
        .iter()
        .map(|(count, reason)| {
            let emit = Emit::new(EventKind::RunSkipped, Severity::Info, false, name)
                .with("job", name)
                .with("count", count)
                .with("reason", reason);
            build(
                name,
                emit,
                &job.templates,
                job.dry_run,
                &job.destinations,
                now,
            )
        })
        .collect();
    let skipped: u64 = skips.iter().map(|(n, _)| n).sum();
    let patch = JobPatch {
        add_skipped: i64::try_from(skipped).unwrap_or(i64::MAX),
        ..patch
    };
    let (events, row) = ctx
        .store
        .patch_job_with_events(name.to_string(), patch, events)
        .await?;
    if !events.is_empty() {
        ctx.stream.wake_after_commit();
    }
    Ok((events, row))
}

/// Transfers an already admitted occurrence to its run task.
fn start_run(claim: RunClaim, scheduled_ms: i64, consume: bool) {
    crate::sys::spawn_detached(async move {
        let RunClaim { ctx, job } = &claim;
        let result = super::perform(ctx, job, Some(scheduled_ms), job.dry_run, consume).await;
        let committed = result.is_ok() && matches!(job.work, Work::Owner(_));
        if let Err(e) = result {
            log_failure("job run failed", &job.name, &e);
        }
        let finished = if consume {
            Command::OnceFinished(job.name.clone())
        } else if job.trigger.every().is_none() {
            return;
        } else if committed {
            Command::Refresh(job.name.clone())
        } else {
            Command::Finished {
                name: job.name.clone(),
                scheduled_ms,
                finished_ms: now_ms(),
            }
        };
        let commands = ctx.commands_tx.clone();
        drop(claim);
        let _ = commands.send(finished).await;
    });
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use super::*;
    use crate::config::file::toml_string;
    use crate::jobs::COMMAND_SLOTS;
    use crate::jobs::cron::parse;
    use crate::jobs::tests::{ctx_in, ctx_with, jobs_of};

    #[cfg(unix)]
    const SUCCESS: &[&str] = &["true"];
    #[cfg(windows)]
    const SUCCESS: &[&str] = &["cmd.exe", "/d", "/c", "exit /b 0"];

    fn command(cwd: &std::path::Path, args: &[&str]) -> String {
        let args: Vec<_> = args.iter().map(|arg| toml_string(arg)).collect();
        format!(
            "argv = [{}]\ncwd = {}\n",
            args.join(", "),
            toml_string(&cwd.to_string_lossy())
        )
    }

    #[tokio::test]
    async fn idle_scheduler_releases_the_replaced_config() {
        use futures_util::FutureExt as _;

        let (ctx, stop, _dir) = ctx_with("", "sched-release");
        let initial = Arc::downgrade(&ctx.config());
        let task = scheduler(Arc::clone(&ctx));
        tokio::pin!(task);
        // With no jobs each poll can finish reconciliation and park immediately.
        assert!(task.as_mut().now_or_never().is_none());
        ctx.config_tx.send_replace(Arc::new(Config::default()));
        assert!(task.as_mut().now_or_never().is_none());
        assert!(initial.upgrade().is_none());
        stop.send(true).unwrap();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn interval_run_is_not_requeued_by_refresh_or_reload() {
        let cmd = command(&std::env::current_dir().unwrap(), SUCCESS);
        for kind in ["probe", "items"] {
            let cfg = format!("[jobs.p]\nkind = \"{kind}\"\nevery = \"1h\"\n{cmd}");
            let (ctx, _stop, _dir) = ctx_with(&cfg, "sched-refresh");
            // Keep the scheduled run in flight until refresh and reload have both completed.
            let slots = ctx
                .command_slots
                .acquire_many(u32::try_from(super::super::COMMAND_SLOTS).unwrap())
                .await
                .unwrap();
            let config = ctx.config();
            let mut sched = Sched::default();
            sched.reconcile(&ctx, &config, None).await.unwrap();
            let due = sched.slots["p"].row.next_due_ms.unwrap();
            sched.fire_due(&ctx, due).await.unwrap();
            assert!(ctx.is_running("p"));
            sched.refresh(&ctx, "p").await.unwrap();
            sched.fire_due(&ctx, due).await.unwrap();
            let previous = HashMap::from([("p".into(), Arc::clone(&config.jobs["p"]))]);
            sched
                .reconcile(&ctx, &config, Some(&previous))
                .await
                .unwrap();
            sched.fire_due(&ctx, due).await.unwrap();
            let row = ctx.store.read(|r| r.job("p")).await.unwrap().unwrap();
            assert_eq!(row.next_due_ms, Some(due));
            assert_eq!(row.skipped, 0);

            drop(slots);
            let command =
                tokio::time::timeout(Duration::from_secs(5), ctx.commands.lock().await.recv())
                    .await
                    .unwrap()
                    .unwrap();
            sched.command(&ctx, command).await.unwrap();
            let row = ctx.store.read(|r| r.job("p")).await.unwrap().unwrap();
            let next = row.next_due_ms.unwrap();
            assert!(next >= due + 3_600_000);
            assert_eq!(row.skipped, 0);

            // A manual run does not own the scheduled occurrence, so its overlap still counts.
            let manual = ctx.claim(&config.jobs["p"]).unwrap();
            sched.fire_due(&ctx, next).await.unwrap();
            drop(manual);
            let row = ctx.store.read(|r| r.job("p")).await.unwrap().unwrap();
            assert_eq!(row.next_due_ms, Some(next + 3_600_000));
            assert_eq!(row.skipped, 1);
        }
    }

    /// An owner tick records its state and next due time with one durable commit.
    #[tokio::test]
    async fn owner_ticks_use_one_commit() {
        let (ctx, _stop, _dir) = ctx_with("[jobs.h]\nkind = \"health\"\n", "owner-commits");
        let mut sched = Sched::default();
        sched.reconcile(&ctx, &ctx.config(), None).await.unwrap();
        let job = Arc::clone(&ctx.config().jobs["h"]);
        let before = ctx.store.commit_latency().summary().unwrap().count;
        for _ in 0..8 {
            let now = now_ms();
            sched.due(&ctx, &job, now, now).await.unwrap();
            let command =
                tokio::time::timeout(Duration::from_secs(5), ctx.commands.lock().await.recv())
                    .await
                    .unwrap()
                    .unwrap();
            sched.command(&ctx, command).await.unwrap();
            let row = ctx.store.read(|r| r.job("h")).await.unwrap().unwrap();
            assert!(row.next_due_ms.unwrap() >= now + 120_000);
        }
        let commits = ctx.store.commit_latency().summary().unwrap().count - before;
        eprintln!("eight owner ticks: {commits} commits");
        assert_eq!(commits, 8);
    }

    /// A completed owner command is rechecked only if its single commit did not happen.
    #[tokio::test]
    async fn owner_commit_is_the_crash_boundary() {
        #[cfg(unix)]
        use std::os::unix::process::ExitStatusExt;
        let config = |dir: &std::path::Path| {
            #[cfg(unix)]
            let cmd = command(dir, &["sh", "-c", "echo run >> runs; exit 1"]);
            #[cfg(windows)]
            let cmd = command(
                dir,
                &["cmd.exe", "/d", "/c", "echo run >> runs & exit /b 1"],
            );
            format!("[jobs.mail]\nkind = \"items\"\n{cmd}")
        };
        if let Ok(dir) = std::env::var("CATALY_OWNER_CRASH_DIR") {
            let dir = std::path::PathBuf::from(dir);
            let (store, _writer) =
                crate::store::Store::open(&dir.join("cataly.db"), &dir.join("backup")).unwrap();
            let (ctx, _stop) = ctx_in(store, &dir, &config(&dir));
            let mut sched = Sched::default();
            sched.reconcile(&ctx, &ctx.config(), None).await.unwrap();
            sched.fire_due(&ctx, now_ms()).await.unwrap();
            ctx.commands.lock().await.recv().await.unwrap();
            panic!("the owner commit fault must abort");
        }
        for fault in ["before_owner_commit", "after_owner_commit"] {
            let dir = crate::sys::fs::tests::scratch(fault);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "jobs::schedule::tests::owner_commit_is_the_crash_boundary",
                    "--nocapture",
                ])
                .env("CATALY_OWNER_CRASH_DIR", dir.as_os_str())
                .env("CATALY_FAULT", fault)
                .status()
                .unwrap();
            #[cfg(unix)]
            assert_eq!(status.signal(), Some(6), "the fault aborted the child");
            #[cfg(windows)]
            assert!(!status.success(), "the fault aborted the child");
            let runs = || {
                std::fs::read_to_string(dir.join("runs"))
                    .unwrap()
                    .lines()
                    .count()
            };
            assert_eq!(runs(), 1, "the child completed the command");
            let (store, _writer) = crate::store::Store::open_in_scratch(
                &dir,
                &dir.join("cataly.db"),
                &dir.join("backup"),
            )
            .unwrap();
            let (ctx, _stop) = ctx_in(store, &dir, &config(&dir));
            let committed = fault == "after_owner_commit";
            let (memory, events, row) = ctx
                .store
                .read(|r| {
                    Ok((
                        r.memory("mail", false)?,
                        r.events_after(0, 10)?,
                        r.job("mail")?.unwrap(),
                    ))
                })
                .await
                .unwrap();
            assert_eq!(!memory.is_empty(), committed);
            assert_eq!(events.len(), usize::from(committed));
            assert_eq!(row.next_due_ms.unwrap() > now_ms(), committed);
            let mut sched = Sched::default();
            sched.reconcile(&ctx, &ctx.config(), None).await.unwrap();
            sched.fire_due(&ctx, now_ms()).await.unwrap();
            assert_eq!(ctx.is_running("mail"), !committed);
            if !committed {
                let command =
                    tokio::time::timeout(Duration::from_secs(5), ctx.commands.lock().await.recv())
                        .await
                        .unwrap()
                        .unwrap();
                sched.command(&ctx, command).await.unwrap();
            }
            assert_eq!(runs(), if committed { 1 } else { 2 });
        }
    }

    /// Reschedules of a job with a far due time leave no pile of superseded heap entries.
    #[tokio::test]
    async fn superseded_due_times_are_dropped() {
        let cmd = command(&std::env::current_dir().unwrap(), SUCCESS);
        let cfg = format!("[jobs.m]\nkind = \"cron\"\ncron = \"0 3 1 * *\"\nzone = \"UTC\"\n{cmd}");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "sched-heap");
        let job = Arc::clone(&ctx.config.borrow().jobs["m"]);
        let mut sched = Sched::default();
        for n in 0..1000 {
            let row = JobRow {
                name: "m".into(),
                kind: "cron".into(),
                trigger: String::new(),
                held: false,
                consumed: false,
                needs_ack: false,
                next_due_ms: Some(now_ms() + 86_400_000 + n),
                skipped: 0,
                created_ms: 0,
            };
            sched.put("m", Arc::clone(&job), row);
        }
        assert!(sched.heap.len() <= 2 + HEAP_SLACK, "{}", sched.heap.len());
        let current = sched.slots["m"].generation;
        assert!(sched.heap.iter().any(|Reverse((_, g, _))| *g == current));
    }

    fn ms(s: &str) -> i64 {
        s.parse::<Timestamp>().unwrap().as_millisecond()
    }

    #[test]
    fn cron_runs_slightly_late_and_skips_very_late() {
        let c = parse("* * * * *").unwrap();
        let utc = TimeZone::UTC;
        let due = ms("2026-01-01T10:00:00Z");
        let d = cron_due(&c, &utc, due, due + 59_999, Some);
        assert_eq!(
            (d.run, d.late, d.overlap, d.next),
            (Some(due), 0, 0, Some(due + 60_000))
        );
        let d = cron_due(&c, &utc, due, due + 60_000, Some);
        assert_eq!(
            (d.run, d.late),
            (Some(due + 60_000), 1),
            "the 10:00 is skipped, 10:01 is on time"
        );
        let d = cron_due(&c, &utc, due, due + 3 * 3_600_000 + 30_000, Some);
        assert_eq!((d.late, d.run.is_some()), (180, true));
        let d = cron_due(&c, &utc, due, due + 10_000, |_| None::<i64>);
        assert_eq!((d.run, d.overlap), (None, 1), "runs never overlap");
        // 30 days down: past the 1,000 counted, the 10:00 that is due now still runs.
        let d = cron_due(&c, &utc, due, due + 30 * 86_400_000, Some);
        assert_eq!(
            (d.late, d.run),
            (SKIP_COUNT_MAX, Some(due + 30 * 86_400_000))
        );
        assert!(d.next.unwrap() > due + 30 * 86_400_000);
        // Just past the cap: 1,000 late ones are counted, and the one 30 s late runs.
        let now = due + 1000 * 60_000 + 30_000;
        let d = cron_due(&c, &utc, due, now, Some);
        assert_eq!(
            (d.run, d.late, d.overlap, d.next),
            (
                Some(due + 1000 * 60_000),
                SKIP_COUNT_MAX,
                0,
                Some(due + 1001 * 60_000)
            )
        );
        let d = cron_due(&c, &utc, due, now, |_| None::<i64>);
        assert_eq!(
            (d.run, d.late + d.overlap),
            (None, SKIP_COUNT_MAX),
            "an overlap past the cap is not run and not counted"
        );
    }

    #[test]
    fn cron_stale_due_moves_to_a_valid_day() {
        // `*/2` in day-of-month: 2 January was due under the old rule but is not an occurrence.
        let c = parse("0 0 */2 * *").unwrap();
        let utc = TimeZone::UTC;
        let stale = ms("2026-01-02T00:00:00Z");
        let d = cron_due(&c, &utc, stale, stale + 10_000, Some);
        assert_eq!(
            (d.run, d.late, d.overlap, d.next),
            (None, 0, 0, Some(ms("2026-01-03T00:00:00Z")))
        );
    }

    #[test]
    fn probe_next_never_early() {
        let every = Duration::from_secs(30);
        assert_eq!(probe_next(1_000, 5_000, every), 35_000);
        assert_eq!(
            probe_next(9_000, 5_000, every),
            39_000,
            "a clock stepped back keeps the scheduled time"
        );
    }

    #[tokio::test]
    async fn one_shot_overlapping_manual_run_is_consumed() {
        let (store, _writer, dir) = crate::store::tests::open_temp("sched-once-overlap");
        #[cfg(unix)]
        let cmd = command(
            &dir,
            &["sh", "-c", "until [ -f release ]; do sleep 0.02; done"],
        );
        #[cfg(windows)]
        let cmd = command(
            &dir,
            &[
                "powershell.exe",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "while (!(Test-Path -LiteralPath release)) { Start-Sleep -Milliseconds 20 }",
            ],
        );
        let at = Timestamp::from_millisecond(now_ms() + 60_000).unwrap();
        let cfg = format!("[jobs.o]\nkind = \"once\"\nat = \"{at}\"\n{cmd}");
        let (ctx, _stop) = ctx_in(store, &dir, &cfg);
        let jobs = jobs_of(&ctx);
        let config = ctx.config();
        let mut sched = Sched::default();
        sched.reconcile(&ctx, &config, None).await.unwrap();

        // Leave one slot for the manual run. The child cannot finish until the test opens its gate.
        let slots = ctx
            .command_slots
            .acquire_many(u32::try_from(COMMAND_SLOTS - 1).unwrap())
            .await
            .unwrap();
        let manual = jobs.run_once("o");
        tokio::pin!(manual);
        assert!(
            poll_fn(|cx| Poll::Ready(manual.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert!(ctx.is_running("o"));
        assert_eq!(ctx.command_slots.available_permits(), 0);
        let due = sched.slots["o"].row.next_due_ms.unwrap();
        sched.fire_due(&ctx, due).await.unwrap();

        let (row, events) = ctx
            .store
            .read(|r| Ok((r.job("o")?.unwrap(), r.events_after(0, 10)?)))
            .await
            .unwrap();
        assert!(row.consumed && row.held);
        assert_eq!((row.next_due_ms, row.skipped), (None, 1));
        let [skipped] = events.as_slice() else {
            panic!("expected a single skip, got {events:?}");
        };
        assert_eq!((skipped.kind.as_str(), skipped.at_ms), ("run.skipped", due));
        assert!(skipped.text.contains("previous run unfinished"));

        std::fs::write(dir.join("release"), b"").unwrap();
        manual.await.unwrap();
        drop(slots);
        let mut reloaded = Sched::default();
        reloaded.reconcile(&ctx, &config, None).await.unwrap();
        reloaded.fire_due(&ctx, due).await.unwrap();
        assert!(matches!(
            jobs.resume("o", false).await,
            Err(JobsError::Refused(_))
        ));
        let (row, run, events) = ctx
            .store
            .read(|r| {
                Ok((
                    r.job("o")?.unwrap(),
                    r.last_run("o")?.unwrap(),
                    r.events_after(0, 10)?,
                ))
            })
            .await
            .unwrap();
        assert!(row.consumed && row.held);
        assert_eq!((row.next_due_ms, row.skipped), (None, 1));
        assert!(run.dry, "only the manual run should have executed");
        assert_eq!(
            events
                .iter()
                .filter(|event| event.kind == "run.skipped")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn claimed_one_shot_is_not_requeued_while_waiting_for_a_slot() {
        let cmd = command(&std::env::current_dir().unwrap(), SUCCESS);
        let at = Timestamp::from_millisecond(now_ms() + 60_000).unwrap();
        let cfg = format!("[jobs.o]\nkind = \"once\"\nat = \"{at}\"\n{cmd}");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "sched-once-pending");
        let config = ctx.config();
        let mut sched = Sched::default();
        sched.reconcile(&ctx, &config, None).await.unwrap();
        let slots = ctx
            .command_slots
            .acquire_many(u32::try_from(COMMAND_SLOTS).unwrap())
            .await
            .unwrap();

        let due = sched.slots["o"].row.next_due_ms.unwrap();
        sched.fire_due(&ctx, due).await.unwrap();
        sched.refresh(&ctx, "o").await.unwrap();
        sched.fire_due(&ctx, due).await.unwrap();
        let empty = crate::config::parse("").unwrap();
        sched.reconcile(&ctx, &empty, None).await.unwrap();
        sched.reconcile(&ctx, &config, None).await.unwrap();
        sched.fire_due(&ctx, due).await.unwrap();
        let row = ctx.store.read(|r| r.job("o")).await.unwrap().unwrap();
        assert!(!row.consumed && !row.held);
        assert_eq!((row.next_due_ms, row.skipped), (Some(due), 0));

        drop(slots);
        let finished =
            tokio::time::timeout(Duration::from_secs(5), ctx.commands.lock().await.recv())
                .await
                .unwrap()
                .unwrap();
        sched.command(&ctx, finished).await.unwrap();
        let (row, run) = ctx
            .store
            .read(|r| Ok((r.job("o")?.unwrap(), r.last_run("o")?.unwrap())))
            .await
            .unwrap();
        assert!(row.consumed && row.held);
        assert_eq!((row.next_due_ms, row.skipped), (None, 0));
        assert_eq!((run.dry, run.scheduled_ms), (false, due));
    }

    #[tokio::test]
    async fn one_shot_is_consumed_before_it_runs() {
        let at = Timestamp::from_millisecond(now_ms() + 200).unwrap();
        let cwd = std::env::current_dir().unwrap();
        #[cfg(unix)]
        let cmd = command(&cwd, &["sh", "-c", "sleep 0.5"]);
        #[cfg(windows)]
        let cmd = command(&cwd, &["ping.exe", "-n", "2", "127.0.0.1"]);
        let cfg = format!(
            "[jobs.o]\nkind = \"once\"\nat = \"{}\"\n{cmd}",
            at.strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        );
        let (ctx, stop, _dir) = ctx_with(&cfg, "sched-once");
        let task = tokio::spawn(scheduler(Arc::clone(&ctx)));
        let mut seen_running = false;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let recorded = ctx
                .store
                .read(crate::store::Reads::last_runs)
                .await
                .unwrap();
            if ctx.is_running("o") && recorded.first().is_some_and(|r| r.state == "running") {
                let row = ctx.store.read(|r| r.job("o")).await.unwrap().unwrap();
                assert!(
                    row.consumed && row.held,
                    "consumed in the run's own first record"
                );
                seen_running = true;
                break;
            }
        }
        assert!(seen_running);
        stop.send(true).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn consumed_one_shot_stays_consumed_across_edits() {
        let cmd = command(&std::env::current_dir().unwrap(), SUCCESS);
        let job = |name: &str, trigger: &str| format!("[jobs.{name}]\n{trigger}\n{cmd}");
        let missed = "kind = \"once\"\nat = \"2020-01-01T00:00:00Z\"";
        let pending = "kind = \"once\"\nat = \"2030-01-01T00:00:00Z\"";
        let edited = "kind = \"once\"\nat = \"2031-01-01T00:00:00Z\"";
        let cron = "kind = \"cron\"\ncron = \"0 0 * * *\"\nzone = \"UTC\"";
        let cfg = job("o", missed) + &job("held", cron) + &job("waiting", pending);
        let (ctx, _stop, _dir) = ctx_with(&cfg, "sched-once-edit");
        let jobs = crate::jobs::tests::jobs_of(&ctx);
        let mut sched = Sched::default();
        sched.reconcile(&ctx, &ctx.config(), None).await.unwrap();
        jobs.hold("held").await.unwrap();
        sched.refresh(&ctx, "held").await.unwrap();
        sched
            .fire_due(&ctx, ms("2020-01-01T00:00:00Z") + LATE_MS)
            .await
            .unwrap();

        for trigger in [
            edited.to_string(),
            format!("{cron}\nenabled = false"),
            "kind = \"probe\"\nevery = \"1h\"".to_string(),
            edited.to_string(),
        ] {
            let previous = sched
                .slots
                .iter()
                .map(|(name, slot)| (name.clone(), Arc::clone(&slot.job)))
                .collect();
            let cfg = job("o", &trigger)
                + &job("held", edited)
                + &job("waiting", edited)
                + &job("fresh", edited);
            let config = Arc::new(crate::config::parse(&cfg).unwrap());
            ctx.config_tx.send_replace(Arc::clone(&config));
            sched
                .reconcile(&ctx, &config, Some(&previous))
                .await
                .unwrap();
            let row = ctx.store.read(|r| r.job("o")).await.unwrap().unwrap();
            assert_eq!(row.kind, config.jobs["o"].kind());
            assert_eq!(row.trigger, config.jobs["o"].trigger.canonical());
            assert!(row.consumed && row.held);
            assert_eq!(row.skipped, 1);
            assert_eq!(row.next_due_ms, None);
            assert!(!Sched::schedulable(&sched.slots["o"]));
            assert!(matches!(
                jobs.resume("o", true).await,
                Err(JobsError::Refused(_))
            ));

            for name in ["held", "waiting", "fresh"] {
                let slot = &sched.slots[name];
                assert!(!slot.row.consumed);
                assert_eq!(slot.row.held, name == "held");
                assert_eq!(slot.row.next_due_ms, Some(ms("2031-01-01T00:00:00Z")));
                assert_eq!(Sched::schedulable(slot), name != "held");
            }
        }
    }

    #[tokio::test]
    async fn late_one_shot_is_skipped_and_probe_runs_at_creation() {
        let cwd = std::env::current_dir().unwrap();
        let once = command(&cwd, SUCCESS);
        #[cfg(unix)]
        let probe = command(&cwd, &["echo", "x"]);
        #[cfg(windows)]
        let probe = command(&cwd, &["cmd.exe", "/d", "/c", "echo x"]);
        let cfg = format!(
            "[jobs.o]\nkind = \"once\"\nat = \"2020-01-01T00:00:00Z\"\n{once}\
             [jobs.p]\nkind = \"probe\"\nevery = \"1h\"\n{probe}"
        );
        let (ctx, stop, _dir) = ctx_with(&cfg, "sched-late");
        let before = now_ms();
        let task = tokio::spawn(scheduler(Arc::clone(&ctx)));
        let mut kinds = Vec::new();
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            kinds = ctx
                .store
                .read(|r| r.events_after(0, 10))
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.kind)
                .collect();
            if kinds.len() >= 2 {
                break;
            }
        }
        kinds.sort();
        assert_eq!(kinds, ["probe.fired", "run.skipped"]);
        let once = ctx.store.read(|r| r.job("o")).await.unwrap().unwrap();
        assert!(once.consumed && once.skipped == 1);
        // The probe's next run is one interval after it finished. The finish reaches the
        // scheduler after the fired event, so wait for the reschedule; the creation due time is
        // below `before + 1h`.
        let hour = 3_600_000;
        let mut next = None;
        for _ in 0..500 {
            next = ctx
                .store
                .read(|r| r.job("p"))
                .await
                .unwrap()
                .unwrap()
                .next_due_ms;
            if next.is_some_and(|n| n >= before + hour) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let next = next.unwrap();
        assert!(
            next >= before + hour,
            "rescheduled one interval after the run"
        );
        assert!(
            next <= now_ms() + hour,
            "not later than one interval from now"
        );
        stop.send(true).unwrap();
        task.await.unwrap().unwrap();
    }
}
