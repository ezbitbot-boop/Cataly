//! What the intake of every relay shares (DESIGN 5.1): health for `cataly <relay> status` (MSG
//! req. 15), the supervised start-serve-stop loop, and the handling round that drains the durable
//! arrival queue through the pipeline and posts answers, driven by the lead's events. A relay brings
//! its live source (Gateway, long poll, Socket Mode) and its start-up checks; one stalled relay never
//! delays another, since each runs in its own task with its own queue (MSG req. 2).

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{Notify, RwLock, broadcast, oneshot, watch};

use super::pipeline::{Arrival, HandoffSource, Pipeline, Step};
use super::{Inbound, Relay};
use crate::config::Config;
use crate::host::lead::{Events, Lead};
use crate::host::{Runtime, SessionEvent};
use crate::jobs::event::{Emit, EventKind, Severity};
use crate::log;
use crate::store::Store;
use crate::store::relay::{Arrived, QueueRow, RelayDone, RelayWrite};
use crate::sys::latency::Latency;
use crate::sys::now_ms;

/// A failed start that may pass is tried again after this long.
pub(crate) const RETRY_START: Duration = Duration::from_secs(30);
/// The handling round runs at least this often while work is open.
const TICK: Duration = Duration::from_secs(3);
const IDLE_TICK: Duration = Duration::from_secs(30);

/// Intake health (DISC-IN req. 60, MSG req. 15).
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct Health {
    /// `off`, `starting`, `connecting`, `connected`, `unhealthy`, `stopped`.
    pub(crate) state: String,
    pub(crate) reason: Option<String>,
    /// The relay's own account: the bot, or workspace and member.
    pub(crate) bot: Option<String>,
    pub(crate) owner: Option<String>,
    pub(crate) connected_ms: Option<i64>,
    /// The catch-up read owed for this connection finished.
    pub(crate) caught_up: bool,
    /// Discord channels still in scope, not the historical positions in the store.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) watched_channels: Option<usize>,
    /// Completion of a Discord handling round, independent of Gateway heartbeats.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_round_ms: Option<i64>,
    pub(crate) buttons: bool,
    /// Followed Discord threads; remembered Slack threads.
    pub(crate) followed_threads: usize,
    pub(crate) last_event_ms: Option<i64>,
    pub(crate) last_error: Option<String>,
}

impl Health {
    /// A quiet Gateway is normal. Even an idle handler finishes a round every 30 seconds.
    pub(crate) fn discord_problem(&self, oldest: Option<i64>, now: i64) -> Option<&'static str> {
        let overdue = |at: i64| now.saturating_sub(at) >= 120_000;
        if self.state == "stopped" {
            Some("intake stopped; not processing messages")
        } else if self.state == "connected" && self.watched_channels == Some(0) {
            Some(
                "no readable watched channels; check channel IDs and Discord permissions, then run cataly config reload",
            )
        } else if oldest.is_some_and(overdue) {
            Some("a message has waited in the arrival queue for at least 2 minutes")
        } else if self.state == "connected"
            && self
                .last_round_ms
                .or(self.connected_ms)
                .is_some_and(overdue)
        {
            Some("no message processing round has finished in 2 minutes")
        } else {
            None
        }
    }
}

/// Where an answer's time goes between its text being read and its first part posted (DESIGN 2.3).
#[derive(Debug, Clone, Default)]
pub(crate) struct AnswerLatency {
    /// One read of the waiting answers in the session file.
    pub(crate) read: Latency,
    /// One lookup of the room an answer goes to.
    pub(crate) room: Latency,
    /// One part's post: request sent to its confirming response.
    pub(crate) post: Latency,
    /// An answer stored to its first part's post stored.
    pub(crate) first_part: Latency,
}

impl AnswerLatency {
    pub(crate) fn stats(&self) -> crate::proto::AnswerStats {
        crate::proto::AnswerStats {
            read: self.read.summary().map(Into::into),
            room: self.room.summary().map(Into::into),
            post: self.post.summary().map(Into::into),
            first_part: self.first_part.summary().map(Into::into),
        }
    }
}

/// What the hub keeps of one relay's intake: health, the restart signal, the measurements and the
/// part tries its stop waits for.
#[derive(Default)]
pub(crate) struct Shared {
    health: Mutex<Health>,
    /// Restarts intake (after a reset or a release).
    pub(crate) kick: Notify,
    /// Frame or poll response read to OMP `agent_start` (DESIGN 2.3).
    pub(crate) wake_latency: Latency,
    /// Connection established to its catch-up read finished.
    pub(crate) catch_up_latency: Latency,
    /// Receive time minus the platform's message time (TELE-07).
    pub(crate) receive_lag: Latency,
    /// The answer path by stage.
    pub(crate) answer: AnswerLatency,
    /// Answers the lead gave with its tool, for the next handling round (DISC-OUT req. 21).
    answers: Mutex<VecDeque<LeadAnswer>>,
    /// Wakes the handling round for a new answer.
    pub(crate) answer_wake: Notify,
    answer_ids: AtomicU64,
    /// Held shared by each part's try from before it starts until its outcome is stored, and
    /// exclusively by the hub's stop ([`Shared::tries_ended`]).
    pub(crate) tries: Arc<RwLock<()>>,
}

/// An answer the lead gave with its tool's `answer` operation, waiting for the relay's round.
pub(crate) struct LeadAnswer {
    id: u64,
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) text: String,
    /// Another room to post in, such as a thread the lead opened.
    pub(crate) to: Option<String>,
    /// Checked files posted after the text (canonical paths).
    pub(crate) files: Vec<String>,
    pub(crate) restart_result: bool,
    pub(crate) progress: bool,
    /// The follow-up's own ID (a timer's occurrence): the same text under another ID is a new
    /// follow-up, not a repeat.
    pub(crate) occurrence: Option<String>,
    pub(crate) done: oneshot::Sender<Result<String, String>>,
}

/// How long the lead's `answer` call waits for the relay's round to take and post it; the lead's
/// tool definition gives the bridge longer (`hub::tool`).
pub(crate) const ANSWER_WAIT: Duration = Duration::from_secs(120);

impl Shared {
    pub(crate) fn health(&self) -> Health {
        self.lock().clone()
    }

    fn lock(&self) -> MutexGuard<'_, Health> {
        self.health.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set(&self, f: impl FnOnce(&mut Health)) {
        f(&mut self.lock());
    }

    /// Waits for this relay's part try under way to end with its outcome stored. The hub's stop is
    /// raised first, so no other try starts and the exit cuts none (DISC-OUT req. 27).
    pub(crate) async fn tries_ended(&self, relay: &str) {
        if self.tries.try_write().is_err() {
            log::info(
                "the stop waits for the answer part being posted",
                &[("relay", &relay)],
            );
            drop(self.tries.write().await);
        }
    }

    fn queue(&self) -> MutexGuard<'_, VecDeque<LeadAnswer>> {
        self.answers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hands the lead's answer to `message` in `room` to the relay's handling round and waits for
    /// its outcome. One the round has not taken within [`ANSWER_WAIT`] is taken back unposted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn answer(
        &self,
        room: &str,
        message: &str,
        text: &str,
        to: Option<&str>,
        files: Vec<String>,
        restart_result: bool,
        occurrence: Option<&str>,
        progress: bool,
    ) -> Result<String, String> {
        if self.health().state == "off" {
            return Err("this messenger's intake is off: nothing can be posted there".into());
        }
        let id = self.answer_ids.fetch_add(1, Ordering::Relaxed);
        let (done, outcome) = oneshot::channel();
        self.queue().push_back(LeadAnswer {
            id,
            room: room.into(),
            message: message.into(),
            text: text.into(),
            to: to.map(str::to_string),
            files,
            restart_result,
            progress,
            occurrence: occurrence.map(str::to_string),
            done,
        });
        self.answer_wake.notify_one();
        match tokio::time::timeout(ANSWER_WAIT, outcome).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => {
                Err("the messenger stopped while posting: check before answering again".into())
            }
            Err(_) => {
                let mut queue = self.queue();
                match queue.iter().position(|a| a.id == id) {
                    Some(at) => {
                        queue.remove(at);
                        Err(format!(
                            "the messenger did not take the answer within {} s (not connected?): nothing was posted",
                            ANSWER_WAIT.as_secs()
                        ))
                    }
                    None => Err(
                        "the answer is still being posted: calling again with the same text only reports it"
                            .into(),
                    ),
                }
            }
        }
    }

    /// The answers waiting for the handling round, oldest first.
    pub(crate) fn take_answers(&self) -> Vec<LeadAnswer> {
        self.queue().drain(..).collect()
    }
}

/// Why a start or a run ended.
pub(crate) enum Stop {
    /// Waits for a config change or the owner (bad token, binding, permission).
    Fatal(String),
    /// May pass by itself (network); tried again after 30 s.
    Retry(String),
    /// The config changed or the owner asked: start again now.
    Again,
    Shutdown,
}

/// The supervised intake task of one relay: runs while `off` finds nothing missing in the config;
/// fatal conditions wait for the owner instead of ending the task (DISC-IN req. 1-3, 20).
pub(crate) async fn supervise<F, Fut>(
    name: &'static str,
    shared: Arc<Shared>,
    mut config_rx: watch::Receiver<Arc<Config>>,
    mut shutdown: watch::Receiver<bool>,
    events: Events,
    off: impl Fn(&Config) -> Option<String>,
    mut attempt: F,
) -> Result<(), String>
where
    F: FnMut(Arc<Config>) -> Fut,
    Fut: Future<Output = Stop>,
{
    let mut reported: Option<String> = None;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        let config = Arc::clone(&config_rx.borrow_and_update());
        let wait = if let Some(reason) = off(&config) {
            shared.set(|h| {
                *h = Health {
                    state: "off".into(),
                    reason: Some(reason),
                    ..Health::default()
                };
            });
            None
        } else {
            shared.set(|h| h.state = "starting".into());
            // An unconfigured relay waits for reload without keeping the whole
            // connection attempt's state in its supervisor.
            let (reason, retry) = match Box::pin(attempt(config)).await {
                Stop::Shutdown => return Ok(()),
                Stop::Again => continue,
                Stop::Fatal(reason) => (reason, None),
                Stop::Retry(reason) => (reason, Some(RETRY_START)),
            };
            // Suppress repeated notices, never change the restart policy of a failure.
            shared.set(|h| {
                h.state = "stopped".into();
                h.reason = Some(reason.clone());
                h.caught_up = false;
            });
            if reported.as_ref() != Some(&reason) {
                stopped(name, &events, &reason);
                reported = Some(reason);
            }
            retry
        };
        tokio::select! {
            _ = config_rx.changed() => {}
            () = shared.kick.notified() => {}
            () = async {
                match wait {
                    Some(w) => tokio::time::sleep(w).await,
                    None => std::future::pending().await,
                }
            } => {}
            _ = shutdown.changed() => {}
        }
    }
}

fn stopped(name: &'static str, events: &Events, reason: &str) {
    log::warn(
        "relay intake stopped",
        &[("relay", &name), ("reason", &reason)],
    );
    events(
        Emit::new(EventKind::RelayStopped, Severity::Warning, true, name)
            .with("relay", name)
            .with("reason", reason),
    );
}

/// Binds the relay's state to (account, owner), refusing state that belongs to another pair
/// (DISC-IN req. 3; TELE req. 17; SLACK-03).
pub(crate) async fn bind(
    store: &Store,
    relay: &str,
    account: &str,
    owner: &str,
) -> Result<(), Stop> {
    let bound = store
        .relay(RelayWrite::Bind {
            relay: relay.into(),
            account: account.into(),
            owner: owner.into(),
        })
        .await
        .map_err(|e| Stop::Retry(e.to_string()))?;
    if let RelayDone::Bound(Some((account, was))) = bound {
        return Err(Stop::Fatal(format!(
            "intake state belongs to account {account} and owner {was}; `cataly {relay} reset` starts afresh"
        )));
    }
    Ok(())
}

/// The handling round of a relay without questions (Telegram, Slack): queue, answers, lead events.
pub(crate) struct Round<R: Relay, T: Runtime> {
    pub(crate) pipeline: Arc<Pipeline<R, T>>,
    store: Store,
    lead: Arc<Lead<T>>,
    pub(crate) wake: Notify,
    turn_running: AtomicBool,
    /// A turn ended (no continuation) since the last turn start.
    turn_ended: AtomicBool,
    /// Rooms awaiting history; None fences every room until the source lists them.
    recovering: RwLock<Option<HashSet<String>>>,
}

impl<R: Relay, T: Runtime> Round<R, T> {
    pub(crate) fn new(pipeline: Arc<Pipeline<R, T>>, store: Store, lead: Arc<Lead<T>>) -> Self {
        Self {
            pipeline,
            store,
            lead,
            wake: Notify::new(),
            turn_running: AtomicBool::new(false),
            turn_ended: AtomicBool::new(false),
            recovering: RwLock::new(Some(HashSet::new())),
        }
    }

    /// Changes the rooms whose hand-offs wait for catch-up, without blocking durable arrivals.
    /// The write lock waits out any drain using an older queue snapshot.
    pub(crate) async fn recovering(&self, rooms: Option<HashSet<String>>) {
        *self.recovering.write().await = rooms;
        self.wake.notify_one();
    }

    /// Releases one room after its history is durably queued.
    pub(crate) async fn recovered(&self, room: &str) {
        if let Some(rooms) = self.recovering.write().await.as_mut() {
            rooms.remove(room);
        }
        self.wake.notify_one();
    }

    /// Queues an owner message durably (MSG req. 4): its position moves only after hand-off.
    /// `read_at` is when its frame or poll response was read, for the wake latency.
    pub(crate) async fn arrive(
        &self,
        room: &str,
        message: &str,
        seq: i64,
        parent: Option<&str>,
        raw: String,
        read_at: Instant,
    ) -> Result<Arrived, String> {
        let arrival = Arrival {
            room: room.into(),
            message: message.into(),
            seq,
            parent: parent.map(str::to_string),
            raw,
        };
        self.pipeline
            .core
            .arrive(arrival, Some(read_at), &self.wake)
            .await
    }

    /// Runs rounds until `source` ends, the config's `settings` change, or the owner or a shutdown
    /// stops them. `source` (the poller or socket) runs on a stop signal of its own that is raised,
    /// and the task joined, before this returns: a restart never leaves the old source running
    /// beside the next one with the settings it was started with.
    pub(crate) async fn serve<S: Clone + PartialEq, F>(
        self: &Arc<Self>,
        source: impl FnOnce(watch::Receiver<bool>) -> F,
        mut config: watch::Receiver<Arc<Config>>,
        started: Arc<Config>,
        settings: impl Fn(&Config) -> &S,
        shared: &Shared,
        mut shutdown: watch::Receiver<bool>,
    ) -> Stop
    where
        F: Future<Output = Stop> + Send + 'static,
    {
        // A reload may have overtaken the identity checks. Mark exactly the version we
        // compare as seen, keeping it stable until its source has been admitted.
        let (current, halt, mut task) = {
            let applied = config.borrow_and_update();
            let current = settings(&started);
            if settings(&applied) != current {
                return Stop::Again;
            }
            let (halt, halted) = watch::channel(false);
            (current.clone(), halt, crate::sys::spawn(source(halted)))
        };
        drop(started);
        let _notices = self.pipeline.promise_notices();
        let mut events = self.lead.follow();
        let end = loop {
            self.round(shared).await;
            let tick = if self.busy().await { TICK } else { IDLE_TICK };
            // The stop first: a wake-up ready beside it starts no new round.
            tokio::select! {
                biased;
                _ = shutdown.changed() => break Stop::Shutdown,
                () = self.wake.notified() => {}
                () = shared.answer_wake.notified() => {}
                event = events.recv() => match event {
                    Ok(event) => self.on_event(&event),
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => events = self.lead.follow(),
                },
                () = tokio::time::sleep(tick) => {}
                end = &mut task => return end.unwrap_or(Stop::Shutdown),
                _ = config.changed() => {
                    if settings(&config.borrow_and_update()) != &current {
                        break Stop::Again;
                    }
                }
                () = shared.kick.notified() => break Stop::Again,
            }
        };
        let _ = halt.send(true);
        match task.await {
            Ok(failed @ (Stop::Fatal(_) | Stop::Retry(_))) if matches!(end, Stop::Again) => failed,
            _ => end,
        }
    }

    async fn busy(&self) -> bool {
        self.turn_running.load(Ordering::Acquire)
            || self
                .store
                .read(|r| {
                    Ok(r.queue_waiting(R::NAME)?
                        || !r.answers_open(R::NAME)?.is_empty()
                        || !r.controls_posting(R::NAME)?.is_empty()
                        || !r.restart_results_pending(R::NAME)?.is_empty())
                })
                .await
                .unwrap_or(true)
    }

    fn on_event(&self, event: &SessionEvent) {
        match event {
            SessionEvent::TurnStarted => {
                self.turn_running.store(true, Ordering::Release);
                self.turn_ended.store(false, Ordering::Release);
            }
            event if event.ends_turn() => {
                self.turn_running.store(false, Ordering::Release);
                self.turn_ended.store(true, Ordering::Release);
                self.wake.notify_one();
            }
            SessionEvent::Stopped { .. } => self.wake.notify_one(),
            _ => {}
        }
    }

    async fn round(self: &Arc<Self>, shared: &Shared) {
        self.pipeline.lead_answers(shared).await;
        let me = Arc::clone(self);
        // Keep the fence through the queue snapshot and its drain: releasing a room must
        // trigger a fresh snapshot, which includes the older messages just found by catch-up.
        let recovering = self.recovering.read().await;
        let drained = self
            .pipeline
            .core
            .drain(|row| {
                let me = Arc::clone(&me);
                let blocked = recovering
                    .as_ref()
                    .is_none_or(|rooms| rooms.contains(&row.room));
                async move {
                    if blocked {
                        Ok(Step::Deferred)
                    } else {
                        me.handle(&row).await
                    }
                }
            })
            .await;
        drop(recovering);
        if let Err(e) = drained {
            log::warn(
                "relay queue not drained",
                &[("relay", &R::NAME), ("error", &e)],
            );
        }
        let turn_over =
            !self.turn_running.load(Ordering::Acquire) && self.turn_ended.load(Ordering::Acquire);
        if let Err(e) = self.pipeline.answers(turn_over).await {
            log::warn(
                "relay answers not posted",
                &[("relay", &R::NAME), ("error", &e)],
            );
        }
    }

    async fn handle(&self, row: &QueueRow) -> Result<Step, String> {
        match self.pipeline.prepare_inbound(row).await? {
            std::ops::ControlFlow::Break(step) => Ok(step),
            std::ops::ControlFlow::Continue((inbound, read_at)) => {
                self.pipeline
                    .core
                    .hand_off(row, &inbound, read_at, HandoffSource::Room)
                    .await
            }
        }
    }
}

impl<R: Relay, T: Runtime> Pipeline<R, T> {
    /// Finish replays and local controls before any relay routes a new owner message.
    pub(super) async fn prepare_inbound(
        &self,
        row: &QueueRow,
    ) -> Result<std::ops::ControlFlow<Step, (Inbound, Option<Instant>)>, String> {
        use std::ops::ControlFlow::{Break, Continue};

        // A live arrival still committing: the next round hands it off with its read time.
        let Ok(read_at) = self.core.read_at(&row.room, &row.message) else {
            return Ok(Break(Step::Deferred));
        };
        let inbound = match self.relay.normalise(row) {
            Ok(i) => i,
            Err(fault) => {
                log::warn(
                    "owner message unreadable; skipped",
                    &[
                        ("relay", &R::NAME),
                        ("message", &row.message),
                        ("fault", &fault),
                    ],
                );
                self.core.finish(&row.room, &row.message, None).await?;
                return Ok(Break(Step::Done));
            }
        };
        if let Some(step) = self.core.resume(row, &inbound, read_at).await? {
            return Ok(Break(step));
        }
        if let Some(step) = self.superkit(row, &inbound).await? {
            return Ok(Break(step));
        }
        Ok(Continue((inbound, read_at)))
    }
}

/// Marks an event seen now in a relay's health.
pub(crate) fn touched(shared: &Shared) {
    shared.set(|h| h.last_event_ms = Some(now_ms()));
}

/// What a relay's intake needs from the hub (Telegram, Slack).
pub(crate) struct Env<T: Runtime> {
    pub(crate) config: watch::Receiver<Arc<Config>>,
    pub(crate) store: Store,
    pub(crate) lead: Arc<Lead<T>>,
    pub(crate) lanes: Arc<crate::lanes::Lanes<T>>,
    pub(crate) events: Events,
    pub(crate) spill_dir: std::path::PathBuf,
    /// Token files default to `secrets/` beside it.
    pub(crate) config_file: std::path::PathBuf,
}

impl<T: Runtime> Env<T> {
    /// Supervise an owner-gated relay, giving each start its own shutdown receiver.
    pub(super) async fn run<F: Future<Output = Stop>>(
        self: Arc<Self>,
        name: &'static str,
        shared: Arc<Shared>,
        shutdown: watch::Receiver<bool>,
        enabled: impl Fn(&Config) -> bool,
        start: impl Fn(Arc<Shared>, Arc<Self>, Arc<Config>, watch::Receiver<bool>) -> F,
    ) -> Result<(), String> {
        let stop = shutdown.clone();
        supervise(
            name,
            Arc::clone(&shared),
            self.config.clone(),
            shutdown,
            Arc::clone(&self.events),
            |c| (!enabled(c)).then(|| format!("set [{name}] owner to start intake")),
            move |config| start(Arc::clone(&shared), Arc::clone(&self), config, stop.clone()),
        )
        .await
    }

    pub(super) fn round<R: Relay>(
        &self,
        relay: Arc<R>,
        shared: &Shared,
        stop: &watch::Receiver<bool>,
    ) -> Arc<Round<R, T>> {
        let parts = super::pipeline::Parts {
            store: self.store.clone(),
            lead: Arc::clone(&self.lead),
            lanes: Arc::clone(&self.lanes),
            spill_dir: self.spill_dir.clone(),
            events: Arc::clone(&self.events),
            config: self.config.clone(),
            stop: stop.clone(),
        };
        let pipeline = Arc::new(Pipeline::new(relay, parts, shared));
        let round = Round::new(pipeline, self.store.clone(), Arc::clone(&self.lead));
        Arc::new(round)
    }
}

/// A relay's token file: the configured path, else `<config dir>/secrets/<name>`.
pub(crate) fn secret_path(
    configured: Option<&std::path::PathBuf>,
    config_file: &std::path::Path,
    name: &str,
) -> std::path::PathBuf {
    configured.cloned().unwrap_or_else(|| {
        config_file
            .parent()
            .unwrap_or(std::path::Path::new("/"))
            .join("secrets")
            .join(name)
    })
}

/// Reads an owner-only token file (SLACK req. 35): missing, empty, foreign-owned, too open or not a
/// regular file is refused, and the error names only the path. The secret read is masked from then
/// on wherever the hub shows text.
pub(crate) fn read_secret(path: &std::path::Path) -> Result<String, String> {
    match crate::sys::fs::read_private(path, 64 * 1024) {
        Ok(Some(bytes)) => {
            let text =
                String::from_utf8(bytes).map_err(|_| format!("{} is not text", path.display()))?;
            let text = text.trim().to_string();
            if text.is_empty() {
                Err(format!("{} is empty", path.display()))
            } else {
                crate::sys::secrets::learn(&text);
                Ok(text)
            }
        }
        Ok(None) => Err(format!("no token file at {}", path.display())),
        Err(e) => Err(format!("token file {}: {e}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use crate::sys::fs::{create_atomic, tests::scratch};
    use crate::sys::secrets::mask_known;

    #[tokio::test(start_paused = true)]
    async fn repeated_failures_keep_their_retry_policy_when_the_notice_is_suppressed() {
        use super::{Config, RETRY_START, Shared, Stop, supervise};
        use futures_util::FutureExt as _;
        use std::cell::Cell;
        use std::sync::Arc;
        use tokio::sync::watch;

        let shared = Arc::new(Shared::default());
        let (_reload, config) = watch::channel(Arc::new(Config::default()));
        let (stop, shutdown) = watch::channel(false);
        let attempts = Cell::new(0);
        let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
        let task = supervise(
            "telegram",
            Arc::clone(&shared),
            config,
            shutdown,
            Arc::new(move |e| notices.send(e).unwrap()),
            |_| None,
            |_| {
                attempts.set(attempts.get() + 1);
                std::future::ready(if attempts.get() <= 2 {
                    Stop::Retry("same reason".into())
                } else {
                    Stop::Fatal("same reason".into())
                })
            },
        );
        tokio::pin!(task);
        for n in 1..=3 {
            assert!(task.as_mut().now_or_never().is_none());
            assert_eq!(attempts.get(), n);
            tokio::time::advance(RETRY_START * 2).await;
        }
        assert!(task.as_mut().now_or_never().is_none());
        assert_eq!(attempts.get(), 3, "fatal failure must wait for the owner");
        shared.kick.notify_one();
        assert!(task.as_mut().now_or_never().is_none());
        assert_eq!(attempts.get(), 4);
        tokio::time::advance(RETRY_START * 2).await;
        assert!(task.as_mut().now_or_never().is_none());
        assert_eq!(attempts.get(), 4);
        assert_eq!(shared.health().reason.as_deref(), Some("same reason"));
        assert!(received.try_recv().is_ok());
        assert!(received.try_recv().is_err());
        stop.send(true).unwrap();
        task.await.unwrap();
    }

    /// A token file's secret is masked once read, a short one is not; what is read or refused
    /// stays as it was.
    #[test]
    fn a_token_read_is_masked_from_then_on() {
        let dir = scratch("intake-secret");
        let token = dir.join("token");
        create_atomic(&token, b"  Tk7-river-sage-91\n").unwrap();
        assert_eq!(super::read_secret(&token).unwrap(), "Tk7-river-sage-91");
        assert_eq!(mask_known("a Tk7-river-sage-91 b"), "a [masked] b");
        let short = dir.join("short");
        create_atomic(&short, b"Tk7-sh\n").unwrap();
        assert_eq!(super::read_secret(&short).unwrap(), "Tk7-sh");
        assert_eq!(mask_known("a Tk7-sh b"), "a Tk7-sh b");
        let empty = dir.join("empty");
        create_atomic(&empty, b"\n").unwrap();
        let refused = super::read_secret(&empty).unwrap_err();
        assert_eq!(refused, format!("{} is empty", empty.display()));
    }
}
