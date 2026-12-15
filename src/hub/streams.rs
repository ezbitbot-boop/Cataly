//! The lead's stream jobs (WS-02, WS-04; WS req. 71-75): a long-running command whose output lines
//! that match a filter become events for the lead. Restart policy with backoff, an optional silence
//! alert, oversized lines to a private file. The hub owns them: they outlive the lead's OMP process,
//! are kept in the store with their used restarts and start again with the hub unless they ended.
//! The lead's tool forwards start, stop and list.

mod questions;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::sync::watch;

use crate::jobs::Jobs;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};
use crate::log;
use crate::params as p;
use crate::store::Store;
use crate::store::lead::LeadWrite;
use crate::sys::backoff::Backoff;
use crate::sys::command::{self, Exit, KILL_GRACE};

/// A line longer than this is not filtered; it goes to a private file (WS req. 72).
const LINE_MAX: usize = 64 * 1024;
/// Jobs with a child or a restart to come; an exhausted job no longer counts.
const JOBS_MAX: usize = 16;
/// All listed jobs, exhausted ones included: they stay until `job.stop`, so this bounds their rows.
const KEPT_MAX: usize = 64;
const EXHAUSTED: &str = "exhausted";
const ARGV_MAX: usize = 64;
const STDERR_CAP: u64 = 256 * 1024;
/// How much output one read takes; a line in memory never exceeds `LINE_MAX` plus this.
const CHUNK: usize = 8 * 1024;
/// The most of one long line its file keeps (WS req. 72); the rest is counted, not saved.
const SPILL_MAX: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spec {
    name: String,
    argv: Vec<String>,
    filter: Filter,
    restarts: u32,
    delay_s: u64,
    silence_m: Option<u64>,
    low: bool,
    /// Restarts used so far, kept so a hub restart continues the count (WS req. 73).
    #[serde(default)]
    used: u32,
    /// The restarts are used up: the job stays listed but the hub does not start it again.
    #[serde(default)]
    ended: bool,
    /// How the last child ended, kept for the list after a hub restart.
    #[serde(default)]
    last_exit: Option<String>,
    /// Which start this is: progress is written only to the row of the same start.
    #[serde(default)]
    run: String,
}

// Old hubs require a regex string. A question watch must never fall back to forwarding raw lines.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum Filter {
    Lines(String),
    Questions(questions::Watch),
}

#[derive(Debug, Clone)]
struct State {
    phase: &'static str,
    restarts: u32,
    last_exit: Option<String>,
    next_restart: Option<Instant>,
    stop: watch::Sender<bool>,
    /// The start this state belongs to; a stopped start's task never touches a later one.
    run: String,
    /// The grant that started this watch, including when restored from disk.
    binding: Option<String>,
}

/// Running stream jobs.
pub(crate) struct Streams {
    jobs: Jobs,
    store: Store,
    cwd: PathBuf,
    files: PathBuf,
    running: Mutex<HashMap<String, State>>,
    /// A replacement can take the slot immediately, but not the stderr file until its old
    /// reader closes. Keep no owner for a name once all its attempt tasks are gone.
    stderr_owners: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    /// Held by every start, stop and resume across its check, its store write and its change of
    /// `running`: a name and a slot are taken or given back together with the job's row, so
    /// concurrent starts never pass `JOBS_MAX` and a stop's removal never lands after a new start.
    /// Event writes take a read guard through their commit, so none can outlive a successful stop.
    registry: tokio::sync::RwLock<()>,
    shutdown: watch::Receiver<bool>,
}

fn spec_of(input: &Value) -> Result<Spec, String> {
    let name = p::NAME.text(input).unwrap_or_default();
    let valid = !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
    if !valid {
        return Err("name: 1 to 64 letters, digits, '-', '_' or '.'".into());
    }
    let (argv, filter) = if matches!(p::OP.text(input), Some("job.questions" | "job.question")) {
        let allowed = [p::OP.name(), p::NAME.name(), p::MESSAGE.name()];
        if input
            .as_object()
            .is_some_and(|fields| fields.keys().any(|key| !allowed.contains(&key.as_str())))
        {
            return Err("question watches take a configured journal name and message only".into());
        }
        (Vec::new(), Filter::Questions(questions::Watch::default()))
    } else {
        let argv = p::ARGV.list(input);
        if argv.is_empty() || argv.len() > ARGV_MAX {
            return Err("argv: the command and its arguments, 1 to 64 words (no shell)".into());
        }
        let pattern = p::FILTER.text(input).unwrap_or(".");
        regex::RegexBuilder::new(pattern)
            .size_limit(1 << 20)
            .build()
            .map_err(|e| format!("filter: {e}"))?;
        (argv, Filter::Lines(pattern.to_owned()))
    };
    let restarts = p::RESTARTS.uint(input).unwrap_or(5);
    let delay_s = p::DELAY.uint(input).unwrap_or(10);
    let silence_m = p::SILENCE.uint(input);
    if restarts > 100
        || !(1..=3600).contains(&delay_s)
        || silence_m.is_some_and(|m| !(1..=1440).contains(&m))
    {
        return Err("restarts 0 to 100, delay 1 to 3600 s, silence 1 to 1440 minutes".into());
    }
    Ok(Spec {
        name: name.to_string(),
        argv,
        filter,
        restarts: u32::try_from(restarts).unwrap_or(5),
        delay_s,
        silence_m,
        low: p::LOW.flag(input),
        used: 0,
        ended: false,
        last_exit: None,
        run: crate::sys::unique_stem(),
    })
}

impl Streams {
    pub(crate) fn new(
        jobs: Jobs,
        store: Store,
        cwd: PathBuf,
        files: PathBuf,
        shutdown: watch::Receiver<bool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            jobs,
            store,
            cwd,
            files,
            running: Mutex::new(HashMap::new()),
            stderr_owners: Mutex::new(HashMap::new()),
            registry: tokio::sync::RwLock::new(()),
            shutdown,
        })
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, State>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stderr_owner(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut owners = self
            .stderr_owners
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        owners.retain(|_, owner| owner.strong_count() != 0);
        if let Some(owner) = owners.get(name).and_then(Weak::upgrade) {
            return owner;
        }
        let owner = Arc::default();
        owners.insert(name.to_owned(), Arc::downgrade(&owner));
        owner
    }

    /// Starts the stream jobs kept in the store (WS-04: the hub restores its own jobs). An ended job
    /// is listed again but not started; a running one continues its restart count.
    pub(crate) async fn resume(self: &Arc<Self>) {
        let _registry = self.registry.write().await;
        let kept = self
            .store
            .read(crate::store::Reads::stream_jobs)
            .await
            .unwrap_or_default();
        for (name, spec) in kept {
            match serde_json::from_str::<Spec>(&spec) {
                Ok(spec) if spec.ended => {
                    self.lock().insert(
                        spec.name,
                        State {
                            phase: EXHAUSTED,
                            restarts: spec.used,
                            last_exit: spec.last_exit,
                            next_restart: None,
                            stop: watch::channel(true).0,
                            run: spec.run,
                            binding: None,
                        },
                    );
                }
                Ok(spec) => self.spawn(spec),
                Err(e) => log::warn("stream job not restored", &[("job", &name), ("error", &e)]),
            }
        }
    }

    pub(crate) async fn start(self: &Arc<Self>, input: &Value) -> Result<String, String> {
        let mut spec = spec_of(input)?;
        let watching = if let Filter::Questions(watch) = &mut spec.filter {
            let owner = super::owner::original_word(&self.store, input).await?;
            watch.authorize(&self.jobs.ctx().config(), &spec.name, owner.tag())?;
            if p::OP.text(input) == Some("job.question") {
                return self.current_question(&spec).await;
            }
            true
        } else {
            false
        };
        let _registry = self.registry.write().await;
        {
            let running = self.lock();
            if running.contains_key(&spec.name) {
                return Err(format!(
                    "a stream job named {} exists; stop it first",
                    spec.name
                ));
            }
            let active = running.values().filter(|s| s.phase != EXHAUSTED).count();
            if active >= JOBS_MAX {
                return Err(format!(
                    "at most {JOBS_MAX} running stream jobs; stop one with job.stop"
                ));
            }
            if running.len() >= KEPT_MAX {
                return Err(format!(
                    "at most {KEPT_MAX} stream jobs kept, ended ones included; \
                     remove exhausted ones with job.stop (see jobs)"
                ));
            }
        }
        let saved = serde_json::to_string(&spec).map_err(|e| e.to_string())?;
        self.store
            .lead(LeadWrite::StreamSave {
                name: spec.name.clone(),
                spec: saved,
            })
            .await
            .map_err(|e| e.to_string())?;
        let name = spec.name.clone();
        self.spawn(spec);
        if watching {
            return Ok(format!("watching {name} for pending OMP questions"));
        }
        Ok(format!(
            "stream job {name} started; matching lines arrive as [event stream.line]"
        ))
    }

    /// Removes the job's row, then frees its name and slot and ends its child. If the row cannot be
    /// removed the job keeps running and keeps its slot, so the hub never starts it again unasked.
    pub(crate) async fn stop(&self, name: &str) -> Result<String, String> {
        let _registry = self.registry.write().await;
        if !self.lock().contains_key(name) {
            return Err(format!("no stream job named {name}"));
        }
        self.store
            .lead(LeadWrite::StreamRemove { name: name.into() })
            .await
            .map_err(|e| format!("stream job {name} not stopped: {e}"))?;
        if let Some(state) = self.lock().remove(name) {
            let _ = state.stop.send(true);
        }
        Ok(format!("stream job {name} stopped"))
    }

    pub(crate) fn list(&self) -> String {
        let running = self.lock();
        if running.is_empty() {
            return "no stream jobs".into();
        }
        let mut names: Vec<&String> = running.keys().collect();
        names.sort();
        let mut out = String::new();
        for name in names {
            let Some(s) = running.get(name) else { continue };
            let _ = write!(
                out,
                "- {name}: {}, {} restart(s), last exit {}",
                s.phase,
                s.restarts,
                s.last_exit.as_deref().unwrap_or("none")
            );
            if let Some(at) = s.next_restart {
                let _ = write!(
                    out,
                    ", next restart in {} s",
                    at.saturating_duration_since(Instant::now()).as_secs()
                );
            }
            out.push('\n');
        }
        out.trim_end().to_string()
    }

    fn spawn(self: &Arc<Self>, spec: Spec) {
        let stopped = self.register(&spec);
        let me = Arc::clone(self);
        crate::sys::spawn_detached(async move { me.run(spec, stopped).await });
    }

    fn register(&self, spec: &Spec) -> watch::Receiver<bool> {
        let (stop, stopped) = watch::channel(false);
        self.lock().insert(
            spec.name.clone(),
            State {
                phase: "running",
                restarts: spec.used,
                last_exit: None,
                next_restart: None,
                stop,
                run: spec.run.clone(),
                binding: match &spec.filter {
                    Filter::Questions(watch) => Some(watch.binding.clone()),
                    Filter::Lines(_) => None,
                },
            },
        );
        stopped
    }

    /// Changes the job's state if it still belongs to this start; false when it does not.
    fn update(&self, spec: &Spec, f: impl FnOnce(&mut State)) -> bool {
        match self.lock().get_mut(&spec.name) {
            Some(s) if s.run == spec.run => {
                f(s);
                true
            }
            _ => false,
        }
    }

    fn owns(&self, spec: &Spec) -> bool {
        self.lock()
            .get(&spec.name)
            .is_some_and(|s| s.run == spec.run)
    }

    async fn emit(&self, kind: EventKind, spec: &Spec, urgent: bool, value: &str) {
        self.record(spec, Self::event(kind, spec, urgent, value))
            .await;
    }

    fn event(kind: EventKind, spec: &Spec, urgent: bool, value: &str) -> Emit {
        let field = if kind == EventKind::StreamLine {
            "line"
        } else {
            "reason"
        };
        Emit::new(kind, Severity::Info, urgent, &spec.name)
            .with("job", &spec.name)
            .with(field, value)
    }

    async fn record(&self, spec: &Spec, emit: Emit) {
        // A read of stdout can already contain several lines when stop takes the name away.
        // Check the run under the registry guard and keep it through the durable append.
        let _registry = self.registry.read().await;
        if !self.owns(spec) {
            if let Some(path) = emit.body_path {
                let _ = std::fs::remove_file(path);
            }
            return;
        }
        if let Err(e) = self.jobs.hub_event(emit).await {
            log::warn(
                "stream event not recorded",
                &[("job", &spec.name), ("error", &e)],
            );
        }
    }

    /// Keep a notice and its observation in the same commit. A stopped start writes neither.
    async fn save_progress(&self, spec: &Spec, notice: Option<crate::store::NewEvent>) -> bool {
        let write = serde_json::to_string(spec).map(|saved| LeadWrite::StreamProgress {
            name: spec.name.clone(),
            run: spec.run.clone(),
            spec: saved,
            notice: notice.map(Box::new),
        });
        let result = match write {
            Ok(write) => self.store.lead(write).await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        match result {
            Ok(done) => done == crate::store::lead::LeadDone::Count(1),
            Err(e) => {
                log::warn(
                    "stream job progress not kept",
                    &[("job", &spec.name), ("error", &e)],
                );
                false
            }
        }
    }

    /// Whether the hub or this job is stopping. A stop's TERM reaches the hub alone (systemd
    /// `KillMode=mixed`, launchd), and the hub marks itself stopping before it ends any child, so
    /// an exit seen before either mark is the child's own.
    fn stopping(&self, stopped: &watch::Receiver<bool>) -> bool {
        *self.shutdown.borrow() || *stopped.borrow()
    }

    /// Runs the command until it is stopped or its restarts are used up (WS req. 73).
    async fn run(self: Arc<Self>, mut spec: Spec, mut stopped: watch::Receiver<bool>) {
        if self.stopping(&stopped) || !self.owns(&spec) {
            return;
        }
        let Filter::Lines(pattern) = &spec.filter else {
            self.watch_questions(spec, stopped).await;
            return;
        };
        let Ok(filter) = regex::RegexBuilder::new(pattern)
            .size_limit(1 << 20)
            .build()
        else {
            return;
        };
        let stderr = self
            .files
            .join("streams")
            .join(format!("{}.err", spec.name));
        let _ = crate::sys::fs::ensure_private_dir(&self.files.join("streams"));
        let stderr_owner = self.stderr_owner(&spec.name);
        let mut attempt = spec.used;
        let backoff = Backoff::new(Duration::from_secs(spec.delay_s), Duration::from_secs(3600));
        loop {
            let stderr_guard = tokio::select! {
                guard = stderr_owner.lock() => guard,
                _ = stopped.changed() => return,
            };
            let child = {
                // A stopped start cannot open or replace its successor's diagnostic file.
                let _registry = self.registry.read().await;
                if self.stopping(&stopped) || !self.owns(&spec) {
                    return;
                }
                command::attach(&spec.argv, Some(&self.cwd), &[], Some(&stderr), STDERR_CAP)
            };
            let ended = match child {
                Ok(child) => self.watch_output(&spec, &filter, child, &mut stopped).await,
                Err(e) => Some(format!("not started: {e}")),
            };
            drop(stderr_guard);
            let Some(exit) = ended else {
                return;
            };
            if self.stopping(&stopped) || !self.update(&spec, |s| s.last_exit = Some(exit.clone()))
            {
                return;
            }
            spec.last_exit = Some(exit.clone());
            if attempt >= spec.restarts {
                if !self.update(&spec, |s| s.phase = EXHAUSTED) {
                    return;
                }
                spec.ended = true;
                self.save_progress(&spec, None).await;
                let reason = format!("exited ({exit}) and no restart is left");
                self.emit(EventKind::StreamEnded, &spec, !spec.low, &reason)
                    .await;
                return;
            }
            // Keep both the existing ten doublings and the one-hour delay cap.
            let wait = backoff.delay_at(attempt.min(10));
            attempt += 1;
            spec.used = attempt;
            self.save_progress(&spec, None).await;
            self.update(&spec, |s| {
                s.restarts = attempt;
                s.phase = "waiting";
                s.next_restart = Some(Instant::now() + wait);
            });
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                _ = stopped.changed() => return,
            }
            self.update(&spec, |s| {
                s.phase = "running";
                s.next_restart = None;
            });
        }
    }

    /// Reads one child's output; `None` when the job was stopped, else how the child ended.
    async fn watch_output(
        &self,
        spec: &Spec,
        filter: &regex::Regex,
        mut child: command::Attached,
        stopped: &mut watch::Receiver<bool>,
    ) -> Option<String> {
        let mut stdout = child.take_stdout()?;
        let mut chunk = vec![0u8; CHUNK];
        let mut line = Line::new(self.files.join("streams"), &spec.name);
        let silence = spec.silence_m.map(|m| Duration::from_secs(m * 60));
        let mut quiet_since = Instant::now();
        let mut alerted = false;
        loop {
            let wait = silence.map_or(Duration::from_secs(3600), |s| {
                s.saturating_sub(quiet_since.elapsed())
                    .max(Duration::from_secs(1))
            });
            let read = tokio::select! {
                read = stdout.read(&mut chunk) => read,
                () = tokio::time::sleep(wait) => {
                    if let Some(s) = silence && !alerted && quiet_since.elapsed() >= s {
                        alerted = true;
                        let text = format!("no output for {} minute(s); still running", s.as_secs() / 60);
                        self.emit(EventKind::StreamLine, spec, !spec.low, &text).await;
                    }
                    continue;
                }
                _ = stopped.changed() => {
                    line.discard();
                    child.close(Duration::ZERO, KILL_GRACE).await;
                    return None;
                }
            };
            let Some(output) = read.ok().filter(|&n| n > 0).and_then(|n| chunk.get(..n)) else {
                break;
            };
            quiet_since = Instant::now();
            alerted = false;
            self.read_chunk(spec, filter, &mut line, output).await;
        }
        if !line.is_empty() {
            // Only LF makes a pending CR part of a line ending; at EOF it is data.
            line.flush_cr();
            self.line_ended(spec, filter, line.finish()).await;
        }
        let (exit, _) = child.close(Duration::from_secs(5), KILL_GRACE).await;
        Some(match exit {
            Exit::Code(c) => format!("status {c}"),
            Exit::Signal(s) => format!("signal {s}"),
            Exit::Unknown => "unknown status".into(),
        })
    }

    async fn read_chunk(&self, spec: &Spec, filter: &regex::Regex, line: &mut Line, output: &[u8]) {
        let mut parts = output.split(|&b| b == b'\n');
        if let Some(first) = parts.next() {
            line.push(first);
        }
        for part in parts {
            self.line_ended(spec, filter, line.finish()).await;
            line.push(part);
        }
    }

    async fn line_ended(&self, spec: &Spec, filter: &regex::Regex, ended: Ended) {
        match ended {
            Ended::Text(text) if filter.is_match(&text) => {
                self.emit(
                    EventKind::StreamLine,
                    spec,
                    !spec.low,
                    &one_line(&text, 300),
                )
                .await;
            }
            Ended::Text(_) => {}
            Ended::Saved(note, file) => {
                let mut emit = Self::event(EventKind::StreamLine, spec, !spec.low, &note);
                // The event owns the file: store maintenance removes it with the event.
                emit.body_path = file.map(|f| f.display().to_string());
                self.record(spec, emit).await;
            }
        }
    }
}

/// A line that ended: its text, or the note about a long line and the private file it went to.
enum Ended {
    Text(String),
    Saved(String, Option<PathBuf>),
}

/// The output line being read. Up to `LINE_MAX` bytes stay in memory; a longer line continues in a
/// private file (WS req. 72), so output without line ends never grows the hub's memory. The file
/// keeps the first `SPILL_MAX` bytes; the rest is only counted.
struct Line {
    dir: PathBuf,
    name: String,
    bytes: Vec<u8>,
    /// Held outside the length and file until another byte or EOF proves it is not CRLF.
    pending_cr: bool,
    spill: Option<Spill>,
}

struct Spill {
    /// The file and its path; `Err` once it could not be made or written (no file is left then).
    file: Result<(std::fs::File, PathBuf), String>,
    len: usize,
}

impl Line {
    fn new(dir: PathBuf, name: &str) -> Self {
        Self {
            dir,
            name: name.into(),
            bytes: Vec::new(),
            pending_cr: false,
            spill: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty() && !self.pending_cr && self.spill.is_none()
    }

    fn push(&mut self, part: &[u8]) {
        if part.is_empty() {
            return;
        }
        self.flush_cr();
        let part = if let Some(prefix) = part.strip_suffix(b"\r") {
            self.pending_cr = true;
            prefix
        } else {
            part
        };
        self.write(part);
    }

    fn flush_cr(&mut self) {
        if std::mem::take(&mut self.pending_cr) {
            self.write(b"\r");
        }
    }

    fn write(&mut self, part: &[u8]) {
        if let Some(spill) = &mut self.spill {
            spill.write(part);
            return;
        }
        self.bytes.extend_from_slice(part);
        if self.bytes.len() > LINE_MAX {
            let path = self
                .dir
                .join(format!("{}-{}.txt", self.name, crate::sys::unique_stem()));
            #[cfg(windows)]
            let path = path.with_extension("part");
            let file = crate::sys::fs::create_private(&path)
                .map(|file| (file, path))
                .map_err(|e| e.to_string());
            let mut spill = Spill { file, len: 0 };
            spill.write(&std::mem::take(&mut self.bytes));
            self.spill = Some(spill);
        }
    }

    /// Ends a line at LF; at EOF the pending CR must be flushed as data first.
    fn finish(&mut self) -> Ended {
        self.pending_cr = false;
        let Some(spill) = self.spill.take() else {
            let bytes = std::mem::take(&mut self.bytes);
            return Ended::Text(String::from_utf8_lossy(&bytes).into_owned());
        };
        let len = spill.len;
        let saved = spill.file.and_then(|(file, path)| {
            let synced = file.sync_all().map_err(|e| format!("sync file: {e}"));
            drop(file);
            let saved = synced.and_then(|()| {
                #[cfg(unix)]
                {
                    crate::sys::fs::sync_dir(&self.dir)
                        .map(|()| path.clone())
                        .map_err(|e| format!("sync directory: {e}"))
                }
                #[cfg(windows)]
                {
                    let final_path = path.with_extension("txt");
                    atomicwrites::move_atomic(&path, &final_path)
                        .map(|()| final_path)
                        .map_err(|e| format!("publish spill: {e}"))
                }
            });
            if saved.is_err() {
                let _ = std::fs::remove_file(&path);
            }
            saved
        });
        match saved {
            Ok(path) if len > SPILL_MAX => Ended::Saved(
                format!("a line of {len} bytes, the first {SPILL_MAX} saved"),
                Some(path),
            ),
            Ok(path) => Ended::Saved(format!("a line of {len} bytes, saved"), Some(path)),
            Err(e) => Ended::Saved(
                format!("a line of {len} bytes that could not be saved: {e}"),
                None,
            ),
        }
    }

    /// Drops a line cut short by a stop, with its unfinished file.
    fn discard(&mut self) {
        if let Some(Spill {
            file: Ok((file, path)),
            ..
        }) = self.spill.take()
        {
            // Windows' private file handle does not share delete.
            drop(file);
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Spill {
    fn write(&mut self, part: &[u8]) {
        use std::io::Write as _;
        let room = SPILL_MAX.saturating_sub(self.len);
        self.len += part.len();
        let Ok((file, _)) = &mut self.file else {
            return;
        };
        let Some(kept) = part.get(..part.len().min(room)) else {
            return;
        };
        if let Err(e) = file.write_all(kept)
            && let Ok((file, path)) = std::mem::replace(&mut self.file, Err(e.to_string()))
        {
            drop(file);
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn specs_are_checked() {
        assert!(spec_of(&json!({"name": "x", "argv": ["tail"]})).is_ok());
        assert!(spec_of(&json!({"name": "bad name", "argv": ["tail"]})).is_err());
        assert!(spec_of(&json!({"name": "x", "argv": []})).is_err());
        assert!(spec_of(&json!({"name": "x", "argv": ["a"], "filter": "("})).is_err());
        let perl = json!({"name": "x", "argv": ["a"], "filter": r"(?i)error \d+: \w+\s\b"});
        assert!(spec_of(&perl).is_ok(), "{:?}", spec_of(&perl).err());
        assert!(spec_of(&json!({"name": "x", "argv": ["a"], "restarts": 101})).is_err());
    }

    fn line_filter(spec: &Spec) -> regex::Regex {
        let Filter::Lines(pattern) = &spec.filter else {
            panic!("expected ordinary line job")
        };
        regex::Regex::new(pattern).unwrap()
    }

    fn saved_path(ended: Ended) -> (String, PathBuf) {
        let Ended::Saved(note, Some(path)) = ended else {
            panic!("not saved")
        };
        (note, path)
    }

    #[test]
    fn a_crlf_line_at_the_limit_stays_text() {
        let dir = crate::sys::fs::tests::scratch("streams-crlf-limit");
        let mut input = vec![b'x'; LINE_MAX];
        input.push(b'\r');
        for chunk_size in [LINE_MAX, LINE_MAX + 1] {
            let mut line = Line::new(dir.to_path_buf(), "limit");
            for part in input.chunks(chunk_size) {
                line.push(part);
            }
            // The next read can start with the LF, giving an empty part before finish.
            line.push(b"");
            assert!(line.spill.is_none(), "the CRLF must not force a spill");
            let Ended::Text(text) = line.finish() else {
                panic!("the line should still be filtered")
            };
            assert_eq!(text.len(), LINE_MAX);
            assert!(text.bytes().all(|b| b == b'x'));
            assert!(line.is_empty());
            line.push(b"next");
            assert!(matches!(line.finish(), Ended::Text(text) if text == "next"));
        }
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    }

    #[test]
    fn a_spilled_crlf_line_drops_only_its_final_cr() {
        let dir = crate::sys::fs::tests::scratch("streams-crlf-spill");
        for len in [LINE_MAX + 1, SPILL_MAX] {
            let mut expected = vec![b'x'; len];
            expected[LINE_MAX - 1] = b'\r';
            *expected.last_mut().unwrap() = b'\r';
            let mut input = expected.clone();
            input.push(b'\r');
            for chunk_size in [CHUNK, len, len + 1] {
                let mut line = Line::new(dir.to_path_buf(), "crlf");
                for part in input.chunks(chunk_size) {
                    line.push(part);
                }
                line.push(b"");
                let (note, path) = saved_path(line.finish());
                assert_eq!(note, format!("a line of {len} bytes, saved"));
                assert_eq!(std::fs::read(path).unwrap(), expected);
            }
        }
    }

    #[test]
    fn a_spill_publication_failure_is_reported() {
        let dir = crate::sys::fs::tests::scratch("streams-dir-sync");
        let mut line = Line::new(dir.to_path_buf(), "sync");
        let len = LINE_MAX + 1;
        line.push(&vec![b'x'; len]);
        let path = line
            .spill
            .as_ref()
            .unwrap()
            .file
            .as_ref()
            .unwrap()
            .1
            .clone();
        #[cfg(unix)]
        let operation = {
            // The file can be synced, but the directory sync cannot open this path.
            line.dir = dir.join("missing");
            "sync directory:"
        };
        #[cfg(windows)]
        let final_path = path.with_extension("txt");
        #[cfg(windows)]
        let operation = {
            crate::sys::fs::write_atomic(&final_path, b"already published").unwrap();
            "publish spill:"
        };
        let Ended::Saved(note, None) = line.finish() else {
            panic!("the oversized line needs a note")
        };
        assert!(
            note.starts_with(&format!(
                "a line of {len} bytes that could not be saved: {operation}"
            )),
            "{note}"
        );
        assert!(
            !path.exists(),
            "an unpublished file must not be left behind"
        );
        #[cfg(windows)]
        assert_eq!(std::fs::read(final_path).unwrap(), b"already published");
    }

    #[tokio::test]
    async fn a_bare_cr_at_eof_remains_part_of_the_line() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-eof-cr");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        let spec = spec_of(&json!({
            "name": "eof",
            "argv": ["sh", "-c", "printf 'ignored\\r\\ntail\\r'"],
            "filter": "tail\\r$",
        }))
        .unwrap();
        let filter = line_filter(&spec);
        let child = command::attach(&spec.argv, Some(&dir), &[], None, 0).unwrap();
        let mut stop_rx = streams.register(&spec);
        assert_eq!(
            streams
                .watch_output(&spec, &filter, child, &mut stop_rx)
                .await
                .as_deref(),
            Some("status 0")
        );
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(format!("{:?}", events[0]).contains("tail"), "{events:?}");
    }

    /// WS req. 72: the file keeps the first `SPILL_MAX` bytes; the event gives the whole length.
    #[test]
    fn a_long_line_file_is_capped() {
        let dir = crate::sys::fs::tests::scratch("streams-cap");
        let mut line = Line::new(dir.to_path_buf(), "cap");
        let chunk = vec![b'x'; CHUNK];
        for _ in 0..(5 * 1024 * 1024 / CHUNK) {
            line.push(&chunk);
        }
        line.push(b"\r");
        let (note, path) = saved_path(line.finish());
        assert_eq!(note, "a line of 5242880 bytes, the first 4194304 saved");
        assert_eq!(std::fs::metadata(path).unwrap().len(), 4_194_304);
    }

    /// A line cut short by a stop leaves no file behind.
    #[test]
    fn a_stopped_line_leaves_no_file() {
        let dir = crate::sys::fs::tests::scratch("streams-stop");
        let mut line = Line::new(dir.to_path_buf(), "cut");
        line.push(&vec![b'z'; LINE_MAX + 1]);
        line.discard();
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    }

    /// WS req. 72: a line without an end goes to its file while it grows, not into memory first.
    #[tokio::test]
    async fn a_long_line_goes_to_a_file_before_it_ends() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-long-line");
        let files = dir.join("files");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            files.clone(),
            watch::channel(false).1,
        );
        crate::sys::fs::ensure_private_dir(&files.join("streams")).unwrap();
        // 200 KiB without a line end, then the line stays open until the test closes stdin.
        let spec = spec_of(&json!({
            "name": "long",
            "argv": ["sh", "-c", "head -c 204800 /dev/zero | tr '\\0' x; cat >/dev/null; printf 'tail\\r\\n'"],
        }))
        .unwrap();
        let filter = line_filter(&spec);
        let mut child = command::attach(&spec.argv, Some(&dir), &[], None, 0).unwrap();
        let gate = child.take_stdin().unwrap();
        let mut stop_rx = streams.register(&spec);
        let reader = Arc::clone(&streams);
        let watching = tokio::spawn(async move {
            reader
                .watch_output(&spec, &filter, child, &mut stop_rx)
                .await
        });

        let mut polls = 0;
        let saved = loop {
            let found = std::fs::read_dir(files.join("streams"))
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > LINE_MAX as u64));
            if let Some(path) = found {
                break path;
            }
            assert!(!watching.is_finished(), "the job ended early");
            polls += 1;
            assert!(polls < 500, "no file while the line is still open");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let events = |ctx: &Arc<crate::jobs::Ctx>| {
            let store = ctx.store.clone();
            async move { store.read(|r| r.events_after(0, 10)).await.unwrap() }
        };
        assert!(
            events(&ctx).await.is_empty(),
            "no event before the line ends"
        );

        drop(gate);
        assert_eq!(watching.await.unwrap().as_deref(), Some("status 0"));
        let events = events(&ctx).await;
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            events[0].text.contains("a line of 204804 bytes, saved"),
            "{events:?}"
        );
        let published = saved.with_extension("txt");
        #[cfg(windows)]
        {
            assert_eq!(saved.extension().unwrap(), "part");
            assert!(!saved.exists(), "the staging path must be moved");
        }
        assert_eq!(
            events[0].body_path.as_deref(),
            Some(published.display().to_string().as_str())
        );
        assert_eq!(std::fs::metadata(&published).unwrap().len(), 204_804);
    }

    /// WS req. 73: an exhausted job stays ended when the hub starts again.
    #[tokio::test]
    async fn an_exhausted_job_is_not_started_again_with_the_hub() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-exhausted");
        let hub = |ctx: &Arc<crate::jobs::Ctx>| {
            Streams::new(
                crate::jobs::tests::jobs_of(ctx),
                ctx.store.clone(),
                dir.to_path_buf(),
                dir.join("files"),
                watch::channel(false).1,
            )
        };
        let first = hub(&ctx);
        first
            .start(&json!({"name": "once", "argv": ["sh", "-c", "exit 1"], "restarts": 0}))
            .await
            .unwrap();
        let mut polls = 0;
        while !first.list().contains("exhausted") {
            polls += 1;
            assert!(polls < 500, "the job did not end: {}", first.list());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let ended = |ctx: &Arc<crate::jobs::Ctx>| {
            let store = ctx.store.clone();
            async move {
                store
                    .read(|r| r.events_after(0, 10))
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|e| e.kind == "stream.ended")
                    .count()
            }
        };
        let mut polls = 0;
        while ended(&ctx).await == 0 {
            polls += 1;
            assert!(polls < 500, "no stream.ended event");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // The hub starts again: the job is listed as ended and no child runs for it.
        let second = hub(&ctx);
        second.resume().await;
        let list = second.list();
        assert!(
            list.starts_with("- once: exhausted, 0 restart(s), last exit status 1"),
            "{list}"
        );
        assert_eq!(ended(&ctx).await, 1);
        second.stop("once").await.unwrap();
        let kept = ctx
            .store
            .read(crate::store::Reads::stream_jobs)
            .await
            .unwrap();
        assert!(kept.is_empty(), "{kept:?}");
    }

    pub(super) async fn kept_specs(ctx: &Arc<crate::jobs::Ctx>) -> Vec<Spec> {
        ctx.store
            .read(crate::store::Reads::stream_jobs)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, spec)| serde_json::from_str(&spec).unwrap())
            .collect()
    }

    async fn save(ctx: &Arc<crate::jobs::Ctx>, spec: &Spec) {
        ctx.store
            .lead(LeadWrite::StreamSave {
                name: spec.name.clone(),
                spec: serde_json::to_string(spec).unwrap(),
            })
            .await
            .unwrap();
    }

    /// WS-04: a child that ends once the hub has marked itself stopping is not counted against the
    /// job, so it starts again with the hub.
    #[tokio::test]
    async fn an_exit_while_the_hub_stops_is_not_counted() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-hub-stop");
        let (_stopping, shutdown) = watch::channel(true);
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            shutdown,
        );
        let spec = spec_of(&json!({"name": "term", "argv": ["sh", "-c", "exit 1"], "restarts": 0}))
            .unwrap();
        save(&ctx, &spec).await;
        let stopped = streams.register(&spec);
        Arc::clone(&streams).run(spec, stopped).await;
        let kept = kept_specs(&ctx).await;
        assert_eq!(kept.len(), 1);
        assert!(!kept[0].ended && kept[0].used == 0, "{kept:?}");
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert!(events.is_empty(), "{events:?}");
    }

    /// A task of a stopped job never writes over the job started again under its name.
    #[tokio::test]
    async fn a_stopped_start_writes_no_progress() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-stale");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        let input = json!({"name": "same", "argv": ["true"]});
        let mut old = spec_of(&input).unwrap();
        save(&ctx, &old).await;
        ctx.store
            .lead(LeadWrite::StreamRemove {
                name: "same".into(),
            })
            .await
            .unwrap();
        let new = spec_of(&input).unwrap();
        save(&ctx, &new).await;
        old.ended = true;
        streams.save_progress(&old, None).await;
        let kept = kept_specs(&ctx).await;
        assert!(
            kept.len() == 1 && !kept[0].ended && kept[0].run == new.run,
            "{kept:?}"
        );
        let mut new = new;
        new.used = 2;
        streams.save_progress(&new, None).await;
        assert_eq!(kept_specs(&ctx).await[0].used, 2);
    }

    /// The late exit of a stopped start changes nothing of the job started again under its name.
    #[tokio::test]
    async fn a_stopped_start_does_not_touch_the_new_job() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-late-exit");
        let files = dir.join("files");
        let stderr = files.join("streams").join("same.err");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            files,
            watch::channel(false).1,
        );
        streams
            .start(&json!({
                "name": "same",
                "argv": ["sh", "-c", "printf 'current\\n'; exec sleep 1000"],
            }))
            .await
            .unwrap();
        let old = spec_of(&json!({"name": "same", "argv": ["sh", "-c", "exit 1"], "restarts": 0}))
            .unwrap();
        let (_old_stop, stopped) = watch::channel(false);
        Arc::clone(&streams).run(old, stopped).await;
        let list = streams.list();
        assert!(
            list.starts_with("- same: running, 0 restart(s), last exit none"),
            "{list}"
        );
        let events = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
                if !events.is_empty() {
                    break events;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(events[0].text.contains("current"), "{events:?}");

        // Restart the same name while the stopped task may still have the stderr file open.
        streams.stop("same").await.unwrap();
        streams
            .start(&json!({
                "name": "same",
                "argv": ["sh", "-c", "printf replacement >&2"],
                "restarts": 0,
            }))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !std::fs::read(&stderr).is_ok_and(|bytes| bytes == b"replacement") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        streams.stop("same").await.unwrap();
    }

    #[tokio::test]
    async fn buffered_lines_from_a_stopped_start_do_not_reach_its_replacement() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-stale-lines");
        let files = dir.join("files");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            files.clone(),
            watch::channel(false).1,
        );
        let spill_dir = files.join("streams");
        crate::sys::fs::ensure_private_dir(&spill_dir).unwrap();
        let old = spec_of(&sleeper("same")).unwrap();
        save(&ctx, &old).await;
        let stopped = streams.register(&old);
        let filter = line_filter(&old);
        let mut line = Line::new(spill_dir.clone(), "same");
        streams
            .read_chunk(&old, &filter, &mut line, b"before stop\n")
            .await;
        for _ in 0..=LINE_MAX / CHUNK {
            line.push(&[b'x'; CHUNK]);
        }
        let spilled = line
            .spill
            .as_ref()
            .unwrap()
            .file
            .as_ref()
            .unwrap()
            .1
            .clone();
        let buffered = b"\nold buffered line\n";

        // Pause the old reader after stdout has supplied a chunk, but before it emits any
        // of those lines. A successful stop frees the name even while that reader unwinds.
        streams.stop("same").await.unwrap();
        assert!(*stopped.borrow());
        streams.start(&sleeper("same")).await.unwrap();
        let new = kept_specs(&ctx).await.pop().unwrap();
        assert_ne!(old.run, new.run);
        streams.read_chunk(&old, &filter, &mut line, buffered).await;
        let mut line = Line::new(spill_dir, "same");
        streams
            .read_chunk(&new, &filter, &mut line, b"replacement line\n")
            .await;

        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(events[0].text.contains("before stop"), "{events:?}");
        assert!(events[1].text.contains("replacement line"), "{events:?}");
        assert!(
            !spilled.exists(),
            "the rejected oversized line must not leave a file"
        );
        streams.stop("same").await.unwrap();
    }

    fn sleeper(name: &str) -> Value {
        json!({"name": name, "argv": ["sleep", "1000"]})
    }

    fn listed(streams: &Streams) -> Vec<String> {
        streams
            .list()
            .lines()
            .filter_map(|l| l.strip_prefix("- ")?.split(':').next().map(str::to_string))
            .collect()
    }

    /// The listed jobs are exactly the kept rows, and the slots are released again.
    async fn agree_and_stop_all(ctx: &Arc<crate::jobs::Ctx>, streams: &Streams) {
        let mut kept: Vec<String> = kept_specs(ctx).await.into_iter().map(|s| s.name).collect();
        kept.sort();
        let names = listed(streams);
        assert_eq!(names, kept);
        for name in names {
            streams.stop(&name).await.unwrap();
        }
        assert!(kept_specs(ctx).await.is_empty());
        assert_eq!(streams.list(), "no stream jobs");
    }

    /// A stopped job gives its slot back at once; the stopped start's end leaves the job started
    /// again under its name, with its row.
    #[tokio::test]
    async fn a_stopped_job_frees_its_slot() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-slots");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        for i in 0..JOBS_MAX {
            streams.start(&sleeper(&format!("w{i}"))).await.unwrap();
        }
        let full = format!("at most {JOBS_MAX} running stream jobs; stop one with job.stop");
        assert_eq!(streams.start(&sleeper("extra")).await.unwrap_err(), full);

        streams.stop("w3").await.unwrap();
        streams.start(&sleeper("extra")).await.unwrap();
        assert_eq!(streams.start(&sleeper("w3")).await.unwrap_err(), full);

        let run_of = |kept: Vec<Spec>| kept.into_iter().find(|s| s.name == "w5").map(|s| s.run);
        let old = run_of(kept_specs(&ctx).await).unwrap();
        streams.stop("w5").await.unwrap();
        streams.start(&sleeper("w5")).await.unwrap();
        let new = run_of(kept_specs(&ctx).await).expect("the new w5 keeps its row");
        assert_ne!(new, old);
        let list = streams.list();
        assert!(
            list.contains("- w5: running, 0 restart(s), last exit none"),
            "{list}"
        );
        assert_eq!(listed(&streams).len(), JOBS_MAX);
        agree_and_stop_all(&ctx, &streams).await;
    }

    /// Starts racing each other never pass the limit or share a name, and a stop racing the start of
    /// its replacement removes only the stopped job's row.
    #[tokio::test]
    async fn racing_starts_and_stops_keep_the_limit_and_the_rows() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-race");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        for i in 0..JOBS_MAX - 1 {
            streams.start(&sleeper(&format!("w{i}"))).await.unwrap();
        }
        let (a, b) = (sleeper("a"), sleeper("b"));
        let (a, b) = tokio::join!(streams.start(&a), streams.start(&b));
        assert_eq!(
            usize::from(a.is_ok()) + usize::from(b.is_ok()),
            1,
            "{a:?} {b:?}"
        );
        assert_eq!(listed(&streams).len(), JOBS_MAX);

        let old = kept_specs(&ctx)
            .await
            .into_iter()
            .find(|s| s.name == "w0")
            .unwrap()
            .run;
        let replacement = sleeper("w0");
        let (stopped, started) =
            tokio::join!(biased; streams.stop("w0"), streams.start(&replacement));
        stopped.unwrap();
        started.unwrap();
        let kept = kept_specs(&ctx).await;
        let w0 = kept
            .iter()
            .find(|s| s.name == "w0")
            .expect("the replacement keeps its row");
        assert_ne!(w0.run, old);

        streams.stop("w1").await.unwrap();
        let dup = sleeper("dup");
        let (a, b) = tokio::join!(streams.start(&dup), streams.start(&dup));
        assert_eq!(
            usize::from(a.is_ok()) + usize::from(b.is_ok()),
            1,
            "{a:?} {b:?}"
        );
        assert_eq!(listed(&streams).len(), JOBS_MAX);
        agree_and_stop_all(&ctx, &streams).await;
    }

    /// Jobs whose restarts ran out stay listed under their names but free their running slots.
    #[tokio::test]
    async fn exhausted_jobs_do_not_count_as_running() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-ended-slots");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        for i in 0..JOBS_MAX {
            let failing = json!({
                "name": format!("e{i}"),
                "argv": ["sh", "-c", "exit 1"],
                "restarts": 0,
            });
            streams.start(&failing).await.unwrap();
        }
        let mut polls = 0;
        while streams.list().matches(": exhausted,").count() < JOBS_MAX {
            polls += 1;
            assert!(polls < 500, "the jobs did not end: {}", streams.list());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            streams
                .start(&sleeper("e0"))
                .await
                .unwrap_err()
                .contains("exists; stop it first")
        );
        for i in 0..JOBS_MAX {
            streams.start(&sleeper(&format!("w{i}"))).await.unwrap();
        }
        assert_eq!(
            streams.start(&sleeper("extra")).await.unwrap_err(),
            format!("at most {JOBS_MAX} running stream jobs; stop one with job.stop")
        );
        assert_eq!(listed(&streams).len(), 2 * JOBS_MAX);
        agree_and_stop_all(&ctx, &streams).await;
    }

    /// Kept exhausted jobs are bounded: once `KEPT_MAX` are listed a start is refused until one is
    /// stopped, and none is dropped on its own.
    #[tokio::test]
    async fn kept_jobs_are_bounded_until_stopped() {
        let (ctx, _stop, dir) = crate::jobs::tests::ctx_with("", "streams-kept-cap");
        let streams = Streams::new(
            crate::jobs::tests::jobs_of(&ctx),
            ctx.store.clone(),
            dir.to_path_buf(),
            dir.join("files"),
            watch::channel(false).1,
        );
        for i in 0..KEPT_MAX {
            let mut spec = spec_of(&json!({"name": format!("k{i}"), "argv": ["true"]})).unwrap();
            spec.ended = true;
            spec.last_exit = Some("status 1".into());
            save(&ctx, &spec).await;
        }
        streams.resume().await;
        assert_eq!(streams.list().matches(": exhausted,").count(), KEPT_MAX);
        assert_eq!(
            streams.start(&sleeper("fresh")).await.unwrap_err(),
            format!(
                "at most {KEPT_MAX} stream jobs kept, ended ones included; \
                 remove exhausted ones with job.stop (see jobs)"
            )
        );
        assert_eq!(kept_specs(&ctx).await.len(), KEPT_MAX);
        streams.stop("k7").await.unwrap();
        streams.start(&sleeper("fresh")).await.unwrap();
        let list = streams.list();
        assert!(list.contains("- fresh: running"), "{list}");
        assert_eq!(listed(&streams).len(), KEPT_MAX);
        agree_and_stop_all(&ctx, &streams).await;
    }
}
