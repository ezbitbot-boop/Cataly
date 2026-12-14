//! Lanes on workers (docs/design/workers.md 2.4, 2.6, 2.7): admission on a worker, Git preparation,
//! checks routed to where their facts are, the worker's session lease and automatic reattach.
//!
//! In Git mode, the worker uses Cataly's own clone under its root, matched by the hub checkout's
//! Git origin. The lane starts at a commit on that origin; uncommitted edits stay on the hub.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::Lanes;
use super::checks::{CLEAN_ENV, Outcome};
use super::git::git;
use super::record::{Checkout, Record, State, Validated};
use crate::config::Config;
use crate::host::{Control as _, Runtime};
use crate::sys::command::{KILL_GRACE, Output, Spec};
use crate::worker::Place;
use crate::worker::link::Link;

/// Reading the hub checkout's origin, commit and state.
const LOCAL: Duration = Duration::from_secs(30);
/// A first clone or a fetch on the worker.
const FETCH: Duration = Duration::from_mins(10);
/// A worktree add, a commit check or a lease read on the worker.
const STEP: Duration = Duration::from_secs(60);

/// What the worker got for a new lane: its worktree and the commit it starts at.
pub(super) struct Prepared {
    /// The worktree on the worker, resolved there.
    pub(super) cwd: String,
    pub(super) commit: String,
    /// Whether the hub checkout had uncommitted edits or untracked files; `None` when unreadable.
    pub(super) dirty: Option<bool>,
    /// `linux-box (Linux x64)`.
    pub(super) machine: String,
    pub(super) memory_origin: Option<MemoryOrigin>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct MemoryOrigin {
    pub(crate) project: String,
    pub(crate) local_cwd: String,
    destination: String,
    port: u16,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MemorySource {
    pub(crate) origin: MemoryOrigin,
    pub(crate) cwd: String,
    pub(crate) lane: String,
    pub(crate) opened_ms: i64,
}

/// Memory sync only pairs checkout roots. The remote worktree starts at a root even if the
/// requested local lane directory was a subdirectory, so those opens must not enroll.
pub(crate) async fn checkout_root(cwd: &Path, project: &str) -> Option<String> {
    let here = Place::Local;
    let budget = Duration::from_secs(2);
    let (ok, root) = git(&here, cwd, &["rev-parse", "--show-toplevel"], budget)
        .await
        .ok()?;
    let actual = std::fs::canonicalize(cwd).ok()?;
    if !ok || std::fs::canonicalize(root.trim()).ok()? != actual {
        return None;
    }
    let (ok, urls) = git(
        &here,
        cwd,
        &["config", "--local", "--get-all", "remote.origin.url"],
        budget,
    )
    .await
    .ok()?;
    let url = urls.trim();
    if !ok || url != project {
        return None;
    }
    actual.into_os_string().into_string().ok()
}

impl Prepared {
    /// The line the thread and the open reply carry (design 3, "스레드에 보이는 것").
    pub(super) fn note(&self) -> String {
        let short = self.commit.get(..7).unwrap_or(&self.commit);
        let edits = match self.dirty {
            Some(true) => "the hub checkout's uncommitted edits are not on the worker",
            Some(false) => "uncommitted edits on the hub are never carried",
            None => "could not inspect local edits on the hub; uncommitted edits are never carried",
        };
        format!(
            "🖥️ {} · {short} · worktree and session file are on the worker; {edits}",
            self.machine
        )
    }
}

/// Refusal of a placement that needs nothing but the config (design 2.6): an unknown worker.
pub(super) fn placement(config: &Config, v: &Validated) -> Result<(), String> {
    let Some(worker) = &v.worker else {
        return Ok(());
    };
    if !config.workers.contains_key(worker) {
        return Err(format!("no worker named {worker}; see `work.workers`"));
    }
    Ok(())
}

impl<R: Runtime> Lanes<R> {
    /// A lane for a worker that cannot be reached now waits for it (the owner's decision): queued
    /// with its thread made now, it starts by itself once the worker answers. `None` when the
    /// lane names no worker or its worker answers.
    pub(super) async fn wait_for_worker(
        &self,
        open: &super::record::OpenInput,
        v: &Validated,
        input: &Value,
        digest: &str,
        thread_from: Option<&str>,
        kickoff: Option<&str>,
    ) -> Result<Option<Value>, String> {
        let Some(worker) = &v.worker else {
            return Ok(None);
        };
        let Err(why) = self.worker_up(worker).await else {
            return Ok(None);
        };
        if open.workspace.is_some()
            && crate::worker::link::registry().is_some_and(|workers| {
                workers.list().into_iter().any(|view| {
                    view.name == *worker
                        && matches!(
                            view.state,
                            crate::worker::link::State::Incompatible
                                | crate::worker::link::State::Refused
                        )
                })
            })
        {
            return Err(why);
        }
        self.queue(open, v, input.clone(), thread_from, kickoff, digest)
            .await?;
        Ok(Some(json!({
            "key": v.key,
            "outcome": format!("queued: {why}; it starts once {worker} is reachable"),
        })))
    }

    /// The live connection to `worker`, or why it is not reachable now. A worker that just failed
    /// is asked again only after a minute.
    pub(super) async fn worker_up(&self, worker: &str) -> Result<Arc<Link>, String> {
        let workers = crate::worker::link::registry().ok_or("workers run only under the hub")?;
        if !self.cfg().workers.contains_key(worker) {
            return Err(format!("no worker named {worker}"));
        }
        if workers.reachable(worker).await
            && let Some(link) = workers.live(worker)
        {
            return Ok(link);
        }
        let reason = workers
            .list()
            .into_iter()
            .find(|v| v.name == worker)
            .and_then(|v| v.reason)
            .unwrap_or_else(|| "not reachable".into());
        Err(format!("{worker} is offline ({reason})"))
    }

    /// Admission of a lane on a worker (design 2.6): the worker is reachable, compatible and below
    /// its own `lanes` cap. Remote starts don't check the hub's session cap.
    pub(super) async fn remote_admission(
        &self,
        config: &Config,
        worker: &str,
        owner: bool,
    ) -> Result<PathBuf, String> {
        let exe = self
            .env
            .omp
            .path()
            .ok_or("the OMP executable was not found")?;
        let settings = config
            .workers
            .get(worker)
            .ok_or_else(|| format!("no worker named {worker}"))?;
        let link = self.worker_up(worker).await?;
        let used = link.lanes.load(std::sync::atomic::Ordering::Acquire);
        if !owner && used >= usize::try_from(settings.lanes).unwrap_or(usize::MAX) {
            return Err(format!(
                "{worker} runs {used} work session(s), its maximum of {}",
                settings.lanes
            ));
        }
        self.overlay(config)?;
        Ok(exe)
    }

    /// The worker's clone of the hub checkout's origin, fetched, and a worktree at the requested
    /// commit on the lane's branch (design 2.6).
    pub(super) async fn prepare_checkout(
        &self,
        checkout: &Checkout,
        key: &str,
        worker: &str,
    ) -> Result<Prepared, String> {
        let here = Place::Local;
        let local = |args: &'static [&'static str]| git(&here, &checkout.cwd, args, LOCAL);
        let (ok, url) = local(&["remote", "get-url", "origin"]).await?;
        let url = url.trim().to_string();
        if !ok || url.is_empty() {
            return Err(format!(
                "{} has no Git origin; a lane on {worker} starts from a pushed commit",
                checkout.cwd.display()
            ));
        }
        let origin = crate::config::workers::normalise_origin(&url)
            .ok_or_else(|| format!("the origin {url} cannot be matched on a worker"))?;
        let base = checkout
            .worktree
            .as_ref()
            .map_or("HEAD", |w| w.base.as_str());
        let (ok, commit) = git(
            &here,
            &checkout.cwd,
            &[
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{base}^{{commit}}"),
            ],
            LOCAL,
        )
        .await?;
        let commit = commit.trim().to_string();
        if !ok || commit.is_empty() {
            return Err(format!(
                "{base} names no commit in {}",
                checkout.cwd.display()
            ));
        }
        let (ok, status) = local(&["status", "--porcelain"]).await?;
        let link = self.worker_up(worker).await?;
        let root = PathBuf::from(&link.hello.root);
        // Keep IPv6 brackets for the URL, but not its colons in a Windows directory name.
        let mut repo = format!("{origin}.git");
        if link.hello.os == "windows" && origin.starts_with('[') {
            repo = repo.replace(':', "-");
        }
        let clone = link.root_path(&["repos".as_ref(), repo.as_ref()]);
        let lane = link.root_path(&["lanes".as_ref(), key.as_ref()]);
        let there = Place::Worker(worker.to_string());
        let run = |argv: Vec<String>, cwd: PathBuf, limit: Duration| {
            let there = there.clone();
            async move {
                let done = there
                    .run(&Spec {
                        argv: &argv,
                        cwd: Some(&cwd),
                        env: &CLEAN_ENV,
                        timeout: limit,
                        kill_grace: KILL_GRACE,
                        output_cap: 64 * 1024,
                        output: Output::Capture,
                    })
                    .await?;
                if done.success() {
                    Ok(String::from_utf8_lossy(&done.stdout).trim().to_string())
                } else {
                    Err(format!(
                        "{} failed on {worker}: {}",
                        argv.join(" "),
                        String::from_utf8_lossy(&done.stderr).trim()
                    ))
                }
            }
        };
        let text = |p: &Path| p.display().to_string();
        if !stat(&link, &clone).await?.0 {
            let argv = [
                "git",
                "clone",
                "--bare",
                "--quiet",
                "--",
                &url,
                &text(&clone),
            ];
            run(argv.map(str::to_string).to_vec(), root.clone(), FETCH).await?;
            // A bare clone keeps no remote-tracking refs; the unsent check needs them.
            let argv = [
                "git",
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/*",
            ];
            run(argv.map(str::to_string).to_vec(), clone.clone(), STEP).await?;
        }
        let argv = ["git", "fetch", "--quiet", "--prune", "origin"];
        run(argv.map(str::to_string).to_vec(), clone.clone(), FETCH).await?;
        let argv = ["git", "cat-file", "-e", &format!("{commit}^{{commit}}")];
        if run(argv.map(str::to_string).to_vec(), clone.clone(), STEP)
            .await
            .is_err()
        {
            return Err(format!(
                "commit {} is not on the origin {origin}; push it first, or open the work session here",
                commit.get(..7).unwrap_or(&commit)
            ));
        }
        if stat(&link, &lane).await?.0 {
            return Err(format!("{} exists on {worker}", lane.display()));
        }
        let branch = checkout
            .worktree
            .as_ref()
            .map_or_else(|| format!("cataly/{key}"), |w| w.branch.clone());
        let argv = [
            "git",
            "worktree",
            "add",
            "--quiet",
            "-b",
            &branch,
            &text(&lane),
            &commit,
        ];
        run(argv.map(str::to_string).to_vec(), clone.clone(), STEP).await?;
        let cwd = stat(&link, &lane).await?.1.unwrap_or_else(|| text(&lane));
        let machine = format!("{worker} ({} {})", capital(&link.hello.os), link.hello.arch);
        let config = self.cfg();
        let settings = config
            .lead
            .as_ref()
            .filter(|lead| lead.worker_memory)
            .and_then(|_| config.workers.get(worker))
            .filter(|w| w.memory_sync && w.memory_repos.contains(&url));
        let memory_origin = match settings {
            Some(w) => checkout_root(&checkout.cwd, &url)
                .await
                .map(|local_cwd| MemoryOrigin {
                    project: url,
                    local_cwd,
                    destination: w.destination.clone(),
                    port: w.port,
                }),
            None => None,
        };
        Ok(Prepared {
            cwd,
            commit,
            dirty: ok.then(|| !status.trim().is_empty()),
            machine,
            memory_origin,
        })
    }

    pub(crate) async fn memory_source(&self, handle: &str, worker: &str) -> Option<MemorySource> {
        let key = self.key_of(handle).await?;
        let (rec, _) = self.load(&key).await.ok()?;
        if !rec.open()
            || rec.handle.as_deref() != Some(handle)
            || rec.worker.as_deref() != Some(worker)
            || rec.look_only
        {
            return None;
        }
        let origin = rec.memory_origin?;
        let config = self.cfg();
        if !config.lead.as_ref().is_some_and(|lead| lead.worker_memory) {
            return None;
        }
        let w = config.workers.get(worker)?;
        if !w.memory_sync
            || !w.memory_repos.contains(&origin.project)
            || w.destination != origin.destination
            || w.port != origin.port
        {
            return None;
        }
        Some(MemorySource {
            origin,
            cwd: rec.cwd,
            lane: key,
            opened_ms: rec.opened_ms,
        })
    }

    pub(crate) async fn idle_memory_source(
        &self,
        source: &MemorySource,
        handle: &str,
        worker: &str,
        session: &str,
    ) -> Option<u64> {
        if self.memory_source(handle, worker).await.as_ref() != Some(source) {
            return None;
        }
        let (rec, _) = self.load(&source.lane).await.ok()?;
        if rec.state != State::Running
            || rec.lost.is_some()
            || rec.intent.is_some()
            || rec.pending_reopen.is_some()
            || rec.session_id.as_deref() != Some(session)
            || self.mailbox(&source.lane).unconfirmed().await
        {
            return None;
        }
        let live = self.session(&source.lane)?;
        if !live.snapshot().idle_for_memory() {
            let mut states = live.states();
            tokio::time::timeout(
                Duration::from_secs(1),
                states.wait_for(|s| s.idle_for_memory() || s.stop.is_some()),
            )
            .await
            .ok()?
            .ok()?;
        }
        let snap = live.snapshot();
        (live.alive()
            && snap.handle == handle
            && snap.session_id.as_deref() == Some(session)
            && snap.idle_for_memory())
        .then_some(snap.last_event)
    }

    /// Whether OMP on `worker` shows the session's lease free; `None` when unknown.
    pub(super) async fn lease_free_on(worker: &str, id: &str) -> Option<bool> {
        let argv: Vec<String> = ["omp", "session", "lease", "--json", "--", id]
            .map(str::to_string)
            .to_vec();
        let done = Place::Worker(worker.to_string())
            .run(&Spec {
                argv: &argv,
                cwd: None,
                env: &[],
                timeout: STEP,
                kill_grace: KILL_GRACE,
                output_cap: 1024 * 1024,
                output: Output::Capture,
            })
            .await
            .ok()?;
        if !done.success() || done.truncated {
            return None;
        }
        crate::omp::usage::parse_lease(&done.stdout).ok()?.free(id)
    }

    /// The folder a lane's session file must stay inside: on a worker, the one its OMP wrote it
    /// in, as the hub records it.
    pub(super) fn session_root(&self, rec: &Record) -> PathBuf {
        match (&rec.worker, &rec.session_file) {
            (Some(_), Some(file)) => {
                crate::worker::remote_parent(Path::new(file)).unwrap_or_default()
            }
            _ => self
                .env
                .state_dir
                .join("sessions")
                .join("lanes")
                .join(&rec.key),
        }
    }

    /// Reads proof in the work session's actual place and directory.
    pub(super) async fn read_checks(&self, rec: &Record) -> Vec<Outcome> {
        let place = rec.place();
        let workspace =
            rec.empty_workspace
                .as_ref()
                .map(|token| crate::worker::WorkspaceIdentity {
                    key: rec.key.clone(),
                    token: token.clone(),
                });
        super::checks::run_all(&rec.checks, &place, Path::new(&rec.cwd), workspace.as_ref()).await
    }

    /// Brings back every lane a dropped worker connection lost, once its worker answers again
    /// (design 2.4, Option B): through the same restart as after a hub restart, on the exact
    /// session file. A delivery the drop left unconfirmed is then found in that file or ends in
    /// doubt; it is never resent (DESIGN 9.3).
    pub(super) async fn reattach(self: &Arc<Self>) {
        if self
            .starts
            .stopping
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        // Only an open lane is brought back (`rec.open()` below).
        let Ok(rows) = self.env.store.read(|r| r.lanes(true)).await else {
            return;
        };
        for row in rows {
            let Ok(rec) = serde_json::from_str::<Record>(&row.record) else {
                continue;
            };
            let Some(worker) = rec.worker.clone() else {
                continue;
            };
            if rec.lost.is_none()
                || !rec.open()
                || rec.intent.is_some()
                || rec.state == State::Starting
                || rec.session_id.is_none()
                || self.session(&rec.key).is_some()
                || rec.start_note.as_deref() == Some("start failed; work retained")
                || self.worker_up(&worker).await.is_err()
            {
                continue;
            }
            self.recover_one(&rec.key).await;
            let back = self.session(&rec.key).is_some_and(|s| s.alive());
            if let Some(session) = self.session(&rec.key).filter(|_| back) {
                self.flush_inbox(&rec.key, &session, false).await;
                self.worker_note(&rec, &worker, true).await;
            }
        }
        self.prune_attempts().await;
    }

    /// One line in the lane's thread, in the owner's language, when its worker drops (`back` false)
    /// or when the lane resumed after it (design 3, "실패할 때").
    pub(super) async fn worker_note(&self, rec: &Record, worker: &str, back: bool) {
        let Some(thread) = rec
            .thread
            .as_deref()
            .and_then(|t| t.strip_prefix("discord:"))
        else {
            return;
        };
        let korean = self.cfg().hub.language == crate::config::Language::Korean;
        let text = match (back, korean) {
            (false, true) => format!("작업 PC {worker} 연결이 끊겼어요. 다시 연결되면 이어서 해요"),
            (false, false) => {
                format!(
                    "Work PC {worker} disconnected. The work session continues once it reconnects."
                )
            }
            (true, true) => "다시 연결돼서 이어서 해요".to_string(),
            (true, false) => "Reconnected; the work session continues.".to_string(),
        };
        let seed = format!(
            "worker-{}:{}:{}",
            if back { "back" } else { "drop" },
            rec.key,
            crate::sys::now_ms()
        );
        if let super::Posted::Rejected(why) | super::Posted::Uncertain(why) =
            self.env.threads.post(thread, &text, &seed, &[]).await
        {
            self.alert_home(&rec.key, "worker note not posted", &why, false)
                .await;
        }
    }
}

/// Whether `path` exists on the worker, and its resolved path.
async fn stat(link: &Link, path: &Path) -> Result<(bool, Option<String>), String> {
    let answer: Value = link
        .call(
            crate::worker::method::STAT,
            json!({ "path": path.display().to_string() }),
            Duration::from_secs(10),
        )
        .await?;
    Ok((
        answer.get("exists").and_then(Value::as_bool) == Some(true),
        answer
            .get("real")
            .and_then(Value::as_str)
            .map(str::to_string),
    ))
}

/// `linux` → `Linux`, `macos` → `macOS`.
fn capital(os: &str) -> String {
    match os {
        "macos" => "macOS".into(),
        other => {
            let mut chars = other.chars();
            chars.next().map_or_else(String::new, |c| {
                c.to_uppercase().chain(chars).collect::<String>()
            })
        }
    }
}
