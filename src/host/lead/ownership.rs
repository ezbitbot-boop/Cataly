//! Pre-bind process ownership. An absent or incomplete journal is unknown, never proof of exit. A
//! start on a worker is reconciled by its attempt token there; a disconnect alone proves nothing.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::host::startup::Cleanup;
use crate::sys::fs;
use crate::worker::attempt::{AttemptState, Reaped, birth};

/// How long a process Tern closed has to exit before its cleanup stays unconfirmed.
const CLOSED_EXIT: Duration = Duration::from_secs(5);
/// How often an expected exit is checked.
const EXIT_POLL: Duration = Duration::from_millis(50);

#[derive(Debug, Deserialize, Serialize)]
struct Evidence {
    pid: Option<u32>,
    birth: Option<String>,
    reaped: bool,
    #[serde(default)]
    created_ms: i64,
    #[serde(default)]
    session: Option<String>,
    #[serde(default)]
    worker: Option<String>,
    #[serde(default)]
    terminal: Option<Terminal>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Terminal {
    program: PathBuf,
    block: String,
}

#[path = "ownership_prune.rs"]
mod retention;
pub(crate) use retention::prune;

/// The journals of the attempts this hub process still owns: prepared and not yet dropped. Such an
/// attempt is not settled even while the store does not reference it yet (a fresh lead is bound
/// only after its hello), so retention leaves its journal alone: reconciling a Tern start before
/// its hello would close the block it is starting.
static LIVE: std::sync::Mutex<BTreeSet<PathBuf>> = std::sync::Mutex::new(BTreeSet::new());

/// Whether this hub process still owns the attempt journaled at `path`.
fn owned_here(path: &Path) -> bool {
    LIVE.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(path)
}

#[derive(Debug)]
pub(crate) struct Ownership {
    path: PathBuf,
    evidence: std::sync::Mutex<Evidence>,
    /// This owner registered its journal in [`LIVE`] and unregisters it when it drops.
    live: bool,
}

impl Drop for Ownership {
    fn drop(&mut self) {
        if self.live {
            LIVE.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.path);
        }
    }
}

impl Ownership {
    pub(crate) fn prepare(state: &Path, handle: &str) -> Result<Self, String> {
        let dir = state.join("startup");
        fs::ensure_private_dir(&dir).map_err(|e| e.to_string())?;
        let evidence = Evidence {
            pid: None,
            birth: None,
            reaped: false,
            created_ms: crate::sys::now_ms(),
            session: None,
            worker: None,
            terminal: None,
        };
        let bytes = serde_json::to_vec(&evidence).map_err(|e| e.to_string())?;
        let path = dir.join(format!("{handle}.json"));
        // Registered before the journal exists, so retention never finds it unowned; a failed
        // create drops the owner, which unregisters it.
        let live = LIVE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(path.clone());
        let owner = Self {
            path,
            evidence: std::sync::Mutex::new(evidence),
            live,
        };
        fs::create_atomic(&owner.path, &bytes).map_err(|e| e.to_string())?;
        Ok(owner)
    }

    pub(crate) async fn spawned(&self, pid: Option<u32>) -> Result<(), String> {
        let birth = match pid {
            Some(pid) => birth(pid).await?,
            None => None,
        };
        let mut evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evidence.pid = pid;
        evidence.birth = birth;
        self.save(&evidence)
    }

    #[cfg(windows)]
    pub(crate) fn born(&self) -> Option<(u32, String)> {
        let evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Some((evidence.pid?, evidence.birth.clone()?))
    }

    pub(crate) fn identify(
        &self,
        session: Option<&str>,
        worker: Option<&str>,
    ) -> Result<(), String> {
        let mut evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evidence.session = session.map(str::to_string);
        evidence.worker = worker.map(str::to_string);
        self.save(&evidence)
    }

    pub(crate) fn terminal(&self, program: &Path, block: &str) -> Result<(), String> {
        let mut evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evidence.terminal = Some(Terminal {
            program: program.to_path_buf(),
            block: block.into(),
        });
        self.save(&evidence)
    }

    pub(crate) fn cleanup(&self) -> Cleanup {
        if self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reaped
        {
            Cleanup::LocalReaped
        } else {
            Cleanup::Unknown
        }
    }

    pub(crate) async fn exited(&self) -> Result<Cleanup, String> {
        let (pid, saved, reaped) = {
            let evidence = self
                .evidence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (evidence.pid, evidence.birth.clone(), evidence.reaped)
        };
        process_exit(pid, saved.as_deref(), reaped).await
    }

    /// The recorded process's exit, polled for at most `wait`; at once without its identity.
    async fn exit_within(&self, wait: Duration) -> Result<Cleanup, String> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let proof = self.exited().await?;
            if proof.confirmed() || !self.identified() || tokio::time::Instant::now() >= deadline {
                return Ok(proof);
            }
            tokio::time::sleep(EXIT_POLL).await;
        }
    }

    /// The process and its birth identity are recorded, so its exit can be proven.
    fn identified(&self) -> bool {
        let evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evidence.pid.is_some() && evidence.birth.is_some()
    }

    /// Proves the terminal session's OMP gone: its own exit within `grace` (it was asked to shut
    /// down, or did), else Tern's close of its block and then the process's exit. Tern's close
    /// only asks the block to end, so a recorded process still running after it stays unconfirmed:
    /// a stop must not answer while OMP still holds the session it shut down. Tern's answer that
    /// it has no such block counts as the close: the block already ended. A block that never named
    /// its process has only the close as evidence.
    pub(crate) async fn close_terminal(&self, grace: Duration) -> Result<Cleanup, String> {
        let proof = self.exit_within(grace).await?;
        if proof.confirmed() {
            self.finished(proof)?;
            return Ok(proof);
        }
        let terminal = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .terminal
            .clone();
        let Some(terminal) = terminal else {
            return Ok(Cleanup::Unknown);
        };
        let argv = [
            terminal.program.display().to_string(),
            "close".into(),
            terminal.block.clone(),
        ];
        let result = crate::sys::command::run(&crate::sys::command::Spec {
            argv: &argv,
            cwd: None,
            env: &[],
            timeout: Duration::from_secs(10),
            kill_grace: crate::sys::command::KILL_GRACE,
            output_cap: 64 * 1024,
            output: crate::sys::command::Output::Capture,
        })
        .await
        .map_err(|e| e.to_string())?;
        // Tern 0.9.36: `tern close: no block is called `ID`` and exit 1.
        let absent = format!("no block is called `{}`", terminal.block);
        if !result.success() && !String::from_utf8_lossy(&result.stderr).contains(&absent) {
            return Ok(Cleanup::Unknown);
        }
        let proof = if self.identified() {
            self.exit_within(CLOSED_EXIT).await?
        } else {
            Cleanup::LocalReaped
        };
        if proof.confirmed() {
            self.finished(proof)?;
        }
        Ok(proof)
    }

    pub(crate) fn finished(&self, cleanup: Cleanup) -> Result<(), String> {
        let mut evidence = self
            .evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evidence.reaped = cleanup.confirmed();
        self.save(&evidence)
    }

    fn save(&self, evidence: &Evidence) -> Result<(), String> {
        let bytes = serde_json::to_vec(evidence).map_err(|e| e.to_string())?;
        fs::write_atomic(&self.path, &bytes).map_err(|e| e.to_string())
    }
}

pub(crate) fn recorded(state: &Path, handle: &str) -> Result<bool, String> {
    fs::read_private(&state.join("startup").join(format!("{handle}.json")), 4096)
        .map(|record| record.is_some())
        .map_err(|e| e.to_string())
}

/// How many attempts on `worker` the hub still holds: journals with no proof of their end. Each is
/// running or unknown until the worker answers for its token, so the worker is not idle.
pub(crate) fn held_on(state: &Path, worker: &str) -> Result<usize, String> {
    let entries = match std::fs::read_dir(state.join("startup")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.to_string()),
    };
    let mut held = 0;
    for entry in entries {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let Some(bytes) = fs::read_private(&path, 4096).map_err(|e| e.to_string())? else {
            continue;
        };
        let evidence: Evidence =
            serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        held += usize::from(!evidence.reaped && evidence.worker.as_deref() == Some(worker));
    }
    Ok(held)
}

fn read_journal(state: &Path, handle: &str) -> Result<Option<(PathBuf, Evidence)>, String> {
    let path = state.join("startup").join(format!("{handle}.json"));
    let Some(bytes) = fs::read_private(&path, 4096).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let evidence = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    Ok(Some((path, evidence)))
}

/// The worker and its one-use attempt token identify the writer. The journal's startup session
/// does not: a fresh start has none and a continuing conversation can switch sessions.
pub(crate) fn record_worker_exit(
    state: &Path,
    handle: &str,
    worker: &str,
    cleanup: Cleanup,
) -> Result<(), String> {
    if !crate::worker::attempt::token_ok(handle)
        || !matches!(cleanup, Cleanup::WorkerReaped | Cleanup::NotSpawned)
    {
        return Err(format!("invalid exit proof for {handle} on {worker}"));
    }
    let Some((path, evidence)) = read_journal(state, handle)? else {
        // No journal to release. Never synthesize ownership from a lane record.
        return Ok(());
    };
    if evidence.worker.as_deref() != Some(worker) {
        return Err(format!("attempt {handle} does not belong to {worker}"));
    }
    if evidence.reaped {
        return Ok(());
    }
    Ownership {
        path,
        evidence: std::sync::Mutex::new(evidence),
        live: false,
    }
    .finished(cleanup)
}

/// Reconciles attempt `handle` from its journal here. A Tern block whose process identity was never
/// recorded (the hub stopped before the bridge hello) has only a confirmed close of the recorded
/// block, or Tern's answer that it has no such block, as evidence, as at a failed start; without it
/// the attempt would stay held for good.
pub(crate) async fn reconcile(state: &Path, handle: &str) -> Result<Cleanup, String> {
    let Some((path, evidence)) = read_journal(state, handle)? else {
        return Ok(Cleanup::Unknown);
    };
    if !evidence.reaped && evidence.birth.is_none() && evidence.terminal.is_some() {
        let owner = Ownership {
            path,
            evidence: std::sync::Mutex::new(evidence),
            live: false,
        };
        return owner.close_terminal(Duration::ZERO).await;
    }
    process_exit(evidence.pid, evidence.birth.as_deref(), evidence.reaped).await
}

async fn process_exit(
    pid: Option<u32>,
    saved: Option<&str>,
    reaped: bool,
) -> Result<Cleanup, String> {
    if reaped {
        return Ok(Cleanup::LocalReaped);
    }
    match (pid, saved) {
        (Some(pid), Some(saved)) => match birth(pid).await? {
            None => Ok(Cleanup::LocalReaped),
            Some(current) if current != saved => Ok(Cleanup::LocalReaped),
            Some(_) => Ok(Cleanup::Unknown),
        },
        _ => Ok(Cleanup::Unknown),
    }
}

/// Reconciles attempt `handle`: from its journal here when `worker` is `None`, else by asking the
/// worker for its token after a reconnect. Only proof of exit is confirmed. A process of the attempt
/// that still runs is reported in the error, never killed or adopted; unknown ownership is an error
/// too, and both hold.
pub(crate) async fn reconcile_attempt(
    state: &Path,
    handle: &str,
    worker: Option<&str>,
) -> Result<Cleanup, String> {
    let Some(worker) = worker else {
        return reconcile(state, handle).await;
    };
    match crate::worker::link::reconcile(worker, handle).await {
        AttemptState::Running { pid } => Err(format!(
            "attempt {handle} still runs on {worker} as process {pid}; it is reported, never killed \
             or adopted"
        )),
        AttemptState::Unknown { reason } => Err(format!(
            "ownership of attempt {handle} on {worker} is unknown: {reason}"
        )),
        reaped @ AttemptState::Reaped { .. } => Ok(worker_cleanup(&reaped)),
    }
}

/// The cleanup a worker's state for an attempt proves: an exit acknowledgement or an `attempts`
/// answer. Only a reap on the worker confirms; running and unknown do not.
pub(crate) fn worker_cleanup(state: &AttemptState) -> Cleanup {
    match state {
        AttemptState::Reaped {
            exit: Reaped::NotSpawned,
            ..
        } => Cleanup::NotSpawned,
        AttemptState::Reaped { .. } => Cleanup::WorkerReaped,
        AttemptState::Running { .. } | AttemptState::Unknown { .. } => Cleanup::Unknown,
    }
}

#[cfg(test)]
#[path = "ownership_tests.rs"]
mod tests;
