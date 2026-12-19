//! The hub-owned Superkit installation and launch policy. A session gets one fixed revision.

mod package;
mod release;

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::sync::watch;

use crate::config::Language;
use crate::jobs::Jobs;
use crate::log;
use crate::store::Store;
use crate::store::lead::{LeadDone, LeadWrite, SuperkitSource};

use super::tools::Role;

pub(crate) use package::Package;
pub(crate) use release::prepare_worker;

const CHECK_EVERY: Duration = Duration::from_mins(10);
const RETRY_WHEN_OFF: Duration = Duration::from_secs(5);
/// A missing proof may delay a local launch only briefly.
const LOCAL_PROBE_LIMIT: Duration = Duration::from_secs(3);
/// Local verification plus two 1 s exit waits and 2 s to drain the command's pipes.
/// If cleanup finishes early, a failed probe may use the remainder to observe activation.
pub(crate) const LOCAL_PREPARE_LIMIT: Duration =
    LOCAL_PROBE_LIMIT.saturating_add(Duration::from_secs(4));
/// Workers can also need to download the pinned release.
pub(crate) const WORKER_PREPARE_LIMIT: Duration = Duration::from_secs(20);

/// From completed asset download through verification, final tag recheck and activation.
#[derive(Clone)]
pub(crate) struct Activation(watch::Sender<bool>);

impl Default for Activation {
    fn default() -> Self {
        Self(watch::Sender::new(false))
    }
}

impl Activation {
    fn verifying(&self) {
        self.0.send_replace(true);
    }

    fn finished(&self) {
        self.0.send_if_modified(std::mem::take);
    }
}

pub(crate) async fn enabled(store: &Store) -> Result<bool, String> {
    store
        .read(|r| r.meta("superkit.enabled"))
        .await
        .map(|value| value.as_deref() == Some("on"))
        .map_err(|e| e.to_string())
}

pub(crate) async fn set(
    store: &Store,
    on: bool,
    source: SuperkitSource,
    sent_ms: i64,
    cited: bool,
    language: Language,
) -> Result<String, String> {
    let done = store
        .lead(LeadWrite::Superkit {
            source,
            sent_ms,
            enabled: on,
            cited,
        })
        .await
        .map_err(|e| e.to_string())?;
    match done {
        LeadDone::Done => Ok(setting_reply(language, on).into()),
        LeadDone::Refused(why) => Err(why),
        LeadDone::Count(_) => Err("the store did not confirm the Superkit setting".into()),
    }
}

pub(crate) fn setting_reply(language: Language, on: bool) -> &'static str {
    match (language, on) {
        (Language::English, true) => {
            "Managed Superkit is on. New or restarted sessions load it once it is installed. Running sessions are unchanged."
        }
        (Language::English, false) => {
            "Managed Superkit is off for new or restarted sessions. Running sessions and extensions you installed separately are unchanged."
        }
        (Language::Korean, true) => {
            "관리형 Superkit을 켰습니다. 설치가 끝나면 새로 시작하거나 다시 여는 세션에서 사용합니다. 실행 중인 세션은 그대로 둡니다."
        }
        (Language::Korean, false) => {
            "관리형 Superkit을 껐습니다. 새로 시작하거나 다시 여는 세션에 적용됩니다. 실행 중인 세션과 별도로 설치한 확장은 그대로 둡니다."
        }
    }
}

/// Look-only sessions retain their existing hosted policy without adding a workflow extension.
pub(crate) async fn selected(store: &Store, state: &Path, role: Role) -> Option<Package> {
    if role == Role::LookOnly {
        return None;
    }
    match enabled(store).await.and_then(|on| {
        if on {
            package::active(&state.join("superkit"))
        } else {
            Ok(None)
        }
    }) {
        Ok(active) => active.map(|(_, package)| package),
        Err(e) => {
            log::warn("managed Superkit unavailable for session", &[("error", &e)]);
            None
        }
    }
}

/// A cached revision must also load on the OMP executable a local session will use.
pub(crate) async fn selected_for_omp(
    store: &Store,
    state: &Path,
    role: Role,
    omp: &Path,
    activation: &Activation,
    cancel: &mut watch::Receiver<bool>,
) -> Result<Option<Package>, crate::host::StartError> {
    use tokio::time::{Instant, timeout_at};

    use crate::host::{
        StartError,
        startup::{Cleanup, StartupOutcome, StartupStage, cancelled},
    };

    let cancelled_start = || StartError::Startup {
        stage: StartupStage::Spawn,
        outcome: StartupOutcome::Cancelled,
        cleanup: Cleanup::NotSpawned,
        detail: "startup cancelled before spawn".into(),
    };
    let began = Instant::now();
    let probe_deadline = began + LOCAL_PROBE_LIMIT;
    let mut activation = activation.0.subscribe();
    let selection = async {
        timeout_at(probe_deadline, selected(store, state, role))
            .await
            .inspect_err(|_| {
                log::warn(
                    "starting OMP without managed Superkit",
                    &[("error", &"cache selection timed out")],
                );
            })
            .ok()
            .flatten()
    };
    let package = tokio::select! {
        biased;
        () = cancelled(cancel) => return Err(cancelled_start()),
        package = selection => package,
    };
    let package = if let Some(package) = package {
        let root = state.join("superkit");
        let proof = {
            let (stop, probe_cancel) = watch::channel(false);
            let probe = package::prove_cached(
                &root,
                &package,
                omp,
                None,
                Some(package::SessionProbe {
                    deadline: probe_deadline,
                    cancel: probe_cancel,
                }),
            );
            tokio::pin!(probe);
            tokio::select! {
                biased;
                () = cancelled(cancel) => {
                    stop.send_replace(true);
                    // Do not drop the probe while it still owns a subprocess.
                    let _ = probe.await;
                    return Err(cancelled_start());
                }
                proof = &mut probe => proof,
            }
        };
        match proof {
            Ok(()) => Some(package),
            Err(error) => {
                let wait = timeout_at(
                    began + LOCAL_PREPARE_LIMIT,
                    replacement(store, state, role, omp, &package, &mut activation),
                );
                let updated = tokio::select! {
                    biased;
                    () = cancelled(cancel) => return Err(cancelled_start()),
                    result = wait => result.ok().flatten(),
                };
                if updated.is_some() {
                    return Ok(updated);
                }
                log::warn(
                    "starting OMP without managed Superkit",
                    &[("error", &error)],
                );
                None
            }
        }
    } else {
        None
    };
    Ok(package)
}

/// The old probe has already cleaned up. Use only the time left in its launch budget, and
/// only accept a replacement already proven for this executable. Do not start a second probe.
async fn replacement(
    store: &Store,
    state: &Path,
    role: Role,
    omp: &Path,
    old: &Package,
    activation: &mut watch::Receiver<bool>,
) -> Option<Package> {
    if !*activation.borrow() && !activation.has_changed().unwrap_or(false) {
        return None;
    }
    activation.wait_for(|verifying| !verifying).await.ok()?;
    let package = selected(store, state, role).await?;
    if package.id == old.id {
        return None;
    }
    match package::has_receipt(&state.join("superkit"), &package, omp) {
        Ok(true) => Some(package),
        Ok(false) => None,
        Err(error) => {
            log::warn(
                "managed Superkit unavailable for session",
                &[("error", &error)],
            );
            None
        }
    }
}

/// A supervised gateway task, independent of the Cataly binary's own release check.
pub(crate) async fn run(
    jobs: Jobs,
    state: PathBuf,
    activation: Activation,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    // A supervised restart must not inherit an interrupted verification.
    activation.finished();
    let root = state.join("superkit");
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        let selected = update_omp(&jobs.ctx().store, &jobs.ctx().config()).await?;
        let delay = if let Some(omp) = selected {
            let update = Box::pin(release::update(&root, &omp, &activation));
            let result = tokio::select! {
                result = update => Some(result),
                _ = stop.changed() => None,
            };
            activation.finished();
            let Some(result) = result else { return Ok(()) };
            match result {
                Ok(Some(tag)) => log::info("managed Superkit installed", &[("version", &tag)]),
                Ok(None) => {}
                Err(error) => log::warn("managed Superkit update failed", &[("error", &error)]),
            }
            CHECK_EVERY
        } else {
            RETRY_WHEN_OFF
        };
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            _ = stop.changed() => return Ok(()),
        }
    }
}

/// Resolve a runtime for the release check only after the owner has opted in.
pub(crate) async fn update_omp(
    store: &Store,
    settings: &crate::config::Config,
) -> Result<Option<PathBuf>, String> {
    if settings.sessions.superkit_auto_update && enabled(store).await? {
        Ok(super::resolve(&settings.omp.path))
    } else {
        Ok(None)
    }
}
