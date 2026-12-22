//! The release notice (IR-21, IR-22; req. 36-39; owner decision 12): once a day the hub reads
//! GitHub's latest stable release and tells the owner, once per version, when it is newer than this
//! binary. Without `[update] auto` it never downloads, installs or restarts anything; `cataly
//! update` does that when the owner runs it or asks the lead, whose `update.install` starts it
//! (`hub::updater`).
//! With `[update] auto` on, each check that finds such a release starts that same update and the
//! notice says so. A busy lane defers the attempt to the next check. A rollback or a failed
//! switch leaves that version for manual installation only. With the check off
//! no request is made. The notice, and the message after the hub first runs an updated or rolled
//! back version, go to `[update] destinations`, else to the owner's home room through the normal
//! outgoing path; they are never work for the lead.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::Jobs;
use super::event::{self, Emit, EventKind, Severity, Template};
use super::memory::Memory;
use crate::config::{Config, Language};
use crate::log;
use crate::proto::{LeadStart, Resumed};
use crate::store::{Apply, NewEvent};
use crate::sys::install::Layout;
use crate::sys::now_ms;
use crate::sys::release::{self, Release, Version};

/// The memory this task keeps (survives a restart, IR req. 39).
const JOB: &str = "update";
const SUBJECT: &str = "release";
const LAST_CHECK: &str = "last_check_ms";
/// The memory subject holding the version of the hub's last run.
const HUB: &str = "hub";
/// One check per day; the next is due a day after the attempt, whatever its result (IR req. 36).
const EVERY_MS: i64 = 24 * 60 * 60 * 1000;
/// How often the task looks at the config and the clock while it waits.
const LOOK: Duration = Duration::from_secs(30);

/// The sessions the hub brought back at start; `None` while it is still bringing them back. A
/// lead still recovering is said as such, never as final.
pub(crate) type ResumedView = Arc<dyn Fn() -> Option<Resumed> + Send + Sync>;
/// Starts `cataly update` for this release version (`hub::updater::auto`); an error says why not.
pub(crate) type AutoStart = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;
/// The start of the update log's first line for an update `[update] auto` started; the version
/// follows.
pub(crate) const AUTO_HEAD: &str = "update started by [update] auto for ";

/// How long the message after an update waits for the sessions to come back.
const RESUME_WAIT: Duration = Duration::from_mins(1);
/// How long the final result may still take after that: one whole recovery episode with its last
/// attempt and cleanup, and a margin.
const FINAL_WAIT: Duration = Duration::from_secs(
    crate::host::startup::EPISODE_BUDGET.as_secs()
        + crate::host::startup::STARTUP_BUDGET.as_secs()
        + crate::host::startup::STARTUP_CLEANUP_BUDGET.as_secs()
        + 30,
);
/// The episode target prefix of a lane.
const LANE_TARGET: &str = "lane:";

/// Runs until the hub stops. `layout` is the program folder holding the silenced version and the
/// install records. First, once per version change, the owner hears that the hub now runs a newer
/// (or, after a rollback, an older) version than its previous run, and which sessions it resumed.
/// Sessions still recovering after a minute are said to be recovering, never as final, and the
/// second message reports the result or the last known state when the final wait runs out.
pub(crate) async fn run(
    jobs: Jobs,
    layout: Option<Layout>,
    resumed: ResumedView,
    auto: AutoStart,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    let started = Instant::now();
    // Keep the old log open: a new owner request replaces it atomically and reports its own
    // outcome. The old updater may still append its final result after this hub starts.
    let mut outcome_log = previous_log(&jobs.ctx().update_log);
    let mut memory = load(&jobs).await?;
    // Only this task records release attempts. Keep just its deadline between polls, not
    // the notice memory: post_outcome can change that even with release checks disabled.
    let mut next = next_check(&memory);
    let mut watched = BTreeSet::new();
    let mut pending = None;
    let mut initial = None;
    if let Some(previous) = changed(&mut memory, layout.as_ref()) {
        // Unsaved when the hub stops meanwhile, so the next start says it.
        let Some(sessions) = settle(&jobs, &resumed, &mut watched, RESUME_WAIT, &mut stop).await
        else {
            return Ok(());
        };
        let config = Arc::clone(&jobs.ctx().config.borrow());
        let text = sessions_text(config.hub.language, sessions.as_ref(), false);
        initial = updated(&previous, &text, &config);
        if !sessions.as_ref().is_some_and(Resumed::settled) {
            pending = Some(previous);
        }
    }
    save_notice(&jobs, memory, initial).await?;
    if pending.is_some() {
        let Some(sessions) = settle(&jobs, &resumed, &mut watched, FINAL_WAIT, &mut stop).await
        else {
            return Ok(());
        };
        let config = Arc::clone(&jobs.ctx().config.borrow());
        let text = sessions_text(config.hub.language, sessions.as_ref(), true);
        jobs.ctx()
            .stream
            .append(vec![final_result(&text, &config)])
            .await
            .map_err(|e| e.to_string())?;
    }
    let silenced_file = layout.map(|l| l.silenced());
    let mut seen_bytes = None;
    loop {
        // This handle is append-only. A new attempt replaces the path, not the open file.
        if let Some(file) = &outcome_log {
            let bytes = file.metadata().ok().map(|m| m.len());
            if bytes.is_none() || bytes != seen_bytes {
                post_outcome(&jobs, &mut outcome_log).await?;
                seen_bytes = bytes;
            }
        }
        let config = Arc::clone(&jobs.ctx().config.borrow());
        let wait = check_wait(&config, started.elapsed(), next, now_ms());
        if !wait.is_zero() {
            drop(config);
            tokio::select! {
                () = tokio::time::sleep(wait) => continue,
                _ = stop.changed() => return Ok(()),
            }
        }
        let mut memory = load(&jobs).await?;
        let attempted = now_ms();
        // Recheck the durable deadline before the request, including after a clock step.
        next = next_check(&memory);
        if attempted < next {
            continue;
        }
        memory.transition(SUBJECT, LAST_CHECK, &attempted.to_string());
        let api = config.update.api()?;
        drop(config);
        let fetched = tokio::select! {
            r = release::fetch_release(&api, None) => r,
            _ = stop.changed() => return Ok(()),
        };
        // A reload can revoke consent or change the source during the HTTP request.
        let config = jobs.ctx().config();
        if !config.update.check || config.update.api()? != api {
            continue;
        }
        next = attempted.saturating_add(EVERY_MS);
        let latest = match fetched {
            Ok(Some(latest)) if !manual_only(&memory, &latest.version) => latest,
            other => {
                if let Err(e) = other {
                    log::warn("release check failed", &[("error", &e)]);
                }
                save_notice(&jobs, memory, None).await?;
                continue;
            }
        };
        let silenced = silenced(silenced_file.as_ref());
        let event = notice(&mut memory, &latest, silenced.as_ref(), &config);
        save_notice(&jobs, memory, event).await?;
        if let Some(version) = install(&latest, silenced.as_ref(), &config) {
            start_auto(&jobs, &config, &stop, &auto, &version).await;
        }
    }
}

async fn start_auto(
    jobs: &Jobs,
    checked: &Config,
    stop: &watch::Receiver<bool>,
    auto: &AutoStart,
    version: &str,
) {
    // Keep the permission through the synchronous start, not across any await.
    let start = {
        let applied = jobs.ctx().config.borrow();
        if *stop.borrow()
            || !applied.update.check
            || !applied.update.auto
            || applied.update.api_base != checked.update.api_base
        {
            return;
        }
        auto(version)
    };
    if let Err(e) = start {
        report_auto(jobs, version, &e).await;
    }
}

/// Refusal to start and failure before stopping the hub use the same route as the notice.
pub(crate) async fn report_auto(jobs: &Jobs, latest: &str, result: &str) {
    let config = jobs.ctx().config();
    let kind = EventKind::UpdateAuto;
    let emit = Emit::new(kind, Severity::Warning, false, "hub")
        .with("latest", latest)
        .with("result", result);
    let event = post(emit, &kind.owner_wording(config.hub.language), &config);
    if let Err(e) = jobs.ctx().stream.append(vec![event]).await {
        log::warn("automatic update result not recorded", &[("error", &e)]);
    }
}

fn next_check(memory: &Memory) -> i64 {
    memory
        .get(SUBJECT, LAST_CHECK)
        .and_then(|v| v.parse::<i64>().ok())
        .map_or(i64::MIN, |last| last.saturating_add(EVERY_MS))
}

fn check_wait(config: &Config, elapsed: Duration, next: i64, now: i64) -> Duration {
    if !config.update.check {
        return LOOK;
    }
    let start = config.update.first_after.saturating_sub(elapsed);
    let day = Duration::from_millis(u64::try_from(next.saturating_sub(now)).unwrap_or(0));
    start.max(day).min(LOOK)
}

/// Only a checked log can supply an owner notice or disable retries of an automatic update.
fn previous_log(path: &std::path::Path) -> Option<std::fs::File> {
    match crate::sys::fs::private_reader(path) {
        Ok(opened) => opened.map(|(file, _)| file),
        Err(e) => {
            log::warn("previous update log not read", &[("error", &e)]);
            None
        }
    }
}

/// Send the old updater's failure through the existing post-update route and notice memory.
async fn post_outcome(jobs: &Jobs, log: &mut Option<std::fs::File>) -> Result<(), String> {
    let Some((emit, key)) = log.as_mut().and_then(stopped_outcome) else {
        return Ok(());
    };
    let mut memory = load(jobs).await?;
    // A failed switch has already interrupted the sessions. Do not repeat it every day.
    if emit.kind == EventKind::UpdateAuto
        && let Some((_, version)) = emit.values.iter().find(|(name, _)| *name == "latest")
    {
        memory.transition(version, "manual_only", "yes");
    }
    let notice = memory.transition(HUB, "outcome", &key).then(|| {
        let config = jobs.ctx().config();
        let kind = emit.kind;
        post(emit, &kind.owner_wording(config.hub.language), &config)
    });
    save_notice(jobs, memory, notice).await?;
    *log = None;
    Ok(())
}

/// A switch-back or attention outcome from the previous hub's owner-requested or `[update] auto`
/// update, as the event to post and its memory key. Read only
/// the header and a bounded tail, never a package manager's entire download log. These are the
/// existing CLI outcome prefixes (`cli::install::Say`), in either language; a partial last line
/// is not an outcome yet. The normal release-task tick also catches a result appended after start.
fn stopped_outcome(file: &mut std::fs::File) -> Option<(Emit, String)> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    file.seek(SeekFrom::Start(0)).ok()?;
    let mut head = [0; 1024];
    let count = file.read(&mut head).ok()?;
    let head = String::from_utf8_lossy(head.get(..count)?);
    let (owner, started) = match head.strip_prefix("update started on the owner's message ") {
        Some(rest) => (true, rest),
        None => (false, head.strip_prefix(AUTO_HEAD)?),
    };
    let (message, _) = started.split_once(": ")?;
    let len = file.metadata().ok()?.len();
    file.seek(SeekFrom::Start(len.saturating_sub(64 * 1024)))
        .ok()?;
    let mut tail = Vec::new();
    file.take(64 * 1024).read_to_end(&mut tail).ok()?;
    let tail = String::from_utf8_lossy(&tail);
    let (_, result) = tail.strip_suffix('\n')?.rsplit_once("\ncataly: ")?;
    let (outcome, _) = result.split_once(": ")?;
    matches!(
        outcome,
        "switched back" | "needs attention" | "되돌림" | "확인 필요"
    )
    .then(|| {
        let emit = if owner {
            Emit::new(EventKind::OwnerOp, Severity::Warning, false, "hub")
                .with("op", "update.install")
                .with("message", message)
        } else {
            Emit::new(EventKind::UpdateAuto, Severity::Warning, false, "hub")
                .with("latest", message)
        };
        (emit.with("result", result), format!("{message}\n{result}"))
    })
}

async fn load(jobs: &Jobs) -> Result<Memory, String> {
    let rows = jobs
        .ctx()
        .store
        .read(|r| r.memory(JOB, false))
        .await
        .map_err(|e| e.to_string())?;
    Ok(Memory::new(JOB, false, rows))
}

/// Persist the once-only decision with its notice, before waking the router.
async fn save_notice(jobs: &Jobs, memory: Memory, notice: Option<NewEvent>) -> Result<(), String> {
    let memory = memory.into_writes();
    if memory.is_empty() && notice.is_none() {
        return Ok(());
    }
    jobs.ctx()
        .stream
        .apply(Apply {
            memory,
            events: notice.into_iter().collect(),
            ..Apply::default()
        })
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

fn manual_only(memory: &Memory, version: &Version) -> bool {
    memory.get(&version.to_string(), "manual_only").is_some()
}

/// The version the owner rolled back from, if any.
fn silenced(file: Option<&PathBuf>) -> Option<Version> {
    let bytes = crate::sys::fs::read_private(file?, 64).ok()??;
    Version::parse(String::from_utf8_lossy(&bytes).trim())
}

/// The previous run's version when this run's differs: an update or a rollback, once per change,
/// never on an ordinary restart. The previous run's version is kept in this task's memory; before
/// any run recorded one, the install records' previous version counts when this binary is the
/// installed current one.
fn changed(memory: &mut Memory, layout: Option<&Layout>) -> Option<String> {
    let latest = release::VERSION;
    let recorded = memory.get(HUB, "version").map(str::to_string);
    memory.transition(HUB, "version", latest);
    let previous = recorded.or_else(|| {
        let l = layout.filter(|l| l.current_version().as_deref() == Some(latest))?;
        Some(crate::sys::install::role(l, "previous")?.version)
    })?;
    // Package-manager downgrades do not pass through `cataly rollback`.
    if let (Some(old), Some(current)) = (Version::parse(&previous), Version::parse(latest))
        && old > current
    {
        memory.transition(&previous, "manual_only", "yes");
    }
    (previous != latest).then_some(previous)
}

/// Detect a version change for the lead's startup wake without consuming the owner's update
/// notice. The update task still persists the version only when it sends that notice.
pub(crate) async fn version_changed(jobs: &Jobs, layout: Option<&Layout>) -> bool {
    match load(jobs).await {
        Ok(mut memory) => changed(&mut memory, layout)
            .as_deref()
            .and_then(Version::parse)
            .is_some(),
        Err(error) => {
            log::warn("previous version not read", &[("error", &error)]);
            false
        }
    }
}

/// Polls the sessions until nothing is still recovering, or `wait` passes: `None` when the hub
/// stops meanwhile, else the sessions as last seen (`None` inside while the hub has not said).
/// Lanes whose recovery episode was seen active are followed to their end.
async fn settle(
    jobs: &Jobs,
    resumed: &ResumedView,
    watched: &mut BTreeSet<String>,
    wait: Duration,
    stop: &mut watch::Receiver<bool>,
) -> Option<Option<Resumed>> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let now = sessions(jobs, resumed, watched).await;
        if now.as_ref().is_some_and(Resumed::settled) || tokio::time::Instant::now() >= deadline {
            return Some(now);
        }
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = stop.changed() => return None,
        }
    }
}

/// The hub's view of its sessions, with the lanes whose resume is recovering or ended held.
async fn sessions(
    jobs: &Jobs,
    resumed: &ResumedView,
    watched: &mut BTreeSet<String>,
) -> Option<Resumed> {
    let mut r = resumed()?;
    let episodes = match jobs
        .ctx()
        .store
        .read(crate::store::Reads::startup_episodes)
        .await
    {
        Ok(episodes) => episodes,
        Err(e) => {
            log::warn("lane recovery not read", &[("error", &e)]);
            Vec::new()
        }
    };
    let now = now_ms();
    for e in &episodes {
        let Some(key) = e.target.strip_prefix(LANE_TARGET) else {
            continue;
        };
        let active = e.state == "active" && e.deadline_ms > now;
        if active {
            watched.insert(key.to_string());
        }
        if !watched.contains(key) {
            continue;
        }
        if active {
            r.lanes_recovering.push(key.to_string());
        } else if e.state == "bound" {
            if !r.lane_names.iter().any(|n| n == key) {
                r.lane_names.push(key.to_string());
            }
        } else {
            r.lanes_held.push(key.to_string());
        }
    }
    r.lanes = r.lanes.max(r.lane_names.len());
    Some(r)
}

/// The sessions part of the version-change messages. Only the preliminary message promises
/// another report; the terminal one points the owner to status if recovery is still unresolved.
fn sessions_text(language: Language, sessions: Option<&Resumed>, terminal: bool) -> String {
    let mut text = match (sessions, language) {
        (Some(r), _) => resumed_summary(language, r),
        (None, Language::Korean) => "세션을 아직 되살리는 중입니다(대화와 작업은 보존됨).".into(),
        (None, Language::English) => {
            "The sessions are still coming back (conversations and work are kept).".into()
        }
    };
    if !sessions.is_some_and(Resumed::settled) {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(match (language, terminal) {
            (Language::Korean, false) => "최종 결과는 확정되면 따로 알려드립니다.",
            (Language::English, false) => "The final result follows when it is known.",
            (Language::Korean, true) => {
                "대기 시간 안에 복구 완료를 확인하지 못했습니다. \
                 현재 상태는 `cataly status chat` 또는 `cataly status work`에서 확인하세요."
            }
            (Language::English, true) => {
                "Recovery could not be confirmed within the wait. \
                 Check `cataly status chat` or `cataly status work` for the current status."
            }
        });
    }
    text
}

/// The message after an update or a rollback from `previous`, with the sessions text.
fn updated(previous: &str, sessions: &str, config: &Config) -> Option<NewEvent> {
    let latest = release::VERSION;
    let (old, new) = (Version::parse(previous)?, Version::parse(latest)?);
    if old == new {
        return None;
    }
    let rolled_back = new < old;
    let language = config.hub.language;
    let template = config
        .update
        .updated(language, rolled_back)
        .map_err(|e| log::warn("update message template", &[("error", &e)]))
        .ok()?;
    let kind = if rolled_back {
        EventKind::UpdateRolledBack
    } else {
        EventKind::UpdateDone
    };
    let emit = Emit::new(kind, Severity::Info, false, "hub")
        .with("previous", previous)
        .with("latest", latest)
        .with("sessions", sessions);
    Some(post(emit, &template, config))
}

/// The second message after a version change: settled sessions or their last known state.
fn final_result(sessions: &str, config: &Config) -> NewEvent {
    let kind = EventKind::UpdateSessions;
    let wording = match config.hub.language {
        Language::Korean => "{latest} 버전으로 전환한 후 세션 복구 결과: {sessions}",
        Language::English => "Session recovery after switching to {latest}: {sessions}",
    };
    let template = Template::parse(wording, kind).unwrap_or_else(|_| kind.default_wording());
    let emit = Emit::new(kind, Severity::Info, false, "hub")
        .with("latest", release::VERSION)
        .with("sessions", sessions);
    post(emit, &template, config)
}

/// The CLI's summary of the hub's resumed sessions, empty when none are known.
pub(crate) fn resumed_text(language: Language, resumed: Option<Resumed>) -> String {
    resumed.map_or_else(String::new, |r| sessions_text(language, Some(&r), false))
}

/// What the hub brought back, in the owner's language: how the lead came back (a fresh lead
/// says why, one not running says why when the hub knows) and the lanes running again by name.
/// A hub before 0.1.2 says only whether the lead runs and how many lanes do.
fn resumed_summary(language: Language, resumed: &Resumed) -> String {
    let korean = language == Language::Korean;
    let lead = match resumed.lead_start {
        None if resumed.lead && korean => Some("Cataly가 실행 중입니다.".to_string()),
        None if resumed.lead => Some("Cataly is running.".to_string()),
        None => None,
        Some(how) => {
            let lost = |ko: &str, en: &str| {
                if korean {
                    format!("Cataly는 이전 대화를 이어가지 못해 새로 시작했습니다({ko}).")
                } else {
                    format!(
                        "Cataly could not continue its earlier conversation and started fresh ({en})."
                    )
                }
            };
            Some(match (how, korean) {
                (LeadStart::Resumed, true) => "Cataly를 이어서 열었습니다.".into(),
                (LeadStart::Resumed, false) => "Resumed Cataly.".into(),
                (LeadStart::First, true) => "Cataly를 새로 시작했습니다(이전 대화 없음).".into(),
                (LeadStart::First, false) => {
                    "Started Cataly fresh (no earlier conversation).".into()
                }
                (LeadStart::Asked, true) => "Cataly를 요청대로 새로 시작했습니다.".into(),
                (LeadStart::Asked, false) => "Started Cataly fresh, as asked.".into(),
                (LeadStart::RolledOver, true) => {
                    "Cataly 대화 기록이 커져 인계 메모와 함께 새 대화로 전환했습니다.".into()
                }
                (LeadStart::RolledOver, false) => {
                    "Started a new Cataly conversation with a handoff from the previous one.".into()
                }
                (LeadStart::Gone, _) => lost("대화 기록 파일이 없음", "its transcript is gone"),
                (LeadStart::Unverified, _) => lost(
                    "대화 기록이 재개 검사를 통과하지 못함",
                    "its transcript did not pass the resume check",
                ),
                (LeadStart::Ended, _) => lost(
                    "이전 세션이 이어갈 수 없는 상태로 끝남",
                    "the earlier session ended in a state that is not resumed",
                ),
                (LeadStart::NotRunning, _) => not_running(korean, resumed),
            })
        }
    };
    let n = resumed.lanes.max(resumed.lane_names.len());
    let names = resumed.lane_names.join(", ");
    let lanes = match (n, names.is_empty(), korean) {
        (0, _, _) => None,
        (n, true, true) => Some(format!("작업 세션 {n}개를 이어서 열었습니다.")),
        (n, false, true) => Some(format!("작업 세션 {n}개를 이어서 열었습니다: {names}.")),
        (1, true, false) => Some("Resumed 1 work session.".into()),
        (1, false, false) => Some(format!("Resumed 1 work session: {names}.")),
        (n, true, false) => Some(format!("Resumed {n} work sessions.")),
        (n, false, false) => Some(format!("Resumed {n} work sessions: {names}.")),
    };
    let list = |names: &[String]| names.join(", ");
    let recovering = match (resumed.lanes_recovering.len(), korean) {
        (0, _) => None,
        (n, true) => Some(format!(
            "작업 세션 {n}개를 복구하는 중입니다(작업과 worktree는 보존됨): {}.",
            list(&resumed.lanes_recovering)
        )),
        (n, false) => Some(format!(
            "Recovering {n} work session(s), work and worktrees kept: {}.",
            list(&resumed.lanes_recovering)
        )),
    };
    let held = match (resumed.lanes_held.len(), korean) {
        (0, _) => None,
        (n, true) => Some(format!(
            "작업 세션 {n}개가 보류되었습니다(작업과 worktree는 보존됨): {}. `cataly status work`로 확인하세요.",
            list(&resumed.lanes_held)
        )),
        (n, false) => Some(format!(
            "{n} work session(s) held, work and worktrees kept: {}; see `cataly status work`.",
            list(&resumed.lanes_held)
        )),
    };
    lead.into_iter()
        .chain(lanes)
        .chain(recovering)
        .chain(held)
        .collect::<Vec<_>>()
        .join(" ")
}

/// The lead is not running: still recovering (not final), held for the owner, asleep (a normal
/// state), or why, when the hub knows.
fn not_running(korean: bool, resumed: &Resumed) -> String {
    if resumed.lead_recovering {
        return if korean {
            "Cataly는 이전 대화를 복구하는 중입니다(대화와 작업은 보존됨).".into()
        } else {
            "Cataly is still recovering its earlier conversation, which is kept with its work."
                .into()
        };
    }
    if let Some(since) = resumed.lead_asleep_ms {
        let since = super::instant_text(since);
        return if korean {
            format!("Cataly는 쉬는 중입니다({since}부터). 필요할 때 같은 대화로 깨어납니다.")
        } else {
            format!(
                "Cataly is asleep (since {since}) and wakes on the same conversation when it is needed."
            )
        };
    }
    if resumed.lead_held {
        // The raw reason stays in `chat status --json`; the owner reads what happened in plain words.
        let cause =
            crate::host::lead::notice::Cause::of(resumed.lead_reason.as_deref().unwrap_or("-"));
        let (what, todo) = cause.text(if korean {
            Language::Korean
        } else {
            Language::English
        });
        return if korean {
            format!(
                "Cataly가 보류되었습니다. {what} 대화와 작업은 보존되어 있습니다. {todo} 업데이트만으로는 보류가 풀리지 않습니다."
            )
        } else {
            format!(
                "Cataly is held. {what} Its conversation and work are kept. {todo} An update does not lift the hold by itself."
            )
        };
    }
    match (&resumed.lead_reason, korean) {
        (Some(reason), true) => format!("Cataly는 실행 중이 아닙니다: {reason}."),
        (Some(reason), false) => format!("Cataly is not running: {reason}."),
        (None, true) => "Cataly는 실행 중이 아닙니다.".into(),
        (None, false) => "Cataly is not running.".into(),
    }
}

/// This binary's version when `latest` is a newer stable release, not the silenced one.
fn newer(latest: &Release, silenced: Option<&Version>) -> Option<Version> {
    let installed = Version::parse(release::VERSION)?;
    let version = &latest.version;
    (version.stable() && *version > installed && silenced != Some(version)).then_some(installed)
}

/// With `[update] auto`, the version to install now: every check while `latest` is [`newer`], so
/// an update held by a busy lane or failed is tried again at the next check.
fn install(latest: &Release, silenced: Option<&Version>, config: &Config) -> Option<String> {
    newer(latest, silenced)
        .filter(|_| config.update.auto)
        .map(|_| latest.version.to_string())
}

/// The notice for `latest`, once per version, never for a silenced one or an older one (IR req. 37).
fn notice(
    memory: &mut Memory,
    latest: &Release,
    silenced: Option<&Version>,
    config: &Config,
) -> Option<NewEvent> {
    let installed = newer(latest, silenced)?;
    let version = &latest.version;
    let template = config
        .update
        .template(config.hub.language)
        .map_err(|e| log::warn("update notice template", &[("error", &e)]))
        .ok()?;
    if !memory.transition(SUBJECT, "announced", &version.to_string()) {
        return None;
    }
    let emit = Emit::new(
        EventKind::UpdateAvailable,
        Severity::Attention,
        false,
        "hub",
    )
    .with("current", installed)
    .with("latest", version)
    .with(
        "url",
        format!(
            "https://github.com/{}/releases/tag/{}",
            release::REPOSITORY,
            latest.tag
        ),
    );
    Some(post(emit, &template, config))
}

/// The event in `template`'s wording, to `[update] destinations`, else the owner's home room.
fn post(emit: Emit, template: &Template, config: &Config) -> NewEvent {
    event::owner_post(
        emit,
        template,
        config.update.destinations.clone(),
        config,
        now_ms(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{self, Destination, HOME_DESTINATION};
    use crate::relay::discord::ChannelRef;

    /// The first message with the sessions as the hub reported them.
    fn updated(previous: &str, resumed: Option<Resumed>, config: &Config) -> Option<NewEvent> {
        super::updated(
            previous,
            &resumed_text(config.hub.language, resumed),
            config,
        )
    }

    fn release(tag: &str) -> Release {
        Release {
            tag: tag.into(),
            version: Version::parse(tag).unwrap(),
            assets: Vec::new(),
        }
    }

    const DISCORD: &str =
        "[discord]\nowner = \"100000000000000001\"\nchannels = [\"100000000000000010\"]\n";

    #[test]
    fn announces_once_and_never_a_silenced_version() {
        let config = config::parse("").unwrap();
        let mut memory = Memory::new(JOB, false, Vec::new());
        let mut n = |t: &str, s: Option<&str>| {
            let s = s.map(|s| Version::parse(s).unwrap());
            notice(&mut memory, &release(t), s.as_ref(), &config)
        };
        assert!(n("v0.0.1", None).is_none(), "older");
        assert!(n("v99.0.0-rc.1", None).is_none(), "prerelease");
        assert!(n("v99.0.0", Some("99.0.0")).is_none(), "silenced");
        let first = n("v99.0.0", None).unwrap();
        assert!(first.destinations.is_empty(), "no relay, log only");
        assert!(n("v99.0.0", None).is_none(), "once");
        assert!(n("v99.1.0", None).is_some());
    }

    #[test]
    fn newer_release_goes_once_to_the_home_room_in_korean() {
        let config = config::parse(DISCORD).unwrap();
        let mut memory = Memory::new(JOB, false, Vec::new());
        let event = notice(&mut memory, &release("v99.0.0"), None, &config).unwrap();
        assert_eq!(event.destinations, [HOME_DESTINATION]);
        assert_eq!(
            config.destination(HOME_DESTINATION),
            Some(Destination::Discord {
                channel: ChannelRef::parse("100000000000000010").unwrap()
            })
        );
        assert_eq!(
            event.text,
            format!(
                "새로운 버전이 나왔습니다, 주인님! \"업데이트해\"라고 말씀해 주시면 바로 설치하겠습니다.\n\
                 {} -> 99.0.0 https://github.com/{}/releases/tag/v99.0.0",
                release::VERSION,
                release::REPOSITORY
            )
        );
        assert!(!event.urgent);
        assert!(notice(&mut memory, &release("v99.0.0"), None, &config).is_none());
    }

    #[test]
    fn template_language_and_destinations_override() {
        let text = format!(
            "{DISCORD}[destinations.phone]\nkind = \"command\"\nargv = [\"true\"]\n\
             [update]\ntemplate = \"new {{latest}} (was {{current}}): {{url}}\"\n\
             destinations = [\"phone\", \"log\"]\n"
        );
        let config = config::parse(&text).unwrap();
        let mut memory = Memory::new(JOB, false, Vec::new());
        let event = notice(&mut memory, &release("v99.0.0"), None, &config).unwrap();
        assert_eq!(event.destinations, ["phone"]);
        assert!(
            event
                .text
                .starts_with(&format!("new 99.0.0 (was {}): https://", release::VERSION)),
            "{}",
            event.text
        );
        let config = config::parse("[hub]\nlanguage = \"en\"\n").unwrap();
        let event = notice(&mut memory, &release("v99.2.0"), None, &config).unwrap();
        assert!(
            event.text.starts_with(
                "A new version is out, Master. Say \"update\" and I will install it.\n"
            )
        );
        for bad in [
            "[update]\ntemplate = \"{version}\"\n",
            "[hub]\nlanguage = \"fr\"\n",
            "[update]\nlanguage = \"en\"\n",
            "[update]\ndestinations = [\"nowhere\"]\n",
        ] {
            assert!(config::parse(bad).is_err(), "{bad}");
        }
    }

    /// The message after a version change: once, in the owner's language, never on a restart of
    /// the same version, naming the sessions resumed; a rollback has its own wording;
    /// `updated_template` replaces the update's.
    #[test]
    fn updated_and_rolled_back_once_per_change() {
        let (older, newer, v) = ("0.0.1", "999.0.0", release::VERSION);
        let mut memory = Memory::new(JOB, false, Vec::new());
        assert_eq!(changed(&mut memory, None), None, "first run");
        assert_eq!(changed(&mut memory, None), None, "same version");
        let mut memory = Memory::new(
            JOB,
            false,
            vec![(HUB.into(), "version".into(), older.into())],
        );
        assert_eq!(changed(&mut memory, None).as_deref(), Some(older));
        assert_eq!(changed(&mut memory, None), None, "once");

        let config = config::parse(DISCORD).unwrap();
        let both = Some(Resumed {
            lead: true,
            lanes: 2,
            lead_start: Some(LeadStart::Resumed),
            lane_names: vec!["build".into(), "docs".into()],
            ..Resumed::default()
        });
        let event = updated(older, both.clone(), &config).unwrap();
        assert_eq!(event.kind, "update.done");
        assert_eq!(event.destinations, [HOME_DESTINATION]);
        assert_eq!(
            event.text,
            format!(
                "{v} 버전으로 업데이트했습니다. 주인님, 감사합니다!\n{older} -> {v}\n\
                 Cataly를 이어서 열었습니다. 작업 세션 2개를 이어서 열었습니다: build, docs."
            )
        );
        // The owner's 0.1.1 update: the lead started fresh, so the message says so and why.
        let fresh = Some(Resumed {
            lead: false,
            lanes: 0,
            lead_start: Some(LeadStart::Unverified),
            lane_names: Vec::new(),
            ..Resumed::default()
        });
        let event = updated(older, fresh, &config).unwrap();
        assert!(
            event.text.ends_with(
                "\nCataly는 이전 대화를 이어가지 못해 새로 시작했습니다(대화 기록이 재개 검사를 통과하지 못함)."
            ),
            "{}",
            event.text
        );
        assert!(!event.text.contains("이어서 열었습니다"), "{}", event.text);
        let event = updated(newer, None, &config).unwrap();
        assert_eq!(event.kind, "update.rolled_back");
        assert_eq!(
            event.text,
            format!("{v} 버전으로 되돌렸습니다.\n{newer} -> {v}")
        );

        let english = config::parse(&format!("{DISCORD}[hub]\nlanguage = \"en\"\n")).unwrap();
        let lead = Some(Resumed {
            lead: true,
            lanes: 1,
            lead_start: Some(LeadStart::Resumed),
            lane_names: vec!["build".into()],
            ..Resumed::default()
        });
        let event = updated(older, lead, &english).unwrap();
        assert_eq!(
            event.text,
            format!(
                "Updated to {v}. Thank you, Master!\n{older} -> {v}\nResumed Cataly. Resumed 1 work session: build."
            )
        );
        assert_eq!(
            resumed_text(
                Language::English,
                Some(Resumed {
                    lead: false,
                    lanes: 0,
                    lead_start: Some(LeadStart::Gone),
                    lane_names: Vec::new(),
                    ..Resumed::default()
                })
            ),
            "Cataly could not continue its earlier conversation and started fresh (its transcript is gone)."
        );
        // A 0.1.1 hub reports only that the lead runs: never claimed as resumed.
        let old_hub = Some(Resumed {
            lead: true,
            lanes: 2,
            lead_start: None,
            lane_names: Vec::new(),
            ..Resumed::default()
        });
        assert_eq!(
            resumed_text(Language::Korean, old_hub),
            "Cataly가 실행 중입니다. 작업 세션 2개를 이어서 열었습니다."
        );
        let event = updated(newer, None, &english).unwrap();
        assert!(event.text.starts_with("Rolled back to "), "{}", event.text);
        let own = config::parse(&format!(
            "{DISCORD}[update]\nupdated_template = \"now {{latest}} (was {{previous}})\"\n"
        ))
        .unwrap();
        let event = updated(older, both, &own).unwrap();
        assert_eq!(event.text, format!("now {v} (was {older})"));
        assert!(config::parse("[update]\nupdated_template = \"{url}\"\n").is_err());
    }

    /// A lead that is not running is said with its reason, and the message never claims the lead
    /// resumed.
    #[test]
    fn the_update_message_says_why_the_lead_is_not_running() {
        let older = "0.0.1";
        let config = config::parse(DISCORD).unwrap();
        let stopped = Some(Resumed {
            lanes: 1,
            lead_start: Some(LeadStart::NotRunning),
            lane_names: vec!["build".into()],
            lead_reason: Some("the session cap of 1 is reached".into()),
            ..Resumed::default()
        });
        let event = updated(older, stopped, &config).unwrap();
        assert_eq!(event.kind, "update.done");
        assert!(
            event.text.ends_with(
                "\nCataly는 실행 중이 아닙니다: the session cap of 1 is reached. \
                 작업 세션 1개를 이어서 열었습니다: build."
            ),
            "{}",
            event.text
        );
        assert!(!event.text.contains("Cataly를 이어서"), "{}", event.text);
        let other = Some(Resumed {
            lead_start: Some(LeadStart::NotRunning),
            lead_reason: Some("the OMP executable was not found".into()),
            ..Resumed::default()
        });
        assert_eq!(
            resumed_text(Language::English, other),
            "Cataly is not running: the OMP executable was not found."
        );
        let asleep = Some(Resumed {
            lead_start: Some(LeadStart::NotRunning),
            lead_reason: Some("it is asleep and wakes when it is needed".into()),
            lead_asleep_ms: Some(1_800_000_000_000),
            ..Resumed::default()
        });
        assert_eq!(
            resumed_text(Language::Korean, asleep.clone()),
            "Cataly는 쉬는 중입니다(2027-01-15T08:00:00Z부터). 필요할 때 같은 대화로 깨어납니다."
        );
        assert_eq!(
            resumed_text(Language::English, asleep),
            "Cataly is asleep (since 2027-01-15T08:00:00Z) and wakes on the same conversation \
             when it is needed."
        );
    }

    #[test]
    fn re_enabling_checks_preserves_both_startup_and_daily_deadlines() {
        let mut config = config::parse("[update]\nfirst_after = \"10s\"").unwrap();
        let mut memory = Memory::new(JOB, false, Vec::new());
        let elapsed = Duration::from_secs(9);
        let now = 2 * EVERY_MS;
        assert_eq!(
            check_wait(&config, elapsed, next_check(&memory), now),
            Duration::from_secs(1)
        );

        let last = now - EVERY_MS + 2_000;
        memory.transition(SUBJECT, LAST_CHECK, &last.to_string());
        let next = next_check(&memory);
        config.update.check = false;
        assert_eq!(check_wait(&config, elapsed, next, now), LOOK);
        config.update.check = true;
        assert_eq!(
            check_wait(&config, elapsed, next, now),
            Duration::from_secs(2)
        );
        assert_eq!(check_wait(&config, LOOK, next, now + 2_000), Duration::ZERO);
        assert_eq!(check_wait(&config, LOOK, next, now - EVERY_MS), LOOK);
    }

    /// With the check off, no request reaches the release API.
    #[tokio::test]
    async fn switched_off_makes_no_request() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let cfg = format!(
            "{DISCORD}[update]\ncheck = false\nfirst_after = \"1s\"\napi_base = \"http://127.0.0.1:{port}\"\n"
        );
        let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(&cfg, "update-off");
        let jobs = Jobs { ctx };
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(jobs, None, Arc::new(|| None), no_auto(), stop_rx));
        let accepted = tokio::time::timeout(Duration::from_millis(2500), listener.accept()).await;
        assert!(accepted.is_err(), "a request was made");
        stop_tx.send(true).unwrap();
        task.await.unwrap().unwrap();
    }

    fn no_auto() -> AutoStart {
        Arc::new(|latest| panic!("no automatic update was expected, got {latest}"))
    }

    /// Off, a newer release is only announced. On, the notice says it installs (once) and every
    /// check while the release is newer installs it, so a held update is tried again. A version the
    /// owner rolled back from, an older one and a prerelease are never installed.
    #[test]
    fn auto_installs_newer_releases_but_never_a_rolled_back_one() {
        let off = config::parse("[hub]\nlanguage = \"en\"\n").unwrap();
        let on = config::parse(
            "[hub]\nlanguage = \"en\"\n[update]\nauto = true\ntemplate = \"say update: {latest}\"\n",
        )
        .unwrap();
        let latest = release("v99.0.0");
        let mut memory = Memory::new(JOB, false, Vec::new());
        let only = notice(&mut memory, &latest, None, &off).unwrap();
        assert!(
            only.text
                .starts_with("A new version is out, Master. Say \"update\"")
        );
        assert_eq!(install(&latest, None, &off), None, "off installs nothing");
        let mut memory = Memory::new(JOB, false, Vec::new());
        let line = notice(&mut memory, &latest, None, &on).unwrap();
        assert!(
            line.text
                .starts_with("A new version is out, Master. Installing it now;"),
            "{}",
            line.text
        );
        assert_eq!(install(&latest, None, &on).as_deref(), Some("99.0.0"));
        assert!(
            notice(&mut memory, &latest, None, &on).is_none(),
            "one line"
        );
        assert_eq!(
            install(&latest, None, &on).as_deref(),
            Some("99.0.0"),
            "retry"
        );
        let rolled_back = Version::parse("99.0.0").unwrap();
        assert_eq!(install(&latest, Some(&rolled_back), &on), None);
        let mut memory = Memory::new(JOB, false, Vec::new());
        assert!(notice(&mut memory, &latest, Some(&rolled_back), &on).is_none());
        for other in ["v0.0.1", "v99.0.0-rc.1"] {
            assert_eq!(install(&release(other), None, &on), None, "{other}");
        }
    }

    #[tokio::test]
    async fn auto_starts_the_update_once_for_a_found_release() {
        auto_check(false).await;
    }

    #[tokio::test]
    async fn disabling_auto_during_the_check_only_announces_the_release() {
        auto_check(true).await;
    }

    async fn auto_check(disable_during_fetch: bool) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let assets: Vec<_> = [
            release::SUMS.to_string(),
            release::SIGNATURE.to_string(),
            release::binary_asset("99.0.0"),
            release::extension_asset("99.0.0"),
        ]
        .into_iter()
        .map(
            |name| serde_json::json!({ "name": name, "browser_download_url": "https://x.invalid" }),
        )
        .collect();
        let body = serde_json::json!([{ "tag_name": "v99.0.0", "assets": assets }]).to_string();
        let cfg = format!(
            "{DISCORD}[update]\nauto = true\nfirst_after = \"1s\"\napi_base = \"http://127.0.0.1:{port}\"\n"
        );
        let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(&cfg, "update-auto");
        let config_tx = ctx.config_tx.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (mut request, mut buf) = (Vec::new(), [0; 1024]);
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0, "the request ended early");
                request.extend_from_slice(&buf[..n]);
            }
            if disable_during_fetch {
                let changed = cfg.replace("auto = true", "auto = false");
                config_tx.send_replace(Arc::new(config::parse(&changed).unwrap()));
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let (started_tx, mut started) = tokio::sync::mpsc::unbounded_channel();
        let auto: AutoStart = Arc::new(move |latest| {
            started_tx.send(latest.to_string()).unwrap();
            Ok(())
        });
        let (stop_tx, stop_rx) = watch::channel(false);
        let jobs = Jobs {
            ctx: Arc::clone(&ctx),
        };
        let task = tokio::spawn(run(jobs.clone(), None, Arc::new(|| None), auto, stop_rx));
        tokio::time::timeout(Duration::from_secs(10), async {
            if disable_during_fetch {
                while load(&jobs).await.unwrap().get(SUBJECT, "announced") != Some("99.0.0") {
                    tokio::task::yield_now().await;
                }
            } else {
                assert_eq!(started.recv().await.as_deref(), Some("99.0.0"));
            }
        })
        .await
        .unwrap();
        server.await.unwrap();
        stop_tx.send(true).unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(
            started.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected),
            "started once"
        );
        let events = ctx.store.read(|r| r.events_after(0, 100)).await.unwrap();
        let lines: Vec<_> = events
            .iter()
            .filter(|e| e.kind == "update.available")
            .collect();
        assert_eq!(lines.len(), 1, "{events:?}");
        assert!(
            lines[0].text.contains("바로 설치합니다") != disable_during_fetch,
            "{}",
            lines[0].text
        );
    }

    #[tokio::test]
    async fn automatic_updates_retry_busy_sessions_but_not_failed_switches_or_downgrades() {
        let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(
            "[destinations.phone]\nkind = \"command\"\nargv = [\"true\"]\n\
             [update]\nauto = true\ndestinations = [\"phone\"]\n",
            "update-auto-hold",
        );
        let jobs = crate::jobs::tests::jobs_of(&ctx);
        let busy: AutoStart = Arc::new(|_| Err("busy: a voice call is under way".into()));
        start_auto(&jobs, &ctx.config(), &ctx.shutdown, &busy, "99.0.0").await;
        let target = release("v99.0.0").version;
        assert!(!manual_only(&load(&jobs).await.unwrap(), &target));
        std::fs::write(
            &ctx.update_log,
            format!(
                "{AUTO_HEAD}99.0.0: cataly update --tag v99.0.0\ncataly: switched back: failed\n"
            ),
        )
        .unwrap();
        for _ in 0..2 {
            let mut log = Some(std::fs::File::open(&ctx.update_log).unwrap());
            post_outcome(&jobs, &mut log).await.unwrap();
            assert!(manual_only(&load(&jobs).await.unwrap(), &target));
        }
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|e| e.kind == "update.auto"));
        let pending = ctx.store.read(|r| r.waiting_deliveries(10)).await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|d| d.destination == "phone"));

        let mut memory = load(&jobs).await.unwrap();
        memory.transition(HUB, "version", "98.0.0");
        assert_eq!(changed(&mut memory, None).as_deref(), Some("98.0.0"));
        assert!(manual_only(&memory, &release("v98.0.0").version));
        assert!(!manual_only(&memory, &release("v100.0.0").version));
    }

    #[cfg(unix)]
    #[test]
    fn an_untrusted_log_cannot_supply_a_rollback_notice() {
        let dir = crate::sys::fs::tests::scratch("update-untrusted-log");
        let other = dir.join("other");
        crate::sys::fs::write_atomic(&other, b"cataly: switched back: unrelated\n").unwrap();
        let path = dir.join("update.log");
        std::os::unix::fs::symlink(&other, &path).unwrap();
        assert!(previous_log(&path).is_none());
    }

    #[tokio::test]
    async fn a_late_rollback_stays_with_its_update_when_the_owner_starts_another() {
        use crate::sys::fs::{open_append_private, start_private_log};
        use std::io::Write as _;

        let (ctx, _stop, _dir) =
            crate::jobs::tests::ctx_with("[update]\ncheck = false\n", "update-overlap");
        let jobs = crate::jobs::tests::jobs_of(&ctx);
        let path = &ctx.update_log;
        let head = format!("{AUTO_HEAD}99.0.0: cataly update --tag v99.0.0\n");
        start_private_log(path, head.as_bytes()).unwrap();
        let mut writer = open_append_private(path).unwrap();
        let mut old = previous_log(path);
        post_outcome(&jobs, &mut old).await.unwrap();

        let next = b"update started on the owner's message discord:7/8: update cataly\n";
        start_private_log(path, next).unwrap();
        writer
            .write_all(b"cataly: switched back: failed\n")
            .unwrap();
        post_outcome(&jobs, &mut old).await.unwrap();
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        let [event] = events.as_slice() else {
            panic!("expected one result: {events:?}");
        };
        assert_eq!(event.kind, "update.auto");
        assert!(event.text.contains("99.0.0"), "{}", event.text);
        let memory = load(&jobs).await.unwrap();
        assert!(manual_only(&memory, &release("v99.0.0").version));
        assert_eq!(std::fs::read(path).unwrap(), next);
    }

    /// A switch-back after an `auto` update is told as that update, not as an owner's request.
    #[test]
    fn an_auto_updates_switch_back_is_told_as_the_auto_update() {
        let dir = crate::sys::fs::tests::scratch("update-auto-outcome");
        let path = dir.join("update.log");
        std::fs::write(
            &path,
            format!(
                "{AUTO_HEAD}99.0.0: cataly update\ncataly: switched back: the new hub did not start\n"
            ),
        )
        .unwrap();
        let mut file = std::fs::File::open(&path).unwrap();
        let (emit, key) = stopped_outcome(&mut file).unwrap();
        assert_eq!(emit.kind, EventKind::UpdateAuto);
        assert_eq!(
            emit.values,
            [
                ("latest", "99.0.0".to_string()),
                (
                    "result",
                    "switched back: the new hub did not start".to_string()
                )
            ]
        );
        assert_eq!(key, "99.0.0\nswitched back: the new hub did not start");
    }

    /// An update can finish only after its replacement hub answers. Even without a version
    /// change or release checks, that hub tells the owner the failure once, across restarts.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_hubs_update_failure_is_posted_once_on_the_next_run() {
        use std::io::Write as _;
        for (outcome, late) in [
            ("switched back", false),
            ("needs attention", false),
            ("되돌림", true),
            ("확인 필요", true),
        ] {
            let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(
                &format!(
                    "{DISCORD}[destinations.phone]\nkind = \"command\"\nargv = [\"true\"]\n\
                         [update]\ncheck = false\ndestinations = [\"phone\"]\n"
                ),
                "update-outcome",
            );
            let log = &ctx.update_log;
            let message = "discord:600000000000000001/800000000000000004";
            let header =
                format!("update started on the owner's message {message}: update cataly\n");
            let ending =
                format!("cataly: {outcome}: the replacement did not start; check the service\n");
            let text = format!("{header}{}\n", "진행".repeat(20_000));
            crate::sys::fs::start_private_log(log, text.as_bytes()).unwrap();
            let mut writer = crate::sys::fs::open_append_private(log).unwrap();
            let mut appended = !late;
            if appended {
                writer.write_all(ending.as_bytes()).unwrap();
            }
            for _ in 0..2 {
                let (tx, rx) = watch::channel(false);
                let task = tokio::spawn(run(
                    Jobs {
                        ctx: Arc::clone(&ctx),
                    },
                    None,
                    Arc::new(|| Some(Resumed::default())),
                    no_auto(),
                    rx,
                ));
                for _ in 0..100 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let rows = ctx.store.read(|r| r.memory(JOB, false)).await.unwrap();
                    if !appended && rows.iter().any(|m| m.1 == "version") {
                        // As restart_switch does: the old updater finishes after the new hub
                        // has started. A once-at-start log read would miss this ending.
                        writer.write_all(ending.as_bytes()).unwrap();
                        appended = true;
                    }
                    if rows.iter().any(|m| m.1 == "outcome") {
                        break;
                    }
                }
                tx.send(true).unwrap();
                task.await.unwrap().unwrap();
            }
            let events = ctx.store.read(|r| r.events_after(0, 100)).await.unwrap();
            let failures: Vec<_> = events.iter().filter(|e| e.kind == "owner.op").collect();
            assert_eq!(failures.len(), 1, "{outcome}: {events:?}");
            let event = failures[0];
            assert!(event.text.contains(message), "{}", event.text);
            assert!(
                event
                    .text
                    .contains(&format!("{outcome}: the replacement did not start")),
                "{}",
                event.text
            );
            let id = event.id;
            let deliveries = ctx.store.read(move |r| r.deliveries(id)).await.unwrap();
            assert_eq!(deliveries, [("phone".into(), "waiting".into(), None)]);
        }
    }

    /// After an update the lead is still recovering at the one-minute mark: the first message
    /// says so and that the result follows, never a final word; once it settles (here held) a
    /// second message gives the final result, with what is kept and how to go on.
    #[tokio::test(start_paused = true)]
    async fn an_update_says_recovering_and_then_the_final_result() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(
            &format!("{DISCORD}[update]\ncheck = false\n"),
            "update-recovering",
        );
        ctx.store
            .apply(Apply {
                memory: vec![crate::store::MemoryWrite {
                    job: JOB.into(),
                    subject: HUB.into(),
                    condition: "version".into(),
                    dry: false,
                    value: Some("0.0.1".into()),
                }],
                ..Apply::default()
            })
            .await
            .unwrap();
        let first_notice_seen = Arc::new(AtomicBool::new(false));
        let lead = Arc::clone(&first_notice_seen);
        // Keep recovering until the first notice is persisted. The lead then settles held.
        let view: ResumedView = Arc::new(move || {
            let held = lead.load(Ordering::Relaxed);
            Some(Resumed {
                lead_start: Some(LeadStart::NotRunning),
                lead_reason: Some(if held {
                    "startup Ready Rejected: bad protocol".into()
                } else {
                    "it is still recovering".into()
                }),
                lead_recovering: !held,
                lead_held: held,
                ..Resumed::default()
            })
        });
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(
            Jobs {
                ctx: Arc::clone(&ctx),
            },
            None,
            view,
            no_auto(),
            stop_rx,
        ));
        // The paused clock may advance thousands of times during a real SQLite write.
        let give_up = std::time::Instant::now() + Duration::from_secs(30);
        let events = loop {
            let events = ctx.store.read(|r| r.events_after(0, 100)).await.unwrap();
            if events.iter().any(|e| e.kind == "update.sessions")
                || std::time::Instant::now() >= give_up
            {
                break events;
            }
            if events.iter().any(|e| e.kind == "update.done") {
                first_notice_seen.store(true, Ordering::Relaxed);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        stop_tx.send(true).unwrap();
        task.await.unwrap().unwrap();
        let done = events.iter().find(|e| e.kind == "update.done").unwrap();
        assert!(
            done.text.contains("복구하는 중") && done.text.contains("최종 결과는 확정되면"),
            "{}",
            done.text
        );
        assert!(!done.text.contains("보류"), "{}", done.text);
        let last = events
            .iter()
            .find(|e| e.kind == "update.sessions")
            .unwrap_or_else(|| panic!("no final result: {events:?}"));
        assert!(done.id < last.id);
        for part in [
            "세션 복구 결과",
            "보류",
            "Cataly를 시작했지만 준비되기 전에 멈췄어요.",
            "보존",
            "`cataly chat start`",
            "업데이트만으로는",
        ] {
            assert!(last.text.contains(part), "{part}: {}", last.text);
        }
        assert!(!last.text.contains("확정되면 따로"), "{}", last.text);
        assert!(!last.text.contains("대기 시간 안에"), "{}", last.text);
        assert!(
            !last.text.contains("Rejected"),
            "no raw reason: {}",
            last.text
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rollback_recovery_timeout_reports_status_without_promising_another_result() {
        for (language, promise, timeout, heading, recovering, unknown) in [
            (
                "en",
                "The final result follows when it is known.",
                "Recovery could not be confirmed within the wait.",
                format!("Session recovery after switching to {}:", release::VERSION),
                "Cataly is still recovering",
                "The sessions are still coming back",
            ),
            (
                "ko",
                "최종 결과는 확정되면 따로 알려드립니다.",
                "대기 시간 안에 복구 완료를 확인하지 못했습니다.",
                format!("{} 버전으로 전환한 후 세션 복구 결과:", release::VERSION),
                "Cataly는 이전 대화를 복구하는 중입니다",
                "세션을 아직 되살리는 중입니다",
            ),
        ] {
            for known in [false, true] {
                let (ctx, _stop, _dir) = crate::jobs::tests::ctx_with(
                    &format!(
                        "{DISCORD}[hub]\nlanguage = \"{language}\"\n[update]\ncheck = false\n"
                    ),
                    "rollback-recovery-timeout",
                );
                ctx.store
                    .apply(Apply {
                        memory: vec![crate::store::MemoryWrite {
                            job: JOB.into(),
                            subject: HUB.into(),
                            condition: "version".into(),
                            dry: false,
                            value: Some("999.0.0".into()),
                        }],
                        ..Apply::default()
                    })
                    .await
                    .unwrap();

                let view: ResumedView = Arc::new(move || {
                    known.then(|| Resumed {
                        lead_start: Some(LeadStart::NotRunning),
                        lead_recovering: true,
                        ..Resumed::default()
                    })
                });
                let (stop_tx, stop_rx) = watch::channel(false);
                let task = tokio::spawn(run(
                    Jobs {
                        ctx: Arc::clone(&ctx),
                    },
                    None,
                    view,
                    no_auto(),
                    stop_rx,
                ));
                // The paused clock jumps ahead while the job waits on the store's real I/O, so a
                // count of virtual sleeps can run out before a slow disk finishes one write. Bound
                // the wait in real time instead.
                let give_up = std::time::Instant::now() + Duration::from_secs(30);
                let events = loop {
                    let events = ctx.store.read(|r| r.events_after(0, 100)).await.unwrap();
                    if events.iter().any(|e| e.kind == "update.sessions")
                        || std::time::Instant::now() >= give_up
                    {
                        break events;
                    }
                    tokio::time::sleep(Duration::from_secs(5)).await;
                };
                stop_tx.send(true).unwrap();
                task.await.unwrap().unwrap();

                let first = events
                    .iter()
                    .find(|e| e.kind == "update.rolled_back")
                    .unwrap();
                let last = events
                    .iter()
                    .find(|e| e.kind == "update.sessions")
                    .unwrap_or_else(|| panic!("no terminal result: {events:?}"));
                let detail = if known { recovering } else { unknown };
                assert!(first.id < last.id);
                assert!(first.text.contains(promise), "{}", first.text);
                assert!(first.text.contains(detail), "{}", first.text);
                assert!(last.text.starts_with(&heading), "{}", last.text);
                assert!(last.text.contains(detail), "{}", last.text);
                assert!(last.text.contains(timeout), "{}", last.text);
                assert!(!last.text.contains(promise), "{}", last.text);
                assert!(last.text.contains("`cataly status chat`"), "{}", last.text);
                assert!(last.text.contains("`cataly status work`"), "{}", last.text);
            }
        }
    }

    #[test]
    fn update_summary_preserves_recovery_and_hold_guidance() {
        let english = |r: Resumed| resumed_text(Language::English, Some(r));
        let recovering = english(Resumed {
            lead_start: Some(LeadStart::NotRunning),
            lead_recovering: true,
            lanes_recovering: vec!["build".into()],
            ..Resumed::default()
        });
        assert_eq!(
            recovering,
            "Cataly is still recovering its earlier conversation, which is kept with its work. \
             Recovering 1 work session(s), work and worktrees kept: build. The final result follows when it is known."
        );
        let held = english(Resumed {
            lead_start: Some(LeadStart::NotRunning),
            lead_held: true,
            lead_reason: Some("recovery is held (300 s recovery episode has no startup and cleanup budget remaining); explicit owner retry required".into()),
            lanes_held: vec!["docs".into()],
            ..Resumed::default()
        });
        assert!(
            held.starts_with(
                "Cataly is held. Cataly tried to restart, but did not come up within the set time (5 minutes). \
                 Its conversation and work are kept. Run `cataly chat start` to try again."
            ),
            "{held}"
        );
        assert!(!held.contains("recovery is held"), "{held}");
        assert!(held.contains("An update does not lift the hold by itself."));
        assert!(held.ends_with(
            "1 work session(s) held, work and worktrees kept: docs; see `cataly status work`."
        ));
    }
}
