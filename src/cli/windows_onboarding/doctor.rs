//! Setup reads the installed hub's own observations. In particular, opening the window must
//! never execute the configured OMP, start a hub, or publish a missing extension.

use std::io::ErrorKind;
use std::path::Path;
use std::time::{Duration, Instant};

use serde::Deserialize as _;
use serde_json::{Value, json};

use super::{
    Client, Failure, Paths, block_on, frame, out, setup, start_onboarding_hub, token_path,
};
use crate::cli::client::{ClientError, launch_token};
use crate::cli::lead::LIFECYCLE_TIMEOUT;
use crate::config::{self, Config, Language};
use crate::host::startup::Cleanup;
use crate::omp::extension;
use crate::proto::{Status, code, method};
use crate::relay::intake::read_secret;
use crate::sys::{fs, install::Layout, lock, release};

const CHECK: Duration = Duration::from_secs(2);

// Only fixed protocol words cross the pipe, never config, RPC errors or session output.
type Check<T> = Result<T, &'static str>;

enum Finding {
    Ready,
    Bridge,
    Hub {
        running: bool,
        language: Language,
        digest: String,
    },
    Chat {
        client: Client,
        waiting: u64,
        not_started: bool,
    },
}

pub(super) fn run(recover: bool) -> Result<(), Failure> {
    frame('G', "check-config")?;
    let token = match examine(recover) {
        Ok(Finding::Ready) => "ready",
        // A repair which left the same actionable fault is not a second invitation
        // to start chat. Require a new read-only check before offering another attempt.
        Ok(_) if recover => "failed",
        Ok(Finding::Bridge) => "bridge",
        Ok(Finding::Hub { running: false, .. }) => "hub-off",
        Ok(Finding::Hub { running: true, .. }) => "stale",
        Ok(Finding::Chat { .. }) => "chat-off",
        Err(reason) => reason,
    };
    frame('R', token)
}

fn examine(recover: bool) -> Check<Finding> {
    let paths = Paths::from_env().map_err(|_| "config")?;
    let mut next = inspect(&paths, true)?;
    if !recover || matches!(next, Finding::Ready) {
        return Ok(next);
    }
    frame('G', "repair").map_err(|_| "failed")?;
    // One pass in dependency order. Re-read permissions and state between actions; a concurrent
    // change can stop this pass, never send it back to retry a start or overwrite another file.
    if matches!(next, Finding::Bridge) {
        extension::check_for_start().map_err(|_| "bridge-conflict")?;
        next = inspect(&paths, false)?;
    }
    if let Finding::Hub {
        language, digest, ..
    } = next
    {
        let started = block_on(start_onboarding_hub(&paths, language, &digest));
        // The socket can be live before the first OMP probe and Discord catch-up finish.
        let deadline = Instant::now() + Duration::from_secs(6);
        next = loop {
            match inspect(&paths, false) {
                Err("starting" | "hub-timeout") if started.is_ok() => {
                    if Instant::now() >= deadline {
                        return Err("starting");
                    }
                    std::thread::sleep(Duration::from_millis(300));
                }
                result => break result?,
            }
        };
        if started.is_err() {
            return Ok(next);
        }
    }
    if let Finding::Chat { client, .. } = next {
        return resume(&paths, client);
    }
    Ok(next)
}

// Recheck after consent on the same authorized pipe. A replacement hub must not
// receive the request. Never send a second start if autostart wins the race.
fn resume(paths: &Paths, client: Client) -> Check<Finding> {
    let next = inspect_client(paths, false, Some(client))?;
    let Finding::Chat { mut client, .. } = next else {
        return Ok(next);
    };
    if let Err(error) = client.call(
        method::LEAD_START,
        json!({"fresh": false}),
        LIFECYCLE_TIMEOUT,
    ) {
        return match inspect(paths, false) {
            Ok(Finding::Ready) => Ok(Finding::Ready),
            Err(reason) => Err(reason),
            Ok(_) => Err(connection_error(error)),
        };
    }
    // A successful start reply alone is not evidence of a working bridge or Discord intake.
    inspect(paths, false)
}

/// The panel is posted by a job, even if no session can take the owner's messages.
pub(super) async fn completion(
    paths: &Paths,
    cfg: &Config,
    input: &setup::Terminal,
) -> Result<(), Failure> {
    if crate::omp::resolve(&cfg.omp.path).is_none() {
        return frame(
            'N',
            "Chat unavailable: OMP was not found. Reopen Setup to install OMP.",
        );
    }
    let Some(lead) = &cfg.lead else {
        return frame(
            'N',
            "Chat unavailable: panel only. Reopen Setup to choose a chat account.",
        );
    };
    out::line("Checking whether chat can receive messages…");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    let mut result = loop {
        let next = inspect(paths, false);
        let waiting = matches!(next, Err("starting"))
            || (lead.autostart
                && matches!(
                    next,
                    Ok(Finding::Chat {
                        not_started: true,
                        ..
                    })
                ));
        if !waiting || tokio::time::Instant::now() >= deadline {
            break next;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    if let Ok(Finding::Chat {
        client, waiting, ..
    }) = result
    {
        let prompt = format!(
            "Start chat? {waiting} waiting. Resuming may process queued messages and use your account."
        );
        match input.ask(&prompt).as_deref() {
            Some("start") => {
                out::line("Starting chat without discarding your previous session…");
                // The owner can leave the prompt open while jobs, work or settings change.
                result = resume(paths, client);
            }
            Some("skip") => {
                return frame(
                    'N',
                    "Chat unavailable: left off. Run `cataly chat start` when ready.",
                );
            }
            _ => return Err(Failure::Refused("Chat setup stopped.".into())),
        }
    }
    let notice = match result {
        Ok(Finding::Ready) => {
            "Chat ready: send messages in the home channel (normally #cataly), not the status panel in #cataly-ops."
        }
        Err("starting") => {
            "Chat is starting. Check `cataly chat status` and use the Discord home channel (normally #cataly), not #cataly-ops."
        }
        _ => {
            "Chat is not confirmed. Run `cataly health` and `cataly chat status` before sending messages in the Discord home channel."
        }
    };
    frame('N', notice)
}

fn connection_error(error: ClientError) -> &'static str {
    match error {
        ClientError::Unsafe(_) => "blocked",
        ClientError::Io(e) if e.kind() == ErrorKind::PermissionDenied => "blocked",
        ClientError::Remote(body) if body.code == code::VERSION_MISMATCH => "version",
        ClientError::Remote(body) if body.code == code::BUSY => "busy",
        ClientError::Remote(_) => "failed",
        ClientError::Protocol(message)
            if message.starts_with("the hub speaks control protocol") =>
        {
            "version"
        }
        ClientError::Io(_)
        | ClientError::Protocol(_)
        | ClientError::Closed
        | ClientError::NoHub => "hub-timeout",
    }
}

fn locked(path: &Path) -> Check<bool> {
    match lock::is_held(path) {
        Ok(held) => Ok(held),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err("blocked"),
    }
}

// The same owner check as owner_only, but with a short deadline and no fallback on timeout.
fn owner(paths: &Paths) -> Check<Option<Client>> {
    let mut client = match Client::connect(&paths.socket) {
        Ok(client) => client,
        Err(ClientError::NoHub) if launch_token().is_some() => return Err("blocked"),
        Err(ClientError::NoHub) if locked(&paths.lock_file())? => return Err("hub-timeout"),
        Err(ClientError::NoHub) => return Ok(None),
        Err(error) => return Err(connection_error(error)),
    };
    let caller = client
        .call(method::WHOAMI, json!({}), CHECK)
        .map_err(connection_error)?;
    if caller.get("role").and_then(Value::as_str) != Some("owner") {
        return Err("blocked");
    }
    Ok(Some(client))
}

fn status(client: &mut Client, area: &str) -> Check<Value> {
    client
        .call(method::STATUS, json!({"area": area}), CHECK)
        .map_err(connection_error)
}

fn missing_bridge() -> Check<bool> {
    if extension::check().is_ok() {
        return Ok(false);
    }
    let link = extension::link().map_err(|_| "bridge-conflict")?;
    match fs::open_checked_private(&link) {
        Ok(None) => Ok(true),
        _ => Err("bridge-conflict"),
    }
}

fn inspect(paths: &Paths, progress: bool) -> Check<Finding> {
    inspect_client(paths, progress, owner(paths)?)
}

fn inspect_client(paths: &Paths, progress: bool, client: Option<Client>) -> Check<Finding> {
    let cfg = config::load(&paths.config_file).map_err(|_| "config")?;
    let digest = cfg.source_digest.as_deref().ok_or("setup")?;
    match fs::check_private_dir(&paths.state_dir) {
        Ok(()) => {}
        Err(fs::FsError::Io { source, .. }) if source.kind() == ErrorKind::NotFound => {}
        Err(_) => return Err("blocked"),
    }
    if cfg.discord.intake() {
        read_secret(&token_path(&cfg, &paths.config_file)).map_err(|_| "discord")?;
    }
    let layout = Layout::of_running().map_err(|_| "failed")?;
    if layout.current_version().as_deref() != Some(release::VERSION) {
        return Err("version");
    }
    if locked(&layout.lock())? {
        return Err("busy");
    }
    let missing = missing_bridge()?;
    if progress {
        frame('G', "check-hub").map_err(|_| "failed")?;
    }
    let hub_action = |running| {
        if missing {
            Finding::Bridge
        } else {
            Finding::Hub {
                running,
                language: cfg.hub.language,
                digest: digest.to_owned(),
            }
        }
    };
    let Some(mut client) = client else {
        return Ok(hub_action(false));
    };
    let reply = status(&mut client, "hub")?;
    if reply.get("version").and_then(Value::as_str) != Some(release::VERSION) {
        return Err("version");
    }
    let hub: Status = serde_json::from_value(reply).map_err(|_| "failed")?;
    if Path::new(&hub.config_file) != paths.config_file {
        return Err("blocked");
    }
    if progress {
        frame('G', "check-chat").map_err(|_| "failed")?;
    }
    let view = status(&mut client, "chat")?;
    let chat = chat_state(&view)?;
    let stale = hub.config_error.is_some() || hub.config_digest.as_deref() != Some(digest);
    if !missing && !stale {
        check_chat_dependencies(&cfg, &hub, &mut client)?;
        if chat != Chat::Off {
            return Ok(Finding::Ready);
        }
        if hub.resumed.is_none() {
            return Err("starting");
        }
    }
    if chat == Chat::Working || hub.jobs_running != 0 || work_active(&mut client)? {
        return Err("busy");
    }
    if missing || stale {
        Ok(hub_action(true))
    } else {
        Ok(Finding::Chat {
            client,
            waiting: view
                .get("waiting")
                .and_then(Value::as_u64)
                .ok_or("failed")?,
            not_started: view.get("phase").and_then(Value::as_str) == Some("not_started"),
        })
    }
}

fn work_active(client: &mut Client) -> Check<bool> {
    let work = status(client, "work")?;
    let rows = work.as_array().ok_or("failed")?;
    Ok(rows
        .iter()
        .any(|row| row.get("live").and_then(Value::as_bool) != Some(false)))
}

fn check_chat_dependencies(cfg: &Config, hub: &Status, client: &mut Client) -> Check<()> {
    if !cfg.discord.intake() || cfg.discord.home().is_none() {
        return Err("setup");
    }
    let report = hub.omp.as_ref().ok_or("starting")?;
    let path = report.path.as_deref().map(Path::new).ok_or("omp")?;
    if hub.sessions_refused.is_some() || report.sessions().is_err() || !path.is_file() {
        return Err("omp");
    }
    // Settings can be applied before the asynchronous probe of a newly selected path.
    if Path::new(&cfg.omp.path).is_absolute()
        && crate::omp::resolve(&cfg.omp.path).as_deref() != Some(path)
    {
        return Err("starting");
    }
    if cfg.lead.is_none() || hub.lead.is_none() {
        return Err("setup");
    }
    let discord = status(client, "discord")?;
    match discord.pointer("/health/state").and_then(Value::as_str) {
        Some("starting" | "connecting") => Err("starting"),
        Some("connected")
            if discord
                .pointer("/health/caught_up")
                .and_then(Value::as_bool)
                != Some(true) =>
        {
            Err("starting")
        }
        Some("connected")
            if discord.get("healthy").and_then(Value::as_bool) == Some(true)
                && discord.pointer("/counts/held").and_then(Value::as_u64) == Some(0) =>
        {
            Ok(())
        }
        _ => Err("discord"),
    }
}

#[derive(PartialEq, Eq)]
enum Chat {
    Ready,
    // A streaming or background turn can take input, but must not be interrupted for a repair.
    Working,
    Off,
}

fn chat_state(chat: &Value) -> Check<Chat> {
    let recovery = chat.pointer("/recovery/state").and_then(Value::as_str);
    if chat.get("recovering").and_then(Value::as_bool) == Some(true) || recovery == Some("active") {
        return Err("starting");
    }
    let session = chat.get("session").unwrap_or(&Value::Null);
    // A persisted quota or startup hold can outlive the last live session.
    if chat.get("quota_blocked").and_then(Value::as_bool) != Some(false)
        || session
            .get("quota_blocked")
            .is_some_and(|value| !value.is_null())
        || matches!(recovery, Some("held" | "cancelled"))
    {
        return Err("blocked");
    }
    match chat.get("phase").and_then(Value::as_str) {
        Some("starting") => Err("starting"),
        Some("asleep")
            if session.is_null()
                && chat
                    .pointer("/asleep/session_id")
                    .and_then(Value::as_str)
                    .is_some() =>
        {
            Ok(Chat::Ready)
        }
        Some("not_started") if session.is_null() => Ok(Chat::Off),
        // `chat stop` retains the last snapshot, including the stop record, for status and
        // resume. A snapshot with no confirmed exit is not proof a new start would be safe.
        Some("stopped") if session.is_null() || reaped(session) => Ok(Chat::Off),
        Some("live") => {
            let status = session.get("status").and_then(Value::as_str);
            let working = status == Some("working")
                || session.get("background_pending").and_then(Value::as_bool) == Some(true);
            let goal = session.pointer("/goal/status").and_then(Value::as_str);
            let id = session.get("session_id").and_then(Value::as_str);
            if !matches!(status, Some("idle" | "working"))
                || session.get("input_blocked").and_then(Value::as_bool) != Some(false)
                || session.get("fresh").and_then(Value::as_bool) != Some(true)
                || session
                    .get("model")
                    .and_then(Value::as_str)
                    .is_none_or(|model| model.trim().is_empty())
                || chat.pointer("/bridge/connected").and_then(Value::as_bool) != Some(true)
                || id.is_none()
                || chat.pointer("/bridge/session").and_then(Value::as_str) != id
                || matches!(goal, Some("paused" | "blocked"))
            {
                return Err(if working { "busy" } else { "blocked" });
            }
            Ok(if working { Chat::Working } else { Chat::Ready })
        }
        _ => Err("blocked"),
    }
}

fn reaped(session: &Value) -> bool {
    session.get("pid").is_some_and(Value::is_null)
        && session.pointer("/stop/cleanup").is_some_and(|cleanup| {
            matches!(
                Cleanup::deserialize(cleanup),
                Ok(Cleanup::LocalReaped | Cleanup::WorkerReaped)
            )
        })
}

#[test]
fn recovery_recognizes_explicit_stop_with_a_retained_reaped_snapshot() {
    let mut view = json!({
        "phase":"stopped", "recovering":false, "quota_blocked":false,
        "recovery":{"state":"bound"}, "bridge":{"connected":false},
        "session":{
            "session_id":"saved", "pid":null, "status":"unknown",
            "input_blocked":true, "stop":{"how":"clean","cleanup":"local_reaped"}
        }
    });
    assert!(matches!(chat_state(&view), Ok(Chat::Off)));
    for (pointer, replacement) in [
        ("/session/stop/cleanup", json!("unknown")),
        ("/session/stop", Value::Null),
        ("/session/pid", json!(17)),
        ("/phase", json!("not_started")),
        ("/recovery/state", json!("cancelled")),
        ("/quota_blocked", json!(true)),
    ] {
        let mut held = view.clone();
        *held.pointer_mut(pointer).unwrap() = replacement;
        assert!(matches!(chat_state(&held), Err("blocked")), "{held}");
    }
    view["phase"] = json!("not_started");
    view["session"] = Value::Null;
    assert!(matches!(chat_state(&view), Ok(Chat::Off)));
}

#[test]
fn recovery_never_resumes_a_hold_or_an_automatic_restart() {
    let mut stopped = json!({"phase":"stopped","quota_blocked":false});
    assert!(matches!(chat_state(&stopped), Ok(Chat::Off)));
    for (key, value) in [
        ("phase", json!("held")),
        ("recovery", json!({"state":"held"})),
        ("recovery", json!({"state":"cancelled"})),
        ("recovery", json!({"state":"active"})),
        ("recovering", json!(true)),
        ("quota_blocked", json!(true)),
        ("quota_blocked", Value::Null),
        ("session", json!({"status":"working"})),
        ("session", json!({"quota_blocked":"limit"})),
    ] {
        let mut blocked = stopped.clone();
        blocked[key] = value;
        assert!(chat_state(&blocked).is_err(), "{blocked}");
    }
    stopped["phase"] = json!("asleep");
    stopped["asleep"] = json!({"session_id":"saved"});
    assert!(matches!(chat_state(&stopped), Ok(Chat::Ready)));
    stopped["quota_blocked"] = json!(true);
    assert!(matches!(chat_state(&stopped), Err("blocked")));
}

#[test]
fn only_fresh_connected_and_unblocked_sessions_can_take_input() {
    let mut chat = json!({
        "phase":"live", "quota_blocked":false,
        "bridge":{"connected":true,"session":"saved"},
        "session":{
            "session_id":"saved","status":"idle","fresh":true,
            "model":"local/test","input_blocked":false
        }
    });
    assert!(matches!(chat_state(&chat), Ok(Chat::Ready)));
    for (pointer, replacement) in [
        ("/bridge/connected", json!(false)),
        ("/bridge/session", json!("different")),
        ("/session/fresh", json!(false)),
        ("/session/model", Value::Null),
        ("/session/model", json!("  ")),
        ("/session/input_blocked", json!(true)),
        ("/session/status", json!("error")),
    ] {
        let mut blocked = chat.clone();
        *blocked.pointer_mut(pointer).unwrap() = replacement;
        assert!(matches!(chat_state(&blocked), Err("blocked")), "{blocked}");
    }
    chat["session"]["status"] = json!("working");
    assert!(matches!(chat_state(&chat), Ok(Chat::Working)));
    chat["session"]["status"] = json!("idle");
    chat["session"]["background_pending"] = json!(true);
    assert!(matches!(chat_state(&chat), Ok(Chat::Working)));
    chat["session"]["background_pending"] = json!(false);
    for goal in ["paused", "blocked"] {
        chat["session"]["goal"] = json!({"status":goal});
        assert!(matches!(chat_state(&chat), Err("blocked")));
    }
    chat["session"]["goal"] = Value::Null;
    chat["session"]["quota_blocked"] = json!("limit");
    assert!(matches!(chat_state(&chat), Err("blocked")));
}
