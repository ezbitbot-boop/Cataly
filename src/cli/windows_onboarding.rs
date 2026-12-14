//! Signed installation's private Windows Setup protocol. Configuration still runs through `setup`;
//! the GUI is an input/display surface, not a second owner-authorization or Discord implementation.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use serde_json::json;

use super::args::{Invocation, parse};
use super::client::Client;
use super::install::{block_on, register_onboarding_startup, start_onboarding_hub};
use super::{Failure, exit, out, owner_only, setup};
use crate::config::{self, Config, Destination};
use crate::jobs::{ops::recovery::find_panel, owner::health::token_path};
use crate::lanes::board::Found;
use crate::proto::method;
use crate::relay::discord::{API, Rest, Snowflake};
use crate::relay::http::Base;
use crate::sys::{fs::read_private, paths::Paths};

pub(super) fn entry(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    let sign_in = match args.next() {
        None => false,
        Some(flag) if flag == OsStr::new("--start-at-sign-in") && args.next().is_none() => true,
        _ => return ExitCode::from(exit::USAGE),
    };
    out::enable_wizard();
    match run(sign_in) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let message = match error {
                Failure::Usage(message)
                | Failure::Refused(message)
                | Failure::Status(_, message) => message,
                Failure::Client(error) => error.to_string(),
            };
            out::error_line(&crate::sys::secrets::mask(&message));
            ExitCode::from(exit::FAILED)
        }
    }
}

fn frame(kind: char, text: &str) -> Result<(), Failure> {
    out::wizard_frame(kind, text)
        .map_err(|err| Failure::Refused(format!("The setup window was disconnected: {err}")))
}

fn local_program(relative: &str) -> Result<PathBuf, Failure> {
    std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .filter(|base| base.is_absolute())
        .map(|base| base.join(relative))
        .ok_or_else(|| Failure::Refused("Cannot locate your Windows application folder.".into()))
}

fn wait_for<T>(
    input: &setup::Terminal,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, Failure> {
    block_on(async {
        tokio::select! {
            biased;
            () = input.wait_for_wizard_close() => Err(Failure::Refused("Setup was stopped.".into())),
            result = work => result.map_err(Failure::Refused),
        }
    })
}

pub(super) fn prepare_omp(
    input: &setup::Terminal,
    setting: &str,
    resolved: Option<PathBuf>,
) -> Result<Option<PathBuf>, Failure> {
    if resolved.is_some() {
        out::line("Found your existing OMP installation.");
        return Ok(resolved);
    }
    // The running installer and hub do not inherit a recent user PATH change.
    let exe = local_program(r"omp\omp.exe")?;
    let installed = exe
        .try_exists()
        .map_err(|e| Failure::Refused(e.to_string()))?;
    if installed && !exe.is_file() {
        return Err(Failure::Refused(
            "The OMP installation path is not a file.".into(),
        ));
    }
    if !installed || !(setting.eq_ignore_ascii_case("omp") || Path::new(setting) == exe) {
        let question = if installed {
            "Use local OMP? The configured program is missing. Use the existing Windows installation instead?"
        } else {
            "Install OMP? Chat requires OMP. Download and verify OMP 19.6.0 for this Windows account (331 MB)?"
        };
        match input.ask(question).as_deref() {
            Some("yes") => {}
            Some("skip") => return Ok(None),
            _ => return Err(Failure::Refused("OMP setup cancelled.".into())),
        }
    }
    if !installed {
        out::line("Downloading and verifying OMP for Windows…");
        wait_for(
            input,
            super::windows_download::install(
                "https://github.com/can1357/oh-my-pi/releases/download/v19.6.0/omp-windows-x64.exe",
                "691bdc9e554988fdaa74b6337c2f3d7873742452505c7c18a799e71667b3f4a3",
                330_727_168,
                &exe,
            ),
        )?;
    }
    out::line("Using OMP from your Windows application folder.");
    Ok(Some(exe))
}

pub(super) fn chat_catalog(
    input: &setup::Terminal,
    omp: &Path,
    selected: Option<&str>,
) -> Result<Vec<String>, Failure> {
    if selected.is_some_and(|id| !id.starts_with("openai-codex/")) {
        return Ok(Vec::new());
    }
    let models = block_on(crate::omp::usage::chat_models(omp));
    let has_chatgpt = |models: &[String]| models.iter().any(|id| id.starts_with("openai-codex/"));
    if has_chatgpt(&models) {
        out::line("ChatGPT models are already available in OMP.");
        return Ok(models);
    }
    let prompt = if models.is_empty() || selected.is_some() {
        "Chat sign-in: Sign in to ChatGPT for text chat in OMP? Voice uses a separate Codex login."
    } else {
        "Other chat models: Use the models already available in OMP or sign in with ChatGPT."
    };
    match input.ask(prompt).as_deref() {
        Some("skip") => return Ok(models),
        Some("login") => {}
        _ => return Err(Failure::Refused("Chat sign-in cancelled.".into())),
    }
    out::line("Finish signing in to ChatGPT for chat in your browser. Keep Setup open.");
    wait_for(input, super::windows_chat::sign_in(omp))?;
    let models = block_on(crate::omp::usage::chat_models(omp));
    if !has_chatgpt(&models) {
        return Err(Failure::Refused(
            "OMP did not list any ChatGPT models after sign-in. Check your account and choose Retry.".into(),
        ));
    }
    out::line("ChatGPT sign-in confirmed by the OMP model list.");
    Ok(models)
}

#[cfg(feature = "voice")]
pub(super) fn prepare_codex(input: &setup::Terminal) -> Result<bool, Failure> {
    use crate::host::voice;

    out::line("Checking Codex CLI and ChatGPT voice sign-in…");
    loop {
        match voice::codex_installed() {
            Ok(true) => break,
            Ok(false) => out::line("Codex CLI was not found for this Windows account."),
            Err(reason) => out::line(&reason),
        }
        match input.ask("Codex CLI required: Install or repair Codex yourself, then check again. Skip to keep your current voice settings.").as_deref() {
            Some("retry") => {}
            Some("skip") => return Ok(false),
            _ => return Err(Failure::Refused("Voice setup cancelled.".into())),
        }
    }
    out::line("Using your existing Codex CLI.");
    if !wait_for(input, voice::codex_signed_in())? {
        input.ask("Codex sign-in: Sign in to ChatGPT for voice in your browser. OMP chat uses a separate login.")
            .ok_or_else(|| Failure::Refused("Voice sign-in cancelled.".into()))?;
        out::line("Finish signing in to ChatGPT in your browser. Keep Setup open.");
        wait_for(input, voice::codex_sign_in())?;
    }
    out::line("Codex CLI and ChatGPT voice sign-in verified.");
    Ok(true)
}

fn run(sign_in: bool) -> Result<(), Failure> {
    let paths = Paths::from_env().map_err(|err| Failure::Refused(err.to_string()))?;
    owner_only(&paths)?;
    let words = ["setup".to_string()];
    let Invocation::Run(parsed) = parse(&words).map_err(Failure::Usage)? else {
        return Err(Failure::Usage("Invalid Windows setup request.".into()));
    };
    let input = setup::Terminal::wizard();
    if !setup::run_setup(&parsed, &paths, false, Some(&input))? {
        return Err(Failure::Refused(
            "Settings were not applied. Choose Retry when you are ready.".into(),
        ));
    }
    block_on(async {
        tokio::select! {
            biased;
            () = input.wait_for_wizard_close() => {
                Err(Failure::Refused("Discord setup was stopped.".into()))
            }
            result = finish(&paths, sign_in) => result,
        }
    })
}

async fn finish(paths: &Paths, sign_in: bool) -> Result<(), Failure> {
    let saved = config::file::snapshot(&paths.config_file).map_err(Failure::Refused)?;
    let bytes = saved.bytes.as_deref().ok_or_else(|| {
        Failure::Refused("Cataly's settings were removed during setup. Select Retry.".into())
    })?;
    let text = std::str::from_utf8(bytes).map_err(|err| Failure::Refused(err.to_string()))?;
    let cfg = config::parse(text).map_err(|err| Failure::Refused(config::describe(&err)))?;
    out::line("Starting Cataly in the background…");
    start_onboarding_hub(paths, cfg.hub.language, &saved.digest())
        .await
        .map_err(Failure::Refused)?;
    if sign_in {
        match register_onboarding_startup(paths, &cfg) {
            Ok(layout) => {
                out::line("Cataly will start when you sign in to Windows.");
                if let Err(error) = super::install::supervise_onboarding_hub(&layout) {
                    out::line(&crate::sys::secrets::mask(&error));
                    frame(
                        'N',
                        "Start at sign-in is enabled. The current hub is not monitored. Sign out and back in to start the installed version with crash recovery.",
                    )?;
                }
            }
            Err(error) => {
                out::line(&crate::sys::secrets::mask(&error));
                frame(
                    'N',
                    "Windows did not enable start at sign-in. You can try again in Cataly Setup.",
                )?;
            }
        }
    }
    if cfg.discord.home().is_none() {
        return frame(
            'W',
            "Cataly is running. No Discord home channel is configured.",
        );
    }
    out::line("Checking that the status panel was posted in Discord…");
    let panel = check_panel(paths, &cfg).await;
    frame('N', chat_notice(paths, &cfg))?;
    #[cfg(feature = "voice")]
    check_voice(paths, &cfg).await?;
    match panel {
        Ok(url) => frame('D', &url),
        Err(reason) => frame(
            'W',
            &crate::sys::secrets::mask(&format!("Cataly is running. {reason}")),
        ),
    }
}

#[cfg(feature = "voice")]
async fn check_voice(paths: &Paths, cfg: &Config) -> Result<(), Failure> {
    use crate::config::voice::VoiceConfig;

    let on = match &cfg.voice {
        VoiceConfig::Off => return Ok(()),
        VoiceConfig::Refused(_) => {
            return frame(
                'N',
                "Voice is disabled. Review the channel and provider in Setup.",
            );
        }
        VoiceConfig::On(on) => on,
    };
    let status = Client::connect(&paths.socket).and_then(|mut client| {
        client.call(
            method::STATUS,
            json!({"area": "voice"}),
            Duration::from_secs(3),
        )
    });
    let provider = on.settings.provider.name();
    let codex = on.settings.provider == cataly_voice::Provider::Codex;
    if codex {
        if !matches!(crate::host::voice::codex_signed_in().await, Ok(true)) {
            return frame(
                'N',
                "Codex voice not confirmed. Install Codex CLI separately and select Codex subscription in Setup to check your login.",
            );
        }
        frame(
            'N',
            "Codex CLI and ChatGPT voice sign-in verified. No test call was placed.",
        )?;
    }
    let ready = status.is_ok_and(|s| {
        s.get("provider").is_some_and(|value| value == provider)
            && s.get("gateway").is_some_and(|value| value == true)
            && s.get("held").is_some_and(serde_json::Value::is_null)
            && s.get("ledger_error").is_none()
            && matches!(
                s.get("state").and_then(serde_json::Value::as_str),
                Some("waiting" | "running")
            )
            && (!codex
                || s.get("codex_auto_join")
                    .is_some_and(|value| value == on.codex_auto_join))
    });
    let notice = if !ready {
        "Voice not confirmed. Check the Discord connection, voice permissions and provider in Setup."
    } else if !codex {
        "Discord voice connected. Provider key loaded locally; no billable API test was made."
    } else if on.codex_auto_join {
        "Discord voice connected. Auto-join is on when you are alone in the selected channel."
    } else {
        "Discord voice connected. Auto-join is off. Use /voice start in Discord."
    };
    frame('N', notice)
}

/// The panel is posted by a job, even if no session can take the owner's messages.
fn chat_notice(paths: &Paths, cfg: &Config) -> &'static str {
    if crate::omp::resolve(&cfg.omp.path).is_none() {
        return "Chat unavailable: OMP was not found. Reopen Setup and select Connect Discord to install OMP.";
    }
    let Some(lead) = &cfg.lead else {
        return "Chat unavailable: no model selected. Reopen Setup and select Connect Discord to sign in and choose a model.";
    };
    let status = Client::connect(&paths.socket).and_then(|mut client| {
        client.call(
            method::STATUS,
            json!({"area": "chat"}),
            Duration::from_secs(2),
        )
    });
    session_notice(status.as_ref().ok(), lead.autostart)
}

fn session_notice(status: Option<&serde_json::Value>, autostart: bool) -> &'static str {
    let phase = status.and_then(|v| v.get("phase")?.as_str());
    let ready = status.and_then(|v| v.get("session")).is_some_and(|s| {
        s.get("input_blocked").and_then(serde_json::Value::as_bool) == Some(false)
            && matches!(
                s.get("status").and_then(serde_json::Value::as_str),
                Some("idle" | "working")
            )
            && !matches!(
                s.pointer("/goal/status")
                    .and_then(serde_json::Value::as_str),
                Some("paused" | "blocked")
            )
    });
    match (phase, ready) {
        (Some("asleep"), _) | (Some("live"), true) => {
            "Send messages in the Discord home channel (normally #cataly), not the status panel in #cataly-ops."
        }
        (Some("stopped"), _) => "Chat is stopped. Run `cataly chat start` to resume it.",
        (Some("not_started"), _) if !autostart => {
            "Chat auto-start is off. Run `cataly chat start` to begin."
        }
        (Some("starting"), _) => {
            "Chat is starting. Check `cataly chat status` and use the Discord home channel (normally #cataly), not #cataly-ops."
        }
        _ => {
            "Chat is not confirmed. Run `cataly health` and `cataly chat status` before sending messages in the Discord home channel."
        }
    }
}

#[test]
fn live_chat_notice_requires_an_input_ready_session() {
    let notice = |session| session_notice(Some(&json!({"phase":"live","session":session})), true);
    assert!(notice(json!({"status":"idle","input_blocked":false})).starts_with("Send messages"));
    for session in [
        json!({"status":"error","input_blocked":true}),
        json!({"status":"idle","input_blocked":true}),
        json!({"status":"idle","input_blocked":false,"goal":{"status":"paused"}}),
    ] {
        assert!(notice(session).contains("cataly health"));
    }
}

async fn check_panel(paths: &Paths, cfg: &Config) -> Result<String, String> {
    let Some(Destination::Discord { channel }) = cfg
        .ops
        .destination
        .as_deref()
        .and_then(|name| cfg.destination(name))
    else {
        return Err("No Discord status room is configured.".into());
    };
    let path = token_path(cfg, &paths.config_file);
    let token = read_private(&path, 4096)
        .map_err(|err| err.to_string())?
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .filter(|token| !token.trim().is_empty())
        .ok_or("The Discord bot token was not saved or could not be read.")?;
    let base = cfg
        .discord
        .api_base
        .clone()
        .map_or_else(|| Base::parse(API), Ok)?;
    let rest = Rest::new(base, token.trim(), cfg.discord.guild)?;
    let channel = rest.resolve(&channel).await?;
    let room = rest
        .channel(channel)
        .await
        .map_err(|error| error.to_string())?;
    let guild = room
        .get("guild_id")
        .and_then(serde_json::Value::as_str)
        .and_then(Snowflake::parse)
        .ok_or("Discord did not identify the server for the status room.")?;
    let wait = tokio::time::timeout(Duration::from_secs(35), async {
        let mut before = None;
        loop {
            match find_panel(&rest, channel, before).await? {
                Found::Message(message) => {
                    return Ok::<_, String>(format!(
                        "https://discord.com/channels/{guild}/{channel}/{message}"
                    ));
                }
                Found::More(cursor) => {
                    before = Some(Snowflake::parse(&cursor).ok_or("Invalid panel search cursor.")?);
                }
                Found::Absent => {
                    before = None;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    })
    .await;
    match wait {
        Ok(Ok(url)) => Ok(url),
        Ok(Err(error)) => Err(format!(
            "Could not read the panel ({error}). In #cataly-ops, allow the bot to view the channel and read message history."
        )),
        Err(_) => Err(
            "The panel was not confirmed. In #cataly-ops, allow the bot to view the channel, send messages, and attach files, then choose Retry."
                .into(),
        ),
    }
}
