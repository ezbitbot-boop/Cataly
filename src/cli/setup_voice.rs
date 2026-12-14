//! A first interactive Discord setup asks which voice provider to use. Scripts retain the
//! key-based default. `--voice off` saves that choice without changing other voice settings.
//!
//! The defaults: the voice channel named by `--voice-channel`, else the server's only voice
//! channel, else the one named "General" or "일반", else a `Cataly` voice channel found or created;
//! the text channel is the lead's home channel; the models, voice and prices are the voice
//! crate's starting values for the provider (`--voice-provider openai|gemini|codex`, else the file's,
//! else `OpenAI`); the zone is the system's; the caps keep voice's defaults unless
//! `--voice-daily-minutes` or `--voice-cap-usd` says otherwise. Naming the other provider while
//! voice is on replaces the provider's models, voice and prices with that provider's starting
//! values and drops the keys only the old one takes. The provider key is the file named
//! by `--voice-key-file`, else `secrets/voice-key`. Cataly does not look for a key stored by OMP:
//! OMP keeps provider keys in its own credential store, and no public OMP command names a key file
//! without reading the key itself. Codex uses its own managed login, not an API key or USD cap.
//!
//! With voice on, a later run changes only what a voice flag names.

use std::path::{Path, PathBuf};

use super::args::Parsed;
use super::install::block_on;
use super::setup::{Item, in_file, switch};
use super::setup_discord::Discord;
use super::{Failure, setup_discord};
use crate::config;
use crate::config::file::{remove_voice_setting, set_voice_setting, toml_string};
use crate::config::voice::{API_ONLY, CODEX_VOICE};
use crate::relay::discord::Snowflake;
use crate::sys::paths::Paths;

/// The flags that change one voice setting while voice is on.
const TUNING: [&str; 6] = [
    "--voice-provider",
    "--voice-channel",
    "--voice-daily-minutes",
    "--voice-auto-join",
    "--voice-cap-usd",
    "--voice-key-file",
];
/// Starting values that are not the provider's own: a provider switch keeps them.
const CAPS: [&str; 2] = ["daily_minutes", "spending_cap_usd"];
/// Keys only `OpenAI` takes, and only Gemini; `api_base` belongs to whichever is configured.
const OPENAI_ONLY: [&str; 5] = [
    "backend_model",
    "backend_prices",
    "reasoning_effort",
    "delegation",
    "speech_price_per_minute",
];
const GEMINI_ONLY: [&str; 1] = ["live_prices"];
/// The voice channel setup creates when the server has no obvious one.
const CHANNEL: &str = "Cataly";
/// Names Discord gives a new server's voice channel.
const GENERAL: [&str; 2] = ["General", "일반"];
const SECTION: &str = "voice";

#[cfg(unix)]
const KEY_PROTECTION: &str = "chmod 600";
#[cfg(windows)]
const KEY_PROTECTION: &str = "owner-only Windows permissions";

/// What is left for after the owner's yes: a voice channel to create and the text channel, which
/// is the lead's home channel once the Discord channels are settled.
pub(super) struct Pending {
    create: Option<String>,
    text_channel: bool,
    new_key: Option<(PathBuf, String)>,
}

/// Both interactive surfaces require a choice, even with a key on disk.
#[cfg(feature = "voice")]
fn wizard(
    term: &super::setup::Terminal,
    paths: &Paths,
    planned: &config::Config,
    text: String,
    discord: Option<&Discord>,
    items: &mut Vec<Item>,
) -> Result<(String, Option<Pending>), Failure> {
    use super::args::{Invocation, parse};
    use super::out;

    let cancelled = || Failure::Refused("Voice setup cancelled.".into());
    let provider = loop {
        let choice = term
            .ask(
                "Discord voice: 1 OpenAI API, 2 Gemini API, 3 Codex subscription, 0 off. \
                 Blank: keep current setting (off if new).",
            )
            .ok_or_else(cancelled)?;
        match choice.to_ascii_lowercase().as_str() {
            "" => {
                describe_current(&text, planned, items);
                return Ok((text, None));
            }
            "0" | "off" => break None,
            "1" | "openai" => break Some("openai"),
            "2" | "gemini" => break Some("gemini"),
            "3" | "codex" => break Some("codex"),
            _ => out::line("Choose 1, 2, 3, 0 or leave blank."),
        }
    };
    let Some(provider) = provider else {
        return turn_off(text, items);
    };
    #[cfg(windows)]
    if provider == "codex"
        && out::wizard_active()
        && !super::windows_onboarding::prepare_codex(term)?
    {
        describe_current(&text, planned, items);
        return Ok((text, None));
    }
    let mut words = vec!["setup".into(), "--voice-provider".into(), provider.into()];
    for (flag, prompt) in [
        (
            "--voice-channel",
            "Voice channel name or ID. Blank: use the saved channel or choose automatically.",
        ),
        (
            "--voice-daily-minutes",
            "Daily call limit in minutes (1-1440). Blank: keep current or default.",
        ),
        if provider == "codex" {
            (
                "--voice-auto-join",
                "Codex auto-join: on or off. Start a conversation when you join alone? \
                 Calls use your subscription quota. Blank: keep current setting (manual if new).",
            )
        } else {
            (
                "--voice-cap-usd",
                "Daily spending limit in USD. Blank: keep current or default.",
            )
        },
    ] {
        let answer = term.ask(prompt).ok_or_else(cancelled)?;
        if !answer.is_empty() {
            words.extend([flag.into(), answer]);
        }
    }
    let mode = if provider == "codex" {
        Mode::Enable
    } else {
        let (path, exists) = wizard_key(&text, &default_key(paths), provider)?;
        if exists {
            crate::relay::intake::read_secret(&path).map_err(Failure::Refused)?;
            words.extend(["--voice-key-file".into(), path.display().to_string()]);
            Mode::Enable
        } else {
            let key = term
                .hidden(&format!(
                    "Paste your {provider} voice API key. Blank: skip voice changes."
                ))
                .ok_or_else(cancelled)?;
            if key.is_empty() {
                describe_current(&text, planned, items);
                return Ok((text, None));
            }
            if key.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(Failure::Refused("Enter a single voice API key.".into()));
            }
            Mode::NewKey(path, key)
        }
    };
    let Invocation::Run(p) = parse(&words).map_err(Failure::Usage)? else {
        return Err(Failure::Usage("Invalid voice request.".into()));
    };
    turn_on(&p, paths, planned, text, discord, items, mode)
}

/// A custom endpoint must name its own existing key. Never offer it a retained
/// provider key. Switching providers removes the old endpoint in `switched`.
#[cfg(feature = "voice")]
fn wizard_key(text: &str, default: &Path, provider: &str) -> Result<(PathBuf, bool), Failure> {
    let dedicated = default.with_file_name(format!("voice-key-{provider}"));
    let exists = |p: &Path| p.try_exists().map_err(|e| Failure::Refused(e.to_string()));
    let settings = table(text);
    if provider_in(&settings) == Some(provider) {
        let explicit = configured_key(&settings)?;
        if settings.contains_key("api_base") {
            let path = explicit.ok_or_else(|| {
                Failure::Refused("Custom voice endpoint: set [voice] key_file explicitly.".into())
            })?;
            if !exists(path)? {
                return Err(Failure::Refused(
                    "Custom voice endpoint: key_file must name an existing private key file."
                        .into(),
                ));
            }
            return Ok((path.to_path_buf(), true));
        }
        let path = explicit.unwrap_or(default);
        if exists(path)? {
            return Ok((path.to_path_buf(), true));
        }
    }
    let found = exists(&dedicated)?;
    Ok((dedicated, found))
}

#[cfg_attr(not(feature = "voice"), derive(Clone, Copy))]
enum Mode {
    Tune,
    Enable,
    #[cfg(feature = "voice")]
    NewKey(PathBuf, String),
}

/// Plan the requested voice settings in memory and show them before confirmation.
pub(super) fn decide(
    p: &Parsed,
    paths: &Paths,
    planned: &config::Config,
    text: String,
    discord: Option<&Discord>,
    items: &mut Vec<Item>,
    term: Option<&super::setup::Terminal>,
) -> Result<(String, Option<Pending>), Failure> {
    let flag = switch(p, "--voice")?;
    if p.value("--voice-auto-join").is_some() && provider(p, &table(&text))? != "codex" {
        return Err(Failure::Usage(
            "--voice-auto-join requires --voice-provider codex or a saved Codex provider".into(),
        ));
    }
    let tuned: Vec<&str> = TUNING
        .iter()
        .copied()
        .filter(|f| p.value(f).is_some())
        .collect();
    let on = enabled(&text);
    let first_discord = cfg!(feature = "voice")
        && discord.is_some()
        && planned.discord.owner.is_none()
        && planned.discord.guild.is_none()
        && planned.discord.channels.is_empty()
        && !in_file(&text, SECTION, "enabled");
    if let Some(term) = term
        && (super::out::wizard_active()
            || (first_discord && !p.flag("--yes") && flag.is_none() && tuned.is_empty()))
    {
        #[cfg(feature = "voice")]
        return wizard(term, paths, planned, text, discord, items);
        #[cfg(not(feature = "voice"))]
        {
            let _ = term;
            return Ok((text, None));
        }
    }
    if flag.is_none() && first_discord {
        let selected = provider(p, &table(&text))?;
        if selected != "codex"
            && p.value("--voice-key-file").is_none()
            && !in_file(&text, SECTION, "key_file")
            && matches!(default_key(paths).try_exists(), Ok(false))
        {
            // Tuning is not a request to enable voice, but invalid tuning must still fail.
            let gemini = selected == "gemini";
            let _ = caps(p)?;
            if p.value("--voice-channel").is_some()
                && let Some(d) = discord
            {
                channel(p, &text, d, true)?;
            }
            let (whose, provider_arg) = if gemini {
                ("Gemini", " --voice-provider gemini")
            } else if p.value("--voice-provider").is_some() {
                ("OpenAI", " --voice-provider openai")
            } else {
                ("OpenAI", "")
            };
            let other = if tuned.iter().any(|f| *f != "--voice-provider") {
                " (repeat your other voice options)"
            } else {
                ""
            };
            items.push(Item::new(
                "voice",
                format!(
                    "not enabled: save your {whose} key in secrets/voice-key ({KEY_PROTECTION}), \
                     then run `cataly setup --voice on{provider_arg}`{other}; text chat is ready without it"
                ),
                false,
            ));
            return Ok((text, None));
        }
        if !tuned.is_empty() {
            return turn_on(p, paths, planned, text, discord, items, Mode::Enable);
        }
        // Voice turns on by itself here, so what stops it (a loose key file, a bot that cannot
        // join the voice channel) is shown and the text setup goes on; `--voice on` still fails.
        let (kept, told) = (text.clone(), items.len());
        return match turn_on(p, paths, planned, text, discord, items, Mode::Enable) {
            Err(Failure::Refused(why)) => {
                items.truncate(told);
                items.push(Item::new(
                    "voice",
                    format!("not enabled: {why}; text chat is ready without it"),
                    false,
                ));
                Ok((kept, None))
            }
            other => other,
        };
    }
    if let Some(first) = tuned.first()
        && (flag == Some(false) || (flag.is_none() && !on))
    {
        return Err(Failure::Usage(format!(
            "{first}: voice is off; add --voice on"
        )));
    }
    match flag {
        Some(false) => turn_off(text, items),
        Some(true) => turn_on(p, paths, planned, text, discord, items, Mode::Enable),
        None if !tuned.is_empty() => turn_on(p, paths, planned, text, discord, items, Mode::Tune),
        None => {
            describe_current(&text, planned, items);
            Ok((text, None))
        }
    }
}

fn turn_off(mut text: String, items: &mut Vec<Item>) -> Result<(String, Option<Pending>), Failure> {
    let change = enabled(&text) || !in_file(&text, SECTION, "enabled");
    if change {
        text = set_voice_setting(&text, "enabled", "false").map_err(Failure::Refused)?;
    }
    items.push(Item::new(
        "voice",
        "off (the other [voice] keys are kept)",
        change,
    ));
    Ok((text, None))
}

/// `--voice on` (`fill`), or a voice flag while voice is on.
fn turn_on(
    p: &Parsed,
    paths: &Paths,
    planned: &config::Config,
    mut text: String,
    discord: Option<&Discord>,
    items: &mut Vec<Item>,
    mode: Mode,
) -> Result<(String, Option<Pending>), Failure> {
    let fill = !matches!(mode, Mode::Tune);
    let settings = table(&text);
    let selected = provider(p, &settings)?;
    let gemini = selected == "gemini";
    let codex = selected == "codex";
    let auto_join = switch(p, "--voice-auto-join")?;
    if codex && (p.value("--voice-key-file").is_some() || p.value("--voice-cap-usd").is_some()) {
        return Err(Failure::Usage(
            "--voice-key-file and --voice-cap-usd are for API voice providers only".into(),
        ));
    }
    // A switch whenever the flag names another provider than the file's (absent means OpenAI);
    // a value voice would refuse is replaced too.
    let configured = provider_in(&settings);
    let switching = configured != Some(selected);
    let old_codex = configured == Some("codex");
    let starting = starting_provider(selected)?;
    let Some(d) = discord else {
        return Err(Failure::Refused(
            "voice calls take place in Discord; set Discord up first (`cataly setup`)".into(),
        ));
    };
    let before = text.clone();
    let (key, new_key) = match mode {
        #[cfg(feature = "voice")]
        Mode::NewKey(path, value) => (Some(path.clone()), Some((path, value))),
        _ if codex => (None, None),
        Mode::Enable | Mode::Tune => (
            key_file(p, paths, &settings, fill || old_codex, gemini)?,
            None,
        ),
    };
    if fill && !enabled(&text) {
        text = set_voice_setting(&text, "enabled", "true").map_err(Failure::Refused)?;
    }
    let chosen = channel(p, &text, d, fill)?;
    // The bot must be able to join before voice is turned on or moved to another channel.
    if fill || p.value("--voice-channel").is_some() {
        let (id, shown) = match &chosen {
            Channel::Keep => {
                let set = settings
                    .get("voice_channel")
                    .and_then(toml::Value::as_str)
                    .map(str::trim)
                    .and_then(Snowflake::parse);
                (set, set.map_or_else(String::new, |s| s.to_string()))
            }
            Channel::Found(id) => (Some(*id), id.to_string()),
            Channel::Create(name) => (None, name.clone()),
        };
        block_on(d.voice_access(id, &shown)).map_err(Failure::Refused)?;
    }
    let create = match chosen {
        Channel::Keep => None,
        Channel::Found(id) => {
            text = set_voice_setting(&text, "voice_channel", &toml_string(&id.to_string()))
                .map_err(Failure::Refused)?;
            None
        }
        Channel::Create(name) => Some(name),
    };
    text = apply_provider_defaults(text, selected, switching, old_codex, fill, starting)
        .map_err(Failure::Refused)?;
    if let Some(auto_join) = auto_join {
        text = set_voice_setting(&text, "codex_auto_join", &auto_join.to_string())
            .map_err(Failure::Refused)?;
    }
    // The caps the flags name replace whatever the file says.
    let (minutes, usd) = caps(p)?;
    if let Some(minutes) = minutes {
        text = set_voice_setting(&text, "daily_minutes", &minutes.to_string())
            .map_err(Failure::Refused)?;
    }
    if let Some(usd) = usd {
        text = set_voice_setting(&text, "spending_cap_usd", &format!("{usd:?}"))
            .map_err(Failure::Refused)?;
    }
    if let Some(path) = key {
        text = set_voice_setting(&text, "key_file", &toml_string(&path.display().to_string()))
            .map_err(Failure::Refused)?;
    }
    let text_channel = !in_file(&text, SECTION, "text_channel");
    let fills = text != before || create.is_some() || text_channel || new_key.is_some();
    let cost_change = access_settings(&before) != access_settings(&text);
    describe(&text, planned, create.as_deref(), items, fills, cost_change);
    Ok((
        text,
        Some(Pending {
            create,
            text_channel,
            new_key,
        }),
    ))
}

fn apply_provider_defaults(
    mut text: String,
    selected: &str,
    switching: bool,
    old_codex: bool,
    fill: bool,
    starting: Vec<(&'static str, String)>,
) -> Result<String, String> {
    if switching {
        text = if selected == "codex" {
            switched_to_codex(text)
        } else {
            if old_codex {
                text = remove_voice_setting(&text, "transport")?;
                text = remove_voice_setting(&text, "codex_auto_join")?;
            }
            switched(text, selected == "gemini", &starting)
        }?;
    }
    if fill {
        for (k, v) in starting {
            if !in_file(&text, SECTION, k) {
                text = set_voice_setting(&text, k, &v)?;
            }
        }
        if !in_file(&text, SECTION, "zone") {
            text = set_voice_setting(&text, "zone", &toml_string(&zone()))?;
        }
    }
    Ok(text)
}

fn access_settings(text: &str) -> [Option<toml::Value>; 5] {
    let v = table(text);
    [
        "provider",
        "daily_minutes",
        "codex_auto_join",
        "spending_cap_usd",
        "key_file",
    ]
    .map(|k| v.get(k).cloned())
}

fn describe_current(text: &str, planned: &config::Config, items: &mut Vec<Item>) {
    if enabled(text) {
        describe(text, planned, None, items, false, false);
    } else {
        items.push(Item::new(
            "voice",
            if super::out::wizard_active() {
                "Discord voice calls are off."
            } else {
                "off: `--voice on` adds Discord voice calls using an API key or Codex login"
            },
            false,
        ));
    }
}

/// The two summary lines of voice that is on.
fn describe(
    text: &str,
    planned: &config::Config,
    create: Option<&str>,
    items: &mut Vec<Item>,
    change: bool,
    cost_change: bool,
) {
    let v = table(text);
    let shown = |key: &str| match v.get(key) {
        Some(toml::Value::String(s)) => s.clone(),
        Some(toml::Value::Integer(i)) => i.to_string(),
        Some(toml::Value::Float(f)) => format!("{f:?}"),
        Some(_) => "?".to_string(),
        None => "the default".to_string(),
    };
    let channel = create.map_or_else(
        || format!("voice channel {}", shown("voice_channel")),
        |name| format!("voice channel {name} (to create)"),
    );
    let home = if v.contains_key("text_channel") {
        format!("#{}", shown("text_channel"))
    } else {
        planned
            .discord
            .home()
            .map_or_else(|| format!("#{}", setup_discord::LEAD), |h| format!("#{h}"))
    };
    let provider = provider_in(&v);
    let gemini = provider == Some("gemini");
    let codex = provider == Some("codex");
    let models = if codex {
        "Codex subscription".into()
    } else if gemini {
        format!(
            "gemini, models {} / {}",
            shown("speech_model"),
            shown("summary_model")
        )
    } else {
        format!(
            "models {} / {} / {}",
            shown("speech_model"),
            shown("backend_model"),
            shown("summary_model")
        )
    };
    items.push(Item::new(
        "voice",
        format!(
            "on: {channel}, its text in {home}; {models}, voice {}",
            shown("voice")
        ),
        change,
    ));
    let minutes = shown("daily_minutes");
    if codex {
        let join = if v.get("codex_auto_join").and_then(toml::Value::as_bool) == Some(true) {
            "auto-join on: conversation when you join alone"
        } else {
            "auto-join off: start manually with `/voice start`"
        };
        items.push(Item::new(
            "voice access",
            format!(
                "{join}; calls use your subscription quota; requires `codex login` with a ChatGPT \
                 account on this host; no API key; capped at {minutes} minutes a day"
            ),
            cost_change,
        ));
        return;
    }
    let usd = shown("spending_cap_usd");
    let key = v
        .get("key_file")
        .and_then(toml::Value::as_str)
        .unwrap_or("secrets/voice-key");
    let (owner, list) = if gemini {
        ("Gemini", "Google's Gemini API")
    } else {
        ("OpenAI", "OpenAI's")
    };
    items.push(Item::new(
        "voice cost",
        format!(
            "calls cost money on your {owner} key ({key}); capped at {minutes} minutes and {usd} \
             USD a day; check the prices in [voice] against {list} price list"
        ),
        cost_change,
    ));
}

fn provider_name(raw: &str) -> Option<&'static str> {
    let name = raw.trim();
    ["openai", "gemini", "codex"]
        .into_iter()
        .find(|p| name.eq_ignore_ascii_case(p))
}

/// Only an absent provider defaults to `OpenAI`. A malformed value needs a switch to repair it.
fn provider_in(settings: &toml::Table) -> Option<&'static str> {
    match settings.get("provider") {
        None => Some("openai"),
        Some(value) => provider_name(value.as_str()?),
    }
}

/// Which provider the run selects: `--voice-provider`, else what the file says.
fn provider(p: &Parsed, settings: &toml::Table) -> Result<&'static str, Failure> {
    p.value("--voice-provider")
        .map_or_else(|| provider_in(settings), provider_name)
        .ok_or_else(|| Failure::Usage("--voice-provider: expected openai, gemini or codex".into()))
}

/// The caps named by the flags, validated even when a first setup has no default key.
fn caps(p: &Parsed) -> Result<(Option<u32>, Option<f64>), Failure> {
    let minutes = p
        .value("--voice-daily-minutes")
        .map(|v| {
            v.trim()
                .parse::<u32>()
                .ok()
                .filter(|m| (1..=24 * 60).contains(m))
                .ok_or_else(|| Failure::Usage("--voice-daily-minutes: expected 1-1440".into()))
        })
        .transpose()?;
    let usd = p
        .value("--voice-cap-usd")
        .map(|v| {
            v.trim()
                .parse::<f64>()
                .ok()
                .filter(|u| u.is_finite() && *u > 0.0)
                .ok_or_else(|| Failure::Usage("--voice-cap-usd: expected USD above 0".into()))
        })
        .transpose()?;
    Ok((minutes, usd))
}

/// Moves the file's voice to the other provider: its models, voice and prices become that
/// provider's starting values, and what only the old provider takes goes, its API address and a
/// transport Gemini cannot use included. Caps, channels and the key file stay. A key may be
/// written in `[voice]` or as its own `[voice.<key>]` table; its source spelling is respected.
fn switched(
    mut text: String,
    gemini: bool,
    starting: &[(&'static str, String)],
) -> Result<String, String> {
    let name = if gemini { "gemini" } else { "openai" };
    text = set_voice_setting(&text, "provider", &toml_string(name))?;
    let old: &[&str] = if gemini { &OPENAI_ONLY } else { &GEMINI_ONLY };
    for key in old.iter().chain(&["api_base"]) {
        text = remove_voice_setting(&text, key)?;
    }
    if gemini
        && table(&text)
            .get("transport")
            .and_then(toml::Value::as_str)
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("webrtc"))
    {
        text = remove_voice_setting(&text, "transport")?;
    }
    for (k, v) in starting.iter().filter(|(k, _)| !CAPS.contains(k)) {
        text = set_voice_setting(&text, k, v)?;
    }
    Ok(text)
}

fn switched_to_codex(mut text: String) -> Result<String, String> {
    for key in API_ONLY.iter().chain(&["transport"]) {
        text = remove_voice_setting(&text, key)?;
    }
    text = set_voice_setting(&text, "provider", &toml_string("codex"))?;
    set_voice_setting(&text, "voice", &toml_string(CODEX_VOICE))
}

/// After the owner's yes and once the Discord channels are settled: creates the voice channel if
/// one is to be made, sets the text channel to the lead's home channel, and checks that voice
/// would start with what is written.
pub(super) fn apply(pending: &Pending, d: &Discord, mut text: String) -> Result<String, String> {
    if let Some(name) = &pending.create {
        let id = block_on(d.create_voice(name))?;
        text = set_voice_setting(&text, "voice_channel", &toml_string(&id.to_string()))?;
    }
    let config = config::parse(&text).map_err(|e| config::describe(&e))?;
    if pending.text_channel {
        let home = config
            .discord
            .home()
            .ok_or("Cataly has no home channel for the call's text; run setup again")?;
        text = set_voice_setting(&text, "text_channel", &toml_string(&home.to_string()))?;
    }
    let config = config::parse(&text).map_err(|e| config::describe(&e))?;
    if let config::voice::VoiceConfig::Refused(errors) = &config.voice {
        return Err(format!(
            "voice would not start ({}); nothing was enabled",
            config::describe(errors)
        ));
    }
    if let Some((path, key)) = &pending.new_key {
        crate::sys::fs::create_atomic(path, key.as_bytes()).map_err(|e| e.to_string())?;
    }
    Ok(text)
}

/// The voice channel to use.
enum Channel {
    /// The file names one and no flag asks for another.
    Keep,
    Found(Snowflake),
    Create(String),
}

fn channel_flag(p: &Parsed) -> Option<&str> {
    p.value("--voice-channel").map(str::trim)
}

fn channel(p: &Parsed, text: &str, d: &Discord, fill: bool) -> Result<Channel, Failure> {
    let flag = channel_flag(p);
    if flag.is_none() && (!fill || in_file(text, SECTION, "voice_channel")) {
        return Ok(Channel::Keep);
    }
    let all = block_on(d.voice_channels()).map_err(Failure::Refused)?;
    let named = |name: &str| -> Vec<Snowflake> {
        let exact: Vec<Snowflake> = all
            .iter()
            .filter(|(_, n)| n == name)
            .map(|(id, _)| *id)
            .collect();
        if exact.is_empty() {
            all.iter()
                .filter(|(_, n)| n.to_lowercase() == name.to_lowercase())
                .map(|(id, _)| *id)
                .collect()
        } else {
            exact
        }
    };
    let several = |name: &str, n: usize| {
        Failure::Refused(format!(
            "{n} voice channels are named {name}; name one with --voice-channel <id>"
        ))
    };
    if let Some(wanted) = flag {
        if let Some(id) = Snowflake::parse(wanted) {
            return if all.iter().any(|(c, _)| *c == id) {
                Ok(Channel::Found(id))
            } else {
                Err(Failure::Refused(format!(
                    "--voice-channel: {} has no voice channel {id}",
                    d.server
                )))
            };
        }
        return match named(wanted).as_slice() {
            [] => Ok(Channel::Create(wanted.to_string())),
            [one] => Ok(Channel::Found(*one)),
            more => Err(several(wanted, more.len())),
        };
    }
    if let [(only, _)] = all.as_slice() {
        return Ok(Channel::Found(*only));
    }
    let general: Vec<Snowflake> = GENERAL.iter().flat_map(|g| named(g)).collect();
    if let [one] = general.as_slice() {
        return Ok(Channel::Found(*one));
    }
    match named(CHANNEL).as_slice() {
        [] => Ok(Channel::Create(CHANNEL.to_string())),
        [one] => Ok(Channel::Found(*one)),
        more => Err(several(CHANNEL, more.len())),
    }
}

/// The runtime uses this exact absolute path, including any spaces in the filename.
fn configured_key(settings: &toml::Table) -> Result<Option<&Path>, Failure> {
    let Some(value) = settings.get("key_file") else {
        return Ok(None);
    };
    value
        .as_str()
        .map(Path::new)
        .filter(|p| p.is_absolute())
        .map(Some)
        .ok_or_else(|| Failure::Refused("[voice] key_file must be an absolute path.".into()))
}

/// The key file to write, if one is to be written. Turning voice on needs the file to exist,
/// owner-only; without one the run stops here, before anything is enabled.
fn key_file(
    p: &Parsed,
    paths: &Paths,
    settings: &toml::Table,
    fill: bool,
    gemini: bool,
) -> Result<Option<PathBuf>, Failure> {
    let whose = if gemini { "Gemini" } else { "OpenAI" };
    if let Some(flag) = p.value("--voice-key-file") {
        let path = std::path::absolute(flag)
            .map_err(|e| Failure::Usage(format!("--voice-key-file: {e}")))?;
        check_key(&path, whose)?;
        return Ok(Some(path));
    }
    if !fill {
        return Ok(None);
    }
    if let Some(set) = configured_key(settings)? {
        check_key(set, whose)?;
        return Ok(None);
    }
    let default = default_key(paths);
    check_key(&default, whose)?;
    Ok(Some(default))
}

fn default_key(paths: &Paths) -> PathBuf {
    paths
        .config_file
        .parent()
        .unwrap_or(Path::new("/"))
        .join("secrets/voice-key")
}

fn check_key(path: &Path, whose: &str) -> Result<(), Failure> {
    let shown = path.display();
    #[cfg(unix)]
    let checked = match std::fs::symlink_metadata(path) {
        Ok(meta) => crate::sys::fs::check_private_file(path, &meta)
            .map(|()| true)
            .map_err(|e| e.to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("cannot inspect {shown}: {e}")),
    };
    #[cfg(windows)]
    let checked = crate::sys::fs::open_checked_private(path)
        .map(|file| file.is_some())
        .map_err(|e| e.to_string());
    match checked {
        Ok(true) => Ok(()),
        Ok(false) => Err(Failure::Refused(format!(
            "no voice key: save your {whose} API key in {shown} ({KEY_PROTECTION}), or name another \
             file with --voice-key-file <path>, then run `cataly setup --voice on` again; voice was \
             not enabled"
        ))),
        Err(e) => Err(Failure::Refused(format!(
            "{e}; save your {whose} API key there with {KEY_PROTECTION}, then run setup again"
        ))),
    }
}

/// Whether the file turns voice on.
fn enabled(text: &str) -> bool {
    table(text)
        .get("enabled")
        .and_then(toml::Value::as_bool)
        .unwrap_or(false)
}

/// The `[voice]` table of the file.
fn table(text: &str) -> toml::Table {
    toml::from_str::<toml::Table>(text)
        .ok()
        .and_then(|t| t.get(SECTION)?.as_table().cloned())
        .unwrap_or_default()
}

/// The system's IANA time zone, else UTC.
fn zone() -> String {
    let system = jiff::tz::TimeZone::system();
    system
        .iana_name()
        .filter(|z| jiff::tz::TimeZone::get(z).is_ok())
        .unwrap_or("UTC")
        .to_string()
}

/// The starting models, voice, prices and caps of `OpenAI` or Gemini, rendered as TOML.
#[cfg(feature = "voice")]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the same signature as the build without voice, which refuses"
)]
fn starting(gemini: bool) -> Result<Vec<(&'static str, String)>, Failure> {
    use cataly_voice::settings::{defaults, starting as s};
    use cataly_voice::{LivePrices, Prices};
    let prices = |p: Prices| {
        format!(
            "{{ input = {:?}, cached_input = {:?}, cache_write = {:?}, output = {:?} }}",
            p.input, p.cached_input, p.cache_write, p.output
        )
    };
    let live = |p: LivePrices| {
        format!(
            "{{ text_input = {:?}, audio_input = {:?}, text_output = {:?}, audio_output = {:?} }}",
            p.text_input, p.audio_input, p.text_output, p.audio_output
        )
    };
    let mut values = if gemini {
        vec![
            ("provider", toml_string("gemini")),
            ("speech_model", toml_string(s::gemini::SPEECH_MODEL)),
            ("summary_model", toml_string(s::gemini::SUMMARY_MODEL)),
            ("voice", toml_string(s::gemini::VOICE)),
            ("live_prices", live(s::gemini::LIVE_PRICES)),
            ("summary_prices", prices(s::gemini::SUMMARY_PRICES)),
            ("search_price", format!("{:?}", s::gemini::SEARCH_PRICE)),
        ]
    } else {
        vec![
            ("speech_model", toml_string(s::SPEECH_MODEL)),
            ("backend_model", toml_string(s::BACKEND_MODEL)),
            ("summary_model", toml_string(s::SUMMARY_MODEL)),
            ("voice", toml_string(s::VOICE)),
            ("backend_prices", prices(s::BACKEND_PRICES)),
            ("summary_prices", prices(s::SUMMARY_PRICES)),
            ("search_price", format!("{:?}", s::SEARCH_PRICE)),
            (
                "speech_price_per_minute",
                format!("{:?}", s::SPEECH_PRICE_PER_MINUTE),
            ),
        ]
    };
    values.push((
        "daily_minutes",
        (defaults::DAILY_CAP.as_secs() / 60).to_string(),
    ));
    values.push((
        "spending_cap_usd",
        format!("{:?}", defaults::SPENDING_CAP_USD),
    ));
    Ok(values)
}

#[cfg(not(feature = "voice"))]
fn starting(_gemini: bool) -> Result<Vec<(&'static str, String)>, Failure> {
    Err(Failure::Refused(
        "this cataly is built without voice; install a release with voice, then \
         `cataly setup --voice on`"
            .into(),
    ))
}

fn starting_provider(selected: &str) -> Result<Vec<(&'static str, String)>, Failure> {
    #[cfg(feature = "voice")]
    if selected == "codex" {
        let minutes = cataly_voice::settings::defaults::DAILY_CAP.as_secs() / 60;
        return Ok(vec![
            ("provider", toml_string("codex")),
            ("voice", toml_string(CODEX_VOICE)),
            ("daily_minutes", minutes.to_string()),
        ]);
    }
    starting(selected == "gemini")
}

#[cfg(all(test, feature = "voice"))]
mod tests {
    use super::*;

    #[test]
    fn wizard_never_supplies_a_retained_key_to_a_custom_endpoint() {
        let dir = crate::sys::fs::tests::scratch("voice-keys");
        let default = dir.join("voice-key");
        let retained = dir.join("voice-key-openai");
        let gemini = dir.join("voice-key-gemini");
        for path in [&default, &retained, &gemini] {
            crate::sys::fs::create_atomic(path, b"test").unwrap();
        }
        let custom = "[voice]\napi_base = 'https://voice.example'\n";
        let missing = format!("{custom}key_file = '{}'\n", dir.join("missing").display());
        for text in [custom, &missing] {
            assert!(wizard_key(text, &default, "openai").is_err());
            assert_eq!(
                wizard_key(text, &default, "gemini").ok(),
                Some((gemini.clone(), true))
            );
        }
        let explicit = format!("{custom}key_file = '{}'\n", retained.display());
        assert_eq!(
            wizard_key(&explicit, &default, "openai").ok(),
            Some((retained, true))
        );
    }

    #[test]
    fn switching_to_codex_keeps_the_channels_and_minutes_but_drops_api_settings() {
        let text = r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000004"]
[voice]
enabled = true
provider = "gemini"
voice_channel = "100000000000000003"
text_channel = "100000000000000004"
voice = "Kore"
transport = "websocket"
spending_cap_usd = 2.0
speech_model = "gemini"
key_file = "/private/api-key"
daily_minutes = 21
preferences = "brief"
[voice.live_prices]
text_input = 0.5
"#;
        let switched = switched_to_codex(text.into()).unwrap();
        assert!(
            API_ONLY
                .iter()
                .all(|key| !table(&switched).contains_key(*key))
        );
        let cfg = config::parse(&switched).unwrap();
        let config::voice::VoiceConfig::On(on) = cfg.voice else {
            panic!("switched config must be usable");
        };
        assert_eq!(on.settings.provider, cataly_voice::Provider::Codex);
        assert_eq!(on.settings.voice, "cove");
        assert_eq!(on.settings.text_channel, 100_000_000_000_000_004);
        assert_eq!(on.settings.daily_cap.as_secs(), 1_260);
        assert_eq!(on.settings.preferences, "brief");
        assert!(on.key_file.is_none());
    }

    /// A switch replaces a key whether `[voice]` sets it or its own table does, replaces a
    /// provider value voice refuses, and leaves valid TOML with the caps and other sections kept.
    #[test]
    fn a_switch_replaces_keys_in_either_form() {
        let text = "[voice]\nenabled = true\nprovider = \"bard\"\nspeech_model = \"gpt-live-1\"\n\
            backend_model = \"gpt-5.6-luna\"\napi_base = \"https://api.openai.com\"\n\
            delegation = \"client\"\n\
            transport = \"webrtc\"\ndaily_minutes = 10\n\n[voice.backend_prices]\ninput = 0.25\n\
            cached_input = 0.025\ncache_write = 0.3\noutput = 2.0\n\n[voice.summary_prices]\n\
            input = 1.0\ncached_input = 1.0\ncache_write = 1.0\noutput = 1.0\n\n[other]\nx = 1\n";
        let Ok(values) = starting(true) else {
            panic!("a voice build has starting values");
        };
        let out = switched(text.to_string(), true, &values).unwrap();
        let parsed: toml::Table = toml::from_str(&out).expect("valid TOML");
        let v = parsed["voice"].as_table().unwrap();
        assert_eq!(v["provider"].as_str(), Some("gemini"));
        for key in [
            "backend_model",
            "backend_prices",
            "api_base",
            "transport",
            "delegation",
        ] {
            assert!(!v.contains_key(key), "{key} left in:\n{out}");
        }
        assert_eq!(v["summary_prices"]["output"].as_float(), Some(2.5));
        assert_eq!(v["speech_model"].as_str(), Some("gemini-4-live"));
        assert!(v.contains_key("live_prices"));
        assert_eq!(v["daily_minutes"].as_integer(), Some(10));
        assert_eq!(parsed["other"]["x"].as_integer(), Some(1));
    }

    #[test]
    fn a_switch_preserves_quoted_voice_source() {
        for (text, kept) in [
            (
                "[\"vo\\u0069ce\"] # voice settings\n'enabled' = true\n'provider' = 'openai'\n\
                 \"backend_model\" = '''old-model\n[other]\n''' # old model\n\
                 'api_base' = 'https://example.com'\n\"transport\" = 'webrtc'\n\
                 'daily_minutes' = 10 # cap\npreferences = '''hello\n[voice]\nworld'''\n\
                 [\"voice\" . 'backend_prices'] # old prices\ninput = 1.0\n\
                 [\"voice\" . 'summary_prices'] # summary prices\noutput = 1.0\n\
                 [other] # other settings\nbackend_model = 'unrelated'\n",
                "'daily_minutes' = 10 # cap",
            ),
            (
                "'voice' = {\n    'enabled' = true,\n    'provider' = 'openai',\n\
                 \"backend_model\" = '''old-model\nline two''' # old model\n    ,\n\
                 'api_base' = 'https://example.com',\n\"transport\" = 'webrtc',\n\
                 'backend_prices' = { input = 1.0 },\n'summary_prices' = { output = 1.0 },\n\
                 'daily_minutes' = 10, # cap\npreferences = '''hello\n[voice]\nworld''',\n\
                 } # voice settings\n[other] # other settings\nbackend_model = 'unrelated'\n",
                "'daily_minutes' = 10, # cap",
            ),
            (
                "'voice'.enabled = true # voice settings\n'voice'.'provider' = 'openai'\n\
                 'voice'.\"backend_model\" = '''old-model\nline two''' # old model\n\
                 'voice'.'api_base' = 'https://example.com'\n'voice'.\"transport\" = 'webrtc'\n\
                 'voice'.'backend_prices'.input = 1.0\n'voice'.'summary_prices'.output = 1.0\n\
                 'voice'.'daily_minutes' = 10 # cap\n'voice'.preferences = '''hello\n[voice]\nworld'''\n\
                 [other] # other settings\nbackend_model = 'unrelated'\n",
                "'voice'.'daily_minutes' = 10 # cap",
            ),
        ] {
            let header = text.contains("[\"vo\\u0069ce\"]");
            let text = text.replace('\n', "\r\n");
            let gemini = switched(text, true, &starting(true).ok().unwrap()).unwrap();
            let openai = switched(gemini.clone(), false, &starting(false).ok().unwrap()).unwrap();
            for (out, provider, absent) in [
                (&gemini, "gemini", OPENAI_ONLY.as_slice()),
                (&openai, "openai", GEMINI_ONLY.as_slice()),
            ] {
                let v = table(out);
                assert_eq!(v["provider"].as_str(), Some(provider));
                for key in absent.iter().chain(&["api_base", "transport"]) {
                    assert!(!v.contains_key(*key), "{key} left in:\n{out}");
                }
                assert_eq!(v["daily_minutes"].as_integer(), Some(10));
                assert!(out.contains(kept), "{out}");
                assert!(out.contains("# old model\r\n"), "{out}");
                assert!(out.contains("'''hello\r\n[voice]\r\nworld'''"), "{out}");
                assert!(
                    out.ends_with("[other] # other settings\r\nbackend_model = 'unrelated'\r\n"),
                    "{out}"
                );
                if header {
                    assert!(
                        out.contains("[\"vo\\u0069ce\"] # voice settings\r\n"),
                        "{out}"
                    );
                    assert!(out.contains("# old prices\r\n"), "{out}");
                    assert!(out.contains("# summary prices\r\n"), "{out}");
                }
                assert!(!out.replace("\r\n", "").contains('\n'), "{out}");
            }
            assert_eq!(
                table(&gemini)["summary_prices"]["output"].as_float(),
                Some(2.5)
            );
            assert!(table(&gemini).contains_key("live_prices"));
            assert!(table(&openai).contains_key("backend_prices"));
        }
    }
}

#[cfg(test)]
mod core_tests {
    use super::*;
    use crate::cli::args::{Invocation, parse};

    fn parsed(args: &[&str]) -> Parsed {
        let words: Vec<String> = std::iter::once("setup")
            .chain(args.iter().copied())
            .map(str::to_string)
            .collect();
        let Invocation::Run(p) = parse(&words).unwrap() else {
            panic!("expected run invocation");
        };
        p
    }

    #[test]
    fn provider_and_caps_trim_and_casefold_flags_and_file_values() {
        let openai = table("[voice]\nprovider = ' OpenAI '\n");
        let select = |name| provider(&parsed(&["--voice-provider", name]), &openai).ok();
        assert_eq!(select(" OpenAI "), Some("openai"));
        assert_eq!(select(" GEMINI "), Some("gemini"));
        assert_eq!(select(" \tCodex "), Some("codex"));
        assert!(matches!(
            provider(&parsed(&[]), &table("[voice]\nprovider = \"   \"\n")),
            Err(Failure::Usage(_))
        ));
        assert_eq!(provider_in(&openai), select(" openai "));
        assert_ne!(provider_in(&openai), select(" Gemini "));
        let malformed = table("[voice]\nprovider = 42\n");
        assert_eq!(provider_in(&malformed), None);
        assert_eq!(
            provider(&parsed(&["--voice-provider", "openai"]), &malformed).ok(),
            Some("openai")
        );
        assert_eq!(
            channel_flag(&parsed(&["--voice-channel", " General "])),
            Some("General")
        );

        let toml = "[voice]\nprovider = \" Gemini \"\ntransport = \" WebRTC \"\n";
        assert_eq!(provider(&parsed(&[]), &table(toml)).ok(), Some("gemini"));
        let cleaned = switched(toml.to_string(), true, &[]).unwrap();
        assert!(!table(&cleaned).contains_key("transport"));

        assert_eq!(
            caps(&parsed(&[
                "--voice-daily-minutes",
                " 30 ",
                "--voice-cap-usd",
                " 2.5 ",
            ]))
            .ok(),
            Some((Some(30), Some(2.5)))
        );
    }

    #[test]
    fn key_file_flag_and_config_keep_filename_spaces() {
        let dir = crate::sys::fs::tests::scratch("setup-voice-key");
        let secret = dir.join(if cfg!(unix) {
            "voice key "
        } else {
            "voice key"
        });
        crate::sys::fs::create_atomic(&secret, b"sk-test").unwrap();
        let home = dir.join("home");
        let paths = Paths::resolve(
            |k| matches!(k, "HOME" | "LOCALAPPDATA").then(|| home.as_os_str().to_os_string()),
            0,
        )
        .unwrap();

        let name = secret.to_str().unwrap();
        assert_eq!(
            key_file(
                &parsed(&["--voice-key-file", name]),
                &paths,
                &toml::Table::new(),
                true,
                false,
            )
            .ok(),
            Some(Some(secret.clone()))
        );

        let cfg = format!("[voice]\nkey_file = {}\n", toml_string(name));
        assert_eq!(
            key_file(&parsed(&[]), &paths, &table(&cfg), true, false).ok(),
            Some(None)
        );
    }
}
